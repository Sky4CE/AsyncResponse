using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using System.Data;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;

using AsyncResponse.Internal;

namespace AsyncResponse.Transports.PostgreSQL;

internal enum PostgreSqlSubscriberRole
{
    Worker,
    ResponseIngress
}

/// <summary>A claimed PostgreSQL transport row, decoupled from Npgsql types for dispatch tests.</summary>
/// <remarks>
/// <c>RenewAsync</c> extends the claim's lease (<c>locked_until</c>) by the original lock timeout,
/// fenced on the claim's <c>lock_id</c>, abandoning the attempt when its token fires (the heartbeat
/// bounds every attempt so a hung one is retried inside the lease); it returns <c>false</c> when the fence no longer matches
/// (the lease lapsed and another subscriber re-claimed the row). It and <c>NakAsync</c> write what <see cref="Count"/> says.
/// </remarks>
internal sealed record PostgreSqlTransportDelivery(
    Guid Id,
    string Queue,
    string Payload,
    IReadOnlyDictionary<string, string> Headers,
    int Attempt,
    Func<ValueTask> AckAsync,
    Func<TimeSpan, ValueTask> NakAsync,
    Func<Exception, bool, CancellationToken, ValueTask<bool>> DeadLetterAsync,
    Func<CancellationToken, ValueTask<bool>> RenewAsync)
{
    /// <summary>How old the lease was when the claim was handed out (see <see cref="DbLateClaim"/>).</summary>
    public TimeSpan LeaseAge { get; init; }

    /// <summary>What the row is to say of how often the job was attempted.</summary>
    public DbAttemptCount Count { get; init; } = new(Attempt);

    /// <summary>A response's correlation id, once somebody has asked for it.</summary>
    public DbCorrelationId? CorrelationId { get; set; }

    /// <summary>Set for a message whose payload, or both documents, are too large to be fetched.</summary>
    public DbOversizedMessage? TooLarge { get; init; }
}

/// <summary>Small SQL adapter for the PostgreSQL transport queue table.</summary>
internal sealed class PostgreSqlTransportStore : IDisposable
{
    /// <summary>The most that UTF-8 takes for a UTF-16 code unit, which is what <c>MaxInboundMessageChars</c> counts.</summary>
    private const int MaxBytesPerChar = 3;

    /// <summary>How often a claim that has collided with another is made at once, all in all.</summary>
    private const int MaxClaimTries = 10;

    private readonly NpgsqlDataSource _dataSource;
    private readonly PostgreSqlAsyncResponseTransportOptions _options;
    private readonly ILogger<PostgreSqlTransportStore>? _logger;
    private readonly SemaphoreSlim _ensureGate = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly PostgreSqlDdlGuard _ddl;
    private readonly PostgreSqlFormerPrimary _formerPrimary;
    private readonly string _planForTheseValues;
    private readonly Throttle _notifyWarnings = new(TimeSpan.FromMinutes(1));
    private bool _created;
    private Task? _ensureAttempt;
    private readonly long _schemaLockKey;
    private readonly long _tableLockKey;
    private long _lastDeadLetterPruneStamp;

    /// <summary>
    /// Whether the claims ask for READ COMMITTED, which is all they need: each decides by the row that it locks. They do once the
    /// server has refused one for the isolation level that the role, the database or the connection string sets by default. Made
    /// again at that level it may be refused as often as it is made. At SERIALIZABLE PostgreSQL keeps track of the index pages that
    /// were read as well, and the hosts of a queue all begin on the same one.
    /// </summary>
    private volatile bool _claimsAtReadCommitted;

    public PostgreSqlTransportStore(
        NpgsqlDataSource dataSource,
        IOptions<PostgreSqlAsyncResponseTransportOptions> options,
        ILogger<PostgreSqlTransportStore>? logger = null)
    {
        // Every statement here writes, or listens for a write, and with several hosts Npgsql otherwise takes
        // the first that answers: after a failover that can be the old primary, now a standby.
        _dataSource = dataSource is NpgsqlMultiHostDataSource hosts ? hosts.WithTargetSession(TargetSessionAttributes.Primary) : dataSource;
        _formerPrimary = new PostgreSqlFormerPrimary(_dataSource);
        // PostgreSQL keeps a plan only for a statement that the driver has prepared, which it does by itself where the
        // application's connection string says so. Elsewhere every execution is planned for its values anyway.
        _planForTheseValues = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString).MaxAutoPrepare > 0
            ? PostgreSqlPlans.PlanForTheseValues
            : string.Empty;
        _options = options.Value;
        _logger = logger;
        PostgreSqlTransportOptionsValidator.ValidateCommon(_options);
        Schema = Quote(_options.SchemaName);
        MessageTable = $"{Schema}.{Quote(_options.MessageTable)}";
        _schemaLockKey = SchemaAdvisoryLockKey(_options.SchemaName);
        _tableLockKey = TableAdvisoryLockKey(_options.SchemaName, _options.MessageTable);
        _lifetimeToken = _lifetime.Token;
        _ddl = new PostgreSqlDdlGuard("transport", $"'{_options.SchemaName}.{_options.MessageTable}'", "docs/postgresql.md", logger);
    }

    public string Schema { get; }
    public string MessageTable { get; }

    /// <summary>
    /// The clock of the startup-DDL retry-after window (see <see cref="DdlLockTimeoutBackoff"/>), of the age of a
    /// claim and of the time limits on a settlement (test seam).
    /// </summary>
    internal TimeProvider Clock
    {
        get => _ddl.Clock;
        set => _ddl.Clock = value;
    }

    /// <summary>
    /// Ensures the queue table exists — and, when this store owns the schema, is converted and
    /// indexed — before the first statement that needs it. One attempt runs at a time, shared by
    /// every caller that arrives while it runs, and it runs under the store's own lifetime, not a
    /// caller's token. The attempt can be the hour-bounded jsonb rewrite or first index build. After
    /// a retry-after window a publish reaches the gate first as often as the subscriber does, and its
    /// request token could fire partway: that would cancel and roll the attempt back after the table
    /// had been locked all that time, for the next caller to start from scratch. A caller's token
    /// bounds only its own wait; the attempt is bounded by its command timeouts and the store's
    /// disposal.
    /// </summary>
    public async Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
    {
        if (_created)
            return;

        _ddl.ThrowIfBackingOff();
        Task attempt;
        await _ensureGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_created)
                return;

            if (_ensureAttempt is { } running)
            {
                attempt = running;
            }
            else
            {
                // Again under the gate: a caller that queued behind the attempt that just failed —
                // and latched the retry-after window — fails here instead of starting the next one.
                _ddl.ThrowIfBackingOff();
                // The attempt is the store's, so it must not join the ambient transaction of the
                // caller that happened to need it first (see DbAmbientTransaction).
                attempt = _ensureAttempt = DbAmbientTransaction.RunSuppressedAsync(RunEnsureAttemptAsync);
                // Every caller may have stopped waiting by the time it fails.
                _ = attempt.ContinueWith(
                    static failed => _ = failed.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
        finally
        {
            _ensureGate.Release();
        }

        await attempt.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task RunEnsureAttemptAsync()
    {
        using var driver = new DbDriverToken(_lifetimeToken);
        try
        {
            await OnPrimaryAsync(EnsureCreatedCoreAsync(driver.Token)).ConfigureAwait(false);
        }
        finally
        {
            // Under the gate, after a success set _created: a caller either joins this attempt or
            // finds the store created (or, after a failure, starts the next attempt).
            await _ensureGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            _ensureAttempt = null;
            _ensureGate.Release();
        }
    }

    /// <summary>Cancels a startup-DDL attempt still running (see <see cref="EnsureCreatedAsync"/>).</summary>
    public void Dispose()
    {
        _lifetime.Cancel();
        _lifetime.Dispose();
    }

    private async Task EnsureCreatedCoreAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        if (connection.PostgresParameters.TryGetValue("server_encoding", out var encoding) && encoding == "SQL_ASCII")
        {
            throw new InvalidOperationException(
                "The PostgreSQL transport cannot use this database, because its encoding is SQL_ASCII. There the server stores whatever " +
                "bytes it is given, and refuses to send a text that is not valid UTF-8, so one such message would stop its queue. " +
                "Create the database with ENCODING 'UTF8'.");
        }

        if (!_options.AutoCreateSchema)
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            if (!await RelationExistsAsync(connection, transaction, _options.MessageTable, cancellationToken).ConfigureAwait(false))
            {
                if (await IsReadOnlyAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
                    throw _formerPrimary.Refuse($"Whether the queue table '{_options.SchemaName}.{_options.MessageTable}' exists");

                // Operator-managed schema and the migration has not run yet: the first query
                // surfaces a clear PostgreSQL error (the documented "create it yourself, later"
                // workflow), and _created stays unlatched so a later operation re-verifies once
                // the migration lands. When the relation DOES exist it flows into the same catalog
                // verification the DDL path uses — operator-provisioned schemas are exactly what
                // that check exists for.
                return;
            }

            await ThrowIfJsonbColumnsAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
            var readyIndexState = await PostgreSqlDdlGuard.GetIndexStateAsync(
                connection, transaction, _options.SchemaName, IndexName(_options.MessageTable, "ready"), cancellationToken).ConfigureAwait(false);
            await VerifyRelationsAsync(connection, transaction, readyIndexState, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        // The catalog first, and no DDL at all when it lacks nothing. PostgreSQL checks the right to create
        // before it looks whether CREATE … IF NOT EXISTS has anything to do, so it would refuse a role with
        // data rights only on a complete schema; and hosts that start together would queue for the schema's
        // advisory key for nothing.
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
        {
            if (await RelationExistsAsync(connection, transaction, _options.MessageTable, cancellationToken).ConfigureAwait(false)
                && await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false) is { IsEmpty: true } nothing)
            {
                await VerifyRelationsAsync(connection, transaction, nothing.ReadyIndex, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                _created = true;
                return;
            }
        }

        // The dequeue index is (queue, available_at, created_at) and the claim orders by exactly
        // that tail, so a claim is one ordered index descent that stops at the first unleased row.
        // Keep the two alike. With another column between available_at and created_at, or an ORDER
        // BY created_at, the index cannot serve the ordering past the available_at range: on every
        // claim the planner would sort the whole ready set, or walk the created_at index through
        // every older row of the OTHER logical queues (dead letters kept for retention, delayed
        // jobs), and draining a burst would cost its square. An older table can still have a
        // "<table>_claim_idx": nothing reads it, and nothing here drops it, because DROP INDEX
        // needs an ACCESS EXCLUSIVE lock on a live queue (see docs/postgresql.md).
        //
        // Every DDL transaction runs under a lock_timeout (see PostgreSqlDdlGuard.DdlLockTimeout):
        // the startup DDL is otherwise bounded only by the command timeout, and while its ACCESS
        // EXCLUSIVE (the jsonb rewrite) or SHARE (an index build) request waits, every later
        // statement on the queue table — old-build hosts' renewals included — queues behind it.
        try
        {
            // 1. The schema-shared DDL, under the schema's advisory key (shared with the channel
            //    and durable-flow stores): only statements whose run time does not grow with the
            //    table. CREATE TABLE IF NOT EXISTS takes no lock on a table that already exists.
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _schemaLockKey, cancellationToken).ConfigureAwait(false))
            {
                // CREATE SCHEMA asks for the right to create in the whole database before it looks whether the schema is
                // there, so it is left out for one that is.
                var createSchema = await PostgreSqlDdlGuard.SchemaExistsAsync(connection, transaction, _options.SchemaName, cancellationToken).ConfigureAwait(false)
                    ? ""
                    : $"CREATE SCHEMA IF NOT EXISTS {Schema};\n\n";
                await using (var command = connection.CreateCommand())
                {
                    command.Transaction = transaction;
                    command.CommandText =
                        $"""
                        {createSchema}CREATE TABLE IF NOT EXISTS {MessageTable} (
                            id uuid PRIMARY KEY,
                            queue text NOT NULL,
                            payload_json text NOT NULL,
                            headers_json text NOT NULL DEFAULT {EmptyJsonObjectLiteral},
                            created_at timestamptz NOT NULL DEFAULT now(),
                            available_at timestamptz NOT NULL DEFAULT now(),
                            locked_until timestamptz NULL,
                            lock_id uuid NULL,
                            attempts integer NOT NULL DEFAULT 0,
                            dead_letter_reason text NULL
                        );
                        """;
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                var work = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                if (work.IsEmpty)
                {
                    await VerifyRelationsAsync(connection, transaction, work.ReadyIndex, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    _created = true;
                    return;
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            // 2. The table work whose run time grows with the table — the jsonb rewrite, an index
            //    build — in a transaction of its own under a key scoped to this table: held for up
            //    to an hour, the schema-wide key would stop every host starting meanwhile from
            //    initializing ANY AsyncResponse store on the schema. Re-read under the key: another
            //    host may have done the work while this one waited for it.
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _tableLockKey, cancellationToken).ConfigureAwait(false))
            {
                var work = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);

                // jsonb REJECTS the \u0000 escape that System.Text.Json emits for U+0000
                // (SQLSTATE 22P05), so a job or response whose payload, context value, or callback
                // argument carries a NUL could not be published, and jsonb's key re-sorting would
                // move a "$type" discriminator behind other keys. Nothing here ever queries INSIDE
                // the documents — both are read back with ::text — so text costs nothing. A table
                // that an older version created with jsonb columns is converted once, in ONE
                // statement: it rewrites the table under ACCESS EXCLUSIVE (see docs/postgresql.md).
                if (work.PayloadJsonb || work.HeadersJsonb)
                {
                    await _ddl.ExecuteLongRunningAsync(
                        JsonbToTextMigrationSql(MessageTable, work.PayloadJsonb, work.HeadersJsonb), connection, transaction, cancellationToken).ConfigureAwait(false);
                }

                // Only an ABSENT index is created. CREATE INDEX IF NOT EXISTS takes its SHARE lock
                // on the table BEFORE it finds the name taken, so on every start it would queue
                // behind an operator's CREATE INDEX CONCURRENTLY for the whole build
                // (docs/postgresql.md recommends one on large tables), with every writer queued
                // behind it in turn.
                var readyIndexState = work.ReadyIndex;
                if (readyIndexState is PostgreSqlDdlGuard.IndexState.Absent || work.CreatedIndexAbsent)
                {
                    var builds = new StringBuilder();
                    if (readyIndexState is PostgreSqlDdlGuard.IndexState.Absent)
                        builds.Append($"CREATE INDEX IF NOT EXISTS {Quote(IndexName(_options.MessageTable, "ready"))} ON {MessageTable} (queue, available_at, created_at);\n");
                    if (work.CreatedIndexAbsent)
                        builds.Append($"CREATE INDEX IF NOT EXISTS {Quote(IndexName(_options.MessageTable, "created"))} ON {MessageTable} (created_at);\n");
                    await _ddl.ExecuteLongRunningAsync(builds.ToString(), connection, transaction, cancellationToken).ConfigureAwait(false);
                    if (readyIndexState is PostgreSqlDdlGuard.IndexState.Absent)
                        readyIndexState = PostgreSqlDdlGuard.IndexState.Usable;
                }

                await VerifyRelationsAsync(connection, transaction, readyIndexState, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                _created = true;
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.WrongObjectType or PostgresErrorCodes.UndefinedColumn)
        {
            // E.g. CREATE INDEX ... ON a name that is really another component's index:
            // IF NOT EXISTS skipped the table create, and the dependent statement then hits
            // the wrong relation kind mid-batch — surface the namespace collision instead of
            // the raw "cannot open relation".
            throw new InvalidOperationException(PostgreSqlRelationVerifier.DdlCollisionMessage("transport", _options.SchemaName), ex);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.LockNotAvailable)
        {
            // A lock wait lost anywhere in the DDL — the advisory key's included — latches the
            // retry-after window (a long-running step's own failure latched it already).
            _ddl.BackOff(ex);
            throw;
        }
    }

    /// <summary>
    /// The one-time table work the auto-create path still owes: which document columns are still
    /// <c>jsonb</c>, and the state of the two indexes (only an absent one is built).
    /// </summary>
    private readonly record struct TableWork(bool PayloadJsonb, bool HeadersJsonb, PostgreSqlDdlGuard.IndexState ReadyIndex, bool CreatedIndexAbsent)
    {
        public bool IsEmpty => !PayloadJsonb && !HeadersJsonb && ReadyIndex is not PostgreSqlDdlGuard.IndexState.Absent && !CreatedIndexAbsent;
    }

    private async Task<TableWork> ReadTableWorkAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        var (payloadJsonb, headersJsonb) = await GetJsonbColumnsAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        var readyIndex = await PostgreSqlDdlGuard.GetIndexStateAsync(
            connection, transaction, _options.SchemaName, IndexName(_options.MessageTable, "ready"), cancellationToken).ConfigureAwait(false);
        var createdIndex = await PostgreSqlDdlGuard.GetIndexStateAsync(
            connection, transaction, _options.SchemaName, IndexName(_options.MessageTable, "created"), cancellationToken).ConfigureAwait(false);
        return new TableWork(payloadJsonb, headersJsonb, readyIndex, createdIndex is PostgreSqlDdlGuard.IndexState.Absent);
    }

    /// <summary>
    /// The catalog verification both paths end with. The transport can share a schema with the
    /// channel and durable-flow stores (and unrelated objects), whose derived names its own
    /// validation cannot see — and IF NOT EXISTS also accepts a same-name index with the WRONG
    /// definition, exactly as an operator-provisioned table can carry the wrong shape. Verify
    /// against the catalog that every relation actually IS what this store reads and writes,
    /// definitions included (in the DDL transaction, under its advisory key, when this build just
    /// ran the DDL).
    /// </summary>
    /// <remarks>
    /// The dequeue index is REQUIRED only where this build's DDL just guaranteed it. On an
    /// operator-managed schema it is verified when present and only warned about when absent: it is
    /// claim performance, not correctness, and a table without it (an older migration creates
    /// "&lt;table&gt;_claim_idx" instead) must not fail startup over it.
    /// <para>
    /// "Present" means valid and ready, too, on BOTH paths. docs/postgresql.md has operators build
    /// the index with CREATE INDEX CONCURRENTLY — on a large auto-created table too, ahead of the
    /// rollout — and its catalog row exists (indisvalid / indisready false) for the whole build, and
    /// stays, invalid, after a build that failed, which the DDL then leaves alone on every rerun.
    /// Verified as present, that index would fail EnsureCreated (and so every publish) on every host
    /// that starts during the build, and forever after a failed one. An unusable index is claim
    /// performance lost, exactly like an absent one: warn and carry on.
    /// </para>
    /// </remarks>
    private async Task VerifyRelationsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        PostgreSqlDdlGuard.IndexState readyIndexState,
        CancellationToken cancellationToken)
    {
        var readyIndex = IndexName(_options.MessageTable, "ready");
        if (readyIndexState is PostgreSqlDdlGuard.IndexState.Absent && _logger is { } absentLogger)
        {
            SafeLog.Try(() => absentLogger.LogWarning(
                "PostgreSQL transport table {Schema}.{Table} has no dequeue index {Index} and AutoCreateSchema is disabled. " +
                "Claims still work, but their cost grows with the backlog — performance only; create the index over " +
                "(queue, available_at, created_at) as described in docs/postgresql.md.",
                _options.SchemaName,
                _options.MessageTable,
                readyIndex));
        }
        else if (readyIndexState is PostgreSqlDdlGuard.IndexState.NotReady && _logger is { } notReadyLogger)
        {
            SafeLog.Try(() => notReadyLogger.LogWarning(
                "PostgreSQL transport dequeue index {Schema}.{Index} exists but is not valid and ready (a CREATE INDEX " +
                "CONCURRENTLY still running, or one that failed). Claims still work, but their cost grows with the backlog " +
                "until it is usable — performance only; if its build failed, drop it and run the CREATE INDEX CONCURRENTLY " +
                "from docs/postgresql.md again.",
                _options.SchemaName,
                readyIndex));
        }

        // The index on created_at is required on both paths. On an operator-managed schema the verifier only
        // reports it, since its own message is written for a store that has just run the DDL: there an absent
        // index means that something else took the name.
        var createdIndex = IndexName(_options.MessageTable, "created");
        var (absent, notReady) = await PostgreSqlRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "transport",
            [
                new(_options.MessageTable, 'r', Columns:
                    [
                        new("id", "uuid", Nullable: false),
                        new("queue", "text", Nullable: false, RequiresDeterministicCollation: true),
                        new("payload_json", "text", Nullable: false),
                        new("headers_json", "text", Nullable: false, DefaultExpression: "'{}'::text"),
                        new("created_at", "timestamp with time zone", Nullable: false, DefaultExpression: "now()"),
                        new("available_at", "timestamp with time zone", Nullable: false, DefaultExpression: "now()"),
                        new("locked_until", "timestamp with time zone", Nullable: true),
                        new("lock_id", "uuid", Nullable: true),
                        new("attempts", "integer", Nullable: false, DefaultExpression: "0"),
                        new("dead_letter_reason", "text", Nullable: true),
                    ], PrimaryKey: ["id"]),
                .. readyIndexState is PostgreSqlDdlGuard.IndexState.Usable
                    ? (PostgreSqlRelationVerifier.ExpectedRelation[])
                        [new(readyIndex, 'i', _options.MessageTable, ["queue", "available_at", "created_at"])]
                    : [],
                new(createdIndex, 'i', _options.MessageTable, ["created_at"]) { Optional = !_options.AutoCreateSchema },
            ],
            cancellationToken).ConfigureAwait(false);
        var problem = absent.Contains(createdIndex) ? "does not exist"
            : notReady.Contains(createdIndex) ? "is not valid and ready (its CREATE INDEX CONCURRENTLY is still running, or has failed: then drop it first)"
            : null;
        if (problem is not null)
        {
            throw new InvalidOperationException(
                $"The PostgreSQL transport needs the index '{_options.SchemaName}.{createdIndex}', which {problem}, and with " +
                $"AutoCreateSchema disabled it does not create the index itself. Run: CREATE INDEX {Quote(createdIndex)} ON {MessageTable} " +
                "(created_at); — see 'Creating the transport table yourself' in docs/postgresql.md.");
        }
    }

    /// <summary>
    /// Reports whether ANY relation occupies the given name in the configured schema (any relkind:
    /// a view or foreign component's object must reach verification, which names the precise
    /// wrong-kind reason instead of skipping the checks).
    /// </summary>
    private async Task<bool> RelationExistsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string relation, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = @schema AND c.relname = @table);
            """;
        command.Parameters.AddWithValue("schema", _options.SchemaName);
        command.Parameters.AddWithValue("table", relation);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    private static async Task<bool> IsReadOnlyAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = PostgreSqlFormerPrimary.IsReadOnlySql;
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /// <summary>
    /// Operator-managed schema whose document columns are still <c>jsonb</c>: fail with the
    /// migration itself rather than the generic shape mismatch (whose guidance is about name
    /// collisions).
    /// </summary>
    private async Task ThrowIfJsonbColumnsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        var (payloadJsonb, headersJsonb) = await GetJsonbColumnsAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (!payloadJsonb && !headersJsonb)
            return;

        throw new InvalidOperationException(
            $"The PostgreSQL transport table '{_options.SchemaName}.{_options.MessageTable}' stores payload_json/headers_json as jsonb, " +
            "which rejects the \\u0000 escape System.Text.Json emits for U+0000 — any job or response carrying a NUL would be " +
            "unpublishable. With AutoCreateSchema disabled the store does not migrate it; run (the statement rewrites the table " +
            $"under an ACCESS EXCLUSIVE lock): {JsonbToTextMigrationSql(MessageTable, payloadJsonb, headersJsonb)} — see docs/postgresql.md.");
    }

    /// <summary>Which of the two document columns are still <c>jsonb</c>.</summary>
    private async Task<(bool PayloadJson, bool HeadersJson)> GetJsonbColumnsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            SELECT coalesce(bool_or(column_name = 'payload_json'), false), coalesce(bool_or(column_name = 'headers_json'), false)
            FROM information_schema.columns
            WHERE table_schema = @schema AND table_name = @table
              AND column_name IN ('payload_json', 'headers_json') AND data_type = 'jsonb';
            """;
        command.Parameters.AddWithValue("schema", _options.SchemaName);
        command.Parameters.AddWithValue("table", _options.MessageTable);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        return (reader.GetBoolean(0), reader.GetBoolean(1));
    }

    /// <summary>
    /// The jsonb → text conversion of whichever columns still need it, as ONE <c>ALTER TABLE</c>:
    /// every <c>ALTER COLUMN … TYPE</c> statement rewrites the whole table and rebuilds each of its
    /// indexes under ACCESS EXCLUSIVE, so a statement per column would do all of it twice. The
    /// <c>headers_json</c> default is dropped and re-set around its conversion, or the jsonb default
    /// would be carried over as <c>('{}'::jsonb)::text</c>.
    /// </summary>
    internal static string JsonbToTextMigrationSql(string messageTable, bool payloadJson, bool headersJson)
    {
        var subcommands = new List<string>(4);
        if (payloadJson)
            subcommands.Add("ALTER COLUMN payload_json TYPE text USING payload_json::text");
        if (headersJson)
        {
            subcommands.Add("ALTER COLUMN headers_json DROP DEFAULT");
            subcommands.Add("ALTER COLUMN headers_json TYPE text USING headers_json::text");
            subcommands.Add($"ALTER COLUMN headers_json SET DEFAULT {EmptyJsonObjectLiteral}");
        }

        return $"ALTER TABLE {messageTable} {string.Join(", ", subcommands)};";
    }

    /// <summary>The lock-wait bound of the auto-create DDL (see <see cref="PostgreSqlDdlGuard.DdlLockTimeout"/>).</summary>
    internal const string DdlLockTimeout = PostgreSqlDdlGuard.DdlLockTimeout;

    /// <summary>The shortest startup-DDL retry-after window (see <see cref="PostgreSqlDdlGuard.RetryAfter"/>).</summary>
    internal static TimeSpan DdlLockTimeoutBackoff => PostgreSqlDdlGuard.RetryAfter;

    /// <summary>The long-running DDL command timeout (see <see cref="PostgreSqlDdlGuard.LongRunningDdlCommandTimeoutSeconds"/>).</summary>
    internal const int LongRunningDdlCommandTimeoutSeconds = PostgreSqlDdlGuard.LongRunningDdlCommandTimeoutSeconds;

    /// <inheritdoc cref="PostgreSqlDdlGuard.LongRunningDdlCommand"/>
    internal static NpgsqlCommand LongRunningDdlCommand(string sql, NpgsqlConnection? connection = null, NpgsqlTransaction? transaction = null)
        => PostgreSqlDdlGuard.LongRunningDdlCommand(sql, connection, transaction);

    /// <summary>
    /// Latches this store's startup-DDL retry-after window after <paramref name="cause"/> (see
    /// <see cref="PostgreSqlDdlGuard.BackOff"/>) and returns its length.
    /// </summary>
    internal TimeSpan BackOffDdlAfterLockTimeout(Exception cause) => _ddl.BackOff(cause);

    /// <summary>
    /// Publishes a queue row. The caller supplies the id so a retried publish is idempotent
    /// (<c>ON CONFLICT DO NOTHING</c>) rather than inserting a duplicate job.
    /// </summary>
    public async Task PublishAsync(
        Guid id,
        string queue,
        string payload,
        IReadOnlyDictionary<string, string>? headers,
        CancellationToken cancellationToken,
        TimeSpan? delay = null)
    {
        // Read here, before the first await (see DbAmbientTransaction.Current).
        var ambient = DbAmbientTransaction.Current;
        await OnPrimaryAsync(InsertAsync(
            id, queue, payload, headers, deadLetterReason: null, notify: _options.NotifyOnPublish && WakesSubscribers(delay), cancellationToken, delay, IfJoined(ambient))).ConfigureAwait(false);

        // The row is committed: nothing after this line may fail the publish. A prune that throws (a
        // lock timeout, a dropped connection, the caller's token firing mid-DELETE) would report a
        // FAILED publish for a job that is already claimable, and the caller's retry would insert it
        // again once a subscriber has consumed and deleted the first copy — one job, run twice. The
        // prune is opportunistic housekeeping and swallows its own failures; the next throttle
        // window retries it. Inside the caller's transaction, where the row is not committed yet, it
        // is not awaited: it starts once that transaction has ended (see DbDeadLetterPrune).
        await DbDeadLetterPrune.RunIfDueAsync(
            ref _lastDeadLetterPruneStamp,
            _options.DeadLetterRetention,
            PruneOnPrimaryAsync,
            _logger,
            "PostgreSQL",
            ambient,
            _lifetimeToken,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a publish that begins here and now becomes part of the caller's own transaction. To be
    /// asked before the first <c>await</c> (see <see cref="DbAmbientTransaction.Current"/>).
    /// </summary>
    internal bool PublishJoinsTheCaller => IfJoined(DbAmbientTransaction.Current).Exists;

    // With Enlist=false the driver keeps the data source's connections out of every ambient transaction, and
    // a publish commits by itself.
    private DbAmbientTransaction IfJoined(DbAmbientTransaction ambient)
        => ambient.Exists && new NpgsqlConnectionStringBuilder(_dataSource.ConnectionString).Enlist ? ambient : default;

    /// <summary>
    /// Whether a publish has anything to NOTIFY the queue's subscribers of: only when its row is claimable at once.
    /// A delayed row is not claimable until its delay has passed, so a wake sent at publish would send every idle
    /// subscriber of the queue, in every process, into a claim that finds nothing — on every durable-flow timer
    /// park and redelay hop and every delayed enqueue. The row is picked up by the first poll tick after it falls
    /// due.
    /// </summary>
    internal static bool WakesSubscribers(TimeSpan? delay) => delay is null;

    /// <summary>Claims the next row, or answers <c>null</c> when none is due.</summary>
    /// <param name="queue">The queue to claim from.</param>
    /// <param name="lockTimeout">The lease.</param>
    /// <param name="cancellationToken">The claim loop's stop. What a claim takes after that goes back (see <see cref="DbLateClaim"/>).</param>
    /// <param name="terms">What the claim loop asks of its claims. Without it a claim begins at the front and brings whatever it finds.</param>
    public async Task<PostgreSqlTransportDelivery?> TryClaimAsync(
        string queue,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken,
        DbClaimTerms? terms = null)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        terms ??= new DbClaimTerms();
        return await DbLateClaim.HandOutAsync(
            () => terms.Position.ClaimAsync(look => ClaimNextAsync(queue, lockTimeout, terms, look, cancellationToken), lockTimeout, Clock),
            lockTimeout,
            "PostgreSQL",
            Clock,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Goes in front of a claim, in the same command text, and lasts as long as its transaction. The claim index has the rows in
    /// the order of the claims, so the first that fits is enough. Where the server takes the rows that are due for few, it may read
    /// and sort them all instead, and after a burst its statistics are behind for a minute or more. Without the index it has to
    /// sort all the same. A plan that it is told to avoid counts as very expensive, and would be compiled for that each time.
    /// <para>A statement of its own with one row, like <see cref="PostgreSqlPlans.PlanForTheseValues"/>.</para>
    /// </summary>
    private const string InIndexOrder = "SELECT set_config('enable_sort', 'off', true), set_config('jit', 'off', true);\n";

    /// <summary>A claimed row as the claim has brought it. A document that was to stay in the database is <c>null</c>.</summary>
    private sealed record ClaimedRow(
        Guid Id,
        Guid LockId,
        int Attempt,
        TimeSpan Age,
        int HeaderBytes,
        int PayloadBytes,
        string? Headers,
        string? Payload,
        long Sent);

    /// <summary>Claims the first row that is due and can be handed out. One that the server cannot send is buried on the way.</summary>
    private async Task<(PostgreSqlTransportDelivery? Delivery, TimeSpan Age)> ClaimNextAsync(
        string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look, CancellationToken stopping)
    {
        var maxBytes = terms.MaxBytes(MaxBytesPerChar);
        var inParts = false;
        for (var tries = 1; !stopping.IsCancellationRequested;)
        {
            ClaimedRow? row;
            try
            {
                row = inParts
                    ? await ClaimInPartsAsync(queue, lockTimeout, terms, look, maxBytes).ConfigureAwait(false)
                    : await OnPrimaryAsync(ClaimWithinLimitAsync(queue, lockTimeout, terms, look, maxBytes)).ConfigureAwait(false);
                if (row is null && !inParts)
                    return default;
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.SerializationFailure or PostgresErrorCodes.DeadlockDetected && tries < MaxClaimTries)
            {
                // A peer has taken the row in the same instant, which PostgreSQL refuses where the default isolation level
                // is above READ COMMITTED. Nothing was changed, and the next statement sees what the peer has done.
                if (ex.SqlState is PostgresErrorCodes.SerializationFailure)
                    _claimsAtReadCommitted = true;
                tries++;
                continue;
            }
            catch (PostgresException ex) when (!inParts && CannotBeSent(ex))
            {
                inParts = true;
                continue;
            }

            if (row is not null)
                return (HandOut(row, queue, lockTimeout, maxBytes), row.Age);
            inParts = false; // That one was buried, or a peer was faster.
        }

        return default;
    }

    private async Task<ClaimedRow?> ClaimWithinLimitAsync(string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look, long maxBytes)
    {
        await using var connection = await _dataSource.OpenConnectionAsync().ConfigureAwait(false);
        try
        {
            return await ClaimAsync(connection, queue, lockTimeout, terms, look, maxBytes).ConfigureAwait(false);
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException && connection.FullState is ConnectionState.Open)
        {
            // The driver has asked the server to end the claim, and heard that it has. Without an answer it breaks the connection.
            throw look.CutShort("PostgreSQL", queue, IndexName(_options.MessageTable, "ready"), ex);
        }
    }

    private async Task<ClaimedRow?> ClaimAsync(
        NpgsqlConnection connection, string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look, long maxBytes)
    {
        var lockId = Guid.NewGuid();
        var (rowsInHand, reach) = (terms.ExceptFor(), look.Reach());
        var (begin, commit) = _claimsAtReadCommitted ? ("BEGIN ISOLATION LEVEL READ COMMITTED;\n", "\nCOMMIT;") : ("", "");
        await using var command = connection.CreateCommand();
        command.CommandTimeout = look.LimitSeconds;
        // Ready order is AVAILABILITY order — (available_at, created_at), the dequeue index's own
        // key order behind the queue equality — so the scan returns its first unleased row without
        // sorting. It equals publish order for every row that was neither delayed nor NAKed (a publish
        // makes its row available from the insert on); a delayed or redelivered row queues by when it became
        // due instead of jumping ahead of everything published while it waited.
        //
        // Whoever may insert rows chooses their attempt count. The largest one stays what it is, since an overflow
        // would fail every claim of the queue on that row, and a negative one counts as none, or it would never
        // reach its cap. They choose the time as well, and one before 1970 may have no form in .NET.
        //
        // And they choose the documents. What is not wanted, or is too large for this process, is not sent, or it would be
        // read into memory before anybody could judge it. Its length costs nothing: the server need not read a text for that.
        //
        // The row is updated by its id, not by a join with what was found. While a long transaction keeps the rows of finished
        // jobs, the statistics call the table empty, and a join may then read the whole primary key to find one row.
        command.CommandText =
            $"""
            {begin}{InIndexOrder}{_planForTheseValues}WITH next AS (
                SELECT id
                FROM {MessageTable}
                WHERE queue = @queue
                  AND available_at <= now(){(reach is null ? "" : " AND available_at >= now() - @reach")}
                  AND (locked_until IS NULL OR locked_until <= now()){(rowsInHand is null ? "" : " AND id <> ALL(@except_for)")}
                ORDER BY available_at, created_at
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            UPDATE {MessageTable} AS message
            SET attempts = LEAST(GREATEST(message.attempts, 0), 2147483646) + 1,
                locked_until = now() + @lock_timeout,
                lock_id = @lock_id
            WHERE message.id = (SELECT id FROM next)
            RETURNING message.id, message.attempts, now(), GREATEST(message.available_at, 'epoch'),
                octet_length(message.headers_json), octet_length(message.payload_json),
                CASE WHEN octet_length(message.headers_json) <= @max_bytes THEN message.headers_json::text END,
                CASE WHEN octet_length(message.headers_json) <= @max_bytes AND octet_length(message.payload_json) <= @max_bytes
                    AND (@max_attempts = 0 OR message.attempts <= @max_attempts) THEN message.payload_json::text END;{commit}
            """;
        command.Parameters.AddWithValue("queue", queue);
        if (reach is { } back)
            command.Parameters.AddWithValue("reach", back);
        command.Parameters.AddWithValue("lock_timeout", lockTimeout);
        command.Parameters.AddWithValue("lock_id", lockId);
        if (rowsInHand is not null)
            command.Parameters.AddWithValue("except_for", rowsInHand.ToArray());
        command.Parameters.AddWithValue("max_bytes", maxBytes);
        command.Parameters.AddWithValue("max_attempts", terms.MaxAttempts);

        // The lease counts from now(), the start of the statement, whatever the statement then has to wait for.
        var sent = Clock.GetTimestamp();
        await using var reader = await command.ExecuteReaderAsync().ConfigureAwait(false);
        await reader.NextResultAsync().ConfigureAwait(false);
        if (_planForTheseValues.Length > 0)
            await reader.NextResultAsync().ConfigureAwait(false);
        if (!await reader.ReadAsync().ConfigureAwait(false))
            return null;

        return new ClaimedRow(
            reader.GetGuid(0),
            lockId,
            reader.GetInt32(1),
            reader.GetFieldValue<DateTimeOffset>(2) - reader.GetFieldValue<DateTimeOffset>(3),
            reader.GetInt32(4),
            reader.GetInt32(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            sent);
    }

    private PostgreSqlTransportDelivery HandOut(ClaimedRow row, string queue, TimeSpan lockTimeout, long maxBytes)
    {
        var (id, lockId, payload) = (row.Id, row.LockId, row.Payload ?? string.Empty);
        var headers = row.Headers is null ? EmptyHeaders : DeserializeHeaders(row.Headers);
        var limits = new DbSettlementLimits(lockTimeout);
        var count = new DbAttemptCount(row.Attempt);
        return new PostgreSqlTransportDelivery(
            id,
            queue,
            payload,
            headers,
            row.Attempt,
            () => SettleAsync(token => AckAsync(id, lockId, token), limits.Next(), "The PostgreSQL transport's ACK"),
            delay => SettleAsync(token => NakAsync(id, lockId, delay, count.OnceReleased, token), limits.Next(), "The PostgreSQL transport's release of a claim"),
            (exception, deleteOriginal, token) => DeadLetterAsync(id, lockId, queue, payload, headers, exception, deleteOriginal, token),
            token => new ValueTask<bool>(OnPrimaryAsync(RenewLeaseAsync(id, lockId, lockTimeout, count.WhileHeld, count.OnlyWaits, token).AsTask())))
        {
            LeaseAge = Clock.GetElapsedTime(row.Sent),
            Count = count,
            TooLarge = row.HeaderBytes > maxBytes || row.PayloadBytes > maxBytes ? new DbOversizedMessage(row.HeaderBytes, row.PayloadBytes) : null
        };
    }

    /// <summary>
    /// Whether the server has a text in another encoding than UTF-8 that has no form there. It has taken the whole
    /// statement back then, and does not say on which row it was.
    /// </summary>
    private static bool CannotBeSent(PostgresException exception)
        => exception.SqlState is PostgresErrorCodes.UntranslatableCharacter or PostgresErrorCodes.CharacterNotInRepertoire;

    /// <summary>
    /// Claims without the documents, after a claim that <see cref="CannotBeSent"/>, and then asks for each of them. Where one
    /// cannot be sent, the row is buried where it lies: it would stay the first of its queue, and no claim would get past it.
    /// </summary>
    /// <returns><c>null</c> when it was buried, or when a peer was faster.</returns>
    private async Task<ClaimedRow?> ClaimInPartsAsync(string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look, long maxBytes)
    {
        if (await OnPrimaryAsync(ClaimWithinLimitAsync(queue, lockTimeout, terms, look, maxBytes: -1)).ConfigureAwait(false) is not { } row)
            return null;

        PostgresException? refusal = null;
        var isGone = false;
        if (row.HeaderBytes <= maxBytes)
        {
            row = row with { Headers = await ReadAsync("headers_json").ConfigureAwait(false) };
            if (row.PayloadBytes <= maxBytes && (terms.MaxAttempts == 0 || row.Attempt <= terms.MaxAttempts))
                row = row with { Payload = await ReadAsync("payload_json").ConfigureAwait(false) };
        }

        if (refusal is null)
            return isGone ? null : row;

        // Its headers are kept if they are readable: they may say whose message it is.
        var headers = row.Headers is null ? EmptyHeaders : DeserializeHeaders(row.Headers);
        var buried = await BuryAsync(
            row.Id,
            row.LockId,
            queue,
            headers,
            $"The database cannot send this message to a UTF-8 client (SQLSTATE {refusal.SqlState}), so it was never run. Read it with a client_encoding equal to the database's own.").ConfigureAwait(false);
        if (buried)
        {
            if (_options.DeadLetterEnabled)
                AsyncResponseDiagnostics.RecordDeadLettered("postgresql", string.Equals(queue, _options.WorkerQueue, StringComparison.Ordinal) ? "worker" : "response");
            SafeLog.Try((Logger: _logger, Error: refusal, row.Id, Queue: queue, _options.DeadLetterEnabled), static state => state.Logger?.LogError(
                state.Error,
                "PostgreSQL message {MessageId} on queue {Queue} has a character with no form in UTF-8, so the server cannot send it to this client. It was {Outcome} without being run.",
                state.Id,
                state.Queue,
                state.DeadLetterEnabled ? "dead-lettered" : "dropped (DeadLetterEnabled is false)"));
        }

        return null;

        async Task<string?> ReadAsync(string column)
        {
            try
            {
                var document = await OnPrimaryAsync(ReadDocumentAsync(row.Id, row.LockId, look.LimitSeconds, column)).ConfigureAwait(false);
                isGone |= document is null;
                return document;
            }
            catch (PostgresException ex) when (CannotBeSent(ex))
            {
                refusal = ex;
                return null;
            }
        }
    }

    private async Task<string?> ReadDocumentAsync(Guid id, Guid lockId, int limitSeconds, string column)
    {
        await using var connection = await _dataSource.OpenConnectionAsync().ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandTimeout = limitSeconds;
        command.CommandText = $"SELECT {column}::text FROM {MessageTable} WHERE id = @id AND lock_id = @lock_id;";
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("lock_id", lockId);
        return await command.ExecuteScalarAsync().ConfigureAwait(false) as string;
    }

    /// <summary>
    /// Every statement of this store runs in here. One that is refused because the server is read-only empties the
    /// pool: the next one gets a connection to wherever the address leads by then.
    /// </summary>
    private async Task<T> OnPrimaryAsync<T>(Task<T> statement)
    {
        try
        {
            return await statement.ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw;
        }
    }

    private async Task OnPrimaryAsync(Task statement)
    {
        try
        {
            await statement.ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw;
        }
    }

    public async IAsyncEnumerable<PostgreSqlTransportDelivery> ClaimBatchAsync(
        string queue,
        int batchSize,
        TimeSpan lockTimeout,
        [EnumeratorCancellation] CancellationToken cancellationToken,
        DbClaimTerms? terms = null)
    {
        for (var i = 0; i < batchSize; i++)
        {
            var delivery = await TryClaimAsync(queue, lockTimeout, cancellationToken, terms).ConfigureAwait(false);
            if (delivery is null)
                yield break;
            yield return delivery;
        }
    }

    private async Task InsertAsync(
        Guid id,
        string queue,
        string payload,
        IReadOnlyDictionary<string, string>? headers,
        string? deadLetterReason,
        bool notify,
        CancellationToken cancellationToken,
        TimeSpan? delay = null,
        DbAmbientTransaction caller = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await using var connection = await caller.OpenJoinedAsync(
            _dataSource, static (dataSource, token) => dataSource.OpenConnectionAsync(token).AsTask(), cancellationToken).ConfigureAwait(false);
        // Native delayed delivery: available_at gates the claim query, and the delay arithmetic
        // runs on the DATABASE clock, matching the claim-side now() so client
        // clock skew cannot shift the due time. A due row is picked up by the subscriber's next
        // poll tick (EmptyPollDelay bounds the extra latency).
        //
        // And clock_timestamp(), not the column's own default now(), which is the time at which the transaction began. The
        // caller's may be seconds old by then, and in one of its own the payload is still to be sent. The row would queue
        // among those that were claimed long ago.
        var insert =
            $"""
            INSERT INTO {MessageTable} (id, queue, payload_json, headers_json, dead_letter_reason, available_at)
            VALUES (@id, @queue, @payload_json, @headers_json, @dead_letter_reason, clock_timestamp(){(delay is null ? "" : " + make_interval(secs => @delay_seconds)")})
            ON CONFLICT (id) DO NOTHING;
            """;
        if (notify && !caller.Exists)
        {
            await InsertAndNotifyAsync(connection, insert, AddRow, queue, cancellationToken).ConfigureAwait(false);
            return;
        }

        await using var command = connection.CreateCommand();
        command.CommandText = insert;
        AddRow(command.Parameters);
        if (notify)
        {
            command.CommandText += NotifySql;
            AddWake(command.Parameters, queue);
        }

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        void AddRow(NpgsqlParameterCollection parameters)
        {
            parameters.AddWithValue("id", id);
            parameters.AddWithValue("queue", queue);
            parameters.Add("payload_json", NpgsqlDbType.Text).Value = payload;
            parameters.Add("headers_json", NpgsqlDbType.Text).Value = AsyncResponseJson.Serialize(headers ?? EmptyHeaders);
            parameters.AddWithValue("dead_letter_reason", deadLetterReason is null ? DBNull.Value : DeadLetterReason(deadLetterReason));
            if (delay is { } pending)
                parameters.AddWithValue("delay_seconds", pending.TotalSeconds);
        }
    }

    private const string NotifySql = "SELECT pg_notify(@channel, @payload);";

    private void AddWake(NpgsqlParameterCollection parameters, string queue)
    {
        parameters.AddWithValue("channel", _options.NotificationChannel);
        parameters.AddWithValue("payload", queue);
    }

    /// <summary>
    /// Sends the insert and, behind it, the <c>NOTIFY</c> in a transaction of its own, both in one round trip. PostgreSQL
    /// commits the transactions that notify one after the other, across all databases of the server, and each holds up the
    /// next until its commit is on disk. One that only notifies has nothing to flush, and the inserts share their flushes. A
    /// <c>NOTIFY</c> that is lost in between costs a poll interval.
    /// </summary>
    private async Task InsertAndNotifyAsync(
        NpgsqlConnection connection, string insert, Action<NpgsqlParameterCollection> addRow, string queue, CancellationToken cancellationToken)
    {
        await using var batch = connection.CreateBatch();
        batch.EnableErrorBarriers = true; // each of the three is a transaction of its own
        var row = new NpgsqlBatchCommand(insert);
        addRow(row.Parameters);
        batch.BatchCommands.Add(row);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT 1"));
        var wake = new NpgsqlBatchCommand(NotifySql);
        AddWake(wake.Parameters, queue);
        batch.BatchCommands.Add(wake);
        try
        {
            // The driver stops at the first result that has columns, the constant's. The insert is committed by then, and
            // whatever goes wrong from here on is the NOTIFY's: a failed publish would be made again, and a job may have run
            // by that time.
            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
                {
                }
            }
            catch (Exception ex)
            {
                // A server that refuses one refuses them all, for instance because a listener that stands still in a
                // transaction has let its queue of notifications fill up.
                var level = ex is PostgresException && _notifyWarnings.TryPass() ? LogLevel.Warning : LogLevel.Debug;
                SafeLog.Try((Logger: _logger, Level: level, Error: ex, Queue: queue), static state => state.Logger?.Log(
                    state.Level,
                    state.Error,
                    "The NOTIFY for a message on queue {Queue} has failed. The message is stored, and a subscriber finds it at its next poll. (At most one such failure a minute is a warning.)",
                    state.Queue));
            }
        }
        catch (NpgsqlException ex) when (ex.InnerException is AggregateException { InnerExceptions: [var ofTheInsert, ..] })
        {
            // Both were refused, as a standby does, and the driver makes one failure without a code of that.
            ExceptionDispatchInfo.Throw(ofTheInsert);
        }
    }

    // On a connection that has died without a word a statement takes until Npgsql's command timeout, 30 s, and
    // by then the lease is over (see DbSettlementLimits).
    private async ValueTask SettleAsync(Func<CancellationToken, Task> call, TimeSpan limit, string what)
        => await BoundedCall.RunAsync(token => OnPrimaryAsync(call(token)), limit, what, CancellationToken.None, Clock).ConfigureAwait(false);

    // Whether the row was still this claim's.
    private async Task<bool> AckAsync(Guid id, Guid lockId, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = $"{_planForTheseValues}DELETE FROM {MessageTable} WHERE id = @id AND lock_id = @lock_id;";
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("lock_id", lockId);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0;
    }

    // The heartbeat waits for one attempt only for a third of the lease, whatever becomes of the statement (see
    // BoundedCall), so that another one fits in.
    //
    // Only the row of a flow that waits gets a new place in the index: the columns that every renewal writes are in
    // none, so the other renewals leave the indexes alone.
    private async ValueTask<bool> RenewLeaseAsync(Guid id, Guid lockId, TimeSpan lockTimeout, int attempts, bool onlyWaits, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandTimeout = DbSettlementLimits.RenewalSeconds(lockTimeout);
        command.CommandText =
            $"""
            {_planForTheseValues}UPDATE {MessageTable}
            SET locked_until = now() + @lock_timeout,
                attempts = @attempts{(onlyWaits ? ", available_at = now() + @lock_timeout" : "")}
            WHERE id = @id AND lock_id = @lock_id;
            """;
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("lock_id", lockId);
        command.Parameters.AddWithValue("lock_timeout", lockTimeout);
        command.Parameters.AddWithValue("attempts", attempts);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0;
    }

    private async Task NakAsync(Guid id, Guid lockId, TimeSpan delay, int attempts, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        // No NOTIFY: after a handler failure the released row only becomes claimable once
        // RedeliveryDelay (validated positive) has passed, so a wake sent now would make every idle
        // subscriber of the queue, in every process, poll for a row none of them can claim yet. The
        // first poll tick after the row falls due picks it up. A stopping host releases with no delay
        // (WorkerIntakeGate): that row is claimable at once, and a peer finds it by polling too.
        command.CommandText =
            $"""
            {_planForTheseValues}UPDATE {MessageTable}
            SET available_at = now() + @delay,
                locked_until = NULL,
                lock_id = NULL,
                attempts = @attempts
            WHERE id = @id AND lock_id = @lock_id;
            """;
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("lock_id", lockId);
        command.Parameters.AddWithValue("delay", delay);
        command.Parameters.AddWithValue("attempts", attempts);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<bool> DeadLetterAsync(
        Guid id,
        Guid lockId,
        string sourceQueue,
        string payload,
        IReadOnlyDictionary<string, string> headers,
        Exception exception,
        bool deleteOriginal,
        CancellationToken cancellationToken)
    {
        var reason = DbDeadLetterReason.For(exception);
        if (!_options.DeadLetterEnabled)
        {
            if (deleteOriginal)
                await BuryAsync(id, lockId, sourceQueue, headers, reason).ConfigureAwait(false);
            return true;
        }

        try
        {
            if (!deleteOriginal)
            {
                var copyId = Guid.NewGuid();
                var copyHeaders = DeadLetterHeaders(headers, reason, sourceQueue);
                copyHeaders["AR-DeadLetter-Source-Id"] = id.ToString();
                var limits = new DbSettlementLimits(_options.LockTimeout);
                await DbDeadLetterCopy.WriteAsync(
                    () => SettleAsync(
                        token => InsertAsync(copyId, _options.DeadLetterQueue, payload, copyHeaders, reason, notify: false, token),
                        limits.Next(),
                        "The PostgreSQL transport's dead-letter write").AsTask(),
                    PostgreSqlTransientFaults.IsTransient,
                    _options.LockTimeout,
                    _options,
                    sourceQueue,
                    id,
                    "PostgreSQL",
                    _logger,
                    Clock,
                    stopping: cancellationToken).ConfigureAwait(false);
                return true;
            }

            // A claim whose lease has lapsed and whose row a peer has taken buries nothing, exactly as its ACK and its
            // release do nothing: that message is live and may yet succeed. Reported as no burial, so that the caller
            // does not log one; its release does nothing either.
            if (!await BuryAsync(id, lockId, sourceQueue, headers, reason).ConfigureAwait(false))
            {
                _logger?.LogWarning(
                    "PostgreSQL dead-letter for message {MessageId} from queue {SourceQueue} no-opped: the claim's lease had lapsed and the row was re-claimed.",
                    id,
                    sourceQueue);
                return false;
            }

            return true;
        }
        catch (Exception ex)
        {
            // Callers decide the redelivery consequence from the false return; log the cause here so
            // a failing dead-letter write is never silent.
            _logger?.LogError(
                ex,
                "Failed to write PostgreSQL dead-letter row for message {MessageId} from queue {SourceQueue}.",
                id,
                sourceQueue);
            return false;
        }
    }

    /// <summary>Makes a claimed row a dead letter, or removes it without <c>DeadLetterEnabled</c>.</summary>
    /// <returns>Whether the row was still this claim's.</returns>
    private Task<bool> BuryAsync(Guid id, Guid lockId, string sourceQueue, IReadOnlyDictionary<string, string> headers, string reason)
        => BoundedCall.RunAsync(
            token => OnPrimaryAsync(_options.DeadLetterEnabled
                ? MakeDeadLetterAsync(id, lockId, sourceQueue, headers, reason, token)
                : AckAsync(id, lockId, token)),
            new DbSettlementLimits(_options.LockTimeout).Next(),
            "The PostgreSQL transport's burial",
            CancellationToken.None,
            Clock);

    /// <summary>
    /// The row becomes the dead letter where it lies. So that has the message's own id, and the payload does not travel for it,
    /// however large it is.
    /// </summary>
    private async Task<bool> MakeDeadLetterAsync(
        Guid id, Guid lockId, string sourceQueue, IReadOnlyDictionary<string, string> headers, string reason, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        // created_at is the time of the burial, which is what DeadLetterRetention counts from.
        command.CommandText =
            $"""
            {_planForTheseValues}UPDATE {MessageTable}
            SET queue = @queue,
                headers_json = @headers_json,
                dead_letter_reason = @dead_letter_reason,
                created_at = now(),
                available_at = now(),
                locked_until = NULL,
                lock_id = NULL,
                attempts = 0
            WHERE id = @id AND lock_id = @lock_id;
            """;
        command.Parameters.AddWithValue("queue", _options.DeadLetterQueue);
        command.Parameters.Add("headers_json", NpgsqlDbType.Text).Value = AsyncResponseJson.Serialize(DeadLetterHeaders(headers, reason, sourceQueue));
        command.Parameters.AddWithValue("dead_letter_reason", DeadLetterReason(reason));
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("lock_id", lockId);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0;
    }

    /// <summary>
    /// The headers of a dead letter, without any U+0000. The server's JSON functions fail over one wherever it is in the document, and
    /// whoever wants to put the dead letter back asks them for its queue.
    /// </summary>
    private static Dictionary<string, string> DeadLetterHeaders(IReadOnlyDictionary<string, string> headers, string reason, string sourceQueue)
    {
        var deadHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, value) in headers)
            deadHeaders[WithoutNul(name)] = WithoutNul(value);
        deadHeaders["AR-DeadLetter-Reason"] = WithoutNul(Sanitize(reason));
        deadHeaders["AR-DeadLetter-Source-Queue"] = sourceQueue;
        return deadHeaders;
    }

    /// <summary>
    /// LISTENs on the transport's notification channel and invokes <paramref name="onNotification"/>
    /// for each wake. Every logical queue of every process shares the one channel and a publish
    /// NOTIFYs the queue it inserted into, so a listener that names its <paramref name="queue"/>
    /// is woken only for that queue; without it (<c>null</c>) every publish to any queue wakes it
    /// into a claim that finds nothing. <paramref name="onListening"/> runs once the LISTEN is
    /// established: a NOTIFY sent before that point never arrives.
    /// </summary>
    public Task ExecuteListenAsync(Func<Task> onNotification, CancellationToken cancellationToken, string? queue = null, Action? onListening = null)
        => OnPrimaryAsync(ListenAsync(onNotification, cancellationToken, queue, onListening));

    private async Task ListenAsync(Func<Task> onNotification, CancellationToken cancellationToken, string? queue, Action? onListening)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        using var driver = new DbDriverToken(cancellationToken);
        // Not `await using`: the release below owns disposal, and may finish it after this returns.
        var connection = await _dataSource.OpenConnectionAsync(driver.Token).ConfigureAwait(false);
        connection.Notification += (_, e) =>
        {
            if (IsWakeFor(queue, e.Payload))
                _ = onNotification();
        };
        var listening = false;
        try
        {
            await using (var command = connection.CreateCommand())
            {
                command.CommandText = $"LISTEN {Quote(_options.NotificationChannel)};";
                await command.ExecuteNonQueryAsync(driver.Token).ConfigureAwait(false);
            }

            listening = true;
            onListening?.Invoke();

            while (!cancellationToken.IsCancellationRequested)
                await connection.WaitAsync(driver.Token).ConfigureAwait(false);
        }
        finally
        {
            // Every supervised-attempt restart cancels this wait, and Npgsql keeps the connector
            // usable after a cancelled WaitAsync: with No Reset On Close=true (which the application
            // may have set on its data source) nothing else DISCARDs the LISTEN, so each restart
            // would return one more still-listening connection to the pool, every one of them
            // receiving every transport NOTIFY. Bounded, so a half-open socket cannot hold the
            // restart (see PostgreSqlListenConnection); never replaces an unwinding fault.
            await PostgreSqlListenConnection.ReleaseAsync(_dataSource, connection, listening, _logger).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether a NOTIFY payload is a wake for <paramref name="queue"/>. The payload is the queue
    /// name a publish inserted into, compared ordinally like the queue column itself; a listener
    /// that names no queue keeps every wake. An EMPTY payload wakes every listener: it is what a
    /// foreign producer's bare <c>NOTIFY channel</c> sends, and the reply-target contract publishes
    /// the channel without promising a payload — such a producer must not be demoted to polling.
    /// </summary>
    internal static bool IsWakeFor(string? queue, string payload)
        => queue is null || payload.Length == 0 || string.Equals(payload, queue, StringComparison.Ordinal);

    /// <summary>
    /// One bounded batch of the dead-letter retention prune (<see cref="DbDeadLetterPrune"/> throttles,
    /// drains, and guards it). Bounded like every other relational prune: dead letters are kept forever
    /// by default, so the first time an operator enables <c>DeadLetterRetention</c>, one unbounded
    /// DELETE over the backlog could outrun the command timeout, roll back, and be retried every minute
    /// without ever shrinking it — holding one publish for the whole timeout each time.
    /// </summary>
    private async Task<int> PruneDeadLetterBatchAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = _planForTheseValues + DeadLetterPruneSql(MessageTable);
        command.Parameters.AddWithValue("queue", _options.DeadLetterQueue);
        command.Parameters.AddWithValue("retention", retention);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private Task<int> PruneOnPrimaryAsync(TimeSpan retention, CancellationToken cancellationToken)
        => OnPrimaryAsync(PruneDeadLetterBatchAsync(retention, cancellationToken));

    /// <summary>
    /// The bounded dead-letter prune statement (durable-flow-store <c>ctid … LIMIT</c> shape). It
    /// skips rows another session has locked, so that a publish waiting for its prune is not held up
    /// until the command timeout by somebody else's open transaction (a dead letter being replayed,
    /// say).
    /// </summary>
    internal static string DeadLetterPruneSql(string messageTable)
        => $"""
           DELETE FROM {messageTable}
           WHERE ctid IN (
               SELECT ctid FROM {messageTable}
               WHERE queue = @queue AND created_at < now() - @retention
               LIMIT {OpportunisticPrune.BatchSize}
               FOR UPDATE SKIP LOCKED);
           """;

    // Lenient by contract (see DbTransportHeaders): this runs after the claim already committed
    // attempts+1/lock_id, so rejecting any JSON the column legally holds would create an
    // unkillable poison row.
    private static IReadOnlyDictionary<string, string> DeserializeHeaders(string json)
        => DbTransportHeaders.Materialize(json);

    private static string Sanitize(string value) => value.Replace('\r', ' ').Replace('\n', ' ');

    /// <summary>
    /// The failure text (see <see cref="DbDeadLetterReason"/>) bound into the <c>text</c> column
    /// <c>dead_letter_reason</c>, with any U+0000 replaced by U+FFFD: PostgreSQL <c>text</c> rejects a
    /// NUL character outright (SQLSTATE 22021) whatever the JSON columns' type, so a failure whose
    /// message carries one could never be dead-lettered — and after an early ACK the job would be lost
    /// with only an Error log.
    /// </summary>
    internal static string DeadLetterReason(string message) => WithoutNul(message);

    private static string WithoutNul(string text) => text.Replace('\0', '\uFFFD');

    // Interpolated into DDL: literal braces cannot appear directly inside the interpolated raw string.
    private const string EmptyJsonObjectLiteral = "'{}'";

    /// <summary>
    /// Stable 64-bit advisory-lock key for serializing schema creation. Must be byte-for-byte identical
    /// to the channel store's algorithm/discriminator so that, for a shared schema, the channel and
    /// transport take the same lock and never race each other on CREATE SCHEMA.
    /// </summary>
    internal static long SchemaAdvisoryLockKey(string schemaName) => PostgreSqlDdlGuard.SchemaLockKey(schemaName);

    /// <summary>
    /// The advisory key the one-time table work (the jsonb rewrite, an index build) runs under,
    /// after the schema-shared DDL has released <see cref="SchemaAdvisoryLockKey"/> (see
    /// <see cref="PostgreSqlDdlGuard.TableLockKey"/>).
    /// </summary>
    internal static long TableAdvisoryLockKey(string schemaName, string table) => PostgreSqlDdlGuard.TableLockKey(schemaName, table);

    private static string Quote(string identifier) => "\"" + identifier + "\"";

    // Suffix space is RESERVED before capping; see RelationalNamePlan.DerivedName for why and for
    // the single implementation this and the SQL Server / channel stores all share.
    internal static string IndexName(string table, string suffix)
        => RelationalNamePlan.DerivedName(table, $"_{suffix}_idx", identifierCap: 63);

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(0, StringComparer.OrdinalIgnoreCase);
}
