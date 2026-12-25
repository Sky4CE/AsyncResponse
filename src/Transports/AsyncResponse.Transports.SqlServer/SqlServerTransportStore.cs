using AsyncResponse.Internal;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Data;
using System.Runtime.CompilerServices;

namespace AsyncResponse.Transports.SqlServer;

internal enum SqlServerSubscriberRole
{
    Worker,
    ResponseIngress
}

/// <summary>A claimed SQL Server transport row, decoupled from SqlClient types for dispatch tests.</summary>
/// <remarks>
/// <c>RenewAsync</c> extends the claim's lease (<c>locked_until</c>) by the original lock timeout,
/// fenced on the claim's <c>lock_id</c>, abandoning the attempt when its token fires (the heartbeat
/// bounds every attempt so a hung one is retried inside the lease); it returns <c>false</c> when the fence no longer matches
/// (the lease lapsed and another subscriber re-claimed the row). It and <c>NakAsync</c> write what <see cref="Count"/> says.
/// </remarks>
internal sealed record SqlServerTransportDelivery(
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

/// <summary>Small SQL adapter for the SQL Server transport queue table.</summary>
internal sealed class SqlServerTransportStore : IDisposable
{
    // SQL Server duplicate-key error numbers: 2627 = PRIMARY KEY/UNIQUE constraint violation,
    // 2601 = unique index violation. A concurrent retry of the same idempotent publish can lose the
    // WHERE NOT EXISTS race; the duplicate is the outcome the caller asked for, not a failure.
    private const int PrimaryKeyViolation = 2627;
    private const int UniqueIndexViolation = 2601;

    // "Lock request time out period exceeded": the dequeue-index build's LOCK_TIMEOUT lapsed.
    private const int LockRequestTimeout = 1222;

    // The transaction was rolled back as the victim of a deadlock.
    private const int DeadlockVictim = 1205;

    // The driver's own number for a command that ran into its timeout.
    private const int TimeoutExpired = -2;

    // No plan can do what the hints of the statement ask for. It was not run.
    private const int NoPlanForTheHints = 8622;

    /// <summary>What <c>nvarchar</c> takes for a UTF-16 code unit, which is what <c>MaxInboundMessageChars</c> counts.</summary>
    private const int BytesPerChar = 2;

    /// <summary>How often a claim that has collided with another is made at once, all in all.</summary>
    private const int MaxClaimTries = 10;

    // Interpolated into DDL: literal braces cannot appear directly inside the interpolated raw string.
    private const string EmptyJsonObject = "{}";

    /// <summary>
    /// An EXACT queue-name predicate — the only kind this table can be filtered by safely, because
    /// its three logical queues share one table and are told apart by nothing but this column.
    /// <c>queue = @queue</c> alone is not exact in two independent ways: SQL Server pads the shorter
    /// operand of an equality comparison with spaces (under EVERY collation, binary ones included),
    /// so <c>'worker '</c> answers a query for <c>'worker'</c>; and on a table whose queue column
    /// has the server's default collation, as a hand-written migration or an older table may have
    /// it, the comparison also folds case, accent, and width.
    /// <para>
    /// The second comparison closes both. Appending a non-blank sentinel to each side makes the last
    /// character non-blank, so the padding SQL Server may add cannot bridge two different strings —
    /// <c>'worker .'</c> versus <c>'worker. '</c> differ at the seventh character — and the explicit
    /// collation makes the comparison ordinal whatever the column's own collation is. The first
    /// comparison is kept as the seekable driver, so the claim index is still used and this only
    /// filters the rows it returns.
    /// </para>
    /// <para>
    /// Keep this shape. The more obvious <c>DATALENGTH(queue) = DATALENGTH(@queue)</c> silently
    /// matches NOTHING on a <c>varchar</c> column, because byte counts are meaningless across types,
    /// and the explicit collation on the driver comparison would cost the index seek on a
    /// case-folding column. This form is exact and keeps its Index Seek on <c>nvarchar</c> columns,
    /// binary or case-insensitive, and on <c>varchar</c> columns alike.
    /// </para>
    /// <para>
    /// Exactness belongs HERE rather than in a post-claim re-check: a row the query returns has
    /// already been claimed, and releasing it leaves it first in line for the very next poll, which
    /// starves every valid row behind it.
    /// </para>
    /// </summary>
    private const string ExactQueueMatch =
        "queue = @queue AND queue + N'.' = @queue + N'.' COLLATE Latin1_General_100_BIN2";

    private readonly SqlServerConnections _connections;
    private readonly string _callersConnectionString;
    private readonly CommandBehavior _documentRead;
    private readonly SqlServerFormerPrimary _formerPrimary;
    private readonly SqlServerAsyncResponseTransportOptions _options;
    private readonly ILogger<SqlServerTransportStore>? _logger;
    private readonly SemaphoreSlim _ensureGate = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private bool _created;
    private Task? _ensureAttempt;
    private DdlBackoff? _ddlBackoff;
    private long _lastDeadLetterPruneStamp;

    public SqlServerTransportStore(
        IOptions<SqlServerAsyncResponseTransportOptions> options,
        ILogger<SqlServerTransportStore>? logger = null)
    {
        _options = options.Value;
        _logger = logger;
        SqlServerTransportOptionsValidator.ValidateCommon(_options);
        _callersConnectionString = _options.ConnectionString!;
        _connections = new SqlServerConnections(_callersConnectionString);
        _documentRead = SqlServerLargeText.BehaviorFor(_callersConnectionString);
        _formerPrimary = new SqlServerFormerPrimary([.. _connections.Pools, _callersConnectionString]);
        Schema = Quote(_options.SchemaName);
        MessageTable = $"{Schema}.{Quote(_options.MessageTable)}";
        _lifetimeToken = _lifetime.Token;
    }

    public string Schema { get; }
    public string MessageTable { get; }

    /// <summary>
    /// Raised after a row is inserted, with the logical queue name. Same-process subscribers use it
    /// to wake immediately instead of waiting out their empty-poll delay; SQL Server has no
    /// LISTEN/NOTIFY, so cross-process wakes rely on polling. Neither a NAK nor a delayed publish
    /// raises it (see <see cref="WakesSubscribers"/>): after a handler failure, as after a delayed
    /// publish, the row is not claimable until its delay has passed, so a wake would only send
    /// every same-process subscriber into a claim that finds nothing. A stopping host's NAK carries
    /// no delay, but the subscribers a wake could reach are stopping too; a peer finds that row by
    /// polling.
    /// </summary>
    public event Action<string?>? MessagePublished;

    /// <summary>
    /// The clock of the startup-DDL retry-after window (see <see cref="DdlLockTimeoutBackoff"/>), of the age of a
    /// claim and of the time limits on a settlement (test seam).
    /// </summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// Ensures the queue table exists — and, when this store owns the schema, is indexed — before the
    /// first statement that needs it. One attempt runs at a time, shared by every caller that arrives
    /// while it runs, and it runs under the store's own lifetime, not a caller's token. The attempt
    /// can be the hour-bounded first index build on an existing table. After a retry-after window a
    /// publish reaches the gate first as often as the subscriber does, and its request token could
    /// fire partway: that would cancel and roll the attempt back after the table's writes had been
    /// blocked all that time, for the next caller to start from scratch. A caller's token bounds only
    /// its own wait; the attempt is bounded by its command timeouts and the store's disposal.
    /// </summary>
    public async Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
    {
        if (_created)
            return;

        ThrowIfDdlBackingOff();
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
                ThrowIfDdlBackingOff();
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
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        if (!_options.AutoCreateSchema)
        {
            // Operator-managed schema: no DDL and no DDL lock, but catalog verification all the
            // same — an operator-provisioned queue table whose payload_json, headers_json, or
            // timestamp columns have the wrong shape breaks every insert or silently reorders
            // the timestamps this store compares, which is exactly what verification exists to
            // catch. An absent object is fine: the migration has not run yet, the first query
            // surfaces a clear SQL Server error (the documented "create it yourself, later"
            // workflow), and _created stays unlatched so a later operation re-verifies once the
            // migration lands.
            if (!await ObjectExistsAsync(connection, cancellationToken).ConfigureAwait(false))
            {
                if (await IsReadOnlyAsync(connection, cancellationToken).ConfigureAwait(false))
                    throw _formerPrimary.Refuse($"Whether the queue table '{_options.SchemaName}.{_options.MessageTable}' exists");
                return;
            }

            await VerifyRelationsAsync(connection, transaction: null, selfCreated: false, cancellationToken).ConfigureAwait(false);
            await WarnIfClaimIndexMissingAsync(connection, cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        // The catalog first, and no DDL when it lacks nothing. Every host comes by here at its first use, and one that
        // stands still while it has the schema's lock would keep all others from using the transport.
        if (await IsCompleteAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            _created = true;
            return;
        }

        // 1. The schema-shared DDL — the schema and the table, nothing whose run time grows with
        //    the table — under the schema's application lock, shared with the channel and
        //    durable-flow stores. Serialize schema creation across processes: the IF-NOT-EXISTS
        //    guards are not atomic against a concurrent create of the same object, so two instances
        //    starting together both pass the existence check and collide on the catalog (error
        //    2714/2627); the lock lets one instance build the schema while the rest wait and then
        //    find it already present.
        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
        {
            await using (var lockCommand = ApplicationLockCommand(connection, transaction, SchemaLockResource(_options.SchemaName), lockTimeoutMilliseconds: 60000))
                await lockCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                await using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText =
                    $"""
                    IF SCHEMA_ID(N'{_options.SchemaName}') IS NULL
                        EXEC(N'CREATE SCHEMA {Schema}');

                    IF OBJECT_ID(N'{MessageTable}', N'U') IS NULL
                    CREATE TABLE {MessageTable} (
                        id uniqueidentifier NOT NULL PRIMARY KEY NONCLUSTERED,
                        queue nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL,
                        payload_json nvarchar(max) NOT NULL,
                        headers_json nvarchar(max) NOT NULL DEFAULT N'{EmptyJsonObject}',
                        created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
                        available_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
                        locked_until datetime2 NULL,
                        lock_id uniqueidentifier NULL,
                        attempts int NOT NULL DEFAULT 0,
                        dead_letter_reason nvarchar(max) NULL
                    );
                    """;
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException ex)
            {
                // The batch can break BEFORE the verification below runs: a name held by a view
                // fails the CREATE outright with error 2714. Run the same catalog checks now, on a
                // fresh connection (the objects in question are somebody else's and already
                // committed) after rolling this transaction back, so the operator gets the precise
                // reason.
                await SqlServerRelationVerifier.ThrowDiagnosedCollisionAsync(
                    OpenConnectionAsync,
                    ex,
                    transaction,
                    _options.SchemaName,
                    "transport",
                    ExpectedObjects(selfCreated: true),
                    cancellationToken).ConfigureAwait(false);
                throw;
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        // 2. The index builds, only for an absent index, in a transaction of their own under an
        //    application lock scoped to this table. The dequeue index is (queue, available_at,
        //    created_at) and the claim orders by exactly that tail, so a claim is one ordered index
        //    descent that stops at the first unleased row. Keep the two alike. With another column
        //    between available_at and created_at, or an ORDER BY created_at, the index cannot serve
        //    the ordering past the available_at range: on every claim the plan would sort the whole
        //    ready set (U-locking every row it scans under UPDLOCK/READPAST, so competing claimers
        //    skip them all and sleep EmptyPollDelay) or walk created_idx with lookups through every
        //    older row of the OTHER logical queues (retained dead letters, delayed jobs), and
        //    draining a burst would cost its square. An older table can still have a
        //    "<table>_claim_idx": nothing reads it, and nothing here drops it (see
        //    docs/sqlserver.md).
        //
        //    On a table that has rows already, a first build is an offline CREATE INDEX over every
        //    one of them, holding a table S lock that blocks every write for as long as it runs (see
        //    IndexBuildSql) — up to an hour. Under the schema-wide lock it would keep every host
        //    starting meanwhile from initializing ANY AsyncResponse store on the schema, the channel
        //    and flow store included; under this one only this table's own builders wait. The index
        //    state is read only once the lock is held: another host may have built an index
        //    meanwhile, and a catalog read racing its uncommitted build would block on the build's
        //    metadata lock for the whole command timeout, where the lock wait fails fast instead.
        var readyIndex = IndexName(_options.MessageTable, "ready");
        var createdIndex = IndexName(_options.MessageTable, "created");
        await using var buildTransaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var tableLockRunning = false;
        var tableDdlRunning = false;
        try
        {
            await using (var lockCommand = ApplicationLockCommand(connection, buildTransaction, TableLockResource(_options.SchemaName, _options.MessageTable), DdlLockTimeoutMilliseconds))
            {
                tableLockRunning = true;
                await lockCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                tableLockRunning = false;
            }

            var buildReady = !await IndexExistsAsync(connection, buildTransaction, readyIndex, cancellationToken).ConfigureAwait(false);
            var buildCreated = !await IndexExistsAsync(connection, buildTransaction, createdIndex, cancellationToken).ConfigureAwait(false);
            if (buildReady || buildCreated)
            {
                await using var build = LongRunningDdlCommand(
                    IndexBuildSql(MessageTable, buildReady ? readyIndex : null, buildCreated ? createdIndex : null), connection, buildTransaction);
                tableDdlRunning = true;
                await build.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                tableDdlRunning = false;
            }

            await buildTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex)
        {
            // A name held by another component's table suppresses the guarded CREATE TABLE and
            // the index build then hits the wrong table: diagnose it precisely, as above — a
            // collision fails at once, holding nothing, and its message is what the operator
            // needs on every attempt, so it latches nothing.
            await SqlServerRelationVerifier.ThrowDiagnosedCollisionAsync(
                OpenConnectionAsync,
                ex,
                buildTransaction,
                _options.SchemaName,
                "transport",
                ExpectedObjects(selfCreated: true),
                cancellationToken).ConfigureAwait(false);

            // ANY other failure of the build latches the retry-after window, not just a lock
            // timeout: a build that fails on a full log (9002) or filegroup (1105), or outruns its
            // command timeout, blocks the table's writes for as long as it runs, and without the
            // latch every later operation of every host would run it again at once. The
            // table-scoped application lock latches only when it was not granted (see
            // LatchesOnTableLockFailure): that step runs on every auto-create start, and a
            // transient connection fault landing on it holds nothing, but latched it would fail
            // every operation of the host for 30–60 s with an error no retry policy retries. Only
            // the store's disposal cancels the attempt (see EnsureCreatedAsync), which latches
            // nothing.
            if (!cancellationToken.IsCancellationRequested
                && (tableDdlRunning || (tableLockRunning && LatchesOnTableLockFailure(ex))))
                BackOffDdlAfterTableWorkFailure(ex);
            throw;
        }

        // Verified AFTER the commits, on the same connection but outside any transaction. The
        // checks read the catalog, and a transaction that has just run DDL still holds
        // schema-modification locks — catalog reads under those deadlock (error 1205) against
        // this store's own live traffic, which is already polling by the time a later
        // EnsureCreated re-runs. Correctness does not need the transaction: the application
        // locks serialized the DDL, and what these checks look for is somebody ELSE'S committed
        // object occupying a name, never our own uncommitted work. The existence guards above only
        // ask "is there a user table / an index with this name", so another component's table
        // silently suppresses creation and a view or synonym makes the CREATE fail with raw error
        // 2714 — which is what this catches.
        await VerifyRelationsAsync(connection, transaction: null, selfCreated: true, cancellationToken).ConfigureAwait(false);
        _created = true;
    }

    /// <summary>
    /// Whether the table and both of its indexes are there, verified as after the DDL. While another host builds an index,
    /// the catalog's rows about it are locked. That ends the look, and the steps behind it say what is the matter.
    /// </summary>
    private async Task<bool> IsCompleteAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await SetLockTimeoutAsync(DdlLockTimeoutMilliseconds).ConfigureAwait(false);
        try
        {
            if (await ObjectExistsAsync(connection, cancellationToken).ConfigureAwait(false)
                && await IndexExistsAsync(connection, transaction: null, IndexName(_options.MessageTable, "ready"), cancellationToken).ConfigureAwait(false)
                && await IndexExistsAsync(connection, transaction: null, IndexName(_options.MessageTable, "created"), cancellationToken).ConfigureAwait(false))
            {
                await VerifyRelationsAsync(connection, transaction: null, selfCreated: true, cancellationToken).ConfigureAwait(false);
                return true;
            }
        }
        catch (SqlException ex) when (ex.Number == LockRequestTimeout)
        {
        }

        // The connection goes on to the DDL.
        await SetLockTimeoutAsync(-1).ConfigureAwait(false);
        return false;

        async Task SetLockTimeoutAsync(int milliseconds)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = $"SET LOCK_TIMEOUT {milliseconds};";
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// <c>sp_getapplock</c> on <paramref name="resource"/>, owned by <paramref name="transaction"/>;
    /// a lock it cannot take within <paramref name="lockTimeoutMilliseconds"/> fails the batch with
    /// error <see cref="ApplicationLockFailed"/>.
    /// </summary>
    private static SqlCommand ApplicationLockCommand(SqlConnection connection, SqlTransaction transaction, string resource, int lockTimeoutMilliseconds)
    {
        var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            DECLARE @lock_result int;
            EXEC @lock_result = sp_getapplock
                @Resource = @lock_resource,
                @LockMode = 'Exclusive',
                @LockOwner = 'Transaction',
                @LockTimeout = {lockTimeoutMilliseconds};
            IF @lock_result < 0
                THROW {ApplicationLockFailed}, N'Failed to acquire the AsyncResponse DDL application lock.', 1;
            """;
        command.Parameters.AddWithValue("@lock_resource", resource);
        return command;
    }

    // The error the application-lock batch THROWs when sp_getapplock does not grant the lock.
    private const int ApplicationLockFailed = 51000;

    /// <summary>
    /// Whether a failure of the table-scoped application-lock step latches the retry-after window:
    /// only a lock wait lost — the batch's own "not granted" (<see cref="ApplicationLockFailed"/>)
    /// or a lock timeout (1222) — and never a transient connection fault (severity ≥ 20, a reset
    /// or aborted transport, an Azure failover error), which took nothing and is worth retrying at
    /// once.
    /// </summary>
    internal static bool LatchesOnTableLockFailure(SqlException ex)
        => ex.Class < 20 && ex.Number switch
        {
            // 1222 is itself in the transient set: it is the lock wait, not a connection fault.
            LockRequestTimeout => true,
            ApplicationLockFailed => !SqlServerTransientFaults.IsTransient(ex),
            _ => false,
        };

    /// <summary>
    /// Latches the retry-after window for a failed table-work statement (the table-scoped
    /// application lock or the index build) and logs it: a lock wait lost — the build's
    /// <c>LOCK_TIMEOUT</c> (1222) or the table-scoped application lock, held by another host's build —
    /// as a lock wait, anything else as a failed build.
    /// </summary>
    internal TimeSpan BackOffDdlAfterTableWorkFailure(SqlException ex)
    {
        if (ex.Number is LockRequestTimeout or ApplicationLockFailed)
        {
            var retryAfter = BackOffDdlAfterLockTimeout(ex);
            if (_logger is { } lockLogger)
            {
                SafeLog.Try(() => lockLogger.LogWarning(
                    ex,
                    "SQL Server transport startup DDL on {Schema}.{Table} could not take its table lock within {LockTimeoutMs} ms " +
                    "(another session holds a conflicting lock, or another host is building the table's indexes); nothing was " +
                    "changed. This host retries it in {RetryAfter}, and its transport operations fail at once until then.",
                    _options.SchemaName,
                    _options.MessageTable,
                    DdlLockTimeoutMilliseconds,
                    retryAfter));
            }

            return retryAfter;
        }

        var window = BackOffDdl(ex, lockWait: false);
        if (_logger is { } logger)
        {
            SafeLog.Try(() => logger.LogWarning(
                ex,
                "SQL Server transport index build on {Schema}.{Table} failed (error {Number}) and was rolled back — a full log or " +
                "filegroup, or a build that outran its command timeout, are the usual causes. This host retries it in " +
                "{RetryAfter}, and its transport operations fail at once until then.",
                _options.SchemaName,
                _options.MessageTable,
                ex.Number,
                window));
        }

        return window;
    }

    private async Task<bool> IndexExistsAsync(SqlConnection connection, SqlTransaction? transaction, string index, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.indexes WHERE name = @index AND object_id = OBJECT_ID(@table)) THEN 1 ELSE 0 END;";
        command.Parameters.AddWithValue("@index", index);
        command.Parameters.AddWithValue("@table", MessageTable);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1;
    }

    /// <summary>
    /// The index-build batch (run by <see cref="EnsureCreatedAsync"/> through
    /// <see cref="LongRunningDdlCommand"/>, only when an index is absent), building whichever of the dequeue
    /// index (<paramref name="readyIndex"/>) and the <c>created_at</c> index
    /// (<paramref name="createdIndex"/>) is not null. Both belong here: on an existing table either is an
    /// offline build over every retained row, and one left in the short batch, under SqlClient's 30 s default
    /// and with no lock bound, would time out (-2, which latches nothing there), roll back, and be run again
    /// by every later operation. Its lock WAIT is bounded (<see cref="DdlLockTimeoutMilliseconds"/>): while a
    /// build's S request waits behind in-flight writers, every later write to the table queues behind it, so
    /// the wait is a queue outage. The session setting is restored in the same batch (a lock-timeout error
    /// ends only its statement), before the post-commit verification reuses the connection. The guards stay:
    /// an operator's concurrent <c>ONLINE</c> build may land between the existence check and this batch.
    /// </summary>
    internal static string IndexBuildSql(string messageTable, string? readyIndex, string? createdIndex)
    {
        var sql = new System.Text.StringBuilder($"SET LOCK_TIMEOUT {DdlLockTimeoutMilliseconds};\n");
        if (readyIndex is not null)
        {
            sql.Append(
                $"""
                IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{readyIndex}' AND object_id = OBJECT_ID(N'{messageTable}'))
                    CREATE INDEX {Quote(readyIndex)}
                        ON {messageTable} (queue, available_at, created_at);

                """);
        }

        if (createdIndex is not null)
        {
            sql.Append(
                $"""
                IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{createdIndex}' AND object_id = OBJECT_ID(N'{messageTable}'))
                    CREATE INDEX {Quote(createdIndex)}
                        ON {messageTable} (created_at);

                """);
        }

        sql.Append("SET LOCK_TIMEOUT -1;\n");
        return sql.ToString();
    }

    /// <summary>
    /// The index builds' lock-wait bound, in milliseconds (PostgreSQL <c>DdlLockTimeout</c> parity):
    /// long enough to outwait the transport's own single-statement writes, and under the
    /// lease-renewal beat (<c>LockTimeout</c>/3, 10 s by default) so no running handler's renewal
    /// lapses behind a waiting build. On a genuinely busy table — a long transaction, an index
    /// rebuild, a bulk load holding a conflicting lock — the build fails fast instead, changing
    /// nothing, and <see cref="DdlLockTimeoutBackoff"/> paces the retries. It also bounds the wait
    /// for the table-scoped application lock another host holds while it builds.
    /// </summary>
    internal const int DdlLockTimeoutMilliseconds = 5000;

    /// <summary>
    /// The shortest retry-after window a failed startup-DDL attempt latches; the actual window is
    /// jittered up to twice this (30–60 s). Without it the next operation on the host would start the
    /// next attempt at once. A lock held for minutes would then stall the whole queue in back-to-back
    /// 5 s cycles, every host's writes queued behind each attempt's lock request, and a build that
    /// fails for another reason would run again, write block and all, on every operation. 30 s keeps
    /// one host's attempts to a small fraction of the table's time; the jitter keeps a fleet started
    /// together from retrying in lockstep (the application lock would chain their waits back to
    /// back), and the 60 s ceiling bounds how long this host stays unable to publish or claim once
    /// the cause is gone.
    /// </summary>
    internal static readonly TimeSpan DdlLockTimeoutBackoff = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The command timeout of DDL whose run time grows with the table — the first build of an index
    /// on an existing one — in seconds. Not SqlClient's 30 s default: the build is one-time, and one
    /// that outruns it would roll back and start over at the next attempt, blocking writes for
    /// another full timeout each time and never finishing. Not unbounded either: a connection that
    /// never answers would leave every later operation on the host waiting behind it. An hour is an
    /// order of magnitude past what a queue table's index build takes; a larger table gets the index
    /// ahead of the rollout (docs/sqlserver.md).
    /// </summary>
    internal const int LongRunningDdlCommandTimeoutSeconds = 3600;

    /// <summary>
    /// A command for DDL whose run time grows with the table (see
    /// <see cref="LongRunningDdlCommandTimeoutSeconds"/>). Its lock wait stays bounded by the batch's
    /// own <c>SET LOCK_TIMEOUT</c> (<see cref="IndexBuildSql"/>).
    /// </summary>
    internal static SqlCommand LongRunningDdlCommand(string sql, SqlConnection? connection = null, SqlTransaction? transaction = null)
        => new(sql, connection, transaction) { CommandTimeout = LongRunningDdlCommandTimeoutSeconds };

    /// <summary>
    /// Latches this store's retry-after window after the startup DDL lost a lock wait (see
    /// <see cref="DdlLockTimeoutBackoff"/>) and returns its length. Until it ends,
    /// <see cref="EnsureCreatedAsync"/> fails at once — no connection, no transaction, no lock
    /// request queued ahead of the other hosts' writes.
    /// </summary>
    internal TimeSpan BackOffDdlAfterLockTimeout(Exception cause) => BackOffDdl(cause, lockWait: true);

    private TimeSpan BackOffDdl(Exception cause, bool lockWait)
    {
        var window = DdlLockTimeoutBackoff + TimeSpan.FromTicks(Random.Shared.NextInt64(DdlLockTimeoutBackoff.Ticks));
        Volatile.Write(ref _ddlBackoff, new DdlBackoff(Clock.GetTimestamp(), window, cause, lockWait));
        return window;
    }

    private void ThrowIfDdlBackingOff()
    {
        if (Volatile.Read(ref _ddlBackoff) is not { } backoff)
            return;

        var remaining = backoff.Window - Clock.GetElapsedTime(backoff.StartedAt);
        if (remaining <= TimeSpan.Zero)
            return;

        if (backoff.LockWait)
        {
            throw new InvalidOperationException(
                $"The SQL Server transport's startup DDL on '{_options.SchemaName}.{_options.MessageTable}' could not take its table " +
                $"lock within {DdlLockTimeoutMilliseconds} ms: another session holds a conflicting lock on the table (a long-running " +
                "transaction, an index rebuild, a bulk load — find it in sys.dm_tran_locks joined to sys.dm_exec_sessions), or " +
                $"another host is building the table's indexes. Nothing was changed. This host retries it in {Math.Ceiling(remaining.TotalSeconds):0} s " +
                "— every attempt queues every write to the queue table, on every host, behind its lock request — and its transport " +
                "operations fail until the DDL succeeds; see docs/sqlserver.md.",
                backoff.Cause);
        }

        throw new InvalidOperationException(
            $"The SQL Server transport's index build on '{_options.SchemaName}.{_options.MessageTable}' failed and was rolled back " +
            "(the inner exception is the server's error): a full transaction log or filegroup, or a build that outran its command " +
            $"timeout. This host retries it in {Math.Ceiling(remaining.TotalSeconds):0} s — each attempt blocks every write to the " +
            "queue table, on every host, for as long as it runs — and its transport operations fail until the DDL succeeds; see " +
            "docs/sqlserver.md.",
            backoff.Cause);
    }

    private sealed record DdlBackoff(long StartedAt, TimeSpan Window, Exception Cause, bool LockWait);

    private Task VerifyRelationsAsync(SqlConnection connection, SqlTransaction? transaction, bool selfCreated, CancellationToken cancellationToken)
        => SqlServerRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "transport",
            ExpectedObjects(selfCreated),
            cancellationToken);

    /// <summary>
    /// Reports whether ANY object occupies the configured queue-table name (any kind: a view or
    /// foreign component's object must reach verification, which names the precise wrong-kind
    /// reason instead of skipping the checks). The catalog's own collation decides case matching,
    /// exactly as the server resolves the runtime identifier.
    /// </summary>
    private async Task<bool> ObjectExistsAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText =
            """
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM sys.objects o
                JOIN sys.schemas s ON s.schema_id = o.schema_id
                WHERE s.name = @schema AND o.name = @table) THEN 1 ELSE 0 END;
            """;
        command.Parameters.AddWithValue("@schema", _options.SchemaName);
        command.Parameters.AddWithValue("@table", _options.MessageTable);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1;
    }

    private static async Task<bool> IsReadOnlyAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = SqlServerFormerPrimary.IsReadOnlySql;
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /// <summary>
    /// Operator-managed schema: warns (read-only, never fails) when no index on the queue table can
    /// serve the claim (PostgreSQL / MongoDB parity). Without one every claim scans or sorts under
    /// UPDLOCK, per poll tick, per subscriber — with no error and no log line. Indexes stay the
    /// operator's (performance, not correctness), so the check is by KEY, not name
    /// (<see cref="DequeueIndexQuery"/>); a catalog that cannot be read (no VIEW DEFINITION) skips it.
    /// </summary>
    private async Task WarnIfClaimIndexMissingAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        bool present;
        try
        {
            await using var command = connection.CreateCommand();
            command.CommandText = DequeueIndexQuery;
            command.Parameters.AddWithValue("@table", MessageTable);
            present = (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (_logger is { } debugLogger)
                SafeLog.Try(() => debugLogger.LogDebug(ex, "Skipping the dequeue-index check for the operator-managed SQL Server transport table; the catalog could not be read."));
            return;
        }

        if (present || _logger is not { } logger)
            return;

        SafeLog.Try(() => logger.LogWarning(
            "SQL Server transport table {Schema}.{Table} has no usable index keyed (queue, available_at, created_at) — the claim's " +
            "order — and AutoCreateSchema is disabled. A table carrying only the {ClaimIndex} of an earlier version (queue, available_at, " +
            "locked_until, created_at) cannot serve that order: every claim sorts the ready set under UPDLOCK on every poll tick — " +
            "performance only; create the dequeue index over (queue, available_at, created_at) as described in docs/sqlserver.md.",
            _options.SchemaName,
            _options.MessageTable,
            IndexName(_options.MessageTable, "claim")));
    }

    /// <summary>
    /// Whether the queue table carries an index that serves the claim's
    /// <c>ORDER BY available_at, created_at</c> behind its queue equality: a usable (enabled, real,
    /// unfiltered) index whose first three keys are exactly <c>queue</c>, <c>available_at</c>,
    /// <c>created_at</c>, ascending — whatever its name. An index that merely leads on <c>queue</c>
    /// is not enough. An older table's <c>_claim_idx</c> over (queue, available_at, locked_until,
    /// created_at) has <c>locked_until</c> between the two sort columns, which forces a Top-N sort
    /// that U-locks every ready row it scans; and a disabled index serves nothing.
    /// </summary>
    internal const string DequeueIndexQuery =
        """
        SELECT CASE WHEN EXISTS (
            SELECT 1
            FROM sys.indexes i
            WHERE i.object_id = OBJECT_ID(@table)
              AND i.is_disabled = 0 AND i.is_hypothetical = 0 AND i.has_filter = 0
              AND (SELECT COUNT(*)
                   FROM sys.index_columns ic
                   JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                   WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_descending_key = 0
                     AND ((ic.key_ordinal = 1 AND c.name = N'queue')
                       OR (ic.key_ordinal = 2 AND c.name = N'available_at')
                       OR (ic.key_ordinal = 3 AND c.name = N'created_at'))) = 3) THEN 1 ELSE 0 END;
        """;

    /// <summary>The catalog shape this store expects — the single source for the post-DDL
    /// verification, the failed-batch diagnosis, and the operator-provisioned check.</summary>
    /// <remarks>
    /// A bare <c>datetime2</c> declaration is <c>datetime2(7)</c>; the expected types state the
    /// scale, because a reduced-scale column rounds <c>available_at</c>/<c>locked_until</c> on
    /// store — a claim lease that rounds backwards is already expired when it is written.
    /// <para>
    /// <paramref name="selfCreated"/> distinguishes a table this build's DDL created — where any
    /// drift means somebody ALTERed it, so the queue column is held to the exact declared shape —
    /// from an operator-provisioned one, where the queue column's type and collation are
    /// deliberately unconstrained: <see cref="ExactQueueMatch"/> supplies the binary collation in
    /// the query itself and its sentinel concat defeats trailing-space padding, so every logical
    /// queue is told apart exactly whatever string type the migration chose and whatever collation
    /// the column carries. Every other column keeps its expectation on both paths: a wrong
    /// <c>payload_json</c>, <c>headers_json</c>, or timestamp shape breaks inserts or reorders the
    /// timestamps this store compares no matter who created the table.
    /// </para>
    /// </remarks>
    private SqlServerRelationVerifier.ExpectedObject[] ExpectedObjects(bool selfCreated) =>
            [
                new(_options.MessageTable, SqlServerObjectKind.Table,
                [
                    new("id", "uniqueidentifier", Nullable: false),
                    selfCreated
                        ? new("queue", "nvarchar(200)", Nullable: false, RequiresBinaryCollation: true)
                        : new("queue", Type: null, Nullable: false),
                    new("payload_json", "nvarchar(max)", Nullable: false),
                    new("headers_json", "nvarchar(max)", Nullable: false, DefaultExpression: "(N'{}')"),
                    new("created_at", "datetime2(7)", Nullable: false, DefaultExpression: "(sysutcdatetime())"),
                    new("available_at", "datetime2(7)", Nullable: false, DefaultExpression: "(sysutcdatetime())"),
                    new("locked_until", "datetime2(7)", Nullable: true),
                    new("lock_id", "uniqueidentifier", Nullable: true),
                    new("attempts", "int", Nullable: false, DefaultExpression: "((0))"),
                    new("dead_letter_reason", "nvarchar(max)", Nullable: true)
                ],
                PrimaryKey: ["id"])
                { NoTriggersFor = SqlServerTriggerActions.Update }, // The claim reads its row from an OUTPUT clause.
                // Only on the table this build created: the DDL's index guard is name-only, so a
                // pre-existing same-name index with the WRONG definition would silently suppress
                // the CREATE and cost the claim its seek. An operator-owned table keeps its own
                // indexing strategy — the same philosophy as the unconstrained queue column —
                // because indexes are claim performance, not correctness.
                .. selfCreated
                    ? (SqlServerRelationVerifier.ExpectedObject[])
                    [
                        new(IndexName(_options.MessageTable, "ready"), SqlServerObjectKind.Index,
                            OwningTable: _options.MessageTable, KeyColumns: ["queue", "available_at", "created_at"]),
                        new(IndexName(_options.MessageTable, "created"), SqlServerObjectKind.Index,
                            OwningTable: _options.MessageTable, KeyColumns: ["created_at"])
                    ]
                    : []
            ];

    /// <summary>
    /// Publishes a queue row. The caller supplies the id so a retried publish is idempotent
    /// (insert-if-absent) rather than inserting a duplicate job.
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
            id, queue, payload, headers, deadLetterReason: null, notify: WakesSubscribers(delay), cancellationToken, delay, IfJoined(ambient))).ConfigureAwait(false);

        // The row is committed: nothing after this line may fail the publish. A prune that throws (a
        // 1205 deadlock victim, a 1222 lock timeout, the caller's token firing mid-DELETE) would
        // report a FAILED publish for a job that is already claimable, and the transient-fault retry
        // would insert it again once a subscriber has consumed and deleted the first copy: one job,
        // run twice. So the prune swallows its own failures. Inside the caller's transaction, where
        // the row is not committed yet, it is not awaited: it starts once that transaction has ended
        // (see DbDeadLetterPrune).
        await DbDeadLetterPrune.RunIfDueAsync(
            ref _lastDeadLetterPruneStamp,
            _options.DeadLetterRetention,
            PruneOnPrimaryAsync,
            _logger,
            "SQL Server",
            ambient,
            _lifetimeToken,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a publish that begins here and now becomes part of the caller's own transaction. To be
    /// asked before the first <c>await</c> (see <see cref="DbAmbientTransaction.Current"/>).
    /// </summary>
    internal bool PublishJoinsTheCaller => IfJoined(DbAmbientTransaction.Current).Exists;

    // With Enlist=false the driver keeps the store's connections out of every ambient transaction, and a
    // publish commits by itself.
    private DbAmbientTransaction IfJoined(DbAmbientTransaction ambient)
        => ambient.Exists && new SqlConnectionStringBuilder(_callersConnectionString).Enlist ? ambient : default;

    /// <summary>
    /// Whether a publish raises <see cref="MessagePublished"/>: only when its row is claimable at
    /// once. A delayed row is not claimable until its delay has passed, so the wake would send every
    /// same-process subscriber of the queue into a claim that finds nothing — on every durable-flow
    /// timer park and redelay hop and every delayed enqueue. The row is picked up by the first poll
    /// tick after it falls due.
    /// </summary>
    internal static bool WakesSubscribers(TimeSpan? delay) => delay is null;

    /// <summary>
    /// Opens every batch that uses <c>READPAST</c>. SQL Server refuses that hint under SERIALIZABLE
    /// (error 650), and a pooled session keeps the isolation level its last user set: an application
    /// that publishes inside a <see cref="System.Transactions.TransactionScope"/> (SERIALIZABLE unless
    /// told otherwise), or runs such a transaction of its own over the same connection string, leaves
    /// it to the next claim. The pool hands out the session it got back last, so without this the
    /// claims of a whole subscriber would keep failing on that one.
    /// </summary>
    private const string ReadCommitted = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;";

    /// <summary>
    /// Whether the claims ask for a seek in an index (see <see cref="ClaimAsync"/>). A table without the claim index has none to
    /// seek in, and the server refuses such a claim. They do without the hint from then on, and work, only slower.
    /// </summary>
    private volatile bool _claimsSeek = true;

    /// <summary>Claims the next row, or answers <c>null</c> when none is due.</summary>
    /// <param name="queue">The queue to claim from.</param>
    /// <param name="lockTimeout">The lease.</param>
    /// <param name="cancellationToken">The claim loop's stop. What a claim takes after that goes back (see <see cref="DbLateClaim"/>).</param>
    /// <param name="terms">What the claim loop asks of its claims. Without it a claim begins at the front and brings whatever it finds.</param>
    public async Task<SqlServerTransportDelivery?> TryClaimAsync(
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
            "SQL Server",
            Clock,
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<(SqlServerTransportDelivery? Delivery, TimeSpan Age)> ClaimNextAsync(
        string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look, CancellationToken stopping)
    {
        for (var tries = 1; ; tries++)
        {
            try
            {
                return await OnPrimaryAsync(ClaimWithinLimitAsync(queue, lockTimeout, terms, look)).ConfigureAwait(false);
            }
            catch (SqlException ex) when (ex.Number == DeadlockVictim && tries < MaxClaimTries && !stopping.IsCancellationRequested)
            {
                // Nothing was changed, and the statement that it collided with has gone through by now.
            }
            catch (SqlException ex) when (ex.Number == NoPlanForTheHints && tries < MaxClaimTries)
            {
                _claimsSeek = false;
            }
        }
    }

    private async Task<(SqlServerTransportDelivery? Delivery, TimeSpan Age)> ClaimWithinLimitAsync(
        string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look)
    {
        await using var connection = await OpenConnectionAsync(CancellationToken.None).ConfigureAwait(false);
        var began = Clock.GetTimestamp();
        try
        {
            return await ClaimAsync(connection, queue, lockTimeout, terms, look).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number == TimeoutExpired && Clock.GetElapsedTime(began).TotalSeconds < look.LimitSeconds + 4)
        {
            // The driver has asked the server to end the claim, and heard that it has. On a dead connection it waits 5 s for that
            // before it throws. The state of the connection does not tell: it changes only after the driver has thrown.
            throw look.CutShort("SQL Server", queue, IndexName(_options.MessageTable, "ready"), ex);
        }
    }

    private async Task<(SqlServerTransportDelivery? Delivery, TimeSpan Age)> ClaimAsync(
        SqlConnection connection, string queue, TimeSpan lockTimeout, DbClaimTerms terms, DbClaimLook look)
    {
        var lockId = Guid.NewGuid();
        var (rowsInHand, reach) = (terms.ExceptFor(), look.Reach());
        await using var command = connection.CreateCommand();
        command.CommandTimeout = look.LimitSeconds;
        // READPAST skips rows other subscribers hold UPDLOCK on — SQL Server's equivalent of
        // PostgreSQL's FOR UPDATE SKIP LOCKED — so competing consumers never block on each other.
        // Ready order is AVAILABILITY order — (available_at, created_at), the dequeue index's own
        // key order behind the queue equality — so the scan returns its first unleased row without
        // sorting. It equals publish order for every row that was neither delayed nor NAKed (both
        // columns default to the same SYSUTCDATETIME()); a delayed or redelivered row queues by
        // when it became due instead of jumping ahead of everything published while it waited.
        //
        // FORCESEEK keeps it to that index. A table with few rows can have many pages, those of all jobs that have finished
        // since a long transaction began. The server would rather read and sort all of it then, with every claim.
        //
        // Whoever may insert rows chooses their attempt count. The largest one stays what it is, since an overflow
        // would fail every claim of the queue on that row, and a negative one counts as none, or it would never
        // reach its cap.
        //
        // And they choose the documents. What is not wanted, or is too large for this process, is not sent, or it would be
        // read into memory before anybody could judge it. Where the client decrypts columns, they come as they are: the
        // server can work with an encrypted one in no expression.
        //
        // The rows to leave alone are one text: SQL Server takes 2,100 parameters at most, and it would compile a plan
        // for every number of them.
        var documents = _documentRead is CommandBehavior.Default
            ? "CAST(0 AS bigint), CAST(0 AS bigint), inserted.headers_json, inserted.payload_json"
            : """
              DATALENGTH(inserted.headers_json), DATALENGTH(inserted.payload_json),
                  CASE WHEN DATALENGTH(inserted.headers_json) <= @max_bytes THEN inserted.headers_json END,
                  CASE WHEN DATALENGTH(inserted.headers_json) <= @max_bytes AND DATALENGTH(inserted.payload_json) <= @max_bytes
                      AND (@max_attempts = 0 OR inserted.attempts <= @max_attempts) THEN inserted.payload_json END
              """;
        command.CommandText =
            $"""
            {ReadCommitted}
            WITH next AS (
                SELECT TOP (1) id, payload_json, headers_json, attempts, available_at, locked_until, lock_id
                FROM {MessageTable} WITH (UPDLOCK, ROWLOCK, READPAST{(_claimsSeek ? ", FORCESEEK" : "")})
                WHERE {ExactQueueMatch}
                  AND available_at <= SYSUTCDATETIME(){(reach is null ? "" : $" AND available_at >= {AddMilliseconds("@negative_reach_ms")}")}
                  AND (locked_until IS NULL OR locked_until <= SYSUTCDATETIME()){(rowsInHand is null ? "" : " AND CHARINDEX(CONVERT(nvarchar(36), id), @except_for) = 0")}
                ORDER BY available_at, created_at
            )
            UPDATE next
            SET attempts = CASE WHEN attempts < 0 THEN 1 WHEN attempts < 2147483647 THEN attempts + 1 ELSE attempts END,
                locked_until = {AddMilliseconds("@lock_timeout_ms")},
                lock_id = @lock_id
            OUTPUT inserted.id, inserted.attempts, SYSUTCDATETIME(), inserted.available_at, {documents};
            IF @@ROWCOUNT = 0 {SqlServerFormerPrimary.IsReadOnlySql}
            """;
        var maxBytes = terms.MaxBytes(BytesPerChar);
        command.Parameters.AddWithValue("@queue", queue);
        if (reach is { } back)
            command.Parameters.AddWithValue("@negative_reach_ms", -(long)back.TotalMilliseconds);
        command.Parameters.AddWithValue("@lock_timeout_ms", (long)lockTimeout.TotalMilliseconds);
        command.Parameters.AddWithValue("@lock_id", lockId);
        if (rowsInHand is not null)
            AddText(command, "@except_for", string.Join(',', rowsInHand).ToUpperInvariant()); // as CONVERT writes them
        command.Parameters.AddWithValue("@max_bytes", maxBytes);
        command.Parameters.AddWithValue("@max_attempts", terms.MaxAttempts);

        // The lease may count from the start of the statement, whatever the statement then has to wait for.
        var sent = Clock.GetTimestamp();
        await using var reader = await command.ExecuteReaderAsync(_documentRead).ConfigureAwait(false);
        if (!await reader.ReadAsync().ConfigureAwait(false))
        {
            // A former primary refuses a claim only when it finds a row to take. One that gets no more rows would say
            // for ever that nothing is due.
            if (await IsReadOnlyAsync(reader).ConfigureAwait(false))
                throw _formerPrimary.Refuse($"Whether a job is due in queue '{queue}'");
            return default;
        }

        // In the order of the columns, for the documents' sake (see SqlServerLargeText).
        var id = await reader.GetFieldValueAsync<Guid>(0).ConfigureAwait(false);
        var attempt = await reader.GetFieldValueAsync<int>(1).ConfigureAwait(false);
        var now = await reader.GetFieldValueAsync<DateTime>(2).ConfigureAwait(false);
        var age = now - await reader.GetFieldValueAsync<DateTime>(3).ConfigureAwait(false);
        var headerBytes = await reader.GetFieldValueAsync<long>(4).ConfigureAwait(false);
        var payloadBytes = await reader.GetFieldValueAsync<long>(5).ConfigureAwait(false);
        var headerJson = await ReadDocumentAsync(6).ConfigureAwait(false);
        var payload = await ReadDocumentAsync(7).ConfigureAwait(false) ?? string.Empty;
        var headers = headerJson is null ? EmptyHeaders : DeserializeHeaders(headerJson);

        // The claim predicate matches the queue exactly (see ExactQueueMatch), so the claimed row's
        // queue IS the requested one — no post-claim re-check, and therefore no row that gets
        // claimed, rejected, and released back to the head of the same ordering on every poll.
        var limits = new DbSettlementLimits(lockTimeout);
        var count = new DbAttemptCount(attempt);
        var delivery = new SqlServerTransportDelivery(
            id,
            queue,
            payload,
            headers,
            attempt,
            () => SettleAsync(token => AckAsync(id, lockId, token), limits.Next(), "The SQL Server transport's ACK"),
            delay => SettleAsync(token => NakAsync(id, lockId, delay, count.OnceReleased, token), limits.Next(), "The SQL Server transport's release of a claim"),
            (exception, deleteOriginal, token) => DeadLetterAsync(id, lockId, queue, payload, headers, exception, deleteOriginal, token),
            token => new ValueTask<bool>(OnPrimaryAsync(RenewLeaseAsync(id, lockId, lockTimeout, count.WhileHeld, count.OnlyWaits, token).AsTask())))
        {
            LeaseAge = Clock.GetElapsedTime(sent),
            Count = count,
            TooLarge = headerBytes > maxBytes || payloadBytes > maxBytes ? new DbOversizedMessage(headerBytes, payloadBytes) : null
        };
        return (delivery, age);

        async Task<string?> ReadDocumentAsync(int ordinal)
            => await reader.IsDBNullAsync(ordinal).ConfigureAwait(false)
                ? null
                : await SqlServerLargeText.ReadAsync(reader, ordinal, command, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Every statement of this store runs in here. One that is refused because the database is read-only empties the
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

    /// <summary>
    /// Runs a statement about the row of one claim, which ends with how many rows it changed and with whether this
    /// database is read-only, and answers with the first. SQL Server refuses a write only when there is a row to
    /// change, and a former primary that lags behind does not know the claim: that it found none says nothing, so it
    /// is a transient failure there, and the question is asked again elsewhere.
    /// </summary>
    private async Task<int> ChangedRowsAsync(SqlCommand command, Guid id, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var changed = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetInt32(0) : 0;
        if (changed == 0 && await IsReadOnlyAsync(reader, cancellationToken).ConfigureAwait(false))
            throw _formerPrimary.Refuse($"Whether message {id} still belongs to this claim");

        return changed;
    }

    /// <summary>The answer to <see cref="SqlServerFormerPrimary.IsReadOnlySql"/> as the next result of a batch.</summary>
    private static async Task<bool> IsReadOnlyAsync(SqlDataReader reader, CancellationToken cancellationToken = default)
        => await reader.NextResultAsync(cancellationToken).ConfigureAwait(false)
           && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
           && reader.GetBoolean(0);

    public async IAsyncEnumerable<SqlServerTransportDelivery> ClaimBatchAsync(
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
        // A transaction of the caller's lives on one connection, and SqlClient finds it by the text of the caller's own
        // connection string. Any other one would make it a distributed transaction.
        await using var connection = caller.Exists
            ? await caller.OpenJoinedAsync(_callersConnectionString, SqlServerConnections.OpenAsync, cancellationToken).ConfigureAwait(false)
            : await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        // Insert-if-absent: a publish that is repeated because its reply was lost finds its own row and adds
        // nothing. The check reads at READ COMMITTED whatever the isolation level of the caller's
        // transaction, or the one its last user left on the pooled session: under SERIALIZABLE, as with
        // HOLDLOCK, it would lock the next key of the id index until the caller's transaction ends, which in
        // a nearly empty queue is most of it, and every other publish, ACK and renewal would wait. Between
        // two attempts that both find the id free the primary key decides; the loser is the success below.
        // Native delayed delivery: available_at gates the claim query, computed on the DATABASE
        // clock (SYSUTCDATETIME + delay) so client clock skew cannot shift the due time.
        command.CommandText =
            delay is null
                ? $"""
                  INSERT INTO {MessageTable} (id, queue, payload_json, headers_json, dead_letter_reason)
                  SELECT @id, @queue, @payload_json, @headers_json, @dead_letter_reason
                  WHERE NOT EXISTS (SELECT 1 FROM {MessageTable} WITH (READCOMMITTED) WHERE id = @id);
                  """
                : $"""
                  INSERT INTO {MessageTable} (id, queue, payload_json, headers_json, dead_letter_reason, available_at)
                  SELECT @id, @queue, @payload_json, @headers_json, @dead_letter_reason, {AddMilliseconds("@available_delay_ms")}
                  WHERE NOT EXISTS (SELECT 1 FROM {MessageTable} WITH (READCOMMITTED) WHERE id = @id);
                  """;
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@queue", queue);
        AddText(command, "@payload_json", payload);
        AddText(command, "@headers_json", AsyncResponseJson.Serialize(headers ?? EmptyHeaders));
        AddText(command, "@dead_letter_reason", (object?)deadLetterReason ?? DBNull.Value);
        if (delay is { } pending)
            command.Parameters.AddWithValue("@available_delay_ms", (long)pending.TotalMilliseconds);

        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is PrimaryKeyViolation or UniqueIndexViolation)
        {
        }

        if (notify)
            MessagePublished?.Invoke(queue);
    }

    /// <summary>
    /// Binds a text of any length. Left to itself SqlClient declares a text by the length of its value, and
    /// SQL Server compiles and keeps a plan for every declaration it has not seen before.
    /// </summary>
    private static void AddText(SqlCommand command, string name, object value)
        => command.Parameters.Add(name, SqlDbType.NVarChar, -1).Value = value;

    // On a connection that has died without a word a statement takes until SqlClient's command timeout, 30 s,
    // and by then the lease is over (see DbSettlementLimits).
    private async ValueTask SettleAsync(Func<CancellationToken, Task> call, TimeSpan limit, string what)
        => await BoundedCall.RunAsync(token => OnPrimaryAsync(call(token)), limit, what, CancellationToken.None, Clock).ConfigureAwait(false);

    // Whether the row was still this claim's.
    private async Task<bool> AckAsync(Guid id, Guid lockId, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            DELETE FROM {MessageTable} WHERE id = @id AND lock_id = @lock_id;
            SELECT @@ROWCOUNT;
            {SqlServerFormerPrimary.IsReadOnlySql}
            """;
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@lock_id", lockId);
        return await ChangedRowsAsync(command, id, cancellationToken).ConfigureAwait(false) > 0;
    }

    // The heartbeat waits for one attempt only for a third of the lease (see BoundedCall), so that
    // another one fits in. CommandTimeout ends the statement itself at that time, should its
    // cancellation hang on a dead socket.
    //
    // Only the row of a flow that waits gets a new place in the index: the columns that every renewal writes are in
    // none, so the other renewals leave the indexes alone.
    private async ValueTask<bool> RenewLeaseAsync(Guid id, Guid lockId, TimeSpan lockTimeout, int attempts, bool onlyWaits, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandTimeout = RenewCommandTimeoutSeconds(lockTimeout);
        // The row count comes from the SERVER (@@ROWCOUNT, which SET NOCOUNT does not affect), not
        // from ExecuteNonQuery: under a server-wide `user options` NOCOUNT (sp_configure 512) that
        // returns -1, and every successful renew would read as "lease lost". (The ACK, the release and
        // the dead-letter batch read their outcome the same way.)
        command.CommandText =
            $"""
            UPDATE {MessageTable}
            SET locked_until = {AddMilliseconds("@lock_timeout_ms")},
                attempts = @attempts{(onlyWaits ? $", available_at = {AddMilliseconds("@lock_timeout_ms")}" : "")}
            WHERE id = @id AND lock_id = @lock_id;
            SELECT @@ROWCOUNT;
            {SqlServerFormerPrimary.IsReadOnlySql}
            """;
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@lock_id", lockId);
        command.Parameters.AddWithValue("@lock_timeout_ms", (long)lockTimeout.TotalMilliseconds);
        command.Parameters.AddWithValue("@attempts", attempts);
        return await ChangedRowsAsync(command, id, cancellationToken).ConfigureAwait(false) > 0;
    }

    private async Task NakAsync(Guid id, Guid lockId, TimeSpan delay, int attempts, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            UPDATE {MessageTable}
            SET available_at = {AddMilliseconds("@delay_ms")},
                locked_until = NULL,
                lock_id = NULL,
                attempts = @attempts
            WHERE id = @id AND lock_id = @lock_id;
            SELECT @@ROWCOUNT;
            {SqlServerFormerPrimary.IsReadOnlySql}
            """;
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@lock_id", lockId);
        command.Parameters.AddWithValue("@delay_ms", (long)delay.TotalMilliseconds);
        command.Parameters.AddWithValue("@attempts", attempts);
        await ChangedRowsAsync(command, id, cancellationToken).ConfigureAwait(false);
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
                        "The SQL Server transport's dead-letter write").AsTask(),
                    SqlServerTransientFaults.IsTransient,
                    _options.LockTimeout,
                    _options,
                    sourceQueue,
                    id,
                    "SQL Server",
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
                    "SQL Server dead-letter for message {MessageId} from queue {SourceQueue} no-opped: the claim's lease had lapsed and the row was re-claimed.",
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
                "Failed to write SQL Server dead-letter row for message {MessageId} from queue {SourceQueue}.",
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
            "The SQL Server transport's burial",
            CancellationToken.None,
            Clock);

    /// <summary>
    /// The row becomes the dead letter where it lies. So that has the message's own id, and the payload does not travel for it,
    /// however large it is.
    /// </summary>
    private async Task<bool> MakeDeadLetterAsync(
        Guid id, Guid lockId, string sourceQueue, IReadOnlyDictionary<string, string> headers, string reason, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        // created_at is the time of the burial, which is what DeadLetterRetention counts from.
        command.CommandText =
            $"""
            UPDATE {MessageTable}
            SET queue = @queue,
                headers_json = @headers_json,
                dead_letter_reason = @dead_letter_reason,
                created_at = SYSUTCDATETIME(),
                available_at = SYSUTCDATETIME(),
                locked_until = NULL,
                lock_id = NULL,
                attempts = 0
            WHERE id = @id AND lock_id = @lock_id;
            SELECT @@ROWCOUNT;
            {SqlServerFormerPrimary.IsReadOnlySql}
            """;
        command.Parameters.AddWithValue("@queue", _options.DeadLetterQueue);
        AddText(command, "@headers_json", AsyncResponseJson.Serialize(DeadLetterHeaders(headers, reason, sourceQueue)));
        AddText(command, "@dead_letter_reason", reason);
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@lock_id", lockId);
        return await ChangedRowsAsync(command, id, cancellationToken).ConfigureAwait(false) > 0;
    }

    private static Dictionary<string, string> DeadLetterHeaders(IReadOnlyDictionary<string, string> headers, string reason, string sourceQueue)
        => new(headers, StringComparer.OrdinalIgnoreCase)
        {
            ["AR-DeadLetter-Reason"] = Sanitize(reason),
            ["AR-DeadLetter-Source-Queue"] = sourceQueue
        };

    /// <summary>
    /// One bounded batch of the dead-letter retention prune (<see cref="DbDeadLetterPrune"/> throttles,
    /// drains, and guards it). Bounded, because the dead-letter rows share the queue table with live
    /// claims: an unbounded DELETE over a backlog past SQL Server's ~5,000-lock escalation threshold
    /// takes a table X lock that READPAST cannot skip. Every claim, ACK and lease renewal would block
    /// behind it for up to the command timeout, as long as the default LockTimeout, so a live handler's
    /// lease could lapse and a peer run its job concurrently. Each batch is its own autocommit
    /// statement, so looping batches stays under escalation; without the loop, one batch per window
    /// (1,000 rows a minute) would fall behind in a poison storm.
    /// <para>
    /// The count it returns is what ends the drain, so the batch turns the row count back on for
    /// itself: under a server-wide NOCOUNT (<c>sp_configure 'user options', 512</c>)
    /// <c>ExecuteNonQuery</c> returns -1, and every drain would stop after its first batch.
    /// </para>
    /// <para>
    /// The claim's lock hints make it skip the rows another session has locked, so that a publish
    /// waiting for its prune is not held up by somebody else's open transaction. They do not cover
    /// every wait: READPAST applies to finding the rows, not to the index keys a delete then takes with
    /// them, and an open transaction may hold one of those (a SERIALIZABLE read locks the next key as
    /// well). Nor does it pass over a lock on a page or on the whole table. So the wait is cut short, and
    /// a batch that runs into it is refused as a whole. And a publish inside a transaction does not wait
    /// for the prune at all.
    /// </para>
    /// </summary>
    /// <returns>How many rows it has deleted, or -2 if it was refused (see <see cref="OpportunisticPrune.DrainQuietlyAsync"/>).</returns>
    private async Task<int> PruneDeadLetterBatchAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"{ReadCommitted} SET NOCOUNT OFF; SET LOCK_TIMEOUT 500; DELETE TOP ({OpportunisticPrune.BatchSize}) FROM {MessageTable} WITH (UPDLOCK, ROWLOCK, READPAST) " +
            $"WHERE {ExactQueueMatch} AND created_at < {AddMilliseconds("@negative_retention_ms")}; SET LOCK_TIMEOUT -1;";
        command.Parameters.AddWithValue("@queue", _options.DeadLetterQueue);
        command.Parameters.AddWithValue("@negative_retention_ms", -(long)retention.TotalMilliseconds);
        try
        {
            return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number == LockRequestTimeout && !cancellationToken.IsCancellationRequested)
        {
            return -2;
        }
    }

    private Task<int> PruneOnPrimaryAsync(TimeSpan retention, CancellationToken cancellationToken)
        => OnPrimaryAsync(PruneDeadLetterBatchAsync(retention, cancellationToken));

    private Task<SqlConnection> OpenConnectionAsync(CancellationToken cancellationToken) => _connections.OpenAsync(cancellationToken);

    /// <summary>The pools that a store on <paramref name="connectionString"/> opens its connections from, by their connection strings (for tests that empty them).</summary>
    internal static string[] PoolsOf(string connectionString) => new SqlServerConnections(connectionString).Pools;

    // Lenient by contract (see DbTransportHeaders): this runs after the claim already committed
    // attempts+1/lock_id, so rejecting any content the nvarchar column legally holds would create
    // an unkillable poison row.
    private static IReadOnlyDictionary<string, string> DeserializeHeaders(string json)
        => DbTransportHeaders.Materialize(json);

    private static string Sanitize(string value) => value.Replace('\r', ' ').Replace('\n', ' ');

    /// <summary>
    /// The renew command's <c>CommandTimeout</c>: the heartbeat's per-attempt bound
    /// (<c>LockTimeout</c>/3) rounded UP to whole seconds (CommandTimeout's unit, where 0 would mean
    /// "no limit"), so the backstop never fires before the token does.
    /// </summary>
    internal static int RenewCommandTimeoutSeconds(TimeSpan lockTimeout) => DbSettlementLimits.RenewalSeconds(lockTimeout);

    /// <summary>
    /// SQL expression adding a millisecond bigint parameter to the database clock. DATEADD only takes
    /// int arguments, so the value is split into whole seconds and a sub-second remainder — intervals
    /// (lock timeouts, redelivery delays, retentions) stay on the database clock, immune to app-side
    /// clock skew, without overflowing on long spans.
    /// </summary>
    internal static string AddMilliseconds(string parameterName)
        => $"DATEADD(SECOND, CAST({parameterName} / 1000 AS int), DATEADD(MILLISECOND, CAST({parameterName} % 1000 AS int), SYSUTCDATETIME()))";

    /// <summary>
    /// Stable application-lock resource for serializing schema creation. Must be byte-for-byte
    /// identical to the channel store's resource so that, for a shared schema, the channel and
    /// transport take the same lock and never race each other on CREATE SCHEMA.
    /// </summary>
    internal static string SchemaLockResource(string schemaName)
        => $"asyncresponse:ddl:{schemaName}";

    /// <summary>
    /// Application-lock resource for one table's index builds, which run after the schema-shared
    /// DDL has committed and released <see cref="SchemaLockResource"/>, and can hold this for up to
    /// <see cref="LongRunningDdlCommandTimeoutSeconds"/>. <c>sp_getapplock</c> truncates a resource
    /// past 255 characters; two long names that then share one resource only serialize their builds.
    /// </summary>
    internal static string TableLockResource(string schemaName, string table)
        => $"asyncresponse:ddl:{schemaName}.{table}";

    private static string Quote(string identifier) => "[" + identifier + "]";

    // Suffix space is RESERVED before capping; see RelationalNamePlan.DerivedName for why and for
    // the single implementation this and the PostgreSQL / channel stores all share.
    internal static string IndexName(string table, string suffix)
        => RelationalNamePlan.DerivedName(table, $"_{suffix}_idx", identifierCap: 128);

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(0, StringComparer.OrdinalIgnoreCase);
}
