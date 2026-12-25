using AsyncResponse.Internal;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using System.Data;
using System.Numerics;
using System.Runtime.ExceptionServices;

namespace AsyncResponse.Channels.SqlServer;

/// <summary>One stored response envelope row/document as the channel store returns it.</summary>
/// <remarks>
/// <c>EnvelopeJson</c> is the stored envelope, or <c>null</c> for a row the dispatch sweep loaded header-only (one
/// already acknowledged or claimed for recovery — see <see cref="SqlServerChannelSql.LoadMessagesAsync"/>); the
/// sweep hydrates the few such rows it still has to offer through
/// <see cref="SqlServerChannelSql.LoadMessagesByIdAsync"/> before handing them to a waiter.
/// </remarks>
internal readonly record struct SqlServerChannelMessage(
    Guid Id,
    string CorrelationId,
    string? EnvelopeJson,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? AckedAtUtc = null,
    long? AckedSeq = null,
    DateTimeOffset? ExpiresAtUtc = null);

/// <summary>SQL helper for the SQL Server channel tables.</summary>
internal sealed class SqlServerChannelSql
{
    // SQL Server duplicate-key error numbers: 2627 = PRIMARY KEY/UNIQUE constraint violation,
    // 2601 = unique index violation. A retried insert of a response takes them for success, and the
    // write of a waiter's row is run again (WriteSubscriberRowsAsync).
    private const int PrimaryKeyViolation = 2627;
    private const int UniqueIndexViolation = 2601;

    private readonly string _connectionString;
    private readonly string _secondConnectionString;
    private readonly bool _pooled;
    private readonly SqlServerLoginPause _logins;
    private readonly SqlServerFormerPrimary _formerPrimary;
    private readonly CommandBehavior _textRead;
    private readonly SqlServerAsyncResponseChannelOptions _options;
    private readonly ILogger<SqlServerChannelSql>? _logger;
    private readonly FirstUseGate _ensureGate = new();
    private bool _created;
    private long _lastRecoveryPruneTicks;
    private long _lastMessagePruneTicks;
    private long _lastSubscriberPruneTicks;
    private long _lastPoolRestart;

    public SqlServerChannelSql(
        Microsoft.Extensions.Options.IOptions<SqlServerAsyncResponseChannelOptions> options,
        ILogger<SqlServerChannelSql>? logger = null)
    {
        _options = options.Value;
        _logger = logger;
        _options.Validate();

        // Enlist=false, whatever the configured string says: every channel statement is its own
        // autocommit by design. A delivery claim, a recovery claim, a subscriber row and a published
        // response must be visible to other processes the moment they run, and the publish protocol
        // (insert, then wait for another process to claim it) cannot work inside a transaction that
        // only commits later. By default SqlClient enlists a connection opened while a
        // System.Transactions scope is current. A response published inside a unit-of-work scope would
        // then belong to the caller's transaction: invisible to other processes until commit (its own
        // publisher claims it for recovery under the live waiter, and under locking READ COMMITTED the
        // waiter's sweep blocks on the uncommitted row), and undone by a rollback after the waiter has
        // been handed it. A second, concurrent channel connection in the same scope would even promote
        // it to a distributed transaction, which .NET supports on Windows only.
        //
        // PoolBlockingPeriod=AlwaysBlock: after a failed login the pool answers every further open with
        // that same error instead of trying again for each of them, and goes on handing out the sessions
        // it has. But it does so for 5 s at first and up to a minute later, whether or not the server is
        // back, and the subscriber rows of this process live for 30 s: an outage of seconds would leave
        // its waiters looking dead to every publisher that got through before it. So the channel tries
        // again much sooner (SqlServerLoginPause), past the pool, and has the pool start afresh when that
        // succeeds. The pool is the channel's alone.
        //
        // Past the pool means from a second one. It logs in for one caller at a time and hands its sessions
        // on, so that a server that has just come back does not see a login for every statement while the
        // first pool refuses. SqlClient tells pools apart by their connection strings. This one differs in
        // the lifetime of its sessions, which are not needed for long: one that is older than a minute is
        // closed when it comes back.
        var connectionString = new SqlConnectionStringBuilder(_options.ConnectionString)
        {
            Enlist = false,
            PoolBlockingPeriod = PoolBlockingPeriod.AlwaysBlock
        };
        _connectionString = connectionString.ConnectionString;
        _pooled = connectionString.Pooling;
        _logins = new SqlServerLoginPause { OldNews = _pooled ? PoolRestartInterval : TimeSpan.Zero };
        connectionString.MinPoolSize = 0;
        connectionString.LoadBalanceTimeout = connectionString.LoadBalanceTimeout == 60 ? 59 : 60;
        _secondConnectionString = connectionString.ConnectionString;
        _formerPrimary = new SqlServerFormerPrimary(_connectionString, _secondConnectionString);
        _textRead = SqlServerLargeText.BehaviorFor(_connectionString);

        Schema = Quote(_options.SchemaName);
        RecoveryTable = $"{Schema}.{Quote(_options.RecoveryStateTable)}";
        MessageTable = $"{Schema}.{Quote(_options.MessageTable)}";
        SubscriberTable = $"{Schema}.{Quote(_options.SubscriberTable)}";
        AckSequenceName = SequenceName(_options.MessageTable);
        AckSequence = $"{Schema}.{Quote(AckSequenceName)}";
    }

    public string Schema { get; }
    public string RecoveryTable { get; }
    public string MessageTable { get; }
    public string SubscriberTable { get; }

    /// <summary>
    /// Qualified name of the monotonic ack sequence. Delivery claims and subscription
    /// registrations draw from this ONE sequence, giving <c>acked_seq</c> and a subscription's
    /// start position a total order no pair of same-tick timestamps has.
    /// </summary>
    public string AckSequence { get; }

    private string AckSequenceName { get; }

    /// <summary>The clock of the pause between two logins (test seam; see <see cref="SqlServerLoginPause"/>).</summary>
    internal TimeProvider Clock
    {
        get => _logins.Clock;
        set => _logins.Clock = value;
    }

    /// <summary>
    /// Does the first use's work once: creates what the schema lacks, or checks one that is managed by hand.
    /// Whoever comes meanwhile waits for the same attempt and shares its failure (see <see cref="FirstUseGate"/>).
    /// A schema managed by hand that lacks a table, a column or the sequence would fail in the middle of some
    /// operation with SQL Server's own "invalid object name"; the check names what is missing and the statements
    /// that add it.
    /// </summary>
    public Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
        => _created
            ? Task.CompletedTask
            : _ensureGate.RunAsync(
                () => _created,
                token => OnConnectionAsync(
                    connection => _options.AutoCreateSchema ? EnsureCreatedCoreAsync(connection, token) : ValidateManagedSchemaAsync(connection, token),
                    token),
                cancellationToken);

    private async Task EnsureCreatedCoreAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        // The ordinary start: nothing is missing, and the catalog alone says so. The script below
        // would find nothing to do either, but only once it had the lock that every starting host
        // queues for, and that a host which stands still in its own start keeps.
        if ((await ReadObjectsAsync(connection, cancellationToken).ConfigureAwait(false)).IsComplete
            && await HasEveryIndexAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);
            _created = true;
            return;
        }

        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        // Serialize schema creation across processes. The IF-NOT-EXISTS guards are not atomic
        // against a concurrent create of the same object: two instances starting together both
        // pass the existence check and collide on the catalog (error 2714/2627). A
        // transaction-scoped application lock (keyed by schema, shared with the transport store)
        // lets one instance build the schema while the rest wait and then find it already present.
        await using (var lockCommand = connection.CreateCommand())
        {
            lockCommand.Transaction = transaction;
            lockCommand.CommandText =
                """
                DECLARE @lock_result int;
                EXEC @lock_result = sp_getapplock
                    @Resource = @lock_resource,
                    @LockMode = 'Exclusive',
                    @LockOwner = 'Transaction',
                    @LockTimeout = 60000;
                IF @lock_result < 0
                    THROW 51000, N'Failed to acquire the AsyncResponse DDL application lock.', 1;
                """;
            lockCommand.Parameters.Add("@lock_resource", SqlDbType.NVarChar, 255).Value = SchemaLockResource(_options.SchemaName);
            await lockCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            IF SCHEMA_ID(N'{_options.SchemaName}') IS NULL
                EXEC(N'CREATE SCHEMA {Schema}');

            IF OBJECT_ID(N'{RecoveryTable}', N'U') IS NULL
            CREATE TABLE {RecoveryTable} (
                correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
                registration_id uniqueidentifier NOT NULL,
                state_json nvarchar(max) NOT NULL,
                expires_at datetime2 NOT NULL,
                registered_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
                PRIMARY KEY (correlation_id, registration_id)
            );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{IndexName(_options.RecoveryStateTable, "expires")}' AND object_id = OBJECT_ID(N'{RecoveryTable}'))
                CREATE INDEX {Quote(IndexName(_options.RecoveryStateTable, "expires"))}
                    ON {RecoveryTable} (expires_at);

            IF OBJECT_ID(N'{MessageTable}', N'U') IS NULL
            CREATE TABLE {MessageTable} (
                id uniqueidentifier NOT NULL PRIMARY KEY NONCLUSTERED,
                correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
                envelope_json nvarchar(max) NOT NULL,
                created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
                expires_at datetime2 NOT NULL,
                acked_at datetime2 NULL,
                acked_seq bigint NULL,
                recovery_claimed bit NOT NULL DEFAULT 0
            );
            IF COL_LENGTH(N'{MessageTable}', N'acked_seq') IS NULL
                ALTER TABLE {MessageTable} ADD acked_seq bigint NULL;
            IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE name = N'{AckSequenceName}' AND schema_id = SCHEMA_ID(N'{_options.SchemaName}'))
                CREATE SEQUENCE {AckSequence} AS bigint START WITH 1;
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{IndexName(_options.MessageTable, "correlation_created")}' AND object_id = OBJECT_ID(N'{MessageTable}'))
                CREATE INDEX {Quote(IndexName(_options.MessageTable, "correlation_created"))}
                    ON {MessageTable} (correlation_id, created_at);
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{IndexName(_options.MessageTable, "expires")}' AND object_id = OBJECT_ID(N'{MessageTable}'))
                CREATE INDEX {Quote(IndexName(_options.MessageTable, "expires"))}
                    ON {MessageTable} (expires_at);

            IF OBJECT_ID(N'{SubscriberTable}', N'U') IS NULL
            CREATE TABLE {SubscriberTable} (
                correlation_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL,
                registration_id uniqueidentifier NOT NULL,
                instance_id nvarchar(200) NOT NULL,
                expires_at datetime2 NOT NULL,
                PRIMARY KEY (correlation_id, registration_id)
            );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{IndexName(_options.SubscriberTable, "expires")}' AND object_id = OBJECT_ID(N'{SubscriberTable}'))
                CREATE INDEX {Quote(IndexName(_options.SubscriberTable, "expires"))}
                    ON {SubscriberTable} (expires_at);
            """;
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex)
        {
            // The batch can break BEFORE the verification below ever runs: a name held by
            // another component's table suppresses the guarded CREATE and the statements that
            // follow (an index over columns that table lacks, the acked_seq ALTER) hit the
            // wrong table, and a name held by a view fails outright with error 2714. Run the
            // very same catalog checks now — on a fresh connection, since the objects in
            // question are somebody else's and already committed, after rolling this
            // transaction back so its own uncommitted objects hold no locks — so the operator
            // gets the precise reason instead of a raw provider error.
            await SqlServerRelationVerifier.ThrowDiagnosedCollisionAsync(
                OpenConnectionAsync,
                ex,
                transaction,
                _options.SchemaName,
                "channel",
                ExpectedObjects(),
                cancellationToken).ConfigureAwait(false);
            throw;
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        // Verified AFTER the commit, on the same connection but outside the transaction. The
        // checks read the catalog, and a transaction that has just run DDL still holds
        // schema-modification locks — catalog reads under those deadlock (error 1205) against
        // this store's own live traffic, which is already polling by the time a later
        // EnsureCreated re-runs. Correctness does not need the transaction: the application
        // lock serialized the DDL, and what these checks look for is somebody ELSE'S committed
        // object occupying a name, never our own uncommitted work.
        await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);
        _created = true;
    }


    /// <summary>
    /// Catalog verification of the relations this store reads and writes — after the DDL commit
    /// (outside the transaction, the application lock already released: see the call site for
    /// why), or on the manually managed path. The existence guards above only ask "is there a
    /// user table with this name": a name held by another AsyncResponse component's table makes
    /// them skip creation silently, and a name held by a view or synonym makes the CREATE fail
    /// with raw error 2714.
    /// </summary>
    private Task VerifyRelationsAsync(SqlConnection connection, SqlTransaction? transaction, CancellationToken cancellationToken)
        => SqlServerRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "channel",
            ExpectedObjects(),
            cancellationToken);

    /// <summary>The catalog shape this store's DDL intends — the single source for both the
    /// post-DDL verification and the failed-batch diagnosis.</summary>
    /// <remarks>A bare <c>datetime2</c> declaration is <c>datetime2(7)</c>; the expected types
    /// state the scale, because a reduced-scale column rounds the timestamps on store rather than
    /// merely displaying them coarsely.</remarks>
    private SqlServerRelationVerifier.ExpectedObject[] ExpectedObjects() =>
            [
                new(_options.RecoveryStateTable, SqlServerObjectKind.Table,
                [
                    new("correlation_id", "nvarchar(400)", Nullable: false, RequiresBinaryCollation: true),
                    new("registration_id", "uniqueidentifier", Nullable: false),
                    new("state_json", "nvarchar(max)", Nullable: false),
                    new("expires_at", "datetime2(7)", Nullable: false),
                    // No default required: the one statement that writes this table names the column.
                    new("registered_at", "datetime2(7)", Nullable: false)
                ],
                PrimaryKey: ["correlation_id", "registration_id"]),
                new(_options.MessageTable, SqlServerObjectKind.Table,
                [
                    new("id", "uniqueidentifier", Nullable: false),
                    new("correlation_id", "nvarchar(400)", Nullable: false, RequiresBinaryCollation: true),
                    new("envelope_json", "nvarchar(max)", Nullable: false),
                    new("created_at", "datetime2(7)", Nullable: false, DefaultExpression: "(sysutcdatetime())"),
                    new("expires_at", "datetime2(7)", Nullable: false),
                    new("acked_at", "datetime2(7)", Nullable: true),
                    new("acked_seq", "bigint", Nullable: true),
                    new("recovery_claimed", "bit", Nullable: false, DefaultExpression: "((0))")
                ],
                PrimaryKey: ["id"])
                { NoTriggersFor = SqlServerTriggerActions.Insert | SqlServerTriggerActions.Update },
                new(_options.SubscriberTable, SqlServerObjectKind.Table,
                [
                    new("correlation_id", "nvarchar(400)", Nullable: false, RequiresBinaryCollation: true),
                    new("registration_id", "uniqueidentifier", Nullable: false),
                    new("instance_id", "nvarchar(200)", Nullable: false),
                    new("expires_at", "datetime2(7)", Nullable: false)
                ],
                PrimaryKey: ["correlation_id", "registration_id"]),
                new(AckSequenceName, SqlServerObjectKind.Sequence),
                new(IndexName(_options.RecoveryStateTable, "expires"), SqlServerObjectKind.Index,
                    OwningTable: _options.RecoveryStateTable, KeyColumns: ["expires_at"]),
                new(IndexName(_options.MessageTable, "correlation_created"), SqlServerObjectKind.Index,
                    OwningTable: _options.MessageTable, KeyColumns: ["correlation_id", "created_at"]),
                new(IndexName(_options.MessageTable, "expires"), SqlServerObjectKind.Index,
                    OwningTable: _options.MessageTable, KeyColumns: ["expires_at"]),
                new(IndexName(_options.SubscriberTable, "expires"), SqlServerObjectKind.Index,
                    OwningTable: _options.SubscriberTable, KeyColumns: ["expires_at"])
            ];

    /// <summary>What the catalog has of the objects the first statement of every operation needs.</summary>
    private readonly record struct FoundObjects(bool HasAckedSeq, bool HasAckSequence, IReadOnlyList<string> AbsentTables)
    {
        public bool IsComplete => HasAckedSeq && HasAckSequence && AbsentTables.Count == 0;
    }

    /// <summary>
    /// Looks the channel's tables, the <c>acked_seq</c> column and the ack sequence up. Any kind of object counts as
    /// there: the verification says what is wrong with one that is no table.
    /// </summary>
    private async Task<FoundObjects> ReadObjectsAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            SELECT
              CASE WHEN COL_LENGTH(N'{MessageTable}', N'acked_seq') IS NOT NULL THEN 1 ELSE 0 END,
              CASE WHEN EXISTS (SELECT 1 FROM sys.sequences WHERE name = N'{AckSequenceName}' AND schema_id = SCHEMA_ID(N'{_options.SchemaName}')) THEN 1 ELSE 0 END,
              CASE WHEN OBJECT_ID(N'{RecoveryTable}') IS NOT NULL THEN 1 ELSE 0 END,
              CASE WHEN OBJECT_ID(N'{MessageTable}') IS NOT NULL THEN 1 ELSE 0 END,
              CASE WHEN OBJECT_ID(N'{SubscriberTable}') IS NOT NULL THEN 1 ELSE 0 END;
            """;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        var absentTables = new List<string>();
        if (reader.GetInt32(2) == 0)
            absentTables.Add(RecoveryTable);
        if (reader.GetInt32(3) == 0)
            absentTables.Add(MessageTable);
        if (reader.GetInt32(4) == 0)
            absentTables.Add(SubscriberTable);
        return new FoundObjects(reader.GetInt32(0) == 1, reader.GetInt32(1) == 1, absentTables);
    }

    /// <summary>Whether the four indexes are there, by name like the guards of the script that creates them.</summary>
    private async Task<bool> HasEveryIndexAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            SELECT COUNT(*) FROM sys.indexes
            WHERE (object_id = OBJECT_ID(N'{RecoveryTable}') AND name = N'{IndexName(_options.RecoveryStateTable, "expires")}')
               OR (object_id = OBJECT_ID(N'{MessageTable}') AND name IN (N'{IndexName(_options.MessageTable, "correlation_created")}', N'{IndexName(_options.MessageTable, "expires")}'))
               OR (object_id = OBJECT_ID(N'{SubscriberTable}') AND name = N'{IndexName(_options.SubscriberTable, "expires")}');
            """;
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is 4;
    }

    private async Task ValidateManagedSchemaAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        var (hasColumn, hasSequence, absentTables) = await ReadObjectsAsync(connection, cancellationToken).ConfigureAwait(false);

        // Before the upgrade message below: the schema was not created yet (or only in part),
        // and that message's ALTER TABLE cannot run on a table that does not exist. SQL Server
        // hides an object from a login without any permission on it, so the two look the same.
        if (absentTables.Count > 0)
        {
            throw new InvalidOperationException(
                "The SQL Server channel schema is managed manually (AutoCreateSchema = false), but these channel tables do not exist, " +
                $"or this login has no permission on them: {string.Join(", ", absentTables)}. Create the channel's tables, sequence " +
                "and indexes with the script in docs/sqlserver.md, section 'Creating the channel tables yourself', or grant the " +
                "login the rights in section 'Rights of the runtime login'. The next channel operation checks again.");
        }

        if (!hasColumn || !hasSequence)
        {
            throw new InvalidOperationException(
                $"The SQL Server channel schema is managed manually (AutoCreateSchema = false) but is missing " +
                $"objects this version requires: " +
                $"{(hasColumn ? "" : $"column {MessageTable}.acked_seq")}{(!hasColumn && !hasSequence ? " and " : "")}{(hasSequence ? "" : $"sequence {AckSequence}")}. " +
                $"Apply the migration and restart: " +
                $"IF COL_LENGTH(N'{MessageTable}', N'acked_seq') IS NULL ALTER TABLE {MessageTable} ADD acked_seq bigint NULL; " +
                $"IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE name = N'{AckSequenceName}' AND schema_id = SCHEMA_ID(N'{_options.SchemaName}')) CREATE SEQUENCE {AckSequence} AS bigint START WITH 1; " +
                "See docs/sqlserver.md, section 'Upgrading a manually managed schema'.");
        }

        // Full relation verification on the managed path too, as in the transport and the flow stores:
        // a hand-made table with the wrong shape (a case-insensitive correlation_id collation above
        // all, under which "FOO" and "foo" are one id) would otherwise pass startup here and misroute
        // silently at run time.
        await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);

        _created = true;
    }

    public async Task SaveRecoveryStateAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastRecoveryPruneTicks))
            await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                // MERGE WITH (HOLDLOCK) makes the match check and insert atomic — the SQL Server equivalent
                // of PostgreSQL's INSERT ... ON CONFLICT DO UPDATE for the (correlation_id, registration_id) key.
                command.CommandText =
                    $"""
                    MERGE {RecoveryTable} WITH (HOLDLOCK) AS target
                    USING (SELECT @correlation_id AS correlation_id, @registration_id AS registration_id) AS source
                        ON target.correlation_id = source.correlation_id AND target.registration_id = source.registration_id
                    WHEN MATCHED THEN
                        UPDATE SET state_json = @state_json,
                                   expires_at = {AddMilliseconds("@ttl_ms")},
                                   registered_at = SYSUTCDATETIME()
                    WHEN NOT MATCHED THEN
                        INSERT (correlation_id, registration_id, state_json, expires_at, registered_at)
                        VALUES (@correlation_id, @registration_id, @state_json, {AddMilliseconds("@ttl_ms")}, SYSUTCDATETIME());
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                command.Parameters.AddWithValue("@registration_id", state.RegistrationId);
                AddDocument(command, "@state_json", AsyncResponseJson.Serialize(state));
                command.Parameters.AddWithValue("@ttl_ms", (long)ttl.TotalMilliseconds);
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<string>> LoadRecoveryStatesAsync(string correlationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastRecoveryPruneTicks))
            await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    SELECT state_json
                    FROM {RecoveryTable}
                    WHERE correlation_id = @correlation_id AND expires_at > SYSUTCDATETIME()
                    ORDER BY registered_at;
                    {SqlServerFormerPrimary.IsReadOnlySql}
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);

                var states = new List<string>();
                await using var reader = await command.ExecuteReaderAsync(_textRead, cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    states.Add(await SqlServerLargeText.ReadAsync(reader, 0, command, cancellationToken).ConfigureAwait(false));

                // Also when there are some: a wait that registered last may be the one that is missing.
                await EnsureThePrimaryAnsweredAsync(reader, "Which waits are registered", cancellationToken).ConfigureAwait(false);
                return states;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> DeleteRecoveryStateAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
        => DeleteRowAsync(RecoveryTable, correlationId, registrationId, cancellationToken);

    /// <summary>
    /// Deletes the row of one wait from <paramref name="table"/> and says whether it was there. Nobody repeats such a
    /// delete, and a registration that stays is reported as stuck until it expires, seven days later by default. So
    /// one that has met a former primary is run once more here.
    /// </summary>
    private async Task<bool> DeleteRowAsync(string table, string correlationId, Guid registrationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnceMoreAfterAFormerPrimaryAsync(() => OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                // The server says how many rows it deleted. The driver's count is -1 where sessions do not count
                // (a server-wide 'user options' default of NOCOUNT), which would read as "not there".
                command.CommandText =
                    $"""
                    DELETE FROM {table} WHERE correlation_id = @correlation_id AND registration_id = @registration_id;
                    SELECT @@ROWCOUNT;
                    {SqlServerFormerPrimary.IsReadOnlySql}
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                command.Parameters.AddWithValue("@registration_id", registrationId);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                var deleted = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && reader.GetInt32(0) > 0;
                if (!deleted)
                    await EnsureThePrimaryAnsweredAsync(reader, "Whether the row of a wait is still there", cancellationToken).ConfigureAwait(false);
                return deleted;
            },
            cancellationToken)).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<string> ScanRecoveryStateJsonAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await PruneExpiredRecoveryAsync(cancellationToken).ConfigureAwait(false);

        // Not in OnConnectionAsync, which an iterator cannot use. The prune in front is no test: a server that
        // takes no writes refuses it only when something has expired.
        await using var connection = await OnceMoreAfterAFormerPrimaryAsync(
            () => OpenToHandOutRowsAsync("Which waits are registered", cancellationToken)).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText =
            $"""
            SELECT state_json
            FROM {RecoveryTable}
            WHERE expires_at > SYSUTCDATETIME()
            ORDER BY registered_at;
            """;
        await using var reader = await command.ExecuteReaderAsync(_textRead, cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            yield return await SqlServerLargeText.ReadAsync(reader, 0, command, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Inserts a response envelope row. The caller supplies the message id so the insert is idempotent
    /// under retry — a duplicate insert (lost WHERE NOT EXISTS race or an outer retry) is treated as
    /// success, so a retried publish never duplicates a response. Returns the same-process fast-path
    /// message with the row's server-stamped <c>created_at</c> and, on a duplicate, the ORIGINAL row's
    /// settlement columns, so the fast path compares against subscription watermarks exactly as the
    /// sweep does. With a null <c>acked_at</c> in their place, a waiter that registered after the ack
    /// would be given the consumed response again.
    /// </summary>
    public Task<SqlServerChannelMessage> InsertMessageAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
        => AsyncResponseRetry.ExecuteAsync(
            token => InsertMessageOnceAsync(id, correlationId, envelopeJson, retention, token),
            IsTransient,
            _options.PublishMaxAttempts,
            _options.PublishRetryBaseDelay,
            _options.PublishRetryMaxDelay,
            cancellationToken);

    private async Task<SqlServerChannelMessage> InsertMessageOnceAsync(Guid id, string correlationId, string envelopeJson, TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastMessagePruneTicks))
            await PruneExpiredMessagesAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    INSERT INTO {MessageTable} (id, correlation_id, envelope_json, expires_at)
                    OUTPUT inserted.created_at
                    SELECT @id, @correlation_id, @envelope_json, {AddMilliseconds("@retention_ms")}
                    WHERE NOT EXISTS (SELECT 1 FROM {MessageTable} WITH (UPDLOCK, HOLDLOCK) WHERE id = @id);
                    """;
                command.Parameters.AddWithValue("@id", id);
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                AddDocument(command, "@envelope_json", envelopeJson);
                command.Parameters.AddWithValue("@retention_ms", (long)retention.TotalMilliseconds);

                object? createdAt = null;
                try
                {
                    createdAt = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (SqlException ex) when (ex.Number is PrimaryKeyViolation or UniqueIndexViolation)
                {
                }

                if (createdAt is DateTime insertedCreatedAt)
                {
                    var stamped = new DateTimeOffset(insertedCreatedAt, TimeSpan.Zero);
                    return new SqlServerChannelMessage(id, correlationId, envelopeJson, stamped, ExpiresAtUtc: stamped + retention);
                }

                // Duplicate insert (WHERE NOT EXISTS suppressed it, or the key-violation race lost):
                // return the original row with its server-stamped created_at AND its settlement
                // columns, which the fast path compares with the watermark (see InsertMessageAsync).
                // This fallback is a SEPARATE statement, so a concurrent same-id publish is resolved
                // here deterministically: the HOLDLOCK range lock on the first statement serializes
                // against the competing insert, and this second statement reads its own fresh
                // snapshot/locks and sees the committed row.
                await using var lookup = connection.CreateCommand();
                lookup.CommandText = $"SELECT created_at, acked_at, acked_seq FROM {MessageTable} WHERE id = @id; {SqlServerFormerPrimary.IsReadOnlySql}";
                lookup.Parameters.AddWithValue("@id", id);
                await using var existing = await lookup.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                SqlServerChannelMessage? original = null;
                if (await existing.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    original = new SqlServerChannelMessage(
                        id,
                        correlationId,
                        envelopeJson,
                        new DateTimeOffset(existing.GetDateTime(0), TimeSpan.Zero),
                        existing.IsDBNull(1) ? null : new DateTimeOffset(existing.GetDateTime(1), TimeSpan.Zero),
                        existing.IsDBNull(2) ? null : existing.GetInt64(2));
                }

                // An insert that adds nothing is not refused, and a former primary may be the only one that has the row.
                await EnsureThePrimaryAnsweredAsync(existing, "Whether a response is stored already", cancellationToken).ConfigureAwait(false);
                if (original is { } stored)
                    return stored;

                // A missing row means the idempotent duplicate's original is already gone (pruned
                // mid-publish): the message is not persisted, so reporting success with a fabricated
                // app-clock timestamp would both lie about persistence and feed a client clock into the
                // server-clock watermark. Fail instead, so the publisher's error handling runs.
                throw new InvalidOperationException(
                    $"SQL Server response insert for message {id} found no row after a duplicate: the original no longer exists (pruned). The response is not persisted.");
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<SqlServerChannelMessage>> LoadMessagesAsync(
        string correlationId,
        DateTimeOffset sinceUtc,
        int batchSize,
        DateTimeOffset? afterCreatedAtUtc,
        Guid? afterId,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                // The envelope travels only for rows that are still open: neither acknowledged nor
                // claimed for recovery. Acknowledged rows are the consumed history that the sweep keeps
                // re-reading (they stay in the result set so a fan-out waiter in ANOTHER process still
                // receives them): with their bodies in it, the cost of a long-lived progress
                // subscription would grow with its whole retained history. A recovery-claimed row never
                // gets an acked_at, so it stays in that re-read for good, although no waiter can be
                // given it any more. The shared sweep fetches the envelope by id for the rare such row
                // a live subscription has not seen.
                //
                // A poll that has seen everything must cost the same however much history the id has kept:
                // - One lower bound on created_at, the later of the wait's start and the cursor. The cursor
                //   is a disjunction, from which no index range starts.
                // - The hint, because the server otherwise scans the whole table once an id has a few
                //   thousand rows, bound or no bound. The schema check demands the index.
                // - The inner TOP takes a page's rows in index order and stops. ORDER BY created_at, id is
                //   not the index's order, so alone it would read and sort everything behind the cursor for
                //   each page. WITH TIES adds the rest of the last row's clock tick, and the outer query
                //   sorts and cuts that: the same rows in the same order.
                command.CommandText =
                    $"""
                    SELECT id, correlation_id, envelope_json, created_at, acked_at, acked_seq, expires_at
                    FROM (
                        SELECT TOP (@limit) WITH TIES
                               id, correlation_id, CASE WHEN acked_at IS NULL AND recovery_claimed = 0 THEN envelope_json END AS envelope_json,
                               created_at, acked_at, acked_seq, expires_at
                        FROM {MessageTable} WITH (FORCESEEK({Quote(IndexName(_options.MessageTable, "correlation_created"))}(correlation_id, created_at)))
                        WHERE correlation_id = @correlation_id
                          AND created_at >= @since
                          AND expires_at > SYSUTCDATETIME()
                          {(afterCreatedAtUtc is null ? "" : "AND (created_at > @after_created_at OR (created_at = @after_created_at AND id > @after_id))")}
                        ORDER BY created_at
                    ) AS page
                    ORDER BY created_at, id
                    OFFSET 0 ROWS FETCH NEXT @limit ROWS ONLY;
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                var sinceParameter = command.Parameters.Add("@since", SqlDbType.DateTime2);
                sinceParameter.Scale = 7;
                sinceParameter.Value = (afterCreatedAtUtc > sinceUtc ? afterCreatedAtUtc.Value : sinceUtc).UtcDateTime;
                command.Parameters.AddWithValue("@limit", batchSize);
                if (afterCreatedAtUtc is not null)
                {
                    var cursorParameter = command.Parameters.Add("@after_created_at", SqlDbType.DateTime2);
                    cursorParameter.Scale = 7;
                    cursorParameter.Value = afterCreatedAtUtc.Value.UtcDateTime;
                    command.Parameters.AddWithValue("@after_id", afterId ?? throw new ArgumentNullException(nameof(afterId)));
                }

                return await ReadMessagesAsync(command, batchSize, cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The full rows (envelope included) for <paramref name="ids"/> under
    /// <paramref name="correlationId"/>, in sweep order — how the dispatch sweep hydrates the
    /// header-only rows (acknowledged or claimed for recovery) it still has to offer to a waiter.
    /// A row pruned between the sweep's page and this read is simply absent.
    /// </summary>
    public async Task<IReadOnlyList<SqlServerChannelMessage>> LoadMessagesByIdAsync(
        string correlationId,
        IReadOnlyList<Guid> ids,
        CancellationToken cancellationToken)
    {
        if (ids.Count == 0)
            return [];

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                // One parameter per id: a joined literal list would put ids into SQL text, and SQL
                // Server has no array parameter to bind instead. CHUNKED under the 2,100-parameter cap
                // (the heartbeat batches the same way): the sweep hands over up to a whole page, and
                // PendingMessageBatchSize is bounded only below. A page of 2,100+ acknowledged rows in
                // one statement would fail with error 8003, at the same row on every pass. Each chunk
                // is a contiguous slice of the page-ordered id list, so the concatenated results keep
                // page order.
                if (ids.Count <= HydrationChunkSize)
                    return await LoadMessagesByIdChunkAsync(connection, correlationId, ids, 0, ids.Count, cancellationToken).ConfigureAwait(false);

                var messages = new List<SqlServerChannelMessage>(ids.Count);
                for (var offset = 0; offset < ids.Count; offset += HydrationChunkSize)
                {
                    var count = Math.Min(HydrationChunkSize, ids.Count - offset);
                    messages.AddRange(await LoadMessagesByIdChunkAsync(connection, correlationId, ids, offset, count, cancellationToken).ConfigureAwait(false));
                }

                return messages;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Ids per hydration statement: one parameter each, plus the correlation id, under SQL Server's 2,100-parameter cap.</summary>
    internal const int HydrationChunkSize = 1000;

    private async Task<IReadOnlyList<SqlServerChannelMessage>> LoadMessagesByIdChunkAsync(
        SqlConnection connection,
        string correlationId,
        IReadOnlyList<Guid> ids,
        int offset,
        int count,
        CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        // The places left over name the last id again, which selects nothing more.
        var placeholders = new string[RowsPerStatement(count)];
        for (var i = 0; i < placeholders.Length; i++)
        {
            placeholders[i] = $"@id{i}";
            command.Parameters.Add(placeholders[i], SqlDbType.UniqueIdentifier).Value = ids[offset + Math.Min(i, count - 1)];
        }

        command.CommandText =
            $"""
            SELECT id, correlation_id, envelope_json, created_at, acked_at, acked_seq, expires_at
            FROM {MessageTable}
            WHERE correlation_id = @correlation_id
              AND id IN ({string.Join(", ", placeholders)})
              AND expires_at > SYSUTCDATETIME()
            ORDER BY created_at, id;
            """;
        AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
        return await ReadMessagesAsync(command, count, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the rows of a page. In sequence, for the sake of the envelope (see <see cref="SqlServerLargeText"/>): each
    /// column once, in the order of the statement, and none of them before it has arrived.
    /// </summary>
    private async Task<IReadOnlyList<SqlServerChannelMessage>> ReadMessagesAsync(SqlCommand command, int capacity, CancellationToken cancellationToken)
    {
        var messages = new List<SqlServerChannelMessage>(capacity);
        await using var reader = await command.ExecuteReaderAsync(_textRead, cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            messages.Add(new SqlServerChannelMessage(
                await reader.GetFieldValueAsync<Guid>(0, cancellationToken).ConfigureAwait(false),
                await reader.GetFieldValueAsync<string>(1, cancellationToken).ConfigureAwait(false),
                await reader.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false) ? null : await SqlServerLargeText.ReadAsync(reader, 2, command, cancellationToken).ConfigureAwait(false),
                new DateTimeOffset(await reader.GetFieldValueAsync<DateTime>(3, cancellationToken).ConfigureAwait(false), TimeSpan.Zero),
                await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false) ? null : new DateTimeOffset(await reader.GetFieldValueAsync<DateTime>(4, cancellationToken).ConfigureAwait(false), TimeSpan.Zero),
                await reader.IsDBNullAsync(5, cancellationToken).ConfigureAwait(false) ? null : await reader.GetFieldValueAsync<long>(5, cancellationToken).ConfigureAwait(false),
                new DateTimeOffset(await reader.GetFieldValueAsync<DateTime>(6, cancellationToken).ConfigureAwait(false), TimeSpan.Zero)));
        return messages;
    }

    /// <summary>
    /// The first page of each of many correlation ids in one statement, without the envelopes: the rows created after
    /// <c>AfterUtc</c>, in sweep order, at most <paramref name="pageSize"/> of an id. How the dispatch sweep finds the few
    /// waits that have something new (<see cref="LoadMessagesByIdAsync"/> brings the envelopes). The ids travel as those of
    /// a heartbeat do, two parameters each, so that up to 1,000 fit into a statement; the page of an id is read as
    /// <see cref="LoadMessagesAsync"/> reads one.
    /// </summary>
    /// <returns>One page per request, in the order of the requests.</returns>
    public async Task<IReadOnlyList<SqlServerChannelMessage>?[]> LoadFirstPagesAsync(
        IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)> requests,
        int pageSize,
        CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                // One text for every number up to a power of two (RowsPerStatement says why). Steps of ten would be too
                // coarse for a statement that is sent on every poll. The rows left over are NULL, and no message has
                // that correlation id.
                var asked = new string[Math.Min(1000, (int)BitOperations.RoundUpToPowerOf2((uint)requests.Count))];
                for (var n = 0; n < asked.Length; n++)
                {
                    (string? correlationId, DateTimeOffset? after) = n < requests.Count ? (requests[n].CorrelationId, requests[n].AfterUtc) : default((string?, DateTimeOffset?));
                    asked[n] = $"({n}, @correlation_id_{n}, @after_{n})";
                    AddText(command, $"@correlation_id_{n}", correlationId, CorrelationIdLength);
                    var afterParameter = command.Parameters.Add($"@after_{n}", SqlDbType.DateTime2);
                    afterParameter.Scale = 7;
                    afterParameter.Value = (object?)after?.UtcDateTime ?? DBNull.Value;
                }

                command.CommandText =
                    $"""
                    SELECT asked.n, page.id, page.correlation_id, page.created_at, page.acked_at, page.acked_seq, page.expires_at
                    FROM (VALUES {string.Join(", ", asked)}) AS asked (n, correlation_id, after_created_at)
                    CROSS APPLY (
                        SELECT TOP (@limit) WITH TIES id, correlation_id, created_at, acked_at, acked_seq, expires_at
                        FROM {MessageTable} WITH (FORCESEEK({Quote(IndexName(_options.MessageTable, "correlation_created"))}(correlation_id, created_at)))
                        WHERE correlation_id = asked.correlation_id
                          AND created_at > asked.after_created_at
                          AND expires_at > SYSUTCDATETIME()
                        ORDER BY created_at
                    ) AS page
                    ORDER BY asked.n, page.created_at, page.id;
                    """;
                command.Parameters.AddWithValue("@limit", pageSize);

                var pages = Enumerable.Range(0, requests.Count).Select(static _ => new List<SqlServerChannelMessage>()).ToArray();
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var page = pages[reader.GetInt32(0)];
                    if (page.Count == pageSize)
                        continue; // The rest of the last row's clock tick.
                    page.Add(new SqlServerChannelMessage(
                        reader.GetGuid(1),
                        reader.GetString(2),
                        EnvelopeJson: null,
                        new DateTimeOffset(reader.GetDateTime(3), TimeSpan.Zero),
                        reader.IsDBNull(4) ? null : new DateTimeOffset(reader.GetDateTime(4), TimeSpan.Zero),
                        reader.IsDBNull(5) ? null : reader.GetInt64(5),
                        new DateTimeOffset(reader.GetDateTime(6), TimeSpan.Zero)));
                }

                return pages;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Atomically claims a message for live delivery: sets <c>acked_at</c> unless the publisher has
    /// already routed it to the lost-subscriber path (<c>recovery_claimed</c>). Returns <c>false</c>
    /// when recovery owns the message, so a slow-but-live waiter does not deliver a response the
    /// recovery callback already handled. Multiple processes may each win this claim, preserving
    /// cross-process fan-out, because it gates only on <c>recovery_claimed</c>, not on <c>acked_at</c>.
    /// <para>
    /// <paramref name="onSending"/> runs right before the claim's command is sent, and
    /// <paramref name="cancellationToken"/> stops the claim only until then. A claim that fails
    /// earlier left the message as it was; one that fails later may have been applied.
    /// <paramref name="givenUp"/> ends the claim after that too, for a caller that has given it up and
    /// wants its connection back.
    /// </para>
    /// </summary>
    public async Task<bool> TryClaimForDeliveryAsync(Guid messageId, CancellationToken cancellationToken, Action? onSending = null, CancellationToken givenUp = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                // NEXT VALUE FOR is not allowed inside CASE/COALESCE, so the sequence value is drawn
                // into a variable first — one batch, one round trip; the unused draw on an
                // already-acked row just leaves a harmless sequence gap. The sequence is stamped ONLY
                // when this same update transitions acked_at from null (SET expressions read the
                // pre-update row): a row acked by a version without the sequence must stay unsequenced.
                // Back-filling it on a later fan-out re-claim would pair an OLD acked_at with a FRESH
                // sequence value, and a waiter that registered in the original ack's tick would then
                // read the tie as post-registration fan-out, replaying a response its predecessor
                // consumed.
                //
                // The draw is a write whatever the update finds, so a former primary refuses this claim in any
                // case: its "no" needs no question behind it, unlike that of the claim for recovery.
                command.CommandText =
                    $"""
                    DECLARE @seq bigint = NEXT VALUE FOR {AckSequence};
                    UPDATE {MessageTable}
                    SET acked_at = COALESCE(acked_at, SYSUTCDATETIME()),
                        acked_seq = CASE WHEN acked_at IS NULL THEN @seq ELSE acked_seq END
                    OUTPUT inserted.id
                    WHERE id = @id AND recovery_claimed = 0 AND expires_at > SYSUTCDATETIME();
                    """;
                command.Parameters.AddWithValue("@id", messageId);
                onSending?.Invoke();
                var result = await command.ExecuteScalarAsync(givenUp).ConfigureAwait(false);
                return result is not null and not DBNull;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Atomically claims a message for the lost-subscriber path: sets <c>recovery_claimed</c> only
    /// while no waiter has delivered (<c>acked_at IS NULL</c>). Returns <c>true</c> when recovery wins;
    /// <c>false</c> means a live waiter already took the message, so the publisher must not also fire
    /// the recovery callback. Row-level locking serializes this against <see cref="TryClaimForDeliveryAsync"/>.
    /// </summary>
    public async Task<bool> TryClaimForRecoveryAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    UPDATE {MessageTable}
                    SET recovery_claimed = 1
                    OUTPUT inserted.id
                    WHERE id = @id AND acked_at IS NULL;
                    {SqlServerFormerPrimary.IsReadOnlySql}
                    """;
                command.Parameters.AddWithValue("@id", messageId);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                var claimed = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                // "No" ends the publish as if a waiter had the response, so it counts only from a server that has them
                // all. Read on to there after a "yes" too: an error of the update can still follow its row.
                await EnsureThePrimaryAnsweredAsync(reader, "Whether a waiter has taken a response", cancellationToken).ConfigureAwait(false);
                return claimed;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the message is still stored, taken or not: tells a claim that matched no row because a
    /// waiter was faster from one whose message is gone.
    /// </summary>
    public async Task<bool> MessageExistsAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = $"SELECT 1 FROM {MessageTable} WHERE id = @id; {SqlServerFormerPrimary.IsReadOnlySql}";
                command.Parameters.AddWithValue("@id", messageId);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                var exists = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                // Also when it is: a former primary keeps rows that never reached the new one.
                await EnsureThePrimaryAnsweredAsync(reader, "Whether a response is still stored", cancellationToken).ConfigureAwait(false);
                return exists;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// One round trip for a subscription's registration watermark: the server's UTC clock (for
    /// the created-at bound) and a fresh position in the monotonic ack sequence (for the exact
    /// acked-history bound — see the watermark in the shared channel base).
    /// </summary>
    public async Task<(DateTimeOffset ServerTimeUtc, long StartSeq)> GetSubscriptionStartAsync(CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = $"SELECT SYSUTCDATETIME(), NEXT VALUE FOR {AckSequence};";
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                return (new DateTimeOffset(reader.GetDateTime(0), TimeSpan.Zero), reader.GetInt64(1));
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Returns the database server's current UTC time, used as a clock-safe delivery watermark.</summary>
    public async Task<DateTimeOffset> GetServerTimeUtcAsync(CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = "SELECT SYSUTCDATETIME();";
                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                return result switch
                {
                    DateTimeOffset dto => dto.ToUniversalTime(),
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
                    _ => DateTimeOffset.UtcNow
                };
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> IsMessageAcknowledgedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    SELECT CAST(CASE WHEN acked_at IS NOT NULL THEN 1 ELSE 0 END AS bit)
                    FROM {MessageTable}
                    WHERE id = @id AND expires_at > SYSUTCDATETIME();
                    """;
                command.Parameters.AddWithValue("@id", messageId);
                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                return result is bool acknowledged && acknowledged;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task UpsertSubscriberAsync(string correlationId, Guid registrationId, string instanceId, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastSubscriberPruneTicks))
            await PruneExpiredSubscribersAsync(cancellationToken).ConfigureAwait(false);

        await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    MERGE {SubscriberTable} AS target
                    USING (SELECT @correlation_id AS correlation_id, @registration_id AS registration_id) AS source
                        ON target.correlation_id = source.correlation_id AND target.registration_id = source.registration_id
                    WHEN MATCHED THEN
                        UPDATE SET instance_id = @instance_id,
                                   expires_at = {AddMilliseconds("@ttl_ms")}
                    WHEN NOT MATCHED THEN
                        INSERT (correlation_id, registration_id, instance_id, expires_at)
                        VALUES (@correlation_id, @registration_id, @instance_id, {AddMilliseconds("@ttl_ms")});
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                command.Parameters.AddWithValue("@registration_id", registrationId);
                AddText(command, "@instance_id", instanceId, InstanceIdLength);
                command.Parameters.AddWithValue("@ttl_ms", (long)ttl.TotalMilliseconds);
                await WriteSubscriberRowsAsync(command, cancellationToken).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task HeartbeatSubscribersAsync(
        string instanceId,
        IReadOnlyList<(string CorrelationId, Guid RegistrationId)> registrations,
        TimeSpan ttl,
        CancellationToken cancellationToken)
    {
        if (registrations.Count == 0)
            return;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await OnConnectionAsync(
            async connection =>
            {
                // Two parameters per row plus instance/ttl stays under SQL Server's 2100-parameter cap.
                const int batchSize = 1000;
                for (var offset = 0; offset < registrations.Count; offset += batchSize)
                {
                    var count = Math.Min(batchSize, registrations.Count - offset);
                    await using var command = connection.CreateCommand();
                    // The rows left over are NULL, and the statement leaves them out again.
                    var sourceRows = new string[RowsPerStatement(count)];
                    for (var index = 0; index < sourceRows.Length; index++)
                    {
                        (string? correlationId, Guid? registrationId) = index < count ? registrations[offset + index] : default((string?, Guid?));
                        sourceRows[index] = $"(@correlation_id_{index}, @registration_id_{index})";
                        AddText(command, $"@correlation_id_{index}", correlationId, CorrelationIdLength);
                        command.Parameters.Add($"@registration_id_{index}", SqlDbType.UniqueIdentifier).Value = (object?)registrationId ?? DBNull.Value;
                    }

                    // MERGE rather than a bare UPDATE: the caller only heartbeats registrations that are live in
                    // this process, so a missing row means the pruner deleted it (e.g. after a >timeout stall),
                    // and re-creating it here is what brings the waiter back from "permanently invisible".
                    //
                    // LOOP JOIN: for many rows the server otherwise joins them to a scan of the whole table, which
                    // reads every row for an update and so waits for those that other hosts are writing. A loop
                    // join looks up and locks its own rows only.
                    command.CommandText =
                        $"""
                        MERGE {SubscriberTable} AS target
                        USING (SELECT correlation_id, registration_id
                               FROM (VALUES {string.Join(", ", sourceRows)}) AS live (correlation_id, registration_id)
                               WHERE correlation_id IS NOT NULL) AS source
                            ON target.correlation_id = source.correlation_id AND target.registration_id = source.registration_id
                        WHEN MATCHED THEN
                            UPDATE SET instance_id = @instance_id,
                                       expires_at = {AddMilliseconds("@ttl_ms")}
                        WHEN NOT MATCHED THEN
                            INSERT (correlation_id, registration_id, instance_id, expires_at)
                            VALUES (source.correlation_id, source.registration_id, @instance_id, {AddMilliseconds("@ttl_ms")})
                        OPTION (LOOP JOIN);
                        """;
                    AddText(command, "@instance_id", instanceId, InstanceIdLength);
                    command.Parameters.AddWithValue("@ttl_ms", (long)ttl.TotalMilliseconds);
                    await WriteSubscriberRowsAsync(command, cancellationToken).ConfigureAwait(false);
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs one of the two statements that write the rows of waiters. Neither takes HOLDLOCK. That hint guards a
    /// missing key by locking the next key there is. This is a row of some other host, so a registration would wait
    /// for that host's heartbeat. And while the table is almost empty, as after an outage that has cost all waiters
    /// their rows, it is the same far key for everybody: hosts that all create their rows again would wait for each
    /// other in a circle, whatever the order of the rows, and the server would end one of them as the victim of a
    /// deadlock (1205). Without the hint a statement locks its own keys only, and no two hosts share one.
    /// <para>
    /// What the hint would prevent is that another statement inserts a key between this one's look and its insert,
    /// which then violates the key. Only this process writes these keys, so that was a statement of its own: an
    /// earlier heartbeat whose answer was lost, or another publish that asks whether the store takes writes. The
    /// row is there by then, so the statement is run again at once and renews it. That is no failed heartbeat.
    /// </para>
    /// </summary>
    private static async Task WriteSubscriberRowsAsync(SqlCommand command, CancellationToken cancellationToken)
    {
        const int maxAttempts = 3;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (SqlException ex) when (attempt < maxAttempts && ex.Number is PrimaryKeyViolation or UniqueIndexViolation)
            {
            }
        }
    }

    /// <summary>
    /// How many rows or ids a statement for <paramref name="count"/> of them is written for: 1, 10, 100
    /// or 1,000. The text of a statement is part of SQL Server's plan-cache key, so one written for
    /// exactly as many as there are compiles and keeps a plan for every number that ever occurs.
    /// </summary>
    private static int RowsPerStatement(int count) => count switch
    {
        <= 1 => 1,
        <= 10 => 10,
        <= 100 => 100,
        _ => 1000
    };

    public Task DeleteSubscriberAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken)
        => DeleteRowAsync(SubscriberTable, correlationId, registrationId, cancellationToken);

    public async Task<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (ShouldPrune(ref _lastSubscriberPruneTicks))
            await PruneExpiredSubscribersAsync(cancellationToken).ConfigureAwait(false);

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText =
                    $"""
                    SELECT COUNT_BIG(*)
                    FROM {SubscriberTable}
                    WHERE correlation_id = @correlation_id AND expires_at > SYSUTCDATETIME();
                    {SqlServerFormerPrimary.IsReadOnlySql}
                    """;
                AddText(command, "@correlation_id", correlationId, CorrelationIdLength);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                var count = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetInt64(0) : 0L;

                // Somebody who was counted needs no proof: the insert that follows is refused by itself.
                if (count == 0)
                    await EnsureThePrimaryAnsweredAsync(reader, "Whether anybody waits", cancellationToken).ConfigureAwait(false);
                return count;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The bounded table-wide prune statement for <paramref name="table"/> (durable-flow-store parity).
    /// An unbounded DELETE over a backlog past SQL Server's ~5,000-lock escalation threshold takes a
    /// table lock that stalls concurrent delivery claims on the same table — long enough for a live
    /// waiter's claim to lose to the recovery claim. The count it returns is what ends the drain, so
    /// the batch turns the row count back on for itself (transport dead-letter prune parity): under a
    /// server-wide NOCOUNT (<c>sp_configure 'user options', 512</c>) <c>ExecuteNonQuery</c> would
    /// return -1, and every drain would stop after its first batch.
    /// </summary>
    internal static string ExpiredPruneSql(string table)
        => $"SET NOCOUNT OFF; DELETE TOP ({OpportunisticPrune.BatchSize}) FROM {table} WITH (UPDLOCK, ROWLOCK, READPAST) WHERE expires_at <= SYSUTCDATETIME();";

    /// <summary>
    /// The batch around <see cref="ExpiredPruneSql"/>, which must not keep the publish it rides on
    /// waiting for somebody else's lock. READPAST leaves out rows another session holds. SQL Server
    /// refuses it under SERIALIZABLE, and a pooled session keeps the isolation level its last user set,
    /// so the batch sets its own (as the transport's do). The hint covers finding the rows, not the
    /// index entries a delete takes with them, nor a lock on a page or on the whole table: for those the
    /// wait is cut short, and a batch that runs into it is refused (error 1222; see
    /// <see cref="PruneExpiredBatchAsync"/>).
    /// <para>
    /// The delete finds a row by its entry in the index on <c>expires_at</c> and locks the row itself after
    /// that. A heartbeat that renews an expired row locks them the other way round, so the two can wait for
    /// each other. DEADLOCK_PRIORITY LOW makes the prune the one the server ends then, and not the heartbeat.
    /// </para>
    /// </summary>
    private static string ExpiredPruneBatchSql(string table)
        => $"SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SET LOCK_TIMEOUT 500; SET DEADLOCK_PRIORITY LOW; {ExpiredPruneSql(table)} SET DEADLOCK_PRIORITY NORMAL; SET LOCK_TIMEOUT -1;";

    /// <summary>The same batch without the rows that lie behind such a lock.</summary>
    private static string ExpiredPruneAroundLocksSql(string table, string[] keys)
        => $"SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SET DEADLOCK_PRIORITY LOW; {SqlServerPrune.AroundLocksSql(table, keys, "expires_at", "SYSUTCDATETIME()", OpportunisticPrune.BatchSize)} SET DEADLOCK_PRIORITY NORMAL;";

    // Every prune below is opportunistic housekeeping riding on a publish, a waiter registration, a
    // liveness probe, or a recovery load/scan, and goes through OpportunisticPrune: bounded batches
    // DRAINED under a budget, and every failure logged and swallowed. One batch per PruneInterval would
    // be a hard ceiling (1,000 expired messages per 30 s, ~33 rows/s per process), and an instance that
    // publishes faster outgrows it forever. Awaited bare, a prune chosen as a 1205 deadlock victim
    // would fail the waiter registration or publish it rides on, with the interval already used up in
    // ShouldPrune. Reads filter on expires_at, so a skipped prune costs only disk until the next
    // window. Each batch is its own autocommit statement, so draining stays under lock escalation.
    //
    // Each prunes its whole table, not the caller's correlation id: correlation ids are rarely reused,
    // so that would never reach the rows of a process that crashed with waiters in flight. Those
    // orphans, the registrations with their callback arguments and captured context among them, would
    // stay long after they have expired.

    private Task PruneExpiredRecoveryAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(RecoveryTable, ["correlation_id", "registration_id"], token),
            _logger,
            "SQL Server channel recovery-state prune",
            cancellationToken);

    private Task PruneExpiredMessagesAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(MessageTable, ["id"], token),
            _logger,
            "SQL Server channel message prune",
            cancellationToken);

    private Task PruneExpiredSubscribersAsync(CancellationToken cancellationToken)
        => OpportunisticPrune.DrainQuietlyAsync(
            token => PruneExpiredBatchAsync(SubscriberTable, ["correlation_id", "registration_id"], token),
            _logger,
            "SQL Server channel subscriber prune",
            cancellationToken);

    /// <summary>
    /// Deletes one batch. One that meets a lock on a page or on the table is refused as a whole. The rows that are not behind that
    /// lock are deleted then, by their <paramref name="keys"/>, and the answer says that some had to stay (see
    /// <see cref="SqlServerPrune"/>).
    /// </summary>
    private async Task<int> PruneExpiredBatchAsync(string table, string[] keys, CancellationToken cancellationToken)
    {
        try
        {
            return await OnConnectionAsync(
                async connection =>
                {
                    await using var command = connection.CreateCommand();
                    command.CommandText = ExpiredPruneBatchSql(table);
                    return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number == SqlServerPrune.LockRequestTimeout && !cancellationToken.IsCancellationRequested)
        {
            // Nothing of the batch was deleted.
        }

        return await OnConnectionAsync(
            async connection =>
            {
                await using var command = connection.CreateCommand();
                command.CommandText = ExpiredPruneAroundLocksSql(table, keys);
                return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is int answer ? answer : 0;
            },
            cancellationToken).ConfigureAwait(false);
    }

    private const int CorrelationIdLength = AsyncResponseChannelOptions.MaxCorrelationIdLength;
    private const int InstanceIdLength = 200;

    /// <summary>
    /// Binds a text value for a column of <paramref name="columnLength"/> characters, with one declared
    /// type for every value. <c>AddWithValue</c> declares <c>nvarchar</c> at the length of this one,
    /// and the declaration is part of the plan-cache key, so every new length would compile and keep a
    /// plan of its own. One character longer than the column, because SqlClient cuts a longer value
    /// down to the declared size without a word: this way the server still refuses it instead of taking
    /// the shortened one, which can be somebody else's id.
    /// </summary>
    private static void AddText(SqlCommand command, string name, string? value, int columnLength)
        => command.Parameters.Add(name, SqlDbType.NVarChar, columnLength + 1).Value = (object?)value ?? DBNull.Value;

    /// <summary>Binds a JSON document as <c>nvarchar(max)</c>, whatever its length, for the reason <see cref="AddText"/> gives.</summary>
    private static void AddDocument(SqlCommand command, string name, string json)
        => command.Parameters.Add(name, SqlDbType.NVarChar, -1).Value = json;

    /// <summary>
    /// Runs <paramref name="statement"/> on a connection of its own. Every statement of the store runs here,
    /// because any of them may be the first that a former primary refuses, and the pools go on handing that
    /// server out until they are emptied (see <see cref="SqlServerFormerPrimary"/>).
    /// <para>
    /// What the server has rolled back as the victim of a deadlock (1205) is run again, a few times at once: nothing of
    /// it was applied. Taken for a claim whose outcome is unknown, one would hold its waiter's response back.
    /// </para>
    /// <para>
    /// Nothing else is repeated here: a publish has its own retries, the heartbeat comes back within a second, and the
    /// caller of a registration learns of the failure before anything has been sent. What nobody else repeats goes
    /// through <see cref="OnceMoreAfterAFormerPrimaryAsync"/>.
    /// </para>
    /// </summary>
    private Task<T> OnConnectionAsync<T>(Func<SqlConnection, Task<T>> statement, CancellationToken cancellationToken)
        => AsyncResponseRetry.ExecuteAsync(
            token => OnceOnConnectionAsync(statement, token),
            static failure => failure is SqlException { Number: DeadlockVictim },
            maxAttempts: 5,
            baseDelay: TimeSpan.FromMilliseconds(10),
            maxDelay: TimeSpan.FromMilliseconds(200),
            cancellationToken);

    private const int DeadlockVictim = 1205;

    private async Task<T> OnceOnConnectionAsync<T>(Func<SqlConnection, Task<T>> statement, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await statement(connection).ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw; // Not reached: LeaveOn returns false.
        }
    }

    private Task OnConnectionAsync(Func<SqlConnection, Task> statement, CancellationToken cancellationToken)
        => OnConnectionAsync(
            async connection =>
            {
                await statement(connection).ConfigureAwait(false);
                return true;
            },
            cancellationToken);

    /// <summary>
    /// Fails a question that a database without writes has answered (see <see cref="SqlServerFormerPrimary.Refuse"/>).
    /// <paramref name="reader"/> is at the answer, and <see cref="SqlServerFormerPrimary.IsReadOnlySql"/> was sent
    /// behind it.
    /// <para>
    /// For answers that are acted upon once and for all: a secondary may lack the newest rows. "No row" of a write
    /// is such an answer too, because SQL Server refuses a write only when there is a row to change. The poll for an
    /// acknowledgement and the pages of the dispatch loop are asked again and again, so they take what they get.
    /// </para>
    /// </summary>
    private async Task EnsureThePrimaryAnsweredAsync(SqlDataReader reader, string question, CancellationToken cancellationToken)
    {
        if (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false)
            && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            && await reader.GetFieldValueAsync<bool>(0, cancellationToken).ConfigureAwait(false))
        {
            throw _formerPrimary.Refuse(question);
        }
    }

    /// <summary>
    /// Opens a connection for a read that hands out its rows one by one. They cannot be taken back, so whether the
    /// server may be believed about <paramref name="question"/> is asked before the first of them, not behind the last.
    /// </summary>
    private async Task<SqlConnection> OpenToHandOutRowsAsync(string question, CancellationToken cancellationToken)
    {
        var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using var command = connection.CreateCommand();
            command.CommandText = SqlServerFormerPrimary.IsReadOnlySql;
            if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
                throw _formerPrimary.Refuse(question);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Runs <paramref name="call"/>, and once more when it has met a former primary, which has changed nothing. The pools
    /// are empty by then, so the next connection leads to where the server's name does. For what nobody else repeats.
    /// </summary>
    private static async Task<T> OnceMoreAfterAFormerPrimaryAsync<T>(Func<Task<T>> call)
    {
        try
        {
            return await call().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ReadOnlyServerException or SqlException { Number: SqlServerFormerPrimary.ReadOnlyDatabase })
        {
            return await call().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// How often the pool may be started afresh after a login that got through: each of its sessions has to
    /// log in again, which a server that lets in only some should not see all the time.
    /// </summary>
    private static readonly TimeSpan PoolRestartInterval = TimeSpan.FromSeconds(10);

    private static void ClearPool(string connectionString)
    {
        using var connection = new SqlConnection(connectionString); // Names the pool; it is never opened.
        SqlConnection.ClearPool(connection);
    }

    /// <summary>
    /// Opens a connection: takes a session from the pool, or logs in past it when the pool refuses and no
    /// pause holds (see the constructor). The pool is asked first even then, because a server can refuse
    /// new logins and go on serving the sessions it has. Without a pool every open is a login, and the
    /// pause holds for all.
    /// </summary>
    private async Task<SqlConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        var failure = _pooled ? null : _logins.Failure;
        if (failure is null)
        {
            try
            {
                return await OpenAsync(_connectionString, cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException ex) when (!cancellationToken.IsCancellationRequested)
            {
                failure = ExceptionDispatchInfo.Capture(ex);
            }
        }

        return await LogInAsync(failure, cancellationToken).ConfigureAwait(false);
    }

    private async Task<SqlConnection> LogInAsync(ExceptionDispatchInfo failure, CancellationToken cancellationToken)
    {
        var connection = await _logins.TryAsync((SqlException)failure.SourceException, () => OpenPastThePoolAsync(cancellationToken), cancellationToken).ConfigureAwait(false);
        if (connection is null)
            failure.Throw();

        // The pool would go on refusing for the rest of its own pause. As long as it must not be emptied
        // again, whoever it refuses comes here and logs in at once (see SqlServerLoginPause.OldNews).
        if (OpportunisticPrune.ShouldRun(ref _lastPoolRestart, PoolRestartInterval))
            ClearPool(_connectionString);
        return connection;
    }

    private async Task<SqlConnection> OpenPastThePoolAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await OpenAsync(_secondConnectionString, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not TimeoutException) // All its sessions are in use, and good.
        {
            // The next attempt has to ask the server anew. This pool would refuse as well, hand out a session
            // from before, or have it wait for the login of a caller who gave up.
            ClearPool(_secondConnectionString);
            throw;
        }
    }

    /// <summary>
    /// Opens one connection. An error of the open itself is marked as an outage of the channel (see
    /// <see cref="ChannelOutage"/>), whatever its number: the server was not reached or let nobody in,
    /// and the statement behind the open never ran.
    /// </summary>
    private static async Task<SqlConnection> OpenAsync(string connectionString, CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(connectionString);
        try
        {
            // Pool exhaustion surfaces as a transient TimeoutException (see the helper), so the
            // retry policies and the sweep's outage breaker count it.
            await SqlServerTransientFaults.OpenAsync(connection, cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch (SqlException ex) when (!cancellationToken.IsCancellationRequested && ChannelOutage.Mark(ex))
        {
            throw; // Not reached: Mark returns false, and the clause below disposes the connection.
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public static void ValidateIdentifier(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new InvalidOperationException($"{nameof(SqlServerAsyncResponseChannelOptions)}.{name} must be configured.");
        if (!IsIdentifier(value))
            throw new InvalidOperationException(
                $"{nameof(SqlServerAsyncResponseChannelOptions)}.{name} '{value}' must be a simple SQL Server identifier (letters, digits, and underscores; not starting with a digit).");
        // sysname caps identifiers at 128; an over-limit name fails at DDL time with a raw
        // "identifier too long" error instead of an actionable configuration error.
        if (value.Length > IdentifierCap)
            throw new InvalidOperationException(
                $"{nameof(SqlServerAsyncResponseChannelOptions)}.{name} '{value}' is {value.Length} characters; SQL Server identifiers are limited to {IdentifierCap}.");
    }

    private static bool IsIdentifier(string value)
    {
        if (value.Length == 0 || !(char.IsAsciiLetter(value[0]) || value[0] == '_'))
            return false;

        foreach (var c in value)
        {
            if (!(char.IsAsciiLetterOrDigit(c) || c == '_'))
                return false;
        }

        return true;
    }

    private static string Quote(string identifier) => "[" + identifier + "]";

    /// <summary>SQL Server's identifier length cap (sysname); longer names error at DDL time.</summary>
    internal const int IdentifierCap = 128;

    // Suffix space is RESERVED before capping in BOTH derived-name helpers. Were the whole
    // "{table}{suffix}" truncated, a maximum-length table name would derive exactly its own name (the
    // sequence then collides with the table in the schema-object namespace, and CREATE SEQUENCE fails),
    // or the table's two indexes would derive one shared name (the second IF NOT EXISTS guard then
    // matches the first index and silently skips creation).
    private static string SequenceName(string table)
        => RelationalNamePlan.DerivedName(table, "_ack_seq", IdentifierCap);

    private static string IndexName(string table, string suffix)
        => RelationalNamePlan.DerivedName(table, $"_{suffix}_idx", IdentifierCap);

    /// <summary>
    /// Validates the effective schema-object name plan: the three configured tables plus the
    /// derived ack sequence must be pairwise distinct (they share SQL Server's schema-scoped
    /// object namespace, and a table whose name ends exactly where the reserved "_ack_seq" stem
    /// truncates derives its own name). Index names live in per-table namespaces and carry
    /// distinct reserved suffixes, so they cannot collide once the tables are distinct.
    /// Comparison is case-insensitive to match SQL Server's default catalog collations.
    /// </summary>
    public static void ValidateNamePlan(SqlServerAsyncResponseChannelOptions options)
    {
        (string Role, string Name)[] plan =
        [
            ($"{nameof(options.RecoveryStateTable)} table", options.RecoveryStateTable),
            ($"{nameof(options.MessageTable)} table", options.MessageTable),
            ($"{nameof(options.SubscriberTable)} table", options.SubscriberTable),
            ("ack sequence (derived from MessageTable)", SequenceName(options.MessageTable)),
        ];
        RelationalNamePlan.RequireDistinct(
            plan,
            nameof(SqlServerAsyncResponseChannelOptions),
            ". Tables and the sequence derived from MessageTable share one schema-object namespace and must be distinct " +
            "(long names reserve suffix space by truncating the table stem). Shorten or de-overlap the configured table names.");
    }

    /// <summary>
    /// SQL expression adding a millisecond bigint parameter to the database clock. DATEADD only takes
    /// int arguments, so the value is split into whole seconds and a sub-second remainder — TTLs and
    /// retentions stay on the database clock, immune to app-side clock skew, without overflowing on
    /// long spans such as the 7-day recovery expiry.
    /// </summary>
    internal static string AddMilliseconds(string parameterName)
        => $"DATEADD(SECOND, CAST({parameterName} / 1000 AS int), DATEADD(MILLISECOND, CAST({parameterName} % 1000 AS int), SYSUTCDATETIME()))";

    /// <summary>
    /// The fault classification the shared channel base goes by: the retryable errors of a statement,
    /// and whatever kept this host from its store altogether (marked where that is noticed).
    /// </summary>
    internal static bool IsTransient(Exception exception)
        => SqlServerTransientFaults.IsTransient(exception) || ChannelOutage.IsMarked(exception);

    /// <summary>
    /// Stable application-lock resource for serializing schema creation. It must be deterministic
    /// across processes and identical to the transport store's resource for the same schema so both
    /// serialize their shared CREATE SCHEMA.
    /// </summary>
    internal static string SchemaLockResource(string schemaName)
        => $"asyncresponse:ddl:{schemaName}";

    /// <summary>
    /// Time-gates opportunistic pruning so the housekeeping DELETE runs at most once per
    /// <see cref="SqlServerAsyncResponseChannelOptions.PruneInterval"/> instead of on every operation.
    /// Read queries already filter on <c>expires_at</c>, so throttling pruning never affects correctness.
    /// </summary>
    /// <remarks>
    /// Monotonic (see <see cref="OpportunisticPrune.ShouldRun"/>): by the wall clock, a backward step
    /// would suspend the housekeeping for the size of the step.
    /// </remarks>
    private bool ShouldPrune(ref long lastTicks)
        => OpportunisticPrune.ShouldRun(ref lastTicks, _options.PruneInterval);
}
