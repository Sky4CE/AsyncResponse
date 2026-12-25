using System.Buffers;
using System.Data;
using System.Runtime.ExceptionServices;
using System.Text;
using AsyncResponse;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Internal;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the SQL Server durable-flow state store.</summary>
    public static class SqlServerDurableFlowServiceCollectionExtensions
    {
        /// <summary>Stores durable-flow state in SQL Server.</summary>
        public static AsyncResponseRegistrationBuilder WithSqlServerDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<SqlServerDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: schema provisioning is cached per store instance, and the
            // executor resolves the store from a fresh scope per flow execution — a scoped store
            // would re-run EnsureCreated's DDL round-trip on every run.
            builder.Services.TryAddSingleton<SqlServerFlowStateStore>();
            return builder.WithDurableFlows<SqlServerFlowStateStore, SqlServerDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.SqlServer
{
/// <summary>Options for the SQL Server durable-flow state store.</summary>
public sealed class SqlServerDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>
    /// SQL Server connection string. Required. The store opens it with connection pools of its own, unless the string sets
    /// <c>Pool Blocking Period</c> to <c>AlwaysBlock</c> or <c>NeverBlock</c>: a login that the server refuses is tried ever
    /// more rarely, and a server that is back after an outage is found at once.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Database schema that contains the durable-flow table. Default: <c>dbo</c>.</summary>
    public string SchemaName { get; set; } = "dbo";

    /// <summary>Table storing one durable-flow ledger row per flow id.</summary>
    public string TableName { get; set; } = "asyncresponse_flow_state";

    /// <summary>
    /// Creates the schema and the table, with its expiry index, on first use. A table that is there already gets a
    /// missing expiry index ahead of a prune; that it cannot be created is a warning.
    /// </summary>
    public bool AutoCreateSchema { get; set; } = true;

    /// <summary>
    /// How often <see cref="SqlServerFlowStateStore.TryCreateAsync"/> opportunistically runs a
    /// budgeted prune of expired rows: batches of 1000 until one comes back short or
    /// <see cref="PruneBudget"/> lapses (loads already treat expired state as absent; pruning
    /// bounds table growth). Zero or negative prunes on every create. Default: 5 minutes.
    /// </summary>
    public TimeSpan PruneInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Wall-clock budget of one opportunistic prune. The prune deletes expired rows in batches of
    /// 1000 until one comes back short or this budget lapses; the first batch always runs, and
    /// zero means that batch alone. One batch per default interval is about 3 rows per second,
    /// and the table of an instance that creates flows faster than that grows without end. The
    /// create that triggers the prune waits for it, so the budget also bounds that create's added
    /// latency. The outcome is reported on the <c>AsyncResponse</c> meter
    /// (<c>asyncresponse.flow_state.pruned_rows</c>, <c>prune_failures</c>,
    /// <c>prune_budget_exhausted</c>) and the store's logger. Default: 2 seconds.
    /// </summary>
    public TimeSpan PruneBudget { get; set; } = DurableFlowStoreShared.DefaultPruneBudget;

    /// <summary>
    /// Maximum serialized flow-state size in bytes accepted by writes; oversized ledgers fail fast
    /// with an actionable error instead of an opaque provider error. Default: <c>null</c>
    /// (unlimited — <c>nvarchar(max)</c> is effectively unbounded), settable as an operator budget.
    /// </summary>
    public long? MaxStateBytes { get; set; }

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        DurableFlowStoreShared.ValidateConnectionString(ConnectionString, nameof(SqlServerDurableFlowOptions));
        _ = DurableFlowStoreShared.ParseConnectionString(
            ConnectionString!, nameof(SqlServerDurableFlowOptions), "Microsoft.Data.SqlClient", static text => new SqlConnectionStringBuilder(text));
        DurableFlowStoreShared.ValidateIdentifier(SchemaName, $"{nameof(SqlServerDurableFlowOptions)}.{nameof(SchemaName)}", "SQL Server", identifierCap: 128);
        DurableFlowStoreShared.ValidateIdentifier(TableName, $"{nameof(SqlServerDurableFlowOptions)}.{nameof(TableName)}", "SQL Server", identifierCap: 128);
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(SqlServerDurableFlowOptions));
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(SqlServerDurableFlowOptions));
        DurableFlowStoreShared.ValidatePruneBudget(PruneBudget, nameof(SqlServerDurableFlowOptions));
    }
}

/// <summary>SQL Server implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class SqlServerFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults
{
    private readonly ILogger<SqlServerFlowStateStore>? _logger;

    private readonly SqlServerDurableFlowOptions _options;
    private readonly SqlServerConnections _connections;
    private readonly SqlServerFormerPrimary _formerPrimary;
    private readonly CommandBehavior _ledgerRead;
    private readonly ExpiryIndexUpkeep _expiryIndex;
    private readonly FirstUseGate _ensureGate = new();
    private long _lastPruneTicks;
    private volatile bool _created;

    public SqlServerFlowStateStore(IOptions<SqlServerDurableFlowOptions> options, ILogger<SqlServerFlowStateStore>? logger = null)
    {
        _options = options.Value;
        _options.Validate();
        _logger = logger;

        _connections = new SqlServerConnections(_options.ConnectionString!);
        _formerPrimary = new SqlServerFormerPrimary(_connections.Pools);
        _ledgerRead = SqlServerLargeText.BehaviorFor(_options.ConnectionString!);
        _expiryIndex = new ExpiryIndexUpkeep("SQL Server", $"{_options.SchemaName}.{_options.TableName}", IndexName, logger);
    }

    /// <summary>
    /// The clock of the pause between two attempts at a missing expiry index and of <see cref="DurableFlowStoreShared.CallProgress"/>
    /// (test seam).
    /// </summary>
    internal TimeProvider Clock
    {
        get => _expiryIndex.Clock;
        set => _expiryIndex.Clock = value;
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadRunAsync(flowId, mustBeCurrent: false, cancellationToken);

    /// <summary>
    /// <see cref="LoadAsync"/>, but a run that is there counts only from a server that takes
    /// writes, too: a standby may have an older copy of it.
    /// </summary>
    Task<FlowState?> IFlowStateStore.LoadCurrentAsync(string flowId, CancellationToken cancellationToken)
        => LoadRunAsync(flowId, mustBeCurrent: true, cancellationToken);

    private async Task<FlowState?> LoadRunAsync(string flowId, bool mustBeCurrent, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return null;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // All expiry/lease time math in this store runs on the database clock (SYSUTCDATETIME()),
        // never an app-computed timestamp: with multiple workers, app clock skew beyond the lease
        // window would let two nodes both consider a lease expired and double-run a flow.
        return await RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = LoadSql;
            AddText(command, "@flow_id", flowId);

            await using var reader = await command.ExecuteReaderAsync(_ledgerRead, token).ConfigureAwait(false);
            string? stateJson = null;
            var revision = 0L;
            if (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                stateJson = await SqlServerLargeText.ReadAsync(reader, 0, command, token).ConfigureAwait(false);
                revision = await reader.GetFieldValueAsync<long>(1, token).ConfigureAwait(false);
            }

            if ((stateJson is null || mustBeCurrent) && await RefusesWritesAsync(reader, token).ConfigureAwait(false))
                throw _formerPrimary.Refuse($"The state of durable flow {DurableFlowStoreShared.Quoted(flowId)}");

            return stateJson is null ? null : DurableFlowStoreShared.ReadState(flowId, stateJson, revision);
        }, cancellationToken, mayRunTwice: true).ConfigureAwait(false);
    }

    /// <summary>Goes on to the answer of <see cref="SqlServerFormerPrimary.IsReadOnlySql"/>, the next result set.</summary>
    private static async Task<bool> RefusesWritesAsync(SqlDataReader reader, CancellationToken cancellationToken)
        => await reader.NextResultAsync(cancellationToken).ConfigureAwait(false)
            && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            && reader.GetBoolean(0);

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        DurableFlowStoreShared.RefuseIgnoredSpace(flowId, "SQL Server");
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "SQL Server");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        DurableFlowStoreShared.RefuseIgnoredSpace(flowId, "SQL Server");
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "SQL Server");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (DurableFlowStoreShared.ShouldPrune(ref _lastPruneTicks, _options.PruneInterval))
        {
            if (_options.AutoCreateSchema)
                await _expiryIndex.EnsureAsync(EnsureExpiryIndexAsync, cancellationToken).ConfigureAwait(false);
            await DurableFlowStoreShared.PruneQuietlyAsync(() => PruneExpiredAsync(cancellationToken), _options.PruneBudget, "SQL Server", _logger, cancellationToken).ConfigureAwait(false);
        }

        var revision = state.Revision;
        return await ChangeRowAsync(flowId, CreateSql, command =>
        {
            AddLedger(command, stateJson);
            command.Parameters.AddWithValue("@ttl_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(ttl));
            command.Parameters.AddWithValue("@revision", revision);
        }, cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateUpdate(flowId, state, expectedRevision, ttl);
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return false;

        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "SQL Server");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var newRevision = state.Revision;
        return await ChangeRowAsync(flowId, UpdateSql, command =>
        {
            AddLedger(command, stateJson);
            command.Parameters.AddWithValue("@ttl_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(ttl));
            command.Parameters.AddWithValue("@expected_revision", expectedRevision);
            command.Parameters.AddWithValue("@new_revision", newRevision);
            AddText(command, "@lease_id", leaseId);
        }, cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // A lease that is somebody else's by now is no failure. One that a former primary does not know is: the
        // run's next wake-up would wait for its end.
        await ChangeRowAsync(flowId, ReleaseSql, command => AddText(command, "@lease_id", leaseId), cancellationToken, mayRunTwice: true).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return FlowLeaseObservation.Unheld;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // The two lease columns exactly as stored — deliberately no SYSUTCDATETIME() predicate,
        // unlike every other statement in this store: an expired lease nobody has taken over must
        // keep reading as the same lease, because the engine's proof of a live holder is that two
        // observations DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call, on the
        // database clock. datetime2 carries no zone and reads back Unspecified; the value is
        // SYSUTCDATETIME() arithmetic, and the shared shaper stamps it UTC at full datetime2(7)
        // precision. For the same reason only a server that takes writes may answer: an older
        // answer from a standby, followed by one from the primary, differs without any holder.
        return await RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = ReadCommitted + $"SELECT lease_id, lease_expires_at_utc FROM {Table} WHERE flow_id = @flow_id;\n" + SqlServerFormerPrimary.IsReadOnlySql;
            AddText(command, "@flow_id", flowId);

            await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            var observed = await reader.ReadAsync(token).ConfigureAwait(false)
                ? DurableFlowStoreShared.LeaseObservation(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1))
                : FlowLeaseObservation.Unheld;
            return await RefusesWritesAsync(reader, token).ConfigureAwait(false)
                ? throw _formerPrimary.Refuse($"The lease of durable flow {DurableFlowStoreShared.Quoted(flowId)}")
                : observed;
        }, cancellationToken, mayRunTwice: true).ConfigureAwait(false);
    }

    /// <summary>Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>).</summary>
    bool IFlowStoreFaults.IsOutage(Exception error) => SqlServerTransientFaults.IsTransient(error);

    /// <summary>The refusal that <c>LeaveOn</c> empties the pool for.</summary>
    bool IFlowStoreFaults.IsRefusedAsReadOnly(Exception error)
        => error is SqlException refused && refused.Errors.Cast<SqlError>().Any(static one => one.Number == SqlServerFormerPrimary.ReadOnlyDatabase);

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return false;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await ChangeRowAsync(flowId, DeleteSql, static _ => { }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs a statement that ends in <see cref="Outcome"/> on the run's row, and says whether it changed it. "No"
    /// counts only from a server that takes writes. SQL Server refuses a write to a read-only database when it comes
    /// to a row, so one that came to none may pass there without an error, and "no" to a renewal gives a healthy lease up.
    /// </summary>
    private Task<bool> ChangeRowAsync(string flowId, string sql, Action<SqlCommand> addParameters, CancellationToken cancellationToken, bool mayRunTwice = false)
        => RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            AddText(command, "@flow_id", flowId);
            addParameters(command);
            var (changed, refusesWrites) = await ExecuteChangeAsync(command, token).ConfigureAwait(false);
            if (changed == 0 && refusesWrites)
                throw _formerPrimary.Refuse($"A change of durable flow {DurableFlowStoreShared.Quoted(flowId)}");
            return changed > 0;
        }, cancellationToken, mayRunTwice);

    /// <summary>Runs a statement that ends in <see cref="Outcome"/> and reads what that says.</summary>
    private static async Task<(int Changed, bool RefusesWrites)> ExecuteChangeAsync(SqlCommand command, CancellationToken cancellationToken)
    {
        int? changed = null;
        var refusesWrites = false;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        do
        {
            // The store's own answers come last. A trigger on the table may send result sets of its own before them.
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                continue;

            switch (reader.GetValue(0))
            {
                case int count:
                    changed = count;
                    break;
                case bool answer:
                    refusesWrites = answer;
                    break;
            }
        }
        while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false));

        return changed is { } rows
            ? (rows, refusesWrites)
            : throw new InvalidOperationException("The SQL Server durable-flow store was not told how many rows its statement has changed, so it does not know whether the change was made.");
    }

    // One bounded batch per call; DurableFlowStoreShared.PruneQuietlyAsync repeats it under
    // the PruneBudget while batches come back full (policy shared by all relational stores): an
    // unbatched DELETE over a large expired backlog holds row locks and bloats one
    // transaction for the unlucky create that triggered the prune. Loads already filter on
    // expiry, so any backlog beyond the budget just waits for the next interval.
    //
    // A batch that meets a lock on a page or on the table is refused as a whole. The rows that are not behind that lock are
    // deleted then, and the answer says that some had to stay (see SqlServerPrune).
    private async Task<int> PruneExpiredAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await PruneAsync(PruneSql).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number == SqlServerPrune.LockRequestTimeout && !cancellationToken.IsCancellationRequested)
        {
            // Nothing of the batch was deleted.
        }

        return await PruneAsync(PruneAroundLocksSql).ConfigureAwait(false);

        Task<int> PruneAsync(string sql) => RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            return (await ExecuteChangeAsync(command, token).ConfigureAwait(false)).Changed;
        }, cancellationToken);
    }

    /// <summary>
    /// The table's shape while the host starts (see <see cref="IFlowStateStoreStartupProbe"/>): what the
    /// first operation would refuse, refused where a deploy sees it. No DDL, and an absent table is left
    /// to the first operation.
    /// </summary>
    Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
        => _created
            ? Task.CompletedTask
            : DurableFlowStoreShared.CheckTableAtHostStartAsync(CheckExistingTableAsync, StartupProbeTimeout, "SQL Server", _logger, cancellationToken);

    /// <summary>Longest the host start waits for the table check before leaving it to the first operation (settable as a test seam).</summary>
    internal TimeSpan StartupProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);

    private async Task CheckExistingTableAsync(CancellationToken cancellationToken)
    {
        // Not from the pool. Where the connection string has a blocking period of its own, SqlClient refuses every other
        // caller of the same pool for five seconds and more after a login that failed, and at host start those are the
        // application's.
        var connectionString = new SqlConnectionStringBuilder(_options.ConnectionString) { Pooling = false }.ConnectionString;
        await using var connection = await DurableFlowStoreShared.OpenConnectionAsync<SqlConnection>(connectionString, cancellationToken).ConfigureAwait(false);
        await SetReadCommittedAsync(connection, cancellationToken).ConfigureAwait(false);
        if (await VerifyExistingTableAsync(connection, cancellationToken).ConfigureAwait(false))
            _created = true;
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
        => _created ? Task.CompletedTask : _ensureGate.RunAsync(() => _created, EnsureCreatedCoreAsync, cancellationToken);

    private async Task EnsureCreatedCoreAsync(CancellationToken cancellationToken)
        => _created = await RunAsync(async (connection, token) =>
        {
            await SetReadCommittedAsync(connection, token).ConfigureAwait(false);

            // Look first: a finished table needs neither the right to create nor the schema's lock, which
            // every host of a fleet that starts together would queue for.
            if (await VerifyExistingTableAsync(connection, token).ConfigureAwait(false))
                return true;

            // Operator-managed schema and the migration has not run yet: the first query surfaces a clear
            // SQL Server error (the documented "create it yourself, later" workflow), and _created stays
            // unlatched so a later operation re-verifies once the migration lands.
            if (!_options.AutoCreateSchema)
                return false;

            await CreateTableAsync(connection, token).ConfigureAwait(false);
            return true;
        }, cancellationToken).ConfigureAwait(false);

    /// <summary>Creates the schema and the table, with its index, where they are still missing, and verifies what is there then.</summary>
    private async Task CreateTableAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        // Serialize schema creation across processes. The IF-NOT-EXISTS guards are not atomic
        // against a concurrent create of the same object (catalog errors 2714/2627). The
        // transaction-scoped application lock (keyed by schema, shared with the channel/transport
        // packages) lets one instance build the schema while the rest wait and then find it
        // already present.
        await using (var lockCommand = ApplicationLockCommand(connection, transaction, DurableFlowStoreShared.SchemaLockResource(_options.SchemaName), lockTimeoutMilliseconds: 60_000))
            await lockCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        // The index is created with the table only, while that is empty and nobody else has seen it. On a table
        // that exists the build waits for its writers and takes as long as the table is large (see EnsureExpiryIndexAsync).
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            $"""
            IF SCHEMA_ID(N'{_options.SchemaName}') IS NULL
                EXEC(N'CREATE SCHEMA {Quote(_options.SchemaName)}');

            IF OBJECT_ID(N'{_options.SchemaName}.{_options.TableName}', N'U') IS NULL
            BEGIN
                CREATE TABLE {Table} (
                    flow_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
                    state_json nvarchar(max) NOT NULL,
                    expires_at_utc datetime2 NOT NULL,
                    updated_at_utc datetime2 NOT NULL,
                    -- The DEFAULT has no name of its own: one derived from the table's could pass SQL Server's 128 characters.
                    revision bigint NOT NULL DEFAULT 0,
                    lease_id nvarchar(64) NULL,
                    lease_expires_at_utc datetime2 NULL
                );
                {CreateExpiryIndexSql}
            END;
            """;
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex)
        {
            // The batch can break BEFORE the verification below runs: a name held by a view fails the CREATE
            // outright with error 2714. Run the same catalog checks now, on a fresh connection (the objects in
            // question are somebody else's and already committed) after rolling this transaction back, so the
            // operator gets the precise reason.
            await SqlServerRelationVerifier.ThrowDiagnosedCollisionAsync(
                OpenConnectionAsync,
                ex,
                transaction,
                _options.SchemaName,
                "durable-flow",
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
    }

    /// <summary>
    /// Builds the expiry index of a table that is there without one (see <see cref="ExpiryIndexUpkeep"/>): in a
    /// transaction of its own, under a lock scoped to this table, so that nothing else on the schema waits for it.
    /// Any index led by the expiry serves the prune, whatever its name.
    /// </summary>
    private Task EnsureExpiryIndexAsync()
        => OnConnectionAsync(async (connection, token) =>
        {
            await SetReadCommittedAsync(connection, token).ConfigureAwait(false);
            if (await ExpiryIndexExistsAsync(connection, transaction: null, token).ConfigureAwait(false))
                return true;

            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(token).ConfigureAwait(false);
            await using (var lockCommand = ApplicationLockCommand(connection, transaction, $"{DurableFlowStoreShared.SchemaLockResource(_options.SchemaName)}.{_options.TableName}", IndexLockTimeoutMilliseconds))
                await lockCommand.ExecuteNonQueryAsync(token).ConfigureAwait(false);

            // Again under the lock: another host may have built it meanwhile.
            if (!await ExpiryIndexExistsAsync(connection, transaction, token).ConfigureAwait(false))
            {
                await using var build = connection.CreateCommand();
                build.Transaction = transaction;
                build.CommandTimeout = ExpiryIndexUpkeep.BuildTimeoutSeconds;
                build.CommandText = $"SET LOCK_TIMEOUT {IndexLockTimeoutMilliseconds};\n{CreateExpiryIndexSql}\nSET LOCK_TIMEOUT -1;";
                await build.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }

            await transaction.CommitAsync(token).ConfigureAwait(false);
            return true;
        }, CancellationToken.None);

    /// <summary>
    /// How long the build of the expiry index waits for its lock, in milliseconds: long enough for the store's own
    /// single statements to pass, and well under a lease's renewal, which waits behind it like every other write.
    /// </summary>
    private const int IndexLockTimeoutMilliseconds = 5000;

    private string CreateExpiryIndexSql => $"CREATE INDEX {Quote(IndexName)} ON {Table} (expires_at_utc);";

    private async Task<bool> ExpiryIndexExistsAsync(SqlConnection connection, SqlTransaction? transaction, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        // The catalog rows of an index that another host is building are locked until its transaction ends.
        command.CommandText =
            $"""
            SET LOCK_TIMEOUT {IndexLockTimeoutMilliseconds};
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM sys.indexes i
                JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal = 1
                JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(@table) AND i.type IN (1, 2)
                  AND i.is_disabled = 0 AND i.is_hypothetical = 0 AND i.has_filter = 0
                  AND c.name = N'expires_at_utc') THEN 1 ELSE 0 END;
            """;
        command.Parameters.AddWithValue("@table", Table);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1;
    }

    /// <summary><c>sp_getapplock</c> on <paramref name="resource"/>, held until <paramref name="transaction"/> ends.</summary>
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
                THROW 51000, N'Failed to acquire the AsyncResponse DDL application lock.', 1;
            """;
        command.Parameters.AddWithValue("@lock_resource", resource);
        return command;
    }

    /// <summary>Verifies whatever occupies the configured name; <c>false</c> when nothing does.</summary>
    private async Task<bool> VerifyExistingTableAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        if (!await ObjectExistsAsync(connection, cancellationToken).ConfigureAwait(false))
            return false;

        await VerifyRelationsAsync(connection, transaction: null, cancellationToken).ConfigureAwait(false);
        return true;
    }

    private Task VerifyRelationsAsync(SqlConnection connection, SqlTransaction? transaction, CancellationToken cancellationToken)
        => SqlServerRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "durable-flow",
            ExpectedObjects(),
            cancellationToken);

    /// <summary>
    /// Reports whether ANY object occupies the configured name (any kind: a view or foreign
    /// component's object must reach verification, which names the precise wrong-kind reason
    /// instead of skipping the checks). The catalog's own collation decides case matching, exactly
    /// as the server resolves the runtime identifier.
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
        command.Parameters.AddWithValue("@table", _options.TableName);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1;
    }

    /// <summary>The catalog shape this store's DDL intends — the single source for both the
    /// post-DDL verification and the failed-batch diagnosis.</summary>
    /// <remarks>A bare <c>datetime2</c> declaration is <c>datetime2(7)</c>; the expected types state
    /// the scale, because a reduced-scale <c>lease_expires_at_utc</c> rounds the fence on store — two
    /// nodes can then both read the lease as expired and run one flow at once. That scale stays exact
    /// (7 is already the maximum). The two <c>nvarchar</c> widths are minimums, as in the MySQL and
    /// Oracle siblings: an operator-provisioned <c>flow_id nvarchar(450)</c> or
    /// <c>lease_id nvarchar(100)</c> holds every value this store writes, and refusing it would be a
    /// false alarm; the ordinal (binary) collation is still required.</remarks>
    internal SqlServerRelationVerifier.ExpectedObject[] ExpectedObjects() =>
            [
                new(_options.TableName, SqlServerObjectKind.Table,
                [
                    new("flow_id", "nvarchar(400)", Nullable: false, RequiresBinaryCollation: true) { MinimumWidth = true },
                    new("state_json", "nvarchar(max)", Nullable: false),
                    new("expires_at_utc", "datetime2(7)", Nullable: false),
                    new("updated_at_utc", "datetime2(7)", Nullable: false),
                    new("revision", "bigint", Nullable: false),
                    new("lease_id", "nvarchar(64)", Nullable: true) { MinimumWidth = true },
                    new("lease_expires_at_utc", "datetime2(7)", Nullable: true)
                ],
                PrimaryKey: ["flow_id"])
            ];


    private async Task<bool> UpdateLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        DurableFlowStoreShared.ValidateLeaseArgs(flowId, leaseId, leaseDuration);
        if (DurableFlowStoreShared.EndsInIgnoredSpace(flowId))
            return false;

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await ChangeRowAsync(flowId, LeaseSql(acquire), command =>
        {
            AddText(command, "@lease_id", leaseId);
            command.Parameters.AddWithValue("@lease_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(leaseDuration));
        }, cancellationToken, mayRunTwice: true).ConfigureAwait(false);
    }

    /// <summary>
    /// Ends every statement whose outcome the store decides on: how many rows it changed, and whether the server
    /// takes writes. The number that <c>ExecuteNonQuery</c> returns is no answer. It includes the rows that a trigger
    /// on the table changed, so that a refused lease or checkpoint reads as granted, and it is -1 where a session
    /// does not count (<c>sp_configure 'user options', 512</c>), so that every change reads as refused.
    /// </summary>
    internal const string Outcome = "\nSELECT @@ROWCOUNT;\n" + SqlServerFormerPrimary.IsReadOnlySql;

    /// <summary>
    /// Opens every statement of the store, reads included. A pooled session keeps the isolation level its
    /// last user set, and the application may share the store's pool. At SNAPSHOT a checkpoint that meets the
    /// run's own lease renewal fails with an update conflict (error 3960), which costs the run its lease
    /// and runs the finished step again; at READ UNCOMMITTED a load can answer with a checkpoint that
    /// never commits; at SERIALIZABLE every statement adds range locks that the others wait for. Sent in
    /// the statement's own batch it costs no round trip.
    /// </summary>
    internal const string ReadCommitted = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;\n";

    internal string LoadSql =>
        ReadCommitted + $"SELECT state_json, revision FROM {Table} WHERE flow_id = @flow_id AND expires_at_utc > SYSUTCDATETIME();\n" + SqlServerFormerPrimary.IsReadOnlySql;

    /// <summary>
    /// Creates a run: over one that has expired, in place and in one statement, or where there is none. "No" is said of a run
    /// that was live when this began. The look ahead of the INSERT spares the server an error at the second start of a run,
    /// and the CATCH takes the duplicate of two that meet behind it; one of any other unique key stays an error.
    /// <para>
    /// No lock hint does that instead, and no MERGE, which needs one: for an id that is not there HOLDLOCK locks the next one, and
    /// the create would wait for whoever has that run open.
    /// </para>
    /// </summary>
    internal string CreateSql =>
        ReadCommitted +
        $"""
        UPDATE {Table}
        SET state_json = @state_json,
            expires_at_utc = {AddMilliseconds("@ttl_ms")},
            updated_at_utc = SYSUTCDATETIME(),
            revision = @revision,
            lease_id = NULL,
            lease_expires_at_utc = NULL
        WHERE flow_id = @flow_id AND expires_at_utc <= SYSUTCDATETIME();
        DECLARE @changed int = @@ROWCOUNT;
        IF @changed = 0
        BEGIN
            BEGIN TRY
                IF NOT EXISTS (SELECT 1 FROM {Table} WHERE flow_id = @flow_id)
                BEGIN
                    INSERT INTO {Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
                    VALUES (@flow_id, @state_json, {AddMilliseconds("@ttl_ms")}, SYSUTCDATETIME(), @revision);
                    SET @changed = @@ROWCOUNT;
                END;
            END TRY
            BEGIN CATCH
                IF ERROR_NUMBER() NOT IN (2627, 2601) OR NOT EXISTS (SELECT 1 FROM {Table} WHERE flow_id = @flow_id) THROW;
            END CATCH;
        END;
        SELECT @changed;

        """ + SqlServerFormerPrimary.IsReadOnlySql;

    internal string UpdateSql =>
        ReadCommitted +
        $"""
        UPDATE {Table}
        SET state_json = @state_json,
            expires_at_utc = {AddMilliseconds("@ttl_ms")},
            updated_at_utc = SYSUTCDATETIME(),
            revision = @new_revision
        WHERE flow_id = @flow_id
          AND revision = @expected_revision
          AND expires_at_utc > SYSUTCDATETIME()
          AND (@lease_id IS NULL OR (lease_id = @lease_id AND lease_expires_at_utc > SYSUTCDATETIME()));
        """ + Outcome;

    internal string DeleteSql => ReadCommitted + $"DELETE FROM {Table} WHERE flow_id = @flow_id;" + Outcome;

    internal string ReleaseSql =>
        ReadCommitted + $"UPDATE {Table} SET lease_id = NULL, lease_expires_at_utc = NULL WHERE flow_id = @flow_id AND lease_id = @lease_id;" + Outcome;

    /// <summary>
    /// One batch of the prune. It leaves out the rows that another session holds: waiting for one would keep the create
    /// it rides on waiting too, up to the command timeout. The hint covers finding the rows, and the index on the
    /// expiry finds one without looking at the row itself; the delete would then wait for it. So the expired rows are
    /// looked up by their key once more, and the hint meets the lock there. Index entries that a delete takes with it,
    /// and a lock on a page or on the whole table, are not covered: for those the wait is cut short, and a batch that runs
    /// into it is refused (error 1222; see <see cref="PruneAroundLocksSql"/>).
    /// </summary>
    internal string PruneSql =>
        ReadCommitted +
        $"""
        SET LOCK_TIMEOUT 500;
        DELETE TOP ({DurableFlowStoreShared.PruneBatchSize}) flow
        FROM (SELECT flow_id FROM {Table} WITH (READPAST) WHERE expires_at_utc <= SYSUTCDATETIME()) AS expired
        INNER LOOP JOIN {Table} AS flow WITH (UPDLOCK, ROWLOCK, READPAST) ON flow.flow_id = expired.flow_id
        WHERE flow.expires_at_utc <= SYSUTCDATETIME();
        SELECT @@ROWCOUNT;
        SET LOCK_TIMEOUT -1;
        """;

    /// <summary>The same batch without the rows that lie behind such a lock.</summary>
    internal string PruneAroundLocksSql =>
        ReadCommitted + SqlServerPrune.AroundLocksSql(Table, ["flow_id"], "expires_at_utc", "SYSUTCDATETIME()", DurableFlowStoreShared.PruneBatchSize);

    // Lease fencing runs entirely on the database clock: acquire steals only leases the database
    // considers expired, and renew/extend stays relative to SYSUTCDATETIME(), so worker clock skew
    // can never make two nodes hold the same lease.
    internal string LeaseSql(bool acquire) =>
        ReadCommitted +
        $"""
        UPDATE {Table}
        SET lease_id = @lease_id, lease_expires_at_utc = {AddMilliseconds("@lease_ms")}
        WHERE flow_id = @flow_id
          AND expires_at_utc > SYSUTCDATETIME()
          AND {(acquire ? "(lease_id IS NULL OR lease_expires_at_utc <= SYSUTCDATETIME() OR lease_id = @lease_id)" : "lease_id = @lease_id AND lease_expires_at_utc > SYSUTCDATETIME()")};
        """ + Outcome;

    /// <summary>
    /// Runs one operation, and again where that can do nothing twice: when the server has chosen it as the victim of a
    /// deadlock (see <see cref="DurableFlowStoreShared.RepeatRolledBackAsync{T}"/>), and when its connection could not be
    /// opened for the moment, or was lost under a call that <paramref name="mayRunTwice"/> (see
    /// <see cref="DurableFlowStoreShared.CallProgress"/>). Reads may, and so may all that is done to a lease: a lease taken,
    /// extended or given back twice under one id is the same lease. What became of a create, a checkpoint or a delete whose
    /// connection was lost is for the caller to find out.
    /// </summary>
    private Task<T> RunAsync<T>(Func<SqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken, bool mayRunTwice = false)
    {
        var progress = new DurableFlowStoreShared.CallProgress(mayRunTwice, Clock);
        return DurableFlowStoreShared.RepeatRolledBackAsync(
            token => OnConnectionAsync(operation, token, progress),
            failure => failure is SqlException { Number: DeadlockVictim } || (progress.MayStartOver && IsPassingFailure(failure)),
            cancellationToken);
    }

    private const int DeadlockVictim = 1205;

    /// <summary>
    /// Whether a call failed over its connection or the state the server is in, not over what it asked for. The refusal of a
    /// server that takes no writes is not meant: it empties the pool, but only every so often, and a connection opened at once
    /// may lead to the same server and fill the pool with it again.
    /// </summary>
    private static bool IsPassingFailure(Exception failure)
        => SqlServerTransientFaults.IsTransient(failure)
            && failure is not ReadOnlyServerException
            && !(failure is SqlException refused && refused.Errors.Cast<SqlError>().Any(static error => error.Number == SqlServerFormerPrimary.ReadOnlyDatabase));

    /// <summary>
    /// Opens a connection and runs <paramref name="operation"/> on it. Every statement of the store goes through here:
    /// one that a former primary refuses has to empty the pool (see <see cref="SqlServerFormerPrimary"/>).
    /// </summary>
    private async Task<T> OnConnectionAsync<T>(
        Func<SqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken, DurableFlowStoreShared.CallProgress? progress = null)
    {
        try
        {
            if (progress is not null)
                progress.IsOpen = false;
            await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
            if (progress is not null)
                progress.IsOpen = true;
            return await operation(connection, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw;
        }
    }

    // Outside the caller's transaction, like every connection of the store.
    private async Task<SqlConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        return await _connections.OpenAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="ReadCommitted"/> for the whole session, ahead of the startup DDL and the catalog reads:
    /// a batch without parameters runs in the session's own scope, so the level stays.
    /// </summary>
    private static async Task SetReadCommittedAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = ReadCommitted;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Binds an id under one declared type, whatever its length. SqlClient otherwise declares a string at
    /// its own length, and SQL Server compiles and caches another plan for every declaration it has not
    /// seen. A value is cut to the declared length without a word, so the type is the widest there is
    /// below <c>max</c>: no key column holds that much, and an id cut to it still matches no row.
    /// </summary>
    private static void AddText(SqlCommand command, string name, string? value)
        => command.Parameters.Add(name, SqlDbType.NVarChar, 4000).Value = (object?)value ?? DBNull.Value;

    /// <summary>Binds the ledger, which has a new length at every checkpoint, as <c>nvarchar(max)</c> (see <see cref="AddText"/>).</summary>
    private static void AddLedger(SqlCommand command, string stateJson)
        => command.Parameters.Add("@state_json", SqlDbType.NVarChar, -1).Value = stateJson;

    /// <summary>
    /// SQL expression adding a millisecond bigint parameter to the database clock (the same
    /// pattern as the SQL Server channel package). DATEADD only takes int arguments, so the value
    /// is split into whole seconds and a sub-second remainder — TTLs and lease durations stay on
    /// the database clock, immune to app-side clock skew, without overflowing on multi-day spans
    /// such as the 7-day default state expiry.
    /// </summary>
    private static string AddMilliseconds(string parameterName)
        => $"DATEADD(SECOND, CAST({parameterName} / 1000 AS int), DATEADD(MILLISECOND, CAST({parameterName} % 1000 AS int), SYSUTCDATETIME()))";

    private string Table => $"{Quote(_options.SchemaName)}.{Quote(_options.TableName)}";
    private string IndexName => DurableFlowStoreShared.DerivedName(_options.TableName, "_expires_idx", 128);
    private static string Quote(string identifier) => "[" + identifier + "]";
}
}
