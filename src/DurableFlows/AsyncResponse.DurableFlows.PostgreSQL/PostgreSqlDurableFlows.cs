using System.Data;
using System.Globalization;
using AsyncResponse;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.DurableFlows.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using PostgreSqlDdlGuard = AsyncResponse.Internal.PostgreSqlDdlGuard;
using PostgreSqlFormerPrimary = AsyncResponse.Internal.PostgreSqlFormerPrimary;
using PostgreSqlPlans = AsyncResponse.Internal.PostgreSqlPlans;
using PostgreSqlTransientFaults = AsyncResponse.Internal.PostgreSqlTransientFaults;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the PostgreSQL durable-flow state store.</summary>
    public static class PostgreSqlDurableFlowServiceCollectionExtensions
    {
        /// <summary>
        /// Stores durable-flow state in PostgreSQL. Hosts may either register an
        /// <see cref="NpgsqlDataSource"/> singleton or set
        /// <see cref="PostgreSqlDurableFlowOptions.ConnectionString"/>.
        /// </summary>
        public static AsyncResponseRegistrationBuilder WithPostgreSqlDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<PostgreSqlDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: schema provisioning is cached per store instance, and the
            // executor resolves the store from a fresh scope per flow execution — a scoped store
            // would re-run EnsureCreated's DDL round-trip on every run. All dependencies are
            // singletons, so the singleton is safe.
            builder.Services.TryAddSingleton(provider =>
            {
                var options = provider.GetRequiredService<IOptions<PostgreSqlDurableFlowOptions>>();

                // Reuse a host-registered NpgsqlDataSource when present; otherwise create one from
                // ConnectionString, owned (and disposed) by the store. Nothing is registered as a
                // bare NpgsqlDataSource service, so unrelated resolutions of that type are never
                // answered — or broken — by this package.
                var shared = provider.GetService<NpgsqlDataSource>();
                var logger = provider.GetService<ILogger<PostgreSqlFlowStateStore>>();
                if (shared is not null)
                {
                    if (!string.IsNullOrWhiteSpace(options.Value.ConnectionString))
                    {
                        SafeLog.Try(() => logger?.LogWarning(
                            "PostgreSqlDurableFlowOptions.ConnectionString is set, but the application has registered its own NpgsqlDataSource, which is used instead: the runs are " +
                            "stored in the database that one leads to. Remove the option; or, to store them where it says, register a PostgreSqlFlowStateStore with a data " +
                            "source of its own ahead of WithPostgreSqlDurableFlows."));
                    }

                    return new PostgreSqlFlowStateStore(shared, options, logger: logger);
                }

                if (string.IsNullOrWhiteSpace(options.Value.ConnectionString))
                    throw new InvalidOperationException($"{nameof(PostgreSqlDurableFlowOptions)}.{nameof(PostgreSqlDurableFlowOptions.ConnectionString)} must be configured when no NpgsqlDataSource is registered.");

                // The check builds the data source, because Npgsql judges some settings, a missing host among them, only then.
                var own = DurableFlowStoreShared.ParseConnectionString(
                    options.Value.ConnectionString, nameof(PostgreSqlDurableFlowOptions), "Npgsql", static connectionString => NpgsqlDataSource.Create(connectionString));
                return new PostgreSqlFlowStateStore(own, options, ownsDataSource: true, logger: logger);
            });
            return builder.WithDurableFlows<PostgreSqlFlowStateStore, PostgreSqlDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.PostgreSQL
{
/// <summary>Options for the PostgreSQL durable-flow state store.</summary>
public sealed class PostgreSqlDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>
    /// Optional PostgreSQL connection string used when no <see cref="NpgsqlDataSource"/> is registered. Beside a
    /// registered one it is not used, and the store logs a warning.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Database schema that contains the durable-flow table. Default: <c>public</c>.</summary>
    public string SchemaName { get; set; } = "public";

    /// <summary>Table storing one durable-flow ledger row per flow id.</summary>
    public string TableName { get; set; } = "asyncresponse_flow_state";

    /// <summary>
    /// Creates the schema and the table, with its expiry index, on first use. A table that is there already gets a
    /// missing expiry index ahead of a prune; that it cannot be created is a warning.
    /// </summary>
    public bool AutoCreateSchema { get; set; } = true;

    /// <summary>
    /// How often <see cref="PostgreSqlFlowStateStore.TryCreateAsync"/> opportunistically runs a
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
    /// with an actionable error instead of an opaque provider error. Default: <c>null</c> (unlimited —
    /// PostgreSQL <c>text</c> holds up to 1 GB), settable as an operator budget.
    /// </summary>
    public long? MaxStateBytes { get; set; }

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        DurableFlowStoreShared.ValidateIdentifier(SchemaName, $"{nameof(PostgreSqlDurableFlowOptions)}.{nameof(SchemaName)}", "PostgreSQL", identifierCap: 63);
        DurableFlowStoreShared.ValidateIdentifier(TableName, $"{nameof(PostgreSqlDurableFlowOptions)}.{nameof(TableName)}", "PostgreSQL", identifierCap: 63);

        // Indexes share PostgreSQL's relation namespace with tables: a table whose name ends
        // exactly where the reserved "_expires_idx" stem truncates derives its own name, and
        // CREATE INDEX IF NOT EXISTS would silently match the table and skip the index.
        if (string.Equals(DurableFlowStoreShared.DerivedName(TableName, "_expires_idx", 63), TableName, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"{nameof(PostgreSqlDurableFlowOptions)}.{nameof(TableName)} '{TableName}' collides with its derived expiry-index name; rename the table.");
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(PostgreSqlDurableFlowOptions));
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(PostgreSqlDurableFlowOptions));
        DurableFlowStoreShared.ValidatePruneBudget(PruneBudget, nameof(PostgreSqlDurableFlowOptions));
    }
}

/// <summary>PostgreSQL implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class PostgreSqlFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults, IDisposable, IAsyncDisposable
{
    private readonly ILogger<PostgreSqlFlowStateStore>? _logger;

    private readonly NpgsqlDataSource _dataSource;
    private readonly PostgreSqlDurableFlowOptions _options;
    private readonly FirstUseGate _ensureGate = new();
    private readonly NpgsqlDataSource? _ownedDataSource;
    private readonly long _schemaLockKey;
    private readonly long _tableLockKey;
    private readonly PostgreSqlDdlGuard _ddl;
    private readonly PostgreSqlFormerPrimary _formerPrimary;
    private readonly ExpiryIndexUpkeep _expiryIndex;
    private readonly string _planForTheseValues;
    private long _lastPruneTicks;
    private bool _pinsReadCommitted; // see AsSent; written before _created is set
    private volatile bool _created;

    public PostgreSqlFlowStateStore(NpgsqlDataSource dataSource, IOptions<PostgreSqlDurableFlowOptions> options, bool ownsDataSource = false, ILogger<PostgreSqlFlowStateStore>? logger = null)
    {
        // Several hosts are a primary and its standbys, and Npgsql opens ANY of them unless told
        // otherwise. A standby that has not replayed a ledger yet answers a load with "no such flow", and
        // on that answer the engine acknowledges the run's only wake-up. The view of the source that
        // opens the primary belongs to the source: it is never disposed on its own.
        _dataSource = dataSource is NpgsqlMultiHostDataSource hosts
            ? hosts.WithTargetSession(TargetSessionAttributes.Primary)
            : dataSource;
        _ownedDataSource = ownsDataSource ? dataSource : null;
        _logger = logger;
        _options = options.Value;
        _options.Validate();
        _schemaLockKey = DurableFlowStoreShared.SchemaLockKey(_options.SchemaName);
        _tableLockKey = PostgreSqlDdlGuard.TableLockKey(_options.SchemaName, _options.TableName);
        _ddl = new PostgreSqlDdlGuard("durable-flow", $"'{_options.SchemaName}.{_options.TableName}'", "docs/durable-flow-state-stores.md", logger);
        _formerPrimary = new PostgreSqlFormerPrimary(_dataSource);
        // PostgreSQL keeps a plan only for a statement that the driver has prepared, which it does by itself where the
        // application's connection string says so. Elsewhere every execution is planned for its values anyway.
        _planForTheseValues = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString).MaxAutoPrepare > 0
            ? PostgreSqlPlans.PlanForTheseValues
            : string.Empty;
        _expiryIndex = new ExpiryIndexUpkeep("PostgreSQL", $"{_options.SchemaName}.{_options.TableName}", BareIndexName, logger);
    }

    /// <summary>
    /// The clock of the startup-DDL retry-after window (see <see cref="PostgreSqlDdlGuard.RetryAfter"/>), of the pause
    /// between two attempts at a missing expiry index and of <see cref="DurableFlowStoreShared.CallProgress"/> (test seam).
    /// </summary>
    internal TimeProvider Clock
    {
        get => _ddl.Clock;
        set => _ddl.Clock = _expiryIndex.Clock = value;
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadRunAsync(flowId, mustBeCurrent: false, cancellationToken);

    /// <summary>
    /// <see cref="LoadAsync"/>, but a run that is there counts only from a server that takes
    /// writes, too: a standby may have an older copy of it.
    /// </summary>
    Task<FlowState?> IFlowStateStore.LoadCurrentAsync(string flowId, CancellationToken cancellationToken)
        => LoadRunAsync(flowId, mustBeCurrent: true, cancellationToken);

    /// <summary>
    /// "Has not expired", for a statement about one run: written so that the index on the expiry cannot serve it. A table that has
    /// been busy keeps its pages, and analysed in a quiet hour it has hardly a row by the statistics, however many come afterwards.
    /// Both indexes cost the same then, and by that one the statement would read what is there for all other runs.
    /// </summary>
    private const string HasNotExpired = "expires_at_utc + interval '0' > now()";

    private async Task<FlowState?> LoadRunAsync(string flowId, bool mustBeCurrent, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // All expiry/lease time math in this store runs on the database clock (now()), never an
        // app-computed timestamp: with multiple workers, app clock skew beyond the lease window
        // would let two nodes both consider a lease expired and double-run a flow.
        return await RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = AsSent(
                $"""
                SELECT state_json::text, revision FROM {Table} WHERE flow_id = @flow_id AND {HasNotExpired};
                {PostgreSqlFormerPrimary.IsReadOnlySql}
                """);
            command.Parameters.AddWithValue("flow_id", flowId);

            await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            await SkipToTheAnswerAsync(reader, token).ConfigureAwait(false);
            var state = await reader.ReadAsync(token).ConfigureAwait(false)
                ? DurableFlowStoreShared.ReadState(flowId, reader.GetString(0), reader.GetInt64(1))
                : null;
            return (state is null || mustBeCurrent) && await RefusesWritesAsync(reader, token).ConfigureAwait(false)
                ? throw _formerPrimary.Refuse($"The state of durable flow {DurableFlowStoreShared.Quoted(flowId)}")
                : state;
        }, cancellationToken, mayRunTwice: true).ConfigureAwait(false);
    }

    /// <summary>Goes on to the answer of <see cref="PostgreSqlFormerPrimary.IsReadOnlySql"/>, the next result set.</summary>
    private static async Task<bool> RefusesWritesAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
        => await reader.NextResultAsync(cancellationToken).ConfigureAwait(false)
            && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            && reader.GetBoolean(0);

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "PostgreSQL");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "PostgreSQL");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (DurableFlowStoreShared.ShouldPrune(ref _lastPruneTicks, _options.PruneInterval))
        {
            if (_options.AutoCreateSchema)
                await _expiryIndex.EnsureAsync(EnsureExpiryIndexAsync, cancellationToken).ConfigureAwait(false);
            await DurableFlowStoreShared.PruneQuietlyAsync(() => PruneExpiredAsync(cancellationToken), _options.PruneBudget, "PostgreSQL", _logger, cancellationToken).ConfigureAwait(false);
        }

        var revision = state.Revision;
        return await ExecuteAsync(
            $"""
            INSERT INTO {Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
            VALUES (@flow_id, @state_json, now() + @ttl, now(), @revision)
            ON CONFLICT (flow_id) DO UPDATE
            SET state_json = EXCLUDED.state_json,
                expires_at_utc = EXCLUDED.expires_at_utc,
                updated_at_utc = EXCLUDED.updated_at_utc,
                revision = EXCLUDED.revision,
                lease_id = NULL,
                lease_expires_at_utc = NULL
            WHERE {Table}.expires_at_utc <= now();
            """,
            parameters =>
            {
                parameters.AddWithValue("flow_id", flowId);
                parameters.Add("state_json", NpgsqlDbType.Text).Value = stateJson;
                parameters.Add("ttl", NpgsqlDbType.Interval).Value = DurableFlowStoreShared.ServerClockTtl(ttl);
                parameters.AddWithValue("revision", revision);
            },
            cancellationToken).ConfigureAwait(false) > 0;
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
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "PostgreSQL");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var newRevision = state.Revision;
        return await ExecuteAsync(
            $"""
            UPDATE {Table}
            SET state_json = @state_json,
                expires_at_utc = now() + @ttl,
                updated_at_utc = now(),
                revision = @new_revision
            WHERE flow_id = @flow_id
              AND revision = @expected_revision
              AND {HasNotExpired}
              AND (@lease_id IS NULL OR (lease_id = @lease_id AND lease_expires_at_utc > now()));
            """,
            parameters =>
            {
                parameters.AddWithValue("flow_id", flowId);
                parameters.Add("state_json", NpgsqlDbType.Text).Value = stateJson;
                parameters.Add("ttl", NpgsqlDbType.Interval).Value = DurableFlowStoreShared.ServerClockTtl(ttl);
                parameters.AddWithValue("expected_revision", expectedRevision);
                parameters.AddWithValue("new_revision", newRevision);
                parameters.AddWithValue("lease_id", NpgsqlDbType.Text, (object?)leaseId ?? DBNull.Value);
            },
            cancellationToken).ConfigureAwait(false) > 0;
    }

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(
            $"UPDATE {Table} SET lease_id = NULL, lease_expires_at_utc = NULL WHERE flow_id = @flow_id AND lease_id = @lease_id;",
            parameters =>
            {
                parameters.AddWithValue("flow_id", flowId);
                parameters.AddWithValue("lease_id", leaseId);
            },
            cancellationToken,
            mayRunTwice: true).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // The two lease columns exactly as stored — deliberately no now() predicate, unlike every
        // other statement in this store: an expired lease nobody has taken over must keep reading
        // as the same lease, because the engine's proof of a live holder is that two observations
        // DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call, on the database clock. For the
        // same reason only a server that takes writes may answer: an older answer from a standby,
        // followed by one from the primary, differs without any holder.
        return await RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = AsSent(
                $"""
                SELECT lease_id, lease_expires_at_utc FROM {Table} WHERE flow_id = @flow_id;
                {PostgreSqlFormerPrimary.IsReadOnlySql}
                """);
            command.Parameters.AddWithValue("flow_id", flowId);

            await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            await SkipToTheAnswerAsync(reader, token).ConfigureAwait(false);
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
    bool IFlowStoreFaults.IsOutage(Exception error) => PostgreSqlTransientFaults.IsTransient(error);

    /// <summary>The refusal that <c>LeaveOn</c> empties the pool for.</summary>
    bool IFlowStoreFaults.IsRefusedAsReadOnly(Exception error) => error is PostgresException { SqlState: PostgresErrorCodes.ReadOnlySqlTransaction };

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        return await ExecuteAsync(
            $"DELETE FROM {Table} WHERE flow_id = @flow_id;",
            parameters => parameters.AddWithValue("flow_id", flowId),
            cancellationToken).ConfigureAwait(false) > 0;
    }

    // One bounded batch per call; DurableFlowStoreShared.PruneQuietlyAsync repeats it under
    // the PruneBudget while batches come back full (policy shared by all relational stores): an
    // unbatched DELETE over a large expired backlog holds row locks and bloats one
    // transaction for the unlucky create that triggered the prune. Loads already filter on
    // expiry, so any backlog beyond the budget just waits for the next interval.
    //
    // It locks the rows it picks and leaves out those that another session holds: waiting for one would keep
    // the create it rides on waiting too, up to the command timeout. The DELETE asks for the expiry once more,
    // of the row it deletes: servers older than the releases of November 2025 (18.1, 17.7, 16.11, 15.15, 14.20,
    // 13.23) may find another version of a row under its ctid.
    //
    // The size of the batch is a parameter because PostgreSQL plans a prepared statement without one once and for all, whatever
    // PlanForTheseValues asks for: there would be no values to plan it for.
    private Task<int> PruneExpiredAsync(CancellationToken cancellationToken)
        => ExecuteAsync(
            $"""
            DELETE FROM {Table}
            WHERE ctid IN (SELECT ctid FROM {Table} WHERE expires_at_utc <= now() LIMIT @batch_size FOR UPDATE SKIP LOCKED)
              AND expires_at_utc <= now();
            """,
            static parameters => parameters.AddWithValue("batch_size", (long)DurableFlowStoreShared.PruneBatchSize),
            cancellationToken);

    /// <summary>
    /// The statements of one operation as they are sent. They are planned for their own values and the table as it is by
    /// then (see <see cref="PostgreSqlPlans"/>), and run at READ COMMITTED, which is all they need: each decides by the row it
    /// changes, as that is once its lock is there.
    /// <para>
    /// Where the role, the database or the connection string raises <c>default_transaction_isolation</c>, they run in a
    /// transaction of their own at that level, in the same round trip. Above it PostgreSQL refuses a checkpoint that meets
    /// the run's own renewal instead of having it wait. At SERIALIZABLE it tracks what is read by the page of an index as
    /// well, so that the checkpoints of different runs refuse each other, and one that is sent again meets the same traffic.
    /// </para>
    /// </summary>
    private string AsSent(string statements)
        => _pinsReadCommitted
            ? $"BEGIN ISOLATION LEVEL READ COMMITTED;\n{_planForTheseValues}{statements}\nCOMMIT;"
            : _planForTheseValues + statements;

    /// <summary>Goes past the answer of <see cref="PostgreSqlPlans.PlanForTheseValues"/>, where <see cref="AsSent"/> has put that in front.</summary>
    private ValueTask SkipToTheAnswerAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
        => _planForTheseValues.Length == 0 ? default : new(reader.NextResultAsync(cancellationToken));

    /// <summary>
    /// Runs one statement and returns how many rows it changed. "None" is an answer wherever it comes from:
    /// PostgreSQL refuses a write on a read-only server whether or not it would come to a row.
    /// </summary>
    private Task<int> ExecuteAsync(string sql, Action<NpgsqlParameterCollection> addParameters, CancellationToken cancellationToken, bool mayRunTwice = false)
        => RunAsync(async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.CommandText = AsSent(sql);
            addParameters(command.Parameters);
            return await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
        }, cancellationToken, mayRunTwice);

    /// <summary>
    /// Runs one operation, and again where that can do nothing twice: when the server has rolled it back (see
    /// <see cref="DurableFlowStoreShared.RepeatRolledBackAsync{T}"/>), and when its connection could not be opened for the
    /// moment, or was lost under a call that <paramref name="mayRunTwice"/> (see <see cref="DurableFlowStoreShared.CallProgress"/>).
    /// Reads may, and so may all that is done to a lease: a lease taken, extended or given back twice under one id is the
    /// same lease. What became of a create, a checkpoint or a delete whose connection was lost is for the caller to find out.
    /// </summary>
    private Task<T> RunAsync<T>(Func<NpgsqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken, bool mayRunTwice = false)
    {
        var progress = new DurableFlowStoreShared.CallProgress(mayRunTwice, Clock);
        return DurableFlowStoreShared.RepeatRolledBackAsync(
            token => OnConnectionAsync(operation, token, progress),
            failure => failure is PostgresException { SqlState: PostgresErrorCodes.SerializationFailure or PostgresErrorCodes.DeadlockDetected }
                || (progress.MayStartOver && IsPassingFailure(failure)),
            cancellationToken);
    }

    /// <summary>
    /// Whether a call failed over its connection or the state the server is in, not over what it asked for. The refusal of a
    /// server that takes no writes is not meant: it empties the pool, but only every so often, and a connection opened at once
    /// may lead to the same server and fill the pool with it again.
    /// </summary>
    private static bool IsPassingFailure(Exception failure)
        => PostgreSqlTransientFaults.IsTransient(failure)
            && failure is not (ReadOnlyServerException or PostgresException { SqlState: PostgresErrorCodes.ReadOnlySqlTransaction });

    /// <summary>
    /// Opens a connection and runs <paramref name="operation"/> on it. Every statement of the store goes through here:
    /// one that a former primary refuses has to empty the pool (see <see cref="PostgreSqlFormerPrimary"/>).
    /// </summary>
    private async Task<T> OnConnectionAsync<T>(
        Func<NpgsqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken, DurableFlowStoreShared.CallProgress? progress = null)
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

    /// <summary>
    /// The table's shape while the host starts (see <see cref="IFlowStateStoreStartupProbe"/>): what the
    /// first operation would refuse, refused where a deploy sees it. No DDL, and an absent table is left
    /// to the first operation.
    /// </summary>
    Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
        => _created
            ? Task.CompletedTask
            : DurableFlowStoreShared.CheckTableAtHostStartAsync(CheckExistingTableAsync, StartupProbeTimeout, "PostgreSQL", _logger, cancellationToken);

    /// <summary>Longest the host start waits for the table check before leaving it to the first operation (settable as a test seam).</summary>
    internal TimeSpan StartupProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);

    private async Task CheckExistingTableAsync(CancellationToken cancellationToken)
    {
        if (await RunAsync(VerifyExistingTableAsync, cancellationToken, mayRunTwice: true).ConfigureAwait(false))
            _created = true;
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
    {
        if (_created)
            return Task.CompletedTask;

        _ddl.ThrowIfBackingOff();
        return _ensureGate.RunAsync(
            () => _created,
            token =>
            {
                // Again under the gate: a caller that queued behind the attempt that just failed —
                // and latched the retry-after window — fails here instead of starting the next one.
                _ddl.ThrowIfBackingOff();
                return RunAsync(EnsureCreatedCoreAsync, token);
            },
            cancellationToken);
    }

    /// <summary>Verifies the table, or creates it where the store may; <c>false</c> when there is none yet.</summary>
    private async Task<bool> EnsureCreatedCoreAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        // Look first. CREATE … IF NOT EXISTS checks the right to create before it looks whether there is
        // anything to create, so a role with data rights only could not use a finished table; and every
        // host of a fleet that starts together would queue for the schema's advisory key to find that
        // out. A look that does not get its lock opens no retry-after window: unlike the DDL below it
        // parks nobody behind its request, so the next operation may look again as soon as the lock is
        // gone.
        if (await VerifyExistingTableAsync(connection, cancellationToken).ConfigureAwait(false))
            return _created = true;

        // Operator-managed schema and the migration has not run yet: the first query surfaces a clear
        // PostgreSQL error (the documented "create it yourself, later" workflow), and _created stays
        // unlatched so a later operation re-verifies once the migration lands.
        if (!_options.AutoCreateSchema)
            return false;

        // Every DDL transaction bounds its lock waits, the advisory key's first (see PostgreSqlDdlGuard):
        // while a request for a table's lock waits, every later statement on that table queues behind it, on
        // every host. The one-time rewrite runs under the long-running command timeout, in its own transaction.
        var isNew = true;
        var hasSchema = true;
        try
        {
            // 1. The schema-shared DDL, under the schema's advisory key (shared with the
            //    channel and transport stores): creates only, none of which locks a table that
            //    already exists. Serializes creation across processes — CREATE ... IF NOT EXISTS
            //    is not atomic against a concurrent create of the same object: two instances
            //    starting together both pass the existence check and collide on the system
            //    catalog ("duplicate key ... pg_type_typname_nsp_index").
            //
            //    The index is created with the table only, while that is empty and nobody else has seen it.
            //    On a table that exists the build waits for its writers and takes as long as the table is
            //    large, for an index that only the prune needs (see EnsureExpiryIndexAsync).
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _schemaLockKey, cancellationToken).ConfigureAwait(false))
            {
                isNew = !(await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false)).Exists;
                if (isNew)
                {
                    hasSchema = await PostgreSqlDdlGuard.SchemaExistsAsync(connection, transaction, _options.SchemaName, cancellationToken).ConfigureAwait(false);
                    await using var command = connection.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText =
                        $"""
                        {(hasSchema ? string.Empty : $"CREATE SCHEMA IF NOT EXISTS {Schema};")}
                        CREATE TABLE IF NOT EXISTS {Table} (
                            flow_id text NOT NULL PRIMARY KEY,
                            state_json text NOT NULL,
                            expires_at_utc timestamptz NOT NULL,
                            updated_at_utc timestamptz NOT NULL,
                            revision bigint NOT NULL DEFAULT 0,
                            lease_id text NULL,
                            lease_expires_at_utc timestamptz NULL
                        );
                        """;
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    command.CommandText = CreateExpiryIndexSql;
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                var table = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                if (!table.StateJsonb)
                {
                    await VerifyRelationsAsync(connection, transaction, table, isComplete: true, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return _created = true;
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            // 2. The one-time jsonb rewrite, in a transaction of its own under a key scoped to this
            //    table: held for up to an hour under the schema-wide key, it would stop every host
            //    starting meanwhile from initializing ANY AsyncResponse store on the schema. Re-read
            //    under the key: another host may have done the work while this one waited for it.
            await using (var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _tableLockKey, cancellationToken).ConfigureAwait(false))
            {
                var table = await ReadTableWorkAsync(connection, transaction, cancellationToken).ConfigureAwait(false);

                // jsonb REJECTS the \u0000 escape System.Text.Json emits for U+0000
                // (SQLSTATE 22P05), so in such a column a ledger every other store accepts fails
                // every write: the flow cannot start, or its checkpoint fails on every attempt
                // until the job is dead-lettered. Nothing queries INSIDE the ledger (it is read
                // back with ::text), so text costs nothing. The rewrite runs once, under ACCESS
                // EXCLUSIVE.
                if (table.StateJsonb)
                {
                    await _ddl.ExecuteLongRunningAsync(
                        $"ALTER TABLE {Table} ALTER COLUMN state_json TYPE text USING state_json::text;", connection, transaction, cancellationToken).ConfigureAwait(false);
                    table = table with { StateJsonType = "text" };
                }

                await VerifyRelationsAsync(connection, transaction, table, isComplete: true, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return _created = true;
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.WrongObjectType or PostgresErrorCodes.UndefinedColumn)
        {
            // E.g. CREATE INDEX ... ON a name that is really another component's index:
            // IF NOT EXISTS skipped the table create, and the dependent statement then hits
            // the wrong relation kind — surface the namespace collision instead of the raw
            // "cannot open relation".
            throw new InvalidOperationException(AsyncResponse.Internal.PostgreSqlRelationVerifier.DdlCollisionMessage("durable-flow", _options.SchemaName), ex);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.InsufficientPrivilege)
        {
            // PostgreSQL names the database or the schema that a right is missing on, never the table it was for.
            throw new InvalidOperationException(
                $"The PostgreSQL durable-flow store's table '{_options.SchemaName}.{_options.TableName}' " + (hasSchema, isNew) switch
                {
                    (false, _) =>
                        $"does not exist, nor does the schema '{_options.SchemaName}', and this role may not create a schema: that takes CREATE on the database. " +
                        "Create the schema and give the role CREATE on it, or run the script in docs/durable-flow-state-stores.md.",
                    (true, true) =>
                        $"does not exist, and this role may not create it. Give the role USAGE and CREATE on the schema '{_options.SchemaName}', or run the script in " +
                        "docs/durable-flow-state-stores.md.",
                    _ =>
                        "has a state_json column of type jsonb, and this role may not convert it: only the table's owner may. Have the owner run " +
                        $"ALTER TABLE {Table} ALTER COLUMN state_json TYPE text USING state_json::text; it rewrites the table and blocks it meanwhile."
                },
                ex);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.LockNotAvailable)
        {
            // A lock wait lost anywhere in the DDL — the advisory key's included — latches the
            // retry-after window (a failed long-running step latched it already).
            _ddl.BackOff(ex);
            throw;
        }
    }

    /// <summary>
    /// Builds the expiry index of a table that is there without one (see <see cref="ExpiryIndexUpkeep"/>): in a
    /// transaction of its own, under the key scoped to this table, so that nothing else on the schema waits for it.
    /// Any index led by the expiry serves the prune, whatever its name; one that is still being built, or whose build
    /// failed, is its owner's to finish.
    /// </summary>
    private Task EnsureExpiryIndexAsync()
        => OnConnectionAsync(async (connection, token) =>
        {
            if (await ExpiryIndexExistsAsync(connection, transaction: null, token).ConfigureAwait(false))
                return true;

            await using var transaction = await PostgreSqlDdlGuard.BeginLockedTransactionAsync(connection, _tableLockKey, token).ConfigureAwait(false);

            // Again under the key: another host may have built it meanwhile.
            if (!await ExpiryIndexExistsAsync(connection, transaction, token).ConfigureAwait(false))
            {
                await using var build = PostgreSqlDdlGuard.LongRunningDdlCommand(CreateExpiryIndexSql, connection, transaction);
                await build.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }

            await transaction.CommitAsync(token).ConfigureAwait(false);
            return true;
        }, CancellationToken.None);

    private string CreateExpiryIndexSql => $"CREATE INDEX IF NOT EXISTS {IndexName} ON {Table} (expires_at_utc);";

    private async Task<bool> ExpiryIndexExistsAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                JOIN pg_catalog.pg_am m ON m.oid = c.relam
                JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE n.nspname = @schema AND t.relname = @table
                  AND m.amname = 'btree' AND i.indpred IS NULL AND a.attname = 'expires_at_utc');
            """;
        command.Parameters.AddWithValue("schema", _options.SchemaName);
        command.Parameters.AddWithValue("table", _options.TableName);
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Verifies the table when it is there and nothing is left for the auto-create DDL to do; <c>false</c>
    /// otherwise. A wrong table is refused either way, before any DDL trips over it, except for what that
    /// DDL repairs where the store may run it: a <c>jsonb</c> ledger column.
    /// <para>
    /// The catalog queries share one snapshot: if the conversion of the ledger column committed between two
    /// of them, a good table would read as a wrong one. And they wait for a lock no longer than the DDL
    /// does: one of them opens the table (<c>pg_get_expr</c>), behind that very conversion if it is
    /// running.
    /// </para>
    /// </summary>
    private async Task<bool> VerifyExistingTableAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var look = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using (var limit = connection.CreateCommand())
        {
            limit.Transaction = look;
            limit.CommandText = $"SET LOCAL lock_timeout = '{PostgreSqlDdlGuard.DdlLockTimeout}';\nSELECT current_setting('default_transaction_isolation');";
            _pinsReadCommitted = await limit.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is "repeatable read" or "serializable";
        }

        var isComplete = false;
        var table = await ReadTableWorkAsync(connection, look, cancellationToken).ConfigureAwait(false);
        if (table.Exists)
        {
            isComplete = !_options.AutoCreateSchema || !table.StateJsonb;
            await VerifyRelationsAsync(connection, look, table, isComplete, cancellationToken).ConfigureAwait(false);
        }

        await look.CommitAsync(cancellationToken).ConfigureAwait(false);
        return isComplete;
    }

    /// <summary>
    /// The configured table as the catalog has it: whether anything of that name exists (any relkind: a
    /// view or a foreign component's object must reach verification, which names the precise wrong-kind
    /// reason), the declared types of its text columns, and the expiry index's state.
    /// </summary>
    private readonly record struct TableState(
        bool Exists,
        string? FlowIdType,
        string? StateJsonType,
        string? LeaseIdType,
        PostgreSqlDdlGuard.IndexState Index)
    {
        /// <summary>Whether <c>state_json</c> is still <c>jsonb</c>, which the auto-create DDL converts to <c>text</c>.</summary>
        public bool StateJsonb => StateJsonType == "jsonb";
    }

    // From pg_attribute, which every role may read: information_schema.columns hides the columns the role
    // has no right on, so with a forgotten GRANT the column types would read as unknown.
    private async Task<TableState> ReadTableWorkAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        var exists = false;
        var types = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var command = connection.CreateCommand())
        {
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT a.attname::text, format_type(a.atttypid, a.atttypmod)
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                    AND a.attname IN ('flow_id', 'state_json', 'lease_id')
                WHERE n.nspname = @schema AND c.relname = @table;
                """;
            command.Parameters.AddWithValue("schema", _options.SchemaName);
            command.Parameters.AddWithValue("table", _options.TableName);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                exists = true;
                if (!reader.IsDBNull(0))
                    types[reader.GetString(0)] = reader.GetString(1);
            }
        }

        var index = await PostgreSqlDdlGuard.GetIndexStateAsync(
            connection,
            transaction,
            _options.SchemaName,
            BareIndexName,
            cancellationToken).ConfigureAwait(false);
        return new TableState(
            exists,
            types.GetValueOrDefault("flow_id"),
            types.GetValueOrDefault("state_json"),
            types.GetValueOrDefault("lease_id"),
            index);
    }

    /// <summary>
    /// The flow store can share a schema with the channel and transport stores (and unrelated
    /// objects), whose derived names its own validation cannot see — and IF NOT EXISTS also accepts
    /// a same-name index with the WRONG definition, exactly as an operator-provisioned table can
    /// carry the wrong shape. Verify against the catalog that both relations actually ARE what this
    /// store reads and writes, definitions included (in the DDL transaction, under its advisory key,
    /// when this build just ran the DDL).
    /// </summary>
    /// <remarks>
    /// An expiry index that is absent, or exists but is not valid and ready — an operator's
    /// <c>CREATE INDEX CONCURRENTLY</c> still running, or one that failed — or has another shape is
    /// prune performance lost, on either kind of schema, and never verified as required: that would
    /// fail every flow operation of every host over it. One that is not ready or serves no prune is
    /// warned about, and an absent one where the schema is the operator's; elsewhere
    /// <see cref="ExpiryIndexUpkeep"/> sees to that.
    /// <para>
    /// Without <paramref name="isComplete"/> the auto-create DDL still has work to do on the table: what
    /// it repairs is no refusal yet, and nothing to warn about.
    /// </para>
    /// </remarks>
    private async Task VerifyRelationsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        TableState table,
        bool isComplete,
        CancellationToken cancellationToken)
    {
        if (table.StateJsonb && isComplete)
        {
            throw new InvalidOperationException(
                $"The PostgreSQL durable-flow store's table '{_options.SchemaName}.{_options.TableName}' exists but its column 'state_json' " +
                "is jsonb, which rejects the \\u0000 escape a ledger may contain (SQLSTATE 22P05), so such a flow could never be written. " +
                $"Run ALTER TABLE {Table} ALTER COLUMN state_json TYPE text USING state_json::text; — it rewrites the table and blocks it meanwhile.");
        }

        var expected = ExpectedRelations(_options);
        AcceptFoundTypes(expected[0].Columns!, table);
        if (!isComplete || table.Index is not PostgreSqlDdlGuard.IndexState.Usable)
            expected[^1] = expected[^1] with { Optional = true };

        var found = await AsyncResponse.Internal.PostgreSqlRelationVerifier.VerifyAsync(
            connection,
            transaction,
            _options.SchemaName,
            "durable-flow",
            expected,
            cancellationToken).ConfigureAwait(false);
        if (!isComplete || _logger is not { } logger)
            return;

        // The verifier matches the index by NAME, so all this knows is that {table}_expires_idx
        // is absent — an operator's migration may carry the same index under another name.
        foreach (var name in _options.AutoCreateSchema ? [] : found.Absent)
        {
            SafeLog.Try(() => logger.LogWarning(
                "PostgreSQL durable-flow table {Schema}.{Table} has no index named {Index} and AutoCreateSchema is disabled. " +
                "If an index on (expires_at_utc) exists under another name, prunes use it and nothing needs doing; otherwise " +
                "each prune batch scans for expired rows — performance only; create one as described in docs/durable-flow-state-stores.md.",
                _options.SchemaName,
                _options.TableName,
                name));
        }

        foreach (var name in found.NotReady)
        {
            SafeLog.Try(() => logger.LogWarning(
                "PostgreSQL durable-flow index {Schema}.{Index} exists but is not valid and ready (a CREATE INDEX CONCURRENTLY " +
                "still running, or one that failed). Flows still run, but each prune batch scans for expired rows until it is " +
                "usable — performance only; if its build failed, drop it and create it again as described in " +
                "docs/durable-flow-state-stores.md.",
                _options.SchemaName,
                name));
        }

        // One with more columns behind the expiry serves the prune as well as the store's own.
        if (found.OtherShape is not [var (other, shape), ..] || await ExpiryIndexExistsAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
            return;

        SafeLog.Try(() => logger.LogWarning(
            "PostgreSQL durable-flow index {Schema}.{Index} is {Shape}, which no prune can use. Flows run, but each prune batch scans for expired rows — " +
            "performance only. Create an index on (expires_at_utc) under another name, as described in docs/durable-flow-state-stores.md.",
            _options.SchemaName,
            other,
            shape));
    }

    /// <summary>
    /// The catalog shape this store needs. The expiry index is REQUIRED only on a table this store's
    /// DDL has just created (<see cref="VerifyRelationsAsync"/> relaxes it for any other); on an
    /// operator-managed schema it is only warned about when absent, and one of another shape on
    /// either — it is prune performance, not correctness (loads filter on expiry either way), and a
    /// table whose migration tool named, shaped or omitted it differently must not fail every operation.
    /// <c>revision</c> declares no expected default: every insert names the column, so no default
    /// is load-bearing, and asking for the DDL's <c>DEFAULT 0</c> would refuse an operator table
    /// that declares <c>bigint NOT NULL</c> without one.
    /// </summary>
    internal static AsyncResponse.Internal.PostgreSqlRelationVerifier.ExpectedRelation[] ExpectedRelations(PostgreSqlDurableFlowOptions options)
        =>
        [
            new(options.TableName, 'r', Columns:
                [
                    new("flow_id", "text", Nullable: false, RequiresDeterministicCollation: true),
                    new("state_json", "text", Nullable: false),
                    new("expires_at_utc", "timestamp with time zone", Nullable: false),
                    new("updated_at_utc", "timestamp with time zone", Nullable: false),
                    new("revision", "bigint", Nullable: false),
                    new("lease_id", "text", Nullable: true),
                    new("lease_expires_at_utc", "timestamp with time zone", Nullable: true),
                ], PrimaryKey: ["flow_id"]),
            new(DurableFlowStoreShared.DerivedName(options.TableName, "_expires_idx", 63), 'i', options.TableName, ["expires_at_utc"])
            {
                Optional = !options.AutoCreateSchema,
                AnyShape = true
            },
        ];

    /// <summary>
    /// Takes the found type of a text column for the expected one where the store can live with it: an id
    /// column declared <c>character varying(n)</c> that is wide enough for every id the engine writes (the
    /// width is a minimum, as in the SQL Server, MySQL and Oracle siblings; the EF Core mapping creates
    /// exactly that), and a <c>jsonb</c> ledger, which got here only because the DDL is about to convert it.
    /// </summary>
    private static void AcceptFoundTypes(AsyncResponse.Internal.PostgreSqlRelationVerifier.ExpectedColumn[] columns, TableState table)
    {
        for (var i = 0; i < columns.Length; i++)
        {
            var found = columns[i].Name switch
            {
                "flow_id" when IsVarcharOfAtLeast(DurableFlowOptions.MaxFlowIdLength, table.FlowIdType) => table.FlowIdType,
                "lease_id" when IsVarcharOfAtLeast(64, table.LeaseIdType) => table.LeaseIdType,
                "state_json" when table.StateJsonb => table.StateJsonType,
                _ => null
            };
            if (found is not null)
                columns[i] = columns[i] with { Type = found };
        }
    }

    /// <summary>Whether <paramref name="type"/>, as <c>format_type</c> renders it, is a varchar of at least <paramref name="width"/> characters.</summary>
    private static bool IsVarcharOfAtLeast(int width, string? type)
    {
        const string varchar = "character varying";
        if (type is null || !type.StartsWith(varchar, StringComparison.Ordinal))
            return false;

        return type.Length == varchar.Length
            || (int.TryParse(type.AsSpan(varchar.Length).Trim("()"), NumberStyles.None, CultureInfo.InvariantCulture, out var found) && found >= width);
    }

    private async Task<bool> UpdateLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        DurableFlowStoreShared.ValidateLeaseArgs(flowId, leaseId, leaseDuration);

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // Lease fencing runs entirely on the database clock: acquire steals only leases the
        // database considers expired, and renew/extend stays relative to now(), so worker clock
        // skew can never make two nodes hold the same lease.
        return await ExecuteAsync(
            $"""
            UPDATE {Table}
            SET lease_id = @lease_id, lease_expires_at_utc = now() + @lease_duration
            WHERE flow_id = @flow_id
              AND {HasNotExpired}
              AND {(acquire ? "(lease_id IS NULL OR lease_expires_at_utc <= now() OR lease_id = @lease_id)" : "lease_id = @lease_id AND lease_expires_at_utc > now()")};
            """,
            parameters =>
            {
                parameters.AddWithValue("flow_id", flowId);
                parameters.AddWithValue("lease_id", leaseId);
                parameters.Add("lease_duration", NpgsqlDbType.Interval).Value = DurableFlowStoreShared.ServerClockTtl(leaseDuration);
            },
            cancellationToken,
            mayRunTwice: true).ConfigureAwait(false) > 0;
    }

    // Outside the caller's transaction, like every connection of the store.
    private async ValueTask<NpgsqlConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        using var outside = DurableFlowStoreShared.LeaveAmbientTransaction();
        return await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Disposes the data source when the store created (and therefore owns) it.</summary>
    public void Dispose()
    {
        _ensureGate.Dispose();
        _ownedDataSource?.Dispose();
    }

    /// <inheritdoc cref="Dispose" />
    public async ValueTask DisposeAsync()
    {
        _ensureGate.Dispose();
        if (_ownedDataSource is not null)
            await _ownedDataSource.DisposeAsync().ConfigureAwait(false);
    }

    private string Schema => Quote(_options.SchemaName);
    private string Table => $"{Schema}.{Quote(_options.TableName)}";
    private string BareIndexName => DurableFlowStoreShared.DerivedName(_options.TableName, "_expires_idx", 63);
    private string IndexName => Quote(BareIndexName);
    private static string Quote(string identifier) => "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
}
