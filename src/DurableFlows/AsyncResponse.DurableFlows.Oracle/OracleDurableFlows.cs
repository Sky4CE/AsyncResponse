using System.Data;
using System.Data.Common;
using System.Globalization;
using AsyncResponse;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.DurableFlows.Oracle;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the Oracle durable-flow state store.</summary>
    public static class OracleDurableFlowServiceCollectionExtensions
    {
        /// <summary>Stores durable-flow state in Oracle Database.</summary>
        public static AsyncResponseRegistrationBuilder WithOracleDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<OracleDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: schema provisioning is cached per store instance, and the
            // executor resolves the store from a fresh scope per flow execution — a scoped store
            // would re-run EnsureCreated's DDL round-trip on every run.
            builder.Services.TryAddSingleton<OracleFlowStateStore>();
            return builder.WithDurableFlows<OracleFlowStateStore, OracleDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.Oracle
{
/// <summary>Options for the Oracle durable-flow state store.</summary>
public sealed class OracleDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>Oracle connection string. Required.</summary>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Table storing one durable-flow ledger row per flow id. The store writes the name without quotes, so it has to
    /// begin with a letter and may not be one of Oracle's reserved words.
    /// </summary>
    public string TableName { get; set; } = "ASYNCRESPONSE_FLOW_STATE";

    /// <summary>
    /// Creates the table on first use, unless something holds its name, a public synonym included. A missing expiry
    /// index is created ahead of a prune; that it cannot be is a warning.
    /// </summary>
    public bool AutoCreateSchema { get; set; } = true;

    /// <summary>
    /// How often <see cref="OracleFlowStateStore.TryCreateAsync"/> opportunistically runs a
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
    /// (unlimited — <c>NCLOB</c> is effectively unbounded), settable as an operator budget.
    /// </summary>
    public long? MaxStateBytes { get; set; }

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        DurableFlowStoreShared.ValidateConnectionString(ConnectionString, nameof(OracleDurableFlowOptions));
        _ = DurableFlowStoreShared.ParseConnectionString(
            ConnectionString!, nameof(OracleDurableFlowOptions), "ODP.NET", static text => new OracleConnectionStringBuilder(text));
        DurableFlowStoreShared.ValidateIdentifier(TableName, $"{nameof(OracleDurableFlowOptions)}.{nameof(TableName)}", "Oracle", identifierCap: 128);
        if (!char.IsAsciiLetter(TableName[0]) || ReservedWords.Contains(TableName))
            throw new InvalidOperationException(
                $"{nameof(OracleDurableFlowOptions)}.{nameof(TableName)} '{TableName}' is not a name Oracle takes without quotes, which is how the store writes it: " +
                "it has to begin with a letter and may not be a reserved word of Oracle's SQL.");

        // Indexes share Oracle's schema-object namespace with tables: a table whose name ends
        // exactly where the reserved "_EXPIRES_IDX" stem truncates derives its own name, and the
        // CREATE INDEX then raises ORA-00955 — indistinguishable from the benign already-exists
        // race the DDL path deliberately swallows — so the expiry index would silently never
        // exist and every prune would full-scan. Unquoted identifiers are case-insensitive.
        if (string.Equals(DurableFlowStoreShared.DerivedName(TableName, "_EXPIRES_IDX", 128), TableName, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"{nameof(OracleDurableFlowOptions)}.{nameof(TableName)} '{TableName}' collides with its derived expiry-index name; rename the table.");
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(OracleDurableFlowOptions));
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(OracleDurableFlowOptions));
        DurableFlowStoreShared.ValidatePruneBudget(PruneBudget, nameof(OracleDurableFlowOptions));
    }

    /// <summary>The words that Oracle's SQL Language Reference lists as reserved: none of them names an object without quotes (ORA-00903).</summary>
    private static readonly HashSet<string> ReservedWords = new(StringComparer.OrdinalIgnoreCase)
    {
        "ACCESS", "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AUDIT", "BETWEEN", "BY", "CHAR", "CHECK", "CLUSTER", "COLUMN", "COMMENT",
        "COMPRESS", "CONNECT", "CREATE", "CURRENT", "DATE", "DECIMAL", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP", "ELSE", "EXCLUSIVE",
        "EXISTS", "FILE", "FLOAT", "FOR", "FROM", "GRANT", "GROUP", "HAVING", "IDENTIFIED", "IMMEDIATE", "IN", "INCREMENT", "INDEX", "INITIAL",
        "INSERT", "INTEGER", "INTERSECT", "INTO", "IS", "LEVEL", "LIKE", "LOCK", "LONG", "MAXEXTENTS", "MINUS", "MLSLABEL", "MODE", "MODIFY",
        "NOAUDIT", "NOCOMPRESS", "NOT", "NOWAIT", "NULL", "NUMBER", "OF", "OFFLINE", "ON", "ONLINE", "OPTION", "OR", "ORDER", "PCTFREE", "PRIOR",
        "PUBLIC", "RAW", "RENAME", "RESOURCE", "REVOKE", "ROW", "ROWID", "ROWNUM", "ROWS", "SELECT", "SESSION", "SET", "SHARE", "SIZE",
        "SMALLINT", "START", "SUCCESSFUL", "SYNONYM", "SYSDATE", "TABLE", "THEN", "TO", "TRIGGER", "UID", "UNION", "UNIQUE", "UPDATE", "USER",
        "VALIDATE", "VALUES", "VARCHAR", "VARCHAR2", "VIEW", "WHENEVER", "WHERE", "WITH"
    };
}

/// <summary>Oracle implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class OracleFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults
{
    private const int ObjectAlreadyExists = 955;
    private const int ColumnListAlreadyIndexed = 1408;
    private const int UniqueConstraintViolated = 1;
    private const int CannotSerialize = 8177;

    /// <summary>The limit of a command, in seconds, unless the application has set one (see <see cref="LimitCommands"/>).</summary>
    private const int DefaultCommandTimeoutSeconds = 30;

    /// <summary>
    /// How much longer than the driver this side waits, in seconds (see <see cref="LimitOf"/>): enough for
    /// the driver's own ORA-01013 to come first wherever the server can still be told to stop.
    /// </summary>
    private const int ClientGraceSeconds = 10;

    /// <summary>The longest limit the store takes from the application, in seconds: a day (see <see cref="TimeoutOf"/>).</summary>
    private const int LongestTimeoutSeconds = 86_400;

    /// <summary>
    /// How much earlier than the command the wait for a row's lock ends, in seconds, so that the server's
    /// answer arrives before the driver gives up on it (see <see cref="RowChangeSql"/>).
    /// </summary>
    private const int LockWaitMarginSeconds = 5;

    /// <summary>
    /// How long a cancelled command gets to end before it is left behind (see <see cref="RunOnOwnConnectionAsync{TConnection, T}"/>).
    /// </summary>
    private static readonly TimeSpan CancellationGrace = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The limit of the look for a checkpoint whose answer is missing, in seconds. Short: it reads one row by
    /// its key, for a worker that has waited long enough.
    /// </summary>
    private const int LookupTimeoutSeconds = 5;

    /// <summary>
    /// The limit of a catalog query at first use, in seconds. The <c>ALL_*</c> views of a large database
    /// can be slow, they wait for nobody's lock, and no flow runs until the table is verified.
    /// </summary>
    private const int CatalogTimeoutSeconds = 300;

    /// <summary>The shortest limit of a renewal, in seconds: below that a host that is only busy would be cut off (see <see cref="RenewalLimitOf"/>).</summary>
    private const int ShortestRenewalSeconds = 3;

    private readonly ILogger<OracleFlowStateStore>? _logger;

    /// <summary>
    /// SQL expression adding a millisecond bind parameter to the database clock. All expiry and
    /// lease math runs on <c>SYS_EXTRACT_UTC(SYSTIMESTAMP)</c> so app clock skew can never fence a
    /// lease in or out; Oracle NUMBER division keeps fractional seconds, so <c>datetime</c>
    /// precision survives the millisecond parameter.
    /// </summary>
    private static string AddMilliseconds(string parameterName)
        => $"SYS_EXTRACT_UTC(SYSTIMESTAMP) + NUMTODSINTERVAL({parameterName} / 1000, 'SECOND')";

    private const string UtcNowSql = "SYS_EXTRACT_UTC(SYSTIMESTAMP)";

    private readonly OracleDurableFlowOptions _options;
    private readonly OracleFormerPrimary _formerPrimary;
    private readonly ExpiryIndexUpkeep _expiryIndex;
    private readonly FirstUseGate _ensureGate = new();
    private long _lastPruneTicks;
    private int _connectionTimeoutSeconds = -1; // not read yet
    private (string Owner, string Name) _baseTable; // what the name leads to; written before _created is set
    private volatile bool _created;

    public OracleFlowStateStore(IOptions<OracleDurableFlowOptions> options, ILogger<OracleFlowStateStore>? logger = null)
    {
        _logger = logger;
        _options = options.Value;
        _options.Validate();
        _formerPrimary = new OracleFormerPrimary(_options.ConnectionString!);
        _expiryIndex = new ExpiryIndexUpkeep("Oracle", Table, IndexName, logger);
    }

    /// <summary>The clock of the pause between two attempts at a missing expiry index (test seam).</summary>
    internal TimeProvider Clock
    {
        get => _expiryIndex.Clock;
        set => _expiryIndex.Clock = value;
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadRunAsync(flowId, mustBeCurrent: false, cancellationToken);

    /// <summary>
    /// <see cref="LoadAsync"/>, but a run that is there counts only from the primary, too: a
    /// standby may have an older copy of it.
    /// </summary>
    Task<FlowState?> IFlowStateStore.LoadCurrentAsync(string flowId, CancellationToken cancellationToken)
        => LoadRunAsync(flowId, mustBeCurrent: true, cancellationToken);

    private async Task<FlowState?> LoadRunAsync(string flowId, bool mustBeCurrent, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        return await RunAsync<FlowState?>("load", CommandTimeoutSeconds, async (connection, token) =>
        {
            var state = await ReadRunAsync<FlowState>(
                connection,
                "state_json, revision",
                $"flow_id = :flow_id AND expires_at_utc > {UtcNowSql}",
                flowId,
                reader => DurableFlowStoreShared.ReadState(flowId, reader.GetString(0), reader.GetInt64(1)),
                token).ConfigureAwait(false);
            return state.IsStandby && (mustBeCurrent || state.Value is null)
                ? throw _formerPrimary.Refuse($"The state of durable flow {DurableFlowStoreShared.Quoted(flowId)}")
                : state.Value;
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads two columns of a run's row, if there is one, and whether the server is a standby. A row brings that
    /// along; only where there is none is it a question of its own.
    /// </summary>
    private async Task<(T? Value, bool IsStandby)> ReadRunAsync<T>(
        OracleConnection connection,
        string columns,
        string where,
        string flowId,
        Func<OracleDataReader, T?> read,
        CancellationToken cancellationToken)
        where T : class
    {
        await using (var command = connection.CreateCommand())
        {
            command.BindByName = true;
            command.CommandText = $"SELECT {columns}, {OracleFormerPrimary.RoleSql} FROM {Table} WHERE {where}";
            command.Parameters.Add(NationalId("flow_id", flowId));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                return (read(reader), OracleFormerPrimary.IsStandby(reader.IsDBNull(2) ? null : reader.GetString(2)));
        }

        await using var ask = connection.CreateCommand();
        ask.CommandText = $"SELECT {OracleFormerPrimary.RoleSql} FROM dual";
        return (null, OracleFormerPrimary.IsStandby(await ask.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string));
    }

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "Oracle");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "Oracle");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        if (DurableFlowStoreShared.ShouldPrune(ref _lastPruneTicks, _options.PruneInterval))
        {
            if (_options.AutoCreateSchema)
                await _expiryIndex.EnsureAsync(EnsureExpiryIndexAsync, cancellationToken).ConfigureAwait(false);
            await DurableFlowStoreShared.PruneQuietlyAsync(() => PruneExpiredAsync(cancellationToken), _options.PruneBudget, "Oracle", _logger, cancellationToken).ConfigureAwait(false);
        }

        var revision = state.Revision;
        return await RunAsync("create", CommandTimeoutSeconds, async (connection, token) =>
        {
            try
            {
                return await TryCreateCoreAsync(connection, flowId, stateJson, revision, ttl, token).ConfigureAwait(false);
            }
            catch (OracleException ex) when (ex.Number == UniqueConstraintViolated)
            {
                return await TryCreateCoreAsync(connection, flowId, stateJson, revision, ttl, token).ConfigureAwait(false);
            }
        }, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> TryCreateCoreAsync(
        OracleConnection connection,
        string flowId,
        string stateJson,
        long revision,
        TimeSpan ttl,
        CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText =
            $"""
            MERGE INTO {Table} target
            USING (SELECT :flow_id AS flow_id FROM dual) source ON (target.flow_id = source.flow_id)
            WHEN MATCHED THEN UPDATE SET
                target.state_json = :state_json,
                target.expires_at_utc = {AddMilliseconds(":ttl_ms")},
                target.updated_at_utc = {UtcNowSql},
                target.revision = :revision,
                target.lease_id = NULL,
                target.lease_expires_at_utc = NULL
                WHERE target.expires_at_utc <= {UtcNowSql}
            WHEN NOT MATCHED THEN
                INSERT (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
                VALUES (:flow_id, :state_json, {AddMilliseconds(":ttl_ms")}, {UtcNowSql}, :revision)
            """;
        command.Parameters.Add(NationalId("flow_id", flowId));
        command.Parameters.Add(new OracleParameter("state_json", OracleDbType.NClob) { Value = stateJson });
        command.Parameters.Add(new OracleParameter("ttl_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(ttl)));
        command.Parameters.Add(new OracleParameter("revision", revision));
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0;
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
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "Oracle");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // A caller may move the ledger on while this runs; what was sent is what has to be found.
        var revision = state.Revision;
        return await SettleAsync(
            () => ChangeRowAsync(
                "checkpoint",
                $"""
                UPDATE {Table}
                    SET state_json = :state_json,
                        expires_at_utc = {AddMilliseconds(":ttl_ms")},
                        updated_at_utc = {UtcNowSql},
                        revision = :new_revision
                """,
                $"""
                flow_id = :flow_id
                      AND revision = :expected_revision
                      AND expires_at_utc > {UtcNowSql}
                      AND (:lease_id IS NULL OR (lease_id = :lease_id AND lease_expires_at_utc > {UtcNowSql}))
                """,
                () =>
                [
                    NationalId("flow_id", flowId),
                    new OracleParameter("state_json", OracleDbType.NClob) { Value = stateJson },
                    new OracleParameter("ttl_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(ttl)),
                    new OracleParameter("expected_revision", expectedRevision),
                    new OracleParameter("new_revision", revision),
                    NationalId("lease_id", leaseId)
                ],
                cancellationToken),
            () => IsStoredAsync(flowId, stateJson, revision, leaseId, cancellationToken),
            // What the caller has cancelled the engine settles by itself.
            failure => !cancellationToken.IsCancellationRequested
                && (failure is TimeoutException || (failure is OracleException error && LeavesOutcomeOpen(error.Number)))).ConfigureAwait(false);
    }

    /// <summary>
    /// The outcome of a checkpoint that got no answer. It may have been written all the same, and to
    /// report it as failed ends the execution: after the checkpoint that marks a step as waiting that is
    /// before the step's request is sent, and the next execution, which finds the mark, waits the whole step
    /// timeout for an answer nobody was asked for. So the ledger is asked once, and only what it shows counts:
    /// when it shows nothing, or does not answer either, the outcome stays unknown and the failure is reported.
    /// </summary>
    internal static async Task<bool> SettleAsync(Func<Task<bool>> write, Func<Task<bool>> isStored, Func<Exception, bool> isOutcomeOpen)
    {
        try
        {
            return await write().ConfigureAwait(false);
        }
        catch (Exception failure) when (isOutcomeOpen(failure))
        {
            try
            {
                if (await isStored().ConfigureAwait(false))
                    return true;
            }
            catch (Exception)
            {
                // The checkpoint's failure is the one to report, not what became of the question about it.
            }

            throw;
        }
    }

    /// <summary>
    /// Whether a checkpoint that ended with this Oracle error may have been written. A commit cannot be taken
    /// back: one that stalls, on a standby that has vanished or a full redo log, is still written after the
    /// driver's own limit has ended the call with ORA-01013. And when the session or the connection has ended,
    /// nobody knows. Every other error is the server's word that nothing was written.
    /// </summary>
    internal static bool LeavesOutcomeOpen(int error)
        => error is 1013 or 28 or 1092 or 3113 or 3114 or 3135 or 12537 or 12547 or 12570 or 12571;

    /// <summary>Whether the ledger is the very checkpoint this call has sent (see <see cref="DurableFlowStoreShared.IsThisCheckpoint"/>).</summary>
    private Task<bool> IsStoredAsync(string flowId, string stateJson, long revision, string? leaseId, CancellationToken cancellationToken)
        => RunAsync("look for a checkpoint that got no answer", LookupTimeoutSeconds, async (connection, token) =>
        {
            await using var command = connection.CreateCommand();
            command.BindByName = true;
            command.CommandText = $"SELECT state_json, revision, lease_id FROM {Table} WHERE flow_id = :flow_id";
            command.Parameters.Add(NationalId("flow_id", flowId));

            await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            return await reader.ReadAsync(token).ConfigureAwait(false)
                && DurableFlowStoreShared.IsThisCheckpoint(
                    reader.GetString(0),
                    reader.GetInt64(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    stateJson,
                    revision,
                    leaseId);
        }, cancellationToken);

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await ChangeRowAsync(
            "lease release",
            $"UPDATE {Table} SET lease_id = NULL, lease_expires_at_utc = NULL",
            "flow_id = :flow_id AND lease_id = :lease_id",
            () => [NationalId("flow_id", flowId), NationalId("lease_id", leaseId)],
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // The two lease columns exactly as stored — deliberately no SYS_EXTRACT_UTC(SYSTIMESTAMP)
        // predicate, unlike every other statement in this store: an expired lease nobody has taken
        // over must keep reading as the same lease, because the engine's proof of a live holder is
        // that two observations DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call, on the
        // database clock. TIMESTAMP(6) carries no zone and reads back Unspecified; the value is
        // SYS_EXTRACT_UTC arithmetic, and the shared shaper stamps it UTC. For the same reason only
        // the primary may answer: an older answer from a standby, followed by one from the primary,
        // differs without any holder.
        return await RunAsync("look at a lease", CommandTimeoutSeconds, async (connection, token) =>
        {
            var observed = await ReadRunAsync(
                connection,
                "lease_id, lease_expires_at_utc",
                "flow_id = :flow_id",
                flowId,
                static reader => DurableFlowStoreShared.LeaseObservation(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1)),
                token).ConfigureAwait(false);
            return observed.IsStandby
                ? throw _formerPrimary.Refuse($"The lease of durable flow {DurableFlowStoreShared.Quoted(flowId)}")
                : observed.Value ?? FlowLeaseObservation.Unheld;
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>).</summary>
    bool IFlowStoreFaults.IsOutage(Exception error) => error is OracleException server && (server.IsRecoverable || ServerOutages.OfOracle(server.Number));

    /// <summary>The refusal that <c>LeaveOn</c> empties the pool for.</summary>
    bool IFlowStoreFaults.IsRefusedAsReadOnly(Exception error) => error is OracleException server && ServerOutages.IsReadOnlyOracle(server.Number);

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        return await ChangeRowAsync("delete", $"DELETE FROM {Table}", "flow_id = :flow_id", () => [NationalId("flow_id", flowId)], cancellationToken).ConfigureAwait(false);
    }

    private Task<int> PruneExpiredAsync(CancellationToken cancellationToken)
        => RunAsync("prune", CommandTimeoutSeconds, (connection, token) => ExecuteBlockAsync(connection, PruneSql(Table), [], token), cancellationToken);

    /// <summary>
    /// One bounded batch per call; <see cref="DurableFlowStoreShared.PruneQuietlyAsync"/> repeats it under
    /// the PruneBudget while batches come back full (policy shared by all relational stores): an
    /// unbatched DELETE over a large expired backlog holds row locks and bloats one
    /// transaction for the unlucky create that triggered the prune. Loads already filter on
    /// expiry, so any backlog beyond the budget just waits for the next interval.
    /// <para>
    /// A row somebody has locked waits for the next interval too. The prune runs every few minutes on every
    /// host, and behind that lock it would hold up the create it rides on, and might leave one more
    /// connection waiting there each time (see <see cref="RowChangeSql"/>) until the pool had none left.
    /// </para>
    /// <para>
    /// The FETCH limits the batch, because it counts the rows the cursor could lock. <c>ROWNUM</c> counts
    /// before the lock: one locked row would take a place in every batch, and a batch that is not full is
    /// read as the last. But only <c>ROWNUM</c> would tell the optimizer that a batch is all it wants, so
    /// the hint names the expiry index: left to itself Oracle may read the whole table to find that nothing
    /// has expired.
    /// </para>
    /// <para>
    /// The DELETE looks at the expiry again, under the lock: a run that was created again under an expired
    /// id while the rows were being collected must not go with it.
    /// </para>
    /// </summary>
    internal static string PruneSql(string table)
        => $"""
            DECLARE
                TYPE flow_id_list IS TABLE OF NVARCHAR2(2000);
                expired_flow_ids flow_id_list;
                CURSOR expired_rows IS
                    SELECT /*+ INDEX(run (expires_at_utc)) */ run.flow_id FROM {table} run WHERE run.expires_at_utc <= {UtcNowSql} FOR UPDATE SKIP LOCKED;
            BEGIN
                OPEN expired_rows;
                FETCH expired_rows BULK COLLECT INTO expired_flow_ids LIMIT {DurableFlowStoreShared.PruneBatchSize};
                CLOSE expired_rows;
                FORALL expired_index IN 1 .. expired_flow_ids.COUNT
                    DELETE FROM {table} WHERE flow_id = expired_flow_ids(expired_index) AND expires_at_utc <= {UtcNowSql};
                :changed := expired_flow_ids.COUNT;
                COMMIT WRITE IMMEDIATE WAIT;
            EXCEPTION
                WHEN OTHERS THEN ROLLBACK; RAISE;
            END;
            """;

    /// <summary>
    /// The table's shape while the host starts (see <see cref="IFlowStateStoreStartupProbe"/>): what the
    /// first operation would refuse, refused where a deploy sees it. No DDL, and an absent table is left
    /// to the first operation.
    /// </summary>
    Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
        => _created
            ? Task.CompletedTask
            : DurableFlowStoreShared.CheckTableAtHostStartAsync(CheckExistingTableAsync, StartupProbeTimeout, "Oracle", _logger, cancellationToken);

    /// <summary>Longest the host start waits for the table check before leaving it to the first operation (settable as a test seam).</summary>
    internal TimeSpan StartupProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);

    private async Task CheckExistingTableAsync(CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnectionAsync(CommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
        await VerifyAndLatchAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
        => _created ? Task.CompletedTask : _ensureGate.RunAsync(() => _created, EnsureCreatedCoreAsync, cancellationToken);

    private Task EnsureCreatedCoreAsync(CancellationToken cancellationToken)
        => RunAsync("first look at its table", Math.Max(CommandTimeoutSeconds, CatalogTimeoutSeconds), ProvisionTableAsync, cancellationToken);

    /// <summary>
    /// Creates the table where the store may and nothing holds its name, and verifies whatever the name
    /// reaches. Looks first, and creates only what is missing: a CREATE needs the right to create whether or
    /// not there is anything to create, so a user with data rights only could not use a finished table.
    /// </summary>
    private async Task<bool> ProvisionTableAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        if (_options.AutoCreateSchema && !await TableNameIsTakenAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            await ExecuteIgnoringExistsAsync(
                connection,
                $"""
                CREATE TABLE {Table} (
                    flow_id NVARCHAR2(400) NOT NULL PRIMARY KEY,
                    state_json NCLOB NOT NULL,
                    expires_at_utc TIMESTAMP(6) NOT NULL,
                    updated_at_utc TIMESTAMP(6) NOT NULL,
                    revision NUMBER(19) DEFAULT 0 NOT NULL,
                    lease_id NVARCHAR2(64) NULL,
                    lease_expires_at_utc TIMESTAMP(6) NULL
                )
                """,
                connection.CommandTimeout,
                cancellationToken).ConfigureAwait(false);
        }

        // Oracle DDL commits implicitly, so everything above is already committed and the
        // checks below run outside any transaction: they read the catalog for OTHER sessions'
        // committed objects and must never sit on DDL locks of their own.
        return await VerifyAndLatchAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Verifies the table and remembers it. Only a VERIFIED table is latched: when there is none yet (AutoCreateSchema =
    /// false, migration not run), verification re-runs on the next operation instead of being silently skipped for the
    /// process lifetime.
    /// </summary>
    private async Task<bool> VerifyAndLatchAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        if (await VerifyFlowTableAsync(connection, cancellationToken).ConfigureAwait(false) is not { } table)
            return false;

        _baseTable = table;
        return _created = true;
    }

    /// <summary>
    /// Whether the name is taken: by an object that <c>CREATE TABLE</c> would trip over (ORA-00955), or by a public
    /// synonym, which it would not. A table created beside that one takes the name over for this user, and the runs in
    /// the table it stands for are gone.
    /// </summary>
    internal const string NameIsTakenSql =
        """
        SELECT COUNT(*) FROM ALL_OBJECTS
        WHERE OBJECT_NAME = :object_name
          AND ((OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND OBJECT_TYPE IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW', 'SYNONYM', 'SEQUENCE'))
               OR (OWNER = 'PUBLIC' AND OBJECT_TYPE = 'SYNONYM'))
        """;

    /// <summary>See <see cref="NameIsTakenSql"/>.</summary>
    private async Task<bool> TableNameIsTakenAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText = NameIsTakenSql;
        command.Parameters.Add(new OracleParameter("object_name", CatalogName));
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>
    /// Whether the expiry index is there: under its own name (ORA-00955), or in substance, as any index of
    /// the table that starts with the expiry (ORA-01408 for the same column list).
    /// </summary>
    private async Task<bool> ExpiryIndexExistsAsync(OracleConnection connection, string owner, string tableName, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText =
            """
            SELECT COUNT(*) FROM ALL_IND_COLUMNS
            WHERE (INDEX_OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND INDEX_NAME = :index_name)
               OR (TABLE_OWNER = :owner AND TABLE_NAME = :table_name AND COLUMN_NAME = 'EXPIRES_AT_UTC' AND COLUMN_POSITION = 1)
            """;
        command.Parameters.Add(new OracleParameter("index_name", IndexName.ToUpperInvariant()));
        command.Parameters.Add(new OracleParameter("owner", owner));
        command.Parameters.Add(new OracleParameter("table_name", tableName));
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>
    /// Builds the expiry index where there is none yet (see <see cref="ExpiryIndexUpkeep"/>). Looks first: CREATE INDEX
    /// asks for the table's lock before it finds the name taken, and does not wait for it, so beside one open
    /// checkpoint it fails (ORA-00054) whether or not there is anything to build.
    /// </summary>
    private Task EnsureExpiryIndexAsync()
        => RunAsync(
            "build of its expiry index",
            Math.Max(CommandTimeoutSeconds, ExpiryIndexUpkeep.BuildTimeoutSeconds),
            async (connection, token) =>
            {
                if (!await ExpiryIndexExistsAsync(connection, _baseTable.Owner, _baseTable.Name, token).ConfigureAwait(false))
                {
                    await ExecuteIgnoringExistsAsync(
                        connection,
                        $"CREATE INDEX {IndexName} ON {Table} (expires_at_utc)",
                        Math.Max(connection.CommandTimeout, ExpiryIndexUpkeep.BuildTimeoutSeconds),
                        token).ConfigureAwait(false);
                }

                return true;
            },
            CancellationToken.None);

    // NVarchar2, never the inferred Varchar2: ids travel to NVARCHAR2 columns, and a Varchar2
    // bind converts through the DATABASE character set on the wire — on a non-Unicode
    // NLS_CHARACTERSET (e.g. WE8MSWIN1252) two distinct Unicode ids collapse to one '???' key,
    // so one flow's row answers another flow's create/load. The verifier enforces NVARCHAR2
    // columns for exactly this reason; the binds must match it. Internal (not private) so the
    // unit suite can pin the bind type without an Oracle server.
    internal static OracleParameter NationalId(string name, string? value)
        => new(name, OracleDbType.NVarchar2) { Value = (object?)value ?? DBNull.Value };

    private static async Task ExecuteIgnoringExistsAsync(OracleConnection connection, string commandText, int commandTimeout, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandTimeout = commandTimeout;
        command.CommandText = commandText;
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OracleException ex) when (ex.Number is ObjectAlreadyExists or ColumnListAlreadyIndexed)
        {
            // ORA-00955: the object (table/index name) already exists. ORA-01408: the column list
            // is already indexed — raised instead of ORA-00955 when an operator pre-created the
            // expiry index under a different name; the index we want exists in substance.
        }
    }

    /// <summary>
    /// Checks the objects this store will actually use, independently of who created them.
    /// <see cref="ExecuteIgnoringExistsAsync"/> swallows ORA-00955, so a pre-existing object under
    /// the table's name — another build's table, a hand-written one, even a VIEW — is left exactly
    /// as it is, and <c>AutoCreateSchema = false</c> issues no DDL at all: the CREATE above only
    /// ever protects a table this build created. Three properties of what the name resolves to are
    /// load-bearing and all fail SILENTLY (or mid-operation) when absent, which is why they are
    /// checked once per store instance rather than left to the first query:
    /// <list type="bullet">
    /// <item><description>
    /// Ordinal comparison in this session. NLS_COMP=LINGUISTIC plus a case-insensitive NLS_SORT
    /// folds every <c>flow_id = :flow_id</c> predicate this store runs while the primary-key index
    /// stays binary and admits both casings — loads and leases silently cross two flows. Checked
    /// first and always, even before the table exists: it poisons every future query no matter who
    /// creates the table.
    /// </description></item>
    /// <item><description>
    /// A real TABLE under the name. The column views below happily describe a VIEW, which has no
    /// key to raise ORA-00001, so it would pass every shape check and then lose duplicate
    /// detection (or fail outright) at the first MERGE.
    /// </description></item>
    /// <item><description>
    /// A unique key on flow_id alone. <see cref="TryCreateAsync"/> is the engine's insert-if-absent
    /// primitive: its MERGE detects "already exists" from ORA-00001 when two creates race — with no
    /// such key nothing raises it, both MERGEs insert, and one flow id gets two rows and two
    /// executions.
    /// </description></item>
    /// </list>
    /// The expiry index is deliberately not verified: it is performance-only (loads and pruning
    /// filter on expiry either way), and no sibling fails startup over its own either — SQL
    /// Server, MySQL and SQLite do not check theirs, and PostgreSQL verifies its index only when
    /// present, warning when an operator-managed schema lacks it.
    /// </summary>
    /// <returns>The base table the configured name reaches, verified; <c>null</c> while there is none.</returns>
    private async Task<(string Owner, string Name)?> VerifyFlowTableAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        await VerifyComparisonSemanticsAsync(connection, cancellationToken).ConfigureAwait(false);

        if (await ResolveBaseTableAsync(connection, cancellationToken).ConfigureAwait(false) is not { } table)
        {
            // The table does not exist: AutoCreateSchema = false and the migration has not run yet.
            // That surfaces at the first query with a clear ORA-00942, and failing here would break
            // the documented "create it yourself, later" workflow. Returning null leaves _created
            // unlatched, so a table created later is still verified before it is trusted.
            return null;
        }

        var columns = new Dictionary<string, ActualColumn>(StringComparer.OrdinalIgnoreCase);
        await using (var command = connection.CreateCommand())
        {
            command.BindByName = true;
            // ALL_TAB_COLS rather than ALL_TAB_COLUMNS: it carries VIRTUAL_COLUMN and
            // IDENTITY_COLUMN, and HIDDEN_COLUMN = 'NO' keeps user columns — including INVISIBLE
            // ones, which still break INSERTs that do not name them — while dropping the
            // system-generated ones function-based indexes add. DEFAULT_LENGTH stands in for
            // DATA_DEFAULT, which is a LONG and cannot be filtered or fetched cheaply; only its
            // presence matters here.
            command.CommandText =
                """
                SELECT COLUMN_NAME, DATA_TYPE, NULLABLE, CHAR_LENGTH, DATA_PRECISION, DATA_SCALE,
                       DEFAULT_LENGTH, VIRTUAL_COLUMN, IDENTITY_COLUMN
                FROM ALL_TAB_COLS
                WHERE OWNER = :owner AND TABLE_NAME = :table_name AND HIDDEN_COLUMN = 'NO'
                """;
            command.Parameters.Add(new OracleParameter("owner", table.Owner));
            command.Parameters.Add(new OracleParameter("table_name", table.Name));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                columns[reader.GetString(0)] = new ActualColumn(
                    DataType: reader.GetString(1),
                    Nullable: string.Equals(reader.GetString(2), "Y", StringComparison.OrdinalIgnoreCase),
                    CharLength: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    Precision: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    Scale: reader.IsDBNull(5) ? null : reader.GetInt64(5),
                    HasDefault: !reader.IsDBNull(6),
                    Virtual: !reader.IsDBNull(7) && string.Equals(reader.GetString(7), "YES", StringComparison.OrdinalIgnoreCase),
                    Identity: !reader.IsDBNull(8) && string.Equals(reader.GetString(8), "YES", StringComparison.OrdinalIgnoreCase));
            }
        }

        foreach (var expected in ExpectedColumns)
        {
            if (!columns.TryGetValue(expected.Name, out var actual))
            {
                throw new InvalidOperationException(
                    $"The Oracle durable-flow table '{_options.TableName}' has no '{expected.Name}' column. It was created by an " +
                    "earlier build or by hand and does not match the shape this store reads and writes " +
                    $"({string.Join(", ", ExpectedColumns.Select(column => $"{column.Name} {column.Declaration}"))}). Re-create it, " +
                    "or add the missing columns — the DDL is in docs/durable-flow-state-stores.md.");
            }

            if (expected.Mismatch(actual) is { } mismatch)
            {
                throw new InvalidOperationException(
                    $"The Oracle durable-flow table '{_options.TableName}' declares {expected.Name} as '{actual.DataType}" +
                    $"{(actual.Nullable ? " NULL" : " NOT NULL")}', which {mismatch}. This store needs " +
                    $"{expected.Name} {expected.Declaration}. Fix it with " +
                    $"ALTER TABLE {_options.TableName} MODIFY ({expected.Name} {expected.Declaration}); " +
                    "(tables this build creates get that shape automatically).");
            }
        }

        // Columns this store never names in an INSERT. One that the database cannot fill in for
        // itself makes EVERY create fail — the shape is otherwise perfect, so the failure arrives
        // at the first flow rather than at startup, which is the wrong end of the deployment.
        // Virtual and identity columns are fine; so is anything nullable or defaulted.
        foreach (var (name, actual) in columns)
        {
            if (ExpectedColumns.Any(expected => string.Equals(expected.Name, name, StringComparison.OrdinalIgnoreCase))
                || actual.IsWritableWithoutValue)
            {
                continue;
            }

            throw new InvalidOperationException(
                $"The Oracle durable-flow table '{_options.TableName}' has an extra column '{name}' ({actual.DataType} NOT NULL) " +
                "with no default. This store writes only its own columns, so every flow creation would fail on that column. Give " +
                "it a default, make it nullable, virtual, or identity, or move it to a table of your own.");
        }

        await VerifyFlowIdCollationAsync(connection, table.Owner, table.Name, cancellationToken).ConfigureAwait(false);
        await VerifyFlowIdIsUniqueAsync(connection, table.Owner, table.Name, cancellationToken).ConfigureAwait(false);
        return table;
    }

    /// <summary>
    /// Reads flow_id's own collation (Oracle 12.2+). It is queried on its own because ALL_TAB_COLS
    /// has no COLLATION column before 12.2: ORA-00904 there means column-level collation does not
    /// exist, so the session check alone is the whole story.
    /// </summary>
    private async Task VerifyFlowIdCollationAsync(OracleConnection connection, string owner, string tableName, CancellationToken cancellationToken)
    {
        string? collation;
        try
        {
            await using var command = connection.CreateCommand();
            command.BindByName = true;
            command.CommandText =
                "SELECT COLLATION FROM ALL_TAB_COLS WHERE OWNER = :owner AND TABLE_NAME = :table_name AND COLUMN_NAME = 'FLOW_ID'";
            command.Parameters.Add(new OracleParameter("owner", owner));
            command.Parameters.Add(new OracleParameter("table_name", tableName));
            collation = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
        }
        catch (OracleException ex) when (ex.Number == 904)
        {
            return;
        }

        // USING_NLS_SORT defers to the session's NLS_SORT, read only when it matters.
        string? nlsSort = null;
        if (string.Equals(collation, UsingNlsSort, StringComparison.OrdinalIgnoreCase))
        {
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER = 'NLS_SORT'";
            nlsSort = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
        }

        if (DiagnoseFlowIdCollation(collation, nlsSort, _options.TableName) is { } message)
            throw new InvalidOperationException(message);
    }

    private const string UsingNlsSort = "USING_NLS_SORT";

    /// <summary>
    /// The column-collation decision on its catalog input: the rejection message for a flow_id
    /// whose data-bound collation folds case or accents, or null when it is ordinal or absent.
    /// A column collation overrides NLS_COMP/NLS_SORT for the primary key and every
    /// <c>flow_id = :flow_id</c>, so BINARY_CI or a linguistic collation makes "Abc" and "abc"
    /// one row however the session is set. The pseudo-collations defer to the session:
    /// <c>USING_NLS_COMP</c> (the default) follows NLS_COMP/NLS_SORT, which is verified
    /// separately; <c>USING_NLS_SORT</c> follows NLS_SORT alone (NLS_COMP does not apply), so it
    /// is ordinal only when <paramref name="nlsSort"/> is BINARY; the <c>_CI</c>/<c>_AI</c>
    /// variants fold by definition and the <c>_CS</c> one is not accepted either. No value means
    /// the catalog predates column collations.
    /// </summary>
    internal static string? DiagnoseFlowIdCollation(string? collation, string? nlsSort, string tableName)
    {
        if (string.IsNullOrEmpty(collation)
            || string.Equals(collation, "USING_NLS_COMP", StringComparison.OrdinalIgnoreCase)
            || string.Equals(collation, "BINARY", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var deferredToSession = string.Equals(collation, UsingNlsSort, StringComparison.OrdinalIgnoreCase);
        if (deferredToSession && string.Equals(nlsSort, "BINARY", StringComparison.OrdinalIgnoreCase))
            return null;

        var resolved = deferredToSession ? $" (this session's NLS_SORT is '{nlsSort ?? "(unknown)"}')" : string.Empty;
        return
            $"The Oracle durable-flow table '{tableName}' declares flow_id with the collation '{collation}'{resolved}, which does not " +
            "compare ordinally. Flow ids differing only in case (or accent) would share one primary-key value and match each other's " +
            "rows: the second flow fails to start and a load or lease can reach the other flow's state. " +
            (deferredToSession
                ? "Set NLS_SORT = BINARY for the store's sessions, or recreate "
                : "Recreate ") +
            $"the table (or its flow_id column) with flow_id declared COLLATE BINARY — flow_id is the primary key, so its collation " +
            $"cannot simply be changed in place with ALTER TABLE {tableName} MODIFY.";
    }

    /// <summary>
    /// Resolves what the store's unqualified table name actually reaches — the same path Oracle's
    /// own name resolution takes: an object in CURRENT_SCHEMA, else a private synonym there, else
    /// a PUBLIC synonym, following synonym chains to the base object. USER_* views describe the
    /// CONNECTING user, which is the wrong scope whenever a logon trigger sets CURRENT_SCHEMA or
    /// the table is reached through a synonym: they either go blank (silently skipping every
    /// check) or report the synonym itself as a disqualifying non-TABLE. Returns null when nothing
    /// resolves (table absent) or the chain leaves this database (a DB link, unverifiable here);
    /// throws when the name resolves to a non-TABLE object, or is a synonym for one the user cannot see.
    /// </summary>
    private async Task<(string Owner, string Name)?> ResolveBaseTableAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        string? owner;
        await using (var command = connection.CreateCommand())
        {
            command.CommandText = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual";
            owner = (string?)await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        }

        if (string.IsNullOrEmpty(owner))
            return null;

        var name = CatalogName;
        // Oracle itself raises ORA-01775 on a looping synonym chain; the bound only keeps a
        // broken catalog from spinning this check.
        for (var hop = 0; hop < 10; hop++)
        {
            var objectTypes = new List<string>();
            await using (var command = connection.CreateCommand())
            {
                command.BindByName = true;
                // Only the namespaces that can collide with a table: tables, views, materialized
                // views, synonyms, and sequences share one namespace (indexes and triggers do
                // not). A materialized view registers BOTH a TABLE and a MATERIALIZED VIEW row for
                // its name, so any non-TABLE row disqualifies it.
                command.CommandText =
                    """
                    SELECT OBJECT_TYPE FROM ALL_OBJECTS
                    WHERE OWNER = :owner AND OBJECT_NAME = :object_name
                      AND OBJECT_TYPE IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW', 'SYNONYM', 'SEQUENCE')
                    """;
                command.Parameters.Add(new OracleParameter("owner", owner));
                command.Parameters.Add(new OracleParameter("object_name", name));
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    objectTypes.Add(reader.GetString(0));
            }

            if (objectTypes.Count == 0)
            {
                // What a synonym names is looked for in the schema it names, and nowhere else. ALL_OBJECTS shows only what
                // the user has a right on.
                if (hop > 0)
                {
                    throw new InvalidOperationException(
                        $"The Oracle durable-flow table name '{_options.TableName}' is a synonym that leads to {owner}.{name}, and this user can see no table there: there is none, or the user has no " +
                        $"rights on it. Create the table, or grant the user SELECT, INSERT, UPDATE and DELETE on {owner}.{name}; or point " +
                        $"{nameof(OracleDurableFlowOptions)}.{nameof(OracleDurableFlowOptions.TableName)} at another table.");
                }

                // Nothing in this schema: an unqualified name falls through to a PUBLIC synonym.
                if (await ResolveSynonymAsync(connection, "PUBLIC", name, cancellationToken).ConfigureAwait(false) is not { } publicTarget)
                    return null;

                (owner, name) = publicTarget;
                continue;
            }

            // Synonyms share the object namespace within a schema, so a SYNONYM row is the only
            // row: follow it.
            if (objectTypes.Contains("SYNONYM"))
            {
                if (await ResolveSynonymAsync(connection, owner, name, cancellationToken).ConfigureAwait(false) is not { } target)
                    return null;

                (owner, name) = target;
                continue;
            }

            if (objectTypes.Find(type => !type.Equals("TABLE", StringComparison.OrdinalIgnoreCase)) is { } notATable)
            {
                throw new InvalidOperationException(
                    $"The Oracle durable-flow table name '{_options.TableName}' resolves to a {notATable} ({owner}.{name}), not a table. Reads against " +
                    "it may even work, but this store's MERGE-based create needs a real table with a unique key on flow_id to detect " +
                    "duplicate flows, so writes would fail — or double-run flows — mid-operation instead of at startup. Point " +
                    $"{nameof(OracleDurableFlowOptions)}.{nameof(OracleDurableFlowOptions.TableName)} at a table, or drop the " +
                    $"{notATable} and let the store create the table.");
            }

            return (owner, name);
        }

        throw new InvalidOperationException(
            $"The Oracle durable-flow table name '{_options.TableName}' did not resolve to a base table within 10 synonym hops; " +
            "the synonym chain is looping or degenerate.");
    }

    private static async Task<(string Owner, string Name)?> ResolveSynonymAsync(
        OracleConnection connection,
        string owner,
        string name,
        CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText =
            """
            SELECT TABLE_OWNER, TABLE_NAME, DB_LINK FROM ALL_SYNONYMS
            WHERE OWNER = :owner AND SYNONYM_NAME = :synonym_name
            """;
        command.Parameters.Add(new OracleParameter("owner", owner));
        command.Parameters.Add(new OracleParameter("synonym_name", name));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            return null;

        // A DB-link synonym points outside this database; the local catalog cannot describe it.
        if (!await reader.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false))
            return null;

        if (await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false))
            return null;

        return (reader.GetString(0), reader.GetString(1));
    }

    /// <summary>
    /// Requires ordinal NVARCHAR2 comparison in this session. NLS_COMP=BINARY (Oracle's default)
    /// compares bytes regardless of NLS_SORT; NLS_COMP=LINGUISTIC (or the deprecated ANSI) routes
    /// every comparison through NLS_SORT instead, where anything but BINARY — BINARY_CI,
    /// BINARY_AI, a language sort — folds case or accents. Sessions inherit these from instance
    /// parameters, client NLS configuration, and logon triggers, uniformly for every connection
    /// this store opens — which is what lets one check on one pooled session stand for the rest.
    /// It does NOT cover a per-session <c>ALTER SESSION</c>: ODP.NET hands pooled sessions back
    /// with their altered NLS state intact, so another component sharing this store's connection
    /// string (and therefore its pool) that alters the sessions it opens can later lend this store
    /// a linguistic one, and the check, already passed, is not repeated. Give the store a
    /// connection string no other component alters sessions on (any distinct string gets its own
    /// pool). Internal (not private) so the integration suite can run it against a deliberately
    /// mis-set session without installing a logon trigger.
    /// </summary>
    internal static async Task VerifyComparisonSemanticsAsync(OracleConnection connection, CancellationToken cancellationToken)
    {
        string? comp = null;
        string? sort = null;
        await using (var command = connection.CreateCommand())
        {
            command.CommandText = "SELECT PARAMETER, VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER IN ('NLS_COMP', 'NLS_SORT')";
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (string.Equals(reader.GetString(0), "NLS_COMP", StringComparison.OrdinalIgnoreCase))
                    comp = reader.GetString(1);
                else
                    sort = reader.GetString(1);
            }
        }

        if (DiagnoseComparisonSemantics(comp, sort) is { } linguisticSession)
            throw new InvalidOperationException(linguisticSession);
    }

    /// <summary>
    /// The comparison-semantics decision on its own catalog inputs: the rejection message for a
    /// session whose NLS settings fold flow-id equality, or null for an ordinal one. Folded
    /// equality is the silent kind of wrong — every <c>WHERE flow_id = :flow_id</c> this store
    /// runs matches BOTH casings, so a load returns another flow's state and a lease update fences
    /// the other flow's execution, while the primary-key index (always binary) keeps admitting
    /// both rows. Nothing errors; flows cross-route. A session whose parameters could not be read
    /// is not known to be ordinal, so silence does not pass.
    /// </summary>
    internal static string? DiagnoseComparisonSemantics(string? nlsComp, string? nlsSort)
    {
        static bool IsBinary(string? value) => string.Equals(value, "BINARY", StringComparison.OrdinalIgnoreCase);
        if (IsBinary(nlsComp) || IsBinary(nlsSort))
            return null;

        return
            $"The Oracle durable-flow store's session compares text linguistically (NLS_COMP='{nlsComp ?? "(unknown)"}', " +
            $"NLS_SORT='{nlsSort ?? "(unknown)"}'), so flow ids differing only in case (or accent) match each " +
            "other's rows: a load can return the other flow's state and a lease can fence the other flow's " +
            "execution, while the binary primary-key index still admits both ids. Flow ids are compared " +
            "ordinally by the engine. Restore binary comparison with ALTER SESSION SET NLS_COMP = BINARY (or " +
            "NLS_SORT = BINARY) — typically by removing the logon trigger or client NLS configuration that " +
            "changed them.";
    }

    /// <summary>One column as <c>ALL_TAB_COLS</c> reports it. Internal (with the expected shape
    /// below) so the accept/reject decision table is unit-testable without an Oracle server — the
    /// integration suite proves the same decisions against a real catalog, but only where the
    /// Oracle container runs.</summary>
    internal readonly record struct ActualColumn(
        string DataType,
        bool Nullable,
        long? CharLength,
        long? Precision,
        long? Scale,
        bool HasDefault,
        bool Virtual,
        bool Identity)
    {
        /// <summary>
        /// Whether this store could insert a row without naming this column. True when the column
        /// is nullable, carries a default, is computed by the database, or is an identity.
        /// </summary>
        internal bool IsWritableWithoutValue => Nullable || HasDefault || Virtual || Identity;
    }

    /// <summary>
    /// What this store needs from one column, and the check that says so. Widths and precisions
    /// are MINIMA rather than exact matches: a wider flow_id or a higher-precision timestamp still
    /// satisfies every promise the store makes, and rejecting a more generous schema would be a
    /// false alarm. Too NARROW is not — NVARCHAR2(10) passes a name-only check and then errors on
    /// the first 400-character id the public contract permits.
    /// </summary>
    internal sealed record ExpectedColumn(string Name, string Declaration, string DataType, bool Nullable, long? Minimum = null)
    {
        internal string? Mismatch(ActualColumn actual)
        {
            if (string.Equals(DataType, "TIMESTAMP", StringComparison.Ordinal))
            {
                // ALL_TAB_COLS embeds the fractional precision in the type name ('TIMESTAMP(6)'),
                // so the family is a prefix match. The WITH [LOCAL] TIME ZONE variants are
                // rejected as different types: their values shift with the session time zone, and
                // expiry/lease math must stay on the plain UTC timestamps this store writes.
                if (!actual.DataType.StartsWith("TIMESTAMP", StringComparison.OrdinalIgnoreCase)
                    || actual.DataType.Contains("TIME ZONE", StringComparison.OrdinalIgnoreCase))
                {
                    return $"is a '{actual.DataType}'";
                }
            }
            else if (!string.Equals(actual.DataType, DataType, StringComparison.OrdinalIgnoreCase))
            {
                return $"is a '{actual.DataType}'";
            }

            if (actual.Nullable != Nullable)
                return Nullable ? "is NOT NULL (this store writes NULL to it)" : "is nullable";
            if (Minimum is not { } minimum)
                return null;

            // CHAR_LENGTH for the character columns, DATA_SCALE (fractional-second digits) for the
            // timestamps, DATA_PRECISION for NUMBER: a TIMESTAMP(0) column silently rounds the
            // sub-second lease arithmetic this store runs on SYS_EXTRACT_UTC(SYSTIMESTAMP), which
            // is how two workers end up holding one lease, and a NUMBER(9) revision overflows
            // without a word. An unconstrained NUMBER (null precision) holds 38 digits and passes.
            var actualSize = DataType switch
            {
                "TIMESTAMP" => actual.Scale,
                "NUMBER" => actual.Precision ?? 38,
                _ => actual.CharLength
            };
            return actualSize is { } size && size >= minimum
                ? null
                : $"holds {actualSize?.ToString() ?? "an unknown size"} where at least {minimum} is required";
        }
    }

    /// <summary>
    /// The shape this store reads and writes. flow_id, lease_id, and state_json are the NATIONAL
    /// character types on purpose: NVARCHAR2/NCLOB store the national character set, which is
    /// always Unicode, while VARCHAR2/CLOB inherit the database character set — on a non-AL32UTF8
    /// database a perfectly legal flow id (an emoji, most non-Latin text) mangles or fails on
    /// insert, so those types are rejected rather than trusted. No default expressions are
    /// verified because none are load-bearing: every write names every column except the two lease
    /// fields, whose absence means NULL.
    /// </summary>
    internal static readonly ExpectedColumn[] ExpectedColumns =
    [
        new("flow_id", "NVARCHAR2(400) NOT NULL", "NVARCHAR2", Nullable: false, Minimum: 400),
        new("state_json", "NCLOB NOT NULL", "NCLOB", Nullable: false),
        new("expires_at_utc", "TIMESTAMP(6) NOT NULL", "TIMESTAMP", Nullable: false, Minimum: 6),
        new("updated_at_utc", "TIMESTAMP(6) NOT NULL", "TIMESTAMP", Nullable: false, Minimum: 6),
        new("revision", "NUMBER(19) DEFAULT 0 NOT NULL", "NUMBER", Nullable: false, Minimum: 19),
        new("lease_id", "NVARCHAR2(64) NULL", "NVARCHAR2", Nullable: true, Minimum: 64),
        new("lease_expires_at_utc", "TIMESTAMP(6) NULL", "TIMESTAMP", Nullable: true, Minimum: 6)
    ];

    /// <summary>
    /// Requires a unique key on the WHOLE of flow_id and nothing else. The PRIMARY KEY this
    /// store's DDL declares is the usual shape, but any enabled single-column UNIQUE constraint —
    /// or a bare unique INDEX, which raises ORA-00001 without a constraint row — serves the
    /// MERGE's duplicate detection, so all of them are accepted. A COMPOSITE key is not: it
    /// permits two rows with one flow_id. A DISABLED constraint is not either: it sits in the
    /// catalog and enforces nothing. (Deferrable constraints use a NONUNIQUE index, which is why
    /// the constraint and index arms are both asked.)
    /// </summary>
    private async Task VerifyFlowIdIsUniqueAsync(OracleConnection connection, string owner, string tableName, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText =
            """
            SELECT 1 FROM dual
            WHERE EXISTS (
                SELECT 1 FROM ALL_CONSTRAINTS c
                WHERE c.OWNER = :owner AND c.TABLE_NAME = :table_name AND c.CONSTRAINT_TYPE IN ('P', 'U') AND c.STATUS = 'ENABLED'
                  AND EXISTS (SELECT 1 FROM ALL_CONS_COLUMNS k
                              WHERE k.OWNER = c.OWNER AND k.CONSTRAINT_NAME = c.CONSTRAINT_NAME AND k.COLUMN_NAME = 'FLOW_ID')
                  AND NOT EXISTS (SELECT 1 FROM ALL_CONS_COLUMNS o
                                  WHERE o.OWNER = c.OWNER AND o.CONSTRAINT_NAME = c.CONSTRAINT_NAME AND o.COLUMN_NAME <> 'FLOW_ID'))
               OR EXISTS (
                SELECT 1 FROM ALL_INDEXES i
                WHERE i.TABLE_OWNER = :owner AND i.TABLE_NAME = :table_name AND i.UNIQUENESS = 'UNIQUE'
                  AND EXISTS (SELECT 1 FROM ALL_IND_COLUMNS k
                              WHERE k.INDEX_OWNER = i.OWNER AND k.INDEX_NAME = i.INDEX_NAME AND k.COLUMN_NAME = 'FLOW_ID')
                  AND NOT EXISTS (SELECT 1 FROM ALL_IND_COLUMNS o
                                  WHERE o.INDEX_OWNER = i.OWNER AND o.INDEX_NAME = i.INDEX_NAME AND o.COLUMN_NAME <> 'FLOW_ID'))
            """;
        command.Parameters.Add(new OracleParameter("owner", owner));
        command.Parameters.Add(new OracleParameter("table_name", tableName));

        if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
            return;

        throw new InvalidOperationException(
            $"The Oracle durable-flow table '{_options.TableName}' has no enabled unique key on the whole of flow_id. Starting a " +
            "flow is an insert-if-absent, and this store's MERGE learns that a ledger already exists from the duplicate-key error " +
            "ORA-00001 when two starts race. Without such a key nothing reports the duplicate, so two concurrent starts of one " +
            $"flow id both insert and the flow runs twice. Fix it with ALTER TABLE {_options.TableName} ADD PRIMARY KEY (flow_id); " +
            "(tables this build creates declare it automatically).");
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
        // database considers expired, and renew/extend stays relative to the server's UTC time,
        // so worker clock skew can never make two nodes hold the same lease.
        return await ChangeRowAsync(
            acquire ? "lease acquire" : "lease renewal",
            $"UPDATE {Table} SET lease_id = :lease_id, lease_expires_at_utc = {AddMilliseconds(":lease_ms")}",
            $"flow_id = :flow_id AND expires_at_utc > {UtcNowSql} AND " +
                (acquire
                    ? $"(lease_id IS NULL OR lease_expires_at_utc <= {UtcNowSql} OR lease_id = :lease_id)"
                    : $"lease_id = :lease_id AND lease_expires_at_utc > {UtcNowSql}"),
            () =>
            [
                NationalId("flow_id", flowId),
                NationalId("lease_id", leaseId),
                new OracleParameter("lease_ms", DurableFlowStoreShared.ServerClockTtlMilliseconds(leaseDuration))
            ],
            cancellationToken,
            acquire ? null : RenewalLimitOf(leaseDuration)).ConfigureAwait(false);
    }

    /// <summary>
    /// How long one attempt to renew a lease of <paramref name="leaseDuration"/> may take, in seconds, its connection
    /// and its wait for the row included: a third of the lease. A renewal starts with two thirds left, and on a
    /// connection that a firewall has forgotten it gets no answer at all. The limits of an ordinary operation add up to
    /// more than most leases have left then, so one such connection would cost a healthy run its lease.
    /// </summary>
    internal static int RenewalLimitOf(TimeSpan leaseDuration)
        => (int)Math.Clamp(leaseDuration.TotalSeconds / 3, ShortestRenewalSeconds, LongestTimeoutSeconds);

    /// <summary>
    /// Changes the row that <paramref name="where"/> matches, if there is one (see <see cref="RowChangeSql"/>), and says
    /// whether there was. Within <paramref name="limitSeconds"/> altogether, where that is less than an ordinary
    /// operation may take. The parameters are made anew for each attempt: ODP.NET lets one belong to a single command.
    /// </summary>
    private Task<bool> ChangeRowAsync(string what, string change, string where, Func<OracleParameter[]> parameters, CancellationToken cancellationToken, int? limitSeconds = null)
    {
        var commandTimeout = Math.Min(CommandTimeoutSeconds, limitSeconds ?? int.MaxValue);
        return RunAsync(
            what,
            commandTimeout,
            async (connection, token) =>
            {
                var changed = await ExecuteBlockAsync(connection, RowChangeSql(Table, change, where, commandTimeout), parameters(), token).ConfigureAwait(false);
                return changed == NoneOnAStandby ? throw _formerPrimary.Refuse($"The {what} of a durable flow") : changed > 0;
            },
            cancellationToken,
            limitSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null);
    }

    /// <summary>What <see cref="RowChangeSql"/> reports where a standby had no matching row: that is no "no" (see <see cref="OracleFormerPrimary"/>).</summary>
    private const int NoneOnAStandby = -1;

    /// <summary>Runs a PL/SQL block that reports in <c>:changed</c> how many rows it changed.</summary>
    private static async Task<int> ExecuteBlockAsync(OracleConnection connection, string block, OracleParameter[] parameters, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.BindByName = true;
        command.CommandText = block;
        foreach (var parameter in parameters)
            command.Parameters.Add(parameter);
        var changed = new OracleParameter("changed", OracleDbType.Int32, ParameterDirection.Output);
        command.Parameters.Add(changed);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        // An ODP.NET number, whichever type the driver chose for it.
        return Convert.ToInt32(changed.Value.ToString(), CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// One row's change, behind a wait for its lock that the SERVER ends (ORA-30006), a little before the
    /// command's own limit.
    /// <para>
    /// Oracle waits for a locked row without a limit and leaves the queue only when the client asks it to,
    /// and that request may not arrive (see <see cref="RunAsync{T}"/>). A statement left in the queue is still
    /// applied when the lock goes, whenever that is: a checkpoint that marks a step as waiting would then turn
    /// up after its execution had been given up, before the step's request was sent, and the next execution
    /// would wait the whole step timeout for an answer nobody was asked for. Each wait would also keep a
    /// connection. Ended by the server nothing is applied, and the connection is free again.
    /// </para>
    /// <para>
    /// The lock is asked for under the same condition the change has, so a row that does not match is neither
    /// waited for nor locked. In a block it is one call to the server instead of three, and no lock is held
    /// between calls, where a worker that dies would leave it behind. Every way out ends the transaction. The
    /// commit is spelled out because Oracle answers a plain statement when its commit is on disk, but by
    /// default does not wait for that with a commit in PL/SQL.
    /// </para>
    /// </summary>
    internal static string RowChangeSql(string table, string change, string where, int commandTimeout)
        => $"""
            DECLARE
                row_found PLS_INTEGER;
            BEGIN
                :changed := 0;
                SELECT 1 INTO row_found FROM {table} WHERE {where} FOR UPDATE WAIT {Math.Max(1, commandTimeout - LockWaitMarginSeconds)};
                {change} WHERE {where};
                :changed := SQL%ROWCOUNT;
                COMMIT WRITE IMMEDIATE WAIT;
            EXCEPTION
                WHEN NO_DATA_FOUND THEN ROLLBACK;
                    IF {OracleFormerPrimary.IsStandbySql} THEN :changed := -1; END IF;
                WHEN OTHERS THEN ROLLBACK; RAISE;
            END;
            """;

    /// <summary>
    /// Runs one operation, its connection included, within a limit that holds on this side too (see
    /// <see cref="LimitOf"/>).
    /// <para>
    /// The driver's own limit is not enough. When a command's time is up ODP.NET asks the server to stop,
    /// with TCP's out-of-band signal, and then goes on waiting for the server's word. A port forwarder, a
    /// proxy or a firewall on the way may drop that signal, and a server that is gone does not answer it:
    /// the command, and the worker behind it, would then wait for as long as the connection lives.
    /// </para>
    /// <para>
    /// Oracle's level is READ COMMITTED unless a session is told otherwise, by a logon trigger or by somebody who shares the
    /// pool. At SERIALIZABLE a change that meets another of the same row is refused (ORA-08177) instead of waiting for it;
    /// nothing of it was applied, so it is run again (see <see cref="DurableFlowStoreShared.RepeatRolledBackAsync{T}"/>).
    /// </para>
    /// </summary>
    /// <param name="what">The operation, as the end of the sentence "The Oracle durable-flow store's …".</param>
    /// <param name="commandTimeout">The limit of its commands together, in seconds. Each of them has it too, unless the application has set one.</param>
    /// <param name="operation">The work. It may still be running when this method has given up, so it must own what it uses.</param>
    /// <param name="cancellationToken">The caller's token.</param>
    /// <param name="limit">The limit of one attempt at the whole operation, where <see cref="LimitOf"/> is more than its caller can wait.</param>
    private Task<T> RunAsync<T>(
        string what,
        int commandTimeout,
        Func<OracleConnection, CancellationToken, Task<T>> operation,
        CancellationToken cancellationToken,
        TimeSpan? limit = null)
        => DurableFlowStoreShared.RepeatRolledBackAsync(
            token => RunOnceAsync(what, commandTimeout, operation, limit, token),
            static failure => failure is OracleException { Number: CannotSerialize },
            cancellationToken);

    private async Task<T> RunOnceAsync<T>(
        string what,
        int commandTimeout,
        Func<OracleConnection, CancellationToken, Task<T>> operation,
        TimeSpan? limit,
        CancellationToken cancellationToken)
    {
        try
        {
            return await RunOnOwnConnectionAsync(
                token => OpenConnectionAsync(commandTimeout, token),
                operation,
                OperationLimit ?? limit ?? LimitOf(commandTimeout),
                CancellationGrace,
                $"The Oracle durable-flow store's {what}",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (_formerPrimary.LeaveOn(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// How long an operation may take whose commands have <paramref name="commandTimeout"/> seconds: that, the
    /// time the connection string allows for a pooled connection, and <see cref="ClientGraceSeconds"/>. Any
    /// less, and a host that is only busy would be cut off before the driver has answered by itself.
    /// </summary>
    internal TimeSpan LimitOf(int commandTimeout)
    {
        if (_connectionTimeoutSeconds < 0)
            _connectionTimeoutSeconds = new OracleConnectionStringBuilder(_options.ConnectionString).ConnectionTimeout;
        return TimeSpan.FromSeconds(TimeoutOf(_connectionTimeoutSeconds, ifNone: LongestTimeoutSeconds) + commandTimeout + ClientGraceSeconds);
    }

    /// <summary>
    /// A limit the application has set, in seconds, or <paramref name="ifNone"/> where it is 0, the driver's
    /// word for none. At most a day: a number that is meant to say "for ever" is more than a timer takes.
    /// </summary>
    internal static int TimeoutOf(int configured, int ifNone) => configured > 0 ? Math.Min(configured, LongestTimeoutSeconds) : ifNone;

    /// <summary>Replaces the limit <see cref="RunAsync{T}"/> puts on every operation (test seam).</summary>
    internal TimeSpan? OperationLimit { get; init; }

    /// <summary>
    /// Opens a connection, runs <paramref name="operation"/> on it and gives the connection back, within
    /// <paramref name="limit"/>. An operation that outlasts it is left behind WITH its connection, which goes
    /// back to the pool only when the driver is really done with it.
    /// <para>
    /// A cancelled one is told to stop at once, but gets <paramref name="grace"/> to say how it ended. What the
    /// engine does after a checkpoint it cancelled depends on whether the checkpoint was written, and it reads
    /// the ledger to find out: a command still on its way at that moment would be missed. The thread that
    /// cancels does not wait for the driver, which may take as long as a dead connection to pass the word on.
    /// </para>
    /// </summary>
    internal static async Task<T> RunOnOwnConnectionAsync<TConnection, T>(
        Func<CancellationToken, Task<TConnection>> open,
        Func<TConnection, CancellationToken, Task<T>> operation,
        TimeSpan limit,
        TimeSpan grace,
        string what,
        CancellationToken cancellationToken)
        where TConnection : DbConnection
    {
        cancellationToken.ThrowIfCancellationRequested();
        using var leave = new CancellationTokenSource();
        using var stop = new CancellationTokenSource();
        using var cancelled = cancellationToken.Register(() =>
        {
            leave.CancelAfter(grace);
            _ = StopAsync();
        });
        try
        {
            // On a thread of its own: some of the driver's network calls are synchronous (a ledger that does not
            // fit into a PL/SQL string becomes a temporary LOB while the statement is prepared), and made on the
            // caller's thread such a call would come before the limit has begun.
            return await BoundedCall.RunAsync(
                lapsed => Task.Run(
                    async () =>
                    {
                        using var end = CancellationTokenSource.CreateLinkedTokenSource(lapsed, stop.Token);
                        await using var connection = await open(end.Token).ConfigureAwait(false);
                        // The driver may ignore the token: a connection that comes too late starts nothing.
                        end.Token.ThrowIfCancellationRequested();
                        return await operation(connection, end.Token).ConfigureAwait(false);
                    },
                    CancellationToken.None),
                limit,
                what,
                leave.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested && ex.CancellationToken != cancellationToken)
        {
            // Under the caller's own token, whichever of the ones above ended it.
            throw new OperationCanceledException(ex.Message, ex, cancellationToken);
        }

        async Task StopAsync()
        {
            try
            {
                await stop.CancelAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // A callback of the driver's threw. How the command ends is reported by the command.
            }
        }
    }

    private async Task<OracleConnection> OpenConnectionAsync(int commandTimeout, CancellationToken cancellationToken)
    {
        var connection = await DurableFlowStoreShared.OpenConnectionAsync<OracleConnection>(_options.ConnectionString, cancellationToken).ConfigureAwait(false);
        LimitCommands(connection, commandTimeout);
        return connection;
    }

    /// <summary>The limit of a command that does the work of a run, in seconds: the application's own, or the default.</summary>
    private static int CommandTimeoutSeconds => TimeoutOf(OracleConfiguration.CommandTimeout, DefaultCommandTimeoutSeconds);

    /// <summary>
    /// Gives the connection's commands a time limit, by default the 30 seconds the other database clients
    /// have. ODP.NET's default is none: a checkpoint or a wake-up behind a row lock (an edit somebody left
    /// uncommitted) would hold its worker slot until the lock is released, with no error to alert on. A
    /// limit the application has set, through <c>OracleConfiguration.CommandTimeout</c>, stays as it is.
    /// </summary>
    internal static void LimitCommands(OracleConnection connection, int commandTimeout)
    {
        if (connection.CommandTimeout == 0)
            connection.CommandTimeout = commandTimeout;
    }

    private string Table => _options.TableName;
    private string IndexName => DurableFlowStoreShared.DerivedName(_options.TableName, "_EXPIRES_IDX", 128);

    /// <summary>
    /// The name the data dictionary stores. This store interpolates <see cref="Table"/> unquoted,
    /// which Oracle resolves to the upper-cased catalog entry; the validated identifier alphabet
    /// (ASCII letters, digits, underscore) makes the invariant upper-casing exact, so catalog
    /// lookups on this name describe precisely the object the store's SQL touches.
    /// </summary>
    private string CatalogName => _options.TableName.ToUpperInvariant();
}
}
