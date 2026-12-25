using AsyncResponse;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.Internal;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the MongoDB durable-flow state store.</summary>
    public static class MongoDurableFlowServiceCollectionExtensions
    {
        /// <summary>
        /// Stores durable-flow state in MongoDB. Hosts may either register an
        /// <see cref="IMongoDatabase"/> singleton or set connection options here.
        /// </summary>
        public static AsyncResponseRegistrationBuilder WithMongoDbDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<MongoDbDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: index provisioning is cached per store instance, and the
            // executor resolves the store from a fresh scope per flow execution. Host-registered
            // IMongoDatabase / IMongoClient services are reused when present; otherwise the store
            // creates and owns a client from the options. Nothing is registered as a bare
            // IMongoClient/IMongoDatabase service, so unrelated resolutions of those types are
            // never answered — or broken — by this package.
            builder.Services.TryAddSingleton<IMongoNamespaceRegistry, MongoNamespaceRegistry>();
            builder.Services.TryAddSingleton(provider =>
            {
                var options = provider.GetRequiredService<IOptions<MongoDbDurableFlowOptions>>();
                var logger = provider.GetService<ILogger<MongoDbFlowStateStore>>();

                var database = provider.GetService<IMongoDatabase>();
                if (database is not null)
                {
                    WarnOfUnusedOptions(logger, options.Value, nameof(IMongoDatabase), database.DatabaseNamespace.DatabaseName);
                    return new MongoDbFlowStateStore(database, options, ownedClient: null, provider.GetRequiredService<IMongoNamespaceRegistry>(), logger);
                }

                if (string.IsNullOrWhiteSpace(options.Value.DatabaseName))
                    throw new InvalidOperationException($"{nameof(MongoDbDurableFlowOptions)}.{nameof(MongoDbDurableFlowOptions.DatabaseName)} must be configured when no IMongoDatabase is registered.");

                var sharedClient = provider.GetService<IMongoClient>();
                if (sharedClient is not null)
                {
                    WarnOfUnusedOptions(logger, options.Value, nameof(IMongoClient), options.Value.DatabaseName);
                    return new MongoDbFlowStateStore(sharedClient.GetDatabase(options.Value.DatabaseName), options, ownedClient: null, provider.GetRequiredService<IMongoNamespaceRegistry>(), logger);
                }

                if (string.IsNullOrWhiteSpace(options.Value.ConnectionString))
                    throw new InvalidOperationException($"{nameof(MongoDbDurableFlowOptions)}.{nameof(MongoDbDurableFlowOptions.ConnectionString)} must be configured when no IMongoDatabase or IMongoClient is registered.");

                var ownedClient = new MongoClient(options.Value.ConnectionString);
                return new MongoDbFlowStateStore(ownedClient.GetDatabase(options.Value.DatabaseName), options, ownedClient, provider.GetRequiredService<IMongoNamespaceRegistry>(), logger);
            });
            return builder.WithDurableFlows<MongoDbFlowStateStore, MongoDbDurableFlowOptions>(configure);
        }

        private static void WarnOfUnusedOptions(ILogger? logger, MongoDbDurableFlowOptions options, string service, string? databaseName)
        {
            if (!string.IsNullOrWhiteSpace(options.ConnectionString))
                DurableFlowStoreShared.WarnOptionIgnored(logger, $"{nameof(MongoDbDurableFlowOptions)}.{nameof(options.ConnectionString)}", service);
            if (!string.IsNullOrWhiteSpace(options.DatabaseName) && !string.Equals(options.DatabaseName, databaseName, StringComparison.Ordinal))
                DurableFlowStoreShared.WarnOptionIgnored(logger, $"{nameof(MongoDbDurableFlowOptions)}.{nameof(options.DatabaseName)}", service);
        }
    }
}

namespace AsyncResponse.DurableFlows.MongoDB
{
/// <summary>Options for the MongoDB durable-flow state store.</summary>
public sealed class MongoDbDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>Optional MongoDB connection string used when no <see cref="IMongoDatabase"/> is registered.</summary>
    public string? ConnectionString { get; set; }

    /// <summary>Optional database name used when no <see cref="IMongoDatabase"/> is registered.</summary>
    public string? DatabaseName { get; set; }

    /// <summary>Collection storing one durable-flow ledger document per flow id.</summary>
    public string CollectionName { get; set; } = "asyncresponse_flow_state";

    /// <summary>Creates the expiry index on first use.</summary>
    public bool AutoCreateIndexes { get; set; } = true;

    /// <summary>
    /// Claims the ledger collection in the persisted cross-component ownership ledger
    /// (<c>asyncresponse_ownership</c>) at first use, so another AsyncResponse component — in
    /// this or any other process — misconfigured onto the same collection is refused instead
    /// of silently corrupting data (a flow store on the channel's derived counters collection
    /// would let this store's TTL index delete the ack counter). The host start already fails on a
    /// collection another component has claimed. Independent of
    /// <see cref="AutoCreateIndexes"/>. Disable only for least-privilege deployments that cannot
    /// write the ledger collection. Default: <c>true</c>.
    /// </summary>
    public bool UseOwnershipLedger { get; set; } = true;

    /// <summary>
    /// Maximum serialized flow-state size in bytes accepted by writes; oversized ledgers fail fast
    /// with an actionable error, before they are sent. Default: 15 MB (headroom under MongoDB's 16 MB
    /// document cap for the sibling fields); <c>null</c> leaves the limit to the driver and the server,
    /// whose refusal is reported as the same <see cref="FlowStateTooLargeException"/>. At most 16 MB
    /// (16,777,216).
    /// </summary>
    public long? MaxStateBytes { get; set; } = 15_000_000;

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(CollectionName))
            throw new InvalidOperationException($"{nameof(MongoDbDurableFlowOptions)}.{nameof(CollectionName)} must be configured.");
        if (CollectionName.Contains('$') || CollectionName.Contains('\0')
            || CollectionName.StartsWith("system.", StringComparison.Ordinal) || CollectionName.Contains(".system.", StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"{nameof(MongoDbDurableFlowOptions)}.{nameof(CollectionName)} '{CollectionName}' must be a valid MongoDB collection name (no '$' or NUL characters, not in or containing the reserved system namespace).");
        if (string.Equals(CollectionName, MongoOwnershipLedger.CollectionName, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"{nameof(MongoDbDurableFlowOptions)}.{nameof(CollectionName)} '{CollectionName}' is reserved for the cross-component ownership ledger.");
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(MongoDbDurableFlowOptions), MongoDbFlowStateStore.MaxDocumentBytes, "MongoDB takes in a document");
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(MongoDbDurableFlowOptions));
    }
}

/// <summary>MongoDB implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class MongoDbFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults, IDisposable
{
    private readonly IMongoDatabase _database;
    private readonly IMongoCollection<MongoFlowStateDocument> _collection;
    private readonly IMongoCollection<MongoFlowStateDocument> _currentCollection;
    private readonly MongoDbDurableFlowOptions _options;
    private readonly FirstUseGate _firstUse = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly IMongoClient? _ownedClient;
    private readonly TimeSpan _replicationWait;
    private volatile bool _created;

    // The index work of the first use. It belongs to the store, not to the operation that came first, and
    // goes on when that one leaves (see BuildTtlIndexAsync). Touched under the first-use gate only.
    private Task? _indexWork;
    private volatile bool _linearizableUnsupported;
    private int _linearizableFallbackReported;
    private readonly ILogger<MongoDbFlowStateStore>? _logger;

    /// <summary>The server's limit for a document.</summary>
    internal const long MaxDocumentBytes = 16 * 1024 * 1024;

    /// <summary>The clock of the time limits on the driver's calls (test seam). Expiry and leases run on the server's.</summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    /// <summary>
    /// The time limit of a call: what the relational stores get from their drivers. This driver waits for a
    /// reply without one unless the application configures it (<c>socketTimeoutMS</c>), and on a connection
    /// that ended without a word, as behind a firewall that forgot it, that is until the operating system
    /// gives up, about 15 minutes on Linux. A checkpoint would keep its worker and a <c>StartAsync</c> its
    /// caller for as long, and a renewal would outlast the lease it is for.
    /// <para>
    /// The driver drops the connection of a call that is given up, so the next one is not handed the dead one.
    /// Whether a write that is given up takes effect is unknown, and it may still do so a little later: the
    /// revision and the lease it names keep it from changing the ledger of another execution.
    /// </para>
    /// Settable only so a test against a real server can shorten it.
    /// </summary>
    internal TimeSpan CommandTimeLimit { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The limit of a write. The server may answer one only when its replication wait has lapsed, and that
    /// answer says that the write is done, so no limit comes before it.
    /// </summary>
    private TimeSpan WriteTimeLimit => CommandTimeLimit + _replicationWait;

    /// <summary>
    /// DI construction path: also claims the collection in the container's cross-component
    /// ownership ledger — a flow store configured onto the channel's derived counters collection
    /// would let the flow TTL index silently delete the ack-sequence counter.
    /// </summary>
    internal MongoDbFlowStateStore(
        IMongoDatabase database,
        IOptions<MongoDbDurableFlowOptions> options,
        IMongoClient? ownedClient,
        IMongoNamespaceRegistry? namespaceRegistry,
        ILogger<MongoDbFlowStateStore>? logger = null)
        : this(database, options, ownedClient)
    {
        _logger = logger;
        namespaceRegistry?.Claim(
            MongoNamespaceRegistry.ClusterKey(database),
            database.DatabaseNamespace.DatabaseName,
            ComponentName,
            [(_options.CollectionName, nameof(_options.CollectionName))]);
    }

    /// <summary>This store's name in the ownership claims, in the container and in the database.</summary>
    private const string ComponentName = "MongoDB durable-flow store";

    public MongoDbFlowStateStore(
        IMongoDatabase database,
        IOptions<MongoDbDurableFlowOptions> options,
        IMongoClient? ownedClient = null)
    {
        _options = options.Value;
        _options.Validate();
        _database = database;

        // The namespace BYTE limit can only be checked here, where the actual database name is
        // first known; a near-limit configuration otherwise passes every static check and fails
        // at the first server operation.
        MongoNamespaceRegistry.ValidateEffectiveNamespace(database, _options.CollectionName, nameof(_options.CollectionName));

        // Primary reads, whatever read preference the host-supplied database carries: a
        // secondaryPreferred connection string would route every ledger load to a lagging
        // secondary, where a stale revision replays an already-checkpointed step and a
        // not-yet-replicated ledger reads as null — the one answer callers ACK a wake-up on
        // (LoadAsync's contract, and the reason the DynamoDB sibling pins ConsistentRead).
        // It also keeps reads on the same authority whose $$NOW the filters evaluate against
        // (see ReadServerNowAsync).
        //
        // Majority writes, whatever write concern the host-supplied database carries: under an
        // inherited w=1 (a connection-string default, or any pre-5.0 deployment) the primary
        // acknowledges a checkpoint, lease, or create before a single secondary has it, and a
        // failover rolls it back — the lease a worker is executing under, or the step result it
        // just recorded, silently disappears and the step's side effect runs again. The read
        // concern stays inherited on purpose: primary reads already see every write this store
        // had acknowledged (read-your-writes needs nothing more), and a majority snapshot could
        // only hide a competitor's newer write, which the revision/lease filters reject anyway —
        // except on the no-write paths and wherever a load would answer "absent", which read
        // linearizably (see LoadCurrentAsync and LoadCoreAsync).
        // Majority with a bound (see MongoWriteConcerns): without one every checkpoint would wait for
        // ever on a primary-secondary-arbiter set whose secondary is down. What the application
        // configured itself, wtimeoutMS and journal, stays.
        var writeConcern = MongoWriteConcerns.BoundedMajority(database);
        _replicationWait = writeConcern.WTimeout.GetValueOrDefault();
        _collection = database.GetCollection<MongoFlowStateDocument>(_options.CollectionName)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(writeConcern);
        _currentCollection = _collection.WithReadConcern(ReadConcern.Linearizable);
        _ownedClient = ownedClient;
        _lifetimeToken = _lifetime.Token;
    }

    /// <summary>
    /// Runs one call of the driver under <paramref name="limit"/>. When that lapses, the error also says what
    /// the driver knows of the servers: for a deployment that cannot be reached the driver reports it itself,
    /// but not before its own server selection timeout, 30 s by default.
    /// </summary>
    private async Task<T> CallAsync<T>(Func<CancellationToken, Task<T>> call, TimeSpan limit, string what, CancellationToken cancellationToken)
    {
        try
        {
            return await BoundedCall.RunAsync(call, limit, what, cancellationToken, Clock).ConfigureAwait(false);
        }
        catch (TimeoutException ex) when (ex.InnerException is TimeoutException && _database.Client?.Cluster?.Description is { } servers)
        {
            throw new TimeoutException($"{ex.Message} The driver's view of the servers is {servers}.", ex.InnerException);
        }
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadCoreAsync(flowId, current: false, cancellationToken);

    /// <inheritdoc />
    /// <remarks>
    /// A primary read is current except while a partitioned primary has not yet noticed it was
    /// deposed (up to about <c>electionTimeoutMillis</c>): it still serves reads, and a process
    /// that can reach only it misses a majority-acknowledged write the new primary took — a
    /// breadcrumb a recovered response matches, a status an operator set back to Running. That
    /// answer is dropped with no fence behind it, so this reads with <c>linearizable</c> read
    /// concern, which a deposed primary cannot satisfy ("majority" would not help: its majority
    /// snapshot is just as stale). A linearizable read waits for a majority to confirm the
    /// primary, so it carries the same bound as the store's writes
    /// (<see cref="MongoWriteConcerns.DefaultMajorityTimeout"/>, as <c>maxTimeMS</c>) and fails
    /// rather than blocking while the set is degraded. A standalone server, which has no second
    /// primary to be stale against, rejects the read concern (<c>NotAReplicaSet</c>), and so does a
    /// Mongo-compatible service without linearizable reads (see <see cref="RejectsLinearizableReads"/>);
    /// the store then uses the plain read from that point on. <see cref="LoadAsync"/> reads plainly and
    /// confirms only absence this way (a document the plain read finds is fenced downstream).
    /// </remarks>
    public Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadCoreAsync(flowId, current: true, cancellationToken);

    private async Task<FlowState?> LoadCoreAsync(string flowId, bool current, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // Expiry is evaluated against the server clock ($$NOW) — the same authority the TTL
        // monitor reaps with — so app clock skew can never resurrect an expired ledger or hide a
        // live one. All lease fencing below uses the same authority.
        var document = current
            ? await FindLinearizableAsync(flowId, cancellationToken).ConfigureAwait(false)
            : await FindPlainlyAsync(flowId, cancellationToken).ConfigureAwait(false);

        // Callers acknowledge a wake-up on null, so "absent" must not come from a plain read
        // alone. A primary that a partition has deposed without its noticing still answers plain
        // reads, and misses a ledger the new primary created or extended: the recovery callback
        // would then return "no state found", the dispatcher would delete its registration, and
        // the only copy of the response would be gone with the run still Running. Absence (and
        // expiry, which the live filter folds into it) is confirmed by the same bounded
        // linearizable read LoadCurrentAsync uses, and a set that cannot confirm fails the load
        // rather than answering null. A load that finds a document costs nothing extra — like the
        // Cosmos store, which asks its write path before reporting absence.
        if (document is null && !current && !_linearizableUnsupported)
            document = await FindLinearizableAsync(flowId, cancellationToken).ConfigureAwait(false);

        if (document is null)
        {
            // A document whose expiry is missing or not a BSON date also misses the live filter —
            // by BSON type order a string, a number or a missing field compares below any date —
            // and the TTL monitor never reaps it, so "absent" would acknowledge the only wake-up
            // of a ledger that sits in the collection forever. Only a well-formed, elapsed expiry
            // reads as absent (DynamoDB refuses the same shape). One id-only probe, on this path only.
            // Neither the reaper nor a create (BuildExpiredReplaceFilter) ever removes such a
            // document, so the id stays blocked until an operator does: the reason carries the cleanup.
            var malformed = await CallAsync(
                token => _collection.CountDocumentsAsync(BuildMalformedExpiryFilter(flowId), new CountOptions { Limit = 1 }, token),
                CommandTimeLimit,
                LoadCall,
                cancellationToken).ConfigureAwait(false);
            if (malformed > 0)
                throw new FlowStateUnreadableException(flowId, MalformedExpiryReason(_options.CollectionName));

            return null;
        }

        // BuildLiveFilter already excluded expired documents server-side, so reaching here with a
        // document means the ledger is present and live. A missing required field is therefore an
        // unreadable ledger, not an absent one: null for it would acknowledge the only wake-up of
        // a run still sitting in the collection.
        if (document.Revision is not { } revision)
            throw new FlowStateUnreadableException(flowId, "its stored document has no revision");

        if (string.IsNullOrEmpty(document.StateJson))
            throw new FlowStateUnreadableException(flowId, "its stored document has no state JSON");

        return DurableFlowStoreShared.ReadState(flowId, document.StateJson, revision);
    }

    private const string LoadCall = "The MongoDB durable-flow store's load of a ledger";

    /// <summary>The live-filter read with the read concern the application configured.</summary>
    private async Task<MongoFlowStateDocument?> FindPlainlyAsync(string flowId, CancellationToken cancellationToken)
        => await CallAsync(
            token => _collection.Find(BuildLiveFilter(flowId)).FirstOrDefaultAsync(token),
            CommandTimeLimit,
            LoadCall,
            cancellationToken).ConfigureAwait(false);

    /// <summary>The live-filter read of <see cref="LoadCurrentAsync"/> (see its remarks).</summary>
    private async Task<MongoFlowStateDocument?> FindLinearizableAsync(string flowId, CancellationToken cancellationToken)
    {
        if (!_linearizableUnsupported)
        {
            try
            {
                return await CallAsync(
                    token => _currentCollection
                        .Find(BuildLiveFilter(flowId), new FindOptions { MaxTime = MongoWriteConcerns.DefaultMajorityTimeout })
                        .FirstOrDefaultAsync(token),
                    CommandTimeLimit,
                    LoadCall,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (MongoCommandException ex) when (RejectsLinearizableReads(ex))
            {
                _linearizableUnsupported = true;
                ReportLinearizableFallback(ex);
            }
        }

        return await FindPlainlyAsync(flowId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The server's rejection of a replica-set-only read concern on a standalone node.</summary>
    private const int NotAReplicaSet = 123;

    /// <summary>
    /// Says once that the store stopped reading linearizably — a process-wide, permanent downgrade
    /// of the absence and no-write checks, which an operator should see. Informational on a
    /// standalone (no second primary to be stale against), a warning anywhere else.
    /// </summary>
    private void ReportLinearizableFallback(MongoCommandException exception)
    {
        if (_logger is null || Interlocked.Exchange(ref _linearizableFallbackReported, 1) != 0)
            return;

        _logger.Log(
            exception.Code == NotAReplicaSet ? LogLevel.Information : LogLevel.Warning,
            "MongoDB flow store collection {Collection}: the server refused the linearizable read concern (code {Code}); ledger loads that would report a run absent, and the engine's no-write checks, use plain primary reads from now on. Expected on a standalone server or a Mongo-compatible service without linearizable reads; on a replica set it means a deposed primary's stale answer is no longer caught.",
            _options.CollectionName,
            exception.Code);
    }

    /// <summary>
    /// Whether the server refused the <c>linearizable</c> read concern ITSELF — a fixed answer about
    /// what it supports, which the store may remember and read plainly from then on: a standalone
    /// (<c>NotAReplicaSet</c>), or a Mongo-compatible service without linearizable reads. Every load that
    /// finds no ledger confirms the absence this way, so each of them would fail there otherwise, a child
    /// flow's first start included. A replica set's transient answers are never taken
    /// for it: a step-down or recovering node, an exceeded time limit, majority reads not available
    /// yet, a network error — those mean "cannot confirm now" and fail the load.
    /// </summary>
    internal static bool RejectsLinearizableReads(MongoCommandException exception)
    {
        if (exception is MongoNotPrimaryException or MongoNodeIsRecoveringException)
            return false;

        return exception.Code switch
        {
            NotAReplicaSet or InvalidOptions or CommandNotSupported or NotImplemented => true,
            MaxTimeMsExpired or ExceededTimeLimit or ReadConcernMajorityNotAvailableYet or LinearizableReadConcernError
                or HostUnreachable or HostNotFound or NetworkTimeout or SocketException => false,
            // Any other code only when the server says the linearizable level is UNSUPPORTED (a
            // service's own answer, e.g. BadValue "unsupported read concern level: linearizable").
            // Merely mentioning the level is not enough: MongoDB's own "failed to confirm that read
            // was linearizable" is a replica set that cannot confirm right now, and remembering it
            // as a refusal would switch the check off for the life of the process.
            _ => SaysLinearizableIsUnsupported(exception.ErrorMessage)
        };
    }

    private static bool SaysLinearizableIsUnsupported(string? message)
        => message is not null
           && message.Contains("linearizable", StringComparison.OrdinalIgnoreCase)
           && (message.Contains("not supported", StringComparison.OrdinalIgnoreCase)
               || message.Contains("unsupported", StringComparison.OrdinalIgnoreCase)
               || message.Contains("not implemented", StringComparison.OrdinalIgnoreCase));

    private const int HostUnreachable = 6;
    private const int HostNotFound = 7;
    private const int MaxTimeMsExpired = 50;
    private const int InvalidOptions = 72;
    private const int NetworkTimeout = 89;
    private const int CommandNotSupported = 115;
    private const int ReadConcernMajorityNotAvailableYet = 134;
    private const int NotImplemented = 238;
    private const int LinearizableReadConcernError = 187;
    private const int ExceededTimeLimit = 262;
    private const int SocketException = 9001;

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "MongoDB");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "MongoDB");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await CreateLedgerAsync(flowId, stateJson, state.Revision, ttl, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsDocumentTooLarge(ex))
        {
            throw OverTheServersLimit(flowId, stateJson);
        }
    }

    private async Task<bool> CreateLedgerAsync(string flowId, string stateJson, long revision, TimeSpan ttl, CancellationToken cancellationToken)
    {
        // Two server-side steps instead of one upsert because MongoDB rejects upserts whose query
        // uses $expr, and $expr is what lets the expired-check run on the server clock.
        //
        // Step 1: atomically replace an expired ledger in place. Filter and assignments both
        // evaluate on $$NOW, so exactly one competing creator wins and every loser then sees the
        // fresh future expiry.
        if (await ReplaceExpiredAsync(flowId, stateJson, revision, ttl, cancellationToken).ConfigureAwait(false))
            return true;

        // Step 2: the id was absent (or the expired document was TTL-purged after step 1 looked):
        // insert a fresh ledger. A plain insert has no aggregation context, so $$NOW is
        // unavailable — instead the server clock is read with one cheap `hello` round-trip and
        // stamped client-side. Creation then uses the same authority as every $$NOW comparison
        // and refresh below, so app clock skew can never mint a ledger that is born expired or
        // outlives its TTL window. A duplicate key means a live ledger owns the id.
        var serverNow = await ReadServerNowAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var ledger = new MongoFlowStateDocument
            {
                FlowId = flowId,
                StateJson = stateJson,
                ExpiresAtUtc = DurableFlowStoreShared.AddSaturating(serverNow, ttl),
                UpdatedAtUtc = serverNow,
                Revision = revision
            };
            return await CallAsync(
                async token =>
                {
                    await _collection.InsertOneAsync(ledger, options: null, token).ConfigureAwait(false);
                    return true;
                },
                WriteTimeLimit,
                CreateCall,
                cancellationToken).ConfigureAwait(false);
        }
        catch (MongoWriteException ex) when (ex.WriteError?.Category == ServerErrorCategory.DuplicateKey)
        {
            // The document that holds the id may have expired during the `hello` round trip
            // between step 1 and this insert. Answering "exists" for it sends the executor to load
            // a ledger that reads as absent, and the start job is acknowledged with no run
            // created — so replace it once more before conceding the id to a live owner.
            return await ReplaceExpiredAsync(flowId, stateJson, revision, ttl, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether a write has failed for the size of its document. The driver refuses to send one, with an exception that has
    /// no type of its own, and the server to store one: BSONObjectTooLarge (10334), 17419 and 17420 for a document that an
    /// update makes too large, or 16493 when the text of the ledger alone is over the limit in one (seen on MongoDB 7).
    /// </summary>
    private static bool IsDocumentTooLarge(Exception exception) => exception switch
    {
        FormatException format => format.Message.Contains("MaxDocumentSize", StringComparison.Ordinal),
        MongoCommandException command => IsSizeCode(command.Code),
        MongoWriteException { WriteError: { } error } => IsSizeCode(error.Code),
        _ => false
    };

    private static bool IsSizeCode(int code) => code is 10334 or 16493 or 17419 or 17420;

    /// <summary>A ledger that the budget lets through, or that no budget holds. The engine knows by the type that no retry helps.</summary>
    private static FlowStateTooLargeException OverTheServersLimit(string flowId, string stateJson)
        => new(
            flowId,
            System.Text.Encoding.UTF8.GetByteCount(stateJson) + System.Text.Encoding.UTF8.GetByteCount(flowId) + OtherFieldsBytes,
            MaxDocumentBytes,
            "MongoDB server's own limit for a document, which works like a");

    /// <summary>What a document weighs beside the ledger and its id, at most: the names of all fields, the numbers, and a lease id.</summary>
    private const int OtherFieldsBytes = 512;

    private const string CreateCall = "The MongoDB durable-flow store's creation of a ledger";

    /// <summary>Puts a new ledger in the place of an expired one; <c>false</c> when there is none to replace.</summary>
    private async Task<bool> ReplaceExpiredAsync(string flowId, string stateJson, long revision, TimeSpan ttl, CancellationToken cancellationToken)
    {
        var replaced = await CallAsync(
            token => _collection.UpdateOneAsync(
                BuildExpiredReplaceFilter(flowId),
                BuildStateUpdate(stateJson, revision, ttl, resetLease: true),
                options: null,
                token),
            WriteTimeLimit,
            CreateCall,
            cancellationToken).ConfigureAwait(false);
        return replaced.ModifiedCount > 0;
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
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "MongoDB");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            var result = await CallAsync(
                token => _collection.UpdateOneAsync(
                    BuildCheckpointFilter(flowId, expectedRevision, leaseId),
                    BuildStateUpdate(stateJson, state.Revision, ttl, resetLease: false),
                    options: null,
                    token),
                WriteTimeLimit,
                "The MongoDB durable-flow store's checkpoint",
                cancellationToken).ConfigureAwait(false);
            // ModifiedCount is safe here (unlike lease renewal): a checkpoint always bumps the
            // revision, so a matched document is always modified.
            return result.ModifiedCount > 0;
        }
        catch (Exception ex) when (IsDocumentTooLarge(ex))
        {
            throw OverTheServersLimit(flowId, stateJson);
        }
    }

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var filter = Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
                     & Builders<MongoFlowStateDocument>.Filter.Eq(item => item.LeaseId, leaseId);
        var update = Builders<MongoFlowStateDocument>.Update
            .Unset(item => item.LeaseId)
            .Unset(item => item.LeaseExpiresAtUtc);
        await CallAsync(
            token => _collection.UpdateOneAsync(filter, update, cancellationToken: token),
            WriteTimeLimit,
            "The MongoDB durable-flow store's release of a lease",
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // The two lease fields exactly as stored — deliberately an id-only filter with no $$NOW
        // comparison, unlike every other read and write in this store: an expired lease nobody has
        // taken over must keep reading as the same lease, because the engine's proof of a live
        // holder is that two observations DIFFER. Whether it has lapsed stays BuildLeaseFilter's
        // call, on the server clock. Read from the primary like every ledger read (the collection
        // handle is pinned at construction), so a lagging secondary can never replay a stale
        // lease as "unchanged"; the projection keeps state_json off the wire.
        var document = await CallAsync(
            token => _collection
                .Find(Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId))
                .Project<MongoFlowStateDocument>(BuildLeaseProjection())
                .FirstOrDefaultAsync(token),
            CommandTimeLimit,
            "The MongoDB durable-flow store's look at a lease",
            cancellationToken).ConfigureAwait(false);

        // BSON dates are UTC milliseconds and the driver materializes them as DateTimeKind.Utc.
        return DurableFlowStoreShared.LeaseObservation(document?.LeaseId, document?.LeaseExpiresAtUtc);
    }

    /// <summary>
    /// Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>). A set
    /// without a majority is one that cannot. A login that failed says so by its cause, which is asked as well: the driver
    /// takes each for a broken connection, also one that the server has refused.
    /// </summary>
    bool IFlowStoreFaults.IsOutage(Exception error)
        => error is not MongoAuthenticationException
            && (MongoTransientFaults.IsTransient(error) || MongoWriteConcerns.IsReplicationTimeout(error));

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var result = await CallAsync(
            token => _collection.DeleteOneAsync(Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId), token),
            WriteTimeLimit,
            "The MongoDB durable-flow store's removal of a ledger",
            cancellationToken).ConfigureAwait(false);
        return result.DeletedCount > 0;
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
        => _created ? Task.CompletedTask : _firstUse.RunAsync(() => _created, ProvisionAsync, cancellationToken);

    private async Task ProvisionAsync(CancellationToken cancellationToken)
    {
        // Persisted cross-host ownership, independent of AutoCreateIndexes: a flow store
        // configured onto the channel's derived counters collection would let this TTL
        // index silently delete the ack-sequence counter — see MongoOwnershipLedger.
        if (_options.UseOwnershipLedger)
        {
            await CallAsync(
                async token =>
                {
                    await MongoOwnershipLedger.ClaimAsync(
                        _database,
                        ComponentName,
                        [(_options.CollectionName, nameof(_options.CollectionName))],
                        token).ConfigureAwait(false);
                    return true;
                },
                WriteTimeLimit,
                "The MongoDB durable-flow store's claim of its collection",
                cancellationToken).ConfigureAwait(false);
        }

        // No AutoCreateIndexes/UseOwnershipLedger fast-path: with both disabled there is no DDL and
        // no ledger claim, but the TTL-reaper VERIFICATION must still run once. An early-out on the
        // flag pair would skip it for exactly the locked-down deployment (operator-provisioned
        // indexes, no ledger writes) it exists to protect, and the collection would grow without
        // bound with no error and no log line.
        var indexes = await ListIndexesAsync(tolerateUnauthorized: _options.AutoCreateIndexes, cancellationToken).ConfigureAwait(false);
        if (FindIndexDefect(indexes) is { } defect)
            throw new InvalidOperationException(defect);

        if (_options.AutoCreateIndexes)
            await BuildTtlIndexAsync(indexes, cancellationToken).ConfigureAwait(false);
        else
            _created = true;
    }

    /// <summary>
    /// Creates the TTL index and ends the first use, but waits for the index no longer than for any other call.
    /// On a large collection a build takes as long as it takes, and no operation needs it: until it is there,
    /// expired ledgers stay longer. A failure that comes at once (no right to create indexes, another index in the
    /// way) still fails the first use.
    /// </summary>
    private async Task BuildTtlIndexAsync(List<BsonDocument>? indexes, CancellationToken cancellationToken)
    {
        if (_indexWork is not { IsCompleted: false } work)
        {
            work = _indexWork = CreateTtlIndexAsync(indexes, _lifetimeToken);
            // Observed here, for an operation that leaves before it has failed.
            _ = work.ContinueWith(
                static task => _ = task.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        try
        {
            await work.WaitAsync(CommandTimeLimit, Clock, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!work.IsCompleted)
        {
            SafeLog.Try((Logger: _logger, Collection: _options.CollectionName, Limit: CommandTimeLimit), static state => state.Logger?.LogWarning(
                "The TTL index of the MongoDB durable-flow collection '{Collection}' is still being built after {Limit}. Flows go on meanwhile; until it is ready, expired ledgers are not removed.",
                state.Collection,
                state.Limit));
            // Before the report, which takes it back when the work fails. By now it may have failed already.
            _created = true;
            _ = ReportIndexWorkAsync(work);
            return;
        }

        _created = true;
    }

    /// <summary>Says how index work ended that the first use did not wait for. After a failure the next operation tries again.</summary>
    private async Task ReportIndexWorkAsync(Task work)
    {
        try
        {
            await work.ConfigureAwait(false);
            SafeLog.Try((Logger: _logger, Collection: _options.CollectionName), static state => state.Logger?.LogInformation(
                "The TTL index of the MongoDB durable-flow collection '{Collection}' is ready.",
                state.Collection));
        }
        catch (Exception) when (_lifetimeToken.IsCancellationRequested)
        {
            // The store was disposed; a build that has begun goes on without it.
        }
        catch (Exception ex)
        {
            _created = false;
            SafeLog.Try((Logger: _logger, Error: ex, Collection: _options.CollectionName), static state => state.Logger?.LogWarning(
                state.Error,
                "The TTL index of the MongoDB durable-flow collection '{Collection}' could not be created; the next operation tries again. Until it exists, expired ledgers are not removed.",
                state.Collection));
        }
    }

    /// <summary>
    /// A TTL index (expireAfterSeconds = 0 on the expiry timestamp) makes MongoDB itself reap
    /// expired ledgers — no application-side pruning needed. Loads still filter on ExpiresAtUtc
    /// because the TTL monitor only runs periodically (~60s).
    /// </summary>
    private async Task CreateTtlIndexAsync(List<BsonDocument>? indexes, CancellationToken cancellationToken)
    {
        var model = new CreateIndexModel<MongoFlowStateDocument>(
            Builders<MongoFlowStateDocument>.IndexKeys.Ascending(item => item.ExpiresAtUtc),
            new CreateIndexOptions { Name = TtlIndexName, ExpireAfter = TimeSpan.Zero });
        // Do not drop or rewrite a conflicting application-owned index. MongoDB reports the
        // mismatch and startup fails, leaving the operator to correct schema intentionally —
        // unless what conflicts is the reaper this store needs under another name: the index
        // the docs and the AutoCreateIndexes = false error prescribe,
        // createIndex({ expires_at_utc: 1 }, { expireAfterSeconds: 0 }), is named
        // "expires_at_utc_1", and MongoDB refuses the same key and options under a second name
        // (85 IndexOptionsConflict; 86 IndexKeySpecsConflict for a same-named different key).
        //
        // Through a w=1 view of the collection (the transport's and channel's EnsureCreated do
        // the same): createIndexes carries the handle's write concern, and under the bounded
        // majority even a no-op one — the index already exists — waits for the set's last optime
        // to reach a majority. On a set that cannot acknowledge majority (a
        // primary-secondary-arbiter set with its secondary down) every attempt would hold the
        // gate for the whole wtimeout and then throw. Every operation runs this first, so a host
        // that starts during the degradation could not even read a ledger (status queries,
        // loads). Index DDL is idempotent, and a build a failover rolled back reruns at the next
        // start.
        try
        {
            await _collection.WithWriteConcern(MongoWriteConcerns.PrimaryAcknowledged(_database)).Indexes
                .CreateOneAsync(model, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (MongoCommandException ex) when (ex.Code is 85 or 86)
        {
            indexes ??= await ListIndexesAsync(tolerateUnauthorized: false, cancellationToken).ConfigureAwait(false);
            if (!HasTtlIndex(indexes!))
                throw;
        }
    }

    /// <summary>
    /// The host-start half of <see cref="ProvisionAsync"/>'s refusals. The flow starter publishes
    /// first and tolerates store faults after the publish, so if only the first operation refused a
    /// collection, every start would be accepted, and its job would fail in the workers until it is
    /// dead-lettered. Asked here, the refusal fails the start, where a deploy sees it.
    /// <para>
    /// It only reads: the ownership claim and the TTL index are written at first use. And only a
    /// refusal throws; a database that cannot be read within <see cref="StartupProbeBudget"/> is
    /// logged and the collection verified by the store's first operation instead.
    /// </para>
    /// </summary>
    async Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
    {
        string? refusal;
        try
        {
            refusal = await BoundedCall.RunAsync<string?>(
                FindCollectionDefectAsync,
                StartupProbeBudget,
                "The read of the MongoDB durable-flow collection's indexes and owner",
                cancellationToken,
                Clock).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger: _logger, Error: ex, Collection: _options.CollectionName), static state => state.Logger?.LogWarning(
                state.Error,
                "The MongoDB durable-flow store could not check its collection '{Collection}' while the host started; the collection is verified by the store's first operation instead.",
                state.Collection));
            return;
        }

        if (refusal is not null)
            throw new InvalidOperationException(refusal);
    }

    /// <summary>
    /// Longest the host start waits for the look at the collection before leaving it to the first
    /// operation: well under the driver's 30 s server selection timeout.
    /// </summary>
    internal static readonly TimeSpan StartupProbeBudget = TimeSpan.FromSeconds(10);

    /// <summary>Why the store refuses its deployed collection, or <c>null</c>. Reads only.</summary>
    private async Task<string?> FindCollectionDefectAsync(CancellationToken cancellationToken)
        => await FindForeignClaimAsync(cancellationToken).ConfigureAwait(false)
            ?? FindIndexDefect(await ListIndexesAsync(tolerateUnauthorized: _options.AutoCreateIndexes, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// The claim first use would lose against (<see cref="MongoOwnershipLedger.ClaimAsync"/>), looked
    /// up without making one. A claim that names no owner is tolerated there, so here too.
    /// </summary>
    private async Task<string?> FindForeignClaimAsync(CancellationToken cancellationToken)
    {
        if (!_options.UseOwnershipLedger)
            return null;

        var claim = await _database.GetCollection<BsonDocument>(MongoOwnershipLedger.CollectionName)
            .WithReadPreference(ReadPreference.Primary)
            .Find(new BsonDocument("_id", _options.CollectionName))
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);
        if (claim is null
            || !claim.TryGetValue("component", out var component) || component is not BsonString { Value: var owner }
            || !claim.TryGetValue("purpose", out var ownerPurpose) || ownerPurpose is not BsonString { Value: var purpose }
            || (owner == ComponentName && purpose == nameof(_options.CollectionName)))
        {
            return null;
        }

        return
            $"The MongoDB durable-flow collection '{_options.CollectionName}' is already claimed by the {owner} ({purpose}) in the " +
            $"persisted ownership ledger ('{MongoOwnershipLedger.CollectionName}'). Components sharing a database must use distinct " +
            "collections; in a shared one the store's TTL index can delete the other component's documents. Configure another " +
            $"{nameof(MongoDbDurableFlowOptions)}.{nameof(MongoDbDurableFlowOptions.CollectionName)}, or delete the stale claim document if the " +
            "other component was deliberately reconfigured away from this collection.";
    }

    /// <summary>
    /// Why the store refuses the collection by its indexes, or <c>null</c>: the collation of its <c>_id</c>,
    /// an index that can keep the TTL index out, and (with AutoCreateIndexes off) a missing TTL index. With
    /// AutoCreateIndexes on, a deployment whose credentials may create but not list indexes (no listing)
    /// works, unverified.
    /// </summary>
    private string? FindIndexDefect(List<BsonDocument>? indexes)
    {
        if (indexes is null)
            return null;

        if (FindFoldingCollation(indexes) is { } folding)
            return folding;
        if (HasTtlIndex(indexes))
            return null;

        return indexes.Find(IsInTheWayOfTheTtlIndex) is { } index
            ? TtlIndexKeptOut(index)
            : _options.AutoCreateIndexes ? null : MissingTtlIndex();
    }

    /// <summary>
    /// The collection's indexes; empty when the collection does not exist yet (the first write
    /// creates it, with the simple collation: MongoDB has no database-level default). <c>null</c>
    /// when the credentials may not list indexes and <paramref name="tolerateUnauthorized"/> is set.
    /// </summary>
    private async Task<List<BsonDocument>?> ListIndexesAsync(bool tolerateUnauthorized, CancellationToken cancellationToken)
    {
        try
        {
            return await CallAsync(
                async token =>
                {
                    using var cursor = await _collection.Indexes.ListAsync(token).ConfigureAwait(false);
                    return await cursor.ToListAsync(token).ConfigureAwait(false);
                },
                CommandTimeLimit,
                "The MongoDB durable-flow store's list of its indexes",
                cancellationToken).ConfigureAwait(false);
        }
        catch (MongoCommandException ex) when (ex.Code == NamespaceNotFound)
        {
            return [];
        }
        catch (MongoCommandException ex) when (tolerateUnauthorized && ex.Code == Unauthorized)
        {
            return null;
        }
    }

    private const int NamespaceNotFound = 26;
    private const int Unauthorized = 13;

    /// <summary>
    /// Refuses a collection whose default collation folds: the flow id is the <c>_id</c>, and a
    /// collection created with a default collation builds its <c>_id_</c> index — which cannot be
    /// rebuilt — and evaluates every id equality under it. Two case- or accent-variant flow ids
    /// then collide: the second run's create reports the first run's ledger as existing, its load
    /// reads that ledger (refused as unreadable, so its start job dead-letters while the caller
    /// was told it started), and a delete removes the other run. Pinning the simple collation on
    /// the queries cannot help — the unique <c>_id_</c> index still folds — so startup refuses,
    /// as the relational stores refuse a folding <c>flow_id</c> column.
    /// </summary>
    private string? FindFoldingCollation(List<BsonDocument> indexes)
    {
        var idIndex = indexes.Find(index => index.TryGetValue("name", out var name) && name == "_id_");
        if (idIndex is null
            || !idIndex.TryGetValue("collation", out var collation)
            || collation is not BsonDocument collationDocument
            || (collationDocument.TryGetValue("locale", out var locale) && locale == "simple"))
        {
            return null;
        }

        return
            $"The MongoDB durable-flow collection '{_options.CollectionName}' was created with the default collation " +
            $"{collationDocument.ToJson()}, which its _id index — the flow id — carries too. The store compares flow ids " +
            "ORDINALLY, and a collation folds whatever its rules call equal — case, accents, or width, depending on the " +
            "locale and strength — into one key. Distinct flow ids would then collide: the second run's create finds the " +
            "first run's ledger, its start job dead-letters, and a delete removes the other run. The _id index cannot be " +
            "rebuilt: recreate the collection without a collation (or with { locale: 'simple' }) and copy the documents " +
            "over, or configure a new CollectionName.";
    }

    /// <summary>
    /// The refusal of an operator-provisioned collection without the TTL reaper this store depends
    /// on: MongoDB is its ONLY cleanup mechanism (no application-side pruning exists), so without one
    /// the collection grows without bound, with no error and no log line. Cosmos and DynamoDB refuse a
    /// missing server-side reaper the same way.
    /// </summary>
    private string MissingTtlIndex()
        => $"The MongoDB durable-flow collection '{_options.CollectionName}' has no TTL index on 'expires_at_utc' and " +
           $"{nameof(MongoDbDurableFlowOptions)}.{nameof(MongoDbDurableFlowOptions.AutoCreateIndexes)} is disabled. The TTL index is " +
           "the store's only cleanup mechanism; without it expired flow ledgers accumulate forever. Create it " +
           "(createIndex({ expires_at_utc: 1 }, { expireAfterSeconds: 0 })) or enable AutoCreateIndexes.";

    /// <summary>
    /// Whether the collection carries a TTL reaper on the expiry timestamp, whatever it is named:
    /// a single-field index on <c>expires_at_utc</c> with <c>expireAfterSeconds</c> set (any value — a
    /// delayed reap is bounded; a missing one is unbounded growth). One with a filter does not count: it
    /// never removes the ledgers outside it.
    /// </summary>
    private static bool HasTtlIndex(List<BsonDocument> indexes)
        => indexes.Exists(static index =>
            index.Contains("expireAfterSeconds")
            && !index.Contains("partialFilterExpression")
            && index.TryGetValue("key", out var key)
            && key is BsonDocument keyDocument
            && keyDocument.ElementCount == 1
            && keyDocument.Contains("expires_at_utc"));

    /// <summary>The name the store gives its own TTL index.</summary>
    private string TtlIndexName => $"{_options.CollectionName}_expires_idx";

    /// <summary>
    /// Whether <paramref name="index"/> can keep the TTL index out of a collection that has none (see
    /// <see cref="HasTtlIndex"/>): by its key, or by the name the store gives its own. Its options do not matter.
    /// From MongoDB 5.0 on, two indexes on one key may differ in their filter or in being sparse or unique; before,
    /// the second one is refused, and with it every operation of the store.
    /// </summary>
    private bool IsInTheWayOfTheTtlIndex(BsonDocument index)
        => (_options.AutoCreateIndexes && index.TryGetValue("name", out var name) && name == TtlIndexName)
            || (index.TryGetValue("key", out var key)
                && key is BsonDocument { ElementCount: 1 } keyDocument
                && keyDocument.TryGetValue("expires_at_utc", out var direction)
                && direction.IsNumeric
                && direction.ToDouble() == 1);

    private string TtlIndexKeptOut(BsonDocument index)
        => $"The MongoDB durable-flow collection '{_options.CollectionName}' has no TTL index on 'expires_at_utc' (one with a " +
           "partialFilterExpression does not count: it leaves the ledgers that do not match), and its index " +
           $"'{index.GetValue("name", BsonNull.Value)}' can keep one from being created. The TTL index is the store's only cleanup " +
           "mechanism; without it expired flow ledgers accumulate forever. Drop that index, which the store does not use. With " +
           $"{nameof(MongoDbDurableFlowOptions.AutoCreateIndexes)} the store then creates the TTL index itself; without, create it: " +
           "createIndex({ expires_at_utc: 1 }, { expireAfterSeconds: 0 }).";

    /// <summary>
    /// Server clock for the one write that cannot compute it in place: plain inserts evaluate no
    /// pipeline, so <c>$$NOW</c> is out of reach. <c>hello</c> is answered by every supported
    /// server (MongoDB 4.4.2 or newer: the driver refuses servers before 4.4, and 4.4.0 and 4.4.1
    /// do not know the command) and carries the node's <c>localTime</c>; reading it from the
    /// primary keeps the authority the same node whose <c>$$NOW</c> the filters evaluate against.
    /// </summary>
    private async Task<DateTime> ReadServerNowAsync(CancellationToken cancellationToken)
    {
        var reply = await CallAsync(
            token => _database.RunCommandAsync<BsonDocument>(new BsonDocument("hello", 1), ReadPreference.Primary, token),
            CommandTimeLimit,
            "The MongoDB durable-flow store's look at the server's clock",
            cancellationToken).ConfigureAwait(false);
        // Defensive: a mongo-compatible endpoint omitting localTime — or answering with a
        // non-date value (only BsonDateTime implements ToUniversalTime; every other BsonValue
        // throws) — falls back to the app clock instead of failing every create.
        return reply.TryGetValue("localTime", out var localTime) && localTime is BsonDateTime serverTime
            ? serverTime.ToUniversalTime()
            : DateTime.UtcNow;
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
        var result = await CallAsync(
            token => _collection.UpdateOneAsync(
                BuildLeaseFilter(flowId, leaseId, acquire),
                BuildLeaseUpdate(leaseId, leaseDuration),
                options: null,
                token),
            WriteTimeLimit,
            acquire ? "The MongoDB durable-flow store's acquisition of a lease" : "The MongoDB durable-flow store's renewal of a lease",
            cancellationToken).ConfigureAwait(false);
        // MatchedCount, not ModifiedCount: matching the filter proves this owner held (or could
        // take) the lease — the atomic update then applied. A renewal that lands in the same
        // millisecond as the previous one writes an identical lease_expires_at_utc, which MongoDB
        // reports as matched-but-not-modified; treating that no-op as failure would abort a
        // healthy execution mid-flight.
        return result.MatchedCount > 0;
    }

    /// <summary>Live-ledger filter: id match plus a server-clock ($$NOW) expiry check.</summary>
    internal static FilterDefinition<MongoFlowStateDocument> BuildLiveFilter(string flowId)
        => Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
           & ServerClockExpr(new BsonDocument("$gt", new BsonArray { "$expires_at_utc", "$$NOW" }));

    /// <summary>
    /// Expired-ledger filter used by create to replace a dead ledger in place. Only a BSON date
    /// can be elapsed: a missing or non-date expiry also compares <c>$lte</c> <c>$$NOW</c> by BSON
    /// type order, and replacing that corrupt, still-present ledger would silently discard it
    /// (DynamoDB's condition refuses the same create).
    /// </summary>
    internal static FilterDefinition<MongoFlowStateDocument> BuildExpiredReplaceFilter(string flowId)
        => Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
           & Builders<MongoFlowStateDocument>.Filter.Type(item => item.ExpiresAtUtc, BsonType.DateTime)
           & ServerClockExpr(new BsonDocument("$lte", new BsonArray { "$expires_at_utc", "$$NOW" }));

    /// <summary>
    /// Operator-facing reason for a malformed expiry, with the cleanup that frees the id: the TTL
    /// monitor never reaps a non-date and no create replaces one, so nothing else ever will.
    /// </summary>
    internal static string MalformedExpiryReason(string collectionName)
        => "its stored document's expires_at_utc is missing or not a date, so the TTL index never reaps it and no create " +
           "replaces it. Earlier AsyncResponse releases wrote such expiries when the host had registered a non-date " +
           "DateTime serializer globally; once no run needs them, remove them with " +
           $"db.getCollection(\"{collectionName}\").deleteMany({{ expires_at_utc: {{ $not: {{ $type: \"date\" }} }} }}) " +
           "(add an _id condition to clear one flow)";

    /// <summary>The id with an expiry that is missing or not a BSON date — a corrupt ledger, not an absent one.</summary>
    internal static FilterDefinition<MongoFlowStateDocument> BuildMalformedExpiryFilter(string flowId)
        => Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
           & Builders<MongoFlowStateDocument>.Filter.Not(
               Builders<MongoFlowStateDocument>.Filter.Type(item => item.ExpiresAtUtc, BsonType.DateTime));

    /// <summary>
    /// Checkpoint filter: revision fence plus server-clock expiry (and, when fenced by a lease,
    /// server-clock lease validity).
    /// </summary>
    internal static FilterDefinition<MongoFlowStateDocument> BuildCheckpointFilter(string flowId, long expectedRevision, string? leaseId)
    {
        var filter = Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
                     & RevisionFilter(expectedRevision)
                     & ServerClockExpr(new BsonDocument("$gt", new BsonArray { "$expires_at_utc", "$$NOW" }));
        if (leaseId is not null)
        {
            filter &= Builders<MongoFlowStateDocument>.Filter.Eq(item => item.LeaseId, leaseId)
                      & ServerClockExpr(new BsonDocument("$gt", new BsonArray { "$lease_expires_at_utc", "$$NOW" }));
        }

        return filter;
    }

    /// <summary>
    /// The revision a checkpoint replaces. Every write of this store is a number, but a stored
    /// revision can be text: older releases created ledgers in the format a host had registered for
    /// <c>long</c>. A create stores revision 0 and nothing else, so text stands for 0, whatever
    /// format it is in, and this checkpoint makes it a number.
    /// </summary>
    private static FilterDefinition<MongoFlowStateDocument> RevisionFilter(long expectedRevision)
    {
        var number = Builders<MongoFlowStateDocument>.Filter.Eq(item => item.Revision, expectedRevision);
        return expectedRevision == 0
            ? number | Builders<MongoFlowStateDocument>.Filter.Type(item => item.Revision, BsonType.String)
            : number;
    }

    /// <summary>
    /// Lease filter: acquire takes a free lease (absent, expired on the server clock, or already
    /// ours); renew requires ours and still live on the server clock. A missing
    /// <c>lease_expires_at_utc</c> compares below any date, so it counts as expired for acquire
    /// and as unrenewable for renew.
    /// </summary>
    internal static FilterDefinition<MongoFlowStateDocument> BuildLeaseFilter(string flowId, string leaseId, bool acquire)
    {
        var filter = Builders<MongoFlowStateDocument>.Filter.Eq(item => item.FlowId, flowId)
                     & Builders<MongoFlowStateDocument>.Filter.Ne(item => item.Revision, null)
                     & ServerClockExpr(new BsonDocument("$gt", new BsonArray { "$expires_at_utc", "$$NOW" }));
        filter &= acquire
            ? Builders<MongoFlowStateDocument>.Filter.Or(
                Builders<MongoFlowStateDocument>.Filter.Eq(item => item.LeaseId, null),
                ServerClockExpr(new BsonDocument("$lte", new BsonArray { "$lease_expires_at_utc", "$$NOW" })),
                Builders<MongoFlowStateDocument>.Filter.Eq(item => item.LeaseId, leaseId))
            : Builders<MongoFlowStateDocument>.Filter.Eq(item => item.LeaseId, leaseId)
              & ServerClockExpr(new BsonDocument("$gt", new BsonArray { "$lease_expires_at_utc", "$$NOW" }));
        return filter;
    }

    /// <summary>
    /// Full-state write as an aggregation-pipeline update so the expiry lands on the server clock
    /// ($$NOW + ttl). <paramref name="resetLease"/> clears the lease columns (create-over-expired
    /// replaces ownership); checkpoints leave the running lease in place.
    /// </summary>
    internal static UpdateDefinition<MongoFlowStateDocument> BuildStateUpdate(string stateJson, long revision, TimeSpan ttl, bool resetLease)
    {
        var stages = new List<BsonDocument>
        {
            new("$set", new BsonDocument
            {
                // $literal keeps the JSON payload a value: a pipeline $set treats "$"-prefixed
                // strings as field paths.
                ["state_json"] = new BsonDocument("$literal", stateJson),
                ["expires_at_utc"] = new BsonDocument("$add", new BsonArray
                {
                    "$$NOW",
                    DurableFlowStoreShared.ServerClockTtlMilliseconds(ttl)
                }),
                ["updated_at_utc"] = "$$NOW",
                ["revision"] = revision
            })
        };
        if (resetLease)
            stages.Add(new BsonDocument("$unset", new BsonArray { "lease_id", "lease_expires_at_utc" }));
        return Builders<MongoFlowStateDocument>.Update.Pipeline(stages.ToArray());
    }

    /// <summary>Lease grant/renewal on the server clock: <c>lease_expires_at_utc = $$NOW + duration</c>.</summary>
    internal static UpdateDefinition<MongoFlowStateDocument> BuildLeaseUpdate(string leaseId, TimeSpan leaseDuration)
        => Builders<MongoFlowStateDocument>.Update.Pipeline(new[]
        {
            new BsonDocument("$set", new BsonDocument
            {
                ["lease_id"] = new BsonDocument("$literal", leaseId),
                ["lease_expires_at_utc"] = new BsonDocument("$add", new BsonArray
                {
                    "$$NOW",
                    DurableFlowStoreShared.ServerClockTtlMilliseconds(leaseDuration)
                })
            })
        });

    /// <summary>
    /// Projection for <see cref="ObserveLeaseAsync"/>: only <c>lease_id</c> and
    /// <c>lease_expires_at_utc</c> (plus the implicit <c>_id</c>) leave the server, so observing a
    /// lease costs the same whatever the ledger's size.
    /// </summary>
    internal static ProjectionDefinition<MongoFlowStateDocument> BuildLeaseProjection()
        => Builders<MongoFlowStateDocument>.Projection
            .Include(item => item.LeaseId)
            .Include(item => item.LeaseExpiresAtUtc);

    private static FilterDefinition<MongoFlowStateDocument> ServerClockExpr(BsonDocument comparison)
        => new BsonDocumentFilterDefinition<MongoFlowStateDocument>(new BsonDocument("$expr", comparison));

    /// <summary>Disposes the Mongo client when the store created (and therefore owns) it.</summary>
    public void Dispose()
    {
        if (_lifetime.IsCancellationRequested)
            return;

        _lifetime.Cancel();
        _lifetime.Dispose();
        _firstUse.Dispose();
        (_ownedClient as IDisposable)?.Dispose();
    }
}

/// <remarks>
/// [BsonIgnoreExtraElements] for the same reason the transport's queue document carries it: the
/// driver's default is to THROW FormatException for any element outside this class map, so one
/// column a newer build added would make every older replica in a rolling deploy fail to read a
/// live flow's ledger — and an unreadable ledger is the one outcome the store contract refuses to
/// report as "absent".
/// <para>
/// The instants are pinned to BSON dates (<see cref="UtcBsonDateSerializer"/>), whatever
/// <see cref="DateTime"/> serializer the host registered globally: every expiry and lease filter
/// compares them with <c>$$NOW</c>, and the TTL monitor reaps only dates. Under a host-wide String
/// or Document representation an insert would write a string, which by BSON type order never
/// compares above <c>$$NOW</c>: every new ledger would read as absent (its start or child job
/// acknowledged with "nothing to execute") and would never be reaped.
/// </para>
/// <para>
/// The revision is pinned the same way (<see cref="RevisionBsonSerializer"/>): checkpoints compare it
/// with the number the update pipeline writes.
/// </para>
/// </remarks>
[BsonIgnoreExtraElements]
internal sealed class MongoFlowStateDocument
{
    [BsonId]
    [BsonElement("_id")]
    public string FlowId { get; set; } = "";

    [BsonElement("state_json")]
    public string StateJson { get; set; } = "";

    [BsonElement("expires_at_utc")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime ExpiresAtUtc { get; set; }

    [BsonElement("updated_at_utc")]
    [BsonSerializer(typeof(UtcBsonDateSerializer))]
    public DateTime UpdatedAtUtc { get; set; }

    [BsonElement("revision")]
    [BsonSerializer(typeof(RevisionBsonSerializer))]
    public long? Revision { get; set; }

    [BsonElement("lease_id")]
    [BsonIgnoreIfNull]
    public string? LeaseId { get; set; }

    [BsonElement("lease_expires_at_utc")]
    [BsonIgnoreIfNull]
    [BsonSerializer(typeof(NullableUtcBsonDateSerializer))]
    public DateTime? LeaseExpiresAtUtc { get; set; }
}

/// <summary>
/// The ledger's revision as a BSON Int64, whatever <see cref="long"/> serializer the host registered
/// globally; the numeric twin of <see cref="UtcBsonDateSerializer"/>, set on the member for the same
/// reasons. Under a host-wide string format a create would store "0" and every checkpoint would look
/// for text, while the update pipeline writes numbers: from the second checkpoint on none would
/// match, and each redelivery would end as a lost lease until the run is dead-lettered.
/// <para>Reads the text too (the driver's serializer parses it), for ledgers created that way.</para>
/// </summary>
internal sealed class RevisionBsonSerializer : SerializerBase<long?>
{
    private static readonly NullableSerializer<long> Pinned = new(new Int64Serializer(BsonType.Int64));

    public override long? Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Pinned.Deserialize(context, args);

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, long? value)
        => Pinned.Serialize(context, args, value);
}
}
