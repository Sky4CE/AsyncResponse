using AsyncResponse;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.DurableFlows.Cosmos;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Newtonsoft.Json;
using System.Buffers;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the Azure Cosmos DB durable-flow state store.</summary>
    public static class CosmosDurableFlowServiceCollectionExtensions
    {
        /// <summary>
        /// Stores durable-flow state in Azure Cosmos DB. Hosts may either register a
        /// <see cref="CosmosClient"/> singleton or set connection options here.
        /// </summary>
        public static AsyncResponseRegistrationBuilder WithCosmosDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<CosmosDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: database/container provisioning is cached per store instance
            // and Cosmos metadata operations are RU-charged and rate-limited — a scoped store would
            // re-issue them on every flow execution. A host-registered CosmosClient is reused when
            // present; otherwise the store creates and owns one from ConnectionString. Nothing is
            // registered as a bare CosmosClient service, so unrelated resolutions of that type are
            // never answered — or broken — by this package.
            builder.Services.TryAddSingleton(provider =>
            {
                var options = provider.GetRequiredService<IOptions<CosmosDurableFlowOptions>>();
                var logger = provider.GetService<ILogger<CosmosFlowStateStore>>();

                var shared = provider.GetService<CosmosClient>();
                if (shared is not null)
                {
                    if (!string.IsNullOrWhiteSpace(options.Value.ConnectionString))
                        DurableFlowStoreShared.WarnOptionIgnored(logger, $"{nameof(CosmosDurableFlowOptions)}.{nameof(CosmosDurableFlowOptions.ConnectionString)}", nameof(CosmosClient));
                    return new CosmosFlowStateStore(shared, options, logger: logger);
                }

                if (string.IsNullOrWhiteSpace(options.Value.ConnectionString))
                    throw new InvalidOperationException($"{nameof(CosmosDurableFlowOptions)}.{nameof(CosmosDurableFlowOptions.ConnectionString)} must be configured when no CosmosClient is registered.");
                return new CosmosFlowStateStore(new CosmosClient(options.Value.ConnectionString), options, ownsClient: true, logger: logger);
            });
            return builder.WithDurableFlows<CosmosFlowStateStore, CosmosDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.Cosmos
{
/// <summary>Options for the Azure Cosmos DB durable-flow state store.</summary>
public sealed class CosmosDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>Optional Cosmos DB connection string used when no <see cref="CosmosClient"/> is registered.</summary>
    public string? ConnectionString { get; set; }

    /// <summary>Cosmos database name. Required.</summary>
    public string? DatabaseName { get; set; }

    /// <summary>Container storing one durable-flow ledger document per flow id.</summary>
    public string ContainerName { get; set; } = "asyncresponse_flow_state";

    /// <summary>Partition-key path for the container. Default: <c>/flowId</c>.</summary>
    public string PartitionKeyPath { get; set; } = "/flowId";

    /// <summary>Creates the database and container on first use.</summary>
    public bool AutoCreateContainer { get; set; } = true;

    /// <summary>Optional throughput used when auto-creating the container.</summary>
    public int? Throughput { get; set; }

    /// <summary>
    /// Maximum size in bytes of the COMPLETE ledger document accepted by writes — the item as it
    /// is serialized for Cosmos, with the ledger JSON embedded (and therefore escaped a second
    /// time) as its <c>stateJson</c> string and the sibling fields beside it. Cosmos caps the item
    /// as a whole at 2 MB, not the ledger inside it: a ledger whose own JSON is well under the
    /// budget can escape into a document over it, so the budget is enforced on what is actually
    /// sent. Oversized ledgers fail fast with an actionable error, before they are sent. Default: 1.9 MB
    /// (headroom under the item cap); <c>null</c> leaves the limit to the service, whose refusal is
    /// reported as the same <see cref="FlowStateTooLargeException"/>. At most 2 MB (2,097,152).
    /// </summary>
    public long? MaxStateBytes { get; set; } = 1_900_000;

    /// <summary>
    /// Lets the store run on an account or client configuration that cannot honour its contract,
    /// turning provisioning's refusal into a warning. Off by default: the store's first operation
    /// reads the account and throws <see cref="InvalidOperationException"/> when
    /// <list type="bullet">
    /// <item>reads run below <b>Session</b> consistency (the <see cref="CosmosClient"/>'s own
    /// <c>ConsistencyLevel</c> override, else the account default, is Bounded Staleness, Consistent
    /// Prefix or Eventual, or the client's <c>ReadConsistencyStrategy</c>, which wins over both, is
    /// <c>Eventual</c> or <c>LatestCommitted</c>): a read then carries no session token, so
    /// <see cref="IFlowStateStore.LoadCurrentAsync"/> can hand recovery, a failure signal or a
    /// resume a ledger older than the last acknowledged write — and the response, failure or resume
    /// is dropped on it;</item>
    /// <item>the account accepts writes in <b>more than one region</b>: an ETag-fenced write that
    /// succeeds in one region does not exclude the same write succeeding in another, so two
    /// workers can hold the same execution lease at once;</item>
    /// <item>the client returns no account properties, so neither can be established (an account
    /// read that FAILS surfaces its own exception instead, and the next operation asks again).</item>
    /// </list>
    /// The same check runs when the host starts, where a refusal fails the start.
    /// Set it only for the Cosmos DB emulator (whose account default is Eventual) and for tests.
    /// With it set the store runs without the guarantees above. Default: <c>false</c>.
    /// </summary>
    public bool AllowUnsafeAccountConfiguration { get; set; }

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(DatabaseName))
            throw new InvalidOperationException($"{nameof(CosmosDurableFlowOptions)}.{nameof(DatabaseName)} must be configured.");
        if (string.IsNullOrWhiteSpace(ContainerName))
            throw new InvalidOperationException($"{nameof(CosmosDurableFlowOptions)}.{nameof(ContainerName)} must be configured.");
        if (string.IsNullOrWhiteSpace(PartitionKeyPath) || !PartitionKeyPath.StartsWith("/", StringComparison.Ordinal))
            throw new InvalidOperationException($"{nameof(CosmosDurableFlowOptions)}.{nameof(PartitionKeyPath)} must start with '/'.");
        // Every store operation addresses documents with new PartitionKey(flowId), and the ledger
        // document only carries the flow id under 'id' and 'flowId' — any other partition-key path
        // would make every write fail with a Cosmos partition-key-mismatch error at runtime, so
        // reject it up front instead of letting validation pass on a doomed configuration.
        if (!string.Equals(PartitionKeyPath, "/flowId", StringComparison.Ordinal)
            && !string.Equals(PartitionKeyPath, "/id", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"{nameof(CosmosDurableFlowOptions)}.{nameof(PartitionKeyPath)} must be '/flowId' or '/id': the store " +
                "partitions every operation by the flow id, and the ledger document carries no other property to " +
                $"satisfy a container partitioned on '{PartitionKeyPath}'.");
        }
        if (Throughput is <= 0)
            throw new InvalidOperationException($"{nameof(CosmosDurableFlowOptions)}.{nameof(Throughput)} must be positive when configured.");
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(CosmosDurableFlowOptions), CosmosFlowStateStore.MaxItemBytes, "Cosmos DB takes in an item");
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(CosmosDurableFlowOptions));
    }
}

/// <summary>Azure Cosmos DB implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class CosmosFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults, IDisposable
{
    // Time authority: this store keeps the app clock (DateTime.UtcNow) for expiry and lease
    // comparisons. Cosmos conditional writes (ETag preconditions) evaluate client-supplied
    // values only — there is no server-clock expression usable inside a point write — so the
    // read-check-replace cycles below compare against the app clock and rely on the ETag fence
    // for atomicity. Multi-node deployments should keep worker clocks synchronized well inside
    // the lease window. (The server's own TTL sweep, by contrast, runs on the service clock.)
    private readonly CosmosClient _client;
    private readonly CosmosDurableFlowOptions _options;
    private readonly FirstUseGate _firstUse = new();
    private readonly bool _ownsClient;
    private readonly ILogger<CosmosFlowStateStore>? _logger;
    private volatile bool _created;
    private int _sessionConsistentReads; // 0 = not yet known, 1 = yes, 2 = no
    private int _unsafeConfigurationWarned;

    /// <summary>The service's limit for an item, as UTF-8 JSON.</summary>
    internal const long MaxItemBytes = 2 * 1024 * 1024;

    /// <param name="client">The Cosmos client the store runs on.</param>
    /// <param name="options">Store options; validated here.</param>
    /// <param name="ownsClient">Whether <see cref="Dispose"/> disposes <paramref name="client"/>.</param>
    /// <param name="logger">
    /// Optional. Receives the warning that replaces provisioning's refusal of an unsupported
    /// account configuration when
    /// <see cref="CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration"/> is set. The check
    /// itself never depends on it.
    /// </param>
    public CosmosFlowStateStore(CosmosClient client, IOptions<CosmosDurableFlowOptions> options, bool ownsClient = false, ILogger<CosmosFlowStateStore>? logger = null)
    {
        _client = client;
        _options = options.Value;
        _options.Validate();
        _ownsClient = ownsClient;
        _logger = logger;
    }

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadCoreAsync(flowId, current: false, cancellationToken);

    /// <inheritdoc />
    /// <remarks>
    /// A session read from a process that never received the writer's session token can be served
    /// by a replica still holding an OLDER copy of a present ledger — one without the breadcrumb a
    /// recovered response matches, or still Suspended after an operator set it back to Running.
    /// <see cref="LoadAsync"/> confirms only absence and expiry on the write path (a load that finds
    /// a live document costs nothing extra); this asks the write path FIRST, so the read that follows
    /// is current under Session or Strong consistency. One extra bodiless request, on the engine's
    /// no-write decision paths, and each time an awaited step looks for its response in the ledger: one
    /// minute into its wait, then at gaps of up to fifteen minutes.
    /// </remarks>
    public Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        => LoadCoreAsync(flowId, current: true, cancellationToken);

    private async Task<FlowState?> LoadCoreAsync(string flowId, bool current, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);

        if (current && !await ExistsOnWritePathAsync(container, flowId, cancellationToken).ConfigureAwait(false))
            return null;

        // Point reads have no predicate, so the expiry check happens client-side on the app
        // clock — see the time-authority note on this class.
        var document = await ReadDocumentAsync(container, flowId, cancellationToken).ConfigureAwait(false);
        if (document is null || (!current && document.ExpiresAtUtc <= DateTime.UtcNow))
        {
            // Callers acknowledge the wake-up on null, so "absent" must not come from a read
            // alone. Session consistency is read-your-writes for the client that WROTE: a
            // different process never received the writer's session token, so its read may be
            // served by a replica that has not applied the create yet (a plain 404, sub-status 0
            // — 1002 only answers a token the replica cannot satisfy) or by one still holding an
            // older version whose expiry has since been extended. Inside that replication lag, a
            // read alone would get a live run's only wake-up acknowledged as "no state". The
            // write path answers authoritatively, and its 412 brings this client's session token
            // up to the write region's, so the re-read below is current.
            for (var attempt = 0; ; attempt++)
            {
                if (!await ExistsOnWritePathAsync(container, flowId, cancellationToken).ConfigureAwait(false))
                    return null;

                document = await ReadDocumentAsync(container, flowId, cancellationToken).ConfigureAwait(false);
                if (document is not null)
                    break;

                // Present for writes and absent for reads, repeatedly: a delete can win that race
                // once, not every time. Under Session or Strong consistency each 412 made the
                // re-read current, so the item is physically present but hidden by its SERVER ttl
                // and not yet purged (the physical ttl is counted from the last write and never
                // ends before the logical expiry, see TimestampTruncationSeconds): absent. Otherwise this client's reads are not
                // session-consistent with its writes (an Eventual or Consistent Prefix account or
                // client), so nothing it reads can prove the run is gone.
                if (attempt == MaxAbsenceConfirmations - 1)
                {
                    if (await ReadsAreSessionConsistentAsync(cancellationToken).ConfigureAwait(false))
                        return null;

                    throw new FlowStateUnreadableException(
                        flowId,
                        "the container's write path reports its document present while reads keep answering 404; the " +
                        "CosmosClient's reads are not session-consistent with its writes (the store needs Session or Strong consistency)");
                }
            }

        }

        // The document exists, so a missing required field is an unreadable ledger, not an
        // absent one. Reported as absent, it would have the executor acknowledge the only
        // wake-up of a run that is still sitting in the container. Only a well-formed, elapsed
        // expiry reads as absent.
        if (document.ExpiresAtUtc is not { } expiresAtUtc)
            throw new FlowStateUnreadableException(flowId, "its stored document has no expiry");

        if (expiresAtUtc <= DateTime.UtcNow)
            return null;

        if (document.Revision is not { } revision)
            throw new FlowStateUnreadableException(flowId, "its stored document has no revision");

        if (string.IsNullOrEmpty(document.StateJson))
            throw new FlowStateUnreadableException(flowId, "its stored document has no state JSON");

        // By the same measure as a write, or every execution of a ledger that is over the warning's threshold as a
        // document and under it as JSON would warn anew.
        var state = DurableFlowStoreShared.ReadState(flowId, document.StateJson, revision);
        if (state is not null && MayReachTheWarning(document.StateJson))
            FlowStateSize.Record(state, MeasureDocumentBytes(document));
        return state;
    }

    /// <summary>
    /// Whether a read that follows a write-path round trip is current: the client's own consistency
    /// override, else the account default, is Session or Strong, and no read strategy of the client
    /// weakens it (<see cref="WeakeningReadStrategy"/>). Established at provisioning
    /// (<see cref="EnsureAccountConfigurationAsync"/>); asked here only when provisioning was
    /// allowed to go ahead without the answer
    /// (<see cref="CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration"/> and an account that
    /// could not be read), on the rare "present for writes, absent for reads" path.
    /// </summary>
    private async Task<bool> ReadsAreSessionConsistentAsync(CancellationToken cancellationToken)
    {
        var known = Volatile.Read(ref _sessionConsistentReads);
        if (known != 0)
            return known == 1;

        return RecordReadConsistency(await ResolveConsistencyLevelAsync(cancellationToken).ConfigureAwait(false));
    }

    /// <summary>The client's own consistency override, else the account default.</summary>
    private async Task<ConsistencyLevel?> ResolveConsistencyLevelAsync(CancellationToken cancellationToken)
    {
        var level = _client.ClientOptions?.ConsistencyLevel;
        if (level is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var account = await _client.ReadAccountAsync().ConfigureAwait(false);
            level = account?.Consistency?.DefaultConsistencyLevel;
        }

        return level;
    }

    private bool RecordReadConsistency(ConsistencyLevel? level)
    {
        var consistent = (level is ConsistencyLevel.Session or ConsistencyLevel.Strong) && WeakeningReadStrategy(level) is null;
        Volatile.Write(ref _sessionConsistentReads, consistent ? 1 : 2);
        return consistent;
    }

    /// <summary>
    /// The client's <see cref="CosmosClientOptions.ReadConsistencyStrategy"/> when it takes reads below
    /// what <paramref name="level"/> promises, else <c>null</c>. The SDK lets a strategy win over every
    /// consistency level, the client's own included, for each read and query.
    /// <list type="bullet">
    /// <item><c>Eventual</c> reads any one replica; <c>LatestCommitted</c> is a Bounded Staleness read in
    /// the region that answers. Neither sends the session token the write-path round trip obtained.</item>
    /// <item><c>Session</c> is as good as its token, and in gateway mode the SDK sends one only where the
    /// consistency level itself is Session. On a Strong account it would weaken the reads there.</item>
    /// <item><c>GlobalStrong</c> and <c>LastCommittedSingleWriteRegion</c> (the latest version, read in
    /// the write region) are at least as strong as Session.</item>
    /// </list>
    /// A strategy this list does not know counts as weakening. The strategy cannot be corrected per
    /// request: a client with <c>AllowBulkExecution</c> rejects request options that carry one.
    /// </summary>
    private ReadConsistencyStrategy? WeakeningReadStrategy(ConsistencyLevel? level) => _client.ClientOptions?.ReadConsistencyStrategy switch
    {
        null or ReadConsistencyStrategy.GlobalStrong or ReadConsistencyStrategy.LastCommittedSingleWriteRegion => null,
        ReadConsistencyStrategy.Session when level != ConsistencyLevel.Strong || _client.ClientOptions.ConnectionMode != ConnectionMode.Gateway => null,
        var weakening => weakening
    };

    /// <summary>
    /// Provisioning's check that the account and the client can honour the store's contract. Two
    /// things are established, both from the account's own properties:
    /// <list type="bullet">
    /// <item>reads run at Session or Strong consistency (the level and the client's read strategy
    /// <see cref="ReadsAreSessionConsistentAsync"/> decides on). Below Session a read carries no
    /// session token, so after the write-path round trip only ABSENCE is authoritative:
    /// <see cref="LoadCurrentAsync"/> can hand recovery, a failure signal or a resume a ledger
    /// older than the last acknowledged write (missing the breadcrumb a response matches, or still
    /// Suspended), and a ledger its server ttl hides fails as unreadable instead of reading as
    /// absent;</item>
    /// <item>the account has one write region. With several there is no single authoritative write
    /// path: two regions can each accept the same ETag-fenced lease write, and the account
    /// resolves them last-writer-wins after both workers have run.</item>
    /// </list>
    /// A configuration that fails either — or an account that cannot be read, which establishes
    /// neither — is REFUSED, because the store would promise more than the account can deliver.
    /// The first operation throws, and so does every later one until the configuration is fixed
    /// (provisioning is not latched by a refusal, so each operation reads the account again). The
    /// host start asks the same question first (<see cref="IFlowStateStoreStartupProbe"/>). With
    /// <see cref="CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration"/> it is a warning
    /// only, best effort: for the emulator (its account default is Eventual, and a client override
    /// can only weaken an account's level) and for tests.
    /// </summary>
    private async Task EnsureAccountConfigurationAsync(CancellationToken cancellationToken)
    {
        if (await FindAccountDefectAsync(cancellationToken).ConfigureAwait(false) is { } refusal)
            throw new InvalidOperationException(refusal);
    }

    /// <summary>
    /// The host-start half of <see cref="ProvisionAsync"/>'s refusals: the account, the container and the
    /// client's serializer. The flow starter publishes first and tolerates store faults after the publish, so
    /// a refusal that only the first operation raises lets every start be accepted, and its job fail in the
    /// workers until it is dead-lettered. Asked here, it fails the start, where a deploy sees it.
    /// <para>
    /// It only reads: a missing database or container is created at first use. And only a refusal throws; an
    /// account or container that cannot be read within <see cref="StartupProbeBudget"/> is logged and verified
    /// by the store's first operation instead, so an unreachable Cosmos DB never keeps a host from starting.
    /// </para>
    /// </summary>
    async Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
    {
        // Asks nobody, so what it throws is no outage.
        ValidateHostSerializer();

        string? refusal;
        try
        {
            refusal = await BoundedCall.RunAsync<string?>(
                async token => await FindAccountDefectAsync(token).ConfigureAwait(false)
                    ?? FindContainerDefect(await ReadContainerAsync(token).ConfigureAwait(false)),
                StartupProbeBudget,
                "The read of the Cosmos DB account and the durable-flow container",
                cancellationToken,
                Clock).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger: _logger, Error: ex, Container: _options.ContainerName), static state => state.Logger?.LogWarning(
                state.Error,
                "The Cosmos DB durable-flow store could not check its account and its container '{Container}' while the host started; both are verified by the store's first operation instead.",
                state.Container));
            return;
        }

        if (refusal is not null)
            throw new InvalidOperationException(refusal);
    }

    /// <summary>Longest the host start waits for the account and the container before leaving them to the first operation.</summary>
    internal static readonly TimeSpan StartupProbeBudget = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Reads the account and returns why the store refuses it, or <c>null</c> when it does not —
    /// because the configuration is supported, or because
    /// <see cref="CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration"/> turned the refusal
    /// into a warning (logged once per store). An account read that fails throws, unless that
    /// option is set.
    /// </summary>
    private async Task<string?> FindAccountDefectAsync(CancellationToken cancellationToken)
    {
        var allowUnsafe = _options.AllowUnsafeAccountConfiguration;

        AccountProperties? account = null;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            account = await _client.ReadAccountAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (allowUnsafe && !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(() => _logger?.LogDebug(
                ex,
                "Could not read the account the Cosmos DB durable-flow store runs on; its consistency level is resolved again when a read needs it."));
        }

        if (account is null && !allowUnsafe)
        {
            return
                "The Cosmos DB durable-flow store could not establish the account configuration it depends on: the CosmosClient " +
                "returned no account properties, so neither the consistency level its reads run at nor the account's write regions " +
                $"are known. {UnsafeConfigurationHint}";
        }

        var level = _client.ClientOptions?.ConsistencyLevel ?? account?.Consistency?.DefaultConsistencyLevel;
        var strategy = WeakeningReadStrategy(level);
        var writeRegions = account?.WritableRegions?.Select(static region => region.Name).ToArray() ?? [];

        List<string>? defects = null;
        if ((level is not null || strategy is not null || account is not null) && !RecordReadConsistency(level))
        {
            var reads = strategy switch
            {
                null => $"its reads run at {level?.ToString() ?? "an unknown"} consistency",
                ReadConsistencyStrategy.Session =>
                    $"the CosmosClient's {nameof(CosmosClientOptions.ReadConsistencyStrategy)} is Session, which in gateway mode reads without a " +
                    "session token on a Strong account and is then no better than Eventual",
                _ => $"the CosmosClient's {nameof(CosmosClientOptions.ReadConsistencyStrategy)} is {strategy}, which wins over every consistency level"
            };
            var remedy = strategy is null
                ? "Run the account, or the CosmosClient's ConsistencyLevel, at Session or Strong"
                : "Leave it unset on the client, and set it on those of your own requests that can take an older copy";
            (defects ??= []).Add(
                $"{reads}, but the store needs Session or Strong. " +
                "Below Session a read can lag the store's own acknowledged writes: recovery, failure signals and resumes may act on an " +
                "older copy of a flow's ledger, and a ledger hidden by its server TTL fails as unreadable instead of reading as absent. " +
                remedy);
        }

        if (writeRegions.Length > 1)
        {
            (defects ??= []).Add(
                $"the account accepts writes in {writeRegions.Length} regions ({string.Join(", ", writeRegions)}), but the store needs a single write region. " +
                "An ETag-fenced write that succeeds in one region does not exclude the same write succeeding in another, so two workers can " +
                "hold the same execution lease and run the same flow at once. Use an account with one write region");
        }

        if (defects is null)
            return null;

        var description = string.Join("; and ", defects);
        if (!allowUnsafe)
            return $"The Cosmos DB durable-flow store cannot run on this account configuration: {description}. {UnsafeConfigurationHint}";

        // Once per store: the check runs at host start and again with every provisioning attempt
        // until one succeeds, and a container that cannot be read yet would repeat the line.
        if (Interlocked.Exchange(ref _unsafeConfigurationWarned, 1) == 0)
        {
            SafeLog.Try(() => _logger?.LogWarning(
                "The Cosmos DB durable-flow store is running on an account configuration it refuses by default ({Option} is set): {Defects}.",
                $"{nameof(CosmosDurableFlowOptions)}.{nameof(CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration)}",
                description));
        }

        return null;
    }

    private const string UnsafeConfigurationHint =
        $"{nameof(CosmosDurableFlowOptions)}.{nameof(CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration)} turns this refusal into a " +
        "warning; it is meant for the Cosmos DB emulator and for tests, and leaves the store without the guarantee it names.";

    /// <summary>The read of a load. A throttled one is waited out: given up, it costs the wake-up a delivery attempt.</summary>
    private Task<CosmosFlowStateDocument?> ReadDocumentAsync(Container container, string flowId, CancellationToken cancellationToken)
        => RideOutRefusalsAsync(() => ReadDocumentOnceAsync(container, flowId, cancellationToken), cancellationToken);

    private static async Task<CosmosFlowStateDocument?> ReadDocumentOnceAsync(Container container, string flowId, CancellationToken cancellationToken)
    {
        try
        {
            var response = await container.ReadItemAsync<CosmosFlowStateDocument>(
                flowId,
                new PartitionKey(flowId),
                cancellationToken: cancellationToken).ConfigureAwait(false);
            return AsUtc(response.Resource);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
        {
            // Sub-status 0 is the only 404 that CAN mean "no such item". Cosmos also answers 404
            // for conditions where the ledger still exists — 1002 ReadSessionNotAvailable (the
            // replicas in reach are behind the session token this client already holds, surfaced
            // once the SDK's session retries exhaust) and 1003/1004 (container/database
            // recreated). Read as null, those would silently drop a live run's only wake-up;
            // thrown, they route the delivery through retry/dead-letter. Sub-status 0 is still
            // only what one replica says, which is why LoadAsync confirms it on the write path.
            // (DynamoDB pins this contract point with ConsistentRead and MongoDB with primary
            // reads; Cosmos cannot strengthen a read per request.)
            return null;
        }
    }

    /// <summary>
    /// Normalizes the document's instants to <see cref="DateTimeKind.Utc"/> once, as it is read, so
    /// every comparison below is against the same instant <see cref="DateTime.UtcNow"/> names.
    /// <see cref="DateTime"/> comparison ignores <see cref="DateTime.Kind"/>: a host serializer set
    /// to local time zone handling (Newtonsoft <c>DateTimeZoneHandling.Local</c>) hands back
    /// <see cref="DateTimeKind.Local"/> values carrying LOCAL ticks. On a UTC−5 host a live
    /// 60-second lease would compare as five hours expired, and a second worker would acquire it
    /// and run the same flow while its holder's renewals keep failing.
    /// </summary>
    private static CosmosFlowStateDocument AsUtc(CosmosFlowStateDocument document)
    {
        document.ExpiresAtUtc = DurableFlowStoreShared.AsUtc(document.ExpiresAtUtc);
        document.UpdatedAtUtc = DurableFlowStoreShared.AsUtc(document.UpdatedAtUtc);
        document.LeaseExpiresAtUtc = DurableFlowStoreShared.AsUtc(document.LeaseExpiresAtUtc);
        return document;
    }

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        RefuseUnaddressableId(flowId);
        // Also without a budget: a ledger that cannot be serialized is refused before anything is published.
        var stateJson = SerializeForWrite(flowId, state);
        if (_options.MaxStateBytes is not null)
            _ = MeasureBounded(flowId, CreateDocument(flowId, stateJson, state.Revision, ttl, DateTime.UtcNow));
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var revision = state.Revision;
        var document = CreateDocument(flowId, SerializeForWrite(flowId, state), revision, ttl, DateTime.UtcNow);
        MeasureWrite(flowId, state, document);
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);
        try
        {
            return await RideOutRefusalsAsync(
                () => CreateLedgerAsync(container, flowId, document.StateJson, revision, ttl, cancellationToken),
                cancellationToken).ConfigureAwait(false);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.RequestEntityTooLarge)
        {
            throw OverTheServicesLimit(flowId, document);
        }
    }

    private async Task<bool> CreateLedgerAsync(
        Container container,
        string flowId,
        string stateJson,
        long revision,
        TimeSpan ttl,
        CancellationToken cancellationToken)
    {
        // Bounded retry: documents carry native Cosmos TTL alongside the logical ExpiresAtUtc, so
        // the server's TTL sweep can physically purge an expired document between our create's
        // 409 and the follow-up read (or the conditional replace). A vanished conflicting
        // document means the slot is free — create again — not that a live competitor won.
        // The short growing delay lets one purge cycle finish instead of burning all attempts
        // inside the same inconsistency window (the Linux emulator is markedly worse here than
        // the service, but the race itself is real on both).
        for (var attempt = 0; attempt < 4; attempt++)
        {
            if (attempt > 0)
                await Task.Delay(TimeSpan.FromMilliseconds(50 * attempt), cancellationToken).ConfigureAwait(false);

            var now = DateTime.UtcNow;
            var document = CreateDocument(flowId, stateJson, revision, ttl, now);
            try
            {
                await container.CreateItemAsync(document, new PartitionKey(flowId), cancellationToken: cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.Conflict)
            {
                try
                {
                    var current = await container.ReadItemAsync<CosmosFlowStateDocument>(
                        flowId,
                        new PartitionKey(flowId),
                        cancellationToken: cancellationToken).ConfigureAwait(false);
                    // Replaced only when its expiry is well-formed and elapsed: a document without
                    // one is a corrupt ledger that is still present, not a free slot (DynamoDB's
                    // condition refuses the same create). A live one can also be this very ledger,
                    // when the client sent a create again whose answer was lost. "Exists" is harmless
                    // for it: every caller then loads the ledger, finds its own start in it, and goes
                    // on as if it had just created it.
                    if (AsUtc(current.Resource).ExpiresAtUtc is not { } currentExpiry || currentExpiry > now)
                        return false;

                    await container.ReplaceItemAsync(
                        document,
                        flowId,
                        new PartitionKey(flowId),
                        new ItemRequestOptions { IfMatchEtag = current.ETag },
                        cancellationToken).ConfigureAwait(false);
                    return true;
                }
                catch (CosmosException retryEx) when (retryEx.StatusCode == HttpStatusCode.PreconditionFailed)
                {
                    // The ETag moved under us. That is either a live writer winning the id or the
                    // TTL purge touching the expired document; only the next read can tell them
                    // apart, so retry instead of conceding — a live occupant surfaces as an
                    // unexpired read (false) on the next attempt, a purged one as a clean create.
                    continue;
                }
                catch (CosmosException retryEx) when (retryEx.StatusCode == HttpStatusCode.NotFound)
                {
                    // The expired document was TTL-purged after our 409 — the id is free again.
                    continue;
                }
            }
        }

        return false;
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
        // Taken with the JSON that carries it: the passes below can be seconds apart, and a ledger
        // whose stored revision differs from the one inside its JSON cannot be loaded again.
        var revision = state.Revision;
        var now = DateTime.UtcNow;
        var document = CreateDocument(flowId, SerializeForWrite(flowId, state), revision, ttl, now);
        if (leaseId is not null)
            (document.LeaseId, document.LeaseExpiresAtUtc) = (leaseId, now);
        MeasureWrite(flowId, state, document);
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);
        var sent = new StrongBox<bool>();
        try
        {
            return await RideOutRefusalsAsync(
                () => ReplaceLedgerAsync(container, flowId, document.StateJson, revision, expectedRevision, ttl, leaseId, sent, cancellationToken),
                cancellationToken).ConfigureAwait(false);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.RequestEntityTooLarge)
        {
            throw OverTheServicesLimit(flowId, document);
        }
    }

    /// <summary>
    /// One pass of a checkpoint. <paramref name="sent"/> outlives the pass: once a replace has left for
    /// the service, the ledger a later read finds can be that replace (see <see cref="IsThisCheckpoint"/>).
    /// </summary>
    private async Task<bool> ReplaceLedgerAsync(
        Container container,
        string flowId,
        string stateJson,
        long revision,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId,
        StrongBox<bool> sent,
        CancellationToken cancellationToken)
    {
        for (var attempt = 0; ; attempt++)
        {
            var now = DateTime.UtcNow;
            try
            {
                var current = await container.ReadItemAsync<CosmosFlowStateDocument>(
                    flowId,
                    new PartitionKey(flowId),
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                var document = AsUtc(current.Resource);
                if (sent.Value && IsThisCheckpoint(document, stateJson, revision, leaseId))
                    return true;
                // Positive form, so a document without an expiry is not live either.
                if (!(document.ExpiresAtUtc > now) || document.Revision != expectedRevision)
                    return false;
                // Positive form (SQL-sibling parity: `lease_id = @lease_id AND lease_expires_at_utc > now()`
                // is false for NULL). The negated `LeaseExpiresAtUtc <= now` is ALSO false for a null
                // deadline, so it would let a document with a lease id and no expiry pass the fence.
                if (leaseId is not null && !(document.LeaseId == leaseId && document.LeaseExpiresAtUtc > now))
                    return false;
                if (attempt == MaxCheckpointAttempts)
                    return false;

                document.StateJson = stateJson;
                document.ExpiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl);
                document.UpdatedAtUtc = now;
                document.Revision = revision;
                document.Ttl = CosmosTtlSeconds(ttl);
                sent.Value = true;
                await container.ReplaceItemAsync(
                    document,
                    flowId,
                    new PartitionKey(flowId),
                    new ItemRequestOptions { IfMatchEtag = current.ETag },
                    cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
            {
                // Sub-status 0 only (LoadAsync's discriminator, for the same reason): a 404/1002
                // ReadSessionNotAvailable from a lagging replica names a ledger that still exists.
                // Reported as "gone", it would make the lease mark itself lost and the delivery
                // redeliver, and the step's already-performed side effect would run a second time.
                // Letting the other sub-statuses throw routes the delivery through retry instead.
                return false;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed)
            {
                // Lease acquire/renew/release patch the document's lease fields and change its
                // ETag without changing the ledger revision. Re-read and retry so that benign
                // race is not reported as a lost execution lease; a real state race fails the
                // revision check above. The write that moved the ETag can also be this one.
            }
        }
    }

    /// <summary>
    /// Replaces one checkpoint attempts before a run of lost ETag races ends it. The read behind the
    /// last one still tells whether that replace was applied after all.
    /// </summary>
    private const int MaxCheckpointAttempts = 4;

    /// <summary>
    /// Whether the document found after a refused replace is what that replace sent. In gateway mode
    /// the SDK sends a write again after a dropped connection, without knowing whether the service had
    /// applied it, and the copy of an applied one meets the ETag its first copy moved. Taken for
    /// another writer's ledger, that would end the execution. After the checkpoint that marks a step as
    /// waiting, the step's request is not sent yet, and the next execution would wait the whole step
    /// timeout for an answer nobody was asked for.
    /// <para>
    /// The JSON carries the revision and the time stamp of its own write, so an equal one is this
    /// write. The lease has to be this execution's still: once another worker holds it, that worker
    /// runs the flow on from this checkpoint.
    /// </para>
    /// </summary>
    private static bool IsThisCheckpoint(CosmosFlowStateDocument document, string stateJson, long revision, string? leaseId)
        => document.Revision == revision
           && string.Equals(document.StateJson, stateJson, StringComparison.Ordinal)
           && (leaseId is null || document.LeaseId == leaseId);

    /// <summary>
    /// Runs one request — a ledger write, a load's read, or the question
    /// <see cref="ExistsOnWritePathAsync"/> asks — and runs it again while it is refused without having
    /// been carried out. There are two such refusals:
    /// <list type="bullet">
    /// <item>503/21015, no primary. While a partition's primary moves (a failover, an upgrade), the SDK
    /// refreshes the addresses once and, finding none, fails the request within moments, before sending
    /// anything. No other region can take it: the store runs on one write region.</item>
    /// <item>429, too many requests: the container is over its throughput. The service answers so before it
    /// changes anything, and says when to come back. The SDK has waited and repeated the request nine times
    /// by then, unless the application has configured the client otherwise.</item>
    /// </list>
    /// <para>
    /// Letting either through costs far more than the wait. A checkpoint that throws abandons the
    /// execution, and the redelivery runs the finished step's body again, which on a throttled container is
    /// more load still. Any of the others spends a delivery attempt when it throws, and a transport that
    /// redelivers at once (Azure Service Bus, five attempts by default) can spend them all inside one
    /// failover or busy spell and dead-letter the run's only wake-up.
    /// </para>
    /// <para>
    /// These two only: any other failure may follow a write the service applied. The WHOLE request is
    /// repeated, a write's reads included, so revision, expiry, lease and ETag are judged afresh on every
    /// pass. Renewals and releases stay out of it: the engine retries a failed renewal itself until the
    /// lease deadline, and a lease nobody released expires.
    /// </para>
    /// </summary>
    private async Task<T> RideOutRefusalsAsync<T>(Func<Task<T>> request, CancellationToken cancellationToken)
    {
        var startedAt = Clock.GetTimestamp();
        for (var failures = 1; ; failures++)
        {
            TimeSpan notBefore;
            try
            {
                return await request().ConfigureAwait(false);
            }
            catch (CosmosException ex) when (
                WasNotCarriedOut(ex)
                && Clock.GetElapsedTime(startedAt) + (ex.RetryAfter ?? TimeSpan.Zero) < RefusalRetryBudget)
            {
                notBefore = ex.RetryAfter ?? TimeSpan.Zero;
            }

            // The growing, jittered pause comes on top of the service's own, which it hands to every caller alike.
            await Task.Delay(
                notBefore + AsyncResponseRetry.Backoff(failures, TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(2)),
                Clock,
                cancellationToken).ConfigureAwait(false);
        }
    }

    private static bool WasNotCarriedOut(CosmosException exception)
        => exception.StatusCode == HttpStatusCode.TooManyRequests
           || (exception.StatusCode == HttpStatusCode.ServiceUnavailable && exception.SubStatusCode == PrimaryNotFoundSubStatus);

    /// <summary>Sub-status of the SDK's 503 for a request that found no primary replica (<c>Server_PrimaryNotFound</c>).</summary>
    private const int PrimaryNotFoundSubStatus = 21015;

    /// <summary>
    /// How long <see cref="RideOutRefusalsAsync"/> keeps trying, counted from the first try; past it, or when the
    /// service asks for a longer pause than is left, the refusal surfaces.
    /// </summary>
    internal static readonly TimeSpan RefusalRetryBudget = TimeSpan.FromSeconds(15);

    /// <summary>
    /// The clock of <see cref="RideOutRefusalsAsync"/>'s waits and of the host-start check's limit (test seam).
    /// Expiry and lease comparisons do not use it; see the time-authority note on this class.
    /// </summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => RideOutRefusalsAsync(
            () => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken),
            cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);
        for (var attempt = 0; attempt < 4; attempt++)
        {
            try
            {
                var current = await ReadLeaseAsync(container, flowId, cancellationToken).ConfigureAwait(false);
                if (current is null || current.LeaseId != leaseId)
                    return;

                // Every write refreshes _ts — the anchor the server-side TTL counts from — so
                // re-persisting the stored full-window ttl would restart the physical-retention
                // countdown and decouple it from the logical ExpiresAtUtc. Rewrite it from the
                // remaining logical window instead. (Checkpoints recompute both together in
                // TryUpdateAsync; only the lease paths write without moving ExpiresAtUtc.)
                // A document without an expiry keeps its ttl untouched: there is no logical window
                // to realign to, and collapsing it would have the purge destroy a corrupt ledger an
                // operator still has to inspect.
                //
                // The fields are removed, not set to null: the SDK writes a patch value through the
                // host's serializer, and one that asks a value for its type fails on a null. With
                // such a serializer every other write works and each release would fail, so the
                // next wake-up would wait the dead lease out. A remove fails on a path that is not
                // there, so only what the ETag-fenced read has seen is removed.
                List<PatchOperation> operations = [PatchOperation.Remove(LeaseIdPath)];
                if (current.LeaseExpiresAtUtc is not null)
                    operations.Add(PatchOperation.Remove(LeaseExpiresAtPath));
                if (current.ExpiresAtUtc is { } expiresAtUtc)
                    operations.Add(PatchOperation.Set(TtlPath, CosmosTtlSeconds(expiresAtUtc, DateTime.UtcNow)));
                await PatchLeaseAsync(container, flowId, current.ETag, operations, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
            {
                return;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed)
            {
            }
        }
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);

        // The same projecting point query the lease writes read through, so stateJson never
        // crosses the wire — and, unlike them, nothing here is compared with a clock: an expired
        // lease nobody has taken over must keep reading as the same lease, because the engine's
        // proof of a live holder is that two observations DIFFER. Whether it has lapsed stays
        // UpdateLeaseAsync's call.
        //
        // That proof only holds when each observation is at least as new as the moment it was
        // asked for. A waiting delivery runs in a process that never received the holder's
        // session token, so a bare query may be served by a lagging replica: a baseline older
        // than the wait makes a renewal written BEFORE the delivery arrived look like one written
        // while it waited, and the delivery is acknowledged as a duplicate of a holder that may
        // already be dead. The write-path round trip first pins the query to the write region's
        // progress as of now (and answers absence authoritatively, without the query).
        if (!await ExistsOnWritePathAsync(container, flowId, cancellationToken).ConfigureAwait(false))
            return FlowLeaseObservation.Unheld;

        try
        {
            var current = await RideOutRefusalsAsync(
                () => ReadLeaseAsync(container, flowId, cancellationToken),
                cancellationToken).ConfigureAwait(false);
            return DurableFlowStoreShared.LeaseObservation(current?.LeaseId, current?.LeaseExpiresAtUtc);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
        {
            return FlowLeaseObservation.Unheld;
        }
    }

    /// <summary>
    /// How often <see cref="LoadAsync"/> re-asks the write path when it reports the ledger present
    /// and the follow-up read still answers 404, before it gives up proving absence.
    /// </summary>
    private const int MaxAbsenceConfirmations = 3;

    /// <summary>
    /// An <c>If-Match</c> value no document can carry (service ETags are quoted GUIDs, and the
    /// wildcard is <c>*</c>), so the conditional patch below can never apply.
    /// </summary>
    internal const string NeverMatchingEtag = "\"asyncresponse-consistency-barrier\"";

    // Inert even if it could apply: no reader or writer of the ledger document knows this path.
    private const string BarrierPath = "/consistencyBarrier";

    /// <summary>
    /// Asks the container's WRITE path whether the ledger document exists, with a conditional
    /// patch whose precondition cannot hold. Writes are served by the partition's write-region
    /// primary, never by a lagging read replica: 404 (sub-status 0) there is an authoritative
    /// "no such item", and 412 means the document exists. Nothing is ever written.
    /// <para>
    /// The 412 has a second effect the callers depend on. The SDK records the session token of a
    /// 412/409/404 response exactly as it does a successful one (StoreClient and
    /// GatewayStoreModel both capture it), so after this call the client's session token for the
    /// partition is at least the write region's progress as of now, and under Session consistency
    /// the NEXT read from this client cannot be served by a replica behind it — it is current, or
    /// it fails with 404/1002, which every path here lets throw.
    /// </para>
    /// <para>
    /// What that guarantees, by the client's effective consistency level: Strong reads, and
    /// Bounded Staleness reads served from the write region, were already current; Session (the
    /// account default) is made current by the token; Bounded Staleness read from another
    /// region, Consistent Prefix and Eventual send no session token on reads, so only the absence
    /// answer is authoritative there and the following read can still lag. An account with
    /// multiple WRITE regions has no single authoritative write path (it already lets two regions
    /// win the same ETag-fenced lease write and resolves them last-writer-wins), so none of this
    /// holds on one. Provisioning therefore refuses both — everything below Session, and more than
    /// one write region (<see cref="EnsureAccountConfigurationAsync"/>) — unless
    /// <see cref="CosmosDurableFlowOptions.AllowUnsafeAccountConfiguration"/> says otherwise. The
    /// cost is one extra bodiless request, on the three decision paths only
    /// (absence or expiry in <see cref="LoadAsync"/>, every <see cref="ObserveLeaseAsync"/>, every
    /// <see cref="LoadCurrentAsync"/>) — never on a plain load that found a live document.
    /// </para>
    /// </summary>
    private Task<bool> ExistsOnWritePathAsync(Container container, string flowId, CancellationToken cancellationToken)
        => RideOutRefusalsAsync(() => AskWritePathAsync(container, flowId, cancellationToken), cancellationToken);

    private static async Task<bool> AskWritePathAsync(Container container, string flowId, CancellationToken cancellationToken)
    {
        try
        {
            await container.PatchItemAsync<CosmosFlowStateDocument>(
                flowId,
                new PartitionKey(flowId),
                [PatchOperation.Set(BarrierPath, 0)],
                new PatchItemRequestOptions { IfMatchEtag = NeverMatchingEtag, EnableContentResponseOnWrite = false },
                cancellationToken).ConfigureAwait(false);
            // Unreachable against the service; a patch that applied still proves the document exists.
            return true;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed)
        {
            return true;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
        {
            return false;
        }
    }

    // JSON-pointer paths of the lease fields, matching CosmosFlowStateDocument's property names.
    private const string LeaseIdPath = "/leaseId";
    private const string LeaseExpiresAtPath = "/leaseExpiresAtUtc";
    private const string TtlPath = "/ttl";

    /// <summary>
    /// The lease-relevant slice of one ledger document, read with a projecting point query so a
    /// lease acquire, heartbeat, or release never transfers <c>stateJson</c>. A point read has no
    /// projection: with one, and a replace of the document after it, every renewal of an idle
    /// execution (default: each 20 seconds) would move the whole ledger over the wire twice. With
    /// this query and the conditional patches below, lease maintenance costs O(lease fields) on
    /// the wire regardless of ledger size. RU cost still depends on the service's accounting for
    /// the loaded document; measure it (docs/durable-flow-state-stores.md).
    /// <para>
    /// Only the SQL text is shared; every call builds its own <see cref="QueryDefinition"/>. That
    /// is a mutable parameter bag: <c>WithParameter</c> replaces the named parameter in place and
    /// returns the same instance. A shared one would hand concurrent lease operations each
    /// other's ids: flow A's query could execute with <c>@id = B</c> under A's partition key,
    /// return no document, and fail a healthy renewal (which abandons and replays the run).
    /// </para>
    /// </summary>
    private const string LeaseProjectionSql =
        "SELECT c.id, c._etag, c.expiresAtUtc, c.revision, c.leaseId, c.leaseExpiresAtUtc FROM c WHERE c.id = @id";

    private static async Task<CosmosLeaseProjection?> ReadLeaseAsync(Container container, string flowId, CancellationToken cancellationToken)
    {
        using var iterator = container.GetItemQueryIterator<CosmosLeaseProjection>(
            new QueryDefinition(LeaseProjectionSql).WithParameter("@id", flowId),
            // The filter is on `id`, which consistent mode always indexes, and TTL admits no container
            // without an index. Scans are allowed all the same (EnableScanInQuery): one would cover a
            // single document, and a query that is refused would fail every acquire, renewal, release
            // and observation.
            requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(flowId), MaxItemCount = 1, EnableScanInQuery = true });
        while (iterator.HasMoreResults)
        {
            var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            foreach (var projection in page)
            {
                if (string.IsNullOrEmpty(projection.ETag))
                {
                    // The fence for every lease write. A projection without it cannot be acted
                    // on safely, and silently treating it as "not held" would let the executor
                    // acknowledge a wake-up as a duplicate against a run nobody holds.
                    throw new InvalidOperationException(
                        $"The Cosmos DB durable-flow store's lease query for '{flowId}' returned no _etag; the registered serializer does not surface system properties, so lease writes cannot be fenced.");
                }

                projection.ExpiresAtUtc = DurableFlowStoreShared.AsUtc(projection.ExpiresAtUtc);
                projection.LeaseExpiresAtUtc = DurableFlowStoreShared.AsUtc(projection.LeaseExpiresAtUtc);
                return projection;
            }
        }

        return null;
    }

    /// <summary>
    /// A conditional partial update of the lease fields: fenced by the projection's ETag, with
    /// no document content in the response (there is nothing the caller reads back).
    /// </summary>
    private static Task PatchLeaseAsync(
        Container container,
        string flowId,
        string etag,
        IReadOnlyList<PatchOperation> operations,
        CancellationToken cancellationToken)
        => container.PatchItemAsync<CosmosFlowStateDocument>(
            flowId,
            new PartitionKey(flowId),
            operations,
            new PatchItemRequestOptions { IfMatchEtag = etag, EnableContentResponseOnWrite = false },
            cancellationToken);

    /// <summary>Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>).</summary>
    bool IFlowStoreFaults.IsOutage(Exception error) => error switch
    {
        CosmosException { StatusCode: HttpStatusCode.RequestTimeout or HttpStatusCode.Gone or HttpStatusCode.TooManyRequests or (HttpStatusCode)449 or >= HttpStatusCode.InternalServerError } => true,
        CosmosException { StatusCode: HttpStatusCode.NotFound, SubStatusCode: 1002 } => true, // the region has not caught up with the session
        CosmosException { StatusCode: HttpStatusCode.Forbidden, SubStatusCode: 3 or 1008 } => true, // the account's write region is moving
        _ => error is HttpRequestException or OperationCanceledException // a cancellation is the client's own time limit
    };

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);

        try
        {
            await container.DeleteItemAsync<CosmosFlowStateDocument>(
                flowId,
                new PartitionKey(flowId),
                cancellationToken: cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
        {
            return false;
        }
    }

    /// <summary>
    /// Refuses an id that a client in gateway mode cannot address. The SDK puts the id into the request's path without
    /// escaping it once more, so the service reads <c>%2F</c> as the character it stands for, and <c>..</c> as a step
    /// back in the path. A create has the id in its body and goes through: the run would exist, and every other request
    /// would ask for something else. "No such run", or an error about the account's keys, is what comes back.
    /// </summary>
    private void RefuseUnaddressableId(string flowId)
    {
        if (_client.ClientOptions?.ConnectionMode != ConnectionMode.Gateway || !IsChangedInAPath(flowId))
            return;

        throw new ArgumentException(
            $"Flow id {DurableFlowStoreShared.Quoted(flowId)} cannot be used with a CosmosClient in gateway mode: '%' before two hexadecimal digits, and the ids '.' and '..', " +
            "mean something else in the address of a request, so the run could be created and never read again. Use another id, or a client in direct mode.",
            nameof(flowId));
    }

    private static bool IsChangedInAPath(string flowId)
    {
        if (flowId is "." or "..")
            return true;

        for (var at = flowId.IndexOf('%'); at >= 0 && at + 2 < flowId.Length; at = flowId.IndexOf('%', at + 1))
        {
            if (char.IsAsciiHexDigit(flowId[at + 1]) && char.IsAsciiHexDigit(flowId[at + 2]))
                return true;
        }

        return false;
    }

    /// <summary>The container, for a request about one run. Every request goes through here, so none is sent about another.</summary>
    private async Task<Container> GetContainerAsync(string flowId, CancellationToken cancellationToken)
    {
        RefuseUnaddressableId(flowId);
        if (!_created)
            await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        return _client.GetContainer(_options.DatabaseName, _options.ContainerName);
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
        => _created ? Task.CompletedTask : _firstUse.RunAsync(() => _created, ProvisionAsync, cancellationToken);

    private async Task ProvisionAsync(CancellationToken cancellationToken)
    {
        // First: an account the store refuses gets no database or container created on it.
        await EnsureAccountConfigurationAsync(cancellationToken).ConfigureAwait(false);

        ContainerProperties? container;
        if (_options.AutoCreateContainer)
        {
            var database = await _client.CreateDatabaseIfNotExistsAsync(
                _options.DatabaseName,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            // DefaultTimeToLive = -1 enables per-item TTL without a container-wide default.
            var properties = new ContainerProperties(_options.ContainerName, _options.PartitionKeyPath)
            {
                DefaultTimeToLive = -1,
                // No property is indexed: every write would pay for that, and nothing asks for one. This is the
                // policy for a container that needs TTL alone, which mode None does not admit.
                IndexingPolicy = new IndexingPolicy
                {
                    IndexingMode = IndexingMode.Consistent,
                    Automatic = true,
                    ExcludedPaths = { new ExcludedPath { Path = "/*" } }
                }
            };
            var response = await database.Database.CreateContainerIfNotExistsAsync(
                properties,
                _options.Throughput,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            container = response.Resource;
        }
        else
        {
            container = await ReadContainerAsync(cancellationToken).ConfigureAwait(false);
        }

        if (FindContainerDefect(container) is { } defect)
            throw new InvalidOperationException(defect);

        ValidateHostSerializer();
        _created = true;
    }

    /// <summary>The deployed container, or <c>null</c> when there is none.</summary>
    private async Task<ContainerProperties?> ReadContainerAsync(CancellationToken cancellationToken)
    {
        try
        {
            var response = await _client
                .GetContainer(_options.DatabaseName, _options.ContainerName)
                .ReadContainerAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            return response.Resource;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode is 0 or OwnerNotFoundSubStatus)
        {
            // Any other 404 does not say that there is none: 1013, for one, that it is being created.
            return null;
        }
    }

    /// <summary>Sub-status of the 404 for a container whose database does not exist.</summary>
    private const int OwnerNotFoundSubStatus = 1003;

    /// <summary>
    /// Why the store refuses its deployed container, or <c>null</c>. A missing one is no defect when the store may
    /// create it.
    /// </summary>
    private string? FindContainerDefect(ContainerProperties? container)
    {
        if (container is null)
        {
            return _options.AutoCreateContainer
                ? null
                : $"Cosmos container '{_options.ContainerName}' does not exist in database '{_options.DatabaseName}' and " +
                  $"{nameof(CosmosDurableFlowOptions.AutoCreateContainer)} is disabled. Create it with partition key " +
                  $"'{_options.PartitionKeyPath}' and TTL enabled (DefaultTimeToLive = -1).";
        }

        // The list, not the single path, whose getter throws for a container that has several.
        var paths = container.PartitionKeyPaths ?? [];
        if (paths is not [var path] || !string.Equals(path, _options.PartitionKeyPath, StringComparison.Ordinal))
        {
            return $"Cosmos container '{_options.ContainerName}' uses partition key '{string.Join(", ", paths)}', " +
                $"but '{_options.PartitionKeyPath}' is required.";
        }

        return container.DefaultTimeToLive is null
            ? $"Cosmos container '{_options.ContainerName}' does not have TTL enabled. " +
              "Enable container TTL (DefaultTimeToLive = -1) before using it for durable flows."
            : null;
    }

    /// <summary>
    /// Fails provisioning fast when a host-registered <see cref="CosmosClient"/> carries a custom
    /// serializer that does not honor the flow-state document's JSON property names.
    /// <see cref="CosmosFlowStateDocument"/> is attributed for both Newtonsoft.Json
    /// (<c>[JsonProperty]</c>) and System.Text.Json (<c>[JsonPropertyName]</c>), so the SDK's
    /// default serializer and STJ-based serializers both map correctly; a serializer honoring
    /// neither would write documents whose <c>id</c> Cosmos rejects — or, worse, whose fields
    /// silently round-trip as nulls. The probe serializes a sentinel document through the host's
    /// serializer and verifies the wire property names survive.
    /// </summary>
    private void ValidateHostSerializer()
    {
        if (_client.ClientOptions?.Serializer is not { } serializer)
            return; // The SDK default serializer honors [JsonProperty]; nothing to probe.

        var now = DateTime.UtcNow;
        using var stream = serializer.ToStream(new CosmosFlowStateDocument
        {
            Id = "asyncresponse-serializer-probe",
            FlowId = "asyncresponse-serializer-probe",
            StateJson = "{}",
            ExpiresAtUtc = now,
            UpdatedAtUtc = now,
            Revision = 0,
            LeaseId = "probe",
            LeaseExpiresAtUtc = now,
            Ttl = 1
        });
        using var probe = System.Text.Json.JsonDocument.Parse(stream);
        if (!probe.RootElement.TryGetProperty("id", out _) || !probe.RootElement.TryGetProperty("leaseExpiresAtUtc", out _))
        {
            throw new InvalidOperationException(
                $"The registered CosmosClient's serializer ({serializer.GetType().Name}) does not honor the durable-flow document's " +
                "JSON property names ('id', 'flowId', 'leaseExpiresAtUtc', ...). Flow-state documents would be written with wrong " +
                "property names and could not be read back. Configure the serializer to honor Newtonsoft.Json [JsonProperty] or " +
                "System.Text.Json [JsonPropertyName] attributes, or let the SDK use its default serializer.");
        }
    }

    private async Task<bool> UpdateLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        DurableFlowStoreShared.ValidateLeaseArgs(flowId, leaseId, leaseDuration);

        var container = await GetContainerAsync(flowId, cancellationToken).ConfigureAwait(false);
        CosmosException? lostRace = null;
        for (var attempt = 0; attempt < MaxLeaseWriteAttempts; attempt++)
        {
            // A short jittered pause after a lost ETag race, so the retry does not land in the same
            // phase of whatever write keeps winning (the holder's own checkpoint loop, typically).
            if (attempt > 0)
                await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(5, 25) * attempt), cancellationToken).ConfigureAwait(false);

            var now = DateTime.UtcNow;
            try
            {
                var document = await ReadLeaseAsync(container, flowId, cancellationToken).ConfigureAwait(false);
                // Positive form, so a document without an expiry is not live either.
                if (document is null || document.ExpiresAtUtc is not { } expiresAtUtc || expiresAtUtc <= now || document.Revision is null)
                    return false;
                if (acquire)
                {
                    if (document.LeaseId is not null && document.LeaseId != leaseId && document.LeaseExpiresAtUtc > now)
                        return false;
                }
                else if (!(document.LeaseId == leaseId && document.LeaseExpiresAtUtc > now))
                {
                    // Positive form: a renewal needs a live deadline, and a null one is not live.
                    return false;
                }

                // Same _ts realignment as ReleaseLeaseAsync: a lease heartbeat writes the
                // document without moving ExpiresAtUtc, so it must not restart the server TTL's
                // full retention window.
                await PatchLeaseAsync(
                    container,
                    flowId,
                    document.ETag,
                    [
                        PatchOperation.Set(LeaseIdPath, leaseId),
                        PatchOperation.Set(LeaseExpiresAtPath, DurableFlowStoreShared.AddSaturating(now, leaseDuration)),
                        PatchOperation.Set(TtlPath, CosmosTtlSeconds(expiresAtUtc, now))
                    ],
                    cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.SubStatusCode == 0)
            {
                return false;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed)
            {
                lostRace = ex;
            }
        }

        // Every attempt got past the checks above, so every read showed the document live and —
        // for a renewal — the lease ours and live; each patch just lost its ETag race. The lease
        // paths are read-then-patch, so any write to the document moves the ETag between them,
        // and the most frequent writer is the holder itself: its checkpoints (per step, per
        // SetValueAsync, per progress report) are replaces of the same document. `false` is final
        // to the engine — the execution is abandoned as having lost its lease — while an exception
        // is retried on its short backoff until the lease deadline, which also breaks a phase
        // lock between the two loops. So a renewal reports contention, not loss. An acquire keeps
        // `false`: it holds nothing yet, and the delivery retries anyway.
        if (!acquire)
        {
            throw new InvalidOperationException(
                $"The Cosmos DB durable-flow store could not renew the execution lease of '{flowId}': the lease was held by " +
                $"'{leaseId}' and live on every read, but each of {MaxLeaseWriteAttempts} conditional patches lost its ETag race " +
                "to a concurrent write of the ledger document (typically the holder's own checkpoints). Retry the renewal.",
                lostRace);
        }

        return false;
    }

    /// <summary>
    /// Read-then-patch attempts one lease acquire or renewal makes before a run of lost ETag races
    /// ends it (see <see cref="UpdateLeaseAsync"/> for how each ends).
    /// </summary>
    private const int MaxLeaseWriteAttempts = 4;

    /// <summary>
    /// The ledger's JSON for a write, refused when it is over the budget by itself: a cheap first check, since the
    /// document can only be larger. The size of the write is recorded by <see cref="MeasureWrite"/>.
    /// </summary>
    private string SerializeForWrite(string flowId, FlowState state)
        => DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "Cosmos DB");

    /// <summary>
    /// Measures a write as the document that Cosmos will receive, once for all its passes: refuses one over the budget,
    /// and records the size for the ledger-growth warning and the checkpoint metric. All three have to judge the same
    /// bytes. By the ledger's own JSON the warning would come after the refusal, and an operator would set the budget by
    /// a metric that is too small. What the document can still differ by is a few digits of its instants.
    /// </summary>
    private void MeasureWrite(string flowId, FlowState state, CosmosFlowStateDocument document)
    {
        var size = MeasureBounded(flowId, document);
        FlowStateSize.Record(state, size);
        if (AsyncResponseDiagnostics.FlowStateCheckpointsMeasured)
            AsyncResponseDiagnostics.RecordFlowStateCheckpoint("Cosmos DB", size);
    }

    /// <summary>
    /// Whether the document of this ledger can be large enough for the growth warning: a serializer writes six bytes at
    /// most for one byte of it (<c>\u0022</c> for a quote). Small ledgers, which most are, need no measurement at a load.
    /// </summary>
    private bool MayReachTheWarning(string stateJson)
        => _options.EffectiveLedgerSizeWarningBytes is { } threshold && stateJson.Length * 6L + 16 * 1024 >= threshold;

    /// <summary>The service has refused a ledger that the budget lets through, or that no budget holds. The engine knows by the type that no retry helps.</summary>
    private FlowStateTooLargeException OverTheServicesLimit(string flowId, CosmosFlowStateDocument document)
        => new(flowId, MeasureDocumentBytes(document), MaxItemBytes, "Cosmos DB service's own limit for an item, which works like a");

    /// <summary>
    /// Enforces <see cref="CosmosDurableFlowOptions.MaxStateBytes"/> on the document as Cosmos
    /// will receive it. The ledger travels inside the document as a string value, so every quote
    /// and backslash in it is escaped again: a 1.2 MB ledger made of escaped quotes is a 2.4 MB
    /// document, accepted by the check of the ledger alone and refused by Cosmos's 2 MB item cap on
    /// every retry. Measured through the host's own serializer when one is registered (its escaping
    /// and property naming are what go on the wire), else through the SDK default's
    /// Newtonsoft-based shape.
    /// </summary>
    private long MeasureBounded(string flowId, CosmosFlowStateDocument document)
    {
        var size = MeasureDocumentBytes(document);
        return size > _options.MaxStateBytes
            ? throw new FlowStateTooLargeException(flowId, size, _options.MaxStateBytes.Value, "Cosmos DB")
            : size;
    }

    private long MeasureDocumentBytes(CosmosFlowStateDocument document)
    {
        if (_client.ClientOptions?.Serializer is { } serializer)
        {
            using var stream = serializer.ToStream(document);
            if (stream.CanSeek)
                return stream.Length;

            long total = 0;
            var buffer = ArrayPool<byte>.Shared.Rent(16 * 1024);
            try
            {
                int read;
                while ((read = stream.Read(buffer, 0, buffer.Length)) > 0)
                    total += read;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            return total;
        }

        return MeasureDefaultDocumentBytes(document, _client.ClientOptions?.SerializerOptions);
    }

    // The SDK's default wire shape, written as scalars rather than by reflecting over the
    // document. JsonTextWriter preserves Newtonsoft's escaping/date rules without IL2026/3050.
    internal static long MeasureDefaultDocumentBytes(CosmosFlowStateDocument document, CosmosSerializationOptions? options = null)
    {
        using var text = new Utf8Counter();
        using var writer = new JsonTextWriter(text) { Formatting = options?.Indented == true ? Formatting.Indented : Formatting.None };
        writer.WriteStartObject();
        writer.WritePropertyName("id"); writer.WriteValue(document.Id);
        writer.WritePropertyName("flowId"); writer.WriteValue(document.FlowId);
        writer.WritePropertyName("stateJson"); writer.WriteValue(document.StateJson);
        writer.WritePropertyName("expiresAtUtc"); writer.WriteValue(document.ExpiresAtUtc);
        writer.WritePropertyName("updatedAtUtc"); writer.WriteValue(document.UpdatedAtUtc);
        if (document.Revision is not null || options?.IgnoreNullValues != true)
        {
            writer.WritePropertyName("revision"); writer.WriteValue(document.Revision);
        }
        if (document.LeaseId is not null)
        {
            writer.WritePropertyName("leaseId"); writer.WriteValue(document.LeaseId);
        }
        if (document.LeaseExpiresAtUtc is not null)
        {
            writer.WritePropertyName("leaseExpiresAtUtc"); writer.WriteValue(document.LeaseExpiresAtUtc);
        }
        if (document.Ttl is not null)
        {
            writer.WritePropertyName("ttl"); writer.WriteValue(document.Ttl);
        }
        writer.WriteEndObject();
        writer.Flush();
        return text.Bytes;
    }

    /// <summary>Counts what is written to it as UTF-8 and keeps none of it: a large ledger is measured at every write and load.</summary>
    private sealed class Utf8Counter() : TextWriter(System.Globalization.CultureInfo.InvariantCulture)
    {
        public long Bytes { get; private set; }

        public override Encoding Encoding => Encoding.UTF8;

        public override void Write(char value) => Write(new ReadOnlySpan<char>(in value));

        public override void Write(char[] buffer, int index, int count) => Write(buffer.AsSpan(index, count));

        public override void Write(string? value) => Write(value.AsSpan());

        public override void Write(ReadOnlySpan<char> buffer)
        {
            if (Ascii.IsValid(buffer))
            {
                Bytes += buffer.Length;
                return;
            }

            // One by one, because a pair of surrogates may come in two pieces: each half stands for two of its four bytes.
            foreach (var c in buffer)
                Bytes += c < 0x80 ? 1 : c < 0x800 || char.IsSurrogate(c) ? 2 : 3;
        }
    }

    private static CosmosFlowStateDocument CreateDocument(string flowId, string stateJson, long revision, TimeSpan ttl, DateTime now)
        => new()
        {
            Id = flowId,
            FlowId = flowId,
            StateJson = stateJson,
            ExpiresAtUtc = DurableFlowStoreShared.AddSaturating(now, ttl),
            UpdatedAtUtc = now,
            Revision = revision,
            // Cosmos reaps the item itself once container TTL is enabled. See CosmosTtlSeconds:
            // the server-side TTL never ends before the requested duration.
            Ttl = CosmosTtlSeconds(ttl)
        };

    /// <summary>
    /// Per-item TTL in whole seconds, rounded up, plus <see cref="TimestampTruncationSeconds"/>, and
    /// saturated at int.MaxValue (~68 years) for absurd expiries.
    /// </summary>
    private static int CosmosTtlSeconds(TimeSpan ttl)
        => (int)Math.Min(Math.Ceiling(ttl.TotalSeconds) + TimestampTruncationSeconds, int.MaxValue);

    /// <summary>
    /// The server counts an item's ttl from <c>_ts</c>, the write instant TRUNCATED to whole Unix
    /// seconds, and hides the item from reads at <c>_ts + ttl</c>. Without this extra second a write
    /// at hh:mm:ss.985 with ttl 1 would be hidden 15 ms later. A ledger could vanish from reads up to
    /// a second BEFORE its logical <c>ExpiresAtUtc</c>: a live run would read as absent (Session) or
    /// unreadable (below Session), and a create over its id would answer 409 until the purge. With it,
    /// <c>_ts + ttl</c> is always past the logical expiry, so an expiring ledger is first
    /// visible-and-expired (read as absent, reclaimed by <see cref="TryCreateAsync"/>'s conditional
    /// replace) and only then hidden. The margin covers the truncation only: it assumes this client's
    /// clock (which stamps <c>ExpiresAtUtc</c>) and the service's (which stamps <c>_ts</c>) agree to
    /// within a second.
    /// </summary>
    private const int TimestampTruncationSeconds = 1;

    /// <summary>
    /// Remaining per-item TTL in whole seconds until <paramref name="expiresAtUtc"/>, rounded up,
    /// floored at 1 (Cosmos rejects 0), plus <see cref="TimestampTruncationSeconds"/>. Used by replaces
    /// that keep the logical expiry in place: an already-due document collapses to the shortest TTL
    /// that still outlasts <c>_ts</c> truncation, so it is visible-and-expired (reclaimable by a create)
    /// before the next sweep purges it, instead of the replace granting it a fresh retention window.
    /// </summary>
    private static int CosmosTtlSeconds(DateTime expiresAtUtc, DateTime now)
        => (int)Math.Min(Math.Max(Math.Ceiling((expiresAtUtc - now).TotalSeconds), 1) + TimestampTruncationSeconds, int.MaxValue);

    /// <summary>Disposes the Cosmos client when the store created (and therefore owns) it.</summary>
    public void Dispose()
    {
        _firstUse.Dispose();
        if (_ownsClient)
            _client.Dispose();
    }
}

/// <summary>
/// One durable-flow ledger document. Attributed for BOTH Newtonsoft.Json and System.Text.Json:
/// the Cosmos SDK's default serializer is Newtonsoft-based, but hosts may register a
/// <see cref="CosmosClient"/> with an STJ-based serializer — with single-stack attributes such a
/// client would silently write PascalCase property names (breaking <c>id</c> and every read
/// back). <see cref="CosmosFlowStateStore"/> additionally probes custom serializers at
/// provisioning time and fails fast when neither attribute set is honored.
/// </summary>
internal sealed class CosmosFlowStateDocument
{
    [JsonProperty("id")]
    [System.Text.Json.Serialization.JsonPropertyName("id")]
    public string Id { get; set; } = "";

    [JsonProperty("flowId")]
    [System.Text.Json.Serialization.JsonPropertyName("flowId")]
    public string FlowId { get; set; } = "";

    [JsonProperty("stateJson")]
    [System.Text.Json.Serialization.JsonPropertyName("stateJson")]
    public string StateJson { get; set; } = "";

    /// <summary>
    /// Nullable so a document WITHOUT the field reads as what it is — corrupt — instead of
    /// deserializing to <see cref="DateTime.MinValue"/>, which every check would read as long
    /// expired. The store always writes it.
    /// </summary>
    [JsonProperty("expiresAtUtc")]
    [System.Text.Json.Serialization.JsonPropertyName("expiresAtUtc")]
    public DateTime? ExpiresAtUtc { get; set; }

    [JsonProperty("updatedAtUtc")]
    [System.Text.Json.Serialization.JsonPropertyName("updatedAtUtc")]
    public DateTime UpdatedAtUtc { get; set; }

    [JsonProperty("revision")]
    [System.Text.Json.Serialization.JsonPropertyName("revision")]
    public long? Revision { get; set; }

    [JsonProperty("leaseId", NullValueHandling = NullValueHandling.Ignore)]
    [System.Text.Json.Serialization.JsonPropertyName("leaseId")]
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public string? LeaseId { get; set; }

    [JsonProperty("leaseExpiresAtUtc", NullValueHandling = NullValueHandling.Ignore)]
    [System.Text.Json.Serialization.JsonPropertyName("leaseExpiresAtUtc")]
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public DateTime? LeaseExpiresAtUtc { get; set; }

    /// <summary>Cosmos per-item TTL in seconds; honored once the container enables TTL.</summary>
    [JsonProperty("ttl", NullValueHandling = NullValueHandling.Ignore)]
    [System.Text.Json.Serialization.JsonPropertyName("ttl")]
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public int? Ttl { get; set; }
}

/// <summary>
/// The lease slice of <see cref="CosmosFlowStateDocument"/> plus the document's <c>_etag</c>, as
/// returned by the store's projecting lease query — everything a lease acquire, renewal, or
/// release decides on and fences with, and nothing else (no <c>stateJson</c>). Attributed for
/// both serializer stacks for the same reason the document is.
/// </summary>
internal sealed class CosmosLeaseProjection
{
    [JsonProperty("id")]
    [System.Text.Json.Serialization.JsonPropertyName("id")]
    public string Id { get; set; } = "";

    /// <summary>The fence for every lease write; the store refuses to act on a projection without one.</summary>
    [JsonProperty("_etag")]
    [System.Text.Json.Serialization.JsonPropertyName("_etag")]
    public string ETag { get; set; } = "";

    /// <summary>
    /// Nullable so a document WITHOUT the field reads as what it is — corrupt — instead of
    /// deserializing to <see cref="DateTime.MinValue"/>, which every check would read as long
    /// expired. The store always writes it.
    /// </summary>
    [JsonProperty("expiresAtUtc")]
    [System.Text.Json.Serialization.JsonPropertyName("expiresAtUtc")]
    public DateTime? ExpiresAtUtc { get; set; }

    [JsonProperty("revision")]
    [System.Text.Json.Serialization.JsonPropertyName("revision")]
    public long? Revision { get; set; }

    [JsonProperty("leaseId")]
    [System.Text.Json.Serialization.JsonPropertyName("leaseId")]
    public string? LeaseId { get; set; }

    [JsonProperty("leaseExpiresAtUtc")]
    [System.Text.Json.Serialization.JsonPropertyName("leaseExpiresAtUtc")]
    public DateTime? LeaseExpiresAtUtc { get; set; }
}
}
