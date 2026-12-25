using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using AsyncResponse;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.Internal;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Globalization;
using System.Net;
using System.Text;

namespace Microsoft.Extensions.DependencyInjection
{
    /// <summary>DI registration for the DynamoDB durable-flow state store.</summary>
    public static class DynamoDbDurableFlowServiceCollectionExtensions
    {
        /// <summary>
        /// Stores durable-flow state in DynamoDB. Hosts may register an <see cref="IAmazonDynamoDB"/>
        /// client, which is used exactly as configured; otherwise the default AWS credential/region
        /// chain is used, with at least ten retries per request.
        /// </summary>
        public static AsyncResponseRegistrationBuilder WithDynamoDbDurableFlows(
            this AsyncResponseRegistrationBuilder builder,
            Action<DynamoDbDurableFlowOptions>? configure = null)
        {
            // Singleton on purpose: table/TTL provisioning is cached per store instance and DynamoDB
            // control-plane calls are throttled account-wide — a scoped store would re-issue them on
            // every flow execution. A host-registered IAmazonDynamoDB is reused when present;
            // otherwise the store creates and owns a client from the default AWS credential/region
            // chain. Nothing is registered as a bare IAmazonDynamoDB service, so unrelated
            // resolutions of that type are never answered — or broken — by this package.
            builder.Services.TryAddSingleton(provider =>
            {
                var options = provider.GetRequiredService<IOptions<DynamoDbDurableFlowOptions>>();
                var logger = provider.GetService<ILogger<DynamoDbFlowStateStore>>();
                var shared = provider.GetService<IAmazonDynamoDB>();
                return shared is not null
                    ? new DynamoDbFlowStateStore(shared, options) { Logger = logger }
                    : new DynamoDbFlowStateStore(new AmazonDynamoDBClient(DynamoDbFlowStateStore.CreateClientConfig()), options, ownsClient: true) { Logger = logger };
            });
            return builder.WithDurableFlows<DynamoDbFlowStateStore, DynamoDbDurableFlowOptions>(configure);
        }
    }
}

namespace AsyncResponse.DurableFlows.DynamoDB
{
/// <summary>Options for the DynamoDB durable-flow state store.</summary>
public sealed class DynamoDbDurableFlowOptions : DurableFlowOptions, IFlowStateSizeCap
{
    /// <summary>
    /// Creates the options with this store's defaults. <see cref="DurableFlowOptions.LedgerSizeWarningBytes"/>
    /// defaults to 256 KiB here. The general 512 KiB sits above <see cref="MaxStateBytes"/>, so a growing
    /// ledger would be refused before its first warning.
    /// </summary>
    public DynamoDbDurableFlowOptions() => SetLedgerSizeWarningBytesDefault(256 * 1024);

    /// <summary>Table storing one durable-flow ledger item per flow id.</summary>
    public string TableName { get; set; } = "AsyncResponseFlowState";

    /// <summary>Creates the table on first use when it does not exist.</summary>
    public bool AutoCreateTable { get; set; } = true;

    /// <summary>
    /// Enables DynamoDB TTL on the expiry attribute when auto-creating the table. With
    /// <see cref="AutoCreateTable"/> off, the store still verifies, when the host starts and again
    /// at first use, that the operator-provisioned table has TTL enabled on the expiry attribute
    /// regardless of this flag — TTL is the store's only cleanup mechanism.
    /// </summary>
    public bool EnableTimeToLive { get; set; } = true;

    /// <summary>Attribute used for DynamoDB TTL. Default: <c>expires_at</c>.</summary>
    public string TimeToLiveAttributeName { get; set; } = "expires_at";

    /// <summary>
    /// Maximum serialized flow-state size in bytes accepted by writes; oversized ledgers fail fast
    /// with an actionable error, before they are sent. Default: 350 KB (headroom under DynamoDB's
    /// 400 KB item cap for the sibling attributes); <c>null</c> leaves the limit to the service, whose
    /// refusal is reported as the same <see cref="FlowStateTooLargeException"/>. At most 400 KB (409,600).
    /// </summary>
    public long? MaxStateBytes { get; set; } = 350_000;

    /// <summary>Validates option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(TableName))
            throw new InvalidOperationException($"{nameof(DynamoDbDurableFlowOptions)}.{nameof(TableName)} must be configured.");
        if (string.IsNullOrWhiteSpace(TimeToLiveAttributeName))
            throw new InvalidOperationException($"{nameof(DynamoDbDurableFlowOptions)}.{nameof(TimeToLiveAttributeName)} must be configured.");
        // A TTL attribute colliding with one of the store's own attributes would let the later
        // item-initializer assignment silently overwrite the TTL value (e.g. with the revision
        // number), making every new flow read back as already-expired with no error anywhere.
        if (TimeToLiveAttributeName is DynamoDbFlowStateStore.FlowIdAttribute
            or DynamoDbFlowStateStore.StateJsonAttribute
            or DynamoDbFlowStateStore.UpdatedAtAttribute
            or DynamoDbFlowStateStore.RevisionAttribute
            or DynamoDbFlowStateStore.LeaseIdAttribute
            or DynamoDbFlowStateStore.LeaseExpiresAtAttribute)
        {
            throw new InvalidOperationException(
                $"{nameof(DynamoDbDurableFlowOptions)}.{nameof(TimeToLiveAttributeName)} must not collide with one of the " +
                $"store's own attributes ('{DynamoDbFlowStateStore.FlowIdAttribute}', '{DynamoDbFlowStateStore.StateJsonAttribute}', " +
                $"'{DynamoDbFlowStateStore.UpdatedAtAttribute}', '{DynamoDbFlowStateStore.RevisionAttribute}', " +
                $"'{DynamoDbFlowStateStore.LeaseIdAttribute}', '{DynamoDbFlowStateStore.LeaseExpiresAtAttribute}').");
        }
        DurableFlowStoreShared.ValidateMaxStateBytes(MaxStateBytes, nameof(DynamoDbDurableFlowOptions), DynamoDbFlowStateStore.MaxItemBytes, "DynamoDB takes in an item");
        DurableFlowStoreShared.ValidateLedgerWarningBelowCap(this, MaxStateBytes, nameof(DynamoDbDurableFlowOptions));
    }
}

/// <summary>DynamoDB implementation of <see cref="IFlowStateStore"/>.</summary>
public sealed class DynamoDbFlowStateStore : IFlowStateStore, IFlowStateStoreStartupProbe, IFlowStoreFaults, IDisposable
{
    internal const string FlowIdAttribute = "flow_id";
    internal const string StateJsonAttribute = "state_json";
    internal const string UpdatedAtAttribute = "updated_at";
    internal const string RevisionAttribute = "revision";
    internal const string LeaseIdAttribute = "lease_id";
    internal const string LeaseExpiresAtAttribute = "lease_expires_at_ms";

    /// <summary>The service's limit for an item, attribute names included.</summary>
    internal const long MaxItemBytes = 400 * 1024;

    // Time authority: this store keeps the app clock (DateTimeOffset.UtcNow) for expiry and lease
    // comparisons. DynamoDB condition expressions evaluate client-supplied values only — there is
    // no server-clock function available in a conditional write — so multi-node deployments
    // should keep worker clocks synchronized well inside the lease window. (DynamoDB's own TTL
    // reaper, by contrast, runs on the service clock against the epoch-seconds expiry attribute.)

    private readonly IAmazonDynamoDB _client;
    private readonly DynamoDbDurableFlowOptions _options;
    private readonly FirstUseGate _firstUse = new();
    private readonly bool _ownsClient;
    private volatile bool _created;

    /// <summary>Optional; the registration sets it. Receives the warning about a table that could not be read while the host started.</summary>
    internal ILogger<DynamoDbFlowStateStore>? Logger { get; init; }

    /// <summary>
    /// The clock of the waits at first use and at host start (test seam). Expiry and lease
    /// comparisons do not use it; see the time-authority note above.
    /// </summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    public DynamoDbFlowStateStore(IAmazonDynamoDB client, IOptions<DynamoDbDurableFlowOptions> options, bool ownsClient = false)
    {
        _client = client;
        _options = options.Value;
        _options.Validate();
        _ownsClient = ownsClient;
    }

    /// <summary>
    /// The configuration of the client this package creates when the host registered none: the
    /// SDK's defaults, with at least <see cref="MinErrorRetry"/> retries per request and a time limit on
    /// each try.
    /// <para>
    /// The SDK's own default for DynamoDB is three retries within 0.2 s, so a second of 5xx
    /// answers or refused connections fails a checkpoint — which abandons the execution, and the
    /// redelivery runs the finished step's body again. Ten retries back off for 13 s on average
    /// and 26 s at most. The SDK's retry quota still ends them early when many calls fail at
    /// once: it holds about 35 retries for all clients of one endpoint in the process, until
    /// successful calls refill it.
    /// </para>
    /// <para>
    /// A floor, not a fixed value: the property starts from <c>AWS_MAX_ATTEMPTS</c> or
    /// <c>max_attempts</c> in the shared AWS configuration, so an operator can raise the count.
    /// </para>
    /// <para>
    /// The SDK repeats a request that got no answer as well, but without a limit of the client's each try waits
    /// for one for 100 s, <c>HttpClient</c>'s default. That is longer than the default execution lease, and
    /// eleven such tries hold a caller for 18 minutes. DynamoDB answers in milliseconds;
    /// <see cref="TryLimit"/> leaves room for the largest item on a slow line.
    /// </para>
    /// </summary>
    internal static AmazonDynamoDBConfig CreateClientConfig()
    {
        var config = new AmazonDynamoDBConfig { Timeout = TryLimit, ConnectTimeout = ConnectLimit };
        config.MaxErrorRetry = Math.Max(config.MaxErrorRetry, MinErrorRetry);
        return config;
    }

    private const int MinErrorRetry = 10;

    /// <summary>How long one try of a request waits for its answer, the connection included.</summary>
    private static readonly TimeSpan TryLimit = TimeSpan.FromSeconds(10);

    /// <summary>How long one try waits for a new connection. Two lost packets are made up for within it.</summary>
    private static readonly TimeSpan ConnectLimit = TimeSpan.FromSeconds(5);

    public async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var response = await _client.GetItemAsync(new GetItemRequest
        {
            TableName = _options.TableName,
            Key = Key(flowId),
            ConsistentRead = true
        }, cancellationToken).ConfigureAwait(false);

        // No item: the run is genuinely gone. This is the ONLY shape that may read as absence,
        // because callers acknowledge the wake-up on null.
        if (response.Item is null || response.Item.Count == 0)
            return null;

        // From here the item EXISTS. A required attribute that is missing or unparseable means this
        // build cannot interpret a ledger that is still physically there. That is not absence:
        // reported as absence, it would acknowledge a live run's only wake-up. Only a well-formed,
        // elapsed TTL is real expiry.
        if (!response.Item.TryGetValue(_options.TimeToLiveAttributeName, out var expires)
            || !long.TryParse(expires.N, NumberStyles.Integer, CultureInfo.InvariantCulture, out var expiresAt))
            throw new FlowStateUnreadableException(flowId, $"its '{_options.TimeToLiveAttributeName}' attribute is missing or not an epoch-seconds number");

        if (expiresAt <= DateTimeOffset.UtcNow.ToUnixTimeSeconds())
            return null;

        if (!response.Item.TryGetValue(StateJsonAttribute, out var json) || string.IsNullOrEmpty(json.S))
            throw new FlowStateUnreadableException(flowId, $"its '{StateJsonAttribute}' attribute is missing or empty");

        if (!response.Item.TryGetValue(RevisionAttribute, out var revision)
            || !long.TryParse(revision.N, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value))
            throw new FlowStateUnreadableException(flowId, $"its '{RevisionAttribute}' attribute is missing or not a number");

        return DurableFlowStoreShared.ReadState(flowId, json.S, value);
    }

    /// <inheritdoc />
    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        if (_options.MaxStateBytes is not null)
            _ = DurableFlowStoreShared.PreflightBounded(flowId, state, _options.MaxStateBytes, "DynamoDB");
    }

    public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateCreate(flowId, state, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "DynamoDB");
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var now = DateTimeOffset.UtcNow;
        try
        {
            await _client.PutItemAsync(new PutItemRequest
            {
                TableName = _options.TableName,
                Item = CreateItem(flowId, stateJson, state.Revision, ttl, now),
                ConditionExpression = "attribute_not_exists(#flow_id) OR #expires <= :now",
                ExpressionAttributeNames = new Dictionary<string, string>
                {
                    ["#flow_id"] = FlowIdAttribute,
                    ["#expires"] = _options.TimeToLiveAttributeName
                },
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    [":now"] = new() { N = UnixSeconds(now) }
                }
            }, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (ConditionalCheckFailedException)
        {
            // Also the answer when the SDK sent a create again whose first answer was lost (see
            // IsThisCheckpoint). Harmless here: every caller then loads the ledger, finds its own
            // start in it, and goes on as if it had just created it.
            return false;
        }
        catch (AmazonDynamoDBException ex) when (IsItemTooLarge(ex))
        {
            throw OverTheServicesLimit(flowId, stateJson);
        }
    }

    /// <summary>
    /// Whether the service has refused an item for its size. It calls many mistakes a ValidationException, and only the
    /// text tells this one: "Item size has exceeded the maximum allowed size", or "Item size to update has …".
    /// </summary>
    private static bool IsItemTooLarge(AmazonDynamoDBException exception)
        => exception.StatusCode == HttpStatusCode.RequestEntityTooLarge
            || (string.Equals(exception.ErrorCode, "ValidationException", StringComparison.Ordinal)
                && exception.Message.Contains("Item size", StringComparison.OrdinalIgnoreCase));

    /// <summary>A ledger that the budget lets through, or that no budget holds. The engine knows by the type that no retry helps.</summary>
    private static FlowStateTooLargeException OverTheServicesLimit(string flowId, string stateJson)
        => new(
            flowId,
            Encoding.UTF8.GetByteCount(stateJson) + Encoding.UTF8.GetByteCount(flowId) + OtherAttributesBytes,
            MaxItemBytes,
            "DynamoDB service's own limit for an item, which works like a");

    /// <summary>What an item weighs beside the ledger and its id, at most: the names of all attributes, the numbers, and a lease id.</summary>
    private const int OtherAttributesBytes = 512;

    public async Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default)
    {
        DurableFlowStoreShared.ValidateUpdate(flowId, state, expectedRevision, ttl);
        var stateJson = DurableFlowStoreShared.SerializeBounded(flowId, state, _options.MaxStateBytes, "DynamoDB");
        var revision = state.Revision;
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var now = DateTimeOffset.UtcNow;
        var names = new Dictionary<string, string>
        {
            ["#state"] = StateJsonAttribute,
            ["#expires"] = _options.TimeToLiveAttributeName,
            ["#updated"] = UpdatedAtAttribute,
            ["#revision"] = RevisionAttribute
        };
        var values = new Dictionary<string, AttributeValue>
        {
            [":state"] = new() { S = stateJson },
            [":expires"] = new() { N = UnixSecondsCeiling(DurableFlowStoreShared.AddSaturating(now, ttl)) },
            [":updated"] = new() { N = UnixSeconds(now) },
            [":expected_revision"] = new() { N = expectedRevision.ToString(CultureInfo.InvariantCulture) },
            [":new_revision"] = new() { N = revision.ToString(CultureInfo.InvariantCulture) },
            [":now"] = new() { N = UnixSeconds(now) }
        };
        var condition = "#revision = :expected_revision AND #expires > :now";
        if (leaseId is not null)
        {
            condition += " AND #lease_id = :lease_id AND #lease_expires > :now_ms";
            names["#lease_id"] = LeaseIdAttribute;
            names["#lease_expires"] = LeaseExpiresAtAttribute;
            values[":lease_id"] = new AttributeValue { S = leaseId };
            values[":now_ms"] = new AttributeValue { N = UnixMilliseconds(now) };
        }

        try
        {
            await _client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = _options.TableName,
                Key = Key(flowId),
                UpdateExpression = "SET #state = :state, #expires = :expires, #updated = :updated, #revision = :new_revision",
                ConditionExpression = condition,
                ExpressionAttributeNames = names,
                ExpressionAttributeValues = values,
                // Asks for the item only where the condition fails, and that costs no read capacity.
                ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD
            }, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (ConditionalCheckFailedException refused)
        {
            return IsThisCheckpoint(refused.Item, stateJson, revision, leaseId);
        }
        catch (AmazonDynamoDBException ex) when (IsItemTooLarge(ex))
        {
            throw OverTheServicesLimit(flowId, stateJson);
        }
    }

    /// <summary>
    /// Whether the item a checkpoint's condition failed on is that very checkpoint. The SDK sends a
    /// request again when its answer was lost, without knowing whether the service had applied it, and
    /// the copy of an applied checkpoint fails its own condition: the revision has moved, by its own
    /// doing. Answered as a lost race, that would end the execution. After the checkpoint that marks a
    /// step as waiting, the step's request is not sent yet, and the next execution would wait the whole
    /// step timeout for an answer nobody was asked for.
    /// <para>
    /// The JSON carries the revision and the time stamp of its own write, so an equal one is this write.
    /// The lease has to be this execution's still: once another worker holds it, that worker runs the
    /// flow on from this checkpoint. A caller that offers the ledger the item already holds gets the
    /// same answer; the store cannot tell the two apart, and what it was asked for is stored.
    /// </para>
    /// </summary>
    private static bool IsThisCheckpoint(Dictionary<string, AttributeValue>? item, string stateJson, long revision, string? leaseId)
        => item is not null
           && item.TryGetValue(RevisionAttribute, out var storedRevision)
           && long.TryParse(storedRevision.N, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
           && value == revision
           && item.TryGetValue(StateJsonAttribute, out var storedJson)
           && string.Equals(storedJson.S, stateJson, StringComparison.Ordinal)
           && (leaseId is null
               || (item.TryGetValue(LeaseIdAttribute, out var owner) && string.Equals(owner.S, leaseId, StringComparison.Ordinal)));

    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: true, cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => UpdateLeaseAsync(flowId, leaseId, leaseDuration, acquire: false, cancellationToken);

    public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = _options.TableName,
                Key = Key(flowId),
                UpdateExpression = "REMOVE #lease_id, #lease_expires",
                ConditionExpression = "#lease_id = :lease_id",
                ExpressionAttributeNames = new Dictionary<string, string>
                {
                    ["#lease_id"] = LeaseIdAttribute,
                    ["#lease_expires"] = LeaseExpiresAtAttribute
                },
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    [":lease_id"] = new() { S = leaseId }
                }
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (ConditionalCheckFailedException)
        {
        }
    }

    /// <inheritdoc />
    public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        // The two lease attributes exactly as stored — deliberately never compared with a clock,
        // unlike every other operation in this store: an expired lease nobody has taken over must
        // keep reading as the same lease, because the engine's proof of a live holder is that two
        // observations DIFFER. Whether it has lapsed stays UpdateLeaseAsync's call. Consistent
        // for the reason LoadAsync is — an eventually consistent read can replay a lease a renewal
        // has already moved, and "unchanged" is the one answer that must never be stale — and
        // projected, so state_json (up to the 400 KB item cap) stays off the wire.
        var response = await _client.GetItemAsync(new GetItemRequest
        {
            TableName = _options.TableName,
            Key = Key(flowId),
            ConsistentRead = true,
            ProjectionExpression = "#lease_id, #lease_expires",
            ExpressionAttributeNames = new Dictionary<string, string>
            {
                ["#lease_id"] = LeaseIdAttribute,
                ["#lease_expires"] = LeaseExpiresAtAttribute
            }
        }, cancellationToken).ConfigureAwait(false);

        // No item and an item with neither attribute both come back empty under a projection;
        // either way nobody holds the lease.
        if (response.Item is null
            || !response.Item.TryGetValue(LeaseIdAttribute, out var leaseId)
            || string.IsNullOrEmpty(leaseId.S))
            return FlowLeaseObservation.Unheld;

        // lease_expires_at_ms is epoch milliseconds (UpdateLeaseAsync writes it that way). A holder
        // whose expiry is missing or unreadable is still a holder: the owner is reported and the
        // expiry left null, which the engine reads as "no persisted deadline to wait out".
        return DurableFlowStoreShared.LeaseObservation(
            leaseId.S,
            response.Item.TryGetValue(LeaseExpiresAtAttribute, out var leaseExpires)
            && long.TryParse(leaseExpires.N, NumberStyles.Integer, CultureInfo.InvariantCulture, out var expiresAtMs)
            && expiresAtMs >= MinUnixMilliseconds
            && expiresAtMs <= MaxUnixMilliseconds
                ? DateTimeOffset.FromUnixTimeMilliseconds(expiresAtMs).UtcDateTime
                : null);
    }

    // The range DateTimeOffset.FromUnixTimeMilliseconds accepts; a hand-edited attribute outside
    // it would otherwise throw ArgumentOutOfRangeException out of an observation.
    private static readonly long MinUnixMilliseconds = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();
    private static readonly long MaxUnixMilliseconds = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    /// <summary>Whether the backend is away or cannot take a call now: the engine waits for it then (see <c>FlowStoreOutages</c>).</summary>
    bool IFlowStoreFaults.IsOutage(Exception error) => error switch
    {
        AmazonServiceException service => service.StatusCode >= HttpStatusCode.InternalServerError
            || service.ErrorCode is "ThrottlingException" or "Throttling" or "ProvisionedThroughputExceededException" or "RequestLimitExceeded",
        _ => error is HttpRequestException or OperationCanceledException // a cancellation is the client's own time limit
    };

    public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(flowId);
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);

        var response = await _client.DeleteItemAsync(new DeleteItemRequest
        {
            TableName = _options.TableName,
            Key = Key(flowId),
            ReturnValues = ReturnValue.ALL_OLD
        }, cancellationToken).ConfigureAwait(false);
        return response.Attributes is { Count: > 0 };
    }

    private Task EnsureCreatedAsync(CancellationToken cancellationToken)
        => _created ? Task.CompletedTask : _firstUse.RunAsync(() => _created, ProvisionAsync, cancellationToken);

    private async Task ProvisionAsync(CancellationToken cancellationToken)
    {
        var table = await DescribeTableAsync(cancellationToken).ConfigureAwait(false);
        if (table is null)
        {
            if (!_options.AutoCreateTable)
                throw new InvalidOperationException(MissingTable());

            try
            {
                await _client.CreateTableAsync(new CreateTableRequest
                {
                    TableName = _options.TableName,
                    BillingMode = BillingMode.PAY_PER_REQUEST,
                    AttributeDefinitions =
                    [
                        new AttributeDefinition(FlowIdAttribute, ScalarAttributeType.S)
                    ],
                    KeySchema =
                    [
                        new KeySchemaElement(FlowIdAttribute, KeyType.HASH)
                    ]
                }, cancellationToken).ConfigureAwait(false);
            }
            catch (ResourceInUseException)
            {
                // Another process won the create race; fall through and wait for ACTIVE.
            }

            table = await WaitForTableAsync(IsUsable, cancellationToken).ConfigureAwait(false);
        }
        else if (!IsUsable(table))
        {
            table = await WaitForTableAsync(IsUsable, cancellationToken).ConfigureAwait(false);
        }

        if (FindKeyDefect(table) is { } keyDefect)
            throw new InvalidOperationException(keyDefect);

        if (VerifiesTimeToLive)
        {
            // Check the TTL status instead of blind-enabling: UpdateTimeToLive throws when TTL
            // is already enabled, and relying on a swallowed exception per provisioning is noise.
            var timeToLive = await DescribeTimeToLiveAsync(cancellationToken).ConfigureAwait(false);
            if (FindTimeToLiveDefect(timeToLive) is { } timeToLiveDefect)
                throw new InvalidOperationException(timeToLiveDefect);

            if (!IsEnabledOrEnabling(timeToLive))
            {
                // To enable TTL is to change the table, and DynamoDB refuses a second change while one is under way.
                if (!IsActive(table))
                    await WaitForTableAsync(IsActive, cancellationToken).ConfigureAwait(false);

                try
                {
                    await _client.UpdateTimeToLiveAsync(new UpdateTimeToLiveRequest
                    {
                        TableName = _options.TableName,
                        TimeToLiveSpecification = new TimeToLiveSpecification
                        {
                            AttributeName = _options.TimeToLiveAttributeName,
                            Enabled = true
                        }
                    }, cancellationToken).ConfigureAwait(false);
                }
                catch (AmazonDynamoDBException ex) when (string.Equals(ex.ErrorCode, "ValidationException", StringComparison.Ordinal))
                {
                    // Accept only the one safe race: another process enabled the expected TTL
                    // attribute between our describe and update. Do not swallow unrelated
                    // validation failures.
                    var raced = await DescribeTimeToLiveAsync(cancellationToken).ConfigureAwait(false);
                    if (!IsEnabledOrEnabling(raced) || FindTimeToLiveDefect(raced) is not null)
                        throw;
                }
            }
        }

        _created = true;
    }

    /// <summary>
    /// The host-start half of <see cref="ProvisionAsync"/>'s refusals. The flow starter publishes first
    /// and tolerates store faults after the publish, so if only the first operation refused a table,
    /// every start would be accepted, and its job would fail in the workers until it is dead-lettered.
    /// Asked here, the refusal fails the start, where a deploy sees it.
    /// <para>
    /// It only reads: whatever first use would create or enable is left to it. And only a refusal
    /// throws; a table that cannot be read within <see cref="StartupProbeBudget"/> is logged and
    /// verified by the store's first operation instead.
    /// </para>
    /// </summary>
    async Task IFlowStateStoreStartupProbe.VerifyConfigurationAsync(CancellationToken cancellationToken)
    {
        string? refusal;
        try
        {
            refusal = await BoundedCall.RunAsync<string?>(
                FindTableDefectAsync,
                StartupProbeBudget,
                "The read of the DynamoDB durable-flow table",
                cancellationToken,
                Clock).ConfigureAwait(false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try((Logger, Error: ex, Table: _options.TableName), static state => state.Logger?.LogWarning(
                state.Error,
                "The DynamoDB durable-flow store could not read its table '{Table}' while the host started; the table is verified by the store's first operation instead.",
                state.Table));
            return;
        }

        if (refusal is not null)
            throw new InvalidOperationException(refusal);
    }

    /// <summary>Longest the host start waits for the look at the table before leaving it to the first operation.</summary>
    internal static readonly TimeSpan StartupProbeBudget = TimeSpan.FromSeconds(10);

    /// <summary>Why the store refuses its deployed table, or <c>null</c>. Reads only.</summary>
    private async Task<string?> FindTableDefectAsync(CancellationToken cancellationToken)
    {
        var table = await DescribeTableAsync(cancellationToken).ConfigureAwait(false);
        if (table is null)
            return _options.AutoCreateTable ? null : MissingTable();

        if (FindKeyDefect(table) is { } defect)
            return defect;

        // Whoever is creating the table can only enable TTL once it is active; first use waits for that.
        if (!VerifiesTimeToLive || table.TableStatus == TableStatus.CREATING)
            return null;

        return FindTimeToLiveDefect(await DescribeTimeToLiveAsync(cancellationToken).ConfigureAwait(false));
    }

    /// <summary>The table as the control plane sees it, or <c>null</c> when it knows none.</summary>
    private async Task<TableDescription?> DescribeTableAsync(CancellationToken cancellationToken)
    {
        try
        {
            var described = await _client.DescribeTableAsync(_options.TableName, cancellationToken).ConfigureAwait(false);
            return described.Table;
        }
        catch (ResourceNotFoundException)
        {
            return null;
        }
    }

    private async Task<TimeToLiveDescription?> DescribeTimeToLiveAsync(CancellationToken cancellationToken)
    {
        var described = await _client.DescribeTimeToLiveAsync(new DescribeTimeToLiveRequest
        {
            TableName = _options.TableName
        }, cancellationToken).ConfigureAwait(false);
        return described.TimeToLiveDescription;
    }

    /// <summary>
    /// Whether the table takes ledger operations. A table keeps doing so while it is <c>UPDATING</c>: auto scaling,
    /// another capacity mode, a new index or replica, which can take many minutes, often just when more hosts start
    /// because the load has grown.
    /// </summary>
    private static bool IsUsable(TableDescription table) => IsActive(table) || table.TableStatus == TableStatus.UPDATING;

    private static bool IsActive(TableDescription table) => table.TableStatus == TableStatus.ACTIVE;

    private async Task<TableDescription> WaitForTableAsync(Func<TableDescription, bool> isReady, CancellationToken cancellationToken)
    {
        var startedAt = Clock.GetTimestamp();
        while (true)
        {
            // "Not found" is "not active yet" here. DescribeTable is eventually consistent, and AWS
            // documents that it may not know a table for the first seconds after its creation.
            var table = await DescribeTableAsync(cancellationToken).ConfigureAwait(false);
            if (table is not null && isReady(table))
                return table;
            if (Clock.GetElapsedTime(startedAt) >= TableActiveBudget)
                throw new TimeoutException($"DynamoDB table '{_options.TableName}' did not become ACTIVE within {TableActiveBudget.TotalSeconds:0} seconds.");

            await Task.Delay(TimeSpan.FromMilliseconds(250), Clock, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>How long first use waits for a table to become active.</summary>
    internal static readonly TimeSpan TableActiveBudget = TimeSpan.FromSeconds(30);

    private string MissingTable()
        => $"DynamoDB table '{_options.TableName}' does not exist and {nameof(DynamoDbDurableFlowOptions.AutoCreateTable)} is disabled.";

    private string? FindKeyDefect(TableDescription table)
    {
        var hashKey = table.KeySchema?.SingleOrDefault(key => key.KeyType == KeyType.HASH);
        var keyDefinition = table.AttributeDefinitions?
            .SingleOrDefault(attribute => string.Equals(attribute.AttributeName, FlowIdAttribute, StringComparison.Ordinal));
        return table.KeySchema?.Count != 1
            || !string.Equals(hashKey?.AttributeName, FlowIdAttribute, StringComparison.Ordinal)
            || keyDefinition?.AttributeType != ScalarAttributeType.S
                ? $"DynamoDB table '{_options.TableName}' must use one string partition key named '{FlowIdAttribute}' and no sort key."
                : null;
    }

    // Verified for every operator-provisioned table, not only when EnableTimeToLive is set: the flag
    // governs ENABLING (an auto-create concern, as its doc says), but TTL is this store's only
    // cleanup mechanism (no application-side pruning exists). If the flag turned this check off as
    // well, an operator's table without TTL would grow without bound with no error and no log line.
    private bool VerifiesTimeToLive => _options.EnableTimeToLive || !_options.AutoCreateTable;

    private string? FindTimeToLiveDefect(TimeToLiveDescription? timeToLive)
    {
        if (!IsEnabledOrEnabling(timeToLive))
        {
            // With auto-creation on, first use enables it.
            return _options.AutoCreateTable
                ? null
                : $"DynamoDB table '{_options.TableName}' does not have TTL enabled on " +
                  $"'{_options.TimeToLiveAttributeName}'. Enable it in infrastructure before using the table.";
        }

        return string.Equals(timeToLive!.AttributeName, _options.TimeToLiveAttributeName, StringComparison.Ordinal)
            ? null
            : $"DynamoDB table '{_options.TableName}' has TTL configured on attribute '{timeToLive.AttributeName}', " +
              $"but '{_options.TimeToLiveAttributeName}' is required.";
    }

    private static bool IsEnabledOrEnabling(TimeToLiveDescription? timeToLive)
        => timeToLive?.TimeToLiveStatus == TimeToLiveStatus.ENABLED || timeToLive?.TimeToLiveStatus == TimeToLiveStatus.ENABLING;

    private async Task<bool> UpdateLeaseAsync(
        string flowId,
        string leaseId,
        TimeSpan leaseDuration,
        bool acquire,
        CancellationToken cancellationToken)
    {
        DurableFlowStoreShared.ValidateLeaseArgs(flowId, leaseId, leaseDuration);

        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        var now = DateTimeOffset.UtcNow;
        try
        {
            await _client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = _options.TableName,
                Key = Key(flowId),
                UpdateExpression = "SET #lease_id = :lease_id, #lease_expires = :lease_expires",
                ConditionExpression = acquire
                    ? "#expires > :now AND attribute_exists(#revision) AND (attribute_not_exists(#lease_id) OR #lease_expires <= :now_ms OR #lease_id = :lease_id)"
                    : "#expires > :now AND attribute_exists(#revision) AND #lease_id = :lease_id AND #lease_expires > :now_ms",
                ExpressionAttributeNames = new Dictionary<string, string>
                {
                    ["#expires"] = _options.TimeToLiveAttributeName,
                    ["#revision"] = RevisionAttribute,
                    ["#lease_id"] = LeaseIdAttribute,
                    ["#lease_expires"] = LeaseExpiresAtAttribute
                },
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    [":now"] = new() { N = UnixSeconds(now) },
                    [":now_ms"] = new() { N = UnixMilliseconds(now) },
                    [":lease_id"] = new() { S = leaseId },
                    [":lease_expires"] = new() { N = UnixMilliseconds(DurableFlowStoreShared.AddSaturating(now, leaseDuration)) }
                }
            }, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (ConditionalCheckFailedException)
        {
            return false;
        }
    }

    private Dictionary<string, AttributeValue> CreateItem(string flowId, string stateJson, long revision, TimeSpan ttl, DateTimeOffset now)
        => new(StringComparer.Ordinal)
        {
            [FlowIdAttribute] = new() { S = flowId },
            [StateJsonAttribute] = new() { S = stateJson },
            [_options.TimeToLiveAttributeName] = new() { N = UnixSecondsCeiling(DurableFlowStoreShared.AddSaturating(now, ttl)) },
            [UpdatedAtAttribute] = new() { N = UnixSeconds(now) },
            [RevisionAttribute] = new() { N = revision.ToString(CultureInfo.InvariantCulture) }
        };

    private static Dictionary<string, AttributeValue> Key(string flowId)
        => new(StringComparer.Ordinal) { [FlowIdAttribute] = new AttributeValue { S = flowId } };

    private static string UnixSeconds(DateTimeOffset value)
        => value.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);

    private static string UnixSecondsCeiling(DateTimeOffset value)
        => ((long)Math.Ceiling(value.ToUnixTimeMilliseconds() / 1000.0)).ToString(CultureInfo.InvariantCulture);

    private static string UnixMilliseconds(DateTimeOffset value)
        => value.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);

    /// <summary>Disposes the DynamoDB client when the store created (and therefore owns) it.</summary>
    public void Dispose()
    {
        _firstUse.Dispose();
        if (_ownsClient)
            _client.Dispose();
    }
}
}
