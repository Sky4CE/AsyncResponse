namespace AsyncResponse.Channels.MongoDB;

/// <summary>
/// Options for the MongoDB-backed async-response channel.
/// <para>
/// Active waiters are woken with a MongoDB change stream watching inserts to the response-message
/// collection; the change event carries the correlation id, so only the signaled waiter's messages
/// are scanned. Response envelopes are stored as documents, and durable <see cref="RecoveryState"/>
/// entries live in a TTL-indexed collection so late responses can resume or fail flows after the
/// original waiter process dies. Change streams require the server to run as a replica set (a
/// single-node replica set is sufficient); without one the channel degrades to interval polling.
/// </para>
/// </summary>
public sealed class MongoDbAsyncResponseChannelOptions : DurableAsyncResponseChannelOptions
{
    /// <summary>The channel name reported to the startup validator.</summary>
    public const string ChannelName = "MongoDB";

    /// <summary>
    /// Optional MongoDB connection string used when no <c>IMongoDatabase</c> or <c>IMongoClient</c>
    /// is registered with the host.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Optional database name used when no <c>IMongoDatabase</c> is registered.</summary>
    public string? DatabaseName { get; set; }

    /// <summary>
    /// Collection storing durable recovery registrations. Each waiter registration is one document
    /// keyed by correlation id and registration id, expired natively by a TTL index.
    /// </summary>
    public string RecoveryStateCollection { get; set; } = "asyncresponse_recovery_state";

    /// <summary>
    /// Collection storing response envelopes until they expire. The change stream watches inserts to
    /// this collection; waiters load the envelope documents from it.
    /// </summary>
    public string MessageCollection { get; set; } = "asyncresponse_channel_messages";

    /// <summary>
    /// Collection storing short-lived live-subscriber heartbeats for watchdog liveness and the
    /// publish fast path, expired natively by a TTL index.
    /// </summary>
    public string SubscriberCollection { get; set; } = "asyncresponse_channel_subscribers";

    /// <summary>
    /// Creates the TTL and lookup indexes on first use. Disable when provisioning owns index DDL.
    /// </summary>
    public bool AutoCreateIndexes { get; set; } = true;

    /// <summary>
    /// Claims this component's collections (the derived ack-counter collection included) in the
    /// persisted cross-component ownership ledger (<c>asyncresponse_ownership</c>) at first use,
    /// so another AsyncResponse component — in this or any other process — misconfigured onto
    /// the same collection fails startup instead of silently corrupting data. Independent of
    /// <see cref="AutoCreateIndexes"/>: disabling index DDL must not disable collision
    /// protection. Disable only for least-privilege deployments that cannot write the ledger
    /// collection and audit their collection layout externally. Default: <c>true</c>.
    /// </summary>
    public bool UseOwnershipLedger { get; set; } = true;

    /// <summary>
    /// Watches the message collection with a change stream so active waiters are woken with
    /// broker-grade latency. Requires a replica set. When disabled — or when the server reports
    /// change streams as unsupported — waiters fall back to <see cref="ListenerPollInterval"/>
    /// polling. Default: <c>true</c>.
    /// </summary>
    public bool UseChangeStreams { get; set; } = true;

    /// <summary>
    /// How long response-envelope documents are retained for active waiter delivery and
    /// missed-notification recovery. Expired documents are reaped by the TTL index.
    /// </summary>
    public TimeSpan MessageRetention { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How long a publisher waits for a live waiter to acknowledge loading a response envelope
    /// before it hands the response to the wait's recovery callback instead. A response that no
    /// callback of the wait takes is stored for the waiter until <see cref="MessageRetention"/> ends.
    /// If the database goes away meanwhile, the waiter gets this time again once it is back, so the
    /// publisher then waits up to three times as long. A waiter in the publisher's own process that has
    /// older responses to get first has this time from when they have been read. Default: 5 seconds.
    /// </summary>
    public TimeSpan DeliveryConfirmationTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Poll interval used while a publisher waits for delivery acknowledgement. Default: 50 ms.
    /// </summary>
    public TimeSpan DeliveryConfirmationPollInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Fallback poll interval used by the dispatch loop to catch messages if a change-stream event
    /// is missed during reconnect (or change streams are unavailable). Default: 250 ms.
    /// </summary>
    public TimeSpan ListenerPollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Minimum interval between full safety-net sweeps. A full sweep asks the store for every in-flight
    /// waiter: with one query per waiter up to eight of them, and one per 1,000 from there on, plus one for
    /// each waiter that has something new. While change streams carry normal delivery the sweep only
    /// covers wakes lost in failure windows, so this bounds idle database load without touching
    /// normal delivery latency — it stretches only the worst-case recovery of a LOST wake. It is
    /// ignored (the sweep runs on every <see cref="ListenerPollInterval"/> tick) when the channel
    /// polls for good: <see cref="UseChangeStreams"/> off, or a server that reports change streams
    /// unsupported. While a stream is down until it re-opens the sweep runs every
    /// <c>min(FullSweepInterval, DeliveryConfirmationTimeout / 4)</c> (1.25 s on defaults), and
    /// each open triggers one immediate full sweep. Either way the sweep is then the only cross-process
    /// wake, and a throttle equal to <see cref="DeliveryConfirmationTimeout"/> would route the
    /// responses of live waiters into recovery. Default: 5 seconds. Set null to sweep on every poll
    /// tick, which costs those queries per tick even when nothing happens.
    /// </summary>
    public TimeSpan? FullSweepInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Rows one query reads when the channel looks for a correlation id's responses. A dispatch
    /// pass reads up to 16 such pages of new rows and one page of retained history for each
    /// subscribed correlation id; what is left waits for the id's next pass. Default: 64.
    /// </summary>
    public int PendingMessageBatchSize { get; set; } = 64;

    /// <summary>
    /// Minimum interval between incremental reconciliation passes over retained message history.
    /// Normal scans keep their forward cursor; reconciliation catches late commits behind it,
    /// including rows already acknowledged by another process. One history page is read per
    /// dispatch pass so a long history cannot monopolize delivery to other correlations.
    /// Default: 5 seconds; large histories take additional poll intervals to reconcile.
    /// </summary>
    public TimeSpan HistoryReconciliationInterval { get; set; } = TimeSpan.FromSeconds(5);


    /// <summary>
    /// How often a live waiter refreshes its subscriber heartbeat document. Default: 10 seconds.
    /// </summary>
    public TimeSpan SubscriberHeartbeatInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a subscriber heartbeat remains live without refresh. Keep this above
    /// <see cref="SubscriberHeartbeatInterval"/>. After a database outage, a publish that finds no
    /// live waiter gives one the time to refresh its heartbeat before it runs a recovery callback:
    /// two intervals, or 20 seconds if that is longer, and never more than the difference between
    /// the two options. Default: 30 seconds.
    /// </summary>
    public TimeSpan SubscriberHeartbeatTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Maximum attempts for a response-document insert. Set to 1 to disable publish retries. Default: 3.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>Initial delay before retrying a failed response-document insert. Default: 50 ms.</summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Maximum delay between response-document insert retries. Default: 1 second.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Validates the option values and throws on misconfiguration.</summary>
    public void Validate()
    {
        // Shared channel knobs (RecoveryStateExpiry, DefaultTimeout, DisposalDrainTimeout) go through
        // the ONE base guard set: a copy of it here would silently miss every knob the base gets later.
        ValidateShared(nameof(MongoDbAsyncResponseChannelOptions));

        MongoDbChannelStore.ValidateCollectionName(RecoveryStateCollection, nameof(RecoveryStateCollection));
        MongoDbChannelStore.ValidateCollectionName(MessageCollection, nameof(MessageCollection));
        MongoDbChannelStore.ValidateCollectionName(SubscriberCollection, nameof(SubscriberCollection));

        if (StringComparer.Ordinal.Equals(RecoveryStateCollection, MessageCollection)
            || StringComparer.Ordinal.Equals(RecoveryStateCollection, SubscriberCollection)
            || StringComparer.Ordinal.Equals(MessageCollection, SubscriberCollection))
        {
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(RecoveryStateCollection)}, " +
                $"{nameof(MessageCollection)}, and {nameof(SubscriberCollection)} must be distinct collections.");
        }

        // The derived "{MessageCollection}_counters" collection is part of the effective name
        // plan: a configured collection occupying it would receive the ack-counter document —
        // in the TTL-indexed recovery collection the reaper would silently delete the counter
        // and reset the same-tick delivery tie-breaker.
        var countersCollection = MongoDbChannelStore.CountersCollectionName(MessageCollection);
        if (StringComparer.Ordinal.Equals(RecoveryStateCollection, countersCollection)
            || StringComparer.Ordinal.Equals(SubscriberCollection, countersCollection))
        {
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}: '{countersCollection}' is reserved for the ack counter " +
                $"(derived from {nameof(MessageCollection)}); {nameof(RecoveryStateCollection)} and {nameof(SubscriberCollection)} must not use it.");
        }

        EnsurePersistedTtl(MessageRetention, nameof(MongoDbAsyncResponseChannelOptions), nameof(MessageRetention));
        EnsurePersistedTtl(DeliveryConfirmationTimeout, nameof(MongoDbAsyncResponseChannelOptions), nameof(DeliveryConfirmationTimeout));
        if (MessageRetention <= DeliveryConfirmationTimeout)
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(MessageRetention)} must exceed " +
                $"{nameof(DeliveryConfirmationTimeout)}: a message document pruned inside the confirmation window is " +
                "indistinguishable from an acknowledged one, so the response would be reported delivered and " +
                "lost-response recovery silently skipped.");
        EnsureTimerBacked(DeliveryConfirmationPollInterval, nameof(MongoDbAsyncResponseChannelOptions), nameof(DeliveryConfirmationPollInterval));
        EnsureTimerBacked(ListenerPollInterval, nameof(MongoDbAsyncResponseChannelOptions), nameof(ListenerPollInterval));
        EnsureTimerBacked(HistoryReconciliationInterval, nameof(MongoDbAsyncResponseChannelOptions), nameof(HistoryReconciliationInterval));
        if (FullSweepInterval is { } fullSweepInterval)
            EnsureTimerBacked(fullSweepInterval, nameof(MongoDbAsyncResponseChannelOptions), nameof(FullSweepInterval));
        EnsureTimerBacked(SubscriberHeartbeatInterval, nameof(MongoDbAsyncResponseChannelOptions), nameof(SubscriberHeartbeatInterval));
        EnsurePersistedTtl(SubscriberHeartbeatTimeout, nameof(MongoDbAsyncResponseChannelOptions), nameof(SubscriberHeartbeatTimeout));

        if (MaxRemoteStackTraceLength < 0)
            throw new InvalidOperationException($"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(MaxRemoteStackTraceLength)} must not be negative.");

        if (PendingMessageBatchSize <= 0)
            throw new InvalidOperationException($"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(PendingMessageBatchSize)} must be positive.");

        if (SubscriberHeartbeatInterval >= SubscriberHeartbeatTimeout)
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(SubscriberHeartbeatInterval)} must be less than " +
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(SubscriberHeartbeatTimeout)}.");

        if (PublishMaxAttempts <= 0)
            throw new InvalidOperationException($"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(PublishMaxAttempts)} must be positive.");

        EnsureTimerBacked(PublishRetryBaseDelay, nameof(MongoDbAsyncResponseChannelOptions), nameof(PublishRetryBaseDelay));
        EnsureTimerBacked(PublishRetryMaxDelay, nameof(MongoDbAsyncResponseChannelOptions), nameof(PublishRetryMaxDelay));
        if (PublishRetryBaseDelay > PublishRetryMaxDelay)
            throw new InvalidOperationException(
                $"{nameof(MongoDbAsyncResponseChannelOptions)}.{nameof(PublishRetryBaseDelay)} cannot exceed {nameof(PublishRetryMaxDelay)}.");
    }

}
