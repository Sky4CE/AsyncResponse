namespace AsyncResponse.Transports.MongoDB;

/// <summary>Options for the MongoDB AsyncResponse transport.</summary>
public sealed class MongoDbAsyncResponseTransportOptions
{
    /// <summary>The transport name reported to reply targets and the startup validator.</summary>
    public const string TransportName = "MongoDB";

    /// <summary>
    /// Optional MongoDB connection string used when no <c>IMongoDatabase</c> or <c>IMongoClient</c>
    /// is registered with the host.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Optional database name used when no <c>IMongoDatabase</c> is registered.</summary>
    public string? DatabaseName { get; set; }

    /// <summary>Collection storing worker, response-ingress, and dead-letter queue documents.</summary>
    public string MessageCollection { get; set; } = "asyncresponse_transport_messages";

    /// <summary>Creates the claim and housekeeping indexes on first use. Disable when provisioning owns index DDL.</summary>
    public bool AutoCreateIndexes { get; set; } = true;

    /// <summary>
    /// Claims the queue collection in the persisted cross-component ownership ledger
    /// (<c>asyncresponse_ownership</c>) at first use, so another AsyncResponse component — in
    /// this or any other process — misconfigured onto the same collection fails startup instead
    /// of silently corrupting data. Independent of <see cref="AutoCreateIndexes"/>. Disable only
    /// for least-privilege deployments that cannot write the ledger collection. Default: <c>true</c>.
    /// </summary>
    public bool UseOwnershipLedger { get; set; } = true;

    /// <summary>
    /// Wakes idle subscribers with a change stream watching inserts to the queue collection.
    /// Requires a replica set; when disabled — or when the server reports change streams as
    /// unsupported — subscribers fall back to <see cref="MongoDbSubscriberOptions.EmptyPollDelay"/>
    /// polling. Default: <c>true</c>.
    /// </summary>
    public bool UseChangeStreamWake { get; set; } = true;

    /// <summary>Logical queue name used by <see cref="MongoDbWorkerTransport"/>.</summary>
    public string WorkerQueue { get; set; } = "worker";

    /// <summary>Worker queue handling options.</summary>
    public MongoDbSubscriberOptions WorkerSubscriber { get; } = new();

    /// <summary>Logical queue name consumed by the hosted response-ingress subscriber.</summary>
    public string ResponseQueue { get; set; } = "response";

    /// <summary>Response queue handling options.</summary>
    public MongoDbSubscriberOptions ResponseSubscriber { get; } = new() { MaxConcurrency = 16 };

    /// <summary>Logical queue name that receives poison messages and already-ACKed background failures.</summary>
    public string DeadLetterQueue { get; set; } = "deadletter";

    /// <summary>Enables dead-lettering when a message exhausts attempts or fails after early ACK.</summary>
    public bool DeadLetterEnabled { get; set; } = true;

    /// <summary>
    /// How long dead-letter documents are retained before being pruned opportunistically. The
    /// dead-letter queue has no consumer by default, so without a retention its documents accumulate
    /// indefinitely. Leave <c>null</c> (the default) to keep them forever for manual inspection.
    /// </summary>
    public TimeSpan? DeadLetterRetention { get; set; }

    /// <summary>
    /// How long a claimed document remains locked before another subscriber may retry it. It also sets how
    /// long the server may take for a claim (this long, within 5 s and 5 min), and for how long an ACK or a
    /// release that does not get through is repeated. The dead-letter copy of a job already ACKed at enqueue
    /// is repeated for as long too, but for at least 90 s.
    /// </summary>
    public TimeSpan LockTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, <see cref="ResponseQueue"/> becomes the default target.
    /// The transport's own response subscriber reads that one only. What is sent to any other target is for a consumer
    /// of your own, which has to pass it to <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/>; the start warns
    /// about such a target.
    /// </summary>
    public Dictionary<string, MongoDbReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Header key stored in the document metadata for the AsyncResponse correlation id. Response
    /// messages may omit it when the id is present in the JSON body via <see cref="CorrelationIdJsonPaths"/>.
    /// </summary>
    public string CorrelationIdHeader { get; set; } = "AR-Correlation-Id";

    /// <summary>
    /// JSON paths inspected when a response message does not carry the correlation id in
    /// <see cref="CorrelationIdHeader"/>. Paths are case-insensitive and support nested JSON strings.
    /// </summary>
    public string[] CorrelationIdJsonPaths { get; set; } =
    [
        "CorrelationId",
        "CustomParameters",
        "CustomParameters.CorrelationId",
        "PubSubParams.CustomParameters",
        "PubSubParams.CustomParameters.CorrelationId",
        "DagJsonParameters.CorrelationId"
    ];

    /// <summary>Maximum attempts for MongoDB publish commands. Set to 1 to disable these retries.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>Initial delay before retrying a failed publish command.</summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Maximum delay between publish retry attempts.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Initial delay after a subscriber loop failure.</summary>
    public TimeSpan SubscriberRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Maximum delay after repeated subscriber loop failures.</summary>
    public TimeSpan SubscriberRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Bounds what a hosted subscriber waits for while it stops: the change-stream task, and beside it the
    /// ACK or release of its last document (at most a third of <see cref="LockTimeout"/>). Both take
    /// milliseconds when healthy; when they do not, they are abandoned anyway, so keep this short — it counts
    /// against the host's shutdown budget. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget that must contain MongoDB subscriber shutdown
    /// (<see cref="ShutdownTimeout"/>) plus <see cref="MongoDbSubscriberOptions.BackgroundDrainTimeout"/>
    /// when a subscriber uses <see cref="MongoDbAckMode.AckAfterEnqueue"/> — the sum of both
    /// subscribers' shutdown and <see cref="MongoDbSubscriberOptions.BackgroundDrainTimeout"/> when both
    /// use it, since the host stops them one after the other. Defaults to the Generic Host default of
    /// 30 seconds. Set to <c>null</c> only when this budget is validated externally.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Adds or replaces a named MongoDB reply target.</summary>
    public MongoDbAsyncResponseTransportOptions AddReplyTarget(string name, string responseQueue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(responseQueue);

        ReplyTargets[name] = new MongoDbReplyTargetOptions { ResponseQueue = responseQueue };
        return this;
    }
}

/// <summary>Options for one named MongoDB async-response reply target.</summary>
public sealed class MongoDbReplyTargetOptions
{
    /// <summary>Queue remote systems should insert response payload documents into.</summary>
    public string? ResponseQueue { get; set; }

    /// <summary>Additional values copied to the transport-neutral reply target.</summary>
    public Dictionary<string, string> Properties { get; } = new(StringComparer.Ordinal);
}

/// <summary>Controls when a MongoDB transport document is acknowledged relative to handling.</summary>
public enum MongoDbAckMode
{
    /// <summary>
    /// Delete the document only after the AsyncResponse handler completes successfully. Handler
    /// failures reschedule the document until <see cref="MongoDbSubscriberOptions.MaxDeliveryAttempts"/>
    /// is reached.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// Delete the document immediately after it is accepted into a bounded in-process background
    /// queue. Handler failures are logged, reported, and dead-lettered when enabled because the
    /// document has already been acknowledged.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>Describes a handler failure that happened after a MongoDB document was already acknowledged.</summary>
public sealed class MongoDbBackgroundFailureContext
{
    internal MongoDbBackgroundFailureContext(
        string queue,
        string subscriberRole,
        int attempt,
        string? correlationId,
        string payload,
        IReadOnlyDictionary<string, string> headers,
        Exception exception)
    {
        Queue = queue;
        SubscriberRole = subscriberRole;
        Attempt = attempt;
        CorrelationId = correlationId;
        Payload = payload;
        Headers = headers;
        Exception = exception;
    }

    /// <summary>The logical queue the document came from.</summary>
    public string Queue { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The delivery attempt count for the document.</summary>
    public int Attempt { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>
    /// The document's payload, as it was published. When no dead-letter copy could be written, this report is the
    /// job's last record: with <see cref="Headers"/> it can be stored and published again. The payload can hold
    /// personal data, so it does not belong in a log.
    /// </summary>
    public string Payload { get; }

    /// <summary>The document's headers. As confidential as <see cref="Payload"/>.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-queue MongoDB subscriber behavior.</summary>
public sealed class MongoDbSubscriberOptions
{
    /// <summary>Controls when a document is acknowledged. Defaults to <see cref="MongoDbAckMode.AckAfterHandlerCompletes"/>.</summary>
    public MongoDbAckMode AckMode { get; set; } = MongoDbAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Maximum documents claimed per subscriber loop pass. They are claimed one by one, each when there is a place
    /// for it, so this does not decide how many are handled at once: see <see cref="MaxConcurrency"/>, and
    /// <see cref="MongoDbAckMode.AckAfterEnqueue"/>. Default: <c>16</c>.
    /// </summary>
    public int BatchSize { get; set; } = 16;

    /// <summary>
    /// How many documents this subscriber works on at once in
    /// <see cref="MongoDbAckMode.AckAfterHandlerCompletes"/>. At least <c>1</c>. Default: <c>1</c>, and <c>16</c> on
    /// <see cref="MongoDbAsyncResponseTransportOptions.ResponseSubscriber"/>.
    /// <para>
    /// On the worker subscriber: raise it only when jobs may run beside each other in one process. A durable
    /// flow that only waits does not count (<see cref="MaxWaitingJobs"/>). On the response subscriber: each
    /// response waits until its waiter has confirmed it, so this bounds how many responses per second one
    /// replica delivers to waiters elsewhere. Within one replica, responses with the same correlation id keep
    /// their order. The recovery callback of a response whose waiter is gone runs as part of its delivery, so
    /// callbacks for different correlation ids run side by side; with <c>1</c> they run one at a time. Ignored in <see cref="MongoDbAckMode.AckAfterEnqueue"/>, where
    /// <see cref="BackgroundWorkerCount"/> decides.
    /// </para>
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows may wait in process at once (for the answer to a step, for a timer, for the lease
    /// of their run) without keeping the worker subscriber from its next job, in
    /// <see cref="MongoDbAckMode.AckAfterHandlerCompletes"/>. At least <c>0</c>, with which every wait holds up the
    /// queue. Default: <c>256</c>. On the response subscriber it counts recovery callbacks that wait for
    /// another response.
    /// <para>
    /// A waiting flow keeps its document claimed, because that is what wakes the run up again when the process
    /// dies. That costs one renewal of the lease every third of
    /// <see cref="MongoDbAsyncResponseTransportOptions.LockTimeout"/>. Past the limit the jobs behind still run, but
    /// only one at a time while waiting flows keep every other place, and each further one that waits holds them up
    /// for a second. A warning says so.
    /// </para>
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>
    /// Maximum delivery attempts before a failing document is deleted and written to the dead-letter
    /// queue. <c>0</c> means unlimited retries. Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>Delay before a failed document becomes available for redelivery. Default: <c>5s</c>.</summary>
    public TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Delay after an empty poll before checking again. Default: <c>250ms</c>.</summary>
    public TimeSpan EmptyPollDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Number of background workers used by <see cref="MongoDbAckMode.AckAfterEnqueue"/>.</summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>Maximum number of ACKed documents waiting in the background queue.</summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>Maximum time to wait for queued/running background handlers while stopping.</summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>Optional callback invoked when a background handler fails after the document was already acknowledged.</summary>
    public Func<MongoDbBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into ACK-after-enqueue behavior.</summary>
    public MongoDbSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);
        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = MongoDbAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;
        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;
        return this;
    }
}
