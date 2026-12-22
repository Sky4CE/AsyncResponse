namespace AsyncResponse.Transports.AzureServiceBus;

/// <summary>Options for the Azure Service Bus AsyncResponse transport.</summary>
public sealed class AzureServiceBusAsyncResponseOptions
{
    /// <summary>The transport name reported to reply targets and startup validation.</summary>
    public const string TransportName = "AzureServiceBus";

    /// <summary>
    /// Service Bus namespace connection string. Required unless an <see cref="Azure.Messaging.ServiceBus.ServiceBusClient"/>
    /// singleton is already registered in the application's service container.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Service Bus queue used by <see cref="AzureServiceBusWorkerTransport"/> to publish worker jobs.</summary>
    public string WorkerQueue { get; set; } = "asyncresponse-worker";

    /// <summary>Worker queue handling options.</summary>
    public AzureServiceBusSubscriberOptions WorkerSubscriber { get; } = new();

    /// <summary>Service Bus queue consumed by the hosted response-ingress subscriber.</summary>
    public string ResponseQueue { get; set; } = "asyncresponse-response";

    /// <summary>Response queue handling options.</summary>
    public AzureServiceBusSubscriberOptions ResponseSubscriber { get; } = new();

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, <see cref="ResponseQueue"/> becomes the default reply target.
    /// </summary>
    public Dictionary<string, AzureServiceBusReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Application property used to carry the AsyncResponse correlation id. The transport also sets the
    /// Service Bus system <c>CorrelationId</c> property for interoperability.
    /// </summary>
    public string CorrelationIdProperty { get; set; } = "correlationId";

    /// <summary>
    /// JSON paths inspected when a response message does not carry the correlation id in the Service
    /// Bus system property or <see cref="CorrelationIdProperty"/>. Paths are case-insensitive and
    /// support nested JSON strings.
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

    /// <summary>
    /// Maximum messages requested from Service Bus in one receive call (in
    /// <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/> still capped by the background queue's
    /// free capacity). The worker subscriber in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/> receives one message at a time:
    /// it runs handlers serially, and every message a receive hands over is locked — and counted
    /// when its lock lapses — whether or not its handler ever starts. The response subscriber keeps
    /// the batch in both modes, although its handler is not always short: a response whose waiter
    /// is gone runs that correlation's recovery callbacks inline, retries included, so keep
    /// <see cref="AzureServiceBusSubscriberOptions.LockRenewalInterval"/> set on
    /// <see cref="ResponseSubscriber"/> (the default) where callbacks can be slow, or the locks of
    /// the batch-mates queued behind them lapse and a peer runs them as well. Default: <c>16</c>.
    /// </summary>
    public int MaxMessagesPerReceive { get; set; } = 16;

    /// <summary>Maximum time a subscriber receive call waits for messages before polling again.</summary>
    public TimeSpan ReceiveWaitTime { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Maximum attempts for Service Bus send operations. Set to 1 to disable transport-level retries.</summary>
    public int PublishMaxAttempts { get; set; } = 3;

    /// <summary>Initial delay before retrying a failed send operation.</summary>
    public TimeSpan PublishRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Maximum delay between send retry attempts.</summary>
    public TimeSpan PublishRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Initial delay after a subscriber loop failure.</summary>
    public TimeSpan SubscriberRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Maximum delay after repeated subscriber loop failures.</summary>
    public TimeSpan SubscriberRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Bounds receiver/sender close and the lock-renewal task join while a hosted subscriber
    /// stops, and the receiver close before a failed subscriber is restarted; without renewal,
    /// handing a batch's unstarted messages back and the receiver close
    /// after it share one. These complete in milliseconds when healthy; when they do not, the work
    /// is abandoned anyway, so keep this short — it counts against the host's shutdown budget.
    /// Default: <c>5s</c>.
    /// </summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget each subscriber's stop path must fit, validated at startup: in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>, two
    /// <see cref="ShutdownTimeout"/>s with
    /// <see cref="AzureServiceBusSubscriberOptions.LockRenewalInterval"/> set (the lock-renewal
    /// join, then the receiver close) or one without; in
    /// <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/>,
    /// <see cref="AzureServiceBusSubscriberOptions.BackgroundDrainTimeout"/> plus one
    /// <see cref="ShutdownTimeout"/> — the SUM of both subscribers' when both use that mode, because
    /// the host stops them one after the other inside this one budget. Defaults to the Generic Host
    /// default of 30 seconds; set it to <c>null</c> only when this budget is validated externally.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Adds or replaces a named Azure Service Bus reply target.</summary>
    public AzureServiceBusAsyncResponseOptions AddReplyTarget(string name, string queue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);

        ReplyTargets[name] = new AzureServiceBusReplyTargetOptions { Queue = queue };
        return this;
    }
}

/// <summary>Options for one named Azure Service Bus async-response reply target.</summary>
public sealed class AzureServiceBusReplyTargetOptions
{
    /// <summary>Queue remote systems should publish responses to.</summary>
    public string? Queue { get; set; }

    /// <summary>Additional values copied to the transport-neutral reply target.</summary>
    public Dictionary<string, string> Properties { get; } = new(StringComparer.Ordinal);
}

/// <summary>Controls when a Service Bus message is acknowledged relative to handling.</summary>
public enum AzureServiceBusAckMode
{
    /// <summary>
    /// Complete the message only after the AsyncResponse handler completes successfully. Handler
    /// failures abandon the message until <see cref="AzureServiceBusSubscriberOptions.MaxDeliveryAttempts"/>
    /// is reached, then move it to the Service Bus dead-letter subqueue.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// Complete the message immediately after it is accepted into a bounded in-process background
    /// queue. Handler failures are logged and reported through <see cref="AzureServiceBusSubscriberOptions.OnBackgroundFailure"/>
    /// because the original Service Bus lock has already been completed.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>Describes a handler failure that happened after a Service Bus message was already completed.</summary>
public sealed class AzureServiceBusBackgroundFailureContext
{
    internal AzureServiceBusBackgroundFailureContext(
        string queue,
        string subscriberRole,
        long sequenceNumber,
        string messageId,
        string? correlationId,
        Exception exception)
    {
        Queue = queue;
        SubscriberRole = subscriberRole;
        SequenceNumber = sequenceNumber;
        MessageId = messageId;
        CorrelationId = correlationId;
        Exception = exception;
    }

    /// <summary>The Service Bus queue the message came from.</summary>
    public string Queue { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The Service Bus sequence number for the already-completed message.</summary>
    public long SequenceNumber { get; }

    /// <summary>The Service Bus message id.</summary>
    public string MessageId { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-queue Azure Service Bus subscriber behavior.</summary>
public sealed class AzureServiceBusSubscriberOptions
{
    /// <summary>Controls when a message is completed. Defaults to <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>.</summary>
    public AzureServiceBusAckMode AckMode { get; set; } = AzureServiceBusAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Maximum delivery attempts before a failing message is dead-lettered. <c>0</c> means unlimited
    /// application-level retries and leaves any broker-level MaxDeliveryCount policy to Service Bus.
    /// Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>
    /// Number of messages the receiver prefetches locally. Default: <c>0</c>.
    /// Service Bus locks a prefetched message from the moment it is buffered, but the lock-renewal
    /// heartbeat covers only messages a receive has returned: a buffered message's lock ticks away
    /// in the client and is never renewed. In <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>
    /// handlers run one at a time, so a buffered message waits behind every handler ahead of it —
    /// keep <c>PrefetchCount × handler latency</c> well under the queue's <c>LockDuration</c>, or
    /// leave this at <c>0</c>; otherwise buffered messages are handed out after their locks
    /// expired, run a second time on a peer, and inflate <c>DeliveryCount</c> toward
    /// <see cref="MaxDeliveryAttempts"/>. In <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/> the
    /// same happens whenever the background queue stays saturated for longer than the
    /// <c>LockDuration</c>: the receive loop waits for capacity while the buffer keeps its
    /// messages locked, so keep this at <c>0</c>, or well under what the background workers drain
    /// within one <c>LockDuration</c>. Startup logs a warning when it is positive in either mode.
    /// </summary>
    public int PrefetchCount { get; set; }

    /// <summary>
    /// Heartbeat cadence for renewing the peek lock of a received message while its
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/> handler runs (the worker
    /// subscriber receives one message at a time in that mode). Each beat calls <c>RenewMessageLockAsync</c>
    /// for every received message not settled yet, so a slow handler does not let its lock expire
    /// and cause duplicate processing. The heartbeat is not ended by the host stop: it ends when the
    /// handler has returned and its message is settled, or as soon as a failed one is being
    /// abandoned. Renewal failures are logged and processing continues — the message simply
    /// redelivers, preserving at-least-once semantics; a lock reported lost is not renewed again.
    /// Set to <c>null</c> to disable renewal. Ignored in
    /// <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/> (messages are already completed).
    /// Keep this comfortably below the queue's <c>LockDuration</c> (Azure's default is 60 seconds,
    /// its maximum 5 minutes): the first renewal only fires after one full interval, so an interval
    /// at or above the lock duration can never beat lock expiry — startup rejects 5 minutes or more.
    /// Default: <c>10 seconds</c>.
    /// </summary>
    public TimeSpan? LockRenewalInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Number of background workers used by <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/>.</summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>Maximum number of completed messages waiting in the background queue.</summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>Maximum time to wait for queued/running background handlers while stopping.</summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>Optional callback invoked when a background handler fails after the message was already completed.</summary>
    public Func<AzureServiceBusBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into complete-after-enqueue behavior.</summary>
    public AzureServiceBusSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);
        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = AzureServiceBusAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;
        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;
        return this;
    }
}
