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
    public AzureServiceBusSubscriberOptions ResponseSubscriber { get; } = new() { MaxConcurrency = 16 };

    /// <summary>The logical reply target name used by <c>WithReplyTarget()</c>. Default: <c>default</c>.</summary>
    public string DefaultReplyTargetName { get; set; } = "default";

    /// <summary>
    /// Named reply targets exposed to Core through <see cref="IAsyncResponseReplyTargetProvider"/>.
    /// When empty, <see cref="ResponseQueue"/> becomes the default reply target.
    /// The transport's own response subscriber reads that one only. What is sent to any other target is for a consumer
    /// of your own, which has to pass it to <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/>; the start warns
    /// about such a target.
    /// </summary>
    public Dictionary<string, AzureServiceBusReplyTargetOptions> ReplyTargets { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Application property that carries the AsyncResponse correlation id. The transport also sets the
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
    /// Maximum messages requested from Service Bus in one receive call. Every message a receive hands over is
    /// locked — and counted when its lock lapses — whether or not its handler ever starts, so a subscriber
    /// asks for no more than it can start at once: as many as it has free places
    /// (<see cref="AzureServiceBusSubscriberOptions.MaxConcurrency"/>, so a worker with the default of
    /// <c>1</c> receives one at a time), or, in <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/>, as many
    /// as the background queue has room for. A response whose waiter
    /// is gone runs that correlation's recovery callbacks, retries included, so keep
    /// <see cref="AzureServiceBusSubscriberOptions.LockRenewalInterval"/> set on
    /// <see cref="ResponseSubscriber"/> (the default) where callbacks can be slow, or the lock lapses
    /// under one and a peer runs it as well. Default: <c>16</c>.
    /// </summary>
    public int MaxMessagesPerReceive { get; set; } = 16;

    /// <summary>
    /// Maximum time a subscriber receive call waits for messages before polling again. A stop lets the receive
    /// that is under way end by itself, so that what it brings can be given back: a stop that finds the queue
    /// idle takes up to this long, and at most half of <see cref="ShutdownTimeout"/>. Default: <c>1s</c>.
    /// </summary>
    public TimeSpan ReceiveWaitTime { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Maximum attempts for Service Bus send operations. Set to 1 to disable transport-level retries. A
    /// send that gets no answer is not repeated. With the client the transport creates from
    /// <see cref="ConnectionString"/> it is given up after one minute; a <c>ServiceBusClient</c> you
    /// register waits as long as its own retry options say (four tries of 60 seconds each by default).
    /// The message may have been accepted all the same.
    /// </summary>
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
    /// Bounds the calls a stopping subscriber still waits for. One <c>ShutdownTimeout</c> covers the receive
    /// that is under way (<see cref="ReceiveWaitTime"/>) and, counted anew from the return of its last handler,
    /// settling what was in hand, handing back what never started and joining the lock renewals; another one
    /// covers abandoning the messages that wait for their
    /// <see cref="AzureServiceBusSubscriberOptions.RedeliveryDelay"/> and closing the receiver. Without
    /// lock renewal all of them share one. It also bounds the receiver close before a failed subscriber
    /// is restarted, and the sender close. These complete in milliseconds when healthy; a call that does
    /// not is left running and its message is redelivered if it never lands. So keep this short, because it
    /// counts against the host's shutdown budget, but not below two seconds: after messages have been given
    /// back the receiver stays open for a moment, for half of the time left at most, since Service Bus may
    /// send them straight back to it. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The hosting shutdown budget each subscriber's stop path must fit, validated at startup: in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>, two
    /// <see cref="ShutdownTimeout"/>s with
    /// <see cref="AzureServiceBusSubscriberOptions.LockRenewalInterval"/> set (the last settlement
    /// with the lock-renewal join, then the receiver close) or one without; in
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
    /// Complete the message only after the AsyncResponse handler completes successfully. A failed
    /// message is abandoned after <see cref="AzureServiceBusSubscriberOptions.RedeliveryDelay"/> until
    /// <see cref="AzureServiceBusSubscriberOptions.MaxDeliveryAttempts"/> is reached, then moved to the
    /// Service Bus dead-letter subqueue.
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
        string body,
        IReadOnlyDictionary<string, object?> applicationProperties,
        Exception exception)
    {
        Queue = queue;
        SubscriberRole = subscriberRole;
        SequenceNumber = sequenceNumber;
        MessageId = messageId;
        CorrelationId = correlationId;
        Body = body;
        ApplicationProperties = applicationProperties;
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

    /// <summary>
    /// The message body, as it was received: Service Bus has forgotten the message, so this is the only
    /// copy left to replay or to dead-letter. It is the application's own data and may be sensitive:
    /// keep it out of logs.
    /// </summary>
    public string Body { get; }

    /// <summary>The application properties the message carried.</summary>
    public IReadOnlyDictionary<string, object?> ApplicationProperties { get; }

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
    /// How long a failed message waits before it is delivered again, in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>. Service Bus has no delayed
    /// abandon: an abandoned message is available again at once, and without a pause a dependency that
    /// is down for a second takes a message through all its <see cref="MaxDeliveryAttempts"/>. The
    /// subscriber therefore keeps the failed message locked for this long, abandons it then, and goes
    /// on with the next message meanwhile. Default: <c>5s</c>; <c>0</c> abandons at once.
    /// <para>
    /// The wait never outlasts the message's lock, so the queue's <c>LockDuration</c> (60 seconds by
    /// default) is the real maximum; startup rejects 5 minutes or more, which no lock lasts. A stopping
    /// subscriber abandons its waiting messages at once. Once 250 messages wait, the subscriber
    /// receives nothing until one of them is due. With <see cref="PrefetchCount"/> set, a waiting message
    /// keeps its place in the prefetch window, so at most a third of the window (rounded up, and none with
    /// a window of 1) may wait, those of waiting durable flows included; any other failed message is
    /// abandoned at once.
    /// </para>
    /// </summary>
    public TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Number of messages the receiver prefetches locally. Default: <c>0</c>.
    /// Service Bus locks a prefetched message from the moment it is buffered, but the lock-renewal
    /// heartbeat covers only messages a receive has returned: a buffered message's lock ticks away
    /// in the client and is never renewed. In <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>
    /// a buffered message waits behind every handler ahead of it —
    /// keep <c>PrefetchCount × handler latency</c> well under the queue's <c>LockDuration</c>, or
    /// leave this at <c>0</c>; otherwise buffered messages are handed out after their locks
    /// expired, run a second time on a peer, and inflate <c>DeliveryCount</c> toward
    /// <see cref="MaxDeliveryAttempts"/>. In <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/> the
    /// same happens whenever the background queue stays saturated for longer than the
    /// <c>LockDuration</c>: the receive loop waits for capacity while the buffer keeps its
    /// messages locked, so keep this at <c>0</c>, or well under what the background workers drain
    /// within one <c>LockDuration</c>. Startup logs a warning when it is positive in either mode.
    /// A message that waits, for its <see cref="RedeliveryDelay"/> or with its durable flow, keeps its
    /// place in the window. So at most a third of it may wait, and with <c>1</c> none: any other failed
    /// message is retried at once. With more flows than that waiting, Service Bus hands out nothing more to
    /// this process until one of them goes on, whatever <see cref="MaxWaitingJobs"/> says; a warning says so.
    /// Leave this at <c>0</c> where durable flows wait.
    /// </summary>
    public int PrefetchCount { get; set; }

    /// <summary>
    /// Heartbeat cadence for renewing the peek lock of a received message in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>, from its receive until it is settled:
    /// while its handler runs, and while its durable flow waits in process. Each beat calls
    /// <c>RenewMessageLockAsync</c>, so neither a slow handler nor a long wait lets the lock expire
    /// and cause duplicate processing. The heartbeat is not ended by the host stop: it ends when the
    /// handler has returned and its message is settled, or as soon as its handler has failed. A renewal
    /// that fails, or gets no answer within one interval, is logged and repeated after about a second, a
    /// little later each time, while processing continues — should the lock lapse all the same, the message
    /// simply redelivers, preserving at-least-once semantics; a lock reported lost is not renewed again.
    /// Set to <c>null</c> to disable renewal. Ignored in
    /// <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/> (messages are already completed).
    /// Keep this comfortably below the queue's <c>LockDuration</c> (Azure's default is 60 seconds,
    /// its maximum 5 minutes): the first renewal only fires after one full interval, so an interval
    /// at or above the lock duration can never beat lock expiry — startup rejects 5 minutes or more.
    /// Default: <c>10 seconds</c>.
    /// </summary>
    public TimeSpan? LockRenewalInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How many messages this subscriber works on at once in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>. At least <c>1</c>. Default:
    /// <c>1</c>, and <c>16</c> on <see cref="AzureServiceBusAsyncResponseOptions.ResponseSubscriber"/>.
    /// <para>
    /// On the worker subscriber: raise it only when jobs may run beside each other in one process. One receive
    /// then asks for as many jobs as there are free places
    /// (<see cref="AzureServiceBusAsyncResponseOptions.MaxMessagesPerReceive"/>). A
    /// durable flow that only waits does not count (<see cref="MaxWaitingJobs"/>). On the response
    /// subscriber: each response waits until its waiter has confirmed it, so this bounds how many
    /// responses per second one replica delivers to waiters elsewhere. Within one replica, responses
    /// with the same correlation id keep their order. Ignored in
    /// <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/>, where <see cref="BackgroundWorkerCount"/>
    /// decides.
    /// </para>
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows may wait in process at once (for the answer to a step, for a timer, for the
    /// lease of their run) without keeping the worker subscriber from its next job, in
    /// <see cref="AzureServiceBusAckMode.AckAfterHandlerCompletes"/>. At least <c>0</c>, with which every
    /// wait holds up the queue. Default: <c>256</c>. On the response subscriber it counts recovery callbacks
    /// that wait for another response.
    /// <para>
    /// A waiting flow keeps its message locked, because that is what wakes the run up again when the
    /// process dies, and its lock is renewed every <see cref="LockRenewalInterval"/>. Past the limit the jobs
    /// behind still run, but only one at a time while waiting flows keep every other place, and each further one
    /// that waits holds them up for a second. A warning says so. A waiting message keeps its
    /// place in the prefetch window, so with a <see cref="PrefetchCount"/> at most a third of the window
    /// may wait, flows and failed messages together (rounded up, and none with a window of 1).
    /// </para>
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>Number of background workers used by <see cref="AzureServiceBusAckMode.AckAfterEnqueue"/>.</summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>Maximum number of completed messages waiting in the background queue.</summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>Maximum time to wait for queued/running background handlers while stopping.</summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the message was already
    /// completed, and for every completed message a stop could not start any more. The context carries
    /// the message, so use it to publish to a dead-letter path or to replay the job.
    /// </summary>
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
