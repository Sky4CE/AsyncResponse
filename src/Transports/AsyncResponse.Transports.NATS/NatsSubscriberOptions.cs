namespace AsyncResponse.Transports.NATS;

/// <summary>
/// Controls when a NATS JetStream message is acknowledged relative to AsyncResponse handling.
/// </summary>
public enum NatsAckMode
{
    /// <summary>
    /// ACK only after the AsyncResponse handler completes successfully. If the handler throws, the
    /// message is NAKed and redelivered after <see cref="NatsSubscriberOptions.RedeliveryDelay"/>
    /// until <see cref="NatsSubscriberOptions.MaxDeliveryAttempts"/> is reached.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// ACK immediately after the message is accepted into a bounded in-process background queue.
    /// Handler failures are logged, reported through
    /// <see cref="NatsSubscriberOptions.OnBackgroundFailure"/>, and dead-lettered when enabled because
    /// JetStream has already been ACKed.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>
/// Describes a handler failure that happened after a NATS JetStream message was already ACKed by
/// <see cref="NatsAckMode.AckAfterEnqueue"/>.
/// </summary>
public sealed class NatsBackgroundFailureContext
{
    internal NatsBackgroundFailureContext(
        string subject,
        string consumer,
        string subscriberRole,
        long numDelivered,
        string? correlationId,
        Exception exception)
    {
        Subject = subject;
        Consumer = consumer;
        SubscriberRole = subscriberRole;
        NumDelivered = numDelivered;
        CorrelationId = correlationId;
        Exception = exception;
    }

    /// <summary>The NATS subject the message came from.</summary>
    public string Subject { get; }

    /// <summary>The durable JetStream consumer that received the message.</summary>
    public string Consumer { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The JetStream delivery count for the message.</summary>
    public long NumDelivered { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-subject NATS JetStream subscriber behavior.</summary>
public sealed class NatsSubscriberOptions
{
    /// <summary>Controls when a message is ACKed. Defaults to <see cref="NatsAckMode.AckAfterHandlerCompletes"/>.</summary>
    public NatsAckMode AckMode { get; set; } = NatsAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// How many messages one subscriber works on at once in
    /// <see cref="NatsAckMode.AckAfterHandlerCompletes"/>. 1 to 1,000,000. Default: <c>1</c> for worker jobs
    /// (<see cref="NatsAsyncResponseTransportOptions.WorkerSubscriber"/>), <c>16</c> for responses
    /// (<see cref="NatsAsyncResponseTransportOptions.ResponseSubscriber"/>). Raise it for jobs only when
    /// they may run beside each other in one process. Responses with the same correlation id keep their
    /// order. In <see cref="NatsAckMode.AckAfterEnqueue"/> <see cref="BackgroundWorkerCount"/> decides.
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows may wait in process (for an answer, a timer, the lease of their run) without
    /// keeping the worker subscriber from its next job, in
    /// <see cref="NatsAckMode.AckAfterHandlerCompletes"/>. Each keeps its message unacknowledged for the
    /// whole wait, which costs an in-progress signal every third of the ack wait. Past the limit the jobs
    /// behind still run, but only one at a time while waiting flows keep every other place, and each further one
    /// that waits holds them up for a second. A warning says so. <c>0</c>: every wait holds up the queue. Default: <c>256</c>. On the response subscriber it counts
    /// recovery callbacks that wait for another response.
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>
    /// Maximum number of messages one fetch pulls from the consumer in
    /// <see cref="NatsAckMode.AckAfterEnqueue"/> mode, where each message is settled as it is
    /// accepted into the background queue. In the default
    /// <see cref="NatsAckMode.AckAfterHandlerCompletes"/> mode a fetch pulls no more messages than can
    /// start at once (<see cref="MaxConcurrency"/>), whatever this is set to: JetStream counts a delivery
    /// when it hands a message over, so messages prefetched behind a handler that kills the process would
    /// lose a delivery attempt without ever running. 1 to 1,000,000. Default: <c>16</c>.
    /// </summary>
    public int BatchSize { get; set; } = 16;

    /// <summary>
    /// Maximum number of delivery attempts before a failing message is ACKed and written to the
    /// dead-letter subject. <c>0</c> means unlimited retries. Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>Delay requested when NAKing a failed message, so redelivery is not immediate. Default: <c>5s</c>.</summary>
    public TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Number of background workers used by <see cref="NatsAckMode.AckAfterEnqueue"/>. 1 to 1,000,000 for early ACK.</summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>
    /// Maximum number of messages waiting in the background queue for
    /// <see cref="NatsAckMode.AckAfterEnqueue"/>. When full, the consume loop pauses pulling new
    /// messages until a background worker frees capacity; a message caught waiting when the
    /// subscriber stops is NAKed so JetStream redelivers it.
    /// </summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>
    /// Maximum time to wait for queued/running background handlers while the hosted subscriber stops. Settlements
    /// that get no answer from the server take at most a quarter of it, and at most 5 seconds. Default: <c>20s</c>.
    /// </summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the JetStream message was
    /// already ACKed. Use it to increment operator-visible metrics or alert on already-ACKed work.
    /// </summary>
    public Func<NatsBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into ACK-after-enqueue (early ACK) behavior.</summary>
    public NatsSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);

        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = NatsAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;

        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;

        return this;
    }
}
