namespace AsyncResponse.Transports.Redis;

/// <summary>
/// Controls when a Redis stream message is acknowledged relative to AsyncResponse handling.
/// </summary>
public enum RedisAckMode
{
    /// <summary>
    /// ACK only after the AsyncResponse handler completes successfully. If the handler throws, the
    /// message stays in the Redis pending-entry list and is reclaimed after
    /// <see cref="RedisSubscriberOptions.PendingMessageMinIdleTime"/>.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// ACK immediately after the stream entry is accepted into a bounded in-process background
    /// queue. Handler failures are logged, reported through
    /// <see cref="RedisSubscriberOptions.OnBackgroundFailure"/>, and dead-lettered when enabled
    /// because Redis has already been ACKed.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>
/// Describes a handler failure that happened after a Redis stream entry was already ACKed by
/// <see cref="RedisAckMode.AckAfterEnqueue"/>.
/// </summary>
public sealed class RedisBackgroundFailureContext
{
    internal RedisBackgroundFailureContext(
        string stream,
        string consumerGroup,
        string subscriberRole,
        string messageId,
        string? correlationId,
        string payload,
        Exception exception)
    {
        Stream = stream;
        ConsumerGroup = consumerGroup;
        SubscriberRole = subscriberRole;
        MessageId = messageId;
        CorrelationId = correlationId;
        Payload = payload;
        Exception = exception;
    }

    /// <summary>The Redis stream the entry came from.</summary>
    public string Stream { get; }

    /// <summary>The Redis consumer group that received the entry.</summary>
    public string ConsumerGroup { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The Redis stream entry id.</summary>
    public string MessageId { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>
    /// The entry's payload, as it was published. When no dead-letter copy could be written, this report is the job's last
    /// record: appended to the stream again, in the field <see cref="RedisAsyncResponseTransportOptions.PayloadField"/>, the
    /// job runs once more. The payload can hold personal data, so it does not belong in a log.
    /// </summary>
    public string Payload { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-stream Redis subscriber behavior.</summary>
public sealed class RedisSubscriberOptions
{
    /// <summary>
    /// Controls when a Redis stream entry is ACKed. Defaults to
    /// <see cref="RedisAckMode.AckAfterHandlerCompletes"/>.
    /// </summary>
    public RedisAckMode AckMode { get; set; } = RedisAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Maximum number of new stream entries read per polling command under
    /// <see cref="RedisAckMode.AckAfterEnqueue"/>. Default: <c>16</c>.
    /// <see cref="RedisAckMode.AckAfterHandlerCompletes"/> reads one entry at a time: Redis counts
    /// a delivery when it hands the entry over, so every entry read behind a handler that crashes
    /// the process or runs for hours would have its delivery count bumped, or sit pinned here,
    /// without ever having run.
    /// </summary>
    public int BatchSize { get; set; } = 16;

    /// <summary>
    /// How many entries this subscriber works on at once under
    /// <see cref="RedisAckMode.AckAfterHandlerCompletes"/>; at least 1. Default: <c>1</c>, and <c>16</c> on
    /// <see cref="RedisAsyncResponseTransportOptions.ResponseSubscriber"/>. Raise it for the worker subscriber only
    /// when jobs may run beside each other in one process. Responses with the same correlation id keep their
    /// order. <see cref="RedisAckMode.AckAfterEnqueue"/> goes by <see cref="BackgroundWorkerCount"/> instead.
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows may wait in process (for an answer, a timer, the lease of their run) without keeping
    /// the worker subscriber from its next job; at least 0. Default: <c>256</c>. Each keeps its entry pending, which
    /// costs one <c>XCLAIM</c> every third of <see cref="PendingMessageMinIdleTime"/>. Past the limit the jobs
    /// behind still run, but only one at a time while waiting flows keep every other place, and each further one
    /// that waits holds them up for a second. A warning says so. On the response subscriber it counts recovery callbacks that wait for another response. Only used
    /// under <see cref="RedisAckMode.AckAfterHandlerCompletes"/>.
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>Delay between empty XREADGROUP polls. Default: <c>50ms</c>.</summary>
    public TimeSpan EmptyPollDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// How long a failed pending entry must be idle before another loop claims it for retry. An entry that is
    /// being worked on is kept from getting that old by a heartbeat every third of this time, and a finished one
    /// whose acknowledgement does not get through is acknowledged again for up to this long. The dead-letter copy of a
    /// job that failed after an early ACK is repeated for as long. Default: <c>30s</c>.
    /// <para>
    /// A replica refreshes its entries by its own value, and its peers claim them by theirs. Where one value is three
    /// times the other, a job that runs for longer than the shorter one is started a second time beside itself. So no
    /// more than double or halve it in one rolling deployment, or stop the old replicas first.
    /// </para>
    /// </summary>
    public TimeSpan PendingMessageMinIdleTime { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How often the subscriber begins to scan the pending-entry list for retryable entries, with the oldest. A scan
    /// goes on, one <see cref="PendingClaimBatchSize"/> after the other, until it has come to the end of the list or the
    /// next one begins. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan PendingClaimInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of pending entries listed at a time. Default: <c>16</c>. Under
    /// <see cref="RedisAckMode.AckAfterEnqueue"/> they are claimed together; under
    /// <see cref="RedisAckMode.AckAfterHandlerCompletes"/> each is claimed (XCLAIM, which bumps its
    /// delivery count) only right before it runs. Entries that are tried again take turns with new ones.
    /// </summary>
    public int PendingClaimBatchSize { get; set; } = 16;

    /// <summary>
    /// Maximum number of delivery attempts before a failing message is ACKed and written to the
    /// dead-letter stream. <c>0</c> means unlimited retries. Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>
    /// Number of background workers used by <see cref="RedisAckMode.AckAfterEnqueue"/>.
    /// Must be explicitly set to a positive value for early ACK mode.
    /// </summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>
    /// Maximum number of entries waiting in the background queue for
    /// <see cref="RedisAckMode.AckAfterEnqueue"/>. When full, the entry remains pending for retry.
    /// </summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>
    /// Maximum time the hosted subscriber's stop spends on the background queue: three quarters
    /// let queued and running handlers finish, and the last quarter is reserved for dead-lettering
    /// and reporting (<see cref="OnBackgroundFailure"/>) the already-ACKed entries still queued
    /// when that lapses — Redis will not redeliver them.
    /// </summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the Redis entry was already
    /// ACKed. Use it to increment operator-visible metrics or alert on already-ACKed work.
    /// </summary>
    public Func<RedisBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into ACK-after-enqueue behavior.</summary>
    public RedisSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);

        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = RedisAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;

        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;

        return this;
    }
}
