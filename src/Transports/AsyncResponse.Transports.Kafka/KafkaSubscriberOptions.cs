namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// Controls when a Kafka message's offset is committed relative to AsyncResponse handling.
/// </summary>
public enum KafkaAckMode
{
    /// <summary>
    /// Commit the offset only after the AsyncResponse handler completes. If the handler throws, the
    /// message is retried in-process with backoff (Kafka offsets cannot NACK a single message);
    /// after <see cref="KafkaSubscriberOptions.MaxDeliveryAttempts"/> the message is produced to
    /// the dead-letter topic and its offset is committed so the partition keeps moving. While that
    /// produce keeps failing, the message's partition — and no other — waits at it: the produce is
    /// tried again with backoff, the handler is not run again, and each failure is logged at Error.
    /// Messages are processed serially per partition, and across the partitions of one replica too as
    /// long as their handlers are quick: the subscriber waits for each one before it takes the next
    /// message. A handler still running after
    /// <see cref="KafkaSubscriberOptions.DetachHandlerAfter"/> is detached: its partition is
    /// paused, the handler (retries included) runs on while the poll thread keeps polling — the
    /// consumer's other partitions, its <c>max.poll.interval.ms</c> liveness, and rebalance
    /// callbacks all continue — and the offset is stored once the handler settles. So a durable flow
    /// may await a remote step or sleep on a timer for minutes without costing the consumer its place in
    /// the group. The response subscriber handles the responses of different partitions side by side.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// Commit the offset immediately after the message is accepted into a bounded in-process
    /// background queue. Handler failures are retried in-process, logged, reported through
    /// <see cref="KafkaSubscriberOptions.OnBackgroundFailure"/>, and dead-lettered when enabled
    /// because the offset has already been committed. When the queue stays full, consumption is
    /// paused on all assigned partitions until half of it is free.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>
/// Describes a handler failure that happened after a Kafka message's offset was already committed
/// by <see cref="KafkaAckMode.AckAfterEnqueue"/>.
/// </summary>
public sealed class KafkaBackgroundFailureContext
{
    internal KafkaBackgroundFailureContext(
        string topic,
        string consumerGroup,
        string subscriberRole,
        int partition,
        long offset,
        string? correlationId,
        Exception exception)
    {
        Topic = topic;
        ConsumerGroup = consumerGroup;
        SubscriberRole = subscriberRole;
        Partition = partition;
        Offset = offset;
        CorrelationId = correlationId;
        Exception = exception;
    }

    /// <summary>The Kafka topic the message came from.</summary>
    public string Topic { get; }

    /// <summary>The Kafka consumer group that received the message.</summary>
    public string ConsumerGroup { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The Kafka partition the message was read from.</summary>
    public int Partition { get; }

    /// <summary>The Kafka offset of the message within its partition.</summary>
    public long Offset { get; }

    /// <summary>The AsyncResponse correlation id, when one was available.</summary>
    public string? CorrelationId { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }
}

/// <summary>Per-topic Kafka subscriber behavior.</summary>
public sealed class KafkaSubscriberOptions
{
    private static readonly TimeSpan DefaultHandlerRetryBaseDelay = TimeSpan.FromSeconds(2.5);
    private TimeSpan? _handlerRetryBaseDelay;

    /// <summary>
    /// Controls when a Kafka message's offset is committed. Defaults to
    /// <see cref="KafkaAckMode.AckAfterHandlerCompletes"/>.
    /// </summary>
    public KafkaAckMode AckMode { get; set; } = KafkaAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Maximum time one poll waits for a message before the subscriber loop re-checks cancellation
    /// and backpressure state. A value above one second is polled in steps of one second, so that a stop
    /// is noticed in time. Default: <c>200ms</c>.
    /// </summary>
    public TimeSpan PollTimeout { get; set; } = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// The short poll slice used while the poll thread is waiting on in-process work: capacity
    /// re-checks while consumption is paused because the <see cref="KafkaAckMode.AckAfterEnqueue"/>
    /// background queue is full, and completion checks while
    /// <see cref="KafkaAckMode.AckAfterHandlerCompletes"/> handlers run detached (a finished
    /// handler's offset is stored and its partition resumed within one slice). A response that waits
    /// behind another one of its partition does not wait for a slice to end. Default: <c>50ms</c>.
    /// </summary>
    public TimeSpan BackpressurePollDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// In <see cref="KafkaAckMode.AckAfterHandlerCompletes"/> mode, how long the poll thread waits for a
    /// message's handler inline before detaching it. A handler that ends within the budget is settled on
    /// the spot: its offset is stored and the next message consumed, without a pause. Past it the
    /// message's partition is paused (its order holds, nothing is buffered in-process), the handler and
    /// its in-process retries continue on the thread pool, and the poll thread goes back to polling: the
    /// consumer's other partitions keep flowing, <see cref="MaxPollInterval"/> is honored, and rebalance
    /// callbacks fire. The poll thread stores the offset and resumes the partition once the handler
    /// settles (checked every <see cref="BackpressurePollDelay"/>). Detached handlers for different
    /// partitions run concurrently; a stop waits for them so their offsets are committed.
    /// <see cref="TimeSpan.Zero"/> detaches every handler immediately, and a message that waits half a
    /// second or longer for its next attempt is detached at once whatever this value is. Plus
    /// <see cref="PollTimeout"/> this is the poll thread's longest gap, and startup validation requires it
    /// to fit within half of <see cref="MaxPollInterval"/>.
    /// <para>
    /// The response subscriber detaches at once, because a response waits for its waiter's confirmation, which may
    /// come from another process. There this value only says when the partition is paused: until then up to 1,000
    /// more responses of it, or a million characters of them, wait in this process.
    /// </para>
    /// <para>
    /// This also decides how much of a replica's work runs at once. There is one poll thread, so jobs that
    /// finish within the wait run one after another, however many partitions the replica has, and longer
    /// ones start at most once per wait: eight partitions are busy only with jobs of eight times this
    /// value or more. A lower value lets short jobs overlap. Its price is a paused partition for every
    /// detached handler, for which the client throws away the messages it has already fetched, to fetch
    /// them again afterwards.
    /// </para>
    /// <para>
    /// In <see cref="KafkaAckMode.AckAfterEnqueue"/> mode it is how long the poll thread waits for a free slot
    /// in a full background queue before it pauses all partitions, which costs the same kind of
    /// repeated fetch; at most half of <see cref="MaxPollInterval"/> less <see cref="PollTimeout"/>.
    /// </para>
    /// Default: <c>1s</c>.
    /// </summary>
    public TimeSpan DetachHandlerAfter { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// In <see cref="KafkaAckMode.AckAfterHandlerCompletes"/> mode, how long a subscriber whose
    /// poll loop <em>failed</em> waits for its detached handlers to settle before it closes the
    /// consumer and rebuilds it. The loop fails on an error the Kafka client reports from a poll: the
    /// topic or the group is not authorized, the topic does not exist, the committed offsets could
    /// not be fetched, <see cref="MaxPollInterval"/> was exceeded. A dropped broker connection is
    /// not one of them; the client reconnects by itself. Handlers that settle within the budget get
    /// their offsets stored and committed by the close, exactly as after a stop; the rest are
    /// abandoned — their offsets stay unstored, the messages redeliver on the rebuilt consumer (an
    /// abandoned handler may still be running then; see the at-least-once notes in
    /// transport-semantics.md), and each one's eventual outcome is logged. Without the bound the
    /// rebuild would wait for as long as an unrelated long handler — a durable-flow step awaiting a
    /// remote response — takes, and the configured retry policy
    /// (<c>SubscriberRetryBaseDelay</c> → <c>SubscriberRetryMaxDelay</c>) would not run. A
    /// graceful stop is not bounded here; the host's shutdown budget bounds it. <see cref="TimeSpan.Zero"/>
    /// abandons detached handlers at once. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan FaultDrainTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of in-process delivery attempts before a failing message is produced to the
    /// dead-letter topic and its offset committed. Kafka offsets cannot NACK a single message, so
    /// retries run in-process with backoff and stall the message's partition while they run (per
    /// classic consumer-group semantics). <c>0</c> means unlimited retries on the
    /// <see cref="KafkaAckMode.AckAfterHandlerCompletes"/> path; under
    /// <see cref="KafkaAckMode.AckAfterEnqueue"/> the offset is already committed, so <c>0</c>
    /// means a single attempt before the message is dead-lettered and surfaced via
    /// <see cref="OnBackgroundFailure"/> (retried for ever, a committed message would hold a
    /// background worker with no record). Attempts are counted per process delivery: a consumer
    /// restart before the offset commit resets the count. Only for a durable flow the ledger counts on, so one whose
    /// own code ends every process it runs in is dead-lettered as well, after two starts at least; a plain job that does so
    /// comes back at every start. A durable flow's wake-up that finds the
    /// flow still running on another replica, as after a rebalance, is tried again without counting. So
    /// is, for up to four minutes, a response whose channel is out of reach, or cannot tell yet whether its
    /// waiter is still there, as for a while after an outage. After about ten seconds that response is
    /// written to the end of its partition once more, so that the ones behind it do not wait. An
    /// application without the right to write to its response topic keeps it where it is instead. A response
    /// that somebody waits for and that this build cannot read goes to the end at once, and is dead-lettered
    /// after four minutes. Default:
    /// <c>5</c>. How long an outage a message survives depends on <see cref="HandlerRetryBaseDelay"/> as well.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>
    /// Initial delay between in-process handler retry attempts; it doubles up to
    /// <see cref="HandlerRetryMaxDelay"/>, and each delay is cut by a random part of up to a half. At the
    /// defaults the five attempts are spread over 9 to 18 seconds, so a message survives an outage of
    /// its handler's dependency of about 10 seconds. A message that always fails holds its partition for as
    /// long, or a background worker under <see cref="KafkaAckMode.AckAfterEnqueue"/>. Default: <c>2.5s</c>, or
    /// <see cref="HandlerRetryMaxDelay"/> where that is shorter.
    /// </summary>
    public TimeSpan HandlerRetryBaseDelay
    {
        get => _handlerRetryBaseDelay
            ?? (HandlerRetryMaxDelay > TimeSpan.Zero && HandlerRetryMaxDelay < DefaultHandlerRetryBaseDelay
                ? HandlerRetryMaxDelay
                : DefaultHandlerRetryBaseDelay);
        set => _handlerRetryBaseDelay = value;
    }

    /// <summary>
    /// Maximum delay between in-process handler retry attempts. The retry ladder runs inside the
    /// message's handler task. Past <see cref="DetachHandlerAfter"/> it is detached from the poll thread
    /// and stalls only that message's partition; until then the replica's other partitions wait too.
    /// It never costs the consumer its group membership. When the host begins to stop, a worker's message that
    /// waits for its next attempt goes back to the group. Default: <c>5s</c>.
    /// </summary>
    public TimeSpan HandlerRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum gap between consumer polls before the broker evicts this consumer from its group and
    /// rebalances its partitions (the librdkafka <c>max.poll.interval.ms</c>). The poll thread's
    /// longest gap is one inline handler wait (<see cref="DetachHandlerAfter"/>) plus one poll
    /// (<see cref="PollTimeout"/>), and validation requires that sum to fit within half the interval
    /// the consumer runs with — this value, unless
    /// <see cref="KafkaAsyncResponseTransportOptions.ConfigureConsumer"/> sets
    /// <c>max.poll.interval.ms</c> itself, which then also bounds every dead-letter produce (to a
    /// quarter of it). How long a handler runs is unbounded and does not count, because one that
    /// outlives the inline budget is detached while polling continues. Default: <c>5 minutes</c>
    /// (the librdkafka default).
    /// </summary>
    public TimeSpan MaxPollInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Number of background workers used by <see cref="KafkaAckMode.AckAfterEnqueue"/>.
    /// Must be explicitly set to a positive value for early ACK mode.
    /// </summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>
    /// Maximum number of messages waiting in the background queue for
    /// <see cref="KafkaAckMode.AckAfterEnqueue"/>. When it stays full for
    /// <see cref="DetachHandlerAfter"/>, partition consumption is paused until half of it is free.
    /// </summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>
    /// Maximum time to wait for queued/running background handlers while the hosted subscriber stops. It
    /// runs from the moment the stop begins; the consumer leaves its group beside it.
    /// </summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the message's offset was
    /// already committed by <see cref="KafkaAckMode.AckAfterEnqueue"/>. Use it to increment
    /// operator-visible metrics or alert on already-committed work.
    /// </summary>
    public Func<KafkaBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>Explicitly opts this subscriber into ACK-after-enqueue behavior.</summary>
    public KafkaSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);

        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = KafkaAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;

        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;

        return this;
    }
}
