using RabbitMQ.Client;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Controls when a RabbitMQ delivery is acknowledged relative to AsyncResponse handling.
/// </summary>
public enum RabbitMqAckMode
{
    /// <summary>
    /// ACK only after the AsyncResponse handler completes successfully; NACK/requeue if the handler
    /// throws, after <see cref="RabbitMqSubscriberOptions.RedeliveryDelay"/>. This is the default and preserves
    /// broker redelivery for handler failures.
    /// </summary>
    AckAfterHandlerCompletes = 0,

    /// <summary>
    /// ACK immediately after the delivery is accepted into a bounded in-process background queue.
    /// Handler failures are logged and reported through <see cref="RabbitMqSubscriberOptions.OnBackgroundFailure"/>
    /// because RabbitMQ has already been ACKed.
    /// </summary>
    AckAfterEnqueue = 1
}

/// <summary>
/// Describes a handler failure that happened after a RabbitMQ delivery was already ACKed by
/// <see cref="RabbitMqAckMode.AckAfterEnqueue"/>. The broker has forgotten the message by then, so the
/// context carries all of it: <see cref="Body"/>, <see cref="Headers"/> and <see cref="BasicProperties"/>
/// published to <see cref="Exchange"/> with <see cref="RoutingKey"/> are the job again.
/// </summary>
public sealed class RabbitMqBackgroundFailureContext
{
    internal RabbitMqBackgroundFailureContext(
        string queue,
        string subscriberRole,
        RabbitMqDelivery delivery,
        Exception exception)
    {
        Queue = queue;
        SubscriberRole = subscriberRole;
        Exchange = delivery.Exchange;
        RoutingKey = delivery.RoutingKey;
        DeliveryTag = delivery.DeliveryTag;
        Exception = exception;

        // Nothing here is the client's any more: the adapter copied the body before the client took its memory
        // back, and the properties are decoded. The headers are copied so that a callback cannot change them
        // for a dead-letter copy still being written.
        Body = delivery.Body;
        BasicProperties = delivery.BasicProperties;
        Headers = delivery.BasicProperties.Headers is { } headers
            ? new Dictionary<string, object?>(headers, StringComparer.Ordinal)
            : new Dictionary<string, object?>(StringComparer.Ordinal);
    }

    /// <summary>The queue whose background worker was handling the delivery.</summary>
    public string Queue { get; }

    /// <summary>The logical subscriber role, such as <c>Worker</c> or <c>ResponseIngress</c>.</summary>
    public string SubscriberRole { get; }

    /// <summary>The exchange the delivery came from.</summary>
    public string Exchange { get; }

    /// <summary>The routing key the delivery came with.</summary>
    public string RoutingKey { get; }

    /// <summary>The RabbitMQ delivery tag.</summary>
    public ulong DeliveryTag { get; }

    /// <summary>The exception thrown by the background handler.</summary>
    public Exception Exception { get; }

    /// <summary>
    /// The message body as it arrived, the callback's to keep. It holds the job's arguments or the response,
    /// so treat it as confidential: write it to a store meant for that, not to a log.
    /// </summary>
    public ReadOnlyMemory<byte> Body { get; }

    /// <summary>The message headers; empty when it had none. RabbitMQ hands text values over as their UTF-8 bytes.</summary>
    public IReadOnlyDictionary<string, object?> Headers { get; }

    /// <summary>The message's basic properties, such as its message id, correlation id and content type.</summary>
    public IReadOnlyBasicProperties BasicProperties { get; }
}

/// <summary>
/// Per-queue RabbitMQ subscriber behavior.
/// </summary>
public sealed class RabbitMqSubscriberOptions
{
    /// <summary>
    /// Controls when the RabbitMQ delivery is ACKed. Defaults to
    /// <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/>.
    /// </summary>
    public RabbitMqAckMode AckMode { get; set; } = RabbitMqAckMode.AckAfterHandlerCompletes;

    /// <summary>
    /// Prefetch count set through <c>basic.qos</c>: how many messages the subscriber holds unacknowledged at once.
    /// Default: <c>16</c> for jobs and <c>64</c> for responses. Must be positive.
    /// <para>
    /// In <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> mode everything received counts: jobs that run or wait for
    /// their turn, and failed ones that wait for <see cref="RedeliveryDelay"/>. Durable flows that wait in process for an
    /// answer or a timer, and recovery callbacks that wait for another response, count only at first: when they hold as many
    /// messages as this value, the subscriber has the broker send it as many again at once (past
    /// <see cref="MaxWaitingJobs"/> one at a time), and they keep theirs beside those. So a replica can hold more than this value
    /// unacknowledged, by the number of waits, and needs no larger value for them.
    /// On the response subscriber keep it above <see cref="MaxConcurrency"/>, so that responses go on while recovery callbacks
    /// wait, and make it larger than the number of responses one wait gets in a burst: they are handled one after the other, and
    /// while a busy wait has this many in hand nothing else is received.
    /// </para>
    /// <para>
    /// Prefetched messages age against the broker's <c>consumer_timeout</c> while they wait for their turn, and other
    /// replicas cannot take them. With long jobs keep this value small: that many jobs, one after the other, must end well
    /// within the timeout.
    /// </para>
    /// </summary>
    public ushort PrefetchCount { get; set; } = 16;

    /// <summary>
    /// Maximum number of times a delivery may be attempted in <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/>
    /// mode. A failing handler's last attempt is rejected without requeue (dead-lettered via
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterExchange"/> when configured, otherwise dropped).
    /// Default: <c>0</c>, meaning that this package sets no limit: a failing handler requeues forever, once per
    /// <see cref="RedeliveryDelay"/>, unless the broker has a limit of its own (see below). Without a dead-letter exchange
    /// that is pointed out at startup. Set a positive cap (with a dead-letter exchange) to bound retries. Negative values
    /// fail startup.
    /// <para>
    /// The cap is only as good as the queue's count. A <em>quorum queue</em> counts every delivery, so there a
    /// failing handler gets exactly this many attempts. It counts what it hands out: a delivery that a deploy or a
    /// lost connection ended before the job started is an attempt too, so prefer a cap of 5 or more. (Not one of a durable
    /// flow that only waits: see below.) A
    /// <em>classic queue</em> only marks a message as <c>redelivered</c>: there a failing handler is rejected at
    /// its second delivery whatever a higher cap says (and startup warns).
    /// </para>
    /// <para>
    /// A job that kills its process, or outlives <c>consumer_timeout</c>, fails without an exception: the broker
    /// just hands it out again. With a cap set, a quorum queue ends that after two returns more than
    /// <see cref="PrefetchCount"/> (18 for jobs by default, at least 10 and at most 20), or as many as a higher cap says; the
    /// message is then dead-lettered or dropped without running. Fewer returns are not held against it, because healthy
    /// jobs that wait behind others are returned in the same way. With the default of <c>0</c> only the broker's own limit
    /// ends it, if it has one. On a classic queue it is started again every time, for any cap but 1.
    /// </para>
    /// <para>
    /// When the broker itself has crashed, it marks every message that waits in a classic queue as <c>redelivered</c>, also
    /// those nobody was given: a cap of 1 then rejects all of them unrun, and with a higher one each has one attempt left.
    /// </para>
    /// <para>
    /// Two failures are no attempts. The wake-up of a durable flow that is still running, on this very job, is kept and
    /// tried again for as long as the flow runs. And a response that the channel refuses for now is kept and tried again, for
    /// up to four minutes while the channel is away and for up to four more once it is back and cannot say yet who is
    /// waiting.
    /// </para>
    /// <para>
    /// A response that somebody waits for and that this build cannot read (its payload type is only in the next one, say) goes to
    /// the end of the queue as a copy, so that the ones behind it can be received, and is rejected without requeue after
    /// four minutes. With a value of <c>0</c> and no <see cref="RabbitMqAsyncResponseOptions.DeadLetterExchange"/> it goes
    /// round until a replica can read it or nobody waits for it any more; with <c>1</c> it is rejected at once.
    /// </para>
    /// <para>
    /// A durable flow that only waits loses no attempt, whatever ends its process, its connection or the replica that holds
    /// its wake-up: a run that takes up a wait again goes on under a fresh message, and where that cannot be the wake-up
    /// says itself how many attempts are behind it. A run that fails counts however long it takes. There can be one more of
    /// them than this value when another replica holds the wake-up of a run that has taken longer than three quarters of
    /// <see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/>: that one does not learn how the run has ended. A
    /// run that gets no further, or ends its process each time, has five more at most before its attempts count.
    /// </para>
    /// <para>
    /// A dead-letter path that brings the message back after a delay (a TTL-retry cycle) counts on both queue
    /// types, because every hop adds to the <c>x-death</c> header; only the entries of this queue count, so a
    /// delay queue of the producer's costs no attempt. Set <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/>
    /// with such a cycle: a failing job then enters it at its second delivery on a quorum queue too. Otherwise it
    /// gets all its attempts there as requeues first, and up to as many again from the cycle.
    /// </para>
    /// <para>
    /// On RabbitMQ 4.0-4.2 quorum queues the broker's own <c>delivery-limit</c> (20 by default) also bounds these
    /// requeues: past the limit the broker dead-letters the message, or drops it without a word when no dead-letter
    /// exchange is set or a TTL-retry cycle is to bring it back. From RabbitMQ 4.3 a <c>basic.nack</c> requeue does not count toward that limit, so <c>0</c>
    /// really is unlimited there: set a positive cap.
    /// </para>
    /// <para>
    /// Ignored for <see cref="RabbitMqAckMode.AckAfterEnqueue"/>, which acknowledges before handling, so the broker
    /// never redelivers a failed handler's message; its dead-letter copy, if it comes back through the dead-letter
    /// exchange (a TTL-retry cycle) and fails again, is parked instead of copied into that cycle a second time
    /// (a host-stop hand-back or a drain lapse of it is no failure and goes to the dead-letter exchange again).
    /// </para>
    /// </summary>
    public int MaxDeliveryAttempts { get; set; }

    /// <summary>
    /// How long a message whose handler has failed waits before it goes back to the queue, in
    /// <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> mode. Default: <c>5s</c>. RabbitMQ has no delayed return: a
    /// message given back goes to the front of its queue and is delivered again at once, and without a pause a dependency that
    /// is away for a second takes it through all its <see cref="MaxDeliveryAttempts"/>, or past the delivery limit of its
    /// queue. (A quorum queue without a delivery limit, the default up to RabbitMQ 3.13, puts it at the end instead: with a
    /// backlog the next attempt comes only after that.) The message stays
    /// unacknowledged meanwhile and holds one of the <see cref="PrefetchCount"/>; the subscriber goes on with the others,
    /// and a stop gives it back at once. The last attempt is settled without a pause. It is also the pause before a response
    /// that the channel refuses for now is tried again without counting (at least 1 s then). <c>0</c> gives a failed message
    /// back at once. Must be shorter than <see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/>.
    /// </summary>
    public TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How many messages this subscriber works on at once in <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> mode.
    /// Default: <c>1</c> for jobs and <c>16</c> for responses. Raise the first only when jobs may run beside each other in
    /// one process. A response is settled once its waiter has confirmed it, so the second bounds how many responses per
    /// second a replica can deliver to waiters elsewhere; responses with the same correlation id keep their order. At least
    /// 1, and not above <see cref="PrefetchCount"/>; the default for responses gives way to a smaller one.
    /// </summary>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// How many durable flows are meant to wait in process (for an answer, a timer, the lease of their run) at once, in
    /// <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> mode. They do not keep the worker subscriber from its next job.
    /// Default: <c>256</c>. With more, a warning says so once an hour, and the subscriber takes in one message at a time; after
    /// each further one that waits it takes in none for a second. So a replica does not take a whole backlog in hand, for
    /// instance while the flow store is away, and still comes to the job that a flow waits for. <c>0</c>: every wait holds up the
    /// queue. On the response subscriber it counts recovery callbacks that wait for another response.
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 256;

    /// <summary>
    /// Number of background workers used by <see cref="RabbitMqAckMode.AckAfterEnqueue"/>.
    /// Must be explicitly set to a positive value for early ACK mode.
    /// </summary>
    public int BackgroundWorkerCount { get; set; }

    /// <summary>
    /// Maximum number of deliveries waiting in the background queue for
    /// <see cref="RabbitMqAckMode.AckAfterEnqueue"/>. When full, the next delivery waits until a worker
    /// frees capacity, and the ones behind it wait with it: all of them stay unacknowledged, so the
    /// broker sends no more than <see cref="PrefetchCount"/>.
    /// </summary>
    public int BackgroundQueueCapacity { get; set; }

    /// <summary>
    /// Maximum time to wait for queued/running background handlers while the hosted subscriber stops
    /// (<see cref="RabbitMqAckMode.AckAfterEnqueue"/>; a quarter of it is reserved for dead-lettering
    /// whatever is still queued once the rest lapses). In <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/>
    /// mode it bounds the wait for the handler still running when the subscriber stops, so its ACK lands
    /// before the channel closes — shortened to what <see cref="RabbitMqAsyncResponseOptions.HostShutdownTimeout"/>
    /// leaves after the two <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/> spends and, when the other
    /// subscriber ACKs early, the stop path reserved for it. In that mode it also bounds, unshortened, the wait
    /// for the handler a lost consumer (a closed channel, a broker-side cancel) left running before the
    /// subscriber consumes again. Default: <c>20s</c>.
    /// </summary>
    public TimeSpan BackgroundDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Optional callback invoked when a background handler fails after the delivery was already ACKed.
    /// Use it to publish to a dead-letter path (the context carries the whole message), increment
    /// operator-visible metrics, or alert on already-ACKed work that RabbitMQ cannot redeliver. It runs
    /// after the dead-letter copy (when <see cref="RabbitMqAsyncResponseOptions.DeadLetterExchange"/> is
    /// set) was written. For the deliveries the stop itself settles once the drain budget lapses, every
    /// copy is written first and each callback is then awaited only for what is left of the reserved
    /// quarter of <see cref="BackgroundDrainTimeout"/>.
    /// </summary>
    public Func<RabbitMqBackgroundFailureContext, ValueTask>? OnBackgroundFailure { get; set; }

    /// <summary>
    /// Explicitly opts this subscriber into ACK-after-enqueue behavior.
    /// </summary>
    public RabbitMqSubscriberOptions UseAckAfterEnqueue(
        int backgroundWorkerCount,
        int backgroundQueueCapacity,
        TimeSpan? backgroundDrainTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundWorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(backgroundQueueCapacity);

        if (backgroundDrainTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(backgroundDrainTimeout), timeout, "Drain timeout must be positive.");

        AckMode = RabbitMqAckMode.AckAfterEnqueue;
        BackgroundWorkerCount = backgroundWorkerCount;
        BackgroundQueueCapacity = backgroundQueueCapacity;

        if (backgroundDrainTimeout is not null)
            BackgroundDrainTimeout = backgroundDrainTimeout.Value;

        return this;
    }
}
