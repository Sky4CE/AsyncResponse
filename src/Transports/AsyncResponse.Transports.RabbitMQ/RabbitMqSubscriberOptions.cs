using RabbitMQ.Client;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Controls when a RabbitMQ delivery is acknowledged relative to AsyncResponse handling.
/// </summary>
public enum RabbitMqAckMode
{
    /// <summary>
    /// ACK only after the AsyncResponse handler completes successfully; NACK/requeue if the handler
    /// throws. This is the default and preserves broker redelivery for handler failures.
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
    /// Prefetch count set through <c>basic.qos</c>. Default: <c>16</c>. On the worker subscriber in
    /// <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> mode the transport's advertised in-flight
    /// ceiling is <see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/> divided by this value
    /// (prefetched deliveries age against the broker's <c>consumer_timeout</c> while they wait their turn),
    /// but never less than one minute (nor more than the timeout itself), so durable-flow timers wait in
    /// process for at most half of that per delivery; set it to <c>1</c> for workers whose timers should
    /// use the whole timeout. When the share falls below that one-minute floor (above 30 at the default
    /// 30-minute timeout) the worker subscriber logs a startup warning. Must be positive.
    /// </summary>
    public ushort PrefetchCount { get; set; } = 16;

    /// <summary>
    /// Maximum number of times a delivery may be attempted in <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/>
    /// mode. A failing handler's last attempt is rejected without requeue (dead-lettered via
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterExchange"/> when configured, otherwise dropped).
    /// Default: <c>0</c>, meaning unlimited — a failing handler requeues forever, which can hot-loop on a poison
    /// message. Set a positive cap (with a dead-letter exchange) to bound retries. Negative values fail startup.
    /// <para>
    /// The cap is only as good as the queue's count. A <em>quorum queue</em> counts every delivery, so there a
    /// failing handler gets exactly this many attempts. It counts what it hands out: a delivery that a deploy or a
    /// lost connection ended before the job started is an attempt too, so prefer a cap of 5 or more. A
    /// <em>classic queue</em> only marks a message as <c>redelivered</c>: there a failing handler is rejected at
    /// its second delivery whatever a higher cap says (and startup warns).
    /// </para>
    /// <para>
    /// A job that kills its process, or outlives <c>consumer_timeout</c>, fails without an exception: the broker
    /// just hands it out again. A quorum queue ends that after ten returns, or as many as a higher cap says; the
    /// message is then dead-lettered or dropped without running. Fewer returns are not held against it, because a
    /// few deploys return healthy jobs in the same way. On a classic queue it is started again every time, for any
    /// cap but 1.
    /// </para>
    /// <para>
    /// A dead-letter path that brings the message back after a delay (a TTL-retry cycle) counts on both queue
    /// types, because every hop adds to the <c>x-death</c> header; only the entries of this queue count, so a
    /// delay queue of the producer's costs no attempt. Set <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/>
    /// with such a cycle: a failing job then enters it at its second delivery on a quorum queue too. Otherwise it
    /// gets all its attempts there as immediate requeues first, and up to as many again from the cycle.
    /// </para>
    /// <para>
    /// On RabbitMQ 4.0-4.2 quorum queues the broker's own <c>delivery-limit</c> (20 by default) also bounds these
    /// requeues: past the limit the broker dead-letters the message, or drops it when no dead-letter exchange is
    /// set. From RabbitMQ 4.3 a <c>basic.nack</c> requeue no longer counts toward that limit, so <c>0</c> really is
    /// unlimited there: set a positive cap.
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
