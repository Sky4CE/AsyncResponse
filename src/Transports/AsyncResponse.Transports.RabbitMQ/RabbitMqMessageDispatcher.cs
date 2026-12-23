using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.RabbitMQ;

internal enum RabbitMqSubscriberRole
{
    Worker,
    ResponseIngress
}

internal abstract class RabbitMqMessageDispatcher : IAsyncDisposable
{
    private readonly Func<RabbitMqDelivery, CancellationToken, Task> _handler;
    private readonly RabbitMqSubscriberOptions _subscriberOptions;
    private readonly string _queue;
    private readonly RabbitMqSubscriberRole _role;
    private readonly WorkerIntakeGate? _intakeGate;
    private readonly IRabbitMqCopyPublisher? _copies;
    private int _intakeClosedReported;

    /// <summary>Runs the RabbitMqMessageDispatcher operation.</summary>
    protected RabbitMqMessageDispatcher(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime,
        IRabbitMqCopyPublisher? copies = null)
    {
        _handler = handler;
        TransportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        Logger = logger;
        _queue = queue;
        _role = role;
        _intakeGate = hostLifetime is null ? null : new WorkerIntakeGate(hostLifetime);
        _copies = copies;
    }

    protected RabbitMqAsyncResponseOptions TransportOptions { get; }
    protected ILogger Logger { get; }
    protected string QueueName => _queue;

    /// <summary>
    /// The connection parks and dead-letter copies go out on: never the consumer's own, which a copy the
    /// broker refuses would close under the other deliveries (<see cref="RabbitMqPublisher"/>).
    /// </summary>
    protected IRabbitMqCopyPublisher Copies
        => _copies ?? throw new InvalidOperationException("This dispatcher was given no publisher for parks and dead-letter copies.");

    /// <summary>Connects for a dead-letter copy that may be needed when there is no time left to connect.</summary>
    protected void PrepareCopies()
    {
        if (!string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange))
            _copies?.Prepare();
    }

    /// <summary>
    /// True once host stop has begun on a WORKER dispatcher (<see cref="WorkerIntakeGate"/>): a
    /// delivery arriving now is neither started nor settled. Left unacknowledged it holds one
    /// prefetch credit — so the broker soon stops sending to this consumer at all, the push-consumer
    /// form of "stop fetching" — until the channel close at this subscriber's own stop requeues it
    /// for a live replica. (A requeue NACK instead could hand it straight back to this
    /// still-registered consumer, a loop at network rate for the whole stop window.) Always false
    /// for the response subscriber, which passes no lifetime: waiters keep being served.
    /// </summary>
    protected bool IntakeClosed
    {
        get
        {
            if (_intakeGate?.IsClosed != true)
                return false;

            if (Interlocked.Exchange(ref _intakeClosedReported, 1) == 0)
            {
                SafeLog.Try(() => Logger.LogInformation(
                    "The host is stopping: the RabbitMQ worker subscriber for {Queue} takes no new deliveries. They stay unacknowledged, and the broker requeues them for a live replica when this subscriber closes its channel.",
                    _queue));
            }

            return true;
        }
    }

    /// <summary>Cancelled when host stop begins, for a WORKER dispatcher parked in a wait; never otherwise.</summary>
    protected CancellationToken IntakeClosing => _intakeGate?.HostStopping ?? CancellationToken.None;

    /// <summary>
    /// True when the broker has already taken <paramref name="delivery"/> back: the channel it arrived
    /// on is gone, or its consumer was cancelled for holding a delivery past the broker's
    /// <c>consumer_timeout</c>. The deliveries this process had received but not started still wait
    /// their turn here, while the broker hands them to the next attempt or a peer. A handler started on one of them runs the job a second time beside that redelivery, and
    /// its settle can only fail; so it is started and settled not at all. The delivery's
    /// <see cref="RabbitMqDelivery.CancellationToken"/> is the precise signal (it also covers a consumer
    /// cancelled on a channel that stays open, and an automatically recovered channel object that
    /// reports open again); <c>IsOpen</c> covers a caller that passes no token. Never true for a delivery
    /// whose queue has been deleted: that one the broker cannot take back.
    /// </summary>
    protected static bool DeliveryChannelGone(RabbitMqDelivery delivery, IRabbitMqChannel channel)
        => delivery.CancellationToken.IsCancellationRequested || (!channel.IsOpen && !delivery.IsOnlyCopy);

    /// <summary>
    /// Says that <paramref name="delivery"/> is lost, when it is: its queue has been deleted
    /// (<see cref="RabbitMqDelivery.IsOnlyCopy"/>), so the broker will not deliver it again and this line is
    /// all that is left of it. Nothing is said of any other delivery, which the broker still has.
    /// </summary>
    protected void ReportIfLost(RabbitMqDelivery delivery, string why, Exception? exception = null)
    {
        if (!delivery.IsOnlyCopy)
            return;

        SafeLog.Try(
            (Logger, Delivery: delivery, Queue: _queue, Why: why, Error: exception),
            static state => state.Logger.LogError(
                state.Error,
                "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) is lost: {Reason}, and its queue {Queue} has been deleted, so the broker cannot deliver it again. Only if the queue was merely away with its node does the job come back with it.",
                state.Delivery.DeliveryTag,
                Printable(state.Delivery.BasicProperties.MessageId),
                Printable(state.Delivery.BasicProperties.CorrelationId),
                state.Why,
                state.Queue));
    }

    /// <summary>Why a stop loses a job of a deleted queue it had received and not started.</summary>
    protected const string NeverRan = "the host is stopping before it ran";

    /// <summary>An id for a log line. Its sender chose it, so it must not be able to start a line of its own.</summary>
    protected static string Printable(string? id)
        => id is null ? "none" : PortableText.IndexOfControlCharacter(id) < 0 ? id : "not printable";

    /// <summary>Debug trace for a delivery dropped by <see cref="DeliveryChannelGone"/> (guarded, allocation-free).</summary>
    protected void ReportDeliveryChannelGone(RabbitMqDelivery delivery)
        => SafeLog.Try(
            (Logger, delivery.DeliveryTag, Queue: _queue),
            static state => state.Logger.LogDebug(
                "RabbitMQ delivery {DeliveryTag} on {Queue} was still waiting for its turn when its channel or consumer was lost; not starting it — the broker redelivers it.",
                state.DeliveryTag,
                state.Queue));

    /// <summary>
    /// Where a message that must leave the dead-letter cycle for good is parked:
    /// <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/>, else
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterQueue"/>; <c>null</c> when neither is set.
    /// Reached through the default exchange (routing key = queue name), so the exchange that
    /// cycles is bypassed.
    /// </summary>
    protected string? ParkDestination
        => !string.IsNullOrWhiteSpace(TransportOptions.ParkQueue) ? TransportOptions.ParkQueue
            : !string.IsNullOrWhiteSpace(TransportOptions.DeadLetterQueue) ? TransportOptions.DeadLetterQueue
            : null;

    /// <summary>
    /// Maximum delivery attempts before a failing <see cref="RabbitMqAckMode.AckAfterHandlerCompletes"/> handler
    /// rejects without requeue. <c>0</c> means unlimited (requeue forever).
    /// </summary>
    protected int MaxDeliveryAttempts => _subscriberOptions.MaxDeliveryAttempts;

    /// <summary>What the broker says about the earlier deliveries of this message.</summary>
    protected RabbitMqDeliveryHistory ReadHistory(RabbitMqDelivery delivery) => RabbitMqDeliveryHistory.Read(delivery, _queue);

    /// <summary>
    /// The cap a failing handler can actually be judged against. A classic queue does not count a requeue, so
    /// there the attempt never gets past 2, and under a higher cap the message was requeued forever, exactly
    /// as if the cap were 0; it behaves like 2 instead, as documented. The operator's full cap applies where
    /// attempts are countable: once the message has been dead-lettered (<c>x-death</c>), and on a quorum
    /// queue, which counts its deliveries itself. With a
    /// <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/>, which only a TTL-retry cycle needs, a failing job
    /// enters that cycle at its second delivery on a quorum queue too: the cycle is there to space the
    /// attempts out, and requeues would use them up at once.
    /// </summary>
    internal int EffectiveDeliveryCap(in RabbitMqDeliveryHistory history)
        => MaxDeliveryAttempts > 2
            && history.Deaths == 0
            && (history.Deliveries == 0 || !string.IsNullOrWhiteSpace(TransportOptions.ParkQueue))
                ? 2
                : MaxDeliveryAttempts;

    /// <summary>Longest <c>AR-DeadLetter-Reason</c> header value, in UTF-16 code units.</summary>
    internal const int MaxDeadLetterReasonLength = 512;

    /// <summary>Dead-letter copy header naming the queue the copy was made from.</summary>
    internal const string DeadLetterSourceQueueHeader = "AR-DeadLetter-Source-Queue";

    /// <summary>
    /// Whether <paramref name="delivery"/> is a dead-letter copy this package made from THIS
    /// queue before — it carries the source-queue header <see cref="BuildDeadLetterProperties"/>
    /// stamps.
    /// </summary>
    protected bool WasDeadLetteredFromThisQueue(RabbitMqDelivery delivery)
        => delivery.BasicProperties.Headers is { } headers
            && headers.TryGetValue(DeadLetterSourceQueueHeader, out var raw)
            && StringComparer.Ordinal.Equals(RabbitMqDeliveryHistory.ReadText(raw), _queue);

    /// <summary>
    /// Leads the <c>AR-DeadLetter-Reason</c> of an already-ACKed early-ACK delivery the flow engine
    /// handed back at host stop, so the copy can be told from a handler failure (NATS/Kafka/Redis
    /// parity).
    /// </summary>
    internal const string HandedBackAfterCommitReason = "handed_back_after_commit";

    /// <summary>
    /// Leads the <c>AR-DeadLetter-Reason</c> of an already-ACKed delivery whose background handler
    /// was cut short by the drain budget lapsing while it was still running (Kafka parity).
    /// </summary>
    internal const string DrainLapsedAfterCommitReason = "drain_budget_lapsed_after_commit";

    /// <summary>
    /// Builds the properties for a dead-letter copy of <paramref name="delivery"/>: the original
    /// headers plus the <c>AR-DeadLetter-*</c> forensic headers, without the delivery counts of the
    /// queue it leaves, which would be held against a replay. A <paramref name="reasonCode"/>
    /// leads the reason header (<c>code: message</c>). The message falls back to the exception's
    /// type name when its <c>Message</c> getter throws, on every path: on the park path a throw read
    /// as a failed park and looped, and on the early-ACK burial path it lost the only copy of an
    /// already-ACKed delivery.
    /// </summary>
    protected BasicProperties BuildDeadLetterProperties(RabbitMqDelivery delivery, Exception exception, string? reasonCode = null)
    {
        var headers = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (delivery.BasicProperties.Headers is { } original)
        {
            foreach (var header in original)
                headers[header.Key] = header.Value;
            headers.Remove(RabbitMqDeliveryHistory.DeliveryCountHeader);
            headers.Remove(RabbitMqDeliveryHistory.AcquiredCountHeader);
        }

        // Surrogate-aware cut (see PortableText.TruncateWellFormed): a fixed-index slice through a
        // non-BMP character left a lone high surrogate in a header the client encodes as UTF-8.
        var message = AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name);
        var reason = reasonCode is null ? message : $"{reasonCode}: {message}";
        headers["AR-DeadLetter-Reason"] = PortableText.TruncateWellFormed(reason, MaxDeadLetterReasonLength);
        headers[DeadLetterSourceQueueHeader] = _queue;
        headers["AR-DeadLetter-Role"] = _role.ToString();

        return new BasicProperties
        {
            Persistent = true,
            ContentType = delivery.BasicProperties.ContentType,
            MessageId = delivery.BasicProperties.MessageId,
            CorrelationId = delivery.BasicProperties.CorrelationId,
            Headers = headers
        };
    }

    /// <summary>
    /// Creates the configured dispatcher. <paramref name="hostLifetime"/> — passed by the worker
    /// subscriber only — closes its intake when host stop begins (see <see cref="IntakeClosed"/>).
    /// <paramref name="copies"/> publishes its parks and dead-letter copies.
    /// </summary>
    public static RabbitMqMessageDispatcher Create(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime = null,
        IRabbitMqCopyPublisher? copies = null)
    {
        ValidateOptions(transportOptions, subscriberOptions, role);

        return subscriberOptions.AckMode == RabbitMqAckMode.AckAfterHandlerCompletes
            ? new AwaitingRabbitMqMessageDispatcher(
                handler,
                transportOptions,
                subscriberOptions,
                logger,
                queue,
                role,
                hostLifetime,
                copies)
            : new QueuedRabbitMqMessageDispatcher(
                handler,
                transportOptions,
                subscriberOptions,
                logger,
                queue,
                role,
                hostLifetime,
                copies);
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateOptions(
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        RabbitMqSubscriberRole role)
    {
        var optionPath = role is RabbitMqSubscriberRole.Worker
            ? $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}"
            : $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.ResponseSubscriber)}";

        RabbitMqOptionsValidator.ValidateConnection(transportOptions);

        // Both arm Task.Delay timers in the subscriber restart loop.
        AsyncResponseChannelOptions.EnsureTimerBacked(transportOptions.SubscriberRetryBaseDelay, nameof(RabbitMqAsyncResponseOptions), nameof(RabbitMqAsyncResponseOptions.SubscriberRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(transportOptions.SubscriberRetryMaxDelay, nameof(RabbitMqAsyncResponseOptions), nameof(RabbitMqAsyncResponseOptions.SubscriberRetryMaxDelay));
        if (transportOptions.SubscriberRetryBaseDelay > transportOptions.SubscriberRetryMaxDelay)
        {
            throw new InvalidOperationException(
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.SubscriberRetryBaseDelay)} cannot exceed " +
                $"{nameof(RabbitMqAsyncResponseOptions.SubscriberRetryMaxDelay)}.");
        }

        if (StringComparer.Ordinal.Equals(transportOptions.WorkerQueue, transportOptions.ResponseQueue))
        {
            throw new InvalidOperationException(
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.WorkerQueue)} and " +
                $"{nameof(RabbitMqAsyncResponseOptions.ResponseQueue)} must be distinct so worker and response subscribers do not consume each other's messages.");
        }

        // The publish address is (exchange, routingKey), not the queue name: a direct exchange
        // fans one routing key out to EVERY queue bound with it, so two distinct queues sharing
        // one address both receive every publish — worker envelopes delivered to the response
        // queue complete real waiters through the response ingress.
        if (StringComparer.Ordinal.Equals(transportOptions.WorkerExchange, transportOptions.ResponseExchange)
            && StringComparer.Ordinal.Equals(transportOptions.WorkerRoutingKey, transportOptions.ResponseRoutingKey))
        {
            throw new InvalidOperationException(
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.WorkerExchange)}+" +
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerRoutingKey)} and " +
                $"{nameof(RabbitMqAsyncResponseOptions.ResponseExchange)}+{nameof(RabbitMqAsyncResponseOptions.ResponseRoutingKey)} " +
                "must not form the same publish address: the exchange fans that routing key out to both queues, so worker " +
                "jobs would also be delivered to the response queue (and responses to the worker queue).");
        }

        // Parity with the Kafka/NATS validators: a dead-letter destination aimed at a live one
        // turns reject-without-requeue into a broker-rate loop. A rejected message re-enters the
        // dead-letter exchange under DeadLetterRoutingKey — or its ORIGINAL routing key when that
        // is blank, which by definition matches the binding of the queue that rejected it. It
        // loops (or crosses into the other role's queue) only when that (exchange, routing key)
        // pair is a live binding; a distinct DeadLetterRoutingKey on a shared exchange is a
        // legitimate topology and must keep starting.
        if (!string.IsNullOrWhiteSpace(transportOptions.DeadLetterExchange))
        {
            var deadLetterAddressIsLive = string.IsNullOrWhiteSpace(transportOptions.DeadLetterRoutingKey)
                ? StringComparer.Ordinal.Equals(transportOptions.DeadLetterExchange, transportOptions.WorkerExchange)
                    || StringComparer.Ordinal.Equals(transportOptions.DeadLetterExchange, transportOptions.ResponseExchange)
                : (StringComparer.Ordinal.Equals(transportOptions.DeadLetterExchange, transportOptions.WorkerExchange)
                        && StringComparer.Ordinal.Equals(transportOptions.DeadLetterRoutingKey, transportOptions.WorkerRoutingKey))
                    || (StringComparer.Ordinal.Equals(transportOptions.DeadLetterExchange, transportOptions.ResponseExchange)
                        && StringComparer.Ordinal.Equals(transportOptions.DeadLetterRoutingKey, transportOptions.ResponseRoutingKey));
            if (deadLetterAddressIsLive)
            {
                throw new InvalidOperationException(
                    $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange)} " +
                    $"'{transportOptions.DeadLetterExchange}' plus {nameof(RabbitMqAsyncResponseOptions.DeadLetterRoutingKey)} " +
                    $"'{transportOptions.DeadLetterRoutingKey ?? "(blank — the message's original routing key)"}' targets a live " +
                    $"binding ({nameof(RabbitMqAsyncResponseOptions.WorkerExchange)}/{nameof(RabbitMqAsyncResponseOptions.ResponseExchange)}): " +
                    "dead-lettered messages would re-enter live routing and loop instead of parking. " +
                    $"Set a {nameof(RabbitMqAsyncResponseOptions.DeadLetterRoutingKey)} that no live queue is bound with, or use a dedicated exchange.");
            }
        }

        if (!string.IsNullOrWhiteSpace(transportOptions.DeadLetterQueue)
            && (StringComparer.Ordinal.Equals(transportOptions.DeadLetterQueue, transportOptions.WorkerQueue)
                || StringComparer.Ordinal.Equals(transportOptions.DeadLetterQueue, transportOptions.ResponseQueue)))
        {
            throw new InvalidOperationException(
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.DeadLetterQueue)} " +
                $"'{transportOptions.DeadLetterQueue}' must not be a live queue " +
                $"({nameof(RabbitMqAsyncResponseOptions.WorkerQueue)}/{nameof(RabbitMqAsyncResponseOptions.ResponseQueue)}): " +
                "dead-lettered messages would be consumed as live traffic.");
        }

        // The park publish goes through the default exchange, whose routing key IS the queue name:
        // parked into a live queue, a capped message is redelivered straight back to the subscriber
        // that parked it — past its cap, so it is parked again, in a loop at broker rate.
        if (!string.IsNullOrWhiteSpace(transportOptions.ParkQueue)
            && (StringComparer.Ordinal.Equals(transportOptions.ParkQueue, transportOptions.WorkerQueue)
                || StringComparer.Ordinal.Equals(transportOptions.ParkQueue, transportOptions.ResponseQueue)))
        {
            throw new InvalidOperationException(
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.ParkQueue)} " +
                $"'{transportOptions.ParkQueue}' must not be a live queue " +
                $"({nameof(RabbitMqAsyncResponseOptions.WorkerQueue)}/{nameof(RabbitMqAsyncResponseOptions.ResponseQueue)}): " +
                "parked messages would be consumed as live traffic.");
        }

        RabbitMqOptionsValidator.ValidateConsumerTimeout(transportOptions);

        if (subscriberOptions.PrefetchCount == 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RabbitMqSubscriberOptions.PrefetchCount)} must be positive.");

        // Every cap check is `> 0` / `<= 0`, so a negative value silently meant "unlimited" — a
        // typo'd bound that requeues a poison message forever (ASB/Kafka/NATS parity).
        if (subscriberOptions.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts)} cannot be negative (0 means unlimited).");

        // Both ack modes arm it on the stop path (the consumer cancel, then the channel/connection
        // close), and the ack-after-handler in-flight wait subtracts it twice from the host budget:
        // validated for early ACK only, a negative value started and then threw at stop — skipping
        // the in-flight wait, so the running handler's ACK was lost to the close — and
        // TimeSpan.MaxValue overflowed in the dispatcher constructor.
        AsyncResponseChannelOptions.EnsureTimerBacked(transportOptions.ShutdownTimeout, nameof(RabbitMqAsyncResponseOptions), nameof(RabbitMqAsyncResponseOptions.ShutdownTimeout));

        // Parks and dead-letter copies keep to it in either mode.
        AsyncResponseChannelOptions.EnsureTimerBacked(transportOptions.PublishTimeout, nameof(RabbitMqAsyncResponseOptions), nameof(RabbitMqAsyncResponseOptions.PublishTimeout));

        switch (subscriberOptions.AckMode)
        {
            case RabbitMqAckMode.AckAfterHandlerCompletes:
                return;

            case RabbitMqAckMode.AckAfterEnqueue:
                if (subscriberOptions.BackgroundWorkerCount <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(RabbitMqSubscriberOptions.BackgroundWorkerCount)} must be explicitly configured " +
                        $"when {nameof(RabbitMqSubscriberOptions.AckMode)} is {nameof(RabbitMqAckMode.AckAfterEnqueue)}.");
                }

                if (subscriberOptions.BackgroundQueueCapacity <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(RabbitMqSubscriberOptions.BackgroundQueueCapacity)} must be explicitly configured " +
                        $"when {nameof(RabbitMqSubscriberOptions.AckMode)} is {nameof(RabbitMqAckMode.AckAfterEnqueue)}.");
                }

                AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.BackgroundDrainTimeout, optionPath, nameof(RabbitMqSubscriberOptions.BackgroundDrainTimeout));

                // RabbitMQ arms ShutdownTimeout TWICE on the stop path — once for BasicCancel,
                // then (after the background drain) a fresh budget for the channel and connection
                // closes — so the worst case is ShutdownTimeout + drain + ShutdownTimeout, and all
                // three must fit inside the host budget. Summing only one close term let a
                // configuration that overran the host by a full ShutdownTimeout start.
                // The worker and response subscribers are two hosted services that the host stops
                // ONE AFTER THE OTHER inside one budget, so with both roles in early ACK both stop
                // paths are summed (NATS/Redis/PostgreSQL/SQL Server/MongoDB parity): each validated
                // alone let the second subscriber's drain be cut off with its already-ACKed
                // deliveries still queued.
                var shutdownPath = $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.ShutdownTimeout)}";
                var (other, otherPath) = role is RabbitMqSubscriberRole.Worker
                    ? (transportOptions.ResponseSubscriber, $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.ResponseSubscriber)}")
                    : (transportOptions.WorkerSubscriber, $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}");
                List<(string, TimeSpan)> components =
                [
                    ($"{shutdownPath} (consumer cancel)", transportOptions.ShutdownTimeout),
                    ($"{optionPath}.{nameof(RabbitMqSubscriberOptions.BackgroundDrainTimeout)}", subscriberOptions.BackgroundDrainTimeout),
                    ($"{shutdownPath} (channel/connection close)", transportOptions.ShutdownTimeout),
                ];
                if (other is { AckMode: RabbitMqAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions))
                {
                    // Checked first, so the sum below only ever adds timer-backed values.
                    AsyncResponseChannelOptions.EnsureTimerBacked(other.BackgroundDrainTimeout, otherPath, nameof(RabbitMqSubscriberOptions.BackgroundDrainTimeout));
                    components.Add(($"{shutdownPath} (other subscriber's consumer cancel)", transportOptions.ShutdownTimeout));
                    components.Add(($"{otherPath}.{nameof(RabbitMqSubscriberOptions.BackgroundDrainTimeout)}", other.BackgroundDrainTimeout));
                    components.Add(($"{shutdownPath} (other subscriber's channel/connection close)", transportOptions.ShutdownTimeout));
                }

                ShutdownBudgetValidator.Validate(
                    "RabbitMQ",
                    $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    [.. components]);

                return;

            default:
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(RabbitMqSubscriberOptions.AckMode)} has unsupported value '{subscriberOptions.AckMode}'.");
        }
    }

    /// <summary>Handles the delivered message.</summary>
    public abstract Task HandleAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        CancellationToken subscriberCancellationToken);

    /// <summary>
    /// Binds the channel of the subscriber attempt that is about to consume; disposing the returned
    /// handle unbinds it when that attempt ends. The dispatcher lives as long as the hosted
    /// subscriber and is fed by every attempt, so only a dispatcher that lets a delivery wait needs to
    /// know that the attempt it came with is over.
    /// </summary>
    public virtual IDisposable AttachChannel(IRabbitMqChannel channel) => NoChannelAttachment.Instance;

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private sealed class NoChannelAttachment : IDisposable
    {
        public static readonly NoChannelAttachment Instance = new();

        public void Dispose()
        {
        }
    }

    /// <summary>Runs the ExecuteHandlerAsync operation.</summary>
    protected async Task ExecuteHandlerAsync(
        RabbitMqDelivery delivery,
        CancellationToken cancellationToken,
        bool logFailures = true)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.rabbitmq.receive",
            ActivityKind.Consumer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "rabbitmq");
        activity?.SetTag("asyncresponse.rabbitmq.role", _role.ToString());
        activity?.SetTag("asyncresponse.rabbitmq.ack_mode", _subscriberOptions.AckMode.ToString());
        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.destination.name", _queue);
        activity?.SetTag("messaging.rabbitmq.exchange", delivery.Exchange);
        activity?.SetTag("messaging.rabbitmq.routing_key", delivery.RoutingKey);
        activity?.SetTag("messaging.rabbitmq.delivery_tag", delivery.DeliveryTag);
        activity?.SetTag("messaging.message.id", delivery.BasicProperties.MessageId);

        if (!string.IsNullOrWhiteSpace(delivery.BasicProperties.CorrelationId))
            AsyncResponseDiagnostics.SetCorrelationId(activity, delivery.BasicProperties.CorrelationId);

        try
        {
            await _handler(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // A stop is not a handler failure: neither this subscriber's own cancellation nor the
            // flow engine's host-stop hand-back belongs in an error log.
            // Nor, for the same reason, an error span.
            var stopped = ex is DurableFlowInterruptedException
                || (ex is OperationCanceledException && cancellationToken.IsCancellationRequested);
            if (!stopped)
            {
                // A static state lambda: a capturing one allocates its closure on every delivery.
                if (logFailures)
                {
                    SafeLog.Try(
                        (Logger, Error: ex, delivery.DeliveryTag),
                        static state => state.Logger.LogError(state.Error, "RabbitMQ message handling failed for delivery {DeliveryTag}.", state.DeliveryTag));
                }

                AsyncResponseDiagnostics.SetError(activity, ex);
            }

            throw;
        }
    }

    /// <summary>
    /// Invokes <see cref="RabbitMqSubscriberOptions.OnBackgroundFailure"/>, never throwing. Waits for
    /// it at most until <paramref name="bound"/> fires — the shutdown reserve, where the callback is
    /// user code (an alert, a database write) that must not hold the host's stop — and then stops
    /// waiting, leaving the abandoned callback observed; unbounded otherwise.
    /// </summary>
    protected async ValueTask NotifyBackgroundFailureAsync(
        RabbitMqDelivery delivery,
        Exception exception,
        string queue,
        RabbitMqSubscriberRole role,
        CancellationToken bound = default)
    {
        var callback = _subscriberOptions.OnBackgroundFailure;
        if (callback is null)
            return;

        Task invocation;
        try
        {
            invocation = callback(new RabbitMqBackgroundFailureContext(queue, role.ToString(), delivery, exception)).AsTask();
        }
        catch (Exception callbackException)
        {
            invocation = Task.FromException(callbackException);
        }

        try
        {
            await invocation.WaitAsync(bound).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (bound.IsCancellationRequested && !invocation.IsCompleted)
        {
            _ = invocation.ContinueWith(
                static abandoned => _ = abandoned.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            SafeLog.Try(() => Logger.LogWarning(
                "RabbitMQ OnBackgroundFailure callback for already-ACKed delivery {DeliveryTag} on {Queue} did not complete within the shutdown reserve; no longer waiting for it.",
                delivery.DeliveryTag,
                queue));
        }
        catch (Exception waitException)
        {
            // The bound can lapse in the gap before the filter above runs while the callback
            // finishes: then the callback's own outcome (not the wait's cancellation) is what counts.
            if (invocation.IsCompletedSuccessfully)
                return;
            var callbackException = waitException is OperationCanceledException && invocation.IsFaulted
                ? invocation.Exception!.InnerException ?? waitException
                : waitException;
            SafeLog.Try(() => Logger.LogError(
                callbackException,
                "RabbitMQ background failure callback failed for already-ACKed delivery {DeliveryTag} on {Queue}.",
                delivery.DeliveryTag,
                queue));
        }
    }
}

internal sealed class AwaitingRabbitMqMessageDispatcher : RabbitMqMessageDispatcher
{
    /// <summary>Failed parks in a row; paces the requeue of the next one (reset by a park that lands).</summary>
    private int _consecutiveParkFailures;

    /// <summary>
    /// How long <see cref="DisposeAsync"/> waits for a handler still running when the subscriber
    /// stops: <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/>, shortened to what
    /// <see cref="RabbitMqAsyncResponseOptions.HostShutdownTimeout"/> leaves after the stop path's
    /// two <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/> spends (the consumer cancel
    /// before the wait, the channel/connection close after it) and, when the other subscriber
    /// ACKs early, the stop path reserved for it (its two spends plus its drain). Clamped rather than validated: a
    /// wait that does not fit only costs a redelivery (the delivery is still un-ACKed), so it must
    /// never fail a configuration that started before.
    /// </summary>
    private readonly TimeSpan _inFlightDrainTimeout;

    private readonly ushort _prefetchCount;

    /// <summary>
    /// The delivery last refused without running it (<see cref="HandleCoreAsync"/>), and the attempts held
    /// against it.
    /// </summary>
    private sealed record Refused(IRabbitMqChannel Channel, ulong DeliveryTag, long PriorAttempts);

    private volatile Refused? _refused;

    /// <summary>Runs the AwaitingRabbitMqMessageDispatcher operation.</summary>
    public AwaitingRabbitMqMessageDispatcher(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime = null,
        IRabbitMqCopyPublisher? copies = null)
        : base(handler, transportOptions, subscriberOptions, logger, queue, role, hostLifetime, copies)
    {
        _prefetchCount = subscriberOptions.PrefetchCount;
        _inFlightDrainTimeout = ResolveInFlightDrainTimeout(transportOptions, subscriberOptions, role);

        // Said once, when the subscriber starts, rather than as a "still running 00:00:00 after the
        // subscriber began stopping" warning on every stop that had a handler in flight.
        if (_inFlightDrainTimeout == TimeSpan.Zero && subscriberOptions.BackgroundDrainTimeout > TimeSpan.Zero)
        {
            SafeLog.Try(() => Logger.LogInformation(
                "The RabbitMQ subscriber for {Queue} will not wait for a running handler when it stops: HostShutdownTimeout ({HostShutdownTimeout}) leaves nothing after the consumer cancel and the channel/connection close ({ShutdownTimeout} each) and, when the other subscriber ACKs early, the stop path reserved for it, so the close cuts off a handler still running at stop and the broker redelivers its un-ACKed delivery. Raise HostShutdownTimeout (mirroring HostOptions.ShutdownTimeout) to let a stop wait up to BackgroundDrainTimeout ({BackgroundDrainTimeout}) for it.",
                queue,
                transportOptions.HostShutdownTimeout,
                transportOptions.ShutdownTimeout,
                subscriberOptions.BackgroundDrainTimeout));
        }
    }

    /// <summary>Deliveries currently inside <see cref="HandleAsync"/>.</summary>
    private int _inFlight;

    /// <summary>
    /// The deliveries whose handlers run. One at a time, unless the next consumer has started beside a handler
    /// that a lost one left running. Locked for every access.
    /// </summary>
    private readonly List<RabbitMqDelivery> _running = [];

    /// <summary>Set once by <see cref="DisposeAsync"/>: no further delivery starts its handler.</summary>
    private int _stopping;

    /// <summary>Completed by the last in-flight delivery to leave once <see cref="_stopping"/> is set.</summary>
    private TaskCompletionSource? _idle;

    internal static TimeSpan ResolveInFlightDrainTimeout(
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        RabbitMqSubscriberRole role)
    {
        // The transport's marker asks before the subscriber has validated the options. A value that it is
        // about to refuse must not overflow here, or that is what the operator reads.
        if (transportOptions.ShutdownTimeout < TimeSpan.Zero || transportOptions.ShutdownTimeout > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            return TimeSpan.Zero;

        var wait = subscriberOptions.BackgroundDrainTimeout;
        if (transportOptions.HostShutdownTimeout is { } hostBudget)
        {
            // Compared before subtracting: an unvalidated budget near TimeSpan.MinValue must clamp
            // to zero, not overflow (ShutdownTimeout itself is validated timer-backed).
            var closes = transportOptions.ShutdownTimeout + transportOptions.ShutdownTimeout;

            // The other subscriber is stopped in the same host budget, before or after this one. When
            // it ACKs early, its validated stop path (cancel + drain + close) must still fit, so it
            // is reserved first: otherwise this wait could spend it all and the early-ACK
            // subscriber's already-ACKed queued deliveries would be lost to the process exit.
            var other = role is RabbitMqSubscriberRole.Worker
                ? transportOptions.ResponseSubscriber
                : transportOptions.WorkerSubscriber;
            if (other is { AckMode: RabbitMqAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions)
                && other.BackgroundDrainTimeout >= TimeSpan.Zero
                && other.BackgroundDrainTimeout <= AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            {
                closes += closes + other.BackgroundDrainTimeout;
            }

            var left = hostBudget <= closes ? TimeSpan.Zero : hostBudget - closes;
            if (left < wait)
                wait = left;
        }

        if (wait < TimeSpan.Zero)
            return TimeSpan.Zero;

        return wait > AsyncResponseChannelOptions.MaxTimerBackedTimeout
            ? AsyncResponseChannelOptions.MaxTimerBackedTimeout
            : wait;
    }

    /// <summary>Handles the delivered message.</summary>
    public override async Task HandleAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        CancellationToken subscriberCancellationToken)
    {
        // Counted BEFORE the stop check (DisposeAsync sets the flag, then reads the count), so a
        // delivery racing the stop either sees the flag or is waited for — never neither.
        Interlocked.Increment(ref _inFlight);
        try
        {
            // A stopping subscriber starts nothing new: the deliveries it had received before the
            // consumer cancel still come up one by one, and a handler started now would be cut off
            // by the channel close anyway — its side effects run, the broker requeues it, and a peer
            // runs it again. Left un-ACKed, it is redelivered unstarted.
            if (subscriberCancellationToken.IsCancellationRequested || Volatile.Read(ref _stopping) != 0)
            {
                ReportIfLost(delivery, NeverRan);
                return;
            }

            // Host stop has begun (a worker subscriber only): the flow engine now hands back any
            // timer wait that starts here, so a delivery started now would spend an attempt on a
            // stopping host that a live replica could have used. Started nothing, settled nothing.
            if (IntakeClosed)
            {
                ReportIfLost(delivery, NeverRan);
                return;
            }

            // The broker already took the delivery back (a broker restart, a network blip,
            // consumer_timeout, a 406): it was received, but the next attempt or a peer gets it
            // again. Started nothing, settled nothing.
            if (DeliveryChannelGone(delivery, channel))
            {
                ReportDeliveryChannelGone(delivery);
                return;
            }

            lock (_running)
                _running.Add(delivery);
            await HandleCoreAsync(delivery, channel, subscriberCancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_running)
                _running.Remove(delivery);
            if (Interlocked.Decrement(ref _inFlight) == 0 && Volatile.Read(ref _stopping) != 0)
                Volatile.Read(ref _idle)?.TrySetResult();
        }
    }

    /// <summary>
    /// The subscriber is stopping and its consumer has been canceled: waits (bounded) for the
    /// handler still running, so its ACK lands on the still-open channel instead of the close
    /// requeueing a delivery whose work is about to finish — a peer then ran the job a second time
    /// on every deploy. Past the bound the close goes ahead, and the broker redelivers the
    /// still-unacknowledged delivery (at-least-once). Idempotent.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        var idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(ref _idle, idle, null) is not null)
            return;

        Interlocked.Exchange(ref _stopping, 1);
        if (Volatile.Read(ref _inFlight) == 0)
            return;

        if (_inFlightDrainTimeout <= TimeSpan.Zero)
        {
            // No budget to wait with (reported once at startup): not a timeout, so no warning.
            SafeLog.Try(() => Logger.LogDebug(
                "Not waiting for the RabbitMQ handler still running on {Queue}: the shutdown budget leaves no in-flight wait; the broker redelivers its un-ACKed delivery once the channel closes.",
                QueueName));
            ReportLeftBehind();
            return;
        }

        SafeLog.Try(() => Logger.LogInformation(
            "Waiting up to {DrainTimeout} for the RabbitMQ handler still running on {Queue} before the channel closes.",
            _inFlightDrainTimeout,
            QueueName));

        try
        {
            await idle.Task.WaitAsync(_inFlightDrainTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            SafeLog.Try(() => Logger.LogWarning(
                "The RabbitMQ handler on {Queue} was still running {DrainTimeout} after the subscriber began stopping; closing the channel, so the broker redelivers its un-ACKed delivery.",
                QueueName,
                _inFlightDrainTimeout));
            ReportLeftBehind();
        }
    }

    /// <summary>
    /// Names the jobs of a deleted queue that this stop leaves behind: those whose handlers it does not wait for
    /// any longer, and those still waiting behind them, which never get their turn.
    /// </summary>
    private void ReportLeftBehind()
    {
        RabbitMqDelivery[] running;
        lock (_running)
            running = [.. _running];

        foreach (var delivery in running)
        {
            if (!delivery.IsOnlyCopy)
                continue;

            ReportIfLost(delivery, "the stop does not wait longer for its handler");
            foreach (var waiting in delivery.Source!.TakeWaiting())
                ReportIfLost(waiting, NeverRan);
        }
    }

    private async Task HandleCoreAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        CancellationToken subscriberCancellationToken)
    {
        if (delivery.ToBeParkedFor is { } parkedFor)
        {
            // Back from the end of an alarm (TrySetAside). It has had its last attempt already.
            if (delivery.IsOnlyCopy)
                await KeepACopyAsync(delivery, parkedFor, "its delivery attempts are used up", endsTheCycle: true).ConfigureAwait(false);
            else
                await ParkAtCapAsync(delivery, channel, parkedFor, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        // Judged BEFORE the handler runs as well (NATS/DB-transport parity): a delivery whose previous
        // attempt ended WITHOUT a thrown exception — the process OOM-killed mid-handler, FailFast, a
        // hang that tripped the broker's consumer_timeout — is requeued by the broker and never reaches
        // the catch below, so nothing else ever holds it against the cap, and one poison message
        // crash-looped every replica in turn whatever MaxDeliveryAttempts said.
        var history = MaxDeliveryAttempts > 0 ? ReadHistory(delivery) : default;
        if (MaxDeliveryAttempts > 0
            && history.ForbidsAnotherRun(MaxDeliveryAttempts)
            && !CameBackBehindARefusedDelivery(delivery, channel, history))
        {
            await RefuseAsync(delivery, channel, history, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        var startedAt = Stopwatch.GetTimestamp();
        try
        {
            await ExecuteHandlerAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (subscriberCancellationToken.IsCancellationRequested || ex is DurableFlowInterruptedException)
        {
            // Shutdown, not a handler failure: NACKing here would count a healthy delivery against
            // the cap — and at the cap reject it without requeue, dropping (or dead-lettering)
            // work whose side effects never ran. Leave it un-ACKed; the broker redelivers it when
            // the channel closes. The flow engine's host-stop hand-back is recognized by TYPE, not
            // by this subscriber's token: the host fires ApplicationStopping before it stops any
            // hosted service, one service at a time, so a parked flow is handed back while this
            // subscriber's own token is still live — and NACKed as a failure, that one delivery
            // requeued straight into the same stop (or, at the cap, rejected: a flow's only
            // wake-up dropped on a routine deploy).
            SafeLog.Try(
                (Logger, delivery.DeliveryTag, QueueName),
                static state => state.Logger.LogInformation(
                    "RabbitMQ delivery {DeliveryTag} on {Queue} was handed back because the host is stopping; it stays un-ACKed and is redelivered when the channel closes.",
                    state.DeliveryTag,
                    state.QueueName));
            ReportIfLost(delivery, "it was handed back because the host is stopping");
            return;
        }
        catch (Exception ex) when (delivery.IsOnlyCopy)
        {
            // There is no queue to requeue it into or to dead-letter it from: the broker would take the
            // NACK and drop the message without a word.
            var atCap = MaxDeliveryAttempts > 0 && history.Attempt >= EffectiveDeliveryCap(history);
            await KeepACopyAsync(delivery, ex, "its handler failed", endsTheCycle: atCap && history.Deaths > 0).ConfigureAwait(false);
            return;
        }
        catch (Exception ex)
        {
            // One of its own publishes was held back because of an alarm. That says nothing against the job, and
            // the next attempt would end the same way: it runs again after the alarm. Not under a cap of 1, which
            // promises that nothing is started twice.
            if (MaxDeliveryAttempts != 1
                && RabbitMqBlockedException.Behind(ex, startedAt) is { } blocked
                && TrySetAside(delivery, blocked.Ended, "its handler failed on a publish the broker does not take now; it runs again"))
            {
                return;
            }

            // Requeue for redelivery, unless a delivery cap is configured and this delivery has reached it —
            // then reject without requeue so the broker dead-letters (or drops) it instead of hot-looping.
            // Once the broker has dead-lettered the message (x-death present), a plain requeue can never
            // advance the attempt again — x-death only counts dead-letter hops and `redelivered` is already
            // set — so every retry BELOW the cap must ride the dead-letter cycle, which is what makes the
            // operator's cap countable at all. AT the cap with x-death present that same cycle is exactly
            // what must not run again: the dead-letter exchange already brought this message back once,
            // so a reject re-entered it at the cycle's TTL rate forever and the cap never parked anything
            // (EffectiveDeliveryCap was unreachable on the very path it was written for). Park it here.
            var belowCap = history.Attempt < EffectiveDeliveryCap(history);
            if (MaxDeliveryAttempts <= 0 || (history.Deaths == 0 && belowCap))
                await TryNackAsync(delivery, channel, requeue: true).ConfigureAwait(false);
            else if (history.Deaths == 0 || belowCap)
                await TryNackAsync(delivery, channel, requeue: false).ConfigureAwait(false);
            else
                await ParkAtCapAsync(delivery, channel, ex, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        // The ACK sits outside the handler's try/catch: a transient BasicAck failure after a
        // successful handler must not be NACKed — the broker would redeliver and re-run side
        // effects that already completed. The un-ACKed delivery is redelivered anyway when the
        // channel closes, which is the unavoidable at-least-once floor. Settlement deliberately
        // ignores cancellation (as every sibling transport does): a shutdown racing the ACK would
        // abort the settle and redeliver work whose handler already ran.
        if (delivery.IsOnlyCopy && !channel.IsOpen)
            return; // neither its queue nor its channel is left to take the ACK, and nothing redelivers it

        try
        {
            await channel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, Error: ex, delivery.DeliveryTag, QueueName),
                static state => state.Logger.LogError(
                    state.Error,
                    "Failed to ACK RabbitMQ delivery {DeliveryTag} for {Queue} after a successful handler; the broker will redeliver it when the channel closes.",
                    state.DeliveryTag,
                    state.QueueName));
        }
    }

    /// <summary>
    /// Whether <paramref name="delivery"/> returned to the queue together with the one just refused, whose
    /// fault its count is. A quorum queue counts what it hands out, not what is started: a job that kills its
    /// process costs every job prefetched behind it an attempt each time, although none of them ran. They come
    /// back in the same order, that job first, so what follows it within one prefetch window and has no higher
    /// count gets its run after all; should it be to blame as well, its own count tells next time. Not under a
    /// cap of 1, which promises that nothing is started twice, and not for one the dead-letter exchange has
    /// returned often enough: each of those attempts was its own.
    /// </summary>
    private bool CameBackBehindARefusedDelivery(RabbitMqDelivery delivery, IRabbitMqChannel channel, in RabbitMqDeliveryHistory history)
        => MaxDeliveryAttempts > 1
            && history.Deaths < MaxDeliveryAttempts
            && _refused is { } refused
            && ReferenceEquals(refused.Channel, channel)
            && delivery.DeliveryTag > refused.DeliveryTag
            && delivery.DeliveryTag - refused.DeliveryTag < _prefetchCount
            && history.PriorAttempts <= refused.PriorAttempts;

    /// <summary>
    /// Settles a delivery whose attempts are used up without running it: parked when the dead-letter exchange
    /// has returned it before, otherwise rejected, so that the broker dead-letters it.
    /// </summary>
    private async Task RefuseAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        RabbitMqDeliveryHistory history,
        CancellationToken subscriberCancellationToken)
    {
        var exceeded = new InvalidOperationException($"RabbitMQ delivery exceeded {MaxDeliveryAttempts} delivery attempts before its handler ran.");
        if (delivery.IsOnlyCopy)
        {
            await KeepACopyAsync(delivery, exceeded, "its delivery attempts are used up", endsTheCycle: history.Deaths > 0).ConfigureAwait(false);
            return;
        }

        bool settled;
        if (history.Deaths > 0)
        {
            settled = await ParkAtCapAsync(delivery, channel, exceeded, subscriberCancellationToken).ConfigureAwait(false);
        }
        else
        {
            settled = await TryNackAsync(delivery, channel, requeue: false).ConfigureAwait(false);

            // Logged here because nothing else will: no exception was thrown (the previous
            // attempt died without one), and without a dead-letter exchange the reject above is
            // a silent drop. A broker policy may still supply one, so it is Error only when
            // this package knows of none. After the reject, and guarded: a throwing logging
            // provider must not leave the delivery unsettled.
            if (settled)
            {
                SafeLog.Try(
                    (Dispatcher: this, Delivery: delivery, history.PriorAttempts),
                    static state => state.Dispatcher.Logger.Log(
                        string.IsNullOrWhiteSpace(state.Dispatcher.TransportOptions.DeadLetterExchange) ? LogLevel.Error : LogLevel.Warning,
                        "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} is on attempt {Attempt}, past MaxDeliveryAttempts {MaxDeliveryAttempts}, before its handler ran: its last delivery ended without being settled (a killed process, consumer_timeout, a lost connection or a host stop). Rejected it without requeue — {Outcome}.",
                        state.Delivery.DeliveryTag,
                        Printable(state.Delivery.BasicProperties.MessageId),
                        Printable(state.Delivery.BasicProperties.CorrelationId),
                        state.Dispatcher.QueueName,
                        state.PriorAttempts + 1,
                        state.Dispatcher.MaxDeliveryAttempts,
                        string.IsNullOrWhiteSpace(state.Dispatcher.TransportOptions.DeadLetterExchange)
                            ? "no DeadLetterExchange is configured, so the broker drops it unless a policy supplies one"
                            : $"the broker dead-letters it to '{state.Dispatcher.TransportOptions.DeadLetterExchange}'"));
            }
        }

        // Not after a park that failed: that delivery itself comes back, and must not pass for one behind itself.
        if (settled)
            _refused = new Refused(channel, delivery.DeliveryTag, history.PriorAttempts);
    }

    /// <summary>
    /// Leaves the delivery to the end of an alarm, <paramref name="until"/>: unacknowledged, which costs it no
    /// attempt, while the consumer goes on with the others as far as its prefetch count reaches. Returns
    /// <c>false</c> when it cannot wait here (<see cref="RabbitMqDeliveryPump.TrySetAside"/>).
    /// </summary>
    private bool TrySetAside(RabbitMqDelivery delivery, Task until, string what)
    {
        if (delivery.Source?.TrySetAside(delivery, until) != true)
            return false;

        SafeLog.Try(
            (Logger, Delivery: delivery, QueueName, What: what),
            static state => state.Logger.LogWarning(
                "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} waits for the end of the broker's memory or disk alarm: {What}. It stays unacknowledged meanwhile, which costs it no attempt.",
                state.Delivery.DeliveryTag,
                Printable(state.Delivery.BasicProperties.MessageId),
                Printable(state.Delivery.BasicProperties.CorrelationId),
                state.QueueName,
                state.What));
        return true;
    }

    /// <summary>
    /// The end of a job whose queue has been deleted and that is not to run, or not again. A copy of it goes where
    /// the broker would have dead-lettered it to, or to the park queue when it
    /// <paramref name="endsTheCycle"/> of the dead-letter exchange. Without a place for one, or when it cannot be
    /// written, the job is reported as lost. The delivery is not settled: there is nothing left to settle it with.
    /// </summary>
    private async Task KeepACopyAsync(RabbitMqDelivery delivery, Exception failure, string why, bool endsTheCycle)
    {
        var exchange = endsTheCycle ? string.Empty : TransportOptions.DeadLetterExchange;
        var routingKey = endsTheCycle ? ParkDestination
            : string.IsNullOrWhiteSpace(exchange) ? null
            : string.IsNullOrWhiteSpace(TransportOptions.DeadLetterRoutingKey) ? delivery.RoutingKey
            : TransportOptions.DeadLetterRoutingKey;
        if (routingKey is null)
        {
            ReportIfLost(delivery, why);
            return;
        }

        try
        {
            await Copies.PublishAsync(
                exchange!,
                routingKey,
                BuildDeadLetterProperties(delivery, failure),
                delivery.Body,
                RabbitMqPublishKind.OnlyCopy,
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception publishException)
        {
            ReportIfLost(delivery, $"{why} and its copy for exchange '{exchange}' with routing key '{routingKey}' was not confirmed", publishException);
            return;
        }

        SafeLog.Try(() => Logger.LogWarning(
            failure,
            "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) came from {Queue}, which has been deleted, and {Reason}. Copied it to exchange '{Exchange}' with routing key {RoutingKey}.",
            delivery.DeliveryTag,
            Printable(delivery.BasicProperties.MessageId),
            Printable(delivery.BasicProperties.CorrelationId),
            QueueName,
            why,
            exchange,
            routingKey));
    }

    /// <summary>
    /// Terminal settlement for a delivery at its cap whose <c>x-death</c> shows the dead-letter
    /// exchange already returned it once: another reject would only re-enter that cycle. The
    /// message is copied to <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/> (or, without one,
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterQueue"/>) through the default exchange —
    /// bypassing the exchange that cycles — and the delivery is ACKed so the loop ends; without a
    /// queue the drop is logged as an error. A failed copy is handed back to the broker with a
    /// requeue after a backoff, so it is redelivered and the park retries, without running the handler
    /// again. During an alarm the delivery waits for its end instead (<see cref="TrySetAside"/>), and with
    /// it the copy that may be on its way already. Returns whether the message is out of the consumer's way.
    /// </summary>
    private async Task<bool> ParkAtCapAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        Exception exception,
        CancellationToken subscriberCancellationToken)
    {
        // A closed channel already requeued every un-ACKed delivery; it comes back with the same
        // x-death count and parks on its next attempt. An automatically recovered channel object
        // reports open again, so the delivery's own token decides too.
        if (DeliveryChannelGone(delivery, channel))
            return false;

        var parkQueue = ParkDestination;
        if (parkQueue is not null)
        {
            try
            {
                // Confirmed before the ACK below, and within PublishTimeout: the deliveries behind this one
                // wait for it.
                var copy = delivery.SentCopy is { IsCanceled: false } sent
                    ? sent
                    : Copies.PublishAsync(
                        string.Empty,
                        parkQueue,
                        BuildDeadLetterProperties(delivery, exception),
                        delivery.Body,
                        RabbitMqPublishKind.CopyOfADelivery,
                        CancellationToken.None);
                delivery.SentCopy = null;
                await copy.ConfigureAwait(false);
                Volatile.Write(ref _consecutiveParkFailures, 0);

                // Guarded: a throwing logging provider must not turn a park that landed into a
                // "failed park" (requeued, then parked a second time).
                SafeLog.Try(() => Logger.LogWarning(
                    exception,
                    "RabbitMQ delivery {DeliveryTag} on {Queue} reached {MaxDeliveryAttempts} delivery attempts after riding the dead-letter cycle; parked in {DeadLetterQueue}.",
                    delivery.DeliveryTag,
                    QueueName,
                    MaxDeliveryAttempts,
                    parkQueue));
            }
            catch (Exception publishException)
            {
                if (publishException is RabbitMqBlockedException blocked)
                {
                    delivery.ToBeParkedFor = exception;
                    delivery.SentCopy = blocked.Sent;
                    if (TrySetAside(delivery, blocked.Sent ?? blocked.Ended, "it is to be parked, and the broker takes no copy now"))
                        return true;
                }

                // Hand the delivery back explicitly. AMQP never redelivers an un-ACKed delivery
                // while its channel stays open — leaving it unsettled only pinned one prefetch
                // credit, and PrefetchCount failed parks later the consumer received nothing at
                // all, most likely during the very incident that is filling the park queue. The
                // pause keeps the requeue → redeliver → failed-park loop off broker rate; deliveries
                // are handled one at a time, so this consumer's others wait with it.
                var retryDelay = AsyncResponseRetry.Backoff(
                    Interlocked.Increment(ref _consecutiveParkFailures),
                    TransportOptions.SubscriberRetryBaseDelay,
                    TransportOptions.SubscriberRetryMaxDelay);
                SafeLog.Try(() => Logger.LogError(
                    publishException,
                    "Failed to park capped RabbitMQ delivery {DeliveryTag} on {Queue} in {DeadLetterQueue}; requeueing it in {RetryDelay} so the broker redelivers it and the park is retried.",
                    delivery.DeliveryTag,
                    QueueName,
                    parkQueue,
                    retryDelay));

                try
                {
                    await Task.Delay(retryDelay, subscriberCancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Stopping: skip the rest of the pause, not the requeue.
                }

                if (delivery.IsOnlyCopy)
                {
                    // Its queue has been deleted meanwhile: there is nothing to requeue it into.
                    ReportIfLost(delivery, "it could not be parked", publishException);
                    return true;
                }

                // It comes back now, and must not pass for one behind itself.
                if (_refused is { } refused && refused.DeliveryTag == delivery.DeliveryTag && ReferenceEquals(refused.Channel, channel))
                    _refused = null;

                await TryNackAsync(delivery, channel, requeue: true).ConfigureAwait(false);
                return false;
            }
        }
        else
        {
            SafeLog.Try(() => Logger.LogError(
                exception,
                "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} reached {MaxDeliveryAttempts} delivery attempts after riding the dead-letter cycle and neither ParkQueue nor DeadLetterQueue is configured; ACKing it so the cycle ends — the message is dropped.",
                delivery.DeliveryTag,
                Printable(delivery.BasicProperties.MessageId),
                Printable(delivery.BasicProperties.CorrelationId),
                QueueName,
                MaxDeliveryAttempts));
        }

        try
        {
            await channel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ackException)
        {
            SafeLog.Try(() => Logger.LogWarning(
                ackException,
                "Failed to ACK parked RabbitMQ delivery {DeliveryTag} on {Queue}; the broker redelivers it when the channel closes.",
                delivery.DeliveryTag,
                QueueName));
        }

        return true;
    }

    /// <summary>Returns whether the broker was told.</summary>
    private async ValueTask<bool> TryNackAsync(RabbitMqDelivery delivery, IRabbitMqChannel channel, bool requeue)
    {
        // Never throw from here: whatever escapes a delivery is swallowed by the consumer's pump and
        // would leave the delivery neither ACKed nor NACKed — a prefetch credit pinned with no
        // app-visible trace and the requeue/reject decision silently lost.
        // A closed channel already returned every un-ACKed delivery to the queue; NACKing it would throw.
        if (!channel.IsOpen)
        {
            SafeLog.Try(() => Logger.LogWarning(
                "Skipping NACK ({NackDecision}) of RabbitMQ delivery {DeliveryTag} for {Queue}: the channel is closed, so the broker has already requeued it.",
                requeue ? "requeue" : "reject",
                delivery.DeliveryTag,
                QueueName));
            return false;
        }

        try
        {
            await channel.BasicNackAsync(delivery.DeliveryTag, requeue, CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogWarning(
                ex,
                "Failed to NACK ({NackDecision}) RabbitMQ delivery {DeliveryTag} for {Queue}; the broker redelivers it when the channel closes.",
                requeue ? "requeue" : "reject",
                delivery.DeliveryTag,
                QueueName));
            return false;
        }
    }
}

internal sealed class QueuedRabbitMqMessageDispatcher : RabbitMqMessageDispatcher
{
    private readonly Channel<RabbitMqDelivery> _queue;
    private readonly Task[] _workers;
    private readonly CancellationTokenSource _drainCancellation = new();

    /// <summary>
    /// The live subscriber attempt's channel. This dispatcher outlives attempts — queued work that
    /// was already ACKed must survive a channel shutdown or connection blip instead of being
    /// drained as if the host were stopping — so a delivery waiting for a free slot has to learn
    /// that the attempt it came with is over.
    /// </summary>
    private readonly object _attachGate = new();
    private ChannelAttachment? _attachment;

    /// <summary>Signalled when disposal starts: from then on a dead-letter copy may take only <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/>.</summary>
    private readonly CancellationTokenSource _stopping = new();

    /// <summary>A copy of the drain waited for the broker in vain: the drain has no time to do that twice.</summary>
    private volatile bool _brokerSilentAtStop;
    private readonly TimeSpan _drainTimeout;
    private readonly string _queueName;
    private readonly RabbitMqSubscriberRole _role;
    private int _pendingCount;
    private int _runningCount;
    private int _disposeStarted;

    /// <summary>Runs the QueuedRabbitMqMessageDispatcher operation.</summary>
    public QueuedRabbitMqMessageDispatcher(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime = null,
        IRabbitMqCopyPublisher? copies = null)
        : base(handler, transportOptions, subscriberOptions, logger, queue, role, hostLifetime, copies)
    {
        _drainTimeout = subscriberOptions.BackgroundDrainTimeout;
        _queueName = queue;
        _role = role;
        _queue = Channel.CreateBounded<RabbitMqDelivery>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
        {
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
            // Never single-reader: once the drain budget lapses, DisposeAsync reads the queue
            // alongside the workers to route what is still queued.
            SingleReader = false,
            SingleWriter = false
        });

        _workers = Enumerable.Range(0, subscriberOptions.BackgroundWorkerCount)
            .Select(workerIndex => Task.Run(() => RunWorkerAsync(workerIndex)))
            .ToArray();

        // Guarded: the workers are already running, so a throw here orphaned them.
        SafeLog.Try(() => Logger.LogInformation(
            "Created RabbitMQ ACK-after-enqueue dispatcher for {Queue} with {WorkerCount} worker(s), queue capacity {QueueCapacity}, drain timeout {DrainTimeout}.",
            _queueName,
            subscriberOptions.BackgroundWorkerCount,
            subscriberOptions.BackgroundQueueCapacity,
            _drainTimeout));
    }

    internal int PendingCount => Volatile.Read(ref _pendingCount);
    internal int RunningCount => Volatile.Read(ref _runningCount);

    /// <summary>Handles the delivered message.</summary>
    public override async Task HandleAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        CancellationToken subscriberCancellationToken)
    {
        // Draining: the queue is closed to new work, and a NACK-requeue would only hand the
        // delivery straight back to this consumer when its cancel failed and it is still
        // registered — a requeue loop at network rate for the whole drain. Left un-ACKed, it pins
        // one prefetch credit (so the broker soon stops sending) until the channel close that
        // follows the drain requeues it.
        if (Volatile.Read(ref _disposeStarted) != 0)
        {
            ReportIfLost(delivery, NeverRan);
            return;
        }

        // Host stop has begun (a worker subscriber only): never settle-first a delivery taken now.
        // The flow engine hands back every timer wait that starts on this host, so an already-ACKed
        // wake-up enqueued here would only become a dead-letter copy (or be lost without a
        // dead-letter exchange) instead of running on a live replica. Left un-ACKed, as above.
        if (IntakeClosed)
        {
            ReportIfLost(delivery, NeverRan);
            return;
        }

        // The broker already took the delivery back: enqueued and ACKed (an ACK the broker refuses
        // or ignores), it would run beside the redelivery. Started nothing, settled nothing.
        if (DeliveryChannelGone(delivery, channel))
        {
            ReportDeliveryChannelGone(delivery);
            return;
        }

        Interlocked.Increment(ref _pendingCount);
        if (!_queue.Writer.TryWrite(delivery))
        {
            // Saturated: wait for a worker to free a slot instead of NACKing. The early ACK below has
            // already released the prefetch credit, so QoS cannot bound a NACK/redeliver cycle — the
            // broker would redeliver within ~1 RTT and spin at network rate. A consumer's deliveries
            // are handled one at a time, so waiting here leaves the ones behind this one un-ACKed
            // until prefetch stops the broker sending more, which is the actual backpressure
            // (mirrors the Kafka pause and the NATS wait).
            SafeLog.Try(
                this,
                static dispatcher => dispatcher.Logger.LogDebug(
                    "RabbitMQ background queue for {Queue} is full; pausing the delivery loop until capacity frees. Pending={PendingCount}, Running={RunningCount}.",
                    dispatcher._queueName,
                    dispatcher.PendingCount,
                    dispatcher.RunningCount));
            // The park also ends with the attempt that delivered it. The queue outlives attempts,
            // so a write parked under a channel that has since died would otherwise land later —
            // after the broker already requeued that un-ACKed delivery for the next attempt — and
            // the job would run twice. And with host stop (a worker subscriber only): a delivery
            // received but not yet enqueued is handed back, never settled first. The delivery's own
            // token is the earliest sign that the broker took it back (cancelled as the channel dies
            // or the consumer times out, before the attempt notices and unwinds its attachment).
            // One whose queue has been deleted nobody takes back: only a stop ends its wait.
            while (true)
            {
                using var parked = delivery.IsOnlyCopy
                    ? CancellationTokenSource.CreateLinkedTokenSource(subscriberCancellationToken, IntakeClosing)
                    : CancellationTokenSource.CreateLinkedTokenSource(
                        [subscriberCancellationToken, AttachmentEnded(channel), IntakeClosing, delivery.CancellationToken]);
                try
                {
                    await _queue.Writer.WriteAsync(delivery, parked.Token).ConfigureAwait(false);
                    break;
                }
                catch (Exception ex) when (ex is OperationCanceledException or ChannelClosedException)
                {
                    // Its queue was deleted while it waited here, and then its channel went.
                    if (delivery.IsOnlyCopy
                        && ex is OperationCanceledException
                        && !subscriberCancellationToken.IsCancellationRequested
                        && !IntakeClosing.IsCancellationRequested)
                    {
                        continue;
                    }

                    // Subscriber stopping, its attempt ending, host stop, or dispatcher draining while
                    // parked: the delivery was never enqueued (and never ACKed), so hand it back to the
                    // broker — one NACK, not a spin (should the broker hand it straight back, the checks
                    // above leave it un-ACKed). One the broker has already taken back needs none.
                    Interlocked.Decrement(ref _pendingCount);
                    ReportIfLost(delivery, NeverRan);
                    await TryRequeueAsync(delivery, channel).ConfigureAwait(false);
                    return;
                }
            }
        }

        if (delivery.IsOnlyCopy && !channel.IsOpen)
            return; // neither its queue nor its channel is left to take the ACK, and nothing redelivers it

        // The delivery now belongs to a background worker, which decrements _pendingCount when it dequeues.
        // Do not touch the counter or NACK here, even if the ACK below fails — the message is already
        // executing in-process and a NACK would trigger a duplicate execution via requeue. Settlement
        // deliberately ignores cancellation (as every sibling transport does): a shutdown racing the
        // ACK would abort the settle and redeliver a job the background worker is still running.
        try
        {
            await channel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, Error: ex, delivery.DeliveryTag, Queue: _queueName),
                static state => state.Logger.LogError(
                    state.Error,
                    "Failed to ACK RabbitMQ delivery {DeliveryTag} for {Queue} after enqueue; it is being processed but the broker will redeliver it when the channel closes.",
                    state.DeliveryTag,
                    state.Queue));
        }
    }

    /// <summary>
    /// Publishes an already-ACKed failed delivery to the configured dead-letter exchange
    /// (Kafka/Redis dispatcher parity). The native reject-without-requeue DLX route is
    /// unreachable here — the ACK happened at enqueue — so without this copy a permanently
    /// failing job vanished with one log line: no requeue, no DLX record, no forensic trail.
    /// Best-effort: on any failure the loss stays observable via the log and OnBackgroundFailure,
    /// exactly as before. Mirrors native dead-lettering's routing: the original routing key,
    /// unless DeadLetterRoutingKey overrides it (the same rule the topology binds the
    /// dead-letter queue with).
    /// <para>
    /// A <paramref name="handlerFailure"/> whose delivery already carries this queue's own
    /// dead-letter marker came back through the dead-letter exchange — an operator's TTL-retry
    /// queue bound to it republishes into the live exchange — so another copy there would only
    /// ride the same cycle again: a permanently failing job re-executed, side effects included,
    /// once per TTL for ever (the ack-after-handler path parks at the cap for the same reason; this
    /// path has no redeliveries to count). It is parked instead, in
    /// <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/> or
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterQueue"/> through the default exchange,
    /// and dropped with an error when neither is set. A host-stop hand-back or a drain lapse is
    /// not a failure of the job and always goes to the dead-letter exchange: dropped or parked, a
    /// returned wake-up that merely landed on another stopping host lost the flow's only wake-up —
    /// its cycle ends by itself once the hosts stop stopping.
    /// </para>
    /// The broker has forgotten the job, so the copy is all that is left of it: while the host runs it is
    /// tried again for as long as the broker is away, within
    /// <see cref="RabbitMqAsyncResponseOptions.PublishTimeout"/>. In the drain it gets one try of at most
    /// <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/>, and none once another copy has spent that
    /// time in vain: the jobs still queued need it, and so do the reports that then are the only record.
    /// <paramref name="cancellationToken"/> bounds it further (the shutdown reserve).
    /// <paramref name="reasonCode"/> leads the copy's reason header. Returns whether a copy was written (dead-lettered or parked); every other outcome is logged here,
    /// apart from "no dead-letter exchange configured", which the caller reports in its own words.
    /// </summary>
    private async Task<bool> TryDeadLetterAlreadyAckedAsync(
        RabbitMqDelivery delivery,
        Exception exception,
        bool handlerFailure,
        CancellationToken cancellationToken = default,
        string? reasonCode = null)
    {
        if (string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange))
            return false;

        var exchange = TransportOptions.DeadLetterExchange;
        var routingKey = string.IsNullOrWhiteSpace(TransportOptions.DeadLetterRoutingKey)
            ? delivery.RoutingKey
            : TransportOptions.DeadLetterRoutingKey;
        if (handlerFailure && WasDeadLetteredFromThisQueue(delivery))
        {
            if (ParkDestination is not { } parkQueue)
            {
                SafeLog.Try(() => Logger.LogError(
                    exception,
                    "Already-ACKed RabbitMQ delivery {DeliveryTag} on {Queue} failed after coming back through the dead-letter exchange it was already copied to once; neither ParkQueue nor DeadLetterQueue is configured, so it is dropped rather than copied into that cycle again.",
                    delivery.DeliveryTag,
                    _queueName));
                return false;
            }

            exchange = string.Empty;
            routingKey = parkQueue;
        }

        var draining = _stopping.IsCancellationRequested;
        if (draining && _brokerSilentAtStop)
        {
            SafeLog.Try(() => Logger.LogError(
                "Cannot dead-letter already-ACKed RabbitMQ delivery {DeliveryTag} on {Queue}: the broker did not answer for an earlier copy of this stop. The failure is only observable via logs and OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
            return false;
        }

        // A copy still being tried when the drain begins gets no more time than one begun in it.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var stopping = _stopping.Token.Register(() => bound.CancelAfter(TransportOptions.ShutdownTimeout));

        // Best-effort, like Kafka's TryDeadLetterAfterCommitAsync: the delivery is ACKed either
        // way. Building the copy reads user code — the handler exception's Message — and a throw
        // out of here ended the worker loop, with every already-ACKed delivery queued behind it
        // never run, copied or reported.
        try
        {
            await Copies.PublishAsync(
                exchange,
                routingKey,
                BuildDeadLetterProperties(delivery, exception, reasonCode),
                delivery.Body,
                draining ? RabbitMqPublishKind.OnlyCopyAtStop : RabbitMqPublishKind.OnlyCopy,
                bound.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (bound.IsCancellationRequested)
        {
            _brokerSilentAtStop = true;
            SafeLog.Try(() => Logger.LogError(
                "Cannot dead-letter already-ACKed RabbitMQ delivery {DeliveryTag} on {Queue}: the shutdown budget ran out before the broker confirmed the copy. The failure is only observable via logs and OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
            return false;
        }
        catch (Exception deadLetterException)
        {
            SafeLog.Try(() => Logger.LogError(
                deadLetterException,
                "Failed to dead-letter already-ACKed RabbitMQ delivery {DeliveryTag} on {Queue}; the failure is only observable via logs and OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
            return false;
        }

        // Logged outside the publish's try: a throwing logging provider there read as a failed
        // publish, and the caller then reported a copy that exists as lost.
        SafeLog.Try(() => Logger.LogInformation(
            "Dead-lettered already-ACKed RabbitMQ delivery {DeliveryTag} from {Queue} to exchange '{Exchange}' with routing key {RoutingKey}.",
            delivery.DeliveryTag,
            _queueName,
            exchange,
            routingKey));
        return true;
    }

    /// <summary>Binds the live subscriber attempt's channel.</summary>
    public override IDisposable AttachChannel(IRabbitMqChannel channel)
    {
        var attachment = new ChannelAttachment(this, channel);
        lock (_attachGate)
            _attachment = attachment;

        return attachment;
    }

    private void Detach(ChannelAttachment attachment)
    {
        lock (_attachGate)
        {
            if (ReferenceEquals(_attachment, attachment))
                _attachment = null;
        }
    }

    /// <summary>
    /// Cancelled when the attempt that attached <paramref name="channel"/> ends — and already
    /// cancelled for a channel that is not the attached one. Every attempt attaches its channel
    /// before it consumes, so a delivery whose channel is not attached arrived on an attempt that has
    /// already unwound: the unhandled tail of a dead channel, which the broker requeued. A
    /// never-cancelled token there let its park outlive the channel, land in the queue later and run
    /// the job beside the redelivery.
    /// </summary>
    private CancellationToken AttachmentEnded(IRabbitMqChannel channel)
    {
        lock (_attachGate)
        {
            return _attachment is { } attachment && ReferenceEquals(attachment.Channel, channel)
                ? attachment.Ended
                : new CancellationToken(canceled: true);
        }
    }

    private sealed class ChannelAttachment : IDisposable
    {
        private readonly QueuedRabbitMqMessageDispatcher _owner;
        private readonly CancellationTokenSource _ended = new();
        private int _disposed;

        public ChannelAttachment(QueuedRabbitMqMessageDispatcher owner, IRabbitMqChannel channel)
        {
            _owner = owner;
            Channel = channel;
            Ended = _ended.Token;
        }

        public IRabbitMqChannel Channel { get; }
        public CancellationToken Ended { get; }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;

            _owner.Detach(this);
            _ended.Cancel();
            _ended.Dispose();
        }
    }

    private async ValueTask TryRequeueAsync(RabbitMqDelivery delivery, IRabbitMqChannel channel)
    {
        // The broker requeued it when it closed the channel, or does when this attempt closes the
        // channel of a consumer it cancelled; NACKing it would throw (or name a delivery tag that is
        // no longer this consumer's). A deleted queue takes nothing back.
        if (delivery.IsOnlyCopy || DeliveryChannelGone(delivery, channel))
            return;

        try
        {
            await channel.BasicNackAsync(delivery.DeliveryTag, requeue: true, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogDebug(
                ex,
                "Failed to NACK delivery {DeliveryTag} for {Queue} during shutdown; the broker requeues it when the channel closes.",
                delivery.DeliveryTag,
                _queueName));
        }
    }

    /// <summary>Releases resources held by this instance.</summary>
    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) != 0)
            return;

        // Every log on this path is guarded: a throwing logging provider here left the queue
        // uncompleted (the workers never ended) and threw out of the stop before the channel close.
        SafeLog.Try(() => Logger.LogInformation(
            "Draining RabbitMQ ACK-after-enqueue dispatcher for {Queue}. Pending={PendingCount}, Running={RunningCount}.",
            _queueName,
            PendingCount,
            RunningCount));
        _queue.Writer.TryComplete();

        // Never disposed: a worker may still register on its token, and without a timer it holds nothing.
        _stopping.Cancel();

        // Whatever is left may need a dead-letter copy at the very end of the drain.
        if (PendingCount + RunningCount > 0)
            PrepareCopies();

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded (DbTransportShared parity): most of it
        // lets queued and running handlers finish, and a quarter is RESERVED for routing what is
        // still queued once it lapses. That routing used to be left to the worker loop's lapse
        // branch alone, which only runs when a busy worker frees up — with every worker still
        // inside a long handler, nothing ran it before this method returned, the subscriber
        // closed the channel, and every already-ACKed delivery still queued was lost with no
        // dead-letter copy, no OnBackgroundFailure and no per-message log.
        var routingReserve = TimeSpan.FromTicks(_drainTimeout.Ticks / 4);
        var drainBudget = _drainTimeout - routingReserve;
        try
        {
            await Task.WhenAll(_workers).WaitAsync(drainBudget).ConfigureAwait(false);
            _drainCancellation.Dispose();
        }
        catch (TimeoutException ex)
        {
            _drainCancellation.Cancel();
            SafeLog.Try(() => Logger.LogWarning(
                ex,
                "Timed out while draining RabbitMQ ACK-after-enqueue dispatcher for {Queue}. Pending={PendingCount}, Running={RunningCount}. Settling the deliveries still queued (a dead-letter copy when a DeadLetterExchange is configured, then OnBackgroundFailure); already ACKed work that is running may be interrupted by host shutdown.",
                _queueName,
                PendingCount,
                RunningCount));

            await RouteUndrainedAsync(routingReserve).ConfigureAwait(false);

            // The workers are still running and read _drainCancellation.Token each loop, so disposing it now
            // would throw ObjectDisposedException inside them. Dispose once they actually finish, off the
            // shutdown path, so the source is not leaked either.
            _ = Task.WhenAll(_workers).ContinueWith(
                _ => _drainCancellation.Dispose(),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
        catch (Exception ex)
        {
            // A worker faulted outside its own handler guard (DB/NATS dispatcher parity). WhenAll
            // only completes once every worker has finished, so the source is safe to dispose here
            // — and the fault must not escape DisposeAsync and mask the real shutdown path.
            SafeLog.Try(() => Logger.LogDebug(ex, "RabbitMQ ACK-after-enqueue dispatcher drain for {Queue} ended with an error.", _queueName));
            _drainCancellation.Dispose();
        }
    }

    /// <summary>
    /// Runs inside <see cref="DisposeAsync"/> once the drain budget has lapsed, within the reserved
    /// quarter of it and before the subscriber closes the channel: every delivery still queued is
    /// dead-lettered (on the connection of the copies, which outlives this) and surfaced through
    /// <see cref="RabbitMqSubscriberOptions.OnBackgroundFailure"/> here, instead of waiting for a
    /// worker that is still inside a long handler. Every copy is written BEFORE any callback runs,
    /// and each callback gets only what the reserve has left: the callbacks are user code, and
    /// awaited one by one ahead of the copies, a slow one (a write to a database that is down) held
    /// the stop past <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/> with the entries
    /// behind it neither dead-lettered nor counted. Whatever the reserve cannot cover is counted in
    /// one error; workers that free up later keep routing it through their own lapse branch.
    /// </summary>
    private async Task RouteUndrainedAsync(TimeSpan reserve)
    {
        using var budget = new CancellationTokenSource(reserve);
        List<(RabbitMqDelivery Delivery, OperationCanceledException Lapsed)>? settled = null;
        while (!budget.IsCancellationRequested && _queue.Reader.TryRead(out var delivery))
        {
            Interlocked.Decrement(ref _pendingCount);

            // Half the reserve at most for one copy: should the broker not answer, the other half is left
            // for the reports, which are then the only record of these jobs.
            using var copying = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
            copying.CancelAfter(TimeSpan.FromTicks(reserve.Ticks / 2));
            (settled ??= []).Add((delivery, await BuryLapsedAsync(delivery, copying.Token).ConfigureAwait(false)));
        }

        if (settled is not null)
        {
            // Off the stop path (StopTimeReports): a callback that works synchronously, or blocks its
            // thread, would hold the stop before there is anything to stop waiting for.
            var budgetToken = budget.Token;
            var invoked = 0;
            await StopTimeReports.RunAsync(
                async () =>
                {
                    foreach (var (delivery, lapsed) in settled)
                    {
                        if (budgetToken.IsCancellationRequested)
                            break;

                        Interlocked.Increment(ref invoked);
                        await NotifyBackgroundFailureAsync(delivery, lapsed, _queueName, _role, budgetToken).ConfigureAwait(false);
                    }
                },
                budgetToken).ConfigureAwait(false);

            var left = settled.Count - Volatile.Read(ref invoked);
            if (left > 0)
            {
                SafeLog.Try(() => Logger.LogWarning(
                    "OnBackgroundFailure was not invoked for {Count} lapsed already-ACKed RabbitMQ deliveries on {Queue}: the {Reserve} reserved after the drain budget lapsed ran out first. Their dead-letter outcome is logged per delivery above.",
                    left,
                    _queueName,
                    reserve));
            }
        }

        // A worker the cancellation cut short (mid-handler, or mid-retry-backoff) settles its own
        // delivery on the way out; the rest of the reserve is theirs, so that copy lands before
        // this method returns and the connection of the copies closes.
        try
        {
            await Task.WhenAll(_workers).WaitAsync(budget.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The reserve lapsed with a worker still inside a handler that ignores the token (or a
            // worker faulted outside its guard, which the caller's drain path already reports).
        }

        var remaining = _queue.Reader.Count;
        if (remaining > 0)
        {
            SafeLog.Try(() => Logger.LogError(
                "{Remaining} already-ACKed RabbitMQ deliveries on {Queue} were neither handled nor dead-lettered within the {Reserve} reserved after the drain budget lapsed; any still queued at process exit are lost (the broker will not redeliver them).",
                remaining,
                _queueName,
                reserve));
        }
    }

    /// <summary>
    /// Buries an already-ACKed delivery that will never be handled because the drain budget lapsed
    /// — the broker will not redeliver it — and logs what became of it; the caller then surfaces it
    /// through <see cref="RabbitMqSubscriberOptions.OnBackgroundFailure"/> with the returned
    /// exception. A lapse is not a failure of the job, so a returned dead-letter copy goes to the
    /// dead-letter exchange like any other.
    /// </summary>
    private async Task<OperationCanceledException> BuryLapsedAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken)
    {
        var lapsed = new OperationCanceledException(
            "The ACK-after-enqueue drain budget lapsed before this already-ACKed message was handled.");
        if (await TryDeadLetterAlreadyAckedAsync(delivery, lapsed, handlerFailure: false, cancellationToken, reasonCode: DrainLapsedAfterCommitReason).ConfigureAwait(false))
        {
            SafeLog.Try(() => Logger.LogWarning(
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was not started: the drain budget had lapsed. Dead-lettered a copy; surfacing via OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
        }
        else
        {
            SafeLog.Try(() => Logger.LogError(
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was not started: the drain budget had lapsed, the broker will not redeliver it, and {Reason}, so the message is lost unless OnBackgroundFailure records it.",
                delivery.DeliveryTag,
                _queueName,
                string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange)
                    ? "no dead-letter destination is configured"
                    : "no dead-letter copy could be written"));
        }

        return lapsed;
    }

    /// <summary>
    /// A durable flow the engine handed back because the host is stopping — a stop, not a handler
    /// failure, so no Error when its record is kept (it would alert on every deploy). But the
    /// delivery was ACKed at enqueue and the broker will never redeliver it, so the dead-letter copy
    /// is the wake-up's only record; its reason says what it is, and replaying it is safe — the run
    /// resumes from its checkpoint (Kafka/NATS/Redis parity). The copy is written first, then the
    /// outcome logged — a Warning only when the copy exists; without one the wake-up is lost unless
    /// OnBackgroundFailure records it, which is an Error — and the callback notified last, so a slow
    /// callback during the stop cannot outlast the drain ahead of the only durable record.
    /// </summary>
    private async Task SettleHandedBackAsync(RabbitMqDelivery delivery, DurableFlowInterruptedException handedBack)
    {
        if (await TryDeadLetterAlreadyAckedAsync(delivery, handedBack, handlerFailure: false, reasonCode: HandedBackAfterCommitReason).ConfigureAwait(false))
        {
            SafeLog.Try(() => Logger.LogWarning(
                handedBack,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was handed back because the host is stopping; the broker will not redeliver it. Dead-lettered a copy (handed_back_after_commit); surfacing via OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
        }
        else if (string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange))
        {
            SafeLog.Try(() => Logger.LogError(
                handedBack,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was handed back because the host is stopping; the broker will not redeliver it and no dead-letter destination is configured, so the wake-up is lost unless OnBackgroundFailure records it (resume the flow explicitly).",
                delivery.DeliveryTag,
                _queueName));
        }
        else
        {
            SafeLog.Try(() => Logger.LogError(
                handedBack,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was handed back because the host is stopping; the broker will not redeliver it and its dead-letter copy could not be written, so the wake-up is lost unless OnBackgroundFailure records it (resume the flow explicitly).",
                delivery.DeliveryTag,
                _queueName));
        }

        await NotifyBackgroundFailureAsync(delivery, handedBack, _queueName, _role).ConfigureAwait(false);
    }

    /// <summary>
    /// A background handler cut short by the drain budget lapsing while it was still running (not a
    /// hand-back, and not thrown from the handler's own work): not a failure of the job, so no
    /// Error-level "handler failed" log or park-cycle routing — it goes through the same
    /// not-a-failure dead-letter path as a hand-back or a lapse before the handler even started
    /// (Kafka's drain_budget_lapsed_after_commit; <see cref="BuryLapsedAsync"/> for the
    /// never-started case). The copy is written first, then the outcome logged, then
    /// OnBackgroundFailure notified.
    /// </summary>
    private async Task SettleLapsedMidHandlerAsync(RabbitMqDelivery delivery, OperationCanceledException lapsed)
    {
        if (await TryDeadLetterAlreadyAckedAsync(delivery, lapsed, handlerFailure: false, reasonCode: DrainLapsedAfterCommitReason).ConfigureAwait(false))
        {
            SafeLog.Try(() => Logger.LogWarning(
                lapsed,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was canceled because the drain budget lapsed while it was still running; the broker will not redeliver it. Dead-lettered a copy (drain_budget_lapsed_after_commit); surfacing via OnBackgroundFailure.",
                delivery.DeliveryTag,
                _queueName));
        }
        else if (string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange))
        {
            SafeLog.Try(() => Logger.LogError(
                lapsed,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was canceled because the drain budget lapsed while it was still running; the broker will not redeliver it and no dead-letter destination is configured, so the message is lost unless OnBackgroundFailure records it.",
                delivery.DeliveryTag,
                _queueName));
        }
        else
        {
            SafeLog.Try(() => Logger.LogError(
                lapsed,
                "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} was canceled because the drain budget lapsed while it was still running; the broker will not redeliver it and its dead-letter copy could not be written, so the message is lost unless OnBackgroundFailure records it.",
                delivery.DeliveryTag,
                _queueName));
        }

        await NotifyBackgroundFailureAsync(delivery, lapsed, _queueName, _role).ConfigureAwait(false);
    }

    /// <summary>
    /// A background handler that failed after the early ACK: logged, dead-lettered (the copy's own
    /// outcome is logged by the burial), and only then surfaced through OnBackgroundFailure.
    /// </summary>
    private async Task SettleFailedAsync(RabbitMqDelivery delivery, Exception exception)
    {
        SafeLog.Try(() => Logger.LogError(
            exception,
            "RabbitMQ background handler failed for already-ACKed delivery {DeliveryTag} on {Queue}.",
            delivery.DeliveryTag,
            _queueName));
        await TryDeadLetterAlreadyAckedAsync(delivery, exception, handlerFailure: true).ConfigureAwait(false);
        await NotifyBackgroundFailureAsync(delivery, exception, _queueName, _role).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the handler, and runs it again when it failed only because the broker took no publishes: once the alarm
    /// is over. The broker has forgotten the job, so nobody else can give it another attempt. Its worker waits
    /// meanwhile, and when all of them do, so does the queue. A stop ends the wait: the failure then counts.
    /// </summary>
    private async Task ExecuteAcrossAlarmsAsync(RabbitMqDelivery delivery)
    {
        while (true)
        {
            var startedAt = Stopwatch.GetTimestamp();
            try
            {
                await ExecuteHandlerAsync(delivery, _drainCancellation.Token, logFailures: false).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException
                && !_stopping.IsCancellationRequested
                && RabbitMqBlockedException.Behind(ex, startedAt) is { } blocked)
            {
                SafeLog.Try(() => Logger.LogWarning(
                    ex,
                    "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} failed on a publish the broker does not take because of a memory or disk alarm. It runs again after the alarm.",
                    delivery.DeliveryTag,
                    _queueName));
                await blocked.Ended.WaitAsync(_stopping.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (_stopping.IsCancellationRequested)
                    throw;
            }
        }
    }

    private async Task RunWorkerAsync(int workerIndex)
    {
        await foreach (var delivery in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Interlocked.Decrement(ref _pendingCount);

            // Once the drain budget has lapsed, STOP executing (DB/Redis/Pub-Sub parity). The
            // token below cannot stop the real handler — it is
            // `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes no
            // CancellationToken — so past the budget the loop kept starting fresh work beyond the
            // host's shutdown budget, and every entry still queued at process exit vanished with
            // no record (ACKed at enqueue, so the broker never redelivers it).
            if (_drainCancellation.IsCancellationRequested)
            {
                var lapsed = await BuryLapsedAsync(delivery, CancellationToken.None).ConfigureAwait(false);
                await NotifyBackgroundFailureAsync(delivery, lapsed, _queueName, _role).ConfigureAwait(false);
                continue;
            }

            Interlocked.Increment(ref _runningCount);

            // Settlement lives in helpers that log through SafeLog: a throwing logging provider in
            // these arms skipped the dead-letter copy and ended this loop, stranding every
            // already-ACKed delivery queued behind it.
            try
            {
                await ExecuteAcrossAlarmsAsync(delivery).ConfigureAwait(false);
            }
            catch (DurableFlowInterruptedException ex)
            {
                await SettleHandedBackAsync(delivery, ex).ConfigureAwait(false);
            }
            // The drain budget lapsed while this handler was still running (Kafka parity): not a
            // failure of the job, so it must not take the "handler failed" Error/park-cycle path
            // below. DurableFlowInterruptedException IS an OperationCanceledException and is
            // already handled above as a hand-back, not a lapse.
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested && ex is not DurableFlowInterruptedException)
            {
                await SettleLapsedMidHandlerAsync(delivery, ex).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                await SettleFailedAsync(delivery, ex).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _runningCount);
            }
        }
    }
}
