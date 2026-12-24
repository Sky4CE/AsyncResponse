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
    private readonly RabbitMqChannelRefusals _refusals;
    private int _intakeClosedReported;
    private int _streamReported;

    /// <summary>Runs the RabbitMqMessageDispatcher operation.</summary>
    protected RabbitMqMessageDispatcher(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime,
        IRabbitMqCopyPublisher? copies = null,
        TimeProvider? clock = null)
    {
        _handler = handler;
        TransportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        Logger = logger;
        _queue = queue;
        _role = role;
        _intakeGate = hostLifetime is null ? null : new WorkerIntakeGate(hostLifetime);
        _copies = copies;
        Clock = clock ?? TimeProvider.System;
        _refusals = new RabbitMqChannelRefusals(Clock);
    }

    protected RabbitMqAsyncResponseOptions TransportOptions { get; }
    protected ILogger Logger { get; }
    protected string QueueName => _queue;
    protected RabbitMqSubscriberRole Role => _role;

    /// <summary>Runs the pauses between attempts and looks.</summary>
    protected TimeProvider Clock { get; }

    /// <summary><see cref="RabbitMqSubscriberOptions.RedeliveryDelay"/>.</summary>
    protected TimeSpan RedeliveryDelay => _subscriberOptions.RedeliveryDelay;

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
                "RabbitMQ delivery {DeliveryTag} on {Queue} was still waiting for its turn, or for its next attempt, when its channel or consumer was lost; not starting it — the broker redelivers it.",
                state.DeliveryTag,
                state.Queue));

    /// <summary>
    /// Reports the first delivery that comes from a stream. The broker takes a stream for a queue wherever a queue is meant,
    /// also when nobody has asked for one (it can be the virtual host's default type), and nothing but the header it puts on
    /// every message from a stream shows it.
    /// </summary>
    protected void ReportStream(RabbitMqDelivery delivery)
    {
        if (delivery.BasicProperties.Headers?.ContainsKey(StreamOffsetHeader) != true
            || Interlocked.Exchange(ref _streamReported, 1) != 0)
        {
            return;
        }

        SafeLog.Try(() => Logger.LogError(
            "{Queue} is a stream, which cannot serve as the {Role} queue: every subscriber gets every message, one whose handler fails or whose host stops is never delivered again, and one that is published while no subscriber is connected is lost. Declare it as a quorum or classic queue under a new name. A queue declared without a type becomes a stream when that is the virtual host's default queue type.",
            _queue,
            _role));
    }

    private const string StreamOffsetHeader = "x-stream-offset";

    /// <summary>
    /// The pause between two looks at the wake-up of a flow that another process runs. A look asks the store every two seconds
    /// until the lease has been renewed, so it is not repeated at once. For as long the run can wait, on top of its lease, when
    /// that process has died.
    /// </summary>
    internal static readonly TimeSpan RunningFlowPause = TimeSpan.FromMinutes(5);

    /// <summary>The least pause before a refused response is tried again, which a <see cref="RedeliveryDelay"/> of zero would do without one.</summary>
    internal static readonly TimeSpan MinRefusalPause = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Whether nothing is wrong with the message and only its time has not come, so that the attempt must not count: then how
    /// long to wait before it is tried again; <c>null</c> for a failure.
    /// <para>
    /// Two cases (<see cref="IsNotYet"/>). The wake-up of a durable flow that is still running, on this very job: the broker
    /// took the job back under the run, or this is the copy that has replaced it, and it is the last wake-up the run has if
    /// its process dies. And a response that the channel refuses for now, for as long as
    /// <see cref="RabbitMqChannelRefusals"/> allows.
    /// </para>
    /// </summary>
    protected TimeSpan? PauseBeforeAnotherLook(Exception exception, RabbitMqDelivery delivery)
    {
        if (!IsNotYet(exception))
            return null;

        if (exception is DurableFlowLeaseContendedException)
        {
            // Once per delivery at the usual level: the flow may run for days.
            var level = delivery.RefusedAt is null ? LogLevel.Information : LogLevel.Debug;
            delivery.RefusedAt ??= Clock.GetTimestamp();
            SafeLog.Try(
                (Logger, Level: level, Delivery: delivery, Queue: _queue),
                static state => state.Logger.Log(
                    state.Level,
                    "The durable flow that RabbitMQ delivery {DeliveryTag} (message id {MessageId}) on {Queue} wakes up is still running, on this same job. The delivery is kept and tried again every {Pause}, which does not count as a failed attempt.",
                    state.Delivery.DeliveryTag,
                    Printable(state.Delivery.BasicProperties.MessageId),
                    state.Queue,
                    RunningFlowPause));
            return RunningFlowPause;
        }

        if (!_refusals.MayWait(delivery, isAway: exception is not RecoveryStateUnconfirmedException, out var begins))
            return null;

        var pause = RedeliveryDelay < MinRefusalPause ? MinRefusalPause : RedeliveryDelay;
        if (begins)
        {
            SafeLog.Try(
                (Logger, Error: exception, Queue: _queue, Pause: pause),
                static state => state.Logger.LogWarning(
                    state.Error,
                    "The channel cannot be reached, or cannot say yet who is to get a response from {Queue}, as for a while after an outage. Such responses are tried again every {Pause} without counting a failed attempt, for up to {Limit} while it is away and for as long once it is back.",
                    state.Queue,
                    state.Pause,
                    RabbitMqChannelRefusals.Limit));
        }

        return pause;
    }

    /// <summary>
    /// Whether <paramref name="exception"/> says that the message has come too early. Of a flow's wake-up only where it is
    /// still unacknowledged: an early-ACK worker would be held up for as long as the flow runs. Of a response only on the
    /// response subscriber: a worker job that ends that way has published a response itself, and repeating it repeats whatever
    /// else it does.
    /// </summary>
    protected bool IsNotYet(Exception exception)
        => _role is RabbitMqSubscriberRole.Worker
            ? exception is DurableFlowLeaseContendedException { IsHeldByOwnJob: true } && _subscriberOptions.AckMode is RabbitMqAckMode.AckAfterHandlerCompletes
            : exception is RecoveryStateUnconfirmedException || ChannelOutage.IsMarked(exception);

    /// <summary>The handler has succeeded: when the channel had refused the response before, it can tell again.</summary>
    protected void NoteHandled(RabbitMqDelivery delivery)
    {
        if (delivery.RefusedAt is not null)
            _refusals.End();
    }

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
    /// The cap a failing handler can actually be judged against. A classic queue does not count a requeue, so there the
    /// attempt never gets past 2, and under a higher cap a failing message would be requeued for ever, as with a cap of
    /// 0. So a higher cap counts as 2 there. The operator's full cap applies where attempts are countable: once the
    /// message has been dead-lettered (<c>x-death</c>), and on a quorum queue, which counts its deliveries itself. With
    /// a <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/>, which only a TTL-retry cycle needs, a failing job enters
    /// that cycle at its second delivery on a quorum queue too: the cycle is there to space the attempts out, and
    /// requeues would use them up much sooner. For a copy it is the second delivery of that copy: what it has behind it
    /// was counted.
    /// </summary>
    internal int EffectiveDeliveryCap(in RabbitMqDeliveryHistory history)
        => MaxDeliveryAttempts > 2
            && history.Deaths == 0
            && (history.Deliveries == 0 || !string.IsNullOrWhiteSpace(TransportOptions.ParkQueue))
                ? (int)Math.Min(MaxDeliveryAttempts, history.EarlierDeliveries + 2)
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
    /// queue it leaves, which would be held against a replay. A <paramref name="reasonCode"/> leads
    /// the reason header (<c>code: message</c>). The message falls back to the exception's type name
    /// when its <c>Message</c> getter throws. A throw out of here would pass for a failed park,
    /// which is tried again without end, and after an early ACK it would lose the only copy of the
    /// delivery.
    /// </summary>
    protected BasicProperties BuildDeadLetterProperties(RabbitMqDelivery delivery, Exception exception, string? reasonCode = null)
    {
        var headers = CopyHeaders(delivery);

        // Surrogate-aware cut (see PortableText.TruncateWellFormed): a cut at a fixed index can go
        // through a non-BMP character and leave a lone high surrogate in a header that the client
        // encodes as UTF-8.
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
    /// The properties of <paramref name="delivery"/> for the same message once more, with what it has behind it
    /// (<see cref="RabbitMqDeliveryHistory"/>). Without the user id: the broker refuses a message that names another user than
    /// the one who sends it.
    /// </summary>
    protected static BasicProperties BuildCopyProperties(RabbitMqDelivery delivery, long earlierRuns, long earlierDeliveries)
    {
        var headers = CopyHeaders(delivery);
        headers[RabbitMqDeliveryHistory.EarlierRunsHeader] = earlierRuns;
        headers[RabbitMqDeliveryHistory.EarlierDeliveriesHeader] = earlierDeliveries;
        return new BasicProperties(delivery.BasicProperties) { UserId = null, Headers = headers };
    }

    /// <summary>The headers of <paramref name="delivery"/> without the counts of the queue it came from, which are not the copy's.</summary>
    private static Dictionary<string, object?> CopyHeaders(RabbitMqDelivery delivery)
    {
        var headers = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var header in delivery.BasicProperties.Headers ?? new Dictionary<string, object?>())
            headers[header.Key] = header.Value;
        headers.Remove(RabbitMqDeliveryHistory.DeliveryCountHeader);
        headers.Remove(RabbitMqDeliveryHistory.AcquiredCountHeader);
        return headers;
    }

    /// <summary>
    /// Creates the configured dispatcher. <paramref name="hostLifetime"/> — passed by the worker
    /// subscriber only — closes its intake when host stop begins (see <see cref="IntakeClosed"/>).
    /// <paramref name="copies"/> publishes its parks and dead-letter copies. Deliveries for which
    /// <paramref name="orderBy"/> gives the same text are handled one after the other, in their order.
    /// </summary>
    public static RabbitMqMessageDispatcher Create(
        Func<RabbitMqDelivery, CancellationToken, Task> handler,
        RabbitMqAsyncResponseOptions transportOptions,
        RabbitMqSubscriberOptions subscriberOptions,
        ILogger logger,
        string queue,
        RabbitMqSubscriberRole role,
        IHostApplicationLifetime? hostLifetime = null,
        IRabbitMqCopyPublisher? copies = null,
        Func<RabbitMqDelivery, string?>? orderBy = null,
        TimeProvider? clock = null)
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
                copies,
                orderBy,
                clock)
            : new QueuedRabbitMqMessageDispatcher(
                handler,
                transportOptions,
                subscriberOptions,
                logger,
                queue,
                role,
                hostLifetime,
                copies,
                clock);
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
        // legitimate topology and must start.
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

        if (subscriberOptions.MaxConcurrency < 1)
            throw new InvalidOperationException($"{optionPath}.{nameof(RabbitMqSubscriberOptions.MaxConcurrency)} must be at least 1.");

        // The broker never hands out more than the prefetch count at once. The response subscriber's default gives way to a
        // smaller one, so that lowering the prefetch count alone is enough.
        var settlesAfterHandler = subscriberOptions.AckMode is RabbitMqAckMode.AckAfterHandlerCompletes;
        if (settlesAfterHandler
            && subscriberOptions.MaxConcurrency > subscriberOptions.PrefetchCount
            && !(role is RabbitMqSubscriberRole.ResponseIngress && subscriberOptions.MaxConcurrency == RabbitMqAsyncResponseOptions.DefaultResponseConcurrency))
        {
            throw new InvalidOperationException(
                $"{optionPath}.{nameof(RabbitMqSubscriberOptions.MaxConcurrency)} ({subscriberOptions.MaxConcurrency}) cannot be above " +
                $"{nameof(RabbitMqSubscriberOptions.PrefetchCount)} ({subscriberOptions.PrefetchCount}): the broker hands out no more than that at once. Raise {nameof(RabbitMqSubscriberOptions.PrefetchCount)}.");
        }

        if (subscriberOptions.MaxWaitingJobs < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RabbitMqSubscriberOptions.MaxWaitingJobs)} cannot be negative (0: every wait holds up the queue).");

        AsyncResponseChannelOptions.EnsureTimerBackedAllowZero(subscriberOptions.RedeliveryDelay, optionPath, nameof(RabbitMqSubscriberOptions.RedeliveryDelay));
        if (settlesAfterHandler
            && transportOptions.BrokerConsumerTimeout is { } consumerTimeout
            && subscriberOptions.RedeliveryDelay >= consumerTimeout)
        {
            throw new InvalidOperationException(
                $"{optionPath}.{nameof(RabbitMqSubscriberOptions.RedeliveryDelay)} ({subscriberOptions.RedeliveryDelay}) must be shorter than " +
                $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(RabbitMqAsyncResponseOptions.BrokerConsumerTimeout)} ({consumerTimeout}): a failed message waits for it unacknowledged, " +
                "and past that timeout the broker takes it back, with everything else the subscriber holds.");
        }

        // Every cap check is `> 0` / `<= 0`, so a negative value would silently mean "unlimited",
        // and a typo in the cap would requeue a poison message for ever.
        if (subscriberOptions.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts)} cannot be negative (0 means unlimited).");

        // Checked in both ack modes, because both arm it on the stop path: for the consumer cancel,
        // then for the channel/connection close. A value no timer takes would throw only there,
        // before the wait for the handler still running, and the close would cost that handler its
        // ACK. The ack-after-handler in-flight wait also subtracts it twice from the host budget.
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

                // RabbitMQ arms ShutdownTimeout TWICE on the stop path: once for BasicCancel, then
                // (after the background drain) a fresh budget for the channel and connection closes.
                // So the worst case is ShutdownTimeout + drain + ShutdownTimeout, and all three must
                // fit inside the host budget: with one of them left out, the stop could overrun the
                // host by a full ShutdownTimeout.
                // The worker and response subscribers are two hosted services that the host stops
                // ONE AFTER THE OTHER inside one budget, so with both roles in early ACK both stop
                // paths are summed. Each of them alone can fit while the second drain gets only what
                // the first has left, and it is then cut off with already-ACKed deliveries still
                // queued.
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

    /// <summary>Handles the delivered message. The next one may be taken when the task has completed.</summary>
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

    /// <summary>Completes when no handler runs any more that holds up the next one. Asked when a consumer was lost.</summary>
    public virtual Task WhenNoneRunsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>The handlers that run now hold up nothing any more: the next ones start beside them.</summary>
    public virtual void LeaveRunningBehind()
    {
    }

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private sealed class NoChannelAttachment : IDisposable
    {
        public static readonly NoChannelAttachment Instance = new();

        public void Dispose()
        {
        }
    }

    /// <summary>Runs the handler once, under a span of its own. Logging a failure is up to the caller, who knows whether it counts.</summary>
    protected async Task ExecuteHandlerAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken)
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
            // A stop is not a handler failure, neither this subscriber's own cancellation nor the flow engine's
            // host-stop hand-back; nor is a message whose time has not come. None of them marks the span as an error.
            var stopped = ex is DurableFlowInterruptedException
                || (ex is OperationCanceledException && cancellationToken.IsCancellationRequested);
            if (!stopped && !IsNotYet(ex))
                AsyncResponseDiagnostics.SetError(activity, ex);

            throw;
        }
    }

    /// <summary>The line about a handler that has failed.</summary>
    protected void LogFailure(RabbitMqDelivery delivery, Exception failure)
        => SafeLog.Try(
            (Logger, Error: failure, delivery.DeliveryTag),
            static state => state.Logger.LogError(state.Error, "RabbitMQ message handling failed for delivery {DeliveryTag}.", state.DeliveryTag));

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
    /// How long <see cref="DisposeAsync"/> waits for a handler still running when the subscriber stops:
    /// <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/>, shortened to what
    /// <see cref="RabbitMqAsyncResponseOptions.HostShutdownTimeout"/> leaves after the stop path's two
    /// <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/> spends (the consumer cancel before the wait, the
    /// channel/connection close after it) and, when the other subscriber ACKs early, the stop path reserved for it
    /// (its two spends plus its drain). Clamped rather than validated: a wait that does not fit only costs a
    /// redelivery (the delivery is still un-ACKed), which is no reason to refuse to start.
    /// </summary>
    private readonly TimeSpan _inFlightDrainTimeout;

    private readonly ushort _prefetchCount;
    private readonly int _maxConcurrency;
    private readonly int _maxWaitingJobs;
    private readonly Func<RabbitMqDelivery, string?>? _orderBy;

    /// <summary>
    /// The places of this subscriber. They live as long as the dispatcher, so a delivery that waits goes on in its turn
    /// after its consumer has been replaced. Without a limit of their own on how many may wait: they cannot tell a flow from
    /// the second delivery of its wake-up (<see cref="HoldWhileTooManyWaitAsync"/>).
    /// </summary>
    private readonly DeliverySlots _slots;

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
        IRabbitMqCopyPublisher? copies = null,
        Func<RabbitMqDelivery, string?>? orderBy = null,
        TimeProvider? clock = null)
        : base(handler, transportOptions, subscriberOptions, logger, queue, role, hostLifetime, copies, clock)
    {
        _prefetchCount = subscriberOptions.PrefetchCount;
        _maxConcurrency = subscriberOptions.MaxConcurrency;
        _maxWaitingJobs = role is RabbitMqSubscriberRole.Worker ? subscriberOptions.MaxWaitingJobs : int.MaxValue;
        _orderBy = orderBy;
        _slots = new DeliverySlots(_maxConcurrency, int.MaxValue);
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

    /// <summary>One delivery, from the moment it is taken until it is settled, or left to the broker.</summary>
    private sealed class Handling(RabbitMqDelivery delivery, IRabbitMqChannel channel, RabbitMqDeliveryHistory history)
    {
        public RabbitMqDelivery Delivery => delivery;
        public IRabbitMqChannel Channel => channel;

        /// <summary>What the message has behind it. A later copy may know better how many runs (<see cref="IsSecondCopyAsync"/>).</summary>
        public RabbitMqDeliveryHistory History { get; set; } = history;

        /// <summary>Its place among the others; set when its turn has come.</summary>
        public DeliverySlot? Slot { get; set; }

        /// <summary>Completes when its place is free: when it has ended, or earlier when only its settlement is left to wait for.</summary>
        public TaskCompletionSource PlaceFree { get; } = new();

        /// <summary>Completes when it has ended.</summary>
        public TaskCompletionSource Ended { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Nobody has to do anything with the message any more: its handler has succeeded, or its run was handed back and the
        /// message is in the queue again. Known when it has ended.
        /// </summary>
        public bool IsDone { get; set; }

        /// <summary>What its handler has failed with when a copy had taken the place of its delivery, so that nothing was left to settle.</summary>
        public Exception? Failure { get; set; }

        /// <summary>It comes up once more by itself (<see cref="RabbitMqDeliveryPump.TrySetAside"/>).</summary>
        public bool IsSetAside { get; set; }

        /// <summary>
        /// Set while a copy is on its way that is to take its place (<see cref="ReplaceAsync"/>). A copy that arrives meanwhile
        /// may be that one.
        /// </summary>
        public bool IsBeingReplaced { get; set; }

        /// <summary>
        /// Completing it ends its wait for another look (<see cref="WaitForAnotherLookAsync"/>): to look at once, or because a
        /// copy has taken the place of its delivery and there is nothing left to look at.
        /// </summary>
        public TaskCompletionSource? Look { get; set; }

        /// <summary>It has been seen to wait without a place, which on a worker subscriber only the wake-up of a durable flow does.</summary>
        public bool HasWaited { get; set; }

        /// <summary>The run of a durable flow is executed under it. A wake-up that only finds the run alive elsewhere never says so.</summary>
        public bool ExecutesRun => Slot?.ExecutesRun == true;

        /// <summary>It is the wake-up of a durable flow. The lease of the run keeps a second one from running beside it.</summary>
        public bool IsFlow => HasWaited || ExecutesRun;

        public bool HasPlace => Slot?.State is DeliverySlotState.Running;

        /// <summary>It waits for an answer, a timer, the lease of its run, or another look.</summary>
        public bool OnlyWaits => Slot?.State is DeliverySlotState.Away;
    }

    /// <summary>Everything this dispatcher works on, from all consumers it has had, in the order in which it was taken. Locked for every access.</summary>
    private readonly List<Handling> _handlings = [];

    /// <summary>Deliveries whose turn has come and that are not settled yet: what a stop waits for.</summary>
    private int _inFlight;

    /// <summary>
    /// Set by <see cref="DisposeAsync"/>, once the consumer has been cancelled: no further delivery starts its handler, and
    /// what waits for its next attempt goes back to the queue. Never disposed: without a timer it holds nothing to release.
    /// </summary>
    private readonly CancellationTokenSource _stopping = new();

    /// <summary>Completed by the last in-flight delivery to leave once <see cref="_stopping"/> is set.</summary>
    private TaskCompletionSource? _idle;

    /// <summary>
    /// From how many returns on a wake-up leaves its count behind when its flow begins to wait: a copy with a new count takes
    /// its place. One job that kills its process over and over brings back everything that waits beside it. The flows are the
    /// older ones, so they would reach the limit before that job does, one after the other, without ever having failed.
    /// </summary>
    private const int ReturnsToLeaveBehind = 3;

    /// <summary>Completes when the copies are with the broker that <see cref="LeaveTheCountBehind"/> has published. Never faults.</summary>
    private volatile Task _leavingCounts = Task.CompletedTask;

    /// <summary>Many times what a broker needs that answers. One that does not must not hold up the queue for every such flow.</summary>
    private static readonly TimeSpan LongestWaitForCounts = TimeSpan.FromSeconds(5);

    // Of a state that lasts the operator is told once an hour.
    private readonly Throttle _waitingLimitReports = new(TimeSpan.FromHours(1));
    private readonly Throttle _standstillReports = new(TimeSpan.FromHours(1));
    private readonly Throttle _failedReplacementReports = new(TimeSpan.FromHours(1));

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

    /// <summary>
    /// Handles the delivered message. Completes when the next one may be taken: when this one has ended or only waits, or at
    /// once while there are places left (<see cref="DeliverySlots"/>).
    /// </summary>
    public override async Task HandleAsync(
        RabbitMqDelivery delivery,
        IRabbitMqChannel channel,
        CancellationToken subscriberCancellationToken)
    {
        ReportStream(delivery);
        var handling = new Handling(delivery, channel, ReadHistory(delivery));

        // The stop is asked first: a copy that a stopping host has published may come back to it, and must not be acknowledged
        // for the sake of the wake-up it was made for. And again before it waits for its turn: the one in front may never end.
        if (IsNotToStart(delivery, channel, subscriberCancellationToken)
            || await IsSecondCopyAsync(handling).ConfigureAwait(false)
            || await HoldWhileTooManyWaitAsync(handling, subscriberCancellationToken).ConfigureAwait(false))
        {
            return;
        }

        // This may be the job that kills the process, and at once: not before the flows in front of it are safe from that.
        if (!_leavingCounts.IsCompleted)
            await _leavingCounts.WaitAsync(LongestWaitForCounts, _stopping.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (IsNotToStart(delivery, channel, subscriberCancellationToken))
            return;

        lock (_handlings)
            _handlings.Add(handling);
        delivery.Source?.Keep(delivery);
        await _slots.RunAsync(
            () =>
            {
                _ = RunAsync(handling, subscriberCancellationToken); // never faults
                return handling.PlaceFree.Task;
            },
            OrderOf(delivery)).ConfigureAwait(false);
        ReportStandstill(delivery.Source);
    }

    private async Task RunAsync(Handling handling, CancellationToken subscriberCancellationToken)
    {
        Exception? escaped = null;
        try
        {
            await DeliverySlot.TakeTurnAsync().ConfigureAwait(false);
            handling.Slot = DeliverySlot.Current;

            // Counted before the stop is asked for: DisposeAsync sets the flag and then reads the count, so a delivery that
            // races the stop sees the flag or is waited for.
            Interlocked.Increment(ref _inFlight);
            try
            {
                if (!IsNotToStart(handling.Delivery, handling.Channel, subscriberCancellationToken))
                    await HandleCoreAsync(handling, subscriberCancellationToken).ConfigureAwait(false);
            }
            finally
            {
                if (Interlocked.Decrement(ref _inFlight) == 0 && _stopping.IsCancellationRequested)
                    Volatile.Read(ref _idle)?.TrySetResult();
            }
        }
        catch (Exception ex)
        {
            escaped = ex;
        }

        lock (_handlings)
            _handlings.Remove(handling);
        handling.Ended.TrySetResult();
        if (!handling.IsSetAside)
            handling.Delivery.Source?.Release(handling.Delivery);
        if (escaped is null)
            handling.PlaceFree.TrySetResult();
        else
            handling.PlaceFree.TrySetException(escaped);
    }

    private string? OrderOf(RabbitMqDelivery delivery)
    {
        try
        {
            return _orderBy?.Invoke(delivery);
        }
        catch (Exception)
        {
            return null; // its handler reads the same again, and fails as any other
        }
    }

    /// <summary>Whether <paramref name="delivery"/> is to be left as it is: nothing is started and nothing settled.</summary>
    private bool IsNotToStart(RabbitMqDelivery delivery, IRabbitMqChannel channel, CancellationToken subscriberCancellationToken)
    {
        // A stopping subscriber starts nothing new: the channel close would cut the handler off, and a peer would run the job
        // again. Left un-ACKed, it is redelivered unstarted. A worker subscriber starts nothing from the moment its host begins
        // to stop: the flow engine hands every wait straight back then, and a live replica has better use for the attempt.
        if (subscriberCancellationToken.IsCancellationRequested || _stopping.IsCancellationRequested || IntakeClosed)
        {
            ReportIfLost(delivery, NeverRan);
            return true;
        }

        // The broker already took the delivery back (a broker restart, a network blip,
        // consumer_timeout, a 406): it was received, but the next attempt or a peer gets it again.
        if (DeliveryChannelGone(delivery, channel))
        {
            ReportDeliveryChannelGone(delivery);
            return true;
        }

        return false;
    }

    /// <summary>
    /// The subscriber is stopping and its consumer has been canceled: gives back what waits for its next attempt, and waits
    /// (bounded) for the handlers still running, so that their ACKs land on the still-open channel instead of the close
    /// requeueing deliveries whose work is about to finish, for a peer to run a second time. Past the bound the close goes
    /// ahead, and the broker redelivers the still-unacknowledged deliveries (at-least-once). Idempotent.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        var idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(ref _idle, idle, null) is not null)
            return;

        _stopping.Cancel();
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
        Handling[] left;
        lock (_handlings)
            left = [.. _handlings];

        foreach (var handling in left)
        {
            if (!handling.Delivery.IsOnlyCopy || handling.Delivery.IsSettled)
                continue;

            ReportIfLost(handling.Delivery, handling.Slot is null ? NeverRan : "the stop does not wait longer for its handler");
            foreach (var waiting in handling.Delivery.Source!.TakeWaiting())
                ReportIfLost(waiting, NeverRan);
        }
    }

    /// <summary>
    /// Completes when no handler has a place any more. One that only waits (a durable flow, for days) does not count. For a
    /// subscriber whose consumer was lost. Where there is only one place it completes at once: then the consumer's own pump
    /// is not over before that place is free.
    /// </summary>
    public override async Task WhenNoneRunsAsync(CancellationToken cancellationToken)
    {
        while (_maxConcurrency > 1)
        {
            Task[] running;
            lock (_handlings)
                running = [.. _handlings.Where(handling => handling.HasPlace).Select(handling => handling.PlaceFree.Task)];
            if (running.Length == 0)
                return;

            // Nothing says when one of them begins to wait, so they are asked again now and then.
            await Task.WhenAny(Task.WhenAll(running), Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken)).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    /// <summary>
    /// Takes their places from the handlers that run now; they go on beside the next ones. For a subscriber that has waited
    /// long enough for them: one that never returns must not end its consumption for good.
    /// </summary>
    public override void LeaveRunningBehind()
    {
        Handling[] running;
        lock (_handlings)
            running = [.. _handlings.Where(handling => handling.HasPlace)];
        foreach (var handling in running)
            handling.PlaceFree.TrySetResult();
    }

    private async Task HandleCoreAsync(Handling handling, CancellationToken subscriberCancellationToken)
    {
        var delivery = handling.Delivery;
        if (delivery.ToBeParkedFor is { } parkedFor)
        {
            // Back from the end of an alarm (TrySetAside). It has had its last attempt already.
            if (delivery.IsOnlyCopy)
                await KeepACopyAsync(delivery, parkedFor, "its delivery attempts are used up", endsTheCycle: true).ConfigureAwait(false);
            else
                await ParkAtCapAsync(handling, parkedFor, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        // The wake-up of a flow that this process runs already: the broker has taken the first delivery back, or this copy
        // has replaced it. Before that run has ended there is nothing to do, and nothing to ask the store.
        while (RunBefore(handling) is { } run)
        {
            if (!await WaitForAnotherLookAsync(handling, run, TimeSpan.Zero, subscriberCancellationToken).ConfigureAwait(false))
                return;
        }

        // Judged before the handler runs as well: an attempt that ended without an exception (a killed process, a handler that
        // ran into consumer_timeout) never reached the settlement of a failure below, so nothing else holds it against the cap,
        // and one such job would take down every replica in turn. The same goes for the run of a flow that failed in another
        // process when a copy had taken the place of its delivery: nothing was left to settle, and nobody here has seen it.
        var history = handling.History;
        if (MaxDeliveryAttempts > 0
            && (history.HasHadItsRuns(MaxDeliveryAttempts, _prefetchCount)
                || (history.ForbidsAnotherRun(MaxDeliveryAttempts, _prefetchCount)
                    && !CameBackBehindARefusedDelivery(delivery, handling.Channel, history))))
        {
            await RefuseAsync(handling, history, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        if (Role is RabbitMqSubscriberRole.Worker && MaxDeliveryAttempts != 1 && history.Returns >= ReturnsToLeaveBehind)
            handling.Slot!.BeginsToWait = () => LeaveTheCountBehind(handling);

        while (true)
        {
            var startedAt = Stopwatch.GetTimestamp();
            Exception failure;
            try
            {
                await ExecuteHandlerAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
                break;
            }
            catch (OperationCanceledException ex) when (subscriberCancellationToken.IsCancellationRequested || ex is DurableFlowInterruptedException)
            {
                // The stop, not a failure. A NACK would count it as one, and at the cap drop work that has not been done. It
                // stays un-ACKed, and the broker redelivers it when the channel closes. The flow engine's hand-back is told by
                // its type: the host fires ApplicationStopping before it stops the first hosted service, so this subscriber's
                // own token can still be live.
                if (delivery.IsSettled)
                {
                    await HandBackAsync(handling).ConfigureAwait(false);
                    return;
                }

                SafeLog.Try(
                    (Logger, delivery.DeliveryTag, QueueName),
                    static state => state.Logger.LogInformation(
                        "RabbitMQ delivery {DeliveryTag} on {Queue} was handed back because the host is stopping; it stays un-ACKed and is redelivered when the channel closes.",
                        state.DeliveryTag,
                        state.QueueName));
                ReportIfLost(delivery, "it was handed back because the host is stopping");
                return;
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            // A copy has taken its place (ReplaceAsync), and has counted this run. That one gets the next attempt, or is settled
            // for this one when it waits here (WaitForAnotherLookAsync).
            if (delivery.IsSettled)
            {
                if (!IsNotYet(failure))
                {
                    LogFailure(delivery, failure);
                    handling.Failure = failure;
                }

                return;
            }

            if (PauseBeforeAnotherLook(failure, delivery) is { } pause)
            {
                if (await WaitForAnotherLookAsync(handling, RunBefore(handling), pause, subscriberCancellationToken).ConfigureAwait(false))
                    continue;
                return;
            }

            LogFailure(delivery, failure);
            await SettleFailedAsync(handling, failure, handling.History, startedAt, subscriberCancellationToken).ConfigureAwait(false);
            return;
        }

        handling.IsDone = true;
        NoteHandled(delivery);

        // Outside the try above: an ACK that fails after a handler that has succeeded must not become a NACK, which would run
        // the job again at once. Without an ACK the broker redelivers it when the channel closes; no transport can avoid that.
        // The settlement ignores the stop for the same reason.
        if (!delivery.TrySettle() || (delivery.IsOnlyCopy && !handling.Channel.IsOpen))
            return; // its copy is with the broker; or neither its queue nor its channel is left to take the ACK, and nothing redelivers it

        if (delivery.CancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(
                (Logger, Delivery: delivery, QueueName),
                static state => state.Logger.LogInformation(
                    "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} was handled after the broker had taken it back, because its channel or consumer was lost meanwhile. The broker delivers the message once more.",
                    state.Delivery.DeliveryTag,
                    Printable(state.Delivery.BasicProperties.MessageId),
                    Printable(state.Delivery.BasicProperties.CorrelationId),
                    state.QueueName));
            return;
        }

        try
        {
            await handling.Channel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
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
    /// What a stop does with a run whose delivery has been replaced, when the run could not hand itself over to a fresh
    /// wake-up: nothing is left that the channel close would return, so the message is published once more, for a live replica
    /// to go on with the flow. It has the count with which this run began. The copy made during the run has counted it, because
    /// nobody could know then how it would end; but a run that is handed back has not failed, and a flow that waits for weeks
    /// sees any number of deploys.
    /// </summary>
    private async Task HandBackAsync(Handling handling)
    {
        if (!handling.ExecutesRun)
            return; // its copy waits for the run as this one did

        using var limit = new CancellationTokenSource(TransportOptions.ShutdownTimeout);
        try
        {
            await PublishCopyAsync(handling, runs: 0, deliveries: 0, limit.Token).ConfigureAwait(false);
            handling.IsDone = true;
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogDebug(
                ex,
                "The durable flow that RabbitMQ delivery {DeliveryTag} (message id {MessageId}) on {Queue} woke up was handed back because the host is stopping, and its wake-up could not be published once more. Another replica goes on with it when it looks at the copy made before.",
                handling.Delivery.DeliveryTag,
                Printable(handling.Delivery.BasicProperties.MessageId),
                QueueName));
            return;
        }

        SafeLog.Try(
            (Logger, handling.Delivery, QueueName),
            static state => state.Logger.LogInformation(
                "The durable flow that RabbitMQ delivery {DeliveryTag} (message id {MessageId}) on {Queue} woke up was handed back because the host is stopping. Its wake-up has been published once more.",
                state.Delivery.DeliveryTag,
                Printable(state.Delivery.BasicProperties.MessageId),
                state.QueueName));
    }

    /// <summary>What becomes of a delivery whose handler has failed.</summary>
    private async Task SettleFailedAsync(
        Handling handling,
        Exception failure,
        RabbitMqDeliveryHistory history,
        long startedAt,
        CancellationToken subscriberCancellationToken)
    {
        var delivery = handling.Delivery;
        if (delivery.IsOnlyCopy)
        {
            await KeepACopyOfFailedAsync(delivery, failure, history).ConfigureAwait(false);
            return;
        }

        // One of its own publishes was held back because of an alarm. That says nothing against the job, and
        // the next attempt would end the same way: it runs again after the alarm. Not under a cap of 1, which
        // promises that nothing is started twice.
        if (MaxDeliveryAttempts != 1
            && RabbitMqBlockedException.Behind(failure, startedAt) is { } blocked
            && TrySetAside(handling, blocked.Ended, "its handler failed on a publish the broker does not take now; it runs again"))
        {
            return;
        }

        // Back to the queue, unless the cap is reached: then it is rejected without requeue, and the broker dead-letters (or
        // drops) it. Once the message has been dead-lettered (x-death), a requeue no longer advances its attempt, so every
        // retry below the cap goes round the dead-letter cycle, which does the counting. At the cap a reject would only send it
        // round for ever: it is parked.
        var belowCap = history.Attempt < EffectiveDeliveryCap(history)
            && !(history with { EarlierRuns = history.EarlierRuns + 1 }).HasHadItsRuns(MaxDeliveryAttempts, _prefetchCount);
        if (MaxDeliveryAttempts <= 0 || (history.Deaths == 0 && belowCap))
        {
            await RetryLaterAsync(handling, failure, history, subscriberCancellationToken).ConfigureAwait(false);
        }
        else if (history.Deaths == 0 || belowCap)
        {
            if (await TryNackAsync(delivery, handling.Channel, requeue: false).ConfigureAwait(false) && !belowCap)
                ReportLastAttempt(delivery, history);
        }
        else
        {
            await ParkAtCapAsync(handling, failure, subscriberCancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Gives a failed delivery back to the queue when <see cref="RabbitMqSubscriberOptions.RedeliveryDelay"/> is over.
    /// RabbitMQ has no delayed return: a message given back is delivered again at once, and without a pause a dependency that
    /// is down for a second takes it through all its attempts, or past the delivery limit of its queue. Until then the
    /// delivery stays unacknowledged. It holds one of the prefetch count, which bounds how many can wait, and no place.
    /// </summary>
    private async Task RetryLaterAsync(Handling handling, Exception failure, RabbitMqDeliveryHistory history, CancellationToken subscriberCancellationToken)
    {
        var delivery = handling.Delivery;
        if (RedeliveryDelay > TimeSpan.Zero)
        {
            var pause = PauseAsync(delivery, RedeliveryDelay); // begun before the next one runs
            handling.PlaceFree.TrySetResult();
            await pause.ConfigureAwait(false);
            if (delivery.IsOnlyCopy)
            {
                // The queue it was to go back to has been deleted meanwhile.
                await KeepACopyOfFailedAsync(delivery, failure, history).ConfigureAwait(false);
                return;
            }

            if (DeliveryChannelGone(delivery, handling.Channel))
            {
                ReportDeliveryChannelGone(delivery);
                return;
            }
        }

        await GiveBackAsync(handling, subscriberCancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits before the next look at a delivery whose time has not come: for <paramref name="pause"/>, or until
    /// <paramref name="run"/> has ended, the one in this process that it is another wake-up of (<see cref="RunBefore"/>). It
    /// stays unacknowledged, which costs it no attempt, and the others go on meanwhile. Returns <c>false</c> when there is no
    /// next look here: that run has seen to the message, the broker has taken the delivery back, a copy has taken its place, or
    /// this subscriber stops.
    /// </summary>
    private async Task<bool> WaitForAnotherLookAsync(Handling handling, Handling? run, TimeSpan pause, CancellationToken subscriberCancellationToken)
    {
        var delivery = handling.Delivery;
        TaskCompletionSource look;
        lock (_handlings)
        {
            handling.HasWaited |= Role is RabbitMqSubscriberRole.Worker;
            look = handling.Look ??= NewLook();
            if (run is not null)
                TakeSmallerCount(run, handling);
        }

        handling.Slot?.Leave();
        if (!delivery.IsSettled)
        {
            // A stop does not end the wait for a run in this process. That still has seconds to end or to hand itself over to a
            // fresh wake-up, and this one goes with it. Given back before that, it would go on with the flow in place of the
            // fresh one, with one more run counted at every deploy. A run that outlives the stop loses it when the channel closes.
            using var over = CancellationTokenSource.CreateLinkedTokenSource(run is null ? _stopping.Token : CancellationToken.None, delivery.CancellationToken);
            var wait = run is not null ? run.Ended.Task.WaitAsync(over.Token) : Task.Delay(pause, Clock, over.Token);
            await Task.WhenAny(wait, look.Task).ConfigureAwait(false);
            over.Cancel();
        }

        if (run is { IsDone: true })
        {
            await AcknowledgeAsync(handling, "the run it is another wake-up of has seen to the message").ConfigureAwait(false);
            return false;
        }

        if (run?.Failure is { } failure)
        {
            // This delivery stands for the one under which it has failed. If that was the last attempt it ends here; otherwise
            // the next one comes after the same pause as after any failure.
            if (MaxDeliveryAttempts > 0 && run.History.Attempt >= EffectiveDeliveryCap(run.History))
            {
                await SettleFailedAsync(handling, failure, run.History, run.Delivery.ArrivedAt, subscriberCancellationToken).ConfigureAwait(false);
                return false;
            }

            await PauseAsync(delivery, RedeliveryDelay).ConfigureAwait(false);
        }

        if (!delivery.IsSettled && handling.Slot is { } slot)
        {
            using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token, IntakeClosing, delivery.CancellationToken);
            await slot.ReturnAsync(giveUp.Token).ConfigureAwait(false);
        }

        lock (_handlings)
            handling.Look = null;
        if (delivery.IsSettled)
            return false;

        if (DeliveryChannelGone(delivery, handling.Channel))
        {
            ReportDeliveryChannelGone(delivery);
            return false;
        }

        if (!IsStopping(subscriberCancellationToken))
            return true;

        if (delivery.IsOnlyCopy)
            ReportIfLost(delivery, "the host is stopping while it waits for another try");
        else
            await GiveBackAsync(handling, subscriberCancellationToken).ConfigureAwait(false);
        return false;
    }

    /// <summary>
    /// The delivery under which this process runs the flow that <paramref name="handling"/> is another wake-up of: the same
    /// message, taken before it. <c>null</c> without one. Two such wake-ups never wait for each other, because only the later
    /// one waits.
    /// </summary>
    private Handling? RunBefore(Handling handling)
    {
        lock (_handlings)
        {
            foreach (var before in _handlings)
            {
                if (ReferenceEquals(before, handling))
                    break;
                if (before.IsFlow && IsSameMessage(before.Delivery, handling.Delivery))
                    return before;
            }
        }

        return null;
    }

    /// <summary>
    /// Of two copies the smaller count holds. A run that a stop has handed back does not count, and only the copy made for that
    /// says so (<see cref="HandBackAsync"/>).
    /// </summary>
    private static void TakeSmallerCount(Handling handling, Handling copy)
    {
        var (own, other) = (handling.History, copy.History);
        handling.History = own with
        {
            EarlierRuns = Math.Min(own.EarlierRuns, other.EarlierRuns),
            EarlierDeliveries = Math.Max(0, own.EarlierDeliveries - Math.Max(0, own.Attempt - other.Attempt))
        };
    }

    private static TaskCompletionSource NewLook() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static bool IsSameMessage(RabbitMqDelivery one, RabbitMqDelivery other)
        => !string.IsNullOrEmpty(one.BasicProperties.MessageId)
            && one.BasicProperties.MessageId == other.BasicProperties.MessageId
            && one.Body.Span.SequenceEqual(other.Body.Span);

    /// <summary>
    /// Acknowledges a copy of a message that this consumer holds already. There can be more copies than one: when a second queue
    /// is bound to the same address, each goes to both; one can arrive although its publish has failed; and an acknowledgement
    /// can get lost. The earlier delivery stays. Not while that is being replaced: then this may be the copy that takes its place,
    /// and with both acknowledged the message would be gone.
    /// </summary>
    private async Task<bool> IsSecondCopyAsync(Handling handling)
    {
        lock (_handlings)
        {
            var earlier = _handlings.Find(other => (handling.History.IsCopy || other.History.IsCopy)
                && ReferenceEquals(other.Channel, handling.Channel)
                && !other.Delivery.IsSettled
                && !other.IsBeingReplaced
                && IsSameMessage(other.Delivery, handling.Delivery));
            if (earlier is null)
                return false;

            // It may come from a host that has handed the run back: then the flow can go on now. A run that goes on here has to
            // know its count as well, for the case that it is handed back itself.
            foreach (var other in _handlings)
            {
                if (IsSameMessage(other.Delivery, handling.Delivery))
                    TakeSmallerCount(other, handling);
            }

            (earlier.Look ??= NewLook()).TrySetResult(); // also when it is still at its last look, and is about to wait
        }

        await AcknowledgeAsync(handling, "another delivery of the same message is held here").ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Acknowledges a delivery that nobody needs. Should that not arrive, the broker delivers the message once more, which does
    /// no harm.
    /// </summary>
    private async Task AcknowledgeAsync(Handling handling, string why)
    {
        var delivery = handling.Delivery;
        if (!delivery.TrySettle())
            return;

        delivery.Source?.Release(delivery);
        SafeLog.Try(
            (Logger, Delivery: delivery, QueueName, Why: why),
            static state => state.Logger.LogDebug(
                "RabbitMQ delivery {DeliveryTag} (message id {MessageId}) on {Queue} is acknowledged: {Reason}.",
                state.Delivery.DeliveryTag,
                Printable(state.Delivery.BasicProperties.MessageId),
                state.QueueName,
                state.Why));
        if (!handling.Channel.IsOpen || delivery.CancellationToken.IsCancellationRequested)
            return;

        try
        {
            await handling.Channel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogDebug(
                ex,
                "Failed to ACK RabbitMQ delivery {DeliveryTag} on {Queue}; the broker redelivers it when the channel closes.",
                delivery.DeliveryTag,
                QueueName));
        }
    }

    /// <summary>This subscriber stops, or its host has begun to and it takes no new jobs.</summary>
    private bool IsStopping(CancellationToken subscriberCancellationToken)
        => _stopping.IsCancellationRequested || subscriberCancellationToken.IsCancellationRequested || IntakeClosed;

    /// <summary>Waits, and no longer once the broker has taken <paramref name="delivery"/> back or the consumer is cancelled at a stop.</summary>
    private async Task PauseAsync(RabbitMqDelivery delivery, TimeSpan pause)
    {
        using var over = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token, delivery.CancellationToken);
        await Task.Delay(pause, Clock, over.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>
    /// Returns a delivery to the queue. At a stop only when the consumer has been cancelled: until then the broker would hand
    /// it straight back to this host, which starts nothing any more, and count that as a delivery.
    /// </summary>
    private async Task GiveBackAsync(Handling handling, CancellationToken subscriberCancellationToken)
    {
        if (IsStopping(subscriberCancellationToken))
        {
            handling.PlaceFree.TrySetResult();
            await PauseAsync(handling.Delivery, Timeout.InfiniteTimeSpan).ConfigureAwait(false);
            if (handling.Delivery.CancellationToken.IsCancellationRequested)
                return; // the broker has taken it back by itself
        }

        await TryNackAsync(handling.Delivery, handling.Channel, requeue: true).ConfigureAwait(false);
    }

    /// <summary>
    /// Says that a job has failed for the last time. Nothing else does: the line about its failure looks like those before it,
    /// and without a dead-letter exchange the broker drops the message without a word. Not where a
    /// <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/> shows that the dead-letter exchange leads back and the job has
    /// attempts left there. An Error only when this package knows of no place the message goes to.
    /// </summary>
    private void ReportLastAttempt(RabbitMqDelivery delivery, RabbitMqDeliveryHistory history)
    {
        if (history.Attempt < MaxDeliveryAttempts && !string.IsNullOrWhiteSpace(TransportOptions.ParkQueue))
            return;

        SafeLog.Try(
            (Dispatcher: this, Delivery: delivery, Attempt: Math.Max(history.Attempt, history.EarlierRuns + 1)),
            static state => state.Dispatcher.Logger.Log(
                state.Dispatcher.LevelOfARejection,
                "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} failed on attempt {Attempt}, the last it has in this queue (MaxDeliveryAttempts {MaxDeliveryAttempts}). Rejected it without requeue: {Outcome}.",
                state.Delivery.DeliveryTag,
                Printable(state.Delivery.BasicProperties.MessageId),
                Printable(state.Delivery.BasicProperties.CorrelationId),
                state.Dispatcher.QueueName,
                state.Attempt,
                state.Dispatcher.MaxDeliveryAttempts,
                state.Dispatcher.OutcomeOfARejection));
    }

    private LogLevel LevelOfARejection
        => string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange) ? LogLevel.Error : LogLevel.Warning;

    private string OutcomeOfARejection
        => string.IsNullOrWhiteSpace(TransportOptions.DeadLetterExchange)
            ? "no DeadLetterExchange is configured, so the broker drops it unless a policy supplies one"
            : $"the broker dead-letters it to '{TransportOptions.DeadLetterExchange}'";

    /// <summary>
    /// Holds <paramref name="next"/> up while <see cref="RabbitMqSubscriberOptions.MaxWaitingJobs"/> flows wait, and as many
    /// more as there are places. Wake-ups that wait for a run elsewhere do not count: after a lost connection every wake-up is
    /// delivered once more, beside the run that goes on, and the queue would stand still with half as many flows as may wait.
    /// <para>
    /// That can take days, and the broker takes what is held longer than <c>consumer_timeout</c> back, with everything else this
    /// consumer holds. So before that a copy takes its place at the end of the queue, and the ones behind it follow. Nothing
    /// of it has been started, so that is right for any job; but not under a cap of 1, because a publish that seems to have
    /// failed can leave a copy too many. Returns whether it is gone that way.
    /// </para>
    /// </summary>
    private async Task<bool> HoldWhileTooManyWaitAsync(Handling next, CancellationToken subscriberCancellationToken)
    {
        // Not when the consumer is over: then it is dropped or, when its queue has been deleted, has to run here.
        var delivery = next.Delivery;
        long? triedAt = null;
        while (!delivery.CancellationToken.IsCancellationRequested
            && !delivery.IsOnlyCopy
            && !IsStopping(subscriberCancellationToken)
            && TooManyWait())
        {
            if (_waitingLimitReports.TryPass())
            {
                SafeLog.Try(() => Logger.LogWarning(
                    "The RabbitMQ worker subscriber for {Queue} starts nothing more for now: {MaxWaitingJobs} durable flows may wait beside the jobs, and more than that do. Raise {MaxWaitingJobsOption}, or add replicas.",
                    QueueName,
                    _maxWaitingJobs,
                    $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.MaxWaitingJobs)}"));
            }

            if (MaxDeliveryAttempts != 1 && HasAged(delivery) && (triedAt is not { } last || Stopwatch.GetElapsedTime(last) >= RoundLength))
            {
                triedAt = Stopwatch.GetTimestamp();
                if (await ReplaceAsync(next, next.History.Returns, deliveries: 0, _stopping.Token).ConfigureAwait(false))
                    return true;
            }

            // Nothing says when one of them goes on.
            await Task.Delay(TimeSpan.FromMilliseconds(100), _stopping.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        return false;
    }

    private bool TooManyWait()
    {
        lock (_handlings)
        {
            var waiting = 0;
            foreach (var handling in _handlings)
            {
                if (handling.Slot is { ExecutesRun: true, OnlyWaits: true })
                    waiting++;
            }

            return waiting - _maxConcurrency >= _maxWaitingJobs;
        }
    }

    /// <summary>
    /// Says so when the broker sends <paramref name="consumer"/> nothing more because everything it may hold is waiting: the
    /// prefetch count is used up, although no job runs.
    /// </summary>
    private void ReportStandstill(RabbitMqDeliveryPump? consumer)
    {
        if (consumer is null || consumer.Unsettled < _prefetchCount)
            return;

        var waiting = 0;
        var failed = 0;
        lock (_handlings)
        {
            foreach (var handling in _handlings)
            {
                if (!ReferenceEquals(handling.Delivery.Source, consumer) || handling.Delivery.IsSettled)
                    continue;
                if (handling.OnlyWaits)
                    waiting++;
                else if (handling.PlaceFree.Task.IsCompleted)
                    failed++;
                else
                    return; // it runs, and makes room when it has ended
            }
        }

        if (!_standstillReports.TryPass())
            return;

        SafeLog.Try(() => Logger.LogWarning(
            "The RabbitMQ {Role} subscriber for {Queue} receives nothing more for now: all {PrefetchCount} deliveries it may hold at once are waiting, {Failed} for their next attempt after RedeliveryDelay and {Waiting} for an answer, a timer or a run elsewhere. {Advice}",
            Role,
            QueueName,
            _prefetchCount,
            failed,
            waiting,
            failed > waiting
                ? "See the failures logged before this: something they depend on may be away."
                : $"Raise {(Role is RabbitMqSubscriberRole.Worker ? nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber) : nameof(RabbitMqAsyncResponseOptions.ResponseSubscriber))}.{nameof(RabbitMqSubscriberOptions.PrefetchCount)}, or add replicas."));
    }

    /// <summary>
    /// A worker subscriber looks after the flows that wait for as long as the attempt that consumes on
    /// <paramref name="channel"/> lasts (<see cref="LookAfterFlowsAsync"/>).
    /// </summary>
    public override IDisposable AttachChannel(IRabbitMqChannel channel)
    {
        if (Role is not RabbitMqSubscriberRole.Worker)
            return base.AttachChannel(channel);

        var attempt = new AttemptLifetime();
        _ = LookAfterFlowsAsync(channel, attempt.Ended);
        return attempt;
    }

    private sealed class AttemptLifetime : IDisposable
    {
        private readonly CancellationTokenSource _ended = new();

        public CancellationToken Ended => _ended.Token;

        public void Dispose() => _ended.Cancel(); // without a timer it holds nothing to release
    }

    /// <summary>
    /// RabbitMQ cannot extend its hold on a delivery. Once one is older than <c>consumer_timeout</c> the broker takes it back,
    /// and with it everything else its consumer holds: jobs that run are started a second time elsewhere. A durable flow may
    /// take days, so its wake-up is replaced in time: a copy goes to the end of the queue, and this delivery is
    /// acknowledged. Whoever gets the copy finds the run alive and keeps it until the run has ended or its process has died
    /// (<see cref="WaitForAnotherLookAsync"/>). A plain job that runs is never replaced: the copy would run beside it.
    /// <para>
    /// The first round comes before the new consumer's first delivery. It marks the flows that still wait, so that a second
    /// delivery of their wake-ups is told from a job; and it replaces the wake-ups whose queue has been deleted, which exist
    /// nowhere else.
    /// </para>
    /// </summary>
    private async Task LookAfterFlowsAsync(IRabbitMqChannel channel, CancellationToken attemptEnded)
    {
        using var timer = new PeriodicTimer(RoundLength, Clock);
        try
        {
            do
            {
                RabbitMqDeliveryPump? consumer = null;
                var aging = new List<Handling>();
                lock (_handlings)
                {
                    foreach (var handling in _handlings)
                    {
                        handling.HasWaited |= handling.OnlyWaits;
                        if (ReferenceEquals(handling.Channel, channel))
                            consumer = handling.Delivery.Source;
                        if (IsToBeReplaced(handling, channel))
                            aging.Add(handling);
                    }
                }

                ReportStandstill(consumer);
                foreach (var handling in aging)
                {
                    var runs = handling.ExecutesRun ? 1 : 0; // one that only waits for a run can do so for days
                    await ReplaceAsync(handling, runs, runs, attemptEnded).ConfigureAwait(false);
                }
            }
            while (await timer.WaitForNextTickAsync(attemptEnded).ConfigureAwait(false));
        }
        catch (OperationCanceledException)
        {
            // The attempt is over.
        }
    }

    /// <summary>
    /// How often it is looked whether something has aged: often enough for another try when a message could not be replaced at
    /// three quarters of the timeout.
    /// </summary>
    private TimeSpan RoundLength
    {
        get
        {
            var length = (TransportOptions.BrokerConsumerTimeout ?? TimeSpan.FromMinutes(30)) / 10;
            return length < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : length > TimeSpan.FromHours(1) ? TimeSpan.FromHours(1) : length;
        }
    }

    /// <summary>The broker takes <paramref name="delivery"/> back soon.</summary>
    private bool HasAged(RabbitMqDelivery delivery)
        => TransportOptions.BrokerConsumerTimeout is { } consumerTimeout && Stopwatch.GetElapsedTime(delivery.ArrivedAt) >= consumerTimeout * 0.75;

    /// <summary>Not under a cap of 1: a copy would start the flow a second time when its process dies, which that cap forbids.</summary>
    private bool IsToBeReplaced(Handling handling, IRabbitMqChannel channel)
        => handling.IsFlow
            && !handling.Delivery.IsSettled
            && MaxDeliveryAttempts != 1
            && (handling.Delivery.IsOnlyCopy
                || (ReferenceEquals(handling.Channel, channel)
                    && !DeliveryChannelGone(handling.Delivery, channel)
                    && HasAged(handling.Delivery)));

    /// <summary>
    /// Publishes the message of <paramref name="handling"/> once more, at the end of the queue, and acknowledges the delivery
    /// when the broker has confirmed that. Returns whether the copy has taken its place.
    /// </summary>
    /// <param name="handling">The delivery.</param>
    /// <param name="runs">
    /// What is held against the copy before it runs, on top of what was held against this delivery: the run that goes on, or
    /// the returns of a message that has not been started.
    /// </param>
    /// <param name="deliveries">
    /// How many deliveries the copy has behind it on top of those that were counted for this one: the run that goes on.
    /// </param>
    /// <param name="giveUp">Ends the attempt.</param>
    private async Task<bool> ReplaceAsync(Handling handling, long runs, long deliveries, CancellationToken giveUp)
    {
        var delivery = handling.Delivery;
        lock (_handlings)
        {
            if (delivery.IsSettled || handling.IsBeingReplaced)
                return false;

            handling.IsBeingReplaced = true;
        }

        try
        {
            await PublishCopyAsync(handling, runs, deliveries, giveUp).ConfigureAwait(false);

            // Settled by its own handler meanwhile: then the copy is one too many, and finds things as they are.
            if (delivery.IsSettled)
                return false;

            await AcknowledgeAsync(handling, "it has been held for long, or came back often, and a copy at the end of the queue has taken its place").ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (!giveUp.IsCancellationRequested && !_stopping.IsCancellationRequested && _failedReplacementReports.TryPass())
            {
                SafeLog.Try(() => Logger.LogWarning(
                    ex,
                    "RabbitMQ delivery {DeliveryTag} (message id {MessageId}) on {Queue} belongs to a durable flow that takes long, or waits behind too many of them, and could not be replaced by a copy. Past consumer_timeout the broker takes it back, with everything else this subscriber holds. Look for a memory or disk alarm of the broker, and check that the user may write to exchange '{Exchange}'.",
                    delivery.DeliveryTag,
                    Printable(delivery.BasicProperties.MessageId),
                    QueueName,
                    TransportOptions.WorkerExchange));
            }

            return false;
        }
        finally
        {
            lock (_handlings)
                handling.IsBeingReplaced = false;
        }

        lock (_handlings)
            handling.Look?.TrySetResult();
        return true;
    }

    /// <summary>
    /// See <see cref="ReturnsToLeaveBehind"/>. The copy counts as one more run, whatever it waits for: a flow that kills its
    /// process each time waits as well, for the lease of its last run, and has to come to its limit in the end. What stays
    /// behind is held against it no longer before it runs. A flow that fails is still judged by all its deliveries: they may
    /// have been failures of its own.
    /// </summary>
    private void LeaveTheCountBehind(Handling handling)
    {
        lock (_handlings)
            handling.HasWaited = true;
        var leaving = ReplaceAsync(handling, runs: 1, deliveries: 1, handling.Delivery.CancellationToken);
        lock (_handlings)
            _leavingCounts = _leavingCounts.IsCompleted ? leaving : Task.WhenAll(_leavingCounts, leaving);
    }

    private Task PublishCopyAsync(Handling handling, long runs, long deliveries, CancellationToken cancellationToken)
        => Copies.PublishAsync(
            TransportOptions.WorkerExchange,
            TransportOptions.WorkerRoutingKey,
            BuildCopyProperties(handling.Delivery, handling.History.EarlierRuns + runs, handling.History.DeliveriesForACopy + deliveries),
            handling.Delivery.Body,
            RabbitMqPublishKind.CopyOfADelivery,
            cancellationToken);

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
        Handling handling,
        RabbitMqDeliveryHistory history,
        CancellationToken subscriberCancellationToken)
    {
        var delivery = handling.Delivery;
        var exceeded = new InvalidOperationException($"RabbitMQ delivery exceeded {MaxDeliveryAttempts} delivery attempts before its handler ran.");
        if (delivery.IsOnlyCopy)
        {
            await KeepACopyAsync(delivery, exceeded, "its delivery attempts are used up", endsTheCycle: history.Deaths > 0).ConfigureAwait(false);
            return;
        }

        // The runs of a flow are its own; only returns can be another job's fault.
        var forItsRuns = history.HasHadItsRuns(MaxDeliveryAttempts, _prefetchCount);
        bool settled;
        if (history.Deaths > 0)
        {
            settled = await ParkAtCapAsync(handling, exceeded, subscriberCancellationToken).ConfigureAwait(false);
        }
        else
        {
            settled = await TryNackAsync(delivery, handling.Channel, requeue: false).ConfigureAwait(false);

            // Logged here because nothing else will: without a dead-letter exchange the reject above is a silent drop. A
            // broker policy may still supply one, so it is an Error only when this package knows of none. After the reject,
            // and guarded: a throwing logging provider must not leave the delivery unsettled.
            if (settled && forItsRuns)
            {
                SafeLog.Try(
                    (Dispatcher: this, Delivery: delivery, history.EarlierRuns),
                    static state => state.Dispatcher.Logger.Log(
                        state.Dispatcher.LevelOfARejection,
                        "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} is past MaxDeliveryAttempts {MaxDeliveryAttempts} before its handler ran: {EarlierRuns} attempts took so long that a copy had to take the place of the message, or were cut off. As a rule it wakes up a durable flow; if that has not ended, ResumeAsync wakes it up again. Rejected it without requeue — {Outcome}.",
                        state.Delivery.DeliveryTag,
                        Printable(state.Delivery.BasicProperties.MessageId),
                        Printable(state.Delivery.BasicProperties.CorrelationId),
                        state.Dispatcher.QueueName,
                        state.Dispatcher.MaxDeliveryAttempts,
                        state.EarlierRuns,
                        state.Dispatcher.OutcomeOfARejection));
            }
            else if (settled)
            {
                SafeLog.Try(
                    (Dispatcher: this, Delivery: delivery, history.PriorAttempts),
                    static state => state.Dispatcher.Logger.Log(
                        state.Dispatcher.LevelOfARejection,
                        "RabbitMQ delivery {DeliveryTag} (message id {MessageId}, correlation id {CorrelationId}) on {Queue} is on attempt {Attempt}, past MaxDeliveryAttempts {MaxDeliveryAttempts}, before its handler ran: its last delivery ended without being settled (a killed process, consumer_timeout, a lost connection or a host stop). Rejected it without requeue — {Outcome}.",
                        state.Delivery.DeliveryTag,
                        Printable(state.Delivery.BasicProperties.MessageId),
                        Printable(state.Delivery.BasicProperties.CorrelationId),
                        state.Dispatcher.QueueName,
                        state.PriorAttempts + 1,
                        state.Dispatcher.MaxDeliveryAttempts,
                        state.Dispatcher.OutcomeOfARejection));
            }
        }

        // Not after a park that failed: that delivery itself comes back, and must not pass for one behind itself.
        if (settled && !forItsRuns)
            _refused = new Refused(handling.Channel, delivery.DeliveryTag, history.PriorAttempts);
    }

    /// <summary>
    /// Leaves the delivery to the end of an alarm, <paramref name="until"/>: unacknowledged, which costs it no
    /// attempt, while the consumer goes on with the others as far as its prefetch count reaches. Returns
    /// <c>false</c> when it cannot wait here (<see cref="RabbitMqDeliveryPump.TrySetAside"/>).
    /// </summary>
    private bool TrySetAside(Handling handling, Task until, string what)
    {
        var delivery = handling.Delivery;
        if (delivery.Source?.TrySetAside(delivery, until) != true)
            return false;

        handling.IsSetAside = true;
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

    /// <summary>The same for a job that has failed: there is no queue to requeue it into or to dead-letter it from, and the broker drops a NACKed one without a word.</summary>
    private Task KeepACopyOfFailedAsync(RabbitMqDelivery delivery, Exception failure, RabbitMqDeliveryHistory history)
    {
        var atCap = MaxDeliveryAttempts > 0 && history.Attempt >= EffectiveDeliveryCap(history);
        return KeepACopyAsync(delivery, failure, "its handler failed", endsTheCycle: atCap && history.Deaths > 0);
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
        Handling handling,
        Exception exception,
        CancellationToken subscriberCancellationToken)
    {
        var (delivery, channel) = (handling.Delivery, handling.Channel);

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
                    if (TrySetAside(handling, blocked.Sent ?? blocked.Ended, "it is to be parked, and the broker takes no copy now"))
                        return true;
                }

                // Hand the delivery back explicitly: AMQP never redelivers an un-ACKed delivery
                // while its channel stays open. Left unsettled, each failed park would hold one
                // prefetch credit for good, and after PrefetchCount of them the consumer would
                // receive nothing at all. The pause keeps the loop of requeue, redelivery and failed
                // park off broker rate; the delivery keeps its place meanwhile, so with a
                // MaxConcurrency of 1 the others wait with it.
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

        if (!delivery.TrySettle())
            return true;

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

        if (!delivery.TrySettle())
            return false;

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
        IRabbitMqCopyPublisher? copies = null,
        TimeProvider? clock = null)
        : base(handler, transportOptions, subscriberOptions, logger, queue, role, hostLifetime, copies, clock)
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

        // Guarded: the workers are already running, and a throw here would orphan them.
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
        ReportStream(delivery);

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
    /// Publishes an already-ACKed failed delivery to the configured dead-letter exchange. The broker cannot do that any
    /// more: the ACK at enqueue rules out a reject without requeue, and without this copy a job that fails for good
    /// would leave one log line behind. Best-effort: when it fails, the loss stays observable through the log and
    /// OnBackgroundFailure. Routed as the broker would route it: with the original routing key, unless
    /// DeadLetterRoutingKey overrides it (the rule by which the topology binds the dead-letter queue).
    /// <para>
    /// A <paramref name="handlerFailure"/> whose delivery already carries this queue's own dead-letter marker came back
    /// through the dead-letter exchange: an operator's TTL-retry queue bound to it republishes into the live exchange.
    /// Another copy there would run a job that fails for good once per TTL for ever, side effects included, because
    /// this path has no redeliveries to count. So it is parked instead, in
    /// <see cref="RabbitMqAsyncResponseOptions.ParkQueue"/> or
    /// <see cref="RabbitMqAsyncResponseOptions.DeadLetterQueue"/> through the default exchange, and dropped with an
    /// error when neither is set. A host-stop hand-back or a drain lapse is not a failure of the job and always goes to
    /// the dead-letter exchange: dropped or parked, the flow's only wake-up would be lost, while its cycle ends by
    /// itself at the first host that goes on running.
    /// </para>
    /// The broker has forgotten the job, so the copy is all that is left of it: while the host runs it is tried again
    /// for as long as the broker is away, within <see cref="RabbitMqAsyncResponseOptions.PublishTimeout"/>. In the
    /// drain it gets one try of at most <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/>, and none once
    /// another copy has spent that time in vain: the jobs still queued need it, and so do the reports that then are the
    /// only record. <paramref name="cancellationToken"/> bounds it further (the shutdown reserve).
    /// <paramref name="reasonCode"/> leads the copy's reason header. Returns whether a copy was written (dead-lettered
    /// or parked); every other outcome is logged here, apart from "no dead-letter exchange configured", which the
    /// caller reports in its own words.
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

        // Best-effort: the delivery is ACKed either way. The copy is built inside the try as well,
        // because that reads user code, the handler exception's Message. A throw out of here would
        // end the worker loop, and the already-ACKed deliveries queued behind this one would never
        // be run, copied or reported.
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

        // Guarded, and outside the publish's try: a throwing logging provider must not read as a
        // failed publish, or the caller reports a copy that exists as lost.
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
    /// Cancelled when the attempt that attached <paramref name="channel"/> ends, and already
    /// cancelled for a channel that is not the attached one. Every attempt attaches its channel
    /// before it consumes, so a delivery whose channel is not attached arrived on an attempt that has
    /// already unwound: the unhandled tail of a dead channel, which the broker has requeued. With a
    /// token that never fires, its park would outlive the channel, and the job would land in the
    /// queue later and run beside the redelivery.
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

        // Every log on this path is guarded: a throwing logging provider would leave the queue
        // uncompleted (the workers would never end) and throw out of the stop before the channel
        // close.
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
        // dispatcher, so it is split rather than exceeded: most of it lets queued and running
        // handlers finish, and a quarter is RESERVED for routing what is still queued once it
        // lapses. That routing cannot be left to the worker loop, whose lapse branch runs only when
        // a busy worker comes free. With every worker inside a long handler, none does before this
        // method returns, and every already-ACKed delivery still queued would be lost with no
        // dead-letter copy, no OnBackgroundFailure and no log line of its own.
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
    /// and each callback gets only what the reserve has left. The callbacks are user code: awaited
    /// one by one ahead of the copies, a slow one (a write to a database that is down) would hold
    /// the stop past <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/>, with the
    /// entries behind it neither dead-lettered nor counted. Whatever the reserve cannot cover is
    /// counted in one error; workers that free up later keep routing it through their own lapse
    /// branch.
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
    /// Runs the handler, and runs it again when nothing was wrong with the message: when it failed only because the broker
    /// took no publishes, once the alarm is over; and when its time has not come
    /// (<see cref="RabbitMqMessageDispatcher.PauseBeforeAnotherLook"/>), after a pause. The broker has forgotten the message, so
    /// nobody else can give it another attempt. Its worker waits meanwhile, and when all of them do, so does the queue. A stop
    /// ends the wait: the failure then counts.
    /// </summary>
    private async Task ExecuteUntilItCountsAsync(RabbitMqDelivery delivery)
    {
        while (true)
        {
            var startedAt = Stopwatch.GetTimestamp();
            try
            {
                await ExecuteHandlerAsync(delivery, _drainCancellation.Token).ConfigureAwait(false);
                NoteHandled(delivery);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !_stopping.IsCancellationRequested)
            {
                Task worthAnotherTry;
                if (RabbitMqBlockedException.Behind(ex, startedAt) is { } blocked)
                {
                    SafeLog.Try(() => Logger.LogWarning(
                        ex,
                        "RabbitMQ background handler for already-ACKed delivery {DeliveryTag} on {Queue} failed on a publish the broker does not take because of a memory or disk alarm. It runs again after the alarm.",
                        delivery.DeliveryTag,
                        _queueName));
                    worthAnotherTry = blocked.Ended;
                }
                else if (PauseBeforeAnotherLook(ex, delivery) is { } pause)
                {
                    worthAnotherTry = Task.Delay(pause, Clock, _stopping.Token);
                }
                else
                {
                    throw;
                }

                await worthAnotherTry.WaitAsync(_stopping.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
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

            // Once the drain budget has lapsed, STOP executing. The token below cannot stop the
            // real handler: it is `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes
            // no CancellationToken. Past the budget the loop would go on starting jobs that the end
            // of the process cuts off, and every entry still queued by then would vanish with no
            // record (it was ACKed at enqueue, so the broker never redelivers it).
            if (_drainCancellation.IsCancellationRequested)
            {
                var lapsed = await BuryLapsedAsync(delivery, CancellationToken.None).ConfigureAwait(false);
                await NotifyBackgroundFailureAsync(delivery, lapsed, _queueName, _role).ConfigureAwait(false);
                continue;
            }

            Interlocked.Increment(ref _runningCount);

            // Settlement lives in helpers that log through SafeLog: a throwing logging provider in
            // these arms would skip the dead-letter copy and end this loop, with every
            // already-ACKed delivery queued behind it stranded.
            try
            {
                await ExecuteUntilItCountsAsync(delivery).ConfigureAwait(false);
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
