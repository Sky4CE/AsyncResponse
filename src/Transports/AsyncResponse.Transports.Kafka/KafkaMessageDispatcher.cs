using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Threading.Channels;

namespace AsyncResponse.Transports.Kafka;

internal enum KafkaSubscriberRole
{
    Worker,
    ResponseIngress
}

/// <summary>
/// A consumed message as its handler gets it. <see cref="EndsAtUtc"/> is when Kafka deletes the record at the earliest, handled
/// or not; <c>null</c> where that is not known.
/// </summary>
internal sealed record KafkaDelivery(
    string Topic,
    int Partition,
    long Offset,
    string Payload,
    string? CorrelationId,
    IReadOnlyList<KafkaTransportHeader> Headers,
    string? Key = null,
    DateTime? EndsAtUtc = null);

/// <summary>
/// A malformed message's dead-letter publish failed for good under early ACK, so it is neither
/// buried nor committable. Thrown out of the poll loop ON PURPOSE: Kafka commits a partition
/// <em>position</em>, not per-record acknowledgements, so merely leaving this message's offset
/// unstored protects nothing — the next message of the partition stores a higher offset, the
/// auto-committer commits past the failed one, and a restart skips it with no dead-letter copy
/// anywhere. Faulting the subscriber instead stops it at the unresolved message: the consumer
/// closes without ever storing past it, the supervisor rebuilds it after its backoff, and the
/// message is re-consumed and its burial retried until the dead-letter topic is back. That is a
/// loud, bounded-rate loop (every restart logs this failure) — the at-least-once outcome — rather
/// than a silent loss, and it costs no running work: the early-ACK queue outlives the consumer.
/// The ack-after-handler dispatcher does not fault for a failed burial. Its running handlers are
/// bound to the consumer, so it stalls the one partition instead (see
/// <see cref="AwaitingKafkaMessageDispatcher"/>).
/// </summary>
internal sealed class KafkaDeadLetterPublishFailedException(string topic, int partition, long offset, Exception innerException)
    : Exception(
        $"Kafka message {topic}[{partition}]@{offset} could not be dead-lettered. " +
        "Its offset is left unstored and the subscriber is restarted so no later settlement on the partition commits past it; " +
        $"{StallRemedy(innerException)} to let the partition advance.",
        innerException)
{
    public string Topic { get; } = topic;
    public int Partition { get; } = partition;
    public long Offset { get; } = offset;

    /// <summary>What lets a partition stalled on a failed burial advance again, for the error text.</summary>
    internal static string StallRemedy(Exception deadLetterException)
        => deadLetterException switch
        {
            KafkaDeadLetterTooLargeException => $"raise the producer's message.max.bytes through {nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer)} (the dead-letter copy cannot fit it)",
            KafkaDeadLetterUnconfirmedException => "make the dead-letter topic answer within the bound (this copy is only unconfirmed: librdkafka may still deliver it)",
            _ => "fix the dead-letter topic"
        };
}

/// <summary>
/// The dead-letter copy of a worker job cannot fit the producer's <c>message.max.bytes</c> even with its exception
/// headers emptied: the job was published by a process whose limit is larger. Raised before the produce,
/// which librdkafka would reject (<c>MsgSizeTooLarge</c>) on every attempt, so the error names the
/// size and the remedy instead of blaming the dead-letter topic.
/// </summary>
internal sealed class KafkaDeadLetterTooLargeException(string topic, int partition, long offset, long requiredBytes, int messageMaxBytes)
    : Exception(
        $"The dead-letter copy of Kafka message {topic}[{partition}]@{offset} needs at least {requiredBytes} bytes, over the producer's " +
        $"message.max.bytes ({messageMaxBytes}): the record leaves no room for the burial headers. Raise MessageMaxBytes through " +
        $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer)} (and the dead-letter " +
        "topic's max.message.bytes on the broker, when that is lower) so it can be buried.")
{
    public long RequiredBytes { get; } = requiredBytes;
    public int MessageMaxBytes { get; } = messageMaxBytes;
}

/// <summary>
/// A dead-letter produce was still awaiting librdkafka's delivery report when its bound lapsed.
/// librdkafka keeps the record queued (and retried) until <c>message.timeout.ms</c>, so the copy may
/// still land: the burial is neither confirmed nor known to have failed. Its real outcome is
/// logged once librdkafka reports it, and <see cref="Produce"/> ends with it.
/// </summary>
internal sealed class KafkaDeadLetterUnconfirmedException(string topic, int partition, long offset, string deadLetterTopic, Task produce, Exception innerException)
    : Exception(
        $"The dead-letter copy of Kafka message {topic}[{partition}]@{offset} was not confirmed within its bound: librdkafka may still deliver it " +
        $"to '{deadLetterTopic}' (it keeps the record queued until message.timeout.ms), and its outcome is logged once known.",
        innerException)
{
    public string DeadLetterTopic { get; } = deadLetterTopic;

    /// <summary>The produce that nobody waits for at the moment. A second copy written before it has ended would land beside it.</summary>
    public Task Produce { get; } = produce;
}

/// <summary>
/// Turns consumed Kafka messages into AsyncResponse handler invocations under one of the two ACK
/// modes. Kafka offsets cannot NACK a single message, so failed handlers are retried in-process
/// with bounded backoff; a message that exhausts its attempts is produced to the dead-letter topic
/// and its offset stored so the partition keeps moving.
/// </summary>
internal abstract class KafkaMessageDispatcher : IAsyncDisposable
{
    private readonly Func<KafkaDelivery, CancellationToken, Task> _handler;
    private readonly KafkaSubscriberOptions _subscriberOptions;

    /// <summary>
    /// The consumer settlements store offsets on. Fixed for a per-attempt dispatcher; a dispatcher
    /// that outlives attempts (the queued one) is re-pointed at each attempt's consumer by
    /// <see cref="AttachConsumer"/> — only ever from the poll thread's side of the loop.
    /// </summary>
    private volatile IKafkaConsumerClient? _consumer;
    private readonly IKafkaProducerClient _producer;
    private readonly KafkaMessageLimit _messageLimit;
    private readonly KafkaTransportTopicSchema _topics;
    private readonly string _topic;
    private readonly string _consumerGroup;
    private readonly KafkaSubscriberRole _role;
    private readonly WorkerIntakeGate? _intakeGate;

    /// <summary>
    /// Creates the subscriber's topics, the dead-letter topic among them; null when that is not this
    /// package's job (<see cref="KafkaAsyncResponseTransportOptions.CreateTopics"/>).
    /// </summary>
    private readonly Func<CancellationToken, Task>? _createTopics;
    private readonly object _creationGate = new();
    private Task? _creation;

    private readonly ChannelRefusals _refusals;

    /// <summary>One skipped copy an hour is worth a warning (<see cref="SkipsForAnotherGroup"/>).</summary>
    private readonly Throttle _skippedCopies = new(TimeSpan.FromHours(1));

    // A deploy can leave hundreds of them.
    private readonly Throttle _unreadableResponses = new(TimeSpan.FromMinutes(1));

    /// <summary>Whether the subscriber's own stop has begun (<see cref="BeginStop"/>).</summary>
    private volatile bool _stopping;

    /// <summary>
    /// The <c>max.poll.interval.ms</c> the consumer actually runs with (after
    /// <see cref="KafkaAsyncResponseTransportOptions.ConfigureConsumer"/>), which bounds every
    /// dead-letter produce.
    /// </summary>
    private readonly TimeSpan _maxPollInterval;

    /// <summary>Runs the KafkaMessageDispatcher operation.</summary>
    protected KafkaMessageDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        IKafkaConsumerClient? consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions transportOptions,
        KafkaSubscriberOptions subscriberOptions,
        ILogger logger,
        string topic,
        string consumerGroup,
        KafkaSubscriberRole role,
        WorkerIntakeGate? intakeGate,
        Func<CancellationToken, Task>? createTopics = null,
        TimeProvider? clock = null,
        ChannelRefusals? refusals = null)
    {
        _handler = handler;
        _consumer = consumer;
        _producer = producer;
        TransportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        _messageLimit = new KafkaMessageLimit(transportOptions);
        _topics = new KafkaTransportTopicSchema(transportOptions);
        Logger = logger;
        _topic = topic;
        _consumerGroup = consumerGroup;
        _role = role;
        _intakeGate = intakeGate;
        _createTopics = createTopics;
        Clock = clock ?? TimeProvider.System;
        _refusals = refusals ?? new ChannelRefusals(Clock);
        _maxPollInterval = KafkaConsumerClientFactory.ResolveMaxPollInterval(transportOptions, role, subscriberOptions);
    }

    protected KafkaAsyncResponseTransportOptions TransportOptions { get; }
    protected ILogger Logger { get; }
    protected IKafkaConsumerClient Consumer
        => _consumer ?? throw new InvalidOperationException("No Kafka consumer is attached to this dispatcher.");

    protected int MaxDeliveryAttempts => _subscriberOptions.MaxDeliveryAttempts;
    protected bool HasBackgroundFailureCallback => _subscriberOptions.OnBackgroundFailure is not null;

    /// <summary>The longest the poll thread may stay away from the consumer, as the brokers see it.</summary>
    protected TimeSpan MaxPollInterval => _maxPollInterval;

    /// <summary>The clock of the bounded waits (a test seam).</summary>
    protected TimeProvider Clock { get; }

    protected bool IsWorker => _role is KafkaSubscriberRole.Worker;

    /// <summary>How many durable flows only wait here at the moment, each with its message in hand.</summary>
    public virtual int WaitingFlows => 0;

    /// <summary>
    /// Trips once the time for the subscriber's stop is over: the host's shutdown budget is spent, or the
    /// rest of it belongs to the worker subscriber's drain, or the subscriber is being disposed.
    /// </summary>
    protected CancellationToken HostGaveUp { get; private set; }

    /// <summary>
    /// True once nothing new is taken: host stop has begun for a WORKER subscriber (see
    /// <see cref="WorkerIntakeGate"/>), or the subscriber's own stop has, in either role. The poll loop
    /// then pauses the assignment and leaves a message it still consumes unsettled, and nothing
    /// received but not yet started is started.
    /// </summary>
    public bool IntakeClosed => _stopping || _intakeGate?.IsClosed == true;

    /// <summary>Trips when host stop begins, on a worker subscriber (see <see cref="WorkerIntakeGate"/>); never on another one.</summary>
    protected CancellationToken HostStopping => _intakeGate?.HostStopping ?? CancellationToken.None;

    /// <summary>
    /// The subscriber's own stop has begun: nothing new is taken any more, and the poll loop goes on only
    /// until <see cref="CanLeaveGroup"/>. Poll thread; every call after the first does nothing.
    /// </summary>
    public virtual void BeginStop(CancellationToken hostGaveUp)
    {
        if (_stopping)
            return;

        HostGaveUp = hostGaveUp;
        _stopping = true;
    }

    /// <summary>
    /// Points the dispatcher at the consumer of the subscriber attempt that is about to poll;
    /// disposing the returned handle detaches it when that attempt ends. Only a dispatcher that
    /// outlives attempts (the ACK-after-enqueue one: created once per hosted subscriber, drained
    /// only at host stop) is created without a consumer.
    /// </summary>
    public IDisposable AttachConsumer(IKafkaConsumerClient consumer)
    {
        _consumer = consumer;
        return new ConsumerAttachment(this, consumer);
    }

    private sealed class ConsumerAttachment(KafkaMessageDispatcher owner, IKafkaConsumerClient consumer) : IDisposable
    {
        public void Dispose()
        {
            owner.OnConsumerDetached();
            Interlocked.CompareExchange(ref owner._consumer, null, consumer);
        }
    }

    /// <summary>The attempt that polled the attached consumer has ended; the poll loop is over.</summary>
    protected virtual void OnConsumerDetached()
    {
    }

    /// <summary>Creates the configured dispatcher.</summary>
    public static KafkaMessageDispatcher Create(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        IKafkaConsumerClient? consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions transportOptions,
        KafkaSubscriberOptions subscriberOptions,
        ILogger logger,
        string topic,
        string consumerGroup,
        KafkaSubscriberRole role,
        WorkerIntakeGate? intakeGate = null,
        Func<CancellationToken, Task>? createTopics = null,
        TimeProvider? clock = null,
        ReleasedKafkaHandlers? released = null,
        ChannelRefusals? refusals = null)
    {
        ValidateOptions(transportOptions, subscriberOptions, role);

        if (subscriberOptions.AckMode is KafkaAckMode.AckAfterEnqueue)
        {
            return new QueuedKafkaMessageDispatcher(
                handler,
                consumer,
                producer,
                transportOptions,
                subscriberOptions,
                logger,
                topic,
                consumerGroup,
                role,
                intakeGate,
                createTopics,
                clock,
                refusals);
        }

        return new AwaitingKafkaMessageDispatcher(
            handler,
            // Per attempt: its detached handlers are bound to the consumer they were consumed on.
            consumer ?? throw new ArgumentNullException(nameof(consumer), "The ack-after-handler dispatcher needs its attempt's consumer."),
            producer,
            transportOptions,
            subscriberOptions,
            logger,
            topic,
            consumerGroup,
            role,
            intakeGate,
            createTopics,
            clock,
            released,
            refusals);
    }

    /// <summary>Validates the supplied options.</summary>
    public static void ValidateOptions(
        KafkaAsyncResponseTransportOptions transportOptions,
        KafkaSubscriberOptions subscriberOptions,
        KafkaSubscriberRole role)
    {
        KafkaTransportOptionsValidator.ValidateCommon(transportOptions);

        var optionPath = role is KafkaSubscriberRole.Worker
            ? $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.WorkerSubscriber)}"
            : $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ResponseSubscriber)}";

        // PollTimeout and BackpressurePollDelay both go to Consume(TimeSpan), which librdkafka
        // takes as 32-bit milliseconds; the handler-retry delays arm in-process Task.Delay timers.
        KafkaTransportOptionsValidator.EnsureIntMilliseconds(subscriberOptions.PollTimeout, optionPath, nameof(KafkaSubscriberOptions.PollTimeout));
        KafkaTransportOptionsValidator.EnsureIntMilliseconds(subscriberOptions.BackpressurePollDelay, optionPath, nameof(KafkaSubscriberOptions.BackpressurePollDelay));
        if (subscriberOptions.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(KafkaSubscriberOptions.MaxDeliveryAttempts)} cannot be negative.");
        AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.HandlerRetryBaseDelay, optionPath, nameof(KafkaSubscriberOptions.HandlerRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.HandlerRetryMaxDelay, optionPath, nameof(KafkaSubscriberOptions.HandlerRetryMaxDelay));
        if (subscriberOptions.HandlerRetryBaseDelay > subscriberOptions.HandlerRetryMaxDelay)
        {
            throw new InvalidOperationException(
                $"{optionPath}.{nameof(KafkaSubscriberOptions.HandlerRetryBaseDelay)} cannot exceed " +
                $"{optionPath}.{nameof(KafkaSubscriberOptions.HandlerRetryMaxDelay)}.");
        }

        KafkaTransportOptionsValidator.EnsureMaxPollInterval(subscriberOptions.MaxPollInterval, optionPath, nameof(KafkaSubscriberOptions.MaxPollInterval));
        AsyncResponseChannelOptions.EnsureTimerBackedAllowZero(subscriberOptions.DetachHandlerAfter, optionPath, nameof(KafkaSubscriberOptions.DetachHandlerAfter));
        AsyncResponseChannelOptions.EnsureTimerBackedAllowZero(subscriberOptions.FaultDrainTimeout, optionPath, nameof(KafkaSubscriberOptions.FaultDrainTimeout));

        switch (subscriberOptions.AckMode)
        {
            case KafkaAckMode.AckAfterHandlerCompletes:
                // The poll thread's longest gap in this mode is one inline handler wait plus one
                // poll; a gap reaching max.poll.interval.ms gets the consumer evicted from its
                // group and its partitions redelivered elsewhere. Half the interval is the margin.
                // Handler execution time and the in-process retry ladder do not count: past
                // DetachHandlerAfter the handler runs detached while the poll thread keeps polling.
                // Judged against the interval the consumer actually runs with: ConfigureConsumer
                // may override max.poll.interval.ms after MaxPollInterval set it.
                var maxPollInterval = KafkaConsumerClientFactory.ResolveMaxPollInterval(transportOptions, role, subscriberOptions);
                var pollGapMs = subscriberOptions.DetachHandlerAfter.TotalMilliseconds + subscriberOptions.PollTimeout.TotalMilliseconds;
                if (pollGapMs * 2 > maxPollInterval.TotalMilliseconds)
                {
                    var interval = maxPollInterval != subscriberOptions.MaxPollInterval
                        ? $"the max.poll.interval.ms {nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer)} sets"
                        : nameof(KafkaSubscriberOptions.MaxPollInterval);
                    throw new InvalidOperationException(
                        $"{optionPath}: {nameof(KafkaSubscriberOptions.DetachHandlerAfter)} ({subscriberOptions.DetachHandlerAfter}) plus " +
                        $"{nameof(KafkaSubscriberOptions.PollTimeout)} ({subscriberOptions.PollTimeout}) must fit within half of " +
                        $"{interval} ({maxPollInterval}) — that sum is the poll thread's " +
                        "longest gap, and a gap reaching max.poll.interval.ms gets the consumer evicted from its group. Lower " +
                        $"{nameof(KafkaSubscriberOptions.DetachHandlerAfter)} or raise {interval}.");
                }

                return;

            case KafkaAckMode.AckAfterEnqueue:
                if (subscriberOptions.BackgroundWorkerCount <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(KafkaSubscriberOptions.BackgroundWorkerCount)} must be explicitly configured " +
                        $"when {nameof(KafkaSubscriberOptions.AckMode)} is {nameof(KafkaAckMode.AckAfterEnqueue)}.");
                }

                if (subscriberOptions.BackgroundQueueCapacity <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(KafkaSubscriberOptions.BackgroundQueueCapacity)} must be explicitly configured " +
                        $"when {nameof(KafkaSubscriberOptions.AckMode)} is {nameof(KafkaAckMode.AckAfterEnqueue)}.");
                }

                AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.BackgroundDrainTimeout, optionPath, nameof(KafkaSubscriberOptions.BackgroundDrainTimeout));

                // The drain is all a Kafka subscriber's stop spends: it begins with the stop itself, and
                // the poll under way and the consumer's close run beside it, not in front of it (see
                // KafkaSubscriberService.ExecuteAsync). The response subscriber's stop, which comes before
                // the worker's drain, does not wait for its own close any longer than that drain allows.
                // The worker and response subscribers are two hosted services that the host stops
                // ONE AFTER THE OTHER inside one budget, so with both roles in early ACK their
                // drains are summed (NATS/Redis/PostgreSQL/SQL Server/MongoDB parity). Validated
                // alone, two 20 s drains would pass against 30 s, and the second would be cut off
                // with its already-committed entries still queued.
                var drain = ($"{optionPath}.{nameof(KafkaSubscriberOptions.BackgroundDrainTimeout)}", subscriberOptions.BackgroundDrainTimeout);
                var (other, otherPath) = role is KafkaSubscriberRole.Worker
                    ? (transportOptions.ResponseSubscriber, $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ResponseSubscriber)}")
                    : (transportOptions.WorkerSubscriber, $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.WorkerSubscriber)}");
                (string, TimeSpan)[] components;
                if (other is { AckMode: KafkaAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions))
                {
                    // Checked first, so the sum below only ever adds timer-backed values.
                    AsyncResponseChannelOptions.EnsureTimerBacked(other.BackgroundDrainTimeout, otherPath, nameof(KafkaSubscriberOptions.BackgroundDrainTimeout));
                    components = [drain, ($"{otherPath}.{nameof(KafkaSubscriberOptions.BackgroundDrainTimeout)}", other.BackgroundDrainTimeout)];
                }
                else
                {
                    components = [drain];
                }

                ShutdownBudgetValidator.Validate(
                    "Kafka",
                    $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    components);

                return;

            default:
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(KafkaSubscriberOptions.AckMode)} has unsupported value '{subscriberOptions.AckMode}'.");
        }
    }

    /// <summary>Handles the delivered message through to settlement, offset store included.</summary>
    public abstract Task HandleAsync(KafkaDelivery delivery, CancellationToken subscriberCancellationToken);

    /// <summary>
    /// The poll thread's entry point for a consumed message. Returns once the message is settled
    /// (offset stored, or dead-lettered and stored) or — for the awaiting dispatcher — once its
    /// handler has been detached to run on while polling continues. Throws when the message cannot
    /// be settled, which faults the poll loop so the subscriber is rebuilt without ever committing
    /// past the message.
    /// </summary>
    public virtual void Accept(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
        => HandleAsync(delivery, subscriberCancellationToken).GetAwaiter().GetResult();

    /// <summary>
    /// The poll thread's entry point for a consumed message that could not be turned into a
    /// delivery (<see cref="DiscardUnprocessableAsync"/> describes the settlement). Default:
    /// settled at once — the queued dispatcher stores every offset at enqueue, in consumption
    /// order, so nothing earlier on the partition is still unresolved. The awaiting dispatcher
    /// overrides it to hold the message behind a detached handler of the same partition — its
    /// offset must not be stored, and so committed, ahead of a message consumed before it that is
    /// still being handled — and to detach a burial that takes long, as it does a handler.
    /// </summary>
    public virtual void AcceptUnprocessable(KafkaIncomingMessage message, Exception failure, CancellationToken subscriberCancellationToken)
        => DiscardUnprocessableAsync(message, failure, subscriberCancellationToken).GetAwaiter().GetResult();

    /// <summary>
    /// Shown a message the poll loop leaves unsettled because it was consumed after host stop began
    /// (<see cref="IntakeClosed"/>). Starts nothing and stores nothing. Default: nothing to do. The
    /// awaiting dispatcher overrides it, because the first message of a partition that a rebalance
    /// has handed back tells whether the handler detached on it still owns the partition.
    /// </summary>
    public virtual void ObserveUnsettled(KafkaIncomingMessage message)
    {
    }

    /// <summary>
    /// Poll-thread tick: settles detached handlers that have finished — offset stored, partition
    /// resumed, the next held message started.
    /// </summary>
    public virtual void SettleCompleted()
    {
    }

    /// <summary>
    /// The poll loop FAILED (as opposed to a stop) and the consumer is about to be closed and
    /// rebuilt by the supervisor. Default: the graceful drain. The awaiting dispatcher overrides
    /// it with a bounded wait (<see cref="KafkaSubscriberOptions.FaultDrainTimeout"/>) so the
    /// reconnect is not parked behind an unrelated long handler.
    /// </summary>
    public virtual ValueTask TeardownAfterFaultAsync() => DisposeAsync();

    /// <summary>
    /// Whether detached handlers are in flight. The poll loop then polls in
    /// <see cref="KafkaSubscriberOptions.BackpressurePollDelay"/> slices so a completion is settled
    /// promptly instead of after a full <see cref="KafkaSubscriberOptions.PollTimeout"/>.
    /// </summary>
    public virtual bool HasDetachedWork => false;

    /// <summary>
    /// The longest poll while <see cref="HasDetachedWork"/>: a handler that ends during it is settled only
    /// afterwards.
    /// </summary>
    public virtual TimeSpan PollBesideWork => _subscriberOptions.BackpressurePollDelay;

    /// <summary>
    /// Called after a poll that has brought nothing. The awaiting dispatcher waits a moment here for a handler that
    /// other messages wait behind.
    /// </summary>
    public virtual void WaitBesideWork()
    {
    }

    /// <summary>
    /// Whether the poll loop should end and leave the consumer group now. A partition has exactly one
    /// owner, so the jobs of this member's partitions wait for as long as it stays. Default: as soon as
    /// the subscriber's own stop has begun. For the queued dispatcher that is right because its messages
    /// are committed when they are enqueued: its drain does not need the consumer, and does not wait for
    /// the close, which can wait out an unreachable broker. The awaiting dispatcher decides by its
    /// running handlers, which can be earlier or later than that.
    /// </summary>
    public virtual bool CanLeaveGroup => _stopping;

    /// <summary>
    /// Whether the dispatcher can accept more deliveries right now. Awaiting dispatchers always can
    /// (a partition is paused before too much of it waits behind a detached handler); the queued
    /// dispatcher returns <c>false</c> while its bounded queue is saturated so the subscriber
    /// pauses partition fetching instead of buffering an unbounded backlog in-process. Neither can
    /// once a worker's intake gate has closed (<see cref="IntakeClosed"/>): the same pause then
    /// stops fetching while the loop keeps polling, until it leaves the group
    /// (<see cref="CanLeaveGroup"/>) or the subscriber stops.
    /// </summary>
    public virtual bool CanAcceptMore => !IntakeClosed;

    /// <summary>
    /// Whether a paused assignment may fetch again. Stricter than <see cref="CanAcceptMore"/> where a
    /// pause taken again at once would cost more than it gains (see
    /// <see cref="QueuedKafkaMessageDispatcher"/>).
    /// </summary>
    public virtual bool CanResume => CanAcceptMore;

    /// <summary>
    /// Asked before the poll loop pauses the assignment of a dispatcher that cannot accept more: waits a
    /// moment for that to pass, and returns whether it has. Blocks the poll thread.
    /// </summary>
    public virtual bool WaitForRoom(CancellationToken subscriberCancellationToken) => false;

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>
    /// Runs the handler once, under a span of its own. Logging a failure is up to the caller, who knows whether it counts.
    /// <paramref name="slot"/> has what the flow engine has to know of the delivery, and what it tells of the run.
    /// </summary>
    protected async Task ExecuteHandlerAsync(KafkaDelivery delivery, int attempt, CancellationToken cancellationToken, DeliverySlot? slot = null)
    {
        if (slot is not null)
        {
            DeliverySlot.SetCurrent(slot);
            await DeliverySlot.TakeTurnAsync().ConfigureAwait(false);
        }

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.kafka.receive",
            ActivityKind.Consumer,
            delivery.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "kafka");
        activity?.SetTag("asyncresponse.kafka.role", _role.ToString());
        activity?.SetTag("asyncresponse.kafka.ack_mode", _subscriberOptions.AckMode.ToString());
        activity?.SetTag("asyncresponse.kafka.delivery_attempt", attempt);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", delivery.Topic);
        activity?.SetTag("messaging.kafka.consumer.group", _consumerGroup);
        activity?.SetTag("messaging.kafka.destination.partition", delivery.Partition);
        activity?.SetTag("messaging.kafka.message.offset", delivery.Offset);

        try
        {
            await _handler(delivery, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // A stop is not a handler failure: neither this subscriber's own cancellation nor the
            // flow engine's host-stop hand-back marks the span as an error (RabbitMQ parity). Nor does
            // a wake-up whose flow is still running on another replica.
            if (ex is not DurableFlowInterruptedException
                && !(ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
                && !IsFlowRunningElsewhere(ex))
                AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Whether a durable flow's wake-up was turned away because the flow is still running on another
    /// replica, driven by this very message. The new owner of a partition meets this after a rebalance
    /// while the old one is still busy with the job. It is no failed attempt and must not count as one:
    /// the message is the last copy of the run's wake-up. Buried after <see cref="MaxDeliveryAttempts"/>
    /// such looks, it would leave nothing to resume the run if that replica dies.
    /// </summary>
    private static bool IsFlowRunningElsewhere(Exception exception)
        => exception is DurableFlowLeaseContendedException { IsHeldByOwnJob: true };

    /// <summary>
    /// How long responses are kept without counting their attempts while the channel is away and refuses
    /// everything, and once more after that: when its connection, or a node, is back, it cannot tell for 90 seconds
    /// who is to get a response, and for up to 3 minutes on a Redis Cluster that has lost a node for good. If that
    /// lasts longer, the problem is one that waiting does not solve. It is one time for all responses of the
    /// subscriber (<see cref="ChannelRefusals"/>).
    /// </summary>
    internal static readonly TimeSpan UnconfirmedResponseWait = TimeSpan.FromMinutes(4);

    /// <summary>
    /// The longest that one response is kept like that, from its first refusal on: the time for an outage and the
    /// time after it. A channel that keeps going away would otherwise keep it for ever.
    /// </summary>
    internal static readonly TimeSpan LongestResponseWait = 2 * UnconfirmedResponseWait;

    /// <summary>
    /// The pause between two looks at such a response. The ingress has tried by itself in each: for a second or two while the
    /// channel is away, for some twenty while that cannot tell who is to get the response.
    /// </summary>
    internal static readonly TimeSpan UnconfirmedResponsePause = TimeSpan.FromSeconds(3);

    /// <summary>
    /// How long such a response may stay at the head of its partition, or hold a background worker, before
    /// it is put back to the end of the partition (<see cref="PutBackIfDueAsync"/>), from the beginning of the first look that
    /// was in vain. About what all its
    /// attempts take otherwise, so that a short interruption writes nothing to the topic. Also the least
    /// time between two copies of one response, which comes up again at once in an idle partition.
    /// </summary>
    internal static readonly TimeSpan UnconfirmedResponseStay = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The pause between two looks at a flow that is still running on another replica. The partition waits for that
    /// flow in any case. If the other replica dies, the flow is taken over that much later at most.
    /// </summary>
    internal static readonly TimeSpan RunningFlowPause = TimeSpan.FromMinutes(1);

    /// <summary>
    /// The least time between two copies of a response that this process cannot read (<see cref="WaitsForAnotherBuild"/>). Shorter
    /// than <see cref="UnconfirmedResponseStay"/>, because the responses behind it could go on meanwhile.
    /// </summary>
    internal static readonly TimeSpan UnreadableResponseStay = TimeSpan.FromSeconds(5);

    /// <summary>What one message's handler has met so far that did not count as a failed attempt (<see cref="IsTooEarly"/>).</summary>
    protected struct EarlyLooks
    {
        /// <summary>How often the durable flow it wakes was still running on another replica.</summary>
        public int FlowRunning;

        /// <summary>Set once the channel, or this process, has refused the response.</summary>
        public RefusedResponse? Refused;

        /// <summary>Set once no replica has been able to read the response for <see cref="UnconfirmedResponseWait"/>: it gets no other attempt.</summary>
        public bool IsGivenUp;
    }

    /// <summary>
    /// A response that the channel has refused since <paramref name="since"/>, here or on the replica that
    /// put it back. It stays for <paramref name="stay"/> from <paramref name="seenAt"/> on.
    /// </summary>
    protected sealed class RefusedResponse(DateTimeOffset since, long seenAt, TimeSpan stay)
    {
        public DateTimeOffset Since { get; } = since;
        public long SeenAt { get; set; } = seenAt;
        public TimeSpan Stay { get; set; } = stay;

        /// <summary>The copy for the end of the partition, from the moment it is written until it has turned out to have failed.</summary>
        public Task<KafkaPublishResult>? Copy { get; set; }

        /// <summary>Set once it could not be put back, which is logged then.</summary>
        public bool PutBackFailed { get; set; }

        /// <summary>Set once it never can be: no right to write to the topic, or the record is too large.</summary>
        public bool CannotBePutBack { get; set; }
    }

    /// <summary>
    /// Whether nothing is wrong with the message and only its time has not come, so that the attempt must
    /// not count. Three cases. A wake-up whose flow is still running on another replica
    /// (<see cref="IsFlowRunningElsewhere"/>), for as long as that lasts. A response that this process cannot read
    /// (<see cref="WaitsForAnotherBuild"/>). And a response whose channel is away
    /// (<see cref="ChannelOutage"/>) or asks to come back later (<see cref="RecoveryStateUnconfirmedException"/>),
    /// for <see cref="UnconfirmedResponseWait"/> each: all attempts together can be over before that, and a
    /// dead-lettered response reaches neither its waiter nor its recovery callback. Only on the response
    /// subscriber: a worker job that ends that way has published a response itself, and repeating it repeats
    /// whatever else it does. <paramref name="lookBegan"/> is when the attempt was started, by <see cref="Clock"/>.
    /// </summary>
    protected bool IsTooEarly(Exception exception, KafkaDelivery delivery, KafkaPutBackHeader? putBack, long lookBegan, ref EarlyLooks looks)
    {
        if (IsFlowRunningElsewhere(exception))
        {
            looks.FlowRunning++;
            return true;
        }

        if (_role is KafkaSubscriberRole.ResponseIngress && UnreadableResponse.HasStopped(exception))
            return WaitsForAnotherBuild(exception, delivery, putBack, ref looks);

        var cannotTell = exception is RecoveryStateUnconfirmedException;
        if (_role is not KafkaSubscriberRole.ResponseIngress || !(cannotTell || ChannelOutage.IsMarked(exception)))
            return false;

        var (refusing, refusingLikeThis) = _refusals.Note(away: !cannotTell);
        var now = Clock.GetUtcNow();
        var isNew = looks.Refused is null && putBack is null;

        // The time in a header is another replica's, whose clock may be ahead: never later than now, so
        // that it always runs out. A response that is new here does not stay when others have already found
        // out that this is no short interruption.
        looks.Refused ??= putBack is { } copy
            ? new RefusedResponse(copy.RefusedSince < now ? copy.RefusedSince : now, Clock.GetTimestamp(), LeftOf(UnconfirmedResponseStay, copy.PutBackAt))
            : new RefusedResponse(now, lookBegan, UnconfirmedResponseStay - refusing);

        if (refusingLikeThis >= UnconfirmedResponseWait || now - looks.Refused.Since >= LongestResponseWait)
            return false;

        if (isNew)
        {
            var level = _refusals.IsWorthAWarning(refusing) ? LogLevel.Warning : LogLevel.Debug;
            SafeLog.Try((Logger, Level: level, Error: exception, Delivery: delivery), static state => state.Logger.Log(
                state.Level,
                state.Error,
                "The channel is away, or cannot tell yet who is to get the response in Kafka message {Topic}[{Partition}]@{Offset}. While it stays like that, the response is tried again for up to {Limit} without counting a failed attempt, after {Stay} from the end of its partition, so that the ones behind it get their turn. One such response a minute is logged as a warning meanwhile.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                UnconfirmedResponseWait,
                UnconfirmedResponseStay));
        }

        return true;
    }

    /// <summary>
    /// The third case of <see cref="IsTooEarly"/>: somebody waits for the response, and this process cannot read it
    /// (<see cref="UnreadableResponse"/>). A replica with another build may have the partition soon. But the responses behind it
    /// can be read, so it goes to the end of the partition at once, and stays at the head only when it comes up again too
    /// soon. After <see cref="UnconfirmedResponseWait"/>, by its own time, it is given up. Where it cannot be put back, each look
    /// at it is an attempt like any other.
    /// </summary>
    private bool WaitsForAnotherBuild(Exception exception, KafkaDelivery delivery, KafkaPutBackHeader? putBack, ref EarlyLooks looks)
    {
        var now = Clock.GetUtcNow();
        if (looks.Refused is null)
        {
            looks.Refused = putBack is { } copy
                ? new RefusedResponse(copy.RefusedSince < now ? copy.RefusedSince : now, Clock.GetTimestamp(), LeftOf(UnreadableResponseStay, copy.PutBackAt))
                : new RefusedResponse(now, Clock.GetTimestamp(), TimeSpan.Zero);
            if (putBack is null)
                ReportUnreadable(exception, delivery);
        }

        // Without a limit of attempts and without dead letters nothing is ever given up. It ends all the same, with the wait.
        var hasAnEnd = MaxDeliveryAttempts > 0 || TransportOptions.DeadLetterEnabled || _subscriberOptions.AckMode is KafkaAckMode.AckAfterEnqueue;
        looks.IsGivenUp = hasAnEnd && now - looks.Refused.Since >= UnconfirmedResponseWait;
        return !looks.IsGivenUp && !looks.Refused.CannotBePutBack;
    }

    private void ReportUnreadable(Exception exception, KafkaDelivery delivery)
        => SafeLog.Try((Logger, Level: _unreadableResponses.TryPass() ? LogLevel.Warning : LogLevel.Debug, Error: exception, Delivery: delivery), static state => state.Logger.Log(
            state.Level,
            state.Error,
            "This process cannot read the response in Kafka message {Topic}[{Partition}]@{Offset}, and somebody waits for it. It is written to the end of its partition once more, every {Stay} at most, until a replica can read it or nobody waits for it any more, and for {Limit} at the longest. One such response a minute is logged as a warning.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset,
            UnreadableResponseStay,
            UnconfirmedResponseWait));

    /// <summary>
    /// The header of a response that was put back to the end of its partition; null for every other message.
    /// The count in it is cut to what leaves the response one attempt here: whoever may answer can write any
    /// number, and a very large one would wrap round to one below every limit.
    /// </summary>
    protected KafkaPutBackHeader? ReadPutBack(KafkaDelivery delivery)
        => _role is KafkaSubscriberRole.ResponseIngress && KafkaPutBackHeader.Read(delivery.Headers) is { } copy
            ? copy with { Attempts = Math.Min(copy.Attempts, Math.Max(0, MaxDeliveryAttempts - 1)) }
            : null;

    /// <summary>
    /// Whether the message is another consumer group's copy of a response that this group has had itself. It is settled
    /// unhandled then, and the log says so: if the other group is this one under a former name
    /// (<see cref="KafkaAsyncResponseTransportOptions.FormerResponseConsumerGroups"/>), the copy is all that is left of
    /// the response. Two groups that read one topic for good skip each other's copies as well, so not every one of them is a warning.
    /// </summary>
    protected bool SkipsForAnotherGroup(KafkaDelivery delivery, KafkaPutBackHeader? putBack)
    {
        if (putBack is not { ConsumerGroup: var group }
            || string.Equals(group, _consumerGroup, StringComparison.Ordinal)
            || TransportOptions.FormerResponseConsumerGroups.Contains(group, StringComparer.Ordinal))
        {
            return false;
        }

        SafeLog.Try((Logger, Level: _skippedCopies.TryPass() ? LogLevel.Warning : LogLevel.Debug, Delivery: delivery, Group: group, Own: _consumerGroup), static state => state.Logger.Log(
            state.Level,
            "Kafka message {Topic}[{Partition}]@{Offset} is a copy of a response that consumer group '{Group}' has put back for itself, and '{OwnGroup}' skips it. Two groups that read one topic do so. But if that is a former name of this group, nobody handles the response: name it in {Option}, and write the skipped messages (they have the header asyncResponsePutBack) to the topic again. One such copy an hour is logged as a warning, the others at Debug.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset,
            DiagnosticText.EscapedExcerpt(state.Group, 256),
            state.Own,
            $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.FormerResponseConsumerGroups)}"));
        return true;
    }

    /// <summary>What is left of a time that began when a header says: never more than all of it, since the header has another replica's clock.</summary>
    private TimeSpan LeftOf(TimeSpan time, DateTimeOffset began)
    {
        var passed = Clock.GetUtcNow() - began;
        return passed > TimeSpan.Zero ? time - passed : time;
    }

    /// <summary>The handler has succeeded: a response that had been refused before shows that the channel can tell again.</summary>
    protected void NoteHandled(KafkaPutBackHeader? putBack, EarlyLooks looks)
    {
        if (putBack is not null || looks.Refused is not null)
            _refusals.End();
    }

    /// <summary>
    /// Puts a refused response back to the end of its partition once its stay is over: writes it to the topic
    /// once more, so that the ones behind it get their turn. True when that is done; this message is then settled
    /// like a handled one. Otherwise it is kept, and tried here again.
    /// <para>
    /// To its own partition, by number: the key need not lead there, because the responder may use another
    /// partitioner or no key at all, and the responses of one correlation id belong into one partition. The
    /// copy still comes after those that are behind this one now. If the answer to the produce is lost, or
    /// this message's offset is not committed, the response is in the topic twice (at least once, as
    /// everywhere). The stop does not cut the produce off for that reason.
    /// </para>
    /// <para>
    /// The client keeps a record it has accepted, and goes on delivering it after nobody waits for it any more,
    /// for up to <c>message.timeout.ms</c>. So a copy that is not confirmed in time is asked after again at every
    /// further look, and another one is written only once it has failed.
    /// </para>
    /// </summary>
    protected async Task<bool> PutBackIfDueAsync(KafkaDelivery delivery, RefusedResponse? refused, int attempts)
    {
        if (refused is null || refused.CannotBePutBack)
            return false;

        if (refused.Copy is null)
        {
            // At a stop, an early-ACK response is due at once: it is committed, and a live replica can take it
            // over. (In the other mode the stop hands the message back, and this is not asked.)
            if (!IntakeClosed && Clock.GetElapsedTime(refused.SeenAt) < refused.Stay)
                return false;

            refused.Copy = WriteCopyAsync(delivery, refused.Since, attempts);
            await ((Task)refused.Copy).WaitAsync(UnconfirmedResponseStay, Clock).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        var copy = refused.Copy;
        Exception? failure = null;
        if (copy.IsCompleted)
        {
            try
            {
                var written = await copy.ConfigureAwait(false);
                SafeLog.Try((Logger, Delivery: delivery, Copy: written), static state => state.Logger.LogDebug(
                    "The refused response in Kafka message {Topic}[{Partition}]@{Offset} was put back to the end of its partition, as @{CopyOffset}.",
                    state.Delivery.Topic,
                    state.Delivery.Partition,
                    state.Delivery.Offset,
                    state.Copy.Offset));
                return true;
            }
            catch (Exception ex)
            {
                failure = ex;
                refused.Copy = null;
            }
        }

        // Not asked again where the answer stays the same: every refused produce makes the idempotent
        // producer start over, and it is shared with the worker jobs and the dead-letter copies.
        refused.CannotBePutBack = failure is Confluent.Kafka.KafkaException { Error.Code: not Confluent.Kafka.ErrorCode.Local_MsgTimedOut }
            && !KafkaTransportRetry.IsTransient(failure);
        if (!refused.PutBackFailed)
        {
            refused.PutBackFailed = true;
            SafeLog.Try((Logger, Error: failure, Delivery: delivery, refused.CannotBePutBack), static state => state.Logger.LogWarning(
                state.Error,
                "The refused response in Kafka message {Topic}[{Partition}]@{Offset} could not be put back to the end of its partition: {Reason}. It is kept where it is, and the responses behind it wait with it.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                state.CannotBePutBack ? $"check that this application may write to {state.Delivery.Topic}"
                    : state.Error is null ? "the brokers have not confirmed the copy yet, and no second one is written while the client still tries to deliver it"
                    : "the copy did not get through, and is written again later"));
        }

        if (failure is not null)
        {
            refused.SeenAt = Clock.GetTimestamp();
            refused.Stay = UnconfirmedResponseStay;
        }

        return false;
    }

    /// <summary>Writes a refused response to the end of its partition. On no token: the client delivers a record it has accepted all the same.</summary>
    private Task<KafkaPublishResult> WriteCopyAsync(KafkaDelivery delivery, DateTimeOffset refusedSince, int attempts)
    {
        var headers = new List<KafkaTransportHeader>(delivery.Headers.Count + 1);
        foreach (var header in delivery.Headers)
        {
            if (header.Key != KafkaPutBackHeader.Key)
                headers.Add(header);
        }

        headers.Add(new KafkaPutBackHeader(refusedSince, Clock.GetUtcNow(), attempts, _consumerGroup).ToHeader());
        var payload = Encoding.UTF8.GetBytes(delivery.Payload);
        var copy = KafkaTransportRetry.ExecuteAsync(
            _ => _producer.PublishAsync(delivery.Topic, delivery.Key, payload, headers, CancellationToken.None, delivery.Partition),
            TransportOptions.PublishMaxAttempts,
            TransportOptions.PublishRetryBaseDelay,
            TransportOptions.PublishRetryMaxDelay,
            CancellationToken.None);

        // Its waiter may get the response while the copy is still on its way. Then nobody asks how that ended.
        _ = copy.ContinueWith(
            static failed => _ = failed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return copy;
    }

    /// <summary>
    /// How long the pause before the next look at a message is that is <see cref="IsTooEarly"/>. A flow can run for
    /// days, so only the first look at it is logged at Information.
    /// </summary>
    protected TimeSpan PauseBeforeNextLook(KafkaDelivery delivery, Exception exception, EarlyLooks looks)
    {
        var delay = UnconfirmedResponsePause;
        if (IsFlowRunningElsewhere(exception))
        {
            delay = RunningFlowPause;
            SafeLog.Try((Logger, Level: looks.FlowRunning == 1 ? LogLevel.Information : LogLevel.Debug, Delivery: delivery, Delay: delay), static state => state.Logger.Log(
                state.Level,
                "The durable flow that Kafka message {Topic}[{Partition}]@{Offset} wakes is still running on another replica, on this same message. The message is kept and tried again every {RetryDelay}; this does not count as a failed attempt. Further looks at it are logged at Debug.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                state.Delay));
        }
        else if (looks.Refused is { CannotBePutBack: false } refused)
        {
            // The last look before it may be put back comes just when its stay is over. The only one, where a look is of no use.
            var left = refused.Stay - Clock.GetElapsedTime(refused.SeenAt);
            if (left > TimeSpan.Zero && (left < delay || UnreadableResponse.HasStopped(exception)))
                delay = left;
        }

        return delay;
    }

    /// <summary>
    /// Marks the delivered message resolved by storing its next offset; the consumer's
    /// auto-committer flushes stored offsets on the configured interval.
    /// </summary>
    protected void StoreOffset(KafkaDelivery delivery)
        => Consumer.StoreOffset(delivery.Topic, delivery.Partition, delivery.Offset);

    /// <summary>
    /// Stores the offset after the message is settled (handler success or dead-letter publish),
    /// swallowing failures: StoreOffset throws when a rebalance revoked the partition — routine in
    /// a consumer group — and the only consequence is redelivery after the rebalance. A thrown
    /// settlement must never be misread as a handler failure that re-runs (or dead-letters)
    /// already-settled work.
    /// </summary>
    protected void StoreOffsetAfterSettlement(KafkaDelivery delivery)
        => StoreOffsetAfterSettlement(delivery.Topic, delivery.Partition, delivery.Offset);

    /// <summary>
    /// Coordinate overload, for settlement paths that never built a <see cref="KafkaDelivery"/> —
    /// the unprocessable-message discard runs before projection succeeds.
    /// </summary>
    protected void StoreOffsetAfterSettlement(string topic, int partition, long offset)
    {
        try
        {
            Consumer.StoreOffset(topic, partition, offset);
        }
        catch (KafkaPartitionNotAssignedException ex)
        {
            // Routine in a consumer group, not an error: a rebalance took the partition while the
            // message was being settled, and its new owner re-consumes it from the group's
            // committed offset (sibling precedent: the pause/resume of a revoked partition).
            SafeLog.Try((Logger, Error: ex, Topic: topic, Partition: partition, Offset: offset), static state => state.Logger.LogInformation(
                state.Error,
                "Did not store the offset of Kafka message {Topic}[{Partition}]@{Offset} after settlement: a rebalance revoked the partition, so its new owner redelivers it.",
                state.Topic,
                state.Partition,
                state.Offset));
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger, Error: ex, Topic: topic, Partition: partition, Offset: offset), static state => state.Logger.LogError(
                state.Error,
                "Failed to store offset for Kafka message {Topic}[{Partition}]@{Offset} after settlement; it will be redelivered after a restart or rebalance.",
                state.Topic,
                state.Partition,
                state.Offset));
        }
    }

    /// <summary>Runs the ReachedDeliveryAttempts operation.</summary>
    protected bool ReachedDeliveryAttempts(int attempt)
        => MaxDeliveryAttempts > 0 && attempt >= MaxDeliveryAttempts;

    /// <summary>Computes the delay before the next in-process handler retry.</summary>
    protected TimeSpan RetryBackoff(int completedAttempts)
        => AsyncResponseRetry.Backoff(
            completedAttempts,
            _subscriberOptions.HandlerRetryBaseDelay,
            _subscriberOptions.HandlerRetryMaxDelay);

    /// <summary>
    /// Produces the failing message to the dead-letter topic (when enabled), preserving the
    /// original payload and headers and attaching failure-detail headers. Returns whether a copy
    /// was written: <c>false</c> when dead-lettering is disabled (a failed produce throws).
    /// <paramref name="committed"/>: the message's offset is stored already, so this copy is all that is left of it.
    /// </summary>
    protected async Task<bool> DeadLetterAsync(
        KafkaDelivery delivery,
        Exception exception,
        string reason,
        int attempts,
        CancellationToken cancellationToken,
        bool committed = false)
        => await DeadLetterCoreAsync(
            delivery.Topic,
            delivery.Partition,
            delivery.Offset,
            Encoding.UTF8.GetBytes(delivery.Payload),
            delivery.Headers,
            delivery.CorrelationId,
            exception,
            reason,
            attempts,
            cancellationToken,
            mayOmitPayload: !IsWorker,
            committed).ConfigureAwait(false);

    /// <summary>
    /// Dead-letters (when enabled) and stores the offset of a message that could not be turned into
    /// a delivery — for example a foreign message with an empty payload. Without this, such a
    /// message would fail before <see cref="HandleAsync"/> runs on every subscriber restart and its
    /// partition would never advance.
    /// </summary>
    public async Task DiscardUnprocessableAsync(
        KafkaIncomingMessage message,
        Exception failure,
        CancellationToken cancellationToken)
    {
        LogUnprocessable(message, failure);

        // A stop does not cut the burial off, as it cuts off no settlement: abandoned between the
        // dead-letter publish and the offset store, the message is buried a second time by whoever
        // consumes it next. But this one holds the poll thread, and with it the stop, so once the stop
        // has begun it gets only what the drain budget keeps for burials.
        // A burial that fails for good FAULTS the poll loop (see
        // KafkaDeadLetterPublishFailedException). Swallowed, with the offset left unstored, it would
        // lose the message: the next settlement on the same partition commits past it. The restarts
        // are paced by the supervisor's backoff, and the message is redelivered (at least once).
        using var bound = new CancellationTokenSource();
        using var atStop = cancellationToken.UnsafeRegister(
            static state =>
            {
                var (bound, reserve) = ((CancellationTokenSource, TimeSpan))state!;
                bound.CancelAfter(reserve);
            },
            (bound, BurialReserve(_subscriberOptions.BackgroundDrainTimeout)));
        try
        {
            await DeadLetterUnprocessableAsync(message, failure, bound.Token).ConfigureAwait(false);
        }
        catch (Exception) when (bound.IsCancellationRequested)
        {
            SafeLog.Try((Logger, Message: message), static state => state.Logger.LogInformation(
                "The host is stopping, so unprocessable Kafka message {Topic}[{Partition}]@{Offset} is no longer waited for in its dead-letter topic; its offset is left unstored, and its partition's next owner buries it.",
                state.Message.Topic,
                state.Message.Partition,
                state.Message.Offset));
            throw;
        }
        catch (Exception deadLetterException)
        {
            SafeLog.Try((Logger, Error: deadLetterException, Message: message), static state => state.Logger.LogError(
                state.Error,
                "Failed to dead-letter unprocessable Kafka message {Topic}[{Partition}]@{Offset}; its offset is left unstored and the subscriber restarts so no later settlement commits past it. The partition is stalled until you {Remedy}.",
                state.Message.Topic,
                state.Message.Partition,
                state.Message.Offset,
                KafkaDeadLetterPublishFailedException.StallRemedy(state.Error)));
            throw new KafkaDeadLetterPublishFailedException(message.Topic, message.Partition, message.Offset, deadLetterException);
        }

        // Guarded like every other settlement: a rebalance revoking this partition makes
        // StoreOffset throw, and here that throw would originate INSIDE the poll loop's catch arm,
        // where nothing can catch it. It would fault the poll loop after the message was already
        // produced to the dead-letter topic, and the restart would dead-letter it a second time.
        StoreOffsetAfterSettlement(message.Topic, message.Partition, message.Offset);
    }

    /// <summary>
    /// The part of an early-ACK stop's drain budget that is kept for burying messages, a quarter of it
    /// (<see cref="QueuedKafkaMessageDispatcher"/> spends the rest on its handlers).
    /// </summary>
    protected static TimeSpan BurialReserve(TimeSpan drainTimeout) => TimeSpan.FromTicks(drainTimeout.Ticks / 4);

    /// <summary>
    /// Reports a message that could not be turned into a delivery. Claims a dead-letter copy only
    /// where one is written (a failed produce is logged by whoever retries it).
    /// </summary>
    protected void LogUnprocessable(KafkaIncomingMessage message, Exception failure)
        => SafeLog.Try((Logger, Failure: failure, Message: message, TransportOptions.DeadLetterEnabled), static state =>
        {
            if (state.DeadLetterEnabled)
            {
                state.Logger.LogError(
                    state.Failure,
                    "Kafka message {Topic}[{Partition}]@{Offset} could not be parsed into a delivery; dead-lettering and committing it to avoid a poison-message loop.",
                    state.Message.Topic,
                    state.Message.Partition,
                    state.Message.Offset);
            }
            else
            {
                state.Logger.LogError(
                    state.Failure,
                    "Kafka message {Topic}[{Partition}]@{Offset} could not be parsed into a delivery; dead-lettering is disabled (DeadLetterEnabled = false), so it is discarded — committed with no copy kept — to avoid a poison-message loop.",
                    state.Message.Topic,
                    state.Message.Partition,
                    state.Message.Offset);
            }
        });

    /// <summary>The dead-letter copy of a message that could not be turned into a delivery, from its raw payload.</summary>
    protected Task<bool> DeadLetterUnprocessableAsync(KafkaIncomingMessage message, Exception failure, CancellationToken cancellationToken)
        => DeadLetterCoreAsync(
            message.Topic,
            message.Partition,
            message.Offset,
            message.Payload ?? [],
            message.Headers,
            KafkaCorrelationIdExtractor.TryReadHeader(message.Headers, TransportOptions.CorrelationIdHeader),
            failure,
            "unprocessable_message",
            attempts: 0,
            cancellationToken,
            mayOmitPayload: true);

    /// <summary>
    /// Longest <c>exceptionType</c> / <c>exceptionMessage</c> dead-letter header value, in UTF-16
    /// code units.
    /// </summary>
    internal const int MaxDeadLetterHeaderLength = 4096;

    /// <summary>The headers a dead-letter copy stamps (see <see cref="DeadLetterCoreAsync"/>).</summary>
    internal static readonly IReadOnlySet<string> BurialHeaderKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "sourceTopic",
        "sourcePartition",
        "sourceOffset",
        "consumerGroup",
        "subscriberRole",
        "attempts",
        "reason",
        "exceptionType",
        "exceptionMessage",
        "occurredAtUtc",
        OmittedPayloadKey
    };

    /// <summary>
    /// The header of a dead letter that has no payload, because the message was too large to be copied: how many bytes that
    /// had. The message itself is still in its topic, at the coordinates beside this header, for as long as the topic keeps it.
    /// </summary>
    internal const string OmittedPayloadKey = "omittedPayloadBytes";

    /// <summary>
    /// Upper bounds on the record-format framing (length/offset/timestamp varints and attributes per record; the two
    /// length varints per header) and on that of the batch around it. librdkafka checks a record against
    /// <c>message.max.bytes</c> without the batch, a broker with it. Over-estimated on purpose: they only shorten diagnostics.
    /// </summary>
    private const int RecordOverheadBytes = 100;
    private const int HeaderOverheadBytes = 10;

    /// <summary>
    /// Widest values of the fixed burial headers: an <see cref="int"/> (partition, attempts) and a
    /// <see cref="long"/> (offset) in invariant digits with sign, the longer role name, a reason
    /// (the longest this dispatcher writes, <c>background_handler_failed_after_commit</c>, is 38),
    /// and a round-trip ("O") UTC timestamp.
    /// </summary>
    private const int MaxInt32Chars = 11;
    private const int MaxInt64Chars = 20;
    private const int MaxReasonChars = 64;
    private const int MaxTimestampChars = 33;

    /// <summary>
    /// The most the burial headers can add to a record this package buries from
    /// <paramref name="sourceTopic"/> under <paramref name="consumerGroup"/>: every fixed header at
    /// its widest value, and the two exception headers empty — those are cut to whatever is left.
    /// The worker transport reserves this at publish time, so a job it accepts can always be
    /// buried: a record within this margin of <c>message.max.bytes</c> could otherwise never be,
    /// and its partition would stay stalled on it.
    /// </summary>
    internal static long BurialOverheadBytes(string sourceTopic, string consumerGroup)
    {
        long size = 0;
        foreach (var key in BurialHeaderKeys)
            size += HeaderOverheadBytes + Encoding.UTF8.GetByteCount(key);

        return size
            + Encoding.UTF8.GetByteCount(sourceTopic)
            + MaxInt32Chars
            + MaxInt64Chars
            + Encoding.UTF8.GetByteCount(consumerGroup)
            + nameof(KafkaSubscriberRole.ResponseIngress).Length
            + MaxInt32Chars
            + MaxReasonChars
            + MaxTimestampChars;
    }

    private static bool HasHeader(IReadOnlyList<KafkaTransportHeader> headers, string key)
    {
        foreach (var header in headers)
        {
            if (string.Equals(header.Key, key, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>
    /// An upper bound on the size librdkafka checks a record against <c>message.max.bytes</c> with
    /// (key + value + headers + record framing).
    /// </summary>
    internal static long EstimateRecordSize(string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers)
    {
        long size = RecordOverheadBytes + payload.Length + (key is null ? 0 : Encoding.UTF8.GetByteCount(key));
        foreach (var header in headers)
            size += HeaderOverheadBytes + Encoding.UTF8.GetByteCount(header.Key) + (header.Value?.Length ?? 0);

        return size;
    }

    /// <summary>The longest well-formed prefix of <paramref name="value"/> that encodes to at most <paramref name="maxBytes"/> UTF-8 bytes.</summary>
    private static string TruncateToUtf8Bytes(string value, long maxBytes)
    {
        if (maxBytes <= 0)
            return string.Empty;
        if (Encoding.UTF8.GetByteCount(value) <= maxBytes)
            return value;

        // Every UTF-16 unit encodes to at least one byte, so the answer is at most maxBytes units.
        int low = 0, high = (int)Math.Min(value.Length, maxBytes);
        while (low < high)
        {
            var mid = low + ((high - low + 1) / 2);
            if (Encoding.UTF8.GetByteCount(PortableText.TruncateWellFormed(value, mid)) <= maxBytes)
                low = mid;
            else
                high = mid - 1;
        }

        return PortableText.TruncateWellFormed(value, low);
    }

    /// <summary>
    /// How long the copy of a committed message is worth trying. The client gives a record up after
    /// <c>message.timeout.ms</c>, 30 seconds unless the application sets it, and an outage of the brokers can
    /// last longer.
    /// </summary>
    internal static readonly TimeSpan CommittedCopyDelivery = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Writes the dead letter of one message. With <paramref name="mayOmitPayload"/> a message that is too large to be copied is
    /// buried without its payload. Not so a worker job: this library's own fit, unless another process has a larger limit, and
    /// that one's job waits for the limit here to be raised. Whatever somebody else has written must not hold its partition
    /// for that. For <paramref name="committed"/> see <see cref="DeadLetterAsync"/>.
    /// </summary>
    private async Task<bool> DeadLetterCoreAsync(
        string sourceTopic,
        int partition,
        long offset,
        byte[] payload,
        IReadOnlyList<KafkaTransportHeader> originalHeaders,
        string? correlationId,
        Exception exception,
        string reason,
        int attempts,
        CancellationToken cancellationToken,
        bool mayOmitPayload,
        bool committed = false)
    {
        if (!TransportOptions.DeadLetterEnabled)
            return false;

        // A record replayed from a dead-letter topic already carries a burial set: replaced, not
        // stacked. With a second sourceTopic/reason/... behind the first, every first-match reader
        // (tooling, a human with kcat) would look at the stale values, and each replay cycle would
        // grow the record toward the size limit. Only a record that carries one (sourceTopic AND
        // sourceOffset) is stripped: the names are generic, and a user's own "reason" or
        // "attempts" header on a record that was never buried is part of the message.
        var replayedBurial = HasHeader(originalHeaders, "sourceTopic") && HasHeader(originalHeaders, "sourceOffset");
        var ownHeaders = new List<KafkaTransportHeader>(originalHeaders.Count);
        foreach (var header in originalHeaders)
        {
            // Without the mark of a response that was put back: replayed one day, it is a new one, for every
            // group that reads the topic.
            if (header.Key != KafkaPutBackHeader.Key && (!replayedBurial || !BurialHeaderKeys.Contains(header.Key)))
                ownHeaders.Add(header);
        }

        List<KafkaTransportHeader> burial =
        [
            KafkaTransportHeader.Utf8("sourceTopic", sourceTopic),
            KafkaTransportHeader.Utf8("sourcePartition", partition.ToString(CultureInfo.InvariantCulture)),
            KafkaTransportHeader.Utf8("sourceOffset", offset.ToString(CultureInfo.InvariantCulture)),
            KafkaTransportHeader.Utf8("consumerGroup", _consumerGroup),
            KafkaTransportHeader.Utf8("subscriberRole", _role.ToString()),
            KafkaTransportHeader.Utf8("attempts", attempts.ToString(CultureInfo.InvariantCulture)),
            KafkaTransportHeader.Utf8("reason", reason),
            KafkaTransportHeader.Utf8("occurredAtUtc", DateTimeOffset.UtcNow.ToString("O"))
        ];

        var deadLetterTopic = _topics.DeadLetterTopicFor(sourceTopic);
        var omitted = Omitted.Nothing;
        var letter = Compose();

        // The early-ACK dispatcher's unprocessable-message discard blocks the poll thread on this, and a
        // produce to an undeliverable topic takes message.timeout.ms per attempt. A poll thread that stays
        // away for max.poll.interval.ms loses its partitions to a peer, which meets the same message. So the
        // whole ladder gets a quarter of that interval, whoever asks: every caller treats a failed burial as
        // "offset left unstored, burial tried again".
        using var pollBudget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        pollBudget.CancelAfter(TimeSpan.FromTicks(_maxPollInterval.Ticks / 4));

        // The bound only ends the wait. librdkafka keeps a record it has accepted until message.timeout.ms
        // and may still deliver it, so the produce takes no token: cancelled, it would be reported as failed
        // although its copy lands. One that is still pending at the bound is reported as unconfirmed, and its
        // real outcome is logged once librdkafka reports it.
        Task<KafkaPublishResult>? unconfirmed = null;
        try
        {
            while (true)
            {
                try
                {
                    await ProduceToExistingTopicAsync().ConfigureAwait(false);
                    break;
                }
                // The dead-letter topic takes less than this producer may send.
                catch (Confluent.Kafka.KafkaException refused) when (mayOmitPayload
                    && omitted < Omitted.PayloadAndHeaders
                    && refused.Error.Code == Confluent.Kafka.ErrorCode.MsgSizeTooLarge)
                {
                    omitted++;
                    letter = Compose();
                }
            }
        }
        catch (OperationCanceledException canceled) when (unconfirmed is { } pending)
        {
            ReportLateDeadLetterOutcome(pending, sourceTopic, partition, offset, deadLetterTopic);
            throw new KafkaDeadLetterUnconfirmedException(sourceTopic, partition, offset, deadLetterTopic, pending, canceled);
        }

        RecordDeadLettered();
        if (omitted is not Omitted.Nothing)
            LogOmittedPayload(sourceTopic, partition, offset, payload.Length, deadLetterTopic);
        return true;

        DeadLetter Compose()
        {
            var limit = _messageLimit.Bytes;
            for (; ; omitted++)
            {
                DeadLetter composed;
                long requiredBytes;
                var fits = omitted switch
                {
                    Omitted.Nothing => TryCompose(correlationId, payload, [.. ownHeaders, .. burial], exception, limit, out composed, out requiredBytes),
                    Omitted.Payload => TryCompose(correlationId, [], [.. ownHeaders, .. burial, OmittedPayload(payload)], exception, limit, out composed, out requiredBytes),
                    _ => TryCompose(null, [], [.. burial, OmittedPayload(payload)], exception, limit, out composed, out requiredBytes)
                };
                if (fits)
                    return composed;

                // The copy would be rejected locally on every attempt, and the stall blamed on the dead-letter topic. Say
                // what it is instead.
                if (!mayOmitPayload || omitted is Omitted.PayloadAndHeaders)
                    throw new KafkaDeadLetterTooLargeException(sourceTopic, partition, offset, requiredBytes, limit);
            }
        }

        async Task ProduceToExistingTopicAsync()
        {
            try
            {
                // Without a retry for a missing topic: the produce has waited for it, and it does not
                // appear before it is created.
                await ProduceAsync(retryMissingTopic: _createTopics is null).ConfigureAwait(false);
            }
            // Somebody has deleted the topic since the subscriber started, to empty it perhaps. The
            // producer does not let the broker create a topic, so nobody else brings it back: the
            // message's partition would stay stalled, or under early ACK the copy be lost.
            catch (Exception ex) when (_createTopics is not null && KafkaTransportRetry.IsMissingTopic(ex))
            {
                await CreateTopicsOnceAsync(pollBudget.Token).ConfigureAwait(false);
                await Task.Delay(KafkaTransportRetry.TopicDiscoveryDelay, pollBudget.Token).ConfigureAwait(false);
                await ProduceAsync(retryMissingTopic: true).ConfigureAwait(false);
            }
        }

        Task ProduceAsync(bool retryMissingTopic)
            => KafkaTransportRetry.ExecuteAsync(
                async token =>
                {
                    // Never hand librdkafka a record once the bound has lapsed: untokened, it would
                    // be produced with nothing left to wait for its report.
                    token.ThrowIfCancellationRequested();
                    var produce = WriteAsync();
                    try
                    {
                        return await produce.WaitAsync(token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested && !produce.IsCompleted)
                    {
                        unconfirmed = produce;
                        throw;
                    }
                },
                TransportOptions.PublishMaxAttempts,
                TransportOptions.PublishRetryBaseDelay,
                TransportOptions.PublishRetryMaxDelay,
                pollBudget.Token,
                retryMissingTopic);

        async Task<KafkaPublishResult> WriteAsync()
        {
            var (key, body, headers) = letter;
            var began = Clock.GetTimestamp();
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return await _producer.PublishAsync(deadLetterTopic, key, body, headers, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Confluent.Kafka.KafkaException givenUp) when (committed
                    && givenUp.Error.Code == Confluent.Kafka.ErrorCode.Local_MsgTimedOut
                    && Clock.GetElapsedTime(began) < CommittedCopyDelivery)
                {
                    await Task.Delay(
                        AsyncResponseRetry.Backoff(attempt, TransportOptions.PublishRetryBaseDelay, TransportOptions.PublishRetryMaxDelay),
                        Clock).ConfigureAwait(false);
                }
            }
        }
    }

    /// <summary>One record for the dead-letter topic.</summary>
    private readonly record struct DeadLetter(string? Key, byte[] Payload, IReadOnlyList<KafkaTransportHeader> Headers);

    /// <summary>What a dead letter lacks of a message that is too large to be copied.</summary>
    private enum Omitted
    {
        Nothing,
        Payload,

        /// <summary>Its key as well: only what became of the message is left. Its headers, the correlation id among them, are what is so large.</summary>
        PayloadAndHeaders
    }

    private static KafkaTransportHeader OmittedPayload(byte[] payload)
        => KafkaTransportHeader.Utf8(OmittedPayloadKey, payload.Length.ToString(CultureInfo.InvariantCulture));

    private void LogOmittedPayload(string sourceTopic, int partition, long offset, int bytes, string deadLetterTopic)
        => SafeLog.Try((Logger, SourceTopic: sourceTopic, Partition: partition, Offset: offset, Bytes: bytes, DeadLetterTopic: deadLetterTopic), static state => state.Logger.LogWarning(
            "Kafka message {Topic}[{Partition}]@{Offset}, with a payload of {Bytes} bytes, was too large to be copied to {DeadLetterTopic}. Its dead letter only says where it is and why it was given up. The message itself stays in {SourceTopic} for as long as that keeps its messages.",
            state.SourceTopic,
            state.Partition,
            state.Offset,
            state.Bytes,
            state.DeadLetterTopic,
            state.SourceTopic));

    /// <summary>
    /// Puts a dead letter together from <paramref name="headers"/> and the failure. <c>false</c>, with the least it would take, when not even
    /// the fixed headers fit into <paramref name="limit"/>.
    /// </summary>
    private static bool TryCompose(
        string? key,
        byte[] payload,
        List<KafkaTransportHeader> headers,
        Exception exception,
        int limit,
        out DeadLetter letter,
        out long requiredBytes)
    {
        // Capped: these two are the only dead-letter headers whose size the failing code decides (an
        // exception message can quote a whole payload; a closed generic's name nests without bound),
        // and an uncapped one could push the dead-letter record past message.max.bytes — a burial
        // that then fails on every retry, for a message that was itself within the limit.
        // Surrogate-aware cut (see PortableText.TruncateWellFormed). The per-header cap alone is not
        // enough: a record within ~24 KB of the producer's limit could still not be buried (and
        // would stall its partition for good), so both are also cut to what the record's own size
        // leaves — the message first.
        // The Message getter is user code too: read through SafeDescription, because one that throws
        // or returns null would fail this burial, and every retry of it, for a message whose
        // dead-letter topic is healthy.
        var exceptionType = PortableText.TruncateWellFormed(exception.GetType().FullName!, MaxDeadLetterHeaderLength);
        var exceptionMessage = PortableText.TruncateWellFormed(
            AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
            MaxDeadLetterHeaderLength);
        var room = limit - EstimateRecordSize(key, payload, headers)
            - (2 * HeaderOverheadBytes) - Encoding.UTF8.GetByteCount("exceptionType") - Encoding.UTF8.GetByteCount("exceptionMessage");
        requiredBytes = limit - room;
        if (room < 0)
        {
            letter = default;
            return false;
        }

        var typeBytes = Encoding.UTF8.GetByteCount(exceptionType);
        if (typeBytes + Encoding.UTF8.GetByteCount(exceptionMessage) > room)
        {
            exceptionMessage = TruncateToUtf8Bytes(exceptionMessage, room - typeBytes);
            exceptionType = TruncateToUtf8Bytes(exceptionType, room - Encoding.UTF8.GetByteCount(exceptionMessage));
        }

        headers.Add(KafkaTransportHeader.Utf8("exceptionType", exceptionType));
        headers.Add(KafkaTransportHeader.Utf8("exceptionMessage", exceptionMessage));
        letter = new DeadLetter(key, payload, headers);
        return true;
    }

    /// <summary>
    /// Has the missing topics created. One call serves every copy that waits for them: each one builds a client of its own, and a stop
    /// writes the copies of a whole queue at once.
    /// </summary>
    private Task CreateTopicsOnceAsync(CancellationToken cancellationToken)
    {
        lock (_creationGate)
        {
            if (_creation is null or { IsCompleted: true })
            {
                _creation = _createTopics!(CancellationToken.None);

                // Whoever waited for it may have given up by the time it fails.
                _ = _creation.ContinueWith(
                    static failed => _ = failed.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }

            return _creation.WaitAsync(cancellationToken);
        }
    }

    private void RecordDeadLettered() => AsyncResponseDiagnostics.RecordDeadLettered("kafka", IsWorker ? "worker" : "response");

    /// <summary>
    /// Logs the outcome of a dead-letter produce whose wait was abandoned at its bound, once
    /// librdkafka reports it: the earlier report said "unconfirmed", and an operator replaying the
    /// message needs to know whether a copy exists after all. Never throws.
    /// </summary>
    private void ReportLateDeadLetterOutcome(
        Task<KafkaPublishResult> pending,
        string sourceTopic,
        int partition,
        long offset,
        string deadLetterTopic)
        => _ = pending.ContinueWith(
            static (produce, boxed) =>
            {
                var (dispatcher, logger, sourceTopic, partition, offset, deadLetterTopic) = ((KafkaMessageDispatcher, ILogger, string, int, long, string))boxed!;
                if (produce.IsCompletedSuccessfully)
                    dispatcher.RecordDeadLettered();

                SafeLog.Try((Logger: logger, Produce: produce, SourceTopic: sourceTopic, Partition: partition, Offset: offset, DeadLetterTopic: deadLetterTopic), static state =>
                {
                    if (state.Produce.Status == TaskStatus.RanToCompletion)
                    {
                        state.Logger.LogWarning(
                            "The unconfirmed dead-letter copy of Kafka message {Topic}[{Partition}]@{Offset} was delivered after all, to {DeadLetterTopic}[{DeadLetterPartition}]@{DeadLetterOffset}.",
                            state.SourceTopic,
                            state.Partition,
                            state.Offset,
                            state.Produce.Result.Topic,
                            state.Produce.Result.Partition,
                            state.Produce.Result.Offset);
                    }
                    else
                    {
                        state.Logger.LogWarning(
                            state.Produce.Exception?.GetBaseException(),
                            "The unconfirmed dead-letter copy of Kafka message {Topic}[{Partition}]@{Offset} was not delivered to {DeadLetterTopic}.",
                            state.SourceTopic,
                            state.Partition,
                            state.Offset,
                            state.DeadLetterTopic);
                    }
                });
            },
            (this, Logger, sourceTopic, partition, offset, deadLetterTopic),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// Reports an already-committed message through <see cref="KafkaSubscriberOptions.OnBackgroundFailure"/>;
    /// a callback failure is logged, never rethrown. <paramref name="bound"/> caps the wait — the
    /// stop's drain reserve: a callback still running when it lapses is no longer waited for
    /// (logged, and its eventual fault observed), so one slow or hung callback cannot hold the stop
    /// past its budget while the producer the remaining burials need is disposed under them. Once it has lapsed, a callback is only
    /// started. True when the callback has run to its end.
    /// </summary>
    protected async ValueTask<bool> NotifyBackgroundFailureAsync(
        KafkaDelivery delivery,
        Exception exception,
        CancellationToken bound = default)
    {
        var callback = _subscriberOptions.OnBackgroundFailure;
        if (callback is null)
            return false;

        var isWaitedFor = !bound.IsCancellationRequested;

        Task pending;
        try
        {
            pending = callback(new KafkaBackgroundFailureContext(
                delivery.Topic,
                _consumerGroup,
                _role.ToString(),
                delivery.Partition,
                delivery.Offset,
                delivery.CorrelationId,
                exception)).AsTask();
        }
        catch (Exception callbackException)
        {
            LogCallbackFailure(callbackException, delivery);
            return false;
        }

        if (bound.CanBeCanceled && !pending.IsCompleted)
        {
            try
            {
                await pending.WaitAsync(bound).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (bound.IsCancellationRequested && !pending.IsCompleted)
            {
                _ = pending.ContinueWith(
                    static task => _ = task.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);

                // Said of the one that was waited for. The ones behind it, which may be a whole queue, are counted.
                if (isWaitedFor)
                {
                    SafeLog.Try((Logger, Delivery: delivery), static state => state.Logger.LogWarning(
                        "Kafka background failure callback for already-committed message {Topic}[{Partition}]@{Offset} did not finish within the stop's drain reserve; it is no longer waited for.",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset));
                }

                return false;
            }
            catch (Exception)
            {
                // The callback's own failure (or a lapse it beat to completion): observed below.
            }
        }

        try
        {
            await pending.ConfigureAwait(false);
            return true;
        }
        catch (Exception callbackException)
        {
            LogCallbackFailure(callbackException, delivery);
            return false;
        }
    }

    private void LogCallbackFailure(Exception callbackException, KafkaDelivery delivery)
        => SafeLog.Try((Logger, Error: callbackException, Delivery: delivery), static state => state.Logger.LogError(
            state.Error,
            "Kafka background failure callback failed for already-committed message {Topic}[{Partition}]@{Offset}.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset));
}

/// <summary>
/// Ack-after-handler mode. A message's handler is started the moment it is consumed and awaited
/// inline for up to <see cref="KafkaSubscriberOptions.DetachHandlerAfter"/>; a handler still
/// running past that is <em>detached</em>: its partition is paused (Kafka's own ordering primitive
/// — nothing for it is fetched, nothing is buffered in-process), the handler and its retry ladder
/// run on, and the poll thread returns to polling. So a handler may take longer than
/// <c>max.poll.interval.ms</c> without costing the consumer its place in the group, and it holds up
/// no other partition.
/// <para>
/// The response subscriber does not wait at all. Most of a response's handling is waiting for its waiter to
/// confirm it, and responses to different waits do not depend on each other, so its handlers are detached at
/// once and the partitions work side by side. A confirmation is often quicker than a pause: the client throws
/// away what it has fetched, and takes about half a second to fetch again. So the partition stays open, and its
/// next responses wait here behind the one that is being handled. It is paused when so many of them wait
/// (<see cref="MaxHeldResponses"/>) that they last for longer than a fetch, or once a handler has run for
/// <see cref="KafkaSubscriberOptions.DetachHandlerAfter"/>.
/// </para>
/// <para>
/// The consumer is touched only from the poll thread: detached handlers never store offsets or
/// resume partitions themselves. The poll loop calls <see cref="SettleCompleted"/> every tick,
/// which observes finished handlers exactly as the inline path would — success stores the offset,
/// cancellation leaves it unstored for redelivery — then starts the next message held for the
/// partition, or resumes it. A stop goes on like that, with the assignment paused and nothing new
/// started, until the last handler that still owns its partition has settled
/// (<see cref="CanLeaveGroup"/>): the member keeps its place in the group's rebalances meanwhile, and
/// the consumer's close commits what was finished, so a routine stop does not redeliver it. A handler
/// whose partition has gone to another member does not keep this one in the group, but the subscriber's
/// stop waits for it all the same (<see cref="ReleasedKafkaHandlers"/>).
/// </para>
/// <para>
/// A message that cannot be dead-lettered stalls its own partition and nothing else (see
/// <see cref="BuryUntilWrittenAsync"/>). Its burial is retried in place while the partition stays
/// detached, so its offset is never stored, nothing later of the partition is committed past it,
/// and the other partitions keep flowing. Faulting the subscriber instead would rebuild the
/// consumer once per attempt, and a handler on another partition that outlives one such cycle
/// would be abandoned and started again in every one of them — several copies at once, none of
/// them ever settled.
/// </para>
/// </summary>
internal sealed class AwaitingKafkaMessageDispatcher : KafkaMessageDispatcher
{
    /// <summary>
    /// How long a stopping member stays for a handler of which it is not settled whether its partition is
    /// its own again: from the partition's return, for the first message that tells; and for one that has
    /// finished, also for the end of a rebalance that is still under way. Neither need ever come: the
    /// member that had the partition in between may have finished everything in it, and no broker may be
    /// there to end the rebalance. Never counted from the stop, because a rebalance can begin at any time
    /// during it. Giving up costs at most a second run of that handler's message.
    /// </summary>
    internal static readonly TimeSpan UndecidedPartitionWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How many responses of one partition may wait in this process behind the one that is being handled, and how
    /// many characters of payload they may have together. A paused partition fetches again as soon as half of that
    /// is left, so that it does not run dry before the next ones arrive.
    /// </summary>
    internal const int MaxHeldResponses = 1_000;
    internal const int MaxHeldCharacters = 1_000_000;

    /// <summary>What a pause costs its partition: the client takes from a tenth of a second to a whole one to fetch again.</summary>
    private static readonly TimeSpan FetchAfterPause = TimeSpan.FromMilliseconds(500);

    /// <summary>The least time over which the pace of a partition's handlers is judged.</summary>
    private static readonly TimeSpan ShortestPaceCheck = TimeSpan.FromMilliseconds(20);

    /// <summary>How long a rebalance waits for the responses that are being handled.</summary>
    private static readonly TimeSpan LongestWaitBeforeRevoke = TimeSpan.FromSeconds(1);

    /// <summary>How soon the poll thread notices that the message it waits for has begun to pause.</summary>
    private static readonly TimeSpan LookForAPause = TimeSpan.FromMilliseconds(10);

    /// <summary>The longest that the poll thread looks for the end of a handler without asking the client for messages.</summary>
    private static readonly TimeSpan LongestWaitForAHandler = TimeSpan.FromMilliseconds(5);

    /// <summary>
    /// How often the poll thread asks whether messages wait behind durable flows that only wait. One that was there the last time
    /// has waited for as long as this, and the log says so, <see cref="BetweenWarnings"/> at most.
    /// </summary>
    private static readonly TimeSpan BetweenLooksBehindFlows = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan BetweenWarnings = TimeSpan.FromHours(1);

    /// <summary>The longest that one such look may keep the poll thread from the client.</summary>
    private static readonly TimeSpan LongestLookBehindFlows = TimeSpan.FromSeconds(1);

    private readonly TimeSpan _detachAfter;
    private readonly TimeSpan _inlineWait;

    /// <summary>Whether a partition stays open behind a detached handler, up to the limits above.</summary>
    private readonly bool _holdsAhead;

    /// <summary>
    /// Whether a message waits behind a handler that has not run for long, as of the last <see cref="SettleCompleted"/>.
    /// </summary>
    private bool _somethingWaits;

    /// <summary>Set by every detached handler that ends. Wakes the poll thread, which starts what waits behind it.</summary>
    private readonly ManualResetEventSlim _handlerEnded = new();
    private readonly TimeSpan _faultDrainTimeout;
    private readonly string _topic;
    private readonly ReleasedKafkaHandlers _released;

    // Poll-thread-only: the loop is the sole caller of Accept/SettleCompleted, and DisposeAsync
    // runs after it has exited. No lock.
    private readonly Dictionary<int, DetachedPartition> _detached = [];

    /// <summary>As of the last <see cref="SettleCompleted"/>; read by whoever measures.</summary>
    private volatile int _waitingFlows;
    private long _lookedBehindFlowsAt;
    private long? _warnedOfFlowsAt;

    /// <summary>
    /// Partitions whose message was handed back by the flow engine because the host is stopping
    /// (<see cref="DurableFlowInterruptedException"/>). Their offset is left unstored and the
    /// partition stays paused: storing any LATER offset of the partition would commit past the
    /// handed-back message (Kafka commits a position), so nothing more of it is settled until the
    /// subscriber stops. Poll-thread-only, like <see cref="_detached"/>.
    /// </summary>
    private readonly HashSet<int> _handedBack = [];

    /// <summary>Runs the AwaitingKafkaMessageDispatcher operation.</summary>
    public AwaitingKafkaMessageDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        IKafkaConsumerClient consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions transportOptions,
        KafkaSubscriberOptions subscriberOptions,
        ILogger logger,
        string topic,
        string consumerGroup,
        KafkaSubscriberRole role,
        WorkerIntakeGate? intakeGate = null,
        Func<CancellationToken, Task>? createTopics = null,
        TimeProvider? clock = null,
        ReleasedKafkaHandlers? released = null,
        ChannelRefusals? refusals = null)
        : base(handler, consumer, producer, transportOptions, subscriberOptions, logger, topic, consumerGroup, role, intakeGate, createTopics, clock, refusals)
    {
        _detachAfter = subscriberOptions.DetachHandlerAfter;
        _holdsAhead = role is KafkaSubscriberRole.ResponseIngress && _detachAfter > TimeSpan.Zero;
        _inlineWait = _holdsAhead ? TimeSpan.Zero : _detachAfter;
        if (_holdsAhead)
            consumer.PartitionsRevoking = SettleBeforeTheyLeave;

        _faultDrainTimeout = subscriberOptions.FaultDrainTimeout;
        _topic = topic;
        _released = released ?? new ReleasedKafkaHandlers(logger);
        _lookedBehindFlowsAt = Clock.GetTimestamp();
    }

    /// <summary>Partitions whose handler is currently detached (test observability).</summary>
    internal int DetachedCount => _detached.Count;

    public override bool HasDetachedWork => _detached.Count > 0;

    /// <inheritdoc />
    public override int WaitingFlows => _waitingFlows;

    /// <summary>
    /// Zero while a message waits behind a handler: nothing can wake the poll thread inside the client, so it only
    /// takes what is there and waits in <see cref="WaitBesideWork"/>, where the handler's end does.
    /// </summary>
    public override TimeSpan PollBesideWork => _somethingWaits ? TimeSpan.Zero : base.PollBesideWork;

    /// <inheritdoc />
    public override void WaitBesideWork()
    {
        if (_somethingWaits)
            _handlerEnded.Wait(LongestWaitForAHandler);
    }

    /// <summary>
    /// Once nothing new is taken, as soon as no handler is left worth staying for. That is ahead of the
    /// subscriber's own stop when there is none, and can be long after it began while one still runs;
    /// the host ends that wait when it no longer waits itself. As of the last <see cref="SettleCompleted"/>.
    /// </summary>
    public override bool CanLeaveGroup
        => IntakeClosed && (HostGaveUp.IsCancellationRequested || !_detached.Values.Any(IsWorthStayingFor));

    /// <summary>
    /// A handler is worth staying for while its offset can still be stored from here, or may yet turn out
    /// to be. One that still runs is worth the whole of a rebalance: this member holds up nobody's
    /// partition meanwhile, and the stop waits for the handler in any case. Judged by what the last tick
    /// noted, so that a handler which ends just now gets its time from the next one on.
    /// </summary>
    private bool IsWorthStayingFor(DetachedPartition work) => work.Situation switch
    {
        { Whereabouts: Whereabouts.Here } => true,
        { Whereabouts: Whereabouts.Elsewhere } => false,
        { Whereabouts: Whereabouts.InRebalance, Ended: false } => true,
        _ => Clock.GetElapsedTime(work.SituationSince) < UndecidedPartitionWait
    };

    /// <summary>Where a handler's partition is, seen from this member.</summary>
    private enum Whereabouts
    {
        /// <summary>Still, or again, the handler's own: its offset can be stored.</summary>
        Here,

        /// <summary>A rebalance took it, and the assignment that ends that rebalance has not arrived.</summary>
        InRebalance,

        /// <summary>Assigned to this member again, but nothing yet tells whether another one has committed past the handler's message.</summary>
        Back,

        /// <summary>
        /// Another member has it. The offset could then be stored from here only if a later rebalance
        /// brought the partition back, which is not worth staying in the group for.
        /// </summary>
        Elsewhere
    }

    private Whereabouts WhereaboutsOf(DetachedPartition work)
        => !IsOrphaned(work) ? Whereabouts.Here
            : Consumer.IsRebalancing ? Whereabouts.InRebalance
            : Consumer.HasMovedAway(work.Delivery.Topic, work.Delivery.Partition) ? Whereabouts.Elsewhere
            : Whereabouts.Back;

    /// <summary>Notes when a handler's situation last changed: <see cref="UndecidedPartitionWait"/> counts from there.</summary>
    private void NoteSituation(DetachedPartition work)
    {
        var situation = (WhereaboutsOf(work), Consumer.GetAssignmentGeneration(work.Delivery.Topic, work.Delivery.Partition), work.Settlement.IsCompleted);
        if (situation == work.Situation)
            return;

        work.Situation = situation;
        work.SituationSince = Clock.GetTimestamp();
    }

    /// <summary>Handles the delivered message inline through to the offset store (the unit-test and inline-path contract).</summary>
    public override async Task HandleAsync(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
    {
        await SettleAsync(delivery, new MessageClaim(), subscriberCancellationToken).ConfigureAwait(false);
        StoreOffsetAfterSettlement(delivery);
    }

    /// <inheritdoc />
    public override void Accept(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
    {
        if (SkipHandedBackPartition(delivery.Partition, delivery.Offset))
            return;

        if (TryHoldBehindDetached(delivery.Partition, HeldMessage.For(delivery)))
            return;

        // Started on the pool, not inline: the inline wait below is a real bound on the poll
        // thread's gap even for a handler whose synchronous prefix is long.
        var claim = new MessageClaim();
        var settlement = Task.Run(() => SettleAsync(delivery, claim, subscriberCancellationToken), CancellationToken.None);
        SettleInlineOrDetach(delivery, settlement, claim, subscriberCancellationToken);
    }

    /// <summary>
    /// Waits for a settlement that has just been started — a handler, or a malformed message's
    /// burial — and settles it in place; one still running when the inline budget is spent, or
    /// pausing before its next attempt, is detached, with its partition paused unless it is a
    /// response's, and the poll thread goes back to polling. A response has no inline budget.
    /// </summary>
    private void SettleInlineOrDetach(KafkaDelivery delivery, Task settlement, MessageClaim claim, CancellationToken subscriberCancellationToken)
    {
        if (WaitInline(settlement, claim))
        {
            if (settlement.IsCanceled)
            {
                // A stop — this subscriber's own, or the flow engine's host-stop hand-back, which
                // arrives while this subscriber's token may still be live. Not a failure to retry
                // or bury, and never a skip: the offset stays unstored and the partition parked.
                HandBack(delivery.Partition, delivery.Offset, held: null);
                return;
            }

            // The fast path: settle in place and consume the next message.
            settlement.GetAwaiter().GetResult();
            StoreOffsetAfterSettlement(delivery);
            return;
        }

        // Read only now, for a handler that detaches — the fast path above never needs it — and
        // still the generation the message was consumed under: rebalance callbacks run only inside
        // Consume, which the poll thread has not called since.
        var generation = Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition);
        var work = new DetachedPartition(delivery, settlement, claim, subscriberCancellationToken, generation, Clock.GetTimestamp());
        Detach(work);
        if (!_holdsAhead)
            PauseBehindLongHandler(work);
    }

    private void Detach(DetachedPartition work)
    {
        _detached[work.Delivery.Partition] = work;
        _ = work.Settlement.ContinueWith(
            static (_, handlerEnded) => ((ManualResetEventSlim)handlerEnded!).Set(),
            _handlerEnded,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private void PauseBehindLongHandler(DetachedPartition work)
    {
        Pause(work);
        SafeLog.Try((Logger, work.Delivery, DetachAfter: _detachAfter), static state => state.Logger.LogDebug(
            "Kafka message {Topic}[{Partition}]@{Offset} is not settled yet: its handler has been running for {DetachAfter}, or it waits for its next attempt. Its partition is paused, and polling goes on with the others.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset,
            state.DetachAfter));
    }

    /// <summary>Pauses the partition of a detached handler that this member still has.</summary>
    private void Pause(DetachedPartition work)
    {
        PausePartition(work.Delivery.Partition);
        work.Paused = true;
    }

    /// <inheritdoc />
    public override void AcceptUnprocessable(KafkaIncomingMessage message, Exception failure, CancellationToken subscriberCancellationToken)
    {
        if (SkipHandedBackPartition(message.Partition, message.Offset))
            return;

        // Same rule as a valid delivery for the partition: the message consumed before it is
        // still being handled, so this one waits its turn. Settling it now would store — and
        // let the auto-committer commit — an offset PAST the unfinished message. A crash after
        // that commit would skip the unfinished message for good, and the dead-letter copy this
        // discard produces is of the malformed record, not of the work that is lost. Held, it
        // is buried and its offset stored in order, once the handler settles.
        if (TryHoldBehindDetached(message.Partition, HeldMessage.Unprocessable(message, failure)))
        {
            SafeLog.Try((Logger, Message: message), static state => state.Logger.LogDebug(
                "Kafka message {Topic}[{Partition}]@{Offset} could not be parsed into a delivery and is held behind the partition's detached handler; it is dead-lettered in order once that handler settles.",
                state.Message.Topic,
                state.Message.Partition,
                state.Message.Offset));
            return;
        }

        // Nothing earlier on the partition is unresolved (every earlier message settled inline
        // or would be in _detached), so its turn has come. Buried like a handler runs — inline
        // while that is quick, detached past the budget — so a dead-letter topic that does not
        // answer holds up this partition and not the poll thread.
        var claim = new MessageClaim();
        var burial = Task.Run(() => BuryUnprocessableAsync(message, failure, claim, subscriberCancellationToken), CancellationToken.None);
        SettleInlineOrDetach(StandInFor(message), burial, claim, subscriberCancellationToken);
    }

    /// <summary>
    /// A message for a partition whose earlier message was handed back at host stop: dropped
    /// unsettled (offset unstored, so it redelivers with the partition) and the pause re-asserted
    /// — a rebalance hands a partition back with its pause state reset.
    /// </summary>
    private bool SkipHandedBackPartition(int partition, long offset)
    {
        if (!_handedBack.Contains(partition))
            return false;

        PausePartition(partition);
        SafeLog.Try((Logger, Topic: _topic, Partition: partition, Offset: offset), static state => state.Logger.LogDebug(
            "Kafka message {Topic}[{Partition}]@{Offset} is left unsettled: an earlier message of the partition was handed back because the host is stopping.",
            state.Topic,
            state.Partition,
            state.Offset));
        return true;
    }

    /// <summary>
    /// Holds <paramref name="message"/> behind the partition's detached handler when that handler
    /// still owns the partition (<see cref="StillOwnsPartition"/>): a second copy of the same
    /// message must not run alongside the first. Without such a handler the message is settled
    /// normally.
    /// </summary>
    private bool TryHoldBehindDetached(int partition, HeldMessage message)
    {
        if (!_detached.TryGetValue(partition, out var inFlight) || !StillOwnsPartition(inFlight, message.Offset))
            return false;

        // A message for a partition whose handler is still running: the partition is open behind a
        // response, a rebalance handed it back with its pause reset (the consumer adapter lifts it on
        // every revoke), or the client delivered a message it had fetched before the pause. Hold it
        // behind the running one — the partition's order is the contract — and pause the partition as
        // soon as no more may wait; the hold is therefore bounded, never a queue that grows.
        inFlight.Hold(message);
        if (!_holdsAhead)
            Pause(inFlight);
        else
            PauseWhenFullUnlessQuick(partition);

        return true;
    }

    /// <summary>
    /// A partition of which as much waits here as may is paused, so that it does not hold up the others. Unless its
    /// handlers are so quick that they would be done with what is left when it fetches again (half of the waiting
    /// ones, and the one in hand) before the client has the next ones: then the poll thread waits for them, and takes
    /// the messages at their pace. That is judged by the last second or so, not by a moment in which the machine was
    /// busy with something else.
    /// </summary>
    private void PauseWhenFullUnlessQuick(int partition)
    {
        while (_detached.TryGetValue(partition, out var work) && !work.Paused && work.HoldsAtLeast(MaxHeldResponses, MaxHeldCharacters))
        {
            var busyFor = Clock.GetElapsedTime(work.BusySince);
            var left = (work.HeldCount / 2) + 1;
            if (busyFor >= ShortestPaceCheck && work.HandledSince * (FetchAfterPause / busyFor) <= left)
            {
                Pause(work);
                return;
            }

            if (busyFor > 2 * FetchAfterPause)
                work.ForgetHalfOfItsPace(Clock.GetTimestamp());

            _handlerEnded.Wait(LongestWaitForAHandler);
            SettleCompleted();
        }
    }

    /// <inheritdoc />
    public override void BeginStop(CancellationToken hostGaveUp)
    {
        base.BeginStop(hostGaveUp);

        // The stop pauses the whole assignment. Only a partition that is paused on its own as well comes back
        // from a rebalance with its first message, which tells whether the handler running on it still owns it.
        foreach (var work in _detached.Values)
        {
            if (!work.Paused && !IsOrphaned(work))
                Pause(work);
        }
    }

    /// <inheritdoc />
    public override void ObserveUnsettled(KafkaIncomingMessage message)
    {
        // Not held: nothing held is started once host stop has begun. The partition is paused on its
        // own again, though, whatever the stop's assignment-wide pause covers: only then does it come
        // back fetching from the NEXT rebalance, and the replicas of one deploy cause one each.
        if (_detached.TryGetValue(message.Partition, out var inFlight) && StillOwnsPartition(inFlight, message.Offset))
            Pause(inFlight);
    }

    /// <summary>
    /// Whether a detached handler still owns its partition, judged by the <paramref name="offset"/> of
    /// a message consumed from it. It does as long as the partition was not revoked. One whose
    /// partition was revoked since it detached is judged by the first message of the new
    /// assignment, which starts at the group's committed offset: one PAST the handler's message
    /// means another member committed past it, so the handler is orphaned — its offset can never be
    /// stored (that would rewind the group), and it runs on unobserved by the consumer, however long
    /// it still takes. One AT OR BEFORE it means nobody moved past it — an eager rebalance revokes
    /// every partition and typically hands most straight back — so the handler is re-adopted into
    /// the current assignment, unless it has given its message up while another member had the
    /// partition (<see cref="MessageClaim"/>): then the copy that has just arrived is run instead.
    /// </summary>
    private bool StillOwnsPartition(DetachedPartition inFlight, long offset)
    {
        var partition = inFlight.Delivery.Partition;
        var generation = Consumer.GetAssignmentGeneration(inFlight.Delivery.Topic, partition);
        if (generation == inFlight.Generation)
            return true;

        var committedPast = offset > inFlight.Delivery.Offset;
        if (committedPast || !inFlight.Claim.TryTakeBack())
        {
            _detached.Remove(partition);
            ObserveOrphaned(inFlight, committedPast);
            return false;
        }

        inFlight.Generation = generation;
        inFlight.Paused = false; // lifted by the revoke
        SafeLog.Try((Logger, Topic: _topic, Partition: partition, Offset: offset, RunningOffset: inFlight.Delivery.Offset), static state => state.Logger.LogDebug(
            "Kafka partition {Topic}[{Partition}] came back to this consumer at offset {Offset}, at or before its detached handler @{RunningOffset}; the handler keeps the partition, and no second copy of its message is started.",
            state.Topic,
            state.Partition,
            state.Offset,
            state.RunningOffset));
        return true;
    }

    /// <summary>Whether the partition was revoked (or lost) since <paramref name="work"/> detached.</summary>
    private bool IsOrphaned(DetachedPartition work)
        => Consumer.GetAssignmentGeneration(work.Delivery.Topic, work.Delivery.Partition) != work.Generation;

    /// <summary>
    /// Ends a settlement that was stopped rather than finished: the offset stays unstored, the
    /// messages held behind it are dropped unstarted (their offsets unstored too), and the
    /// partition stays paused and parked for the rest of this consumer's life — the host is
    /// stopping, and storing any later offset of the partition would commit past this message.
    /// </summary>
    private void HandBack(int partition, long offset, Queue<HeldMessage>? held)
    {
        _handedBack.Add(partition);
        PausePartition(partition);
        SafeLog.Try((Logger, Topic: _topic, Partition: partition, Offset: offset, Held: held), static state => state.Logger.LogInformation(
            "Kafka message {Topic}[{Partition}]@{Offset} was handed back because the host is stopping; its offset is left unstored and the partition parked{Held}, so the message redelivers after the restart.",
            state.Topic,
            state.Partition,
            state.Offset,
            state.Held is { Count: > 0 } ? $" ({state.Held.Count} message(s) held behind it are left unsettled too)" : string.Empty));
    }

    /// <inheritdoc />
    public override void SettleCompleted()
    {
        _somethingWaits = false;
        _handlerEnded.Reset(); // before the look at the handlers: one that ends during it ends the next wait at once
        if (_detached.Count == 0)
        {
            _waitingFlows = 0;
            return;
        }

        List<int>? finished = null;
        var waitingFlows = 0;
        foreach (var (partition, work) in _detached)
        {
            NoteSituation(work);
            var takesLong = Clock.GetElapsedTime(work.DetachedAt) >= _detachAfter;
            _somethingWaits |= !takesLong && work.Held is { Count: > 0 };
            if (work.Settlement.IsCompleted)
                (finished ??= []).Add(partition);
            else if (work.Situation.Whereabouts is Whereabouts.Elsewhere)
                work.Claim.PartitionLeft();
            else if (takesLong && !work.Paused && work.Situation.Whereabouts is Whereabouts.Here)
                PauseBehindLongHandler(work); // a response's partition, which was left open at first

            if (work.OnlyWaits)
                waitingFlows++;
        }

        _waitingFlows = waitingFlows;
        if (waitingFlows > 0)
            WarnWhenMessagesWaitBehindFlows();

        if (finished is null)
            return;

        foreach (var partition in finished)
        {
            var work = _detached[partition];

            // During a host stop a handler that has succeeded keeps its offset for as long as this
            // member is in the group, wherever its partition is. The replicas of one deploy leave one
            // after the other, and each departure makes the default (eager) assignor revoke every
            // partition and deal them all out again: one is away for a moment, or goes to another
            // replica that is stopping too, starts nothing, and gives it up when it leaves in its turn.
            // Forgotten meanwhile, a finished job would run again after the deploy. Its partition's
            // first message judges it if the partition returns; nothing waits for that (CanLeaveGroup).
            if (IntakeClosed && work.Settlement.IsCompletedSuccessfully && IsOrphaned(work))
                continue;

            // Removed BEFORE it is observed: a settlement that throws faults the poll loop, and the
            // entry must not be settled a second time by disposal.
            _detached.Remove(partition);

            if (IsOrphaned(work))
            {
                // Its partition moved away (and may have come back) while it ran, and no message of
                // a new assignment re-adopted it: never store its offset, never start what was held
                // behind it — the partition's current owner re-consumes all of it from the group's
                // committed offset.
                ObserveOrphaned(work);
                continue;
            }

            if (work.Settlement.IsCanceled)
            {
                HandBack(partition, work.Delivery.Offset, work.Held);
                continue;
            }

            work.Settlement.GetAwaiter().GetResult();
            StoreOffsetAfterSettlement(work.Delivery);
            ContinueHeld(work);
        }
    }

    /// <summary>
    /// A flow that waits holds its partition, for days perhaps, and nothing else shows that jobs pile up behind it: no handler
    /// fails, and what is behind it is never fetched. So the brokers are asked for the end of these partitions now and then.
    /// </summary>
    private void WarnWhenMessagesWaitBehindFlows()
    {
        if (IntakeClosed || Clock.GetElapsedTime(_lookedBehindFlowsAt) < BetweenLooksBehindFlows)
            return;

        var began = Clock.GetTimestamp();
        _lookedBehindFlowsAt = began;
        var heldUp = new List<int>();
        var behind = 0L;
        foreach (var (partition, work) in _detached)
        {
            if (!work.OnlyWaits)
            {
                work.HadMessagesBehind = false;
                continue;
            }

            // Without an answer the next question would take as long. The rest is looked at in a minute.
            if (Clock.GetElapsedTime(began) >= LongestLookBehindFlows || Consumer.GetEndOffset(_topic, partition) is not { } end)
                break;

            var waiting = end - work.Delivery.Offset - 1;
            if (waiting > 0 && work.HadMessagesBehind)
            {
                heldUp.Add(partition);
                behind += waiting;
            }

            work.HadMessagesBehind = waiting > 0;
        }

        if (heldUp.Count == 0 || (_warnedOfFlowsAt is { } last && Clock.GetElapsedTime(last) < BetweenWarnings))
            return;

        _warnedOfFlowsAt = Clock.GetTimestamp();
        SafeLog.Try((Logger, Waiting: _waitingFlows, Topic: _topic, HeldUp: heldUp, Behind: behind), static state => state.Logger.LogWarning(
            "{Waiting} durable flow(s) wait in this process, each with a partition of {Topic}, whose messages Kafka settles only in their order. Up to {Behind} message(s) have been waiting behind them, some for more than a minute, in partition(s) {Partitions}. They are handled once the flow in front goes on or makes room. Give the topic more partitions, or set {Option} so that timers make room; a flow that waits long for an answer holds its partition in any case. Logged once an hour at most.",
            state.Waiting,
            state.Topic,
            state.Behind,
            string.Join(", ", state.HeldUp.Order()),
            $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.MaxInProcessParkDuration)}"));
    }

    /// <summary>
    /// A rebalance is about to take <paramref name="partitions"/> away. The response that each is at is handled
    /// again by the next owner, unless its offset is stored before that. Most are done in a moment, so they get
    /// it; the whole group waits meanwhile, so one that takes longer does not. Never throws: whatever has not
    /// succeeded by then is left to the next tick.
    /// </summary>
    private void SettleBeforeTheyLeave(IReadOnlyList<int> partitions)
    {
        var began = Clock.GetTimestamp();
        foreach (var partition in partitions)
        {
            if (!_detached.TryGetValue(partition, out var work) || IsOrphaned(work))
                continue;

            var left = LongestWaitBeforeRevoke - Clock.GetElapsedTime(began);
            if (left > TimeSpan.Zero && Clock.GetElapsedTime(work.DetachedAt) < _detachAfter)
                Task.WhenAny(work.Settlement).Wait(left);

            if (!work.Settlement.IsCompletedSuccessfully)
                continue;

            _detached.Remove(partition);
            StoreOffsetAfterSettlement(work.Delivery);
        }
    }

    /// <summary>
    /// Works through the messages held behind a settled handler, in consumption order: one at or
    /// below the settled offset is a redelivery of work this consumer has already settled (a
    /// re-adopting assignment re-fetched from the group's committed offset) and is dropped; the
    /// first one left is started detached — a valid delivery's handler, or an unprocessable one's
    /// burial (its turn has come — never ahead of the handler it was consumed behind; the poll
    /// thread stores its offset once the burial settles) — with the rest still held behind it (a paused
    /// partition stays paused, on the response subscriber until half of the hold is done); an empty hold
    /// resumes the partition. Once host stop has begun
    /// (<see cref="KafkaMessageDispatcher.IntakeClosed"/>) nothing held is started: the rest is
    /// left unsettled and the partition paused.
    /// </summary>
    private void ContinueHeld(DetachedPartition settled)
    {
        var (partition, settledOffset) = (settled.Delivery.Partition, settled.Delivery.Offset);
        var subscriberCancellationToken = settled.SubscriberCancellationToken;
        while (settled.Held is { Count: > 0 } held)
        {
            if (IntakeClosed)
            {
                // Received before host stop began but not started: started now, a flow wake-up only
                // runs into the stopping host's hand-back, and any job holds the graceful stop
                // (which waits for detached handlers). Left unsettled — offsets unstored, and
                // nothing later of the partition is taken any more — they redeliver to the
                // partition's next owner.
                SafeLog.Try((Logger, Topic: _topic, Partition: partition, held.Count, SettledOffset: settledOffset), static state => state.Logger.LogInformation(
                    "{Count} Kafka message(s) held behind {Topic}[{Partition}]@{SettledOffset} are left unsettled and not started: the host is stopping, so the partition's next owner redelivers them.",
                    state.Count,
                    state.Topic,
                    state.Partition,
                    state.SettledOffset));
                return;
            }

            var next = settled.TakeHeld();
            if (next.Offset <= settledOffset)
            {
                SafeLog.Try((Logger, Topic: _topic, Partition: partition, next.Offset, SettledOffset: settledOffset), static state => state.Logger.LogDebug(
                    "Kafka message {Topic}[{Partition}]@{Offset} is a redelivery of work this consumer already settled (up to @{SettledOffset}); dropped.",
                    state.Topic,
                    state.Partition,
                    state.Offset,
                    state.SettledOffset));
                continue;
            }

            // An unprocessable message's burial runs detached too, like a handler, and settles on a later
            // tick: on the poll thread, a few slow produces back to back would overrun max.poll.interval.ms.
            var claim = new MessageClaim();
            var delivery = next.Delivery ?? StandInFor(next.Message!);
            var settlement = next.Delivery is not null
                ? Task.Run(() => SettleAsync(delivery, claim, subscriberCancellationToken), CancellationToken.None)
                : Task.Run(() => BuryUnprocessableAsync(next.Message!, next.Failure!, claim, subscriberCancellationToken), CancellationToken.None);
            var generation = Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition);
            var work = new DetachedPartition(delivery, settlement, claim, subscriberCancellationToken, generation, Clock.GetTimestamp());
            work.TakeOver(settled);
            Detach(work);
            if (_holdsAhead && work.Paused && !work.HoldsAtLeast((MaxHeldResponses / 2) + 1, (MaxHeldCharacters / 2) + 1))
            {
                ResumePartition(partition);
                work.Paused = false;
            }

            return;
        }

        // Once host stop has begun the partition stays paused: nothing more of it is taken.
        if (!IntakeClosed && (settled.Paused || !_holdsAhead))
            ResumePartition(partition);
    }

    /// <summary>
    /// The coordinates of an unprocessable message, as the delivery its detached burial is tracked
    /// under (only its topic, partition and offset are read: for the offset store, the partition's
    /// order and the logs).
    /// </summary>
    private static KafkaDelivery StandInFor(KafkaIncomingMessage message)
        => new(message.Topic, message.Partition, message.Offset, string.Empty, null, message.Headers);

    /// <summary>
    /// The poll loop has exited. After a stop it left only once no handler was worth staying for, so
    /// there is nothing to wait for here. When a poll failed while the stop was waiting, the handlers
    /// still run — the handler takes no cancellation token the ingress would honor — and each is
    /// settled exactly as the poll thread would have: an offset stored here is committed by the
    /// consumer close that follows. That wait ends when the host no longer waits for the stop. Messages
    /// still held behind a detached handler are dropped unstarted: their offsets are unstored, so they
    /// redeliver.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        if (_detached.Count == 0)
            return;

        // A handler whose partition was revoked is not waited for (see SettleAfterLoopExitAsync).
        var waitedFor = _detached.Values.Count(work => !IsOrphaned(work));
        if (waitedFor > 0 && !HostGaveUp.IsCancellationRequested)
        {
            SafeLog.Try((Logger, WaitedFor: waitedFor, Topic: _topic), static state => state.Logger.LogInformation(
                "Waiting for {Count} detached Kafka handler(s) on {Topic} to settle before the consumer closes.",
                state.WaitedFor,
                state.Topic));
        }

        // In the order they finish, not the order they were detached. The host's shutdown budget can
        // end this wait at any moment, and a handler that had long finished behind one that had not
        // would then lose its offset and run again after the restart. A stored offset is safe
        // from here on: the client's commit timer flushes it even if the close is never reached.
        while (_detached.Count > 0)
        {
            foreach (var (partition, work) in _detached.ToArray())
            {
                if (!work.Settlement.IsCompleted && !IsOrphaned(work))
                    continue;

                _detached.Remove(partition);
                await SettleAfterLoopExitAsync(work).ConfigureAwait(false);
            }

            if (_detached.Count == 0)
                return;

            try
            {
                await Task.WhenAny(_detached.Values.Select(static work => work.Settlement)).WaitAsync(HostGaveUp).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                AbandonRunningHandlers();
                return;
            }
        }
    }

    /// <summary>
    /// The host no longer waits for the stop, so the process is about to end. The consumer closes now:
    /// left to that end, it would keep its partitions for a whole session time-out more.
    /// </summary>
    private void AbandonRunningHandlers()
    {
        foreach (var work in _detached.Values)
            ObserveOutcome(work, "Abandoned", "after its subscriber had stopped waiting for it", "its offset was never stored, so the partition's next owner redelivers the message");

        _detached.Clear();
        _released.Abandon();
    }

    /// <summary>
    /// The poll loop FAILED and the consumer is about to be closed and rebuilt. Waits at most
    /// <see cref="KafkaSubscriberOptions.FaultDrainTimeout"/> for the detached handlers: those
    /// that settled get their offsets stored, exactly as the poll thread would have (the close
    /// that follows commits them); the rest are abandoned — offsets unstored, so their messages
    /// redeliver on the rebuilt consumer while the abandoned handler may still be running — and
    /// observed, so each one's eventual outcome is logged instead of vanishing. Messages held
    /// behind a detached handler are dropped unstarted, as on a stop. Without the bound one long
    /// handler (a durable-flow step awaiting a remote response) would hold the rebuild for its
    /// whole duration: a single consumer error would disable every partition of the subscriber
    /// for as long as that step takes, and the configured retry policy would never run.
    /// </summary>
    public override async ValueTask TeardownAfterFaultAsync()
    {
        if (_detached.Count == 0)
            return;

        SafeLog.Try(() => Logger.LogInformation(
            "Kafka poll loop for {Topic} failed with {Count} detached handler(s) still running; waiting up to {FaultDrainTimeout} for them before the consumer is rebuilt.",
            _topic,
            _detached.Count,
            _faultDrainTimeout));

        if (_faultDrainTimeout > TimeSpan.Zero)
        {
            var settlements = new Task[_detached.Count];
            var index = 0;
            foreach (var work in _detached.Values)
                settlements[index++] = work.Settlement;

            try
            {
                await Task.WhenAll(settlements).WaitAsync(_faultDrainTimeout).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // A timeout, or a settlement that faulted or was canceled: each one is observed
                // individually below.
            }
        }

        foreach (var (partition, work) in _detached.ToArray())
        {
            _detached.Remove(partition);
            if (work.Settlement.IsCompleted)
            {
                await SettleAfterLoopExitAsync(work).ConfigureAwait(false);
                continue;
            }

            SafeLog.Try((Logger, work.Delivery, FaultDrainTimeout: _faultDrainTimeout), static state => state.Logger.LogWarning(
                "Abandoning detached Kafka handler for {Topic}[{Partition}]@{Offset}: still running {FaultDrainTimeout} after the poll loop failed. Its offset is left unstored, so the message redelivers on the rebuilt consumer — possibly while this handler is still running; its outcome is logged when it settles.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                state.FaultDrainTimeout));
            ObserveOutcome(work, "Abandoned", "after the consumer it was consumed on was rebuilt", "its offset was never stored, so the message redelivers on the rebuilt consumer");
        }
    }

    /// <summary>
    /// Settles a detached handler after the poll loop has exited (a stop, or a fault whose budget
    /// it finished within): its offset is stored for the consumer close to commit, a cancellation
    /// or failure leaves it unstored so the message redelivers.
    /// </summary>
    private async Task SettleAfterLoopExitAsync(DetachedPartition work)
    {
        if (IsOrphaned(work))
        {
            // Its partition was revoked while it ran: there is no offset of ours to store, so the
            // consumer's close does not wait for it. The subscriber's stop does, after that.
            ObserveOrphaned(work);
            return;
        }

        try
        {
            await work.Settlement.ConfigureAwait(false);
            StoreOffsetAfterSettlement(work.Delivery);
        }
        catch (OperationCanceledException)
        {
            SafeLog.Try((Logger, work.Delivery), static state => state.Logger.LogInformation(
                "Detached Kafka handler for {Topic}[{Partition}]@{Offset} was canceled by the stop; its offset is left unstored and the message redelivers.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset));
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger, Error: ex, work.Delivery), static state => state.Logger.LogError(
                state.Error,
                "Detached Kafka handler for {Topic}[{Partition}]@{Offset} failed while the subscriber was stopping; its offset is left unstored and the message redelivers.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset));
        }
    }

    /// <summary>
    /// Logs the eventual outcome of a handler whose partition was revoked while it ran. Like an
    /// abandoned one it never touches the consumer: the message belongs to the partition's current
    /// owner, which re-consumes it from the group's committed offset — storing this one's offset
    /// would rewind that owner's commits. <paramref name="committedPast"/>: the new assignment
    /// started past the message — the group has already committed past it, so nobody re-consumes it.
    /// </summary>
    private void ObserveOrphaned(DetachedPartition work, bool committedPast = false)
    {
        SafeLog.Try((Logger, work.Delivery, CommittedPast: committedPast), static state =>
        {
            if (state.CommittedPast)
            {
                state.Logger.LogInformation(
                    "Detached Kafka handler for {Topic}[{Partition}]@{Offset} outlived its partition's assignment (a rebalance revoked it) and the group has already committed past its message; its offset will not be stored and nothing is held behind it — the message is not redelivered.",
                    state.Delivery.Topic,
                    state.Delivery.Partition,
                    state.Delivery.Offset);
            }
            else
            {
                state.Logger.LogInformation(
                    "Detached Kafka handler for {Topic}[{Partition}]@{Offset} outlived its partition's assignment (a rebalance revoked it); its offset will not be stored and nothing is held behind it — the partition's current owner redelivers the message.",
                    state.Delivery.Topic,
                    state.Delivery.Partition,
                    state.Delivery.Offset);
            }
        });

        ObserveOutcome(
            work,
            "Orphaned",
            "after a rebalance revoked its partition",
            committedPast
                ? "the group had already committed past the message, so it is not redelivered"
                : "its offset was never stored, so the partition's current owner redelivers the message");
    }

    /// <summary>
    /// Logs the eventual outcome of a handler this member no longer settles: a rebalance took its
    /// partition, or it outlived the time a fault or the host gave it. It never touches the consumer,
    /// which is closed by then or no longer holds the partition, so the outcome is informational. It is
    /// not run again here either, nor its message dead-lettered: that is up to whoever gets the
    /// message next (<see cref="MessageClaim"/>). The run under way is still waited for by the
    /// subscriber's stop.
    /// </summary>
    private void ObserveOutcome(DetachedPartition work, string kind, string where, string redelivery)
    {
        work.Claim.Forfeit();
        if (!work.Settlement.IsCompleted)
            _released.Add(work.Settlement, work.Delivery, redelivery);

        _ = work.Settlement.ContinueWith(
            static (settlement, state) =>
            {
                var (logger, delivery, kind, where, redelivery) = ((ILogger, KafkaDelivery, string, string, string))state!;
                var failure = settlement.Exception?.GetBaseException(); // observed whatever the logger does
                try
                {
                    if (settlement.IsCanceled)
                    {
                        logger.LogInformation(
                            "{Kind} Kafka handler for {Topic}[{Partition}]@{Offset} stopped on cancellation {Where}; {Redelivery}.",
                            kind,
                            delivery.Topic,
                            delivery.Partition,
                            delivery.Offset,
                            where,
                            redelivery);
                    }
                    else if (failure is not null)
                    {
                        logger.LogWarning(
                            failure,
                            "{Kind} Kafka handler for {Topic}[{Partition}]@{Offset} failed {Where}; {Redelivery}.",
                            kind,
                            delivery.Topic,
                            delivery.Partition,
                            delivery.Offset,
                            where,
                            redelivery);
                    }
                    else
                    {
                        logger.LogInformation(
                            "{Kind} Kafka handler for {Topic}[{Partition}]@{Offset} completed {Where}; {Redelivery} (handlers are at-least-once).",
                            kind,
                            delivery.Topic,
                            delivery.Partition,
                            delivery.Offset,
                            where,
                            redelivery);
                    }
                }
                catch
                {
                    // The logger is what is failing (SafeLog's rule); the continuation must not fault.
                }
            },
            (Logger, work.Delivery, kind, where, redelivery),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Runs the handler with the in-process retry ladder and, at the delivery cap, the dead-letter
    /// burial — everything but the offset store, which the poll thread performs once this returns.
    /// Returns when the message is settled (handled, or buried — however long the burial takes, see
    /// <see cref="BuryUntilWrittenAsync"/>); throws on cancellation (offset not stored: redelivered
    /// after restart or rebalance), and when the message is no longer this member's to settle
    /// (<paramref name="claim"/>).
    /// </summary>
    private async Task SettleAsync(KafkaDelivery delivery, MessageClaim claim, CancellationToken subscriberCancellationToken)
    {
        var putBack = ReadPutBack(delivery);
        if (SkipsForAnotherGroup(delivery, putBack))
            return;

        claim.ThrowIfGivenUp();
        var attempt = putBack?.Attempts ?? 0;
        var looks = default(EarlyLooks);
        while (true)
        {
            attempt++;
            var began = Clock.GetTimestamp();
            try
            {
                await ExecuteHandlerAsync(delivery, attempt, subscriberCancellationToken, claim.Slot = NewSlot(delivery, attempt)).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (subscriberCancellationToken.IsCancellationRequested || ex is DurableFlowInterruptedException)
            {
                // Offset not stored: the message is redelivered after restart or rebalance. The
                // flow engine's host-stop hand-back is recognized by TYPE: the host fires
                // ApplicationStopping before it stops any hosted service, so it arrives while this
                // subscriber's own token is still live. Treated as a failure, it would run the
                // retry ladder against a stopping host and, past it, dead-letter a flow's only
                // wake-up and store its offset.
                throw;
            }
            catch (Exception ex)
            {
                // A run whose code ended every process it was in has used its attempts up as well, in those processes.
                var usedUp = (ex as DurableFlowGivenUpException)?.Executions;
                var early = IsTooEarly(ex, delivery, putBack, began, ref looks);
                var isLast = usedUp is not null || looks.IsGivenUp || ReachedDeliveryAttempts(attempt);
                if (!early && !looks.IsGivenUp) // whose end has a line of its own
                {
                    // Alerts go by the level. Without a limit no attempt is the last one, so each is an Error.
                    var level = isLast || MaxDeliveryAttempts == 0 ? LogLevel.Error : LogLevel.Warning;
                    SafeLog.Try((Logger, Level: level, Error: ex, Delivery: delivery, Attempt: attempt), static state => state.Logger.Log(
                        state.Level,
                        state.Error,
                        "Kafka message handling failed for {Topic}[{Partition}]@{Offset} (attempt {Attempt}).",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset,
                        state.Attempt));
                }

                claim.ThrowIfGivenUp();
                if (early)
                {
                    attempt--;
                    if (!subscriberCancellationToken.IsCancellationRequested
                        && await PutBackIfDueAsync(delivery, looks.Refused, attempt).ConfigureAwait(false))
                        return;

                    // The partition stays with the message meanwhile, as it would behind the handler itself.
                    await PauseAsync(claim, PauseBeforeNextLook(delivery, ex, looks), subscriberCancellationToken).ConfigureAwait(false);
                    claim.ThrowIfGivenUp();
                    continue;
                }

                if (isLast)
                {
                    // Claims a copy only where one is written: with dead-lettering disabled the
                    // message is discarded (its offset stored, nothing kept), which is an Error.
                    SafeLog.Try((Logger, Error: ex, Delivery: delivery, MaxDeliveryAttempts, TransportOptions.DeadLetterEnabled, looks.IsGivenUp), static state =>
                    {
                        if (state.IsGivenUp)
                        {
                            state.Logger.LogError(
                                state.Error,
                                "The response in Kafka message {Topic}[{Partition}]@{Offset} is given up: no replica could read it for {Limit}, although somebody waits for it. {Outcome}",
                                state.Delivery.Topic,
                                state.Delivery.Partition,
                                state.Delivery.Offset,
                                UnconfirmedResponseWait,
                                state.DeadLetterEnabled ? "It goes to the dead-letter topic." : "Dead-lettering is disabled (DeadLetterEnabled = false), so it is discarded.");
                        }
                        else if (state.DeadLetterEnabled)
                        {
                            state.Logger.LogWarning(
                                state.Error,
                                "Kafka message {Topic}[{Partition}]@{Offset} reached max delivery attempts ({MaxDeliveryAttempts}); producing to dead-letter topic.",
                                state.Delivery.Topic,
                                state.Delivery.Partition,
                                state.Delivery.Offset,
                                state.MaxDeliveryAttempts);
                        }
                        else
                        {
                            state.Logger.LogError(
                                state.Error,
                                "Kafka message {Topic}[{Partition}]@{Offset} reached max delivery attempts ({MaxDeliveryAttempts}); dead-lettering is disabled (DeadLetterEnabled = false), so it is discarded: its offset is stored and no copy is kept.",
                                state.Delivery.Topic,
                                state.Delivery.Partition,
                                state.Delivery.Offset,
                                state.MaxDeliveryAttempts);
                        }
                    });
                    await BuryAtCapAsync(delivery, ex, usedUp ?? attempt, claim, subscriberCancellationToken).ConfigureAwait(false);
                    return;
                }

                // Kafka offsets cannot NACK one message, so retry in-process with backoff. This
                // stalls the message's partition (head-of-line), which is inherent to classic
                // consumer groups — and only that partition.
                await PauseAsync(claim, RetryBackoff(attempt), subscriberCancellationToken).ConfigureAwait(false);
                claim.ThrowIfGivenUp();
                continue;
            }

            // Settlement sits OUTSIDE the handler try (parity with the queued dispatcher and every
            // sibling transport): a StoreOffset failure after a successful handler — routine when a
            // rebalance revoked the partition mid-handler — must not be misread as a handler
            // failure that re-runs, or dead-letters, work that already succeeded.
            NoteHandled(putBack, looks);
            return;
        }
    }

    /// <summary>
    /// What the flow engine has to know of a worker job's delivery, and the poll thread of the run: whether that only waits.
    /// There is one handler per partition, so it has no place to give away. A broker that counts no deliveries leaves it to
    /// the ledger to say how often a run has ended its process.
    /// </summary>
    private DeliverySlot? NewSlot(KafkaDelivery delivery, int attempt)
        => IsWorker
            ? new DeliverySlot(new DeliverySlots(places: 1, waitingLimit: 1))
            {
                MessageEndsUtc = delivery.EndsAtUtc,
                // One start that leads nowhere proves nothing: a deploy may have ended that process.
                AttemptLimit = MaxDeliveryAttempts > 0 ? Math.Max(2, MaxDeliveryAttempts) : null,
                IsLastAttempt = ReachedDeliveryAttempts(attempt)
            }
            : null;

    /// <summary>
    /// The pause before a message's next attempt, or the next look at it. Nothing runs here meanwhile, so the poll
    /// thread does not wait for its end (<see cref="MessageClaim.BeginsToPause"/>).
    /// <para>
    /// A stop ends the pause and hands the message back: its offset is not stored, so the partition's next
    /// owner runs it. For a worker that is the beginning of the host's stop, which can be well ahead of the
    /// subscriber's own: this member keeps its partitions from every live replica for as long as it has a
    /// message to settle.
    /// </para>
    /// </summary>
    private async Task PauseAsync(MessageClaim claim, TimeSpan delay, CancellationToken cancellationToken)
    {
        claim.BeginsToPause(delay);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, HostStopping);
        await Task.Delay(delay, Clock, stop.Token).ConfigureAwait(false);
    }

    /// <summary>
    /// The burial of a message whose handler has used up its attempts. A retry of it carries the
    /// failure and the attempt count the handler ended with and does not run the handler again: one
    /// with side effects must not repeat them because the dead-letter topic is misconfigured.
    /// </summary>
    private Task BuryAtCapAsync(KafkaDelivery delivery, Exception handlerFailure, int attempts, MessageClaim claim, CancellationToken subscriberCancellationToken)
        => BuryUntilWrittenAsync(
            stop => DeadLetterAsync(delivery, handlerFailure, "handler_failed_max_attempts", attempts, stop),
            delivery.Topic,
            delivery.Partition,
            delivery.Offset,
            claim,
            subscriberCancellationToken);

    /// <summary>The burial of a message that could not be turned into a delivery; the poll thread stores its offset once this returns.</summary>
    private Task BuryUnprocessableAsync(KafkaIncomingMessage message, Exception failure, MessageClaim claim, CancellationToken subscriberCancellationToken)
    {
        LogUnprocessable(message, failure);
        return BuryUntilWrittenAsync(
            stop => DeadLetterUnprocessableAsync(message, failure, stop),
            message.Topic,
            message.Partition,
            message.Offset,
            claim,
            subscriberCancellationToken);
    }

    /// <summary>
    /// Writes a message's dead-letter copy, trying again for as long as it takes. A burial can fail
    /// for good (the topic does not exist and is not created, its ACL is missing, the copy does not
    /// fit), and the partition cannot go on without it: Kafka commits a position, so the next
    /// settlement would store a higher offset and the auto-committer would commit past this message
    /// with no copy of it anywhere. So the settlement stays unfinished, and with it the partition
    /// stays detached: paused, this offset unstored, later messages held. That is confined to the
    /// one partition, and loud: every failed attempt is an Error naming the remedy, paced by the
    /// subscriber's retry backoff. The stop ends it, as does the teardown after a fault; the offset
    /// is unstored, so the message redelivers. So does another member getting the partition: it buries
    /// the message itself, and only an attempt under way at that moment can leave a second copy. A copy that
    /// is only unconfirmed is waited for until the client has delivered it or given it up.
    /// </summary>
    private async Task BuryUntilWrittenAsync(
        Func<CancellationToken, Task<bool>> bury,
        string topic,
        int partition,
        long offset,
        MessageClaim claim,
        CancellationToken subscriberCancellationToken)
    {
        for (var failures = 1; ; failures++)
        {
            try
            {
                // The first attempt ignores the stop, as every settlement does. A later one gives
                // way to it: nothing is lost by that, and an unreachable dead-letter topic would
                // otherwise hold the stop for up to a quarter of max.poll.interval.ms.
                await bury(failures == 1 ? CancellationToken.None : subscriberCancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                subscriberCancellationToken.ThrowIfCancellationRequested();
                claim.ThrowIfGivenUp();

                var retryDelay = AsyncResponseRetry.Backoff(failures, TransportOptions.SubscriberRetryBaseDelay, TransportOptions.SubscriberRetryMaxDelay);
                SafeLog.Try((Logger, Error: ex, Topic: topic, Partition: partition, Offset: offset, RetryDelay: retryDelay), static state => state.Logger.LogError(
                    state.Error,
                    "Failed to dead-letter Kafka message {Topic}[{Partition}]@{Offset}; trying again in {RetryDelay}. Its offset is left unstored and its partition paused, so nothing later of the partition is handled or committed past it; other partitions are not affected. The partition is stalled until you {Remedy}.",
                    state.Topic,
                    state.Partition,
                    state.Offset,
                    state.RetryDelay,
                    KafkaDeadLetterPublishFailedException.StallRemedy(state.Error)));
                claim.BeginsToPause(retryDelay);
                await Task.Delay(retryDelay, subscriberCancellationToken).ConfigureAwait(false);
                if (ex is KafkaDeadLetterUnconfirmedException { Produce: var produce })
                {
                    await produce.WaitAsync(subscriberCancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    if (produce.IsCompletedSuccessfully)
                        return;

                    subscriberCancellationToken.ThrowIfCancellationRequested();
                }

                claim.ThrowIfGivenUp();
            }
        }
    }

    /// <summary>
    /// Blocks the poll thread for at most the inline budget, and not while the message only pauses.
    /// <c>true</c> when the settlement task finished (in any state — the caller observes it);
    /// <c>false</c> when it is still running.
    /// </summary>
    private bool WaitInline(Task settlement, MessageClaim claim)
    {
        try
        {
            var began = Stopwatch.GetTimestamp();
            for (var left = _inlineWait; left > TimeSpan.Zero && !claim.PausesForLong; left = _inlineWait - Stopwatch.GetElapsedTime(began))
            {
                if (settlement.Wait(left < LookForAPause ? left : LookForAPause))
                    return true;
            }

            return settlement.IsCompleted;
        }
        catch (AggregateException)
        {
            // Completed, faulted: the caller re-awaits it and gets the original exception.
            return true;
        }
    }

    private void PausePartition(int partition)
    {
        try
        {
            Consumer.PausePartition(_topic, partition);
        }
        catch (Exception ex)
        {
            // The client does not know the partition (its topic was deleted): nothing to pause,
            // nothing arrives for it, and the running handler's outcome is settled like any other
            // when it finishes. A partition that is merely unassigned does NOT end up here — see
            // IKafkaConsumerClient.PausePartition — so this is only called for an assigned one.
            SafeLog.Try((Logger, Error: ex, Topic: _topic, Partition: partition), static state => state.Logger.LogDebug(
                state.Error,
                "Could not pause {Topic}[{Partition}] behind its detached handler.",
                state.Topic,
                state.Partition));
        }
    }

    private void ResumePartition(int partition)
    {
        try
        {
            Consumer.ResumePartition(_topic, partition);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger, Error: ex, Topic: _topic, Partition: partition), static state => state.Logger.LogDebug(
                state.Error,
                "Could not resume {Topic}[{Partition}] after its detached handler settled.",
                state.Topic,
                state.Partition));
        }
    }

    private sealed class DetachedPartition(KafkaDelivery delivery, Task settlement, MessageClaim claim, CancellationToken subscriberCancellationToken, long generation, long detachedAt)
    {
        public KafkaDelivery Delivery { get; } = delivery;
        public Task Settlement { get; } = settlement;
        public MessageClaim Claim { get; } = claim;
        public CancellationToken SubscriberCancellationToken { get; } = subscriberCancellationToken;

        /// <summary>
        /// The partition's assignment generation when the message was consumed (see
        /// <see cref="IKafkaConsumerClient.GetAssignmentGeneration"/>), or the later one that
        /// re-adopted the handler (see <see cref="TryHoldBehindDetached"/>).
        /// </summary>
        public long Generation { get; set; } = generation;

        /// <summary>What the last tick saw of the handler and its partition, and since when it is so (<see cref="NoteSituation"/>).</summary>
        public (Whereabouts Whereabouts, long Generation, bool Ended) Situation { get; set; }
        public long SituationSince { get; set; }

        /// <summary>Since when the handler runs beside the poll thread.</summary>
        public long DetachedAt { get; } = detachedAt;

        /// <summary>Whether the partition is paused on its own behind this handler.</summary>
        public bool Paused { get; set; }

        /// <summary>Whether the handler is a durable flow that only waits right now.</summary>
        public bool OnlyWaits => !Settlement.IsCompleted && Claim.Slot is { OnlyWaits: true };

        /// <summary>Whether messages waited behind it at the last look (<see cref="WarnWhenMessagesWaitBehindFlows"/>).</summary>
        public bool HadMessagesBehind { get; set; }

        /// <summary>Messages consumed for the partition while its handler was detached, in order.</summary>
        public Queue<HeldMessage>? Held { get; private set; }

        /// <summary>How long their payloads are together.</summary>
        private long HeldCharacters { get; set; }

        public int HeldCount => Held?.Count ?? 0;

        /// <summary>
        /// The pace of the partition's handlers: how many messages were handled one after the other, and since when
        /// there has always been one that waited.
        /// </summary>
        public int HandledSince { get; private set; }
        public long BusySince { get; private set; } = detachedAt;

        public void ForgetHalfOfItsPace(long now)
        {
            HandledSince /= 2;
            BusySince += (now - BusySince) / 2;
        }

        public bool HoldsAtLeast(int messages, int characters) => HeldCount >= messages || HeldCharacters >= characters;

        public void Hold(HeldMessage message)
        {
            (Held ??= new Queue<HeldMessage>()).Enqueue(message);
            HeldCharacters += message.Length;
        }

        public HeldMessage TakeHeld()
        {
            var next = Held!.Dequeue();
            HeldCharacters -= next.Length;
            return next;
        }

        /// <summary>This handler comes after <paramref name="settled"/>: what was held behind that one now waits for this one.</summary>
        public void TakeOver(DetachedPartition settled)
        {
            Held = settled.Held;
            HeldCharacters = settled.HeldCharacters;
            Paused = settled.Paused;
            HandledSince = settled.HandledSince + 1;
            BusySince = settled.BusySince;
        }
    }

    /// <summary>
    /// What the poll thread and a message's own task tell each other. First, whether the message is still
    /// this member's to settle. The poll thread learns from the group that it
    /// is not; the handler's own task asks before it runs the handler again or buries the message. Once
    /// another member has the partition, that one runs the message, and anything more here is a second
    /// run of a finished job, or a dead-letter copy of one. A revoke alone decides nothing, because the
    /// eager protocol revokes every partition in every rebalance and gives most of them straight back.
    /// </summary>
    private sealed class MessageClaim
    {
        private const int Held = 0;

        /// <summary>Another member has the partition. It may still come back, with this message or before it.</summary>
        private const int PartitionAway = 1;

        /// <summary>For good: the group is past the message, or the handler's task has stopped trying.</summary>
        private const int Lost = 2;

        private int _state;

        public void PartitionLeft() => Interlocked.CompareExchange(ref _state, PartitionAway, Held);

        /// <summary>
        /// The partition is back, and nobody has committed past the message. False when that comes too
        /// late for the handler.
        /// </summary>
        public bool TryTakeBack() => Interlocked.CompareExchange(ref _state, Held, PartitionAway) != Lost;

        public void Forfeit() => Volatile.Write(ref _state, Lost);

        private volatile DeliverySlot? _slot;

        /// <summary>The slot of the attempt that runs or has run last; <c>null</c> for a message that has none.</summary>
        public DeliverySlot? Slot
        {
            get => _slot;
            set => _slot = value;
        }

        private volatile bool _pausesForLong;

        /// <summary>
        /// Set once the message pauses for longer than it takes to pause its partition and fetch it again. The other
        /// partitions do not wait for that. For a shorter pause it is not worth it.
        /// </summary>
        public bool PausesForLong => _pausesForLong;

        public void BeginsToPause(TimeSpan delay)
        {
            if (delay >= FetchAfterPause)
                _pausesForLong = true;
        }

        /// <summary>
        /// Asked by the handler's task at every point where it would go on. It goes on only while the
        /// message is held, and otherwise ends for good.
        /// </summary>
        public void ThrowIfGivenUp()
        {
            if (Interlocked.CompareExchange(ref _state, Lost, PartitionAway) != Held)
                throw new OperationCanceledException("The message is not this consumer's to settle any more: another one gets it, or has finished it.");
        }
    }

    /// <summary>
    /// One message consumed behind a detached handler: a valid delivery, or one that could not
    /// be projected (kept with the failure that rejected it, for the dead-letter headers).
    /// </summary>
    private readonly record struct HeldMessage(KafkaDelivery? Delivery, KafkaIncomingMessage? Message, Exception? Failure)
    {
        public static HeldMessage For(KafkaDelivery delivery) => new(delivery, null, null);

        public static HeldMessage Unprocessable(KafkaIncomingMessage message, Exception failure) => new(null, message, failure);

        public long Offset => Delivery?.Offset ?? Message!.Offset;

        public int Length => Delivery?.Payload.Length ?? Message?.Payload?.Length ?? 0;
    }
}

/// <summary>
/// ACK-after-enqueue mode. A message goes into a bounded queue, its offset is stored, and background
/// workers run it. The poll thread never waits for a worker with a message in hand: the poll loop asks
/// for one only while there is room, and pauses the assignment otherwise.
/// <para>
/// A pause is expensive. The client throws away what it has fetched for the paused partitions, up to
/// its whole prefetch buffer, and once resumed it can take a second to fetch again. If every full
/// queue paused it and the first free slot resumed it, a replica with short jobs would receive
/// hundreds of times what it handles and mostly wait for the next message. So a full queue is first
/// given a moment to free a slot (<see cref="WaitForRoom"/>), which with short jobs it does, and a
/// pause once taken lasts until half the queue is free (<see cref="CanResume"/>).
/// </para>
/// </summary>
internal sealed class QueuedKafkaMessageDispatcher : KafkaMessageDispatcher
{
    private readonly Channel<KafkaDelivery> _queue;
    private readonly Task[] _workers;

    /// <summary>What each worker has in hand, by its number, for the stop to name.</summary>
    private readonly KafkaDelivery?[] _inHand;
    private readonly CancellationTokenSource _drainCancellation = new();

    /// <summary>Trips when the stop's drain begins; <see cref="_drainCancellation"/> only when its time is over.</summary>
    private readonly CancellationTokenSource _drainBegan = new();

    /// <summary>
    /// The longest pause between two attempts once the drain has begun, and the longest that a worker waits for the copy of its
    /// failed job then.
    /// </summary>
    private static readonly TimeSpan DrainPause = TimeSpan.FromMilliseconds(250);

    /// <summary>How long a job that ends when the time for the copies is over already waits for its own.</summary>
    private static readonly TimeSpan LateCopy = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Ends the wait for every dead-letter copy that a stop finds unconfirmed. Never disposed: a worker that ends its job after the
    /// stop still asks for it, and it holds no more than a timer that runs out with the stop.
    /// </summary>
    private readonly CancellationTokenSource _copiesEnd = new();
    private readonly object _stopGate = new();

    /// <summary>
    /// Failed messages whose copies the brokers have not confirmed yet, left to the stop by workers with other jobs to run.
    /// <c>null</c> once the stop has taken them. Under <see cref="_stopGate"/>, like the next four.
    /// </summary>
    private List<Leftover>? _leftToTheStop = [];

    /// <summary>What the workers have settled themselves since the time of the drain was over, for the stop's summary.</summary>
    private readonly List<Leftover> _settledByWorkers = [];
    private long? _copiesLimitedAt;
    private TimeSpan _copyTime;
    private bool _copiesAreTaken;

    /// <summary>Set when the brokers have left a copy unconfirmed during the drain. The next ones are not waited for one by one.</summary>
    private volatile bool _copiesTakeLong;

    private readonly TimeSpan _drainTimeout;
    private readonly TimeSpan _roomWait;
    private readonly int _capacity;
    private readonly string _topic;
    private readonly Lazy<Task> _drain;
    private int _pendingCount;
    private int _runningCount;

    /// <summary>
    /// Messages the client handed out although the assignment was paused: a poll that runs a rebalance
    /// can return the first message of a partition gained in it, which no pause covered yet. They wait
    /// here for their turn, uncommitted, while the poll loop goes on; no more than one per rebalance,
    /// because the next poll is paused again. Each is kept with its partition's assignment generation,
    /// since it is this consumer's to run only as long as that assignment lasts. Poll thread only.
    /// </summary>
    private readonly Queue<(KafkaDelivery Delivery, long Generation)> _aside = new();

    /// <summary>Runs the QueuedKafkaMessageDispatcher operation.</summary>
    public QueuedKafkaMessageDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        IKafkaConsumerClient? consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions transportOptions,
        KafkaSubscriberOptions subscriberOptions,
        ILogger logger,
        string topic,
        string consumerGroup,
        KafkaSubscriberRole role,
        WorkerIntakeGate? intakeGate = null,
        Func<CancellationToken, Task>? createTopics = null,
        TimeProvider? clock = null,
        ChannelRefusals? refusals = null)
        : base(handler, consumer, producer, transportOptions, subscriberOptions, logger, topic, consumerGroup, role, intakeGate, createTopics, clock, refusals)
    {
        _topic = topic;
        _drainTimeout = subscriberOptions.BackgroundDrainTimeout;
        _drain = new Lazy<Task>(DrainAsync);

        // Startup holds this option to half of max.poll.interval.ms only in the other mode, where it is
        // the wait for a handler. A longer one is accepted here, so it is cut to that instead.
        var longestWait = (MaxPollInterval / 2) - subscriberOptions.PollTimeout;
        _roomWait = subscriberOptions.DetachHandlerAfter < longestWait ? subscriberOptions.DetachHandlerAfter : longestWait;
        _capacity = subscriberOptions.BackgroundQueueCapacity;
        _queue = Channel.CreateBounded<KafkaDelivery>(new BoundedChannelOptions(subscriberOptions.BackgroundQueueCapacity)
        {
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
            // Never single-reader: once the drain budget lapses, DisposeAsync reads the queue
            // alongside the workers to route what is still queued.
            SingleReader = false,
            SingleWriter = false
        });

        _inHand = new KafkaDelivery?[subscriberOptions.BackgroundWorkerCount];
        _workers = Enumerable.Range(0, subscriberOptions.BackgroundWorkerCount)
            .Select(workerIndex => Task.Run(() => RunWorkerAsync(workerIndex)))
            .ToArray();

        SafeLog.Try(() => Logger.LogInformation(
            "Created Kafka ACK-after-enqueue dispatcher for {Topic} with {WorkerCount} worker(s), queue capacity {QueueCapacity}, drain timeout {DrainTimeout}.",
            _topic,
            subscriberOptions.BackgroundWorkerCount,
            subscriberOptions.BackgroundQueueCapacity,
            _drainTimeout));
    }

    internal int PendingCount => Volatile.Read(ref _pendingCount);
    internal int RunningCount => Volatile.Read(ref _runningCount);

    public override bool CanAcceptMore => !IntakeClosed && _aside.Count == 0 && _queue.Reader.Count < _capacity;

    public override bool CanResume => CanAcceptMore && _queue.Reader.Count <= _capacity / 2;

    /// <inheritdoc />
    public override bool WaitForRoom(CancellationToken subscriberCancellationToken)
    {
        if (IntakeClosed || _aside.Count > 0 || _roomWait <= TimeSpan.Zero)
            return false;

        try
        {
            var room = _queue.Writer.WaitToWriteAsync(subscriberCancellationToken).AsTask();
            return room.Wait(_roomWait, subscriberCancellationToken) && room.Result;
        }
        catch (Exception ex) when (ex is OperationCanceledException or AggregateException)
        {
            return false; // the stop
        }
    }

    /// <inheritdoc />
    public override void Accept(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
    {
        if (_aside.Count == 0 && TryEnqueue(delivery))
            return;

        _aside.Enqueue((delivery, Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition)));
        SafeLog.Try((Logger, Delivery: delivery), static state => state.Logger.LogDebug(
            "Kafka message {Topic}[{Partition}]@{Offset} arrived while the background queue was full; it waits for a free slot, and its offset is not stored before that.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset));
    }

    /// <summary>Poll-thread tick: hands the messages set aside to the queue, in order, as far as there is room.</summary>
    public override void SettleCompleted()
    {
        while (_aside.TryPeek(out var next))
        {
            var (delivery, generation) = next;
            if (Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition) != generation)
            {
                // A rebalance has taken the partition. Nothing of this message was stored, so whoever has
                // the partition now, this consumer included, consumes it again.
                _aside.Dequeue();
                continue;
            }

            if (IntakeClosed || !TryEnqueue(delivery))
                return;

            _aside.Dequeue();
        }
    }

    /// <summary>
    /// A message still set aside is not stored, so the partition's next owner, or the rebuilt consumer,
    /// gets it.
    /// </summary>
    protected override void OnConsumerDetached() => _aside.Clear();

    // The queue and its workers belong to the hosted service, not to one supervised attempt: the
    // workers never touch the consumer (only the poll thread's enqueue stores an offset, through
    // the attached one), so nothing in here is per attempt, and disposing it IS the stop-time
    // drain. If an attempt owned them, every poll-loop fault on a healthy host would pause the
    // whole subscriber for the drain budget and then dead-letter committed work unstarted as
    // "drain budget lapsed" (or lose it, when the fault is the dead-letter topic itself).

    /// <summary>
    /// A poll-loop fault is not a stop: the queued work keeps running and the next attempt's
    /// consumer is attached to this same instance, so there is nothing to tear down (the attempt's
    /// consumer attachment is released by the subscriber).
    /// </summary>
    public override ValueTask TeardownAfterFaultAsync() => ValueTask.CompletedTask;

    /// <summary>
    /// Enqueues the delivered message, waiting for a free slot (the unit-test contract; the poll loop
    /// uses <see cref="Accept"/>, which never waits).
    /// </summary>
    public override async Task HandleAsync(
        KafkaDelivery delivery,
        CancellationToken subscriberCancellationToken)
    {
        if (TryEnqueue(delivery))
            return;

        Interlocked.Increment(ref _pendingCount);
        try
        {
            await _queue.Writer.WriteAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Interlocked.Decrement(ref _pendingCount);
            throw;
        }

        StoreOffsetAfterEnqueue(delivery);
    }

    /// <summary>
    /// Hands the message to a background worker and stores its offset. False when there is no room, or
    /// the stop has closed the queue; nothing has happened then.
    /// </summary>
    private bool TryEnqueue(KafkaDelivery delivery)
    {
        Interlocked.Increment(ref _pendingCount);
        if (!_queue.Writer.TryWrite(delivery))
        {
            Interlocked.Decrement(ref _pendingCount);
            return false;
        }

        // The message now belongs to a background worker, which decrements _pendingCount when it
        // dequeues. Do not touch the counter again here, even if the offset store below fails.
        StoreOffsetAfterEnqueue(delivery);
        return true;
    }

    private void StoreOffsetAfterEnqueue(KafkaDelivery delivery)
    {
        try
        {
            StoreOffset(delivery);
        }
        catch (KafkaPartitionNotAssignedException ex)
        {
            // Routine in a consumer group, as on the ack-after-handler settlement path: a
            // rebalance took the partition, and its new owner re-consumes the message.
            SafeLog.Try((Logger, Error: ex, Delivery: delivery), static state => state.Logger.LogInformation(
                state.Error,
                "Did not store the offset of Kafka message {Topic}[{Partition}]@{Offset} after enqueue: a rebalance revoked the partition, so its new owner redelivers it while this copy is processed (at-least-once).",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset));
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger, Error: ex, Delivery: delivery), static state => state.Logger.LogError(
                state.Error,
                "Failed to store offset for Kafka message {Topic}[{Partition}]@{Offset} after enqueue; it is being processed but will be redelivered after a restart or rebalance.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset));
        }
    }

    /// <summary>
    /// The stop's drain. It is started by the stop signal and awaited by whoever disposes the dispatcher
    /// after that; both get the same one.
    /// </summary>
    public override ValueTask DisposeAsync() => new(_drain.Value);

    private async Task DrainAsync()
    {
        SafeLog.Try(() => Logger.LogInformation(
            "Draining Kafka ACK-after-enqueue dispatcher for {Topic}. Pending={PendingCount}, Running={RunningCount}.",
            _topic,
            PendingCount,
            RunningCount));
        var began = Stopwatch.GetTimestamp();
        _queue.Writer.TryComplete();
        _ = _drainBegan.CancelAsync(); // not Cancel(): the stop's thread is not the one to run handlers on

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded (DbTransportShared parity): most of it
        // lets queued and running handlers finish, and a quarter is RESERVED for burying and reporting what is
        // still queued once it lapses. The worker loop's lapse branch alone cannot do that,
        // because it only runs when a busy worker frees up. With every worker still inside a
        // long handler, the committed entries still queued would race the host disposing the
        // shared producer and the process exiting: no dead-letter copy, no OnBackgroundFailure,
        // no per-message log.
        var reserve = BurialReserve(_drainTimeout);
        var workers = Task.WhenAll(_workers);
        var lapsed = false;
        try
        {
            await workers.WaitAsync(_drainTimeout - reserve).ConfigureAwait(false);
        }
        catch (TimeoutException ex)
        {
            lapsed = true;
            _drainCancellation.Cancel();
            SafeLog.Try((Logger, Error: ex, Topic: _topic, PendingCount, RunningCount, TransportOptions.DeadLetterEnabled), static state =>
            {
                if (state.DeadLetterEnabled)
                {
                    state.Logger.LogWarning(
                        state.Error,
                        "Timed out while draining Kafka ACK-after-enqueue dispatcher for {Topic}. Pending={PendingCount}, Running={RunningCount}. Dead-lettering the messages still queued; already committed work that is running may be interrupted by host shutdown.",
                        state.Topic,
                        state.PendingCount,
                        state.RunningCount);
                }
                else
                {
                    state.Logger.LogWarning(
                        state.Error,
                        "Timed out while draining Kafka ACK-after-enqueue dispatcher for {Topic}. Pending={PendingCount}, Running={RunningCount}. Reporting the messages still queued via OnBackgroundFailure (no dead-letter destination is configured, so each is lost unless OnBackgroundFailure records it); already committed work that is running may be interrupted by host shutdown.",
                        state.Topic,
                        state.PendingCount,
                        state.RunningCount);
                }
            });
        }
        catch (Exception ex)
        {
            // A worker faulted outside its own handler guard (DB/NATS dispatcher parity). WhenAll
            // only completes once every worker has finished, and the fault must not escape DisposeAsync and mask the
            // real shutdown path. Whatever the workers have left in the queue is settled below.
            SafeLog.Try(() => Logger.LogDebug(ex, "Kafka ACK-after-enqueue dispatcher drain for {Topic} ended with an error.", _topic));
        }

        var left = lapsed ? reserve : _drainTimeout - Stopwatch.GetElapsedTime(began);
        await SettleLeftoversAsync(workers, left < reserve ? reserve : left, lapsed).ConfigureAwait(false);

        _ = workers.ContinueWith(
            _ => _drainCancellation.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// The last part of the stop, before the subscriber (and then the host) disposes the shared producer: settles the
    /// messages still queued, and the failed ones whose copies are still on their way, within <paramref name="reserve"/>. All
    /// copies go to the producer at once, which sends them in batches; one after the other, each would cost a round trip, and a
    /// queue of some hundred the whole reserve. They come first and the reports
    /// (<see cref="KafkaSubscriberOptions.OnBackgroundFailure"/>) second, so that a slow callback costs no copy.
    /// Every message is taken, however little time there is: that takes none, and one that nobody names is lost without a trace.
    /// </summary>
    private async Task SettleLeftoversAsync(Task workers, TimeSpan reserve, bool lapsed)
    {
        using var budget = new CancellationTokenSource(reserve);
        var leftovers = TakeWhatIsLeftToTheStop();
        while (_queue.Reader.TryRead(out var delivery))
        {
            Interlocked.Decrement(ref _pendingCount);
            leftovers.Add(Unstarted(delivery));
        }

        // Only now that every record is with the producer: a slow machine must not run out of time before it has them all.
        LimitCopies(reserve);

        // Each wait ends by itself then, and none of them fails.
        await Task.WhenAll(leftovers.Select(static leftover => leftover.Copy)).ConfigureAwait(false);
        foreach (var leftover in leftovers)
            leftover.LogOutcome();

        if (leftovers.Count > 0)
        {
            // Off the stop path (StopTimeReports): a callback that works synchronously, or blocks its
            // thread, would hold the stop before there is anything to stop waiting for.
            var budgetToken = budget.Token;
            var invoked = 0;
            await StopTimeReports.RunAsync(
                async () =>
                {
                    foreach (var leftover in leftovers)
                    {
                        Interlocked.Increment(ref invoked);
                        leftover.IsReported = await NotifyBackgroundFailureAsync(leftover.Delivery, leftover.Failure, budgetToken).ConfigureAwait(false);
                    }
                },
                budgetToken).ConfigureAwait(false);

            // Only a callback that holds its thread leaves any. The loop behind it is not cut short: for
            // a committed message the report may be the only record, so a late one beats none.
            var notInvoked = leftovers.Count - Volatile.Read(ref invoked);
            if (notInvoked > 0)
            {
                SafeLog.Try((Logger, Left: notInvoked, Topic: _topic, Reserve: reserve), static state => state.Logger.LogWarning(
                    "OnBackgroundFailure was not invoked for {Count} lapsed already-committed Kafka messages on {Topic} within the {Reserve} reserved after the drain budget lapsed; those it does not reach before the process exits stay unreported. Their dead-letter outcome is logged per message above.",
                    state.Left,
                    state.Topic,
                    state.Reserve));
            }
        }

        LogLeftovers(leftovers, lapsed);

        // A worker the cancellation cut short (mid-handler, or mid-retry-backoff) settles its own
        // delivery on the way out; the rest of the reserve is theirs, so that copy lands before
        // this method returns and the producer goes away.
        try
        {
            await workers.WaitAsync(budget.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The reserve lapsed with a worker still inside a handler that ignores the token (or a
            // worker faulted outside its guard, which the caller's drain path already reports).
        }

        LogStillRunning();
    }

    /// <summary>The one line that says where to find what the stop has left, in the topic it was read from.</summary>
    private void LogLeftovers(List<Leftover> leftovers, bool lapsed)
    {
        lock (_stopGate)
            leftovers = [.. leftovers, .. _settledByWorkers];
        if (leftovers.Count == 0)
            return;

        var withoutCopy = leftovers.Where(static leftover => !leftover.HasCopy).Select(static leftover => leftover.Delivery).ToList();
        SafeLog.Try((Logger, Topic: _topic, Leftovers: leftovers, WithoutCopy: withoutCopy, HasCallback: HasBackgroundFailureCallback, Lapsed: lapsed), static state => state.Logger.Log(
            state.WithoutCopy.Count == 0 ? LogLevel.Warning : LogLevel.Error,
            "Kafka ACK-after-enqueue dispatcher for {Topic}: the drain {Outcome} with {Count} already-committed message(s) that were not handled ({Offsets}). {CopyOutcome}; {ReportOutcome}. Kafka does not deliver them again, but keeps them at these offsets for as long as the topic keeps its messages.",
            state.Topic,
            state.Lapsed ? "budget lapsed" : "ended",
            state.Leftovers.Count,
            DescribeOffsets(state.Leftovers.Select(static leftover => leftover.Delivery)),
            state.WithoutCopy.Count == 0
                ? "Each has a confirmed dead letter"
                : $"{state.WithoutCopy.Count} of them have no confirmed dead letter ({DescribeOffsets(state.WithoutCopy)})",
            state.HasCallback
                ? $"{state.Leftovers.Count(static leftover => leftover.IsReported)} of the reports had finished when the stop went on"
                : "OnBackgroundFailure is not set"));
    }

    /// <summary>
    /// Already-committed jobs that outlive the stop. They run on for as long as the process does, and no copy is written beside a
    /// handler that may yet succeed.
    /// </summary>
    private void LogStillRunning()
    {
        List<KafkaDelivery> running = [];
        for (var i = 0; i < _inHand.Length; i++)
        {
            if (Volatile.Read(ref _inHand[i]) is { } delivery)
                running.Add(delivery);
        }

        if (running.Count > 0)
        {
            SafeLog.Try((Logger, Topic: _topic, Running: running), static state => state.Logger.LogError(
                "The Kafka ACK-after-enqueue dispatcher for {Topic} stops with {Count} already-committed message(s) still being handled ({Offsets}). Each is lost if the process exits before it is done: Kafka does not deliver it again, and it gets no dead letter while its handler runs.",
                state.Topic,
                state.Running.Count,
                DescribeOffsets(state.Running)));
        }
    }

    /// <summary>The most stretches of offsets that one line names.</summary>
    private const int MaxDescribedRanges = 32;

    /// <summary>Partitions and offsets as an operator needs them to read messages again: "partition 0: 2-17, 19; partition 3: 5".</summary>
    internal static string DescribeOffsets(IEnumerable<KafkaDelivery> deliveries)
    {
        var text = new StringBuilder();
        var ranges = 0;
        var notNamed = 0;
        foreach (var partition in deliveries.GroupBy(static delivery => delivery.Partition, static delivery => delivery.Offset).OrderBy(static group => group.Key))
        {
            var isFirst = true;
            long? from = null;
            var to = 0L;
            foreach (var offset in partition.Distinct().Order())
            {
                if (from is not null && offset == to + 1)
                {
                    to = offset;
                    continue;
                }

                Close();
                (from, to) = (offset, offset);
            }

            Close();

            void Close()
            {
                if (from is not { } first)
                    return;

                if (++ranges > MaxDescribedRanges)
                {
                    notNamed++;
                    return;
                }

                text.Append(isFirst ? $"{(text.Length > 0 ? "; " : string.Empty)}partition {partition.Key}: " : ", ").Append(first);
                if (to > first)
                    text.Append('-').Append(to);
                isFirst = false;
            }
        }

        if (notNamed > 0)
            text.Append($", and {notNamed} more stretch(es)");
        return text.ToString();
    }

    /// <summary>
    /// Limits, from now on, how long dead-letter copies are waited for: for half of <paramref name="time"/> while the brokers have not
    /// confirmed a single one, because the reports, the only record then, need the rest; and for three quarters once they have.
    /// </summary>
    private void LimitCopies(TimeSpan time)
    {
        lock (_stopGate)
        {
            _copyTime = time;
            _copiesLimitedAt = Stopwatch.GetTimestamp();
            _copiesEnd.CancelAfter(time / 2);
        }
    }

    private void NoteThatACopyIsTaken()
    {
        lock (_stopGate)
        {
            if (_copiesLimitedAt is not { } since || _copiesAreTaken || _copiesEnd.IsCancellationRequested)
                return;

            _copiesAreTaken = true;
            var left = (_copyTime * 0.75) - Stopwatch.GetElapsedTime(since);
            _copiesEnd.CancelAfter(left > TimeSpan.Zero ? left : TimeSpan.Zero);
        }
    }

    /// <summary>
    /// An already-committed message that was not handled, and what becomes of it: <paramref name="copy"/> is its dead letter, on
    /// its way, and never fails; <paramref name="log"/> says what exists of the message, once the outcome of that is known.
    /// </summary>
    private sealed class Leftover(KafkaDelivery delivery, Exception failure, Task<DeadLetterCopy> copy, Action<DeadLetterCopy> log)
    {
        private volatile bool _isReported;

        public KafkaDelivery Delivery { get; } = delivery;
        public Exception Failure { get; } = failure;
        public Task Copy => copy;

        /// <summary>Whether the copy is written, as far as that is known by now.</summary>
        public bool HasCopy => copy is { IsCompletedSuccessfully: true, Result: DeadLetterCopy.Written };

        /// <summary>Whether OnBackgroundFailure has run to its end for the message.</summary>
        public bool IsReported
        {
            get => _isReported;
            set => _isReported = value;
        }

        /// <summary>To be called once the <see cref="Copy"/> has ended.</summary>
        public void LogOutcome() => log(copy.Result);
    }

    /// <summary>For the stop: the copies that the workers have not waited for. From here on each worker settles its own.</summary>
    private List<Leftover> TakeWhatIsLeftToTheStop()
    {
        lock (_stopGate)
        {
            var left = _leftToTheStop ?? [];
            _leftToTheStop = null;
            return left;
        }
    }

    private bool LeaveToTheStop(Leftover leftover)
    {
        lock (_stopGate)
        {
            _leftToTheStop?.Add(leftover);
            return _leftToTheStop is not null;
        }
    }

    /// <summary>
    /// The end of an already-committed message that was not handled: the dead-letter copy first, because Kafka does not deliver it
    /// again, then the line that says what was written, then the report.
    /// </summary>
    private async Task SettleAsync(int workerIndex, Leftover leftover)
    {
        Volatile.Write(ref _inHand[workerIndex], null); // its handler has ended
        if (!await IsWaitedForAsync(leftover.Copy).ConfigureAwait(false) && LeaveToTheStop(leftover))
            return;

        if (_drainCancellation.IsCancellationRequested)
        {
            lock (_stopGate)
                _settledByWorkers.Add(leftover);
        }

        await leftover.Copy.ConfigureAwait(false);
        leftover.LogOutcome();
        leftover.IsReported = await NotifyBackgroundFailureAsync(leftover.Delivery, leftover.Failure).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a worker stays with the copy of its failed job. During the drain it does so for a moment only: the jobs behind it
    /// need no broker, and what the drain does not get to is not run at all.
    /// </summary>
    private async Task<bool> IsWaitedForAsync(Task copy)
    {
        await copy.WaitAsync(_drainBegan.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (copy.IsCompleted || _drainCancellation.IsCancellationRequested)
            return true;

        if (!_copiesTakeLong)
            await copy.WaitAsync(DrainPause).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (copy.IsCompleted)
            return true;

        _copiesTakeLong = true;
        return false;
    }

    private static OperationCanceledException LapsedBeforeStart()
        => new("The ACK-after-enqueue drain budget lapsed before this already-committed message was handled.");

    /// <summary>A message that will never be handled, because the drain budget lapsed before a worker came to it.</summary>
    private Leftover Unstarted(KafkaDelivery delivery)
    {
        var lapsed = LapsedBeforeStart();
        return new Leftover(
            delivery,
            lapsed,
            TryDeadLetterAfterCommitAsync(delivery, lapsed, "drain_budget_lapsed_after_commit", 0),
            copy => SafeLog.Try((Logger, Delivery: delivery, Copy: copy, NoCopy: NoCopyOutcome(copy, "message")), static state =>
            {
                if (state.Copy == DeadLetterCopy.Written)
                {
                    state.Logger.LogWarning(
                        "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was not started: the drain budget had lapsed. Dead-lettered a copy (drain_budget_lapsed_after_commit); surfacing via OnBackgroundFailure.",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset);
                }
                else
                {
                    state.Logger.Log(
                        state.Copy == DeadLetterCopy.Unconfirmed ? LogLevel.Warning : LogLevel.Error,
                        "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was not started: the drain budget had lapsed, and {NoCopy}.",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset,
                        state.NoCopy);
                }
            }));
    }

    /// <summary>Why an already-committed message was left without a dead-letter copy, for the loss log.</summary>
    private string NoCopyReason => TransportOptions.DeadLetterEnabled
        ? "its dead-letter copy could not be written"
        : "no dead-letter destination is configured";

    /// <summary>
    /// What a log says about an already-committed <paramref name="what"/> (message, wake-up) left
    /// without a confirmed dead-letter copy: lost when none was written; when the produce was only
    /// abandoned at its bound, unconfirmed — librdkafka may still deliver it, so "lost" would send
    /// an operator replaying from OnBackgroundFailure into a duplicate.
    /// </summary>
    private string NoCopyOutcome(DeadLetterCopy copy, string what)
        => copy == DeadLetterCopy.Unconfirmed
            ? $"its dead-letter copy is unconfirmed — the produce was abandoned at its bound and librdkafka may still deliver it (its outcome is logged once known) — so check the dead-letter topic before replaying the {what} from OnBackgroundFailure"
            : $"{NoCopyReason}, so the {what} is lost unless OnBackgroundFailure records it";

    /// <summary>What a best-effort burial of an already-committed message left behind.</summary>
    private enum DeadLetterCopy
    {
        /// <summary>No copy: dead-lettering is disabled, or the produce failed.</summary>
        None,

        /// <summary>The copy was written.</summary>
        Written,

        /// <summary>The produce was abandoned at its bound and may still be delivered.</summary>
        Unconfirmed
    }

    /// <summary>
    /// Best-effort burial of an already-committed message: a failure is only logged (the offset is
    /// committed either way). Returns whether a copy was written — never with dead-lettering
    /// disabled — or is unconfirmed, so the caller's log claims only what exists. A stop ends the wait for it, and
    /// leaves the copy on its way. Never throws.
    /// </summary>
    private async Task<DeadLetterCopy> TryDeadLetterAfterCommitAsync(
        KafkaDelivery delivery,
        Exception exception,
        string reason,
        int attempts)
    {
        using var late = _copiesEnd.IsCancellationRequested ? new CancellationTokenSource(LateCopy) : null;
        try
        {
            if (!await DeadLetterAsync(delivery, exception, reason, attempts, late?.Token ?? _copiesEnd.Token, committed: true).ConfigureAwait(false))
                return DeadLetterCopy.None;

            NoteThatACopyIsTaken();
            return DeadLetterCopy.Written;
        }
        catch (KafkaDeadLetterUnconfirmedException)
        {
            // Not a failure, not a copy: the caller's log says which.
            return DeadLetterCopy.Unconfirmed;
        }
        catch (Exception deadLetterException)
        {
            SafeLog.Try((Logger, Error: deadLetterException, Delivery: delivery), static state => state.Logger.LogError(
                state.Error,
                "Failed to dead-letter already-committed Kafka message {Topic}[{Partition}]@{Offset}.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset));
            return DeadLetterCopy.None;
        }
    }

    private async Task RunWorkerAsync(int workerIndex)
    {
        await foreach (var delivery in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Interlocked.Decrement(ref _pendingCount);

            // Once the drain budget has lapsed, STOP executing (DB/Redis/Pub-Sub parity). The
            // drain token cannot stop the real handler — it is
            // `_ingress.HandleWorkerMessageAsync(payload)`, whose target takes no
            // CancellationToken — so without this check the loop would keep starting fresh work
            // beyond the host's shutdown budget, and every entry still queued at process exit
            // would vanish with no record (its offset was stored at enqueue, so Kafka never
            // redelivers it).
            if (_drainCancellation.IsCancellationRequested)
            {
                await SettleAsync(workerIndex, Unstarted(delivery)).ConfigureAwait(false);
                continue;
            }

            Interlocked.Increment(ref _runningCount);
            Volatile.Write(ref _inHand[workerIndex], delivery);
            try
            {
                await ExecuteWithRetryAsync(workerIndex, delivery).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested)
            {
                // The drain budget lapsed with this already-committed message still unsettled (its
                // handler failed and the retry backoff was cut short): Kafka will not redeliver it,
                // so bury it AND surface the drop through OnBackgroundFailure — an unstarted entry
                // is dead-lettered on this same lapse, and one that already failed once has at
                // least as much reason to leave a record. The copy first, then the callback.
                await SettleAsync(workerIndex, new Leftover(
                    delivery,
                    ex,
                    TryDeadLetterAfterCommitAsync(delivery, ex, "drain_budget_lapsed_after_commit", 0),
                    copy => SafeLog.Try((Logger, Delivery: delivery, Copy: copy, NoCopy: NoCopyOutcome(copy, "message")), static state =>
                    {
                        if (state.Copy == DeadLetterCopy.Written)
                        {
                            state.Logger.LogWarning(
                                "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was canceled during dispatcher shutdown; dead-lettered a copy (drain_budget_lapsed_after_commit), surfacing via OnBackgroundFailure.",
                                state.Delivery.Topic,
                                state.Delivery.Partition,
                                state.Delivery.Offset);
                        }
                        else
                        {
                            state.Logger.Log(
                                state.Copy == DeadLetterCopy.Unconfirmed ? LogLevel.Warning : LogLevel.Error,
                                "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was canceled during dispatcher shutdown, and {NoCopy}.",
                                state.Delivery.Topic,
                                state.Delivery.Partition,
                                state.Delivery.Offset,
                                state.NoCopy);
                        }
                    }))).ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _inHand[workerIndex], null);
                Interlocked.Decrement(ref _runningCount);
            }
        }
    }

    private async Task ExecuteWithRetryAsync(int workerIndex, KafkaDelivery delivery)
    {
        var putBack = ReadPutBack(delivery);
        if (SkipsForAnotherGroup(delivery, putBack))
            return;

        var attempt = putBack?.Attempts ?? 0;
        var looks = default(EarlyLooks);
        while (true)
        {
            attempt++;
            var began = Clock.GetTimestamp();
            try
            {
                await ExecuteHandlerAsync(delivery, attempt, _drainCancellation.Token).ConfigureAwait(false);
                NoteHandled(putBack, looks);
                return;
            }
            // A flow's hand-back is never a lapse, even once the drain has lapsed.
            // DurableFlowInterruptedException IS an OperationCanceledException, and caught here it
            // would be buried as drain_budget_lapsed_after_commit, which replay tooling reads as
            // "never started". It takes the hand-back branch below instead (RabbitMQ parity).
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested && ex is not DurableFlowInterruptedException)
            {
                throw;
            }
            catch (Exception ex)
            {
                // On this path 0 means a single attempt, not unlimited retries. Those would keep a
                // background worker on an already-committed message forever: the bounded queue would
                // fill, the poll loop would keep the assignment paused, and the subscriber would be
                // wedged with no dead-letter record and no OnBackgroundFailure, because both live
                // inside this block. (On the sibling transports, too, the first failure that counts
                // is final after an early ACK.)
                //
                // The flow engine's host-stop hand-back ends the ladder at once, too: the offset was
                // committed at enqueue, so there is no delivery to hand back, and every retry would
                // be interrupted by the same stopping host — only the record below is left to write.
                //
                // In both arms the dead-letter copy is written FIRST and the log reports what was
                // actually written; only then is OnBackgroundFailure awaited. Awaited first, a slow
                // callback during the stop (an alert on a timeout-less HTTP client) could hold the
                // only durable record back until the drain has lapsed and the producer is disposed.
                if (ex is DurableFlowInterruptedException)
                {
                    await SettleAsync(workerIndex, HandedBack(delivery, ex, attempt)).ConfigureAwait(false);
                    return;
                }

                if (IsTooEarly(ex, delivery, putBack, began, ref looks))
                {
                    attempt--;
                    if (await PutBackIfDueAsync(delivery, looks.Refused, attempt).ConfigureAwait(false))
                        return;

                    await PauseAsync(PauseBeforeNextLook(delivery, ex, looks), _drainCancellation.Token).ConfigureAwait(false);
                    continue;
                }

                if (MaxDeliveryAttempts <= 0 || looks.IsGivenUp || ReachedDeliveryAttempts(attempt))
                {
                    await SettleAsync(workerIndex, FailedForGood(delivery, ex, attempt)).ConfigureAwait(false);
                    return;
                }

                await PauseAsync(RetryBackoff(attempt), _drainCancellation.Token).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The wake-up of a flow that has handed it back at a host stop.
    /// A hand-back, not a failure: a Warning (an Error would alert on every deploy that
    /// stops a host mid-flow), surfaced and dead-lettered under its own reason — early
    /// ACK can never redeliver, and the flow's checkpoints make a replay of the copy
    /// safe. With no copy written (dead-lettering disabled, or the produce failed) the
    /// wake-up is lost: that is an Error, and the log must not claim a copy.
    /// </summary>
    private Leftover HandedBack(KafkaDelivery delivery, Exception interruption, int attempt)
        => new(
            delivery,
            interruption,
            TryDeadLetterAfterCommitAsync(delivery, interruption, "handed_back_after_commit", attempt),
            copy => SafeLog.Try((Logger, Error: interruption, Delivery: delivery, Copy: copy, NoCopy: NoCopyOutcome(copy, "wake-up")), static state =>
            {
                if (state.Copy == DeadLetterCopy.Written)
                {
                    state.Logger.LogWarning(
                        state.Error,
                        "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was handed back because the host is stopping; its offset is already committed, so Kafka will not redeliver it. Dead-lettered a copy (handed_back_after_commit); surfacing via OnBackgroundFailure.",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset);
                }
                else
                {
                    state.Logger.Log(
                        state.Copy == DeadLetterCopy.Unconfirmed ? LogLevel.Warning : LogLevel.Error,
                        state.Error,
                        "Kafka background handler for already-committed message {Topic}[{Partition}]@{Offset} was handed back because the host is stopping; its offset is already committed and {NoCopy} (resume the flow explicitly).",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset,
                        state.NoCopy);
                }
            }));

    /// <summary>A message whose handler has used up its attempts.</summary>
    private Leftover FailedForGood(KafkaDelivery delivery, Exception failure, int attempts)
        => new(
            delivery,
            failure,
            TryDeadLetterAfterCommitAsync(delivery, failure, "background_handler_failed_after_commit", attempts),
            copy => SafeLog.Try((Logger, Error: failure, Delivery: delivery, Attempts: attempts, Copied: copy == DeadLetterCopy.Written, NoCopy: NoCopyOutcome(copy, "message")), static state => state.Logger.LogError(
                state.Error,
                "Kafka background handler failed for already-committed message {Topic}[{Partition}]@{Offset} after {Attempts} attempt(s); {Outcome}.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                state.Attempts,
                state.Copied
                    ? "dead-lettered a copy (background_handler_failed_after_commit)"
                    : state.NoCopy)));

    /// <summary>
    /// The pause before a message's next attempt, or the next look at it. A drain ends the pause under way and keeps
    /// the later ones short. It has only so much time for everything that is queued, and what it does not reach is
    /// dead-lettered unstarted: a job that keeps failing must not use that time up.
    /// </summary>
    private async Task PauseAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        if (_drainBegan.IsCancellationRequested)
        {
            await Task.Delay(delay < DrainPause ? delay : DrainPause, Clock, cancellationToken).ConfigureAwait(false);
            return;
        }

        using var pause = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _drainBegan.Token);
        await Task.Delay(delay, Clock, pause.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        cancellationToken.ThrowIfCancellationRequested();
    }
}
