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

internal sealed record KafkaDelivery(
    string Topic,
    int Partition,
    long Offset,
    string Payload,
    string? CorrelationId,
    IReadOnlyList<KafkaTransportHeader> Headers);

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
            KafkaDeadLetterUnconfirmedException => "make the dead-letter topic answer within the bound (this copy is only unconfirmed: librdkafka may still deliver it, and the retried burial then leaves a second one)",
            _ => "fix the dead-letter topic"
        };
}

/// <summary>
/// The dead-letter copy cannot fit the producer's <c>message.max.bytes</c> even with its exception
/// headers emptied: the record itself sits within the burial headers' size of the limit — a
/// foreign record, or one published by a process whose limit is larger. Raised before the produce,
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
/// logged once librdkafka reports it.
/// </summary>
internal sealed class KafkaDeadLetterUnconfirmedException(string topic, int partition, long offset, string deadLetterTopic, Exception innerException)
    : Exception(
        $"The dead-letter copy of Kafka message {topic}[{partition}]@{offset} was not confirmed within its bound: librdkafka may still deliver it " +
        $"to '{deadLetterTopic}' (it keeps the record queued until message.timeout.ms), and its outcome is logged once known.",
        innerException)
{
    public string DeadLetterTopic { get; } = deadLetterTopic;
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
    private int _messageMaxBytes;
    private readonly KafkaTransportTopicSchema _topics;
    private readonly string _topic;
    private readonly string _consumerGroup;
    private readonly KafkaSubscriberRole _role;
    private readonly WorkerIntakeGate? _intakeGate;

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
        WorkerIntakeGate? intakeGate)
    {
        _handler = handler;
        _consumer = consumer;
        _producer = producer;
        TransportOptions = transportOptions;
        _subscriberOptions = subscriberOptions;
        _topics = new KafkaTransportTopicSchema(transportOptions);
        Logger = logger;
        _topic = topic;
        _consumerGroup = consumerGroup;
        _role = role;
        _intakeGate = intakeGate;
        _maxPollInterval = KafkaConsumerClientFactory.ResolveMaxPollInterval(transportOptions, role, subscriberOptions);
    }

    protected KafkaAsyncResponseTransportOptions TransportOptions { get; }
    protected ILogger Logger { get; }
    protected IKafkaConsumerClient Consumer
        => _consumer ?? throw new InvalidOperationException("No Kafka consumer is attached to this dispatcher.");

    protected int MaxDeliveryAttempts => _subscriberOptions.MaxDeliveryAttempts;

    /// <summary>
    /// True once host stop has begun for a WORKER subscriber (see <see cref="WorkerIntakeGate"/>):
    /// the poll loop pauses the assignment and takes nothing new — a message it still consumes is
    /// left unsettled — and nothing received but not yet started is started. Never true for the
    /// response role, or without a registered host lifetime.
    /// </summary>
    public bool IntakeClosed => _intakeGate?.IsClosed == true;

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
            => Interlocked.CompareExchange(ref owner._consumer, null, consumer);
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
        WorkerIntakeGate? intakeGate = null)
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
                intakeGate);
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
            intakeGate);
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
                // Handler execution time and the in-process retry ladder no longer count: past
                // DetachHandlerAfter the handler runs detached while the poll thread keeps polling
                // (the earlier rule bounded the retry DELAYS for that reason, and left real handler
                // time — a flow step awaiting a remote response — to overrun the interval anyway).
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

                // Kafka subscribers spend only the background drain at shutdown; the poll loop
                // stops with the host token and the consumer close is not separately bounded.
                // The worker and response subscribers are two hosted services that the host stops
                // ONE AFTER THE OTHER inside one budget, so with both roles in early ACK their
                // drains are summed (NATS/Redis/PostgreSQL/SQL Server/MongoDB parity): each drain
                // validated alone let two 20 s drains pass against 30 s, and the second was cut off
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
    /// Whether the poll loop should leave the consumer group before the subscriber's own stop: host
    /// stop has begun (<see cref="IntakeClosed"/>) and there is no handler left worth staying for —
    /// none is detached, or only ones whose partition has gone to another member (finished or not).
    /// A partition has exactly one owner, so the jobs of this member's partitions wait for as long as
    /// it stays. Default: never — the queued dispatcher's consumer closes only after the stop has
    /// drained the queue, because a close can wait out an unreachable broker, and in front of the
    /// drain it would cost the queued, already-committed jobs their dead-letter copies and reports.
    /// </summary>
    public virtual bool CanLeaveGroup => false;

    /// <summary>
    /// Whether the dispatcher can accept more deliveries right now. Awaiting dispatchers always can
    /// (a partition with a detached handler is paused, so nothing arrives for it); the queued
    /// dispatcher returns <c>false</c> while its bounded queue is saturated so the subscriber
    /// pauses partition fetching instead of buffering an unbounded backlog in-process. Neither can
    /// once a worker's intake gate has closed (<see cref="IntakeClosed"/>): the same pause then
    /// stops fetching while the loop keeps polling, until it leaves the group
    /// (<see cref="CanLeaveGroup"/>) or the subscriber stops.
    /// </summary>
    public virtual bool CanAcceptMore => !IntakeClosed;

    /// <summary>Releases resources held by this instance.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>Runs the ExecuteHandlerAsync operation.</summary>
    protected async Task ExecuteHandlerAsync(
        KafkaDelivery delivery,
        int attempt,
        CancellationToken cancellationToken,
        bool logFailures = true)
    {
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
            // flow engine's host-stop hand-back belongs in an error log.
            // Nor, for the same reason, an error span (RabbitMQ parity).
            var stopped = ex is DurableFlowInterruptedException
                || (ex is OperationCanceledException && cancellationToken.IsCancellationRequested);
            if (logFailures && !stopped)
            {
                // Guarded: a throwing logging provider replaced the handler's exception here, and
                // the caller's filters then misjudged the outcome (a hand-back retried or buried).
                SafeLog.Try((Logger, Error: ex, Delivery: delivery, Attempt: attempt), static state => state.Logger.LogError(
                    state.Error,
                    "Kafka message handling failed for {Topic}[{Partition}]@{Offset} (attempt {Attempt}).",
                    state.Delivery.Topic,
                    state.Delivery.Partition,
                    state.Delivery.Offset,
                    state.Attempt));
            }

            if (!stopped)
                AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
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
    /// </summary>
    protected async Task<bool> DeadLetterAsync(
        KafkaDelivery delivery,
        Exception exception,
        string reason,
        int attempts,
        CancellationToken cancellationToken)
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
            cancellationToken).ConfigureAwait(false);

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

        // Settlement ignores the stopping token, as every sibling settlement path does: a shutdown
        // landing between the dead-letter publish and the offset store would abort the publish
        // mid-flight and leave the poison message neither buried nor committed. A burial that
        // fails for good FAULTS the poll loop (see KafkaDeadLetterPublishFailedException): an
        // earlier round swallowed it and left the offset unstored, which looked safe but was not —
        // the next settlement on the same partition committed past this message. The restart loop
        // it replaces is bounded by the supervisor's backoff and is the at-least-once outcome.
        try
        {
            await DeadLetterUnprocessableAsync(message, failure, CancellationToken.None).ConfigureAwait(false);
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
        // StoreOffset throw, and here that throw originates INSIDE the poll loop's catch arm, so
        // nothing could catch it — it faulted the poll loop after the message was already produced
        // to the dead-letter topic, and the restart dead-lettered it a second time.
        StoreOffsetAfterSettlement(message.Topic, message.Partition, message.Offset);
    }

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
            cancellationToken);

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
        "occurredAtUtc"
    };

    /// <summary>
    /// Upper bounds on the record-format framing librdkafka adds when it checks a record against
    /// <c>message.max.bytes</c> (length/offset/timestamp varints and attributes per record; the two
    /// length varints per header). Over-estimated on purpose: they only shorten diagnostics.
    /// </summary>
    private const int RecordOverheadBytes = 64;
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

    /// <summary>The producer's <c>message.max.bytes</c>, resolved on first use (a burial is rare).</summary>
    private int MessageMaxBytes
    {
        get
        {
            var resolved = Volatile.Read(ref _messageMaxBytes);
            if (resolved == 0)
            {
                resolved = KafkaProducerClientAdapter.ResolveMessageMaxBytes(TransportOptions);
                Volatile.Write(ref _messageMaxBytes, resolved);
            }

            return resolved;
        }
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
        CancellationToken cancellationToken)
    {
        if (!TransportOptions.DeadLetterEnabled)
            return false;

        // A record replayed from a dead-letter topic already carries a burial set: replaced, not
        // stacked — a second sourceTopic/reason/... behind the first left every first-match reader
        // (tooling, a human with kcat) looking at the stale values, and each replay cycle grew the
        // record toward the size limit. Only a record that carries one (sourceTopic AND
        // sourceOffset) is stripped: the names are generic, and a user's own "reason" or
        // "attempts" header on a record that was never buried is part of the message.
        var replayedBurial = HasHeader(originalHeaders, "sourceTopic") && HasHeader(originalHeaders, "sourceOffset");
        var headers = new List<KafkaTransportHeader>(originalHeaders.Count + BurialHeaderKeys.Count);
        foreach (var header in originalHeaders)
        {
            if (!replayedBurial || !BurialHeaderKeys.Contains(header.Key))
                headers.Add(header);
        }

        headers.Add(KafkaTransportHeader.Utf8("sourceTopic", sourceTopic));
        headers.Add(KafkaTransportHeader.Utf8("sourcePartition", partition.ToString(CultureInfo.InvariantCulture)));
        headers.Add(KafkaTransportHeader.Utf8("sourceOffset", offset.ToString(CultureInfo.InvariantCulture)));
        headers.Add(KafkaTransportHeader.Utf8("consumerGroup", _consumerGroup));
        headers.Add(KafkaTransportHeader.Utf8("subscriberRole", _role.ToString()));
        headers.Add(KafkaTransportHeader.Utf8("attempts", attempts.ToString(CultureInfo.InvariantCulture)));
        headers.Add(KafkaTransportHeader.Utf8("reason", reason));
        headers.Add(KafkaTransportHeader.Utf8("occurredAtUtc", DateTimeOffset.UtcNow.ToString("O")));

        // Capped: these two are the only dead-letter headers whose size the failing code decides
        // (an exception message can quote a whole payload; a closed generic's name nests without
        // bound), and an uncapped one pushed the dead-letter record past message.max.bytes — a
        // burial that then fails on every retry, for a message that was itself within the limit.
        // Surrogate-aware cut (see PortableText.TruncateWellFormed). The per-header cap alone did
        // not close that: a record within ~24 KB of the producer's limit still could not be buried
        // (and stalled its partition for good), so both are also cut to what the record's own size
        // leaves — the message first.
        // The Message getter is user code too: read through SafeDescription, because one that throws
        // or returns null would fail this burial, and every retry of it, for a message whose
        // dead-letter topic is healthy.
        var exceptionType = PortableText.TruncateWellFormed(exception.GetType().FullName!, MaxDeadLetterHeaderLength);
        var exceptionMessage = PortableText.TruncateWellFormed(
            AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
            MaxDeadLetterHeaderLength);
        var room = MessageMaxBytes - EstimateRecordSize(correlationId, payload, headers)
            - (2 * HeaderOverheadBytes) - Encoding.UTF8.GetByteCount("exceptionType") - Encoding.UTF8.GetByteCount("exceptionMessage");

        // Not even the fixed headers fit: the copy would be rejected locally on every attempt, and
        // the stall blamed on the dead-letter topic. Say what it is instead.
        if (room < 0)
            throw new KafkaDeadLetterTooLargeException(sourceTopic, partition, offset, MessageMaxBytes - room, MessageMaxBytes);

        var typeBytes = Encoding.UTF8.GetByteCount(exceptionType);
        if (typeBytes + Encoding.UTF8.GetByteCount(exceptionMessage) > room)
        {
            exceptionMessage = TruncateToUtf8Bytes(exceptionMessage, room - typeBytes);
            exceptionType = TruncateToUtf8Bytes(exceptionType, room - Encoding.UTF8.GetByteCount(exceptionMessage));
        }

        headers.Add(KafkaTransportHeader.Utf8("exceptionType", exceptionType));
        headers.Add(KafkaTransportHeader.Utf8("exceptionMessage", exceptionMessage));

        // The early-ACK dispatcher's unprocessable-message discard blocks the poll thread on this
        // (the awaiting dispatcher's burial runs detached, but keeps the same bound so a stalled
        // partition reports itself more often than once per message.timeout.ms): a produce to an
        // undeliverable dead-letter topic waits out librdkafka's message.timeout.ms (5 min by
        // default) PER attempt — past max.poll.interval.ms, which evicted the consumer mid-burial
        // and rebalanced the partition to a peer that hit the same message: a rebalance storm at
        // zero throughput. Bound the whole ladder to a quarter of the poll interval; every caller
        // already treats a failed burial as "offset left unstored, burial tried again".
        using var pollBudget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        pollBudget.CancelAfter(TimeSpan.FromTicks(_maxPollInterval.Ticks / 4));

        // The bound only stops the WAIT: librdkafka keeps a record it already accepted queued (and
        // retried) until message.timeout.ms — 5 min by default, past this bound — and may still
        // deliver it. Cancelling the produce itself only cancelled our handle on its delivery
        // report, so a copy that landed late was reported as a failed burial: an ack-after-handler
        // restart buried it a second time, and an early-ACK stop logged a loss for a message that
        // had a copy. The produce now runs untokened and only the wait is bounded; a produce still
        // pending at the bound is reported as unconfirmed, and its real outcome is logged once
        // librdkafka reports it.
        var deadLetterTopic = _topics.DeadLetterTopicFor(sourceTopic);
        Task<KafkaPublishResult>? unconfirmed = null;
        try
        {
            await KafkaTransportRetry.ExecuteAsync(
                async token =>
                {
                    // Never hand librdkafka a record once the bound has lapsed: untokened, it would
                    // be produced with nothing left to wait for its report.
                    token.ThrowIfCancellationRequested();
                    var produce = _producer.PublishAsync(deadLetterTopic, correlationId, payload, headers, CancellationToken.None);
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
                pollBudget.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException canceled) when (unconfirmed is { } pending)
        {
            ReportLateDeadLetterOutcome(pending, sourceTopic, partition, offset, deadLetterTopic);
            throw new KafkaDeadLetterUnconfirmedException(sourceTopic, partition, offset, deadLetterTopic, canceled);
        }

        return true;
    }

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
                var (logger, sourceTopic, partition, offset, deadLetterTopic) = ((ILogger, string, int, long, string))boxed!;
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
            (Logger, sourceTopic, partition, offset, deadLetterTopic),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// Reports an already-committed message through <see cref="KafkaSubscriberOptions.OnBackgroundFailure"/>;
    /// a callback failure is logged, never rethrown. <paramref name="bound"/> caps the wait — the
    /// stop's drain reserve: a callback still running when it lapses is no longer waited for
    /// (logged, and its eventual fault observed), so one slow or hung callback cannot hold the stop
    /// past its budget while the producer the remaining burials need is disposed under them.
    /// </summary>
    protected async ValueTask NotifyBackgroundFailureAsync(
        KafkaDelivery delivery,
        Exception exception,
        CancellationToken bound = default)
    {
        var callback = _subscriberOptions.OnBackgroundFailure;
        if (callback is null)
            return;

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
            return;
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
                SafeLog.Try((Logger, Delivery: delivery), static state => state.Logger.LogWarning(
                    "Kafka background failure callback for already-committed message {Topic}[{Partition}]@{Offset} did not finish within the stop's drain reserve; it is no longer waited for.",
                    state.Delivery.Topic,
                    state.Delivery.Partition,
                    state.Delivery.Offset));
                return;
            }
            catch (Exception)
            {
                // The callback's own failure (or a lapse it beat to completion): observed below.
            }
        }

        try
        {
            await pending.ConfigureAwait(false);
        }
        catch (Exception callbackException)
        {
            LogCallbackFailure(callbackException, delivery);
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
/// run on, and the poll thread returns to polling. The earlier design awaited the whole handler on
/// the poll thread: a durable-flow step awaiting a remote response or a timer for longer than
/// <c>max.poll.interval.ms</c> (5 minutes by default) got the consumer evicted from its group, its
/// partitions rebalanced, the message redelivered to a peer that started the same work again,
/// and every other partition assigned to this consumer stalled behind it.
/// <para>
/// The consumer is touched only from the poll thread: detached handlers never store offsets or
/// resume partitions themselves. The poll loop calls <see cref="SettleCompleted"/> every tick,
/// which observes finished handlers exactly as the inline path would — success stores the offset,
/// cancellation leaves it unstored for redelivery — then starts the next message held for the
/// partition, or resumes it. Disposal (the poll loop has exited by then) waits for the remaining
/// detached handlers and settles each as it finishes, before the consumer's close commits, so
/// finished work is not redelivered by a routine stop.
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
    private readonly TimeSpan _detachAfter;
    private readonly TimeSpan _faultDrainTimeout;
    private readonly string _topic;

    // Poll-thread-only: the loop is the sole caller of Accept/SettleCompleted, and DisposeAsync
    // runs after it has exited. No lock.
    private readonly Dictionary<int, DetachedPartition> _detached = [];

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
        WorkerIntakeGate? intakeGate = null)
        : base(handler, consumer, producer, transportOptions, subscriberOptions, logger, topic, consumerGroup, role, intakeGate)
    {
        _detachAfter = subscriberOptions.DetachHandlerAfter;
        _faultDrainTimeout = subscriberOptions.FaultDrainTimeout;
        _topic = topic;
    }

    /// <summary>Partitions whose handler is currently detached (test observability).</summary>
    internal int DetachedCount => _detached.Count;

    public override bool HasDetachedWork => _detached.Count > 0;

    public override bool CanLeaveGroup => IntakeClosed && _detached.Values.All(HasMovedAway);

    /// <summary>Handles the delivered message inline through to the offset store (the unit-test and inline-path contract).</summary>
    public override async Task HandleAsync(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
    {
        await SettleAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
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
        var settlement = Task.Run(() => SettleAsync(delivery, subscriberCancellationToken), CancellationToken.None);
        SettleInlineOrDetach(delivery, settlement, subscriberCancellationToken);
    }

    /// <summary>
    /// Waits for a settlement that has just been started — a handler, or a malformed message's
    /// burial — and settles it in place; one still running when the inline budget is spent is
    /// detached, with its partition paused, and the poll thread goes back to polling.
    /// </summary>
    private void SettleInlineOrDetach(KafkaDelivery delivery, Task settlement, CancellationToken subscriberCancellationToken)
    {
        if (WaitInline(settlement))
        {
            if (settlement.IsCanceled)
            {
                // A stop — this subscriber's own, or the flow engine's host-stop hand-back, which
                // arrives while this subscriber's token may still be live. Not a failure to retry
                // or bury, and never a skip: the offset stays unstored and the partition parked.
                HandBack(delivery.Partition, delivery.Offset, held: null);
                return;
            }

            // The fast path, unchanged: settle in place and consume the next message.
            settlement.GetAwaiter().GetResult();
            StoreOffsetAfterSettlement(delivery);
            return;
        }

        // Read only now, for a handler that detaches — the fast path above never needs it — and
        // still the generation the message was consumed under: rebalance callbacks run only inside
        // Consume, which the poll thread has not called since.
        var generation = Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition);
        PausePartition(delivery.Partition);
        _detached[delivery.Partition] = new DetachedPartition(delivery, settlement, subscriberCancellationToken, generation);
        SafeLog.Try((Logger, Delivery: delivery, DetachAfter: _detachAfter), static state => state.Logger.LogDebug(
            "Kafka handler for {Topic}[{Partition}]@{Offset} is still running after {DetachAfter}; detached it and paused the partition while polling continues.",
            state.Delivery.Topic,
            state.Delivery.Partition,
            state.Delivery.Offset,
            state.DetachAfter));
    }

    /// <inheritdoc />
    public override void AcceptUnprocessable(KafkaIncomingMessage message, Exception failure, CancellationToken subscriberCancellationToken)
    {
        if (SkipHandedBackPartition(message.Partition, message.Offset))
            return;

        // Same rule as a valid delivery for the partition: the message consumed before it is
        // still being handled, so this one waits its turn. Settling it now would store — and
        // let the auto-committer commit — an offset PAST the unfinished message; a crash
        // after that commit skipped the unfinished message for good, and the dead-letter
        // copy this discard produces is of the malformed record, not of the work that was
        // lost. Held, it is buried and its offset stored in order, once the handler settles.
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
        var burial = Task.Run(() => BuryUnprocessableAsync(message, failure, subscriberCancellationToken), CancellationToken.None);
        SettleInlineOrDetach(StandInFor(message), burial, subscriberCancellationToken);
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

        // A message for a partition whose handler is still running: a rebalance handed the
        // partition back with its pause reset (the consumer adapter lifts it on every revoke),
        // or the client delivered a message it had fetched before the pause. Hold it behind
        // the running one — the partition's order is the contract — and re-assert the pause
        // so nothing more arrives; the hold is therefore bounded by what was already in
        // flight, never a queue that grows.
        (inFlight.Held ??= new Queue<HeldMessage>()).Enqueue(message);
        PausePartition(partition);
        return true;
    }

    /// <inheritdoc />
    public override void ObserveUnsettled(KafkaIncomingMessage message)
    {
        // Not held: nothing held is started once host stop has begun. The partition is paused on its
        // own again, though, whatever the stop's assignment-wide pause covers: only then does it come
        // back fetching from the NEXT rebalance, and the replicas of one deploy cause one each.
        if (_detached.TryGetValue(message.Partition, out var inFlight) && StillOwnsPartition(inFlight, message.Offset))
            PausePartition(message.Partition);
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
    /// the current assignment.
    /// </summary>
    private bool StillOwnsPartition(DetachedPartition inFlight, long offset)
    {
        var partition = inFlight.Delivery.Partition;
        var generation = Consumer.GetAssignmentGeneration(inFlight.Delivery.Topic, partition);
        if (generation == inFlight.Generation)
            return true;

        if (offset > inFlight.Delivery.Offset)
        {
            _detached.Remove(partition);
            ObserveOrphaned(inFlight, committedPast: true);
            return false;
        }

        inFlight.Generation = generation;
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
    /// Whether <paramref name="work"/>'s partition has gone to another member. Its offset can then be
    /// stored from here only if a later rebalance brings the partition back, which is not worth
    /// staying in the group for. Not so for a partition that was handed back, or may still be by the
    /// rebalance under way: its first message decides (<see cref="StillOwnsPartition"/>).
    /// </summary>
    private bool HasMovedAway(DetachedPartition work)
        => IsOrphaned(work) && Consumer.HasMovedAway(work.Delivery.Topic, work.Delivery.Partition);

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
        if (_detached.Count == 0)
            return;

        List<int>? finished = null;
        foreach (var (partition, work) in _detached)
        {
            if (work.Settlement.IsCompleted)
                (finished ??= []).Add(partition);
        }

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
            ContinueHeld(partition, work.Held, work.Delivery.Offset, work.SubscriberCancellationToken);
        }
    }

    /// <summary>
    /// Works through the messages held behind a settled handler, in consumption order: one at or
    /// below the settled offset is a redelivery of work this consumer has already settled (a
    /// re-adopting assignment re-fetched from the group's committed offset) and is dropped; the
    /// first one left is started detached — a valid delivery's handler, or an unprocessable one's
    /// burial (its turn has come — never ahead of the handler it was consumed behind; the poll
    /// thread stores its offset once the burial settles) — with the rest still held behind it (the
    /// partition stays paused); an empty hold resumes the partition. Once host stop has begun
    /// (<see cref="KafkaMessageDispatcher.IntakeClosed"/>) nothing held is started: the rest is
    /// left unsettled and the partition paused.
    /// </summary>
    private void ContinueHeld(int partition, Queue<HeldMessage>? held, long settledOffset, CancellationToken subscriberCancellationToken)
    {
        while (held is { Count: > 0 })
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

            var next = held.Dequeue();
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

            if (next.Delivery is { } delivery)
            {
                var generation = Consumer.GetAssignmentGeneration(delivery.Topic, delivery.Partition);
                var settlement = Task.Run(() => SettleAsync(delivery, subscriberCancellationToken), CancellationToken.None);
                _detached[partition] = new DetachedPartition(delivery, settlement, subscriberCancellationToken, generation) { Held = held.Count > 0 ? held : null };
                return;
            }

            // An unprocessable message's burial runs detached too, like a handler, and settles on a
            // later tick: buried here on the poll thread, every held one behind every settled
            // partition was produced back to back within one tick with no poll in between — each
            // bounded only by a quarter of max.poll.interval.ms, so a few slow produces overran the
            // interval and got the consumer evicted.
            var message = next.Message!;
            var failure = next.Failure!;
            var burialGeneration = Consumer.GetAssignmentGeneration(message.Topic, message.Partition);
            var burial = Task.Run(() => BuryUnprocessableAsync(message, failure, subscriberCancellationToken), CancellationToken.None);
            _detached[partition] = new DetachedPartition(StandInFor(message), burial, subscriberCancellationToken, burialGeneration) { Held = held.Count > 0 ? held : null };
            return;
        }

        // Once host stop has begun the partition stays paused: nothing more of it is taken.
        if (!IntakeClosed)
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
    /// The poll loop has exited (a stop, or a fault). Detached handlers run on — the handler takes
    /// no cancellation token the ingress would honor — so wait for them and settle each exactly as the
    /// poll thread would have: an offset stored here is committed by the consumer close that
    /// follows, and finished work is not redelivered by a routine stop. Unbounded, as the inline
    /// path was (the host's shutdown budget bounds the stop as a whole). Messages still held behind
    /// a detached handler are dropped unstarted: their offsets are unstored, so they redeliver.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        if (_detached.Count == 0)
            return;

        // A handler whose partition was revoked is not waited for (see SettleAfterLoopExitAsync).
        var waitedFor = _detached.Values.Count(work => !IsOrphaned(work));
        if (waitedFor > 0)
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

            if (_detached.Count > 0)
                await Task.WhenAny(_detached.Values.Select(static work => work.Settlement)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The poll loop FAILED and the consumer is about to be closed and rebuilt. Waits at most
    /// <see cref="KafkaSubscriberOptions.FaultDrainTimeout"/> for the detached handlers: those
    /// that settled get their offsets stored, exactly as the poll thread would have (the close
    /// that follows commits them); the rest are abandoned — offsets unstored, so their messages
    /// redeliver on the rebuilt consumer while the abandoned handler may still be running — and
    /// observed, so each one's eventual outcome is logged instead of vanishing. Messages held
    /// behind a detached handler are dropped unstarted, as on a stop. The unbounded wait this
    /// replaces on the fault path let one long handler (a durable-flow step awaiting a remote
    /// response) hold the subscriber's rebuild for its whole duration, so a single consumer error
    /// disabled every partition of the subscriber for as long as that step took and the
    /// configured retry policy never ran.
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
            ObserveAbandoned(work);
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
            // stop does not wait for it either.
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

        ObserveAbandoned(work, revoked: true, committedPast);
    }

    /// <summary>
    /// Logs the eventual outcome of a handler the fault teardown abandoned (or whose partition a
    /// rebalance revoked, <paramref name="revoked"/>). It never touches the consumer — the one it
    /// was consumed on is closed by then, or no longer holds its assignment — so the outcome is
    /// informational: the message has already been handed back to the group for redelivery —
    /// unless <paramref name="committedPast"/>, when the group has already committed past it.
    /// </summary>
    private void ObserveAbandoned(DetachedPartition work, bool revoked = false, bool committedPast = false)
        => _ = work.Settlement.ContinueWith(
            static (settlement, state) =>
            {
                var (logger, delivery, revoked, committedPast) = ((ILogger, KafkaDelivery, bool, bool))state!;
                var kind = revoked ? "Orphaned" : "Abandoned";
                var where = revoked
                    ? "after a rebalance revoked its partition"
                    : "after the consumer it was consumed on was rebuilt";
                var redelivery = committedPast
                    ? "the group had already committed past the message, so it is not redelivered"
                    : revoked
                        ? "its offset was never stored, so the partition's current owner redelivers the message"
                        : "its offset was never stored, so the message redelivers on the rebuilt consumer";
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
            (Logger, work.Delivery, revoked, committedPast),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// Runs the handler with the in-process retry ladder and, at the delivery cap, the dead-letter
    /// burial — everything but the offset store, which the poll thread performs once this returns.
    /// Returns when the message is settled (handled, or buried — however long the burial takes, see
    /// <see cref="BuryUntilWrittenAsync"/>); throws on cancellation (offset not stored: redelivered
    /// after restart or rebalance).
    /// </summary>
    private async Task SettleAsync(KafkaDelivery delivery, CancellationToken subscriberCancellationToken)
    {
        var attempt = 0;
        while (true)
        {
            attempt++;
            try
            {
                await ExecuteHandlerAsync(delivery, attempt, subscriberCancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (subscriberCancellationToken.IsCancellationRequested || ex is DurableFlowInterruptedException)
            {
                // Offset not stored: the message is redelivered after restart or rebalance. The
                // flow engine's host-stop hand-back is recognized by TYPE: the host fires
                // ApplicationStopping before it stops any hosted service, so it arrives while this
                // subscriber's own token is still live — and treated as a failure it ran the
                // retry ladder against a stopping host and, past it, dead-lettered a flow's only
                // wake-up and stored its offset.
                throw;
            }
            catch (Exception ex)
            {
                if (ReachedDeliveryAttempts(attempt))
                {
                    // Claims a copy only where one is written: with dead-lettering disabled the
                    // message is discarded (its offset stored, nothing kept), which is an Error.
                    SafeLog.Try((Logger, Error: ex, Delivery: delivery, MaxDeliveryAttempts, TransportOptions.DeadLetterEnabled), static state =>
                    {
                        if (state.DeadLetterEnabled)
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
                    await BuryAtCapAsync(delivery, ex, attempt, subscriberCancellationToken).ConfigureAwait(false);
                    return;
                }

                // Kafka offsets cannot NACK one message, so retry in-process with backoff. This
                // stalls the message's partition (head-of-line), which is inherent to classic
                // consumer groups — and only that partition: past DetachHandlerAfter the ladder
                // runs detached from the poll thread.
                await Task.Delay(RetryBackoff(attempt), subscriberCancellationToken).ConfigureAwait(false);
                continue;
            }

            // Settlement sits OUTSIDE the handler try (parity with the queued dispatcher and every
            // sibling transport): a StoreOffset failure after a successful handler — routine when a
            // rebalance revoked the partition mid-handler — must not be misread as a handler
            // failure that re-runs, or dead-letters, work that already succeeded.
            return;
        }
    }

    /// <summary>
    /// The burial of a message whose handler has used up its attempts. A retry of it carries the
    /// failure and the attempt count the handler ended with and does not run the handler again: one
    /// with side effects must not repeat them because the dead-letter topic is misconfigured.
    /// </summary>
    private Task BuryAtCapAsync(KafkaDelivery delivery, Exception handlerFailure, int attempts, CancellationToken subscriberCancellationToken)
        => BuryUntilWrittenAsync(
            stop => DeadLetterAsync(delivery, handlerFailure, "handler_failed_max_attempts", attempts, stop),
            delivery.Topic,
            delivery.Partition,
            delivery.Offset,
            subscriberCancellationToken);

    /// <summary>The burial of a message that could not be turned into a delivery; the poll thread stores its offset once this returns.</summary>
    private Task BuryUnprocessableAsync(KafkaIncomingMessage message, Exception failure, CancellationToken subscriberCancellationToken)
    {
        LogUnprocessable(message, failure);
        return BuryUntilWrittenAsync(
            stop => DeadLetterUnprocessableAsync(message, failure, stop),
            message.Topic,
            message.Partition,
            message.Offset,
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
    /// is unstored, so the message redelivers. A partition revoked meanwhile keeps its burial going
    /// here, so once the dead-letter topic is back it can hold this copy beside the new owner's.
    /// </summary>
    private async Task BuryUntilWrittenAsync(
        Func<CancellationToken, Task<bool>> bury,
        string topic,
        int partition,
        long offset,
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

                var retryDelay = AsyncResponseRetry.Backoff(failures, TransportOptions.SubscriberRetryBaseDelay, TransportOptions.SubscriberRetryMaxDelay);
                SafeLog.Try((Logger, Error: ex, Topic: topic, Partition: partition, Offset: offset, RetryDelay: retryDelay), static state => state.Logger.LogError(
                    state.Error,
                    "Failed to dead-letter Kafka message {Topic}[{Partition}]@{Offset}; trying again in {RetryDelay}. Its offset is left unstored and its partition paused, so nothing later of the partition is handled or committed past it; other partitions are not affected. The partition is stalled until you {Remedy}.",
                    state.Topic,
                    state.Partition,
                    state.Offset,
                    state.RetryDelay,
                    KafkaDeadLetterPublishFailedException.StallRemedy(state.Error)));
                await Task.Delay(retryDelay, subscriberCancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Blocks the poll thread for at most the inline budget. <c>true</c> when the settlement task
    /// finished (in any state — the caller observes it); <c>false</c> when it is still running.
    /// </summary>
    private bool WaitInline(Task settlement)
    {
        if (settlement.IsCompleted)
            return true;
        if (_detachAfter <= TimeSpan.Zero)
            return false;

        try
        {
            return settlement.Wait(_detachAfter);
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

    private sealed class DetachedPartition(KafkaDelivery delivery, Task settlement, CancellationToken subscriberCancellationToken, long generation)
    {
        public KafkaDelivery Delivery { get; } = delivery;
        public Task Settlement { get; } = settlement;
        public CancellationToken SubscriberCancellationToken { get; } = subscriberCancellationToken;

        /// <summary>
        /// The partition's assignment generation when the message was consumed (see
        /// <see cref="IKafkaConsumerClient.GetAssignmentGeneration"/>), or the later one that
        /// re-adopted the handler (see <see cref="TryHoldBehindDetached"/>).
        /// </summary>
        public long Generation { get; set; } = generation;

        /// <summary>Messages consumed for the partition while its handler was detached, in order.</summary>
        public Queue<HeldMessage>? Held { get; set; }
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
    }
}

internal sealed class QueuedKafkaMessageDispatcher : KafkaMessageDispatcher
{
    private readonly Channel<KafkaDelivery> _queue;
    private readonly Task[] _workers;
    private readonly CancellationTokenSource _drainCancellation = new();
    private readonly TimeSpan _drainTimeout;
    private readonly int _capacity;
    private readonly string _topic;
    private int _pendingCount;
    private int _runningCount;
    private int _disposeStarted;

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
        WorkerIntakeGate? intakeGate = null)
        : base(handler, consumer, producer, transportOptions, subscriberOptions, logger, topic, consumerGroup, role, intakeGate)
    {
        _topic = topic;
        _drainTimeout = subscriberOptions.BackgroundDrainTimeout;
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

    public override bool CanAcceptMore => !IntakeClosed && Volatile.Read(ref _pendingCount) < _capacity;

    // The queue and its workers belong to the hosted service, not to one supervised attempt: the
    // workers never touch the consumer (only the poll thread's enqueue stores an offset, through
    // the attached one), so nothing in here is per attempt, and disposing it IS the stop-time
    // drain — owned per attempt, every poll-loop fault on a healthy host paused the whole
    // subscriber for the drain budget and then dead-lettered committed work unstarted as
    // "drain budget lapsed" (or lost it, when the fault was the dead-letter topic itself).

    /// <summary>
    /// A poll-loop fault is not a stop: the queued work keeps running and the next attempt's
    /// consumer is attached to this same instance, so there is nothing to tear down (the attempt's
    /// consumer attachment is released by the subscriber).
    /// </summary>
    public override ValueTask TeardownAfterFaultAsync() => ValueTask.CompletedTask;

    /// <summary>Handles the delivered message.</summary>
    public override async Task HandleAsync(
        KafkaDelivery delivery,
        CancellationToken subscriberCancellationToken)
    {
        Interlocked.Increment(ref _pendingCount);
        if (!_queue.Writer.TryWrite(delivery))
        {
            // The subscriber pauses partition fetching while CanAcceptMore is false, so this wait
            // only covers the race between its capacity check and this write. Unlike Redis there is
            // no pending-entry list to defer to: the message is already consumed, so it must be
            // enqueued before the loop may continue.
            try
            {
                await _queue.Writer.WriteAsync(delivery, subscriberCancellationToken).ConfigureAwait(false);
            }
            catch
            {
                Interlocked.Decrement(ref _pendingCount);
                throw;
            }
        }

        // The message now belongs to a background worker, which decrements _pendingCount when it
        // dequeues. Do not touch the counter again here, even if the offset store below fails.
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

    /// <summary>Releases resources held by this instance.</summary>
    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) != 0)
            return;

        SafeLog.Try(() => Logger.LogInformation(
            "Draining Kafka ACK-after-enqueue dispatcher for {Topic}. Pending={PendingCount}, Running={RunningCount}.",
            _topic,
            PendingCount,
            RunningCount));
        _queue.Writer.TryComplete();

        // BackgroundDrainTimeout is the whole spend the shutdown-budget validator sums for this
        // dispatcher, so it is split rather than exceeded (DbTransportShared parity): most of it
        // lets queued and running handlers finish, and a quarter is RESERVED for burying what is
        // still queued once it lapses. That burial used to be left to the worker loop's lapse
        // branch alone, which only runs when a busy worker frees up — with every worker still
        // inside a long handler nothing ran it before this method returned, and the committed
        // entries still queued raced the host disposing the shared producer and the process
        // exiting: no dead-letter copy, no OnBackgroundFailure, no per-message log.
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

            await RouteUndrainedAsync(routingReserve).ConfigureAwait(false);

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
            SafeLog.Try(() => Logger.LogDebug(ex, "Kafka ACK-after-enqueue dispatcher drain for {Topic} ended with an error.", _topic));
            _drainCancellation.Dispose();
        }
    }

    /// <summary>
    /// Runs inside <see cref="DisposeAsync"/> once the drain budget has lapsed, within the reserved
    /// quarter of it and before the subscriber (and then the host) disposes the shared producer:
    /// every message still queued is dead-lettered here, instead of waiting for a worker that is
    /// still inside a long handler — all of them FIRST, each copy bounded by the reserve — and only
    /// then surfaced through <see cref="KafkaSubscriberOptions.OnBackgroundFailure"/>, every callback
    /// bounded by what is left of the reserve. Notified first, one slow or hung callback held the
    /// loop: the entries behind it were neither buried nor counted, and the stop outran its budget.
    /// Whatever the reserve cannot cover is counted: the reports not made in one warning, the entries
    /// not even buried in one error (workers that free up later keep routing those through their own
    /// lapse branch).
    /// </summary>
    private async Task RouteUndrainedAsync(TimeSpan reserve)
    {
        using var budget = new CancellationTokenSource(reserve);
        List<(KafkaDelivery Delivery, OperationCanceledException Lapsed)>? recorded = null;
        while (!budget.IsCancellationRequested && _queue.Reader.TryRead(out var delivery))
        {
            Interlocked.Decrement(ref _pendingCount);
            var lapsed = LapsedBeforeStart();
            await RecordLapsedAsync(delivery, lapsed, budget.Token).ConfigureAwait(false);
            (recorded ??= []).Add((delivery, lapsed));
        }

        if (recorded is not null)
        {
            // Off the stop path (StopTimeReports): a callback that works synchronously, or blocks its
            // thread, would hold the stop before there is anything to stop waiting for.
            var budgetToken = budget.Token;
            var invoked = 0;
            await StopTimeReports.RunAsync(
                async () =>
                {
                    foreach (var (delivery, lapsed) in recorded)
                    {
                        Interlocked.Increment(ref invoked);
                        await NotifyBackgroundFailureAsync(delivery, lapsed, budgetToken).ConfigureAwait(false);
                    }
                },
                budgetToken).ConfigureAwait(false);

            // Only a callback that holds its thread leaves any. The loop behind it is not cut short: for
            // a committed message the report may be the only record, so a late one beats none.
            var left = recorded.Count - Volatile.Read(ref invoked);
            if (left > 0)
            {
                SafeLog.Try((Logger, Left: left, Topic: _topic, Reserve: reserve), static state => state.Logger.LogWarning(
                    "OnBackgroundFailure was not invoked for {Count} lapsed already-committed Kafka messages on {Topic} within the {Reserve} reserved after the drain budget lapsed; those it does not reach before the process exits stay unreported. Their dead-letter outcome is logged per message above.",
                    state.Left,
                    state.Topic,
                    state.Reserve));
            }
        }

        // A worker the cancellation cut short (mid-handler, or mid-retry-backoff) settles its own
        // delivery on the way out; the rest of the reserve is theirs, so that copy lands before
        // this method returns and the producer goes away.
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
            SafeLog.Try((Logger, Remaining: remaining, Topic: _topic, Reserve: reserve), static state => state.Logger.LogError(
                "{Remaining} already-committed Kafka messages on {Topic} were neither handled nor dead-lettered within the {Reserve} reserved after the drain budget lapsed; any still queued at process exit are lost (their offsets are committed).",
                state.Remaining,
                state.Topic,
                state.Reserve));
        }
    }

    private static OperationCanceledException LapsedBeforeStart()
        => new("The ACK-after-enqueue drain budget lapsed before this already-committed message was handled.");

    /// <summary>
    /// Settlement of an already-committed message that will never be handled because the drain
    /// budget lapsed: dead-lettered first, since Kafka will not redeliver it, then surfaced through
    /// the callback.
    /// </summary>
    private async Task RouteLapsedAsync(KafkaDelivery delivery, CancellationToken cancellationToken)
    {
        var lapsed = LapsedBeforeStart();
        await RecordLapsedAsync(delivery, lapsed, cancellationToken).ConfigureAwait(false);
        await NotifyBackgroundFailureAsync(delivery, lapsed).ConfigureAwait(false);
    }

    /// <summary>The dead-letter copy of an unstarted message the lapse caught, then the log of what was actually written.</summary>
    private async Task RecordLapsedAsync(KafkaDelivery delivery, Exception lapsed, CancellationToken cancellationToken)
    {
        var copy = await TryDeadLetterAfterCommitAsync(delivery, lapsed, "drain_budget_lapsed_after_commit", 0, cancellationToken).ConfigureAwait(false);
        SafeLog.Try((Logger, Delivery: delivery, Copy: copy, NoCopy: NoCopyOutcome(copy, "message")), static state =>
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
        });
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
    /// disabled — or is unconfirmed, so the caller's log claims only what exists.
    /// </summary>
    private async Task<DeadLetterCopy> TryDeadLetterAfterCommitAsync(
        KafkaDelivery delivery,
        Exception exception,
        string reason,
        int attempts,
        CancellationToken cancellationToken)
    {
        try
        {
            return await DeadLetterAsync(delivery, exception, reason, attempts, cancellationToken).ConfigureAwait(false)
                ? DeadLetterCopy.Written
                : DeadLetterCopy.None;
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
            // CancellationToken — so past the budget the loop kept starting fresh work beyond the
            // host's shutdown budget, and every entry still queued at process exit vanished with
            // no record (its offset was stored at enqueue, so Kafka never redelivers it).
            if (_drainCancellation.IsCancellationRequested)
            {
                await RouteLapsedAsync(delivery, CancellationToken.None).ConfigureAwait(false);
                continue;
            }

            Interlocked.Increment(ref _runningCount);

            try
            {
                await ExecuteWithRetryAsync(delivery).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested)
            {
                // The drain budget lapsed with this already-committed message still unsettled (its
                // handler failed and the retry backoff was cut short): Kafka will not redeliver it,
                // so bury it AND surface the drop through OnBackgroundFailure — an unstarted entry
                // is dead-lettered on this same lapse, and one that already failed once has at
                // least as much reason to leave a record. The copy first, then the callback.
                var copy = await TryDeadLetterAfterCommitAsync(delivery, ex, "drain_budget_lapsed_after_commit", 0, CancellationToken.None).ConfigureAwait(false);
                SafeLog.Try((Logger, Delivery: delivery, Copy: copy, NoCopy: NoCopyOutcome(copy, "message")), static state =>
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
                });
                await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _runningCount);
            }
        }
    }

    private async Task ExecuteWithRetryAsync(KafkaDelivery delivery)
    {
        var attempt = 0;
        while (true)
        {
            attempt++;
            try
            {
                await ExecuteHandlerAsync(
                    delivery,
                    attempt,
                    _drainCancellation.Token,
                    logFailures: false).ConfigureAwait(false);
                return;
            }
            // A flow's hand-back is never a lapse, even once the drain has lapsed:
            // DurableFlowInterruptedException IS an OperationCanceledException, and caught here it
            // was buried as drain_budget_lapsed_after_commit — which replay tooling reads as "never
            // started" — and with dead-lettering disabled its "wake-up is lost" Error became a
            // Warning. It takes the hand-back branch below instead (RabbitMQ parity).
            catch (OperationCanceledException ex) when (_drainCancellation.IsCancellationRequested && ex is not DurableFlowInterruptedException)
            {
                throw;
            }
            catch (Exception ex)
            {
                // Unlimited retries (0) on this path spun a background worker on an already-
                // committed message forever: the bounded queue filled, the poll loop pinned the
                // assignment paused, and the subscriber wedged with no dead-letter record and no
                // OnBackgroundFailure, because both live inside this block. After an early ACK
                // the sibling transports never retry at all, so 0 means a single attempt here.
                //
                // The flow engine's host-stop hand-back ends the ladder at once, too: the offset was
                // committed at enqueue, so there is no delivery to hand back, and every retry would
                // be interrupted by the same stopping host — only the record below is left to write.
                //
                // In both arms the dead-letter copy is written FIRST and the log reports what was
                // actually written; only then is OnBackgroundFailure awaited. Awaited first, a slow
                // callback during the stop (an alert on a timeout-less HTTP client) held the only
                // durable record back until the drain had lapsed and the producer was disposed.
                if (ex is DurableFlowInterruptedException)
                {
                    // A hand-back, not a failure: a Warning (an Error alerted on every deploy that
                    // stopped a host mid-flow), surfaced and dead-lettered under its own reason —
                    // early ACK can never redeliver, and the flow's checkpoints make a replay of
                    // the copy safe. With no copy written (dead-lettering disabled, or the produce
                    // failed) the wake-up is lost: that is an Error, and the log must not claim a copy.
                    var handedBackCopy = await TryDeadLetterAfterCommitAsync(delivery, ex, "handed_back_after_commit", attempt, CancellationToken.None).ConfigureAwait(false);
                    SafeLog.Try((Logger, Error: ex, Delivery: delivery, Copy: handedBackCopy, NoCopy: NoCopyOutcome(handedBackCopy, "wake-up")), static state =>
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
                    });

                    await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
                    return;
                }

                if (MaxDeliveryAttempts <= 0 || ReachedDeliveryAttempts(attempt))
                {
                    var failedCopy = await TryDeadLetterAfterCommitAsync(delivery, ex, "background_handler_failed_after_commit", attempt, CancellationToken.None).ConfigureAwait(false);
                    SafeLog.Try((Logger, Error: ex, Delivery: delivery, Attempts: attempt, Copied: failedCopy == DeadLetterCopy.Written, NoCopy: NoCopyOutcome(failedCopy, "message")), static state => state.Logger.LogError(
                        state.Error,
                        "Kafka background handler failed for already-committed message {Topic}[{Partition}]@{Offset} after {Attempts} attempt(s); {Outcome}.",
                        state.Delivery.Topic,
                        state.Delivery.Partition,
                        state.Delivery.Offset,
                        state.Attempts,
                        state.Copied
                            ? "dead-lettered a copy (background_handler_failed_after_commit)"
                            : state.NoCopy));
                    await NotifyBackgroundFailureAsync(delivery, ex).ConfigureAwait(false);
                    return;
                }

                await Task.Delay(RetryBackoff(attempt), _drainCancellation.Token).ConfigureAwait(false);
            }
        }
    }
}
