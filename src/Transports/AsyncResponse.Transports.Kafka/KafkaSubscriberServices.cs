using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text;

namespace AsyncResponse.Transports.Kafka;

internal abstract class KafkaSubscriberService : BackgroundService
{
    /// <summary>
    /// Whether the payload is within the engine's inbound size budget. Overridden by the response
    /// ingress subscriber, which is the only role that parses the BODY to find a correlation id —
    /// the worker role reads a header and never touches payload size. True by default, for a role
    /// that has no budget to keep.
    /// </summary>
    protected virtual bool IsWithinInboundBudget(string payload) => true;

    /// <summary>
    /// The longest single poll; a longer <see cref="KafkaSubscriberOptions.PollTimeout"/> is made of
    /// several. A poll cannot be interrupted, so this is how late an idle subscriber notices its stop.
    /// </summary>
    private static readonly TimeSpan LongestPoll = TimeSpan.FromSeconds(1);

    private readonly IKafkaConsumerClientFactory _consumerFactory;
    private readonly IKafkaProducerClient _producer;
    private readonly IKafkaAdminClient _adminClient;

    /// <summary>The consumer that <see cref="StartAsync"/> has built, for the first attempt.</summary>
    private IKafkaConsumerClient? _firstConsumer;

    private readonly ReleasedKafkaHandlers _released;
    private readonly ChannelRefusals _refusals = new(TimeProvider.System);

    /// <summary>Trips once the time for this subscriber's handlers is up at a stop: the host no longer waits, or the worker subscriber needs the rest.</summary>
    private readonly CancellationTokenSource _hostGaveUp = new();

    /// <summary>Trips once the stop does not wait for the consumer's close any more either.</summary>
    private readonly CancellationTokenSource _closeGivenUp = new();

    /// <summary>The end of the time allotted to the response subscriber that is kept for leaving the consumer group.</summary>
    private static readonly TimeSpan LeaveTime = TimeSpan.FromSeconds(1);

    /// <summary>Runs the KafkaSubscriberService operation.</summary>
    protected KafkaSubscriberService(
        IOptions<KafkaAsyncResponseTransportOptions> options,
        IKafkaConsumerClientFactory consumerFactory,
        IKafkaProducerClient producer,
        IKafkaAdminClient adminClient,
        ILogger logger)
    {
        Options = options.Value;
        KafkaTransportOptionsValidator.ValidateCommon(Options);
        _consumerFactory = consumerFactory;
        _producer = producer;
        _adminClient = adminClient;
        _released = new ReleasedKafkaHandlers(logger);
        Logger = logger;
    }

    protected KafkaAsyncResponseTransportOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    protected abstract string Topic { get; }
    protected abstract string ConsumerGroup { get; }
    protected abstract KafkaSubscriberOptions SubscriberOptions { get; }
    protected abstract KafkaSubscriberRole SubscriberRole { get; }

    /// <summary>
    /// The host-stop signal the subscriber stops taking new deliveries at (see
    /// <see cref="WorkerIntakeGate"/>): the worker role only — a response subscriber keeps
    /// delivering to the waiters host stop deliberately does not interrupt.
    /// </summary>
    protected virtual WorkerIntakeGate? IntakeGate => null;

    /// <summary>How long the topic keeps a message, as far as somebody has to know it; <c>null</c> for no limit.</summary>
    protected virtual TimeSpan? Retention => null;

    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(KafkaDelivery delivery, CancellationToken cancellationToken);

    /// <summary>Run beside the first attempt that has found its topic, once per start. Never throws.</summary>
    protected virtual Task CheckTopicAsync(CancellationToken stoppingToken) => Task.CompletedTask;

    private int _topicIsChecked;

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>.
    /// <c>BackgroundService.StartAsync</c> does not run <c>ExecuteAsync</c> inline
    /// (Microsoft.Extensions.Hosting.Abstractions 10.0.0 and later), so a throw there would not
    /// fail host startup: it surfaces only through the host's background-exception handling — or
    /// never, when a fast stop discards the queued work.
    /// <para>
    /// The clients are built here too, which contacts no broker. Only the client library knows every setting that it
    /// refuses, and a producer is first needed at the first dead letter where another application publishes the jobs.
    /// </para>
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        KafkaMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        KafkaTransportOptionsValidator.EnsureConsumerConfigAccepted(Options, SubscriberRole);
        KafkaTransportOptionsValidator.EnsureProducerConfigAccepted(Options);
        _producer.EnsureUsable();
        if (Options.CreateTopics)
            _adminClient.EnsureUsable();

        try
        {
            _firstConsumer = _consumerFactory.Create(SubscriberRole);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw KafkaTransportOptionsValidator.NoClientCanBeBuilt("consumer", nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer), ex);
        }

        return base.StartAsync(cancellationToken);
    }

    /// <summary>
    /// Stops the subscriber, for as long as the host waits. Once its shutdown budget is spent the process
    /// is about to end, so the consumer then leaves its group with whatever is still running: a member
    /// that just disappears keeps its partitions until the session time-out.
    /// </summary>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        // The worker subscriber is registered first and so stopped last, in the same host budget. When it
        // ACKs early, its queued jobs are committed, and lost if the process ends before its drain. That
        // time is not this subscriber's: a handler still running here is handled again by another member,
        // and a close that finds no broker goes on beside the drain.
        if (SubscriberRole is KafkaSubscriberRole.ResponseIngress
            && Options is { HostShutdownTimeout: { } hostBudget, WorkerSubscriber: { AckMode: KafkaAckMode.AckAfterEnqueue, BackgroundDrainTimeout: var reserved } })
        {
            var left = hostBudget > reserved ? hostBudget - reserved : TimeSpan.Zero;
            if (left > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
                left = AsyncResponseChannelOptions.MaxTimerBackedTimeout;

            _hostGaveUp.CancelAfter(left - (left / 4 < LeaveTime ? left / 4 : LeaveTime));
            _closeGivenUp.CancelAfter(left);
        }

        await base.StopAsync(cancellationToken).ConfigureAwait(false);

        // It returns once the subscriber has ended, or once the host's token says not to wait longer.
        // Cancel() instead would run what follows, the consumer's close included, on the host's thread.
        if (ExecuteTask is { IsCompleted: false })
            _ = _hostGaveUp.CancelAsync();
    }

    /// <inheritdoc />
    public override void Dispose()
    {
        _ = _hostGaveUp.CancelAsync();
        base.Dispose();
        Interlocked.Exchange(ref _firstConsumer, null)?.Dispose(); // no attempt has come to it
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var state = States?.Add("kafka", SubscriberRole is KafkaSubscriberRole.Worker ? "worker" : "response", Topic);
        if (IntakeGate is { } gate)
            await gate.WaitUntilOpenAsync(state, Logger, TimeProvider.System, stoppingToken).ConfigureAwait(false);

        // The ACK-after-enqueue dispatcher — its queue and workers — belongs to the hosted
        // service, not to one supervised attempt (sibling parity: NATS, SQS, the database
        // transports): each attempt attaches its consumer, and only the host stop drains it. The
        // ack-after-handler dispatcher stays per attempt: its detached handlers are bound to the
        // consumer (and the partition assignment) they were consumed on.
        await using var serviceDispatcher = SubscriberOptions.AckMode is KafkaAckMode.AckAfterEnqueue
            ? CreateDispatcher(consumer: null)
            : null;

        // Its drain begins with the stop, beside whatever the poll thread is still doing: a poll, a
        // malformed message's burial, then the consumer's close. In front of the drain, those would
        // spend shutdown time that startup does not count, and the host would cut the drain short.
        using var drainAtStop = serviceDispatcher is null
            ? default
            : stoppingToken.UnsafeRegister(static queued => _ = ((KafkaMessageDispatcher)queued!).DisposeAsync().AsTask(), serviceDispatcher);

        try
        {
            await SubscriberSupervisor.RunAsync(
                attemptToken => RunSubscriberAsync(serviceDispatcher, state, attemptToken),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(
                    failures,
                    Options.SubscriberRetryBaseDelay,
                    Options.SubscriberRetryMaxDelay),
                // Guarded: a logging provider that throws out of this callback would end the
                // supervisor — and with it the subscriber — instead of retrying.
                (level, ex, retryDelay) => SafeLog.Try(() => Logger.Log(
                    level,
                    ex,
                    "Kafka subscriber failed for topic {Topic} ({Role}); retrying in {RetryDelay}.",
                    Topic,
                    SubscriberRole,
                    retryDelay)),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                state: state).ConfigureAwait(false);
        }
        finally
        {
            // The group has its partitions back, but the process ends with this stop, and under whatever
            // still runs in it. A handler whose partition a rebalance took runs to its end all the same,
            // for as long as the host waits.
            await _released.WaitAsync(Topic, _hostGaveUp.Token).ConfigureAwait(false);
        }
    }

    private KafkaMessageDispatcher CreateDispatcher(IKafkaConsumerClient? consumer)
        => KafkaMessageDispatcher.Create(
            HandleMessageAsync,
            consumer,
            _producer,
            Options,
            SubscriberOptions,
            Logger,
            Topic,
            ConsumerGroup,
            SubscriberRole,
            IntakeGate,
            Options.CreateTopics ? EnsureTopicsAsync : null,
            released: _released,
            refusals: _refusals);

    private async Task RunSubscriberAsync(KafkaMessageDispatcher? serviceDispatcher, SubscriberState? state, CancellationToken stoppingToken)
    {
        if (Options.CreateTopics)
            await EnsureTopicsAsync(stoppingToken).ConfigureAwait(false);

        if (Interlocked.Exchange(ref _topicIsChecked, 1) == 0)
            _ = CheckTopicAsync(stoppingToken);

        var consumer = Interlocked.Exchange(ref _firstConsumer, null) ?? _consumerFactory.Create(SubscriberRole);
        try
        {
            consumer.Subscribe(Topic);

            // One session token per consumer, linked to the host's, so that a stop cancels it. A
            // poll-loop FAULT cancels it too — after the bounded fault teardown below. A
            // detached handler abandoned by that teardown cannot have its offset stored any
            // more, and would otherwise run its whole retry ladder for a consumer that is gone.
            using var session = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            var dispatcher = serviceDispatcher ?? CreateDispatcher(consumer);

            // The service-lifetime dispatcher stores offsets through THIS attempt's consumer until
            // the attempt ends (released before the consumer closes).
            using var attached = serviceDispatcher?.AttachConsumer(consumer);
            if (state is not null && SubscriberRole is KafkaSubscriberRole.Worker)
                state.CountWaitingFlows = () => dispatcher.WaitingFlows;

            SafeLog.Try(() => Logger.LogInformation(
                "Kafka subscriber started. Topic: {Topic}. Group: {ConsumerGroup}. Role: {Role}. AckMode: {AckMode}.",
                Topic,
                ConsumerGroup,
                SubscriberRole,
                SubscriberOptions.AckMode));

            var faulted = false;
            try
            {
                // Consume() blocks the calling thread, so the poll loop runs on a dedicated thread
                // instead of starving the thread pool; the dispatcher's settlements happen on it too
                // (the consumer is touched from no other thread while the loop runs).
                await Task.Factory.StartNew(
                    () => RunPollLoop(consumer, dispatcher, state, session.Token),
                    stoppingToken,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default).ConfigureAwait(false);
            }
            catch (Exception) when (!stoppingToken.IsCancellationRequested)
            {
                // The poll loop failed — an error the client reports from a poll (an authorization
                // failure, a missing topic, committed offsets it could not fetch,
                // max.poll.interval.ms exceeded; it rides out a dropped connection by itself), or
                // under early ACK a malformed message's burial that failed for good — and the
                // supervisor will rebuild the consumer after its backoff.
                // Teardown is BOUNDED here, unlike the graceful stop's. With no limit the rebuild
                // would wait for an unrelated long handler — a durable-flow step awaiting a remote
                // response — and the configured retry policy would not run. Handlers that settle
                // within the budget get their offsets stored (the close below commits them); the
                // rest are abandoned with their offsets unstored, so their messages redeliver on
                // the rebuilt consumer. The service-level ACK-after-enqueue dispatcher is not torn
                // down at all: its queued work keeps running and the rebuilt consumer is attached
                // to it.
                faulted = true;
                await dispatcher.TeardownAfterFaultAsync().ConfigureAwait(false);
                session.Cancel();
                throw;
            }
            finally
            {
                // The loop left on purpose, or a poll failed while it was stopping. In ack-after-handler
                // mode the second case leaves handlers running: their offsets are stored before the
                // consumer commits its final stored offsets below, for as long as the host waits. The
                // ACK-after-enqueue dispatcher is not waited for here: what it still holds is committed
                // already, and this member's partitions would stand still for its whole drain.
                if (!faulted)
                {
                    dispatcher.BeginStop(_hostGaveUp.Token); // had the loop no tick left to do it
                    if (serviceDispatcher is null)
                        await dispatcher.DisposeAsync().ConfigureAwait(false);

                    // Cancelled already by a stop, but not when the loop left the group ahead of it:
                    // a handler a rebalance has orphaned must not go on retrying a message that now
                    // belongs to another member.
                    session.Cancel();
                }
            }
        }
        finally
        {
            if (state is not null)
                state.CountWaitingFlows = null;
            await LeaveGroupAsync(consumer).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Closes the consumer, which commits the stored offsets and leaves the group. Without a broker the client
    /// waits for up to the session time-out there. A stop that has no time left for that goes on without it, and
    /// the close goes on in the background.
    /// </summary>
    private async Task LeaveGroupAsync(IKafkaConsumerClient consumer)
    {
        var leaving = Task.Run(() =>
        {
            CloseQuietly(consumer);
            consumer.Dispose();
        });
        await leaving.WaitAsync(_closeGivenUp.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (leaving.IsCompleted)
        {
            await leaving.ConfigureAwait(false);
            return;
        }

        _ = leaving.ContinueWith(
            static failed => _ = failed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        SafeLog.Try(() => Logger.LogWarning(
            "The Kafka consumer for {Topic} ({Role}) has not left its group in the time this subscriber's stop has, which happens when no broker can be reached. The stop goes on without it. What was handled since the last commit may be handled again.",
            Topic,
            SubscriberRole));
    }

    /// <summary>
    /// Says how the subscriber is doing, after a poll that has not failed. That alone means little: the client goes on trying by
    /// itself, and a poll without a broker brings nothing, like one of an idle topic.
    /// </summary>
    private static void Report(SubscriberState? state, IKafkaConsumerClient consumer, KafkaMessageDispatcher dispatcher)
    {
        if (state is null)
            return;

        if (dispatcher.IntakeClosed)
            state.Paused();
        else if (consumer.IsServed is true)
            state.Receiving();
        else if (consumer.IsServed is false)
            state.Failed();
    }

    /// <summary>
    /// Kafka deletes by age and size whether a message was handled or not, and the client goes on with the oldest one that is left.
    /// Nothing else says that jobs or responses were lost by that, and which.
    /// </summary>
    private void LogDeleted(KafkaIncomingMessage message, long from)
        => SafeLog.Try((Logger, Message: message, From: from, Group: ConsumerGroup), static state => state.Logger.LogError(
            "Kafka has deleted messages of {Topic}[{Partition}] that consumer group {Group} had not handled: offsets {From} to {To}. They are lost, and the subscriber goes on with @{Offset}. A topic deletes what is older than its retention.ms, or exceeds its retention.bytes, whether it was handled or not. Let it keep messages for longer than the group may be away or a durable flow may hold up its partition.",
            state.Message.Topic,
            state.Message.Partition,
            state.Group,
            state.From,
            state.Message.Offset - 1,
            state.Message.Offset));

    private void RunPollLoop(
        IKafkaConsumerClient consumer,
        KafkaMessageDispatcher dispatcher,
        SubscriberState? state,
        CancellationToken stoppingToken)
    {
        var longestPoll = SubscriberOptions.PollTimeout < LongestPoll ? SubscriberOptions.PollTimeout : LongestPoll;
        var paused = false;
        var intakeStopLogged = false;
        while (true)
        {
            // The stop does not end the loop by itself. A rebalance is over only once every member of the
            // group has answered it, and a member answers from inside a poll: one that waits for its last
            // handlers without polling keeps every other replica idle for as long as they run. So it goes
            // on, paused and taking nothing, until the dispatcher has nothing left to settle.
            if (stoppingToken.IsCancellationRequested)
                dispatcher.BeginStop(_hostGaveUp.Token);

            // Handlers that outlived their inline budget are settled here, on the poll thread —
            // the only thread that touches the consumer — before the next poll: offset stored,
            // partition resumed.
            dispatcher.SettleCompleted();

            // Host stop has begun and no handler is left worth staying for: leave the group now, which
            // can be well ahead of this subscriber's own stop. A partition has exactly one owner, so no
            // live replica can run the jobs of this member's partitions while it stays, and the worker
            // subscriber stops last. The jobs would wait for the whole rest of the host to stop — for a
            // web host's drain, whose requests may be waiting for those very jobs.
            if (dispatcher.CanLeaveGroup)
            {
                SafeLog.Try(() => Logger.LogInformation(
                    "Kafka subscriber for {Topic} is leaving its consumer group: the host is stopping, and a live replica can take its partitions over.",
                    Topic));
                return;
            }

            KafkaIncomingMessage? message;
            if (!dispatcher.CanAcceptMore || (paused && !dispatcher.CanResume))
            {
                // A pause throws away what the client has fetched, so a full queue gets a moment first.
                if (!paused && dispatcher.WaitForRoom(stoppingToken))
                    continue;

                // Backpressure — the bounded in-process queue is saturated — or host stop (the
                // intake is closed, and nothing opens it again): stop fetching from the
                // assigned partitions. Keep calling Consume so the broker still sees the consumer
                // polling (max.poll.interval.ms) and rebalance callbacks keep firing.
                // Re-assert the pause on EVERY such tick, not only on the edge: Pause() snapshots
                // the CURRENT assignment, and a partition this member gains meanwhile (from a peer
                // leaving the group) arrives unpaused — an edge-triggered pause would leave it
                // fetching into the full queue. The poll that ran the rebalance may already have
                // returned its first message, which the dispatcher then sets aside. (A
                // partition the pause already covered keeps it across a revoke and a
                // re-assignment: librdkafka holds an application pause on the partition, and the
                // adapter lifts it on one that comes back after the resume below. One handed back
                // while a handler is detached on it is left out until its first message.) Pause is a
                // local librdkafka call (no broker round trip), so the per-tick re-assert is cheap.
                consumer.PauseAssignment();
                if (dispatcher.IntakeClosed && !intakeStopLogged)
                {
                    intakeStopLogged = true;
                    SafeLog.Try(() => Logger.LogInformation(
                        "Kafka subscriber for {Topic} stopped taking new deliveries: the host is stopping. Its assignment is paused; anything consumed from here on is left unsettled for the partition's next owner.",
                        Topic));
                }
                else if (!paused)
                {
                    SafeLog.Try(() => Logger.LogDebug(
                        "Kafka subscriber for {Topic} paused its assignment: the in-process queue is full.",
                        Topic));
                }

                paused = true;

                // Once the host is stopping nothing can lift the pause any more, and without a
                // detached handler to settle (early ACK; the other mode has left the group by now)
                // a full poll timeout per tick keeps the member alive.
                message = consumer.Consume(dispatcher.IntakeClosed && !dispatcher.HasDetachedWork
                    ? longestPoll
                    : SubscriberOptions.BackpressurePollDelay);
            }
            else
            {
                if (paused)
                {
                    consumer.ResumeAssignment();
                    paused = false;
                    SafeLog.Try(() => Logger.LogDebug(
                        "Kafka subscriber for {Topic} resumed its assignment: in-process queue capacity freed.",
                        Topic));
                }

                // With detached handlers in flight, poll in short slices so a completion is
                // settled within one of them instead of after a full PollTimeout; the
                // slice is what bounds the resume latency of the paused partition.
                message = consumer.Consume(dispatcher.HasDetachedWork
                    ? dispatcher.PollBesideWork
                    : longestPoll);
            }

            Report(state, consumer, dispatcher);
            if (message is null)
            {
                dispatcher.WaitBesideWork();
                continue;
            }

            if (message.DeletedFrom is { } deletedFrom)
                LogDeleted(message, deletedFrom);

            if (dispatcher.IntakeClosed || stoppingToken.IsCancellationRequested)
            {
                // Consumed after host stop began — fetched before the pause took hold, or in the very
                // poll the gate closed during. Neither started nor settled: its offset is not stored
                // (and nothing later of its partition is, since nothing more is taken), so the
                // partition's next owner redelivers it. Taken under early ACK it would be committed
                // at enqueue, and a flow wake-up — the very kind this host's own timer hand-overs
                // have just published for a live replica — would run into the stopping host's
                // hand-back and become a dead-letter copy stranding its flow. Taken under
                // ack-after-handler it would spend a delivery and make the graceful stop wait for it.
                // Its offset is still looked at: a rebalance during the stop — another replica of the
                // same deploy leaving — hands partitions straight back, and the first message of one
                // tells whether the handler still finishing on it may store its own offset.
                dispatcher.ObserveUnsettled(message);
                SafeLog.Try((Logger, Message: message), static state => state.Logger.LogDebug(
                    "Kafka message {Topic}[{Partition}]@{Offset} was consumed after the host began stopping; left unsettled for the partition's next owner.",
                    state.Message.Topic,
                    state.Message.Partition,
                    state.Message.Offset));
                continue;
            }

            KafkaDelivery delivery;
            try
            {
                delivery = CreateDelivery(message);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A foreign/malformed message can never be handled; dead-letter and commit it so
                // its partition advances instead of re-failing on every subscriber restart.
                //
                // Deliberately every non-cancellation exception, not just InvalidDataException:
                // CreateDelivery also runs correlation-id extraction, and anything that escapes
                // here faults the poll loop with the offset unstored, so the same message re-throws
                // after every supervisor restart and the whole subscriber (all assigned partitions)
                // stops advancing — MaxDeliveryAttempts cannot help, because it is keyed on a
                // delivery this path never constructed.
                //
                // Through the dispatcher's partition ordering, not a direct discard: storing this
                // message's offset while an earlier message of the same partition is still being
                // handled (detached) commits the partition PAST that unfinished message, and a
                // crash after the commit skips it for good with no dead-letter copy anywhere.
                dispatcher.AcceptUnprocessable(message, ex, stoppingToken);
                continue;
            }

            // Enqueues the message (or sets it aside), settles it inline within DetachHandlerAfter, or
            // detaches its handler and returns; either way the poll thread is back here within the
            // validated poll gap.
            dispatcher.Accept(delivery, stoppingToken);
        }
    }

    private async Task EnsureTopicsAsync(CancellationToken cancellationToken)
    {
        var topics = new List<string>(2) { Topic };
        if (Options.DeadLetterEnabled)
            topics.Add(new KafkaTransportTopicSchema(Options).DeadLetterTopicFor(Topic));

        await _adminClient.EnsureTopicsAsync(
            topics,
            Options.TopicNumPartitions,
            Options.TopicReplicationFactor,
            cancellationToken).ConfigureAwait(false);
    }

    private KafkaDelivery CreateDelivery(KafkaIncomingMessage message)
    {
        var payload = message.Payload is { Length: > 0 }
            ? Encoding.UTF8.GetString(message.Payload)
            : null;
        if (string.IsNullOrWhiteSpace(payload))
        {
            throw new InvalidDataException(
                $"Kafka message {message.Topic}[{message.Partition}]@{message.Offset} does not contain a payload.");
        }

        // Body-path extraction parses the whole payload, so it gets none over the inbound budget;
        // the field/header path reads metadata only and is unaffected by payload size.
        var correlationId = SubscriberRole is KafkaSubscriberRole.ResponseIngress
            ? KafkaCorrelationIdExtractor.Extract(message.Headers, IsWithinInboundBudget(payload) ? payload : string.Empty, Options)
            : KafkaCorrelationIdExtractor.TryReadHeader(message.Headers, Options.CorrelationIdHeader);

        return new KafkaDelivery(
            message.Topic,
            message.Partition,
            message.Offset,
            payload,
            correlationId,
            message.Headers,
            message.Key,
            message.WrittenAtUtc is { } writtenAtUtc && Retention is { } retention ? EndOf(writtenAtUtc, retention) : null);
    }

    private static DateTime? EndOf(DateTime writtenAtUtc, TimeSpan retention)
        => retention < DateTime.MaxValue - writtenAtUtc ? writtenAtUtc + retention : null;

    private void CloseQuietly(IKafkaConsumerClient consumer)
    {
        try
        {
            // Commits stored offsets and leaves the group cleanly so partitions rebalance
            // immediately instead of waiting for the session timeout.
            consumer.Close();
        }
        catch (Exception ex)
        {
            SafeLog.Try(() => Logger.LogWarning(
                ex,
                "Kafka consumer for topic {Topic} ({Role}) failed to close cleanly; uncommitted offsets will be redelivered.",
                Topic,
                SubscriberRole));
        }
    }
}

internal sealed class KafkaWorkerSubscriber : KafkaSubscriberService
{
    /// <summary>The first and the longest pause before the topic's configuration is asked for once more.</summary>
    private static readonly TimeSpan FirstPause = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestPause = TimeSpan.FromMinutes(1);

    private readonly IAsyncResponseIngress _ingress;
    private readonly IKafkaAdminClient _adminClient;
    private readonly KafkaTransportTopicSchema _topics;
    private readonly WorkerIntakeGate _intakeGate;
    private readonly bool _hasFlows;

    /// <summary>What the topic says itself about how long it keeps a job, in place of the option where that is longer.</summary>
    private volatile KafkaTopicRetention? _ofTheTopic;

    /// <summary>Runs the KafkaWorkerSubscriber operation.</summary>
    public KafkaWorkerSubscriber(
        IOptions<KafkaAsyncResponseTransportOptions> options,
        IKafkaConsumerClientFactory consumerFactory,
        IKafkaProducerClient producer,
        IKafkaAdminClient adminClient,
        IAsyncResponseIngress ingress,
        ILogger<KafkaWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null,
        IEnumerable<DurableFlowRegistration>? flows = null)
        : base(options, consumerFactory, producer, adminClient, logger)
    {
        _ingress = ingress;
        _adminClient = adminClient;
        States = states;
        _topics = new KafkaTransportTopicSchema(options.Value);
        _intakeGate = new WorkerIntakeGate(hostLifetime, states);
        _hasFlows = flows?.Any() ?? false;
    }

    /// <summary>
    /// Starts the subscriber, and says once what durable flows do to the jobs beside them here: a flow that waits holds its
    /// partition, which nothing shows until all of them stand still.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        var start = base.StartAsync(cancellationToken);
        if (_hasFlows && Options.WorkerSubscriber.AckMode is KafkaAckMode.AckAfterHandlerCompletes)
        {
            SafeLog.Try((Logger, Topic), static state => state.Logger.LogWarning(
                "This application runs durable flows over the Kafka topic {Topic}. Kafka settles the messages of a partition only in their order, so a flow that waits for an answer or a timer holds its partition, and the jobs behind it wait as well. No more flows can wait at once than the topic has partitions; then no job runs. Give the topic many partitions, set {Option} so that timers make room, and let no step wait for a job of this application. Another transport does not have this limit.",
                state.Topic,
                $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.MaxInProcessParkDuration)}"));
        }

        return start;
    }

    /// <inheritdoc />
    protected override TimeSpan? Retention
        => _ofTheTopic?.Time is { } time && !(Options.WorkerTopicRetention < time) ? time : Options.WorkerTopicRetention;

    /// <summary>
    /// Compares <see cref="KafkaAsyncResponseTransportOptions.WorkerTopicRetention"/> with what the topic says. A durable flow
    /// waits for as long as the option allows for, and one that waits for longer than the topic keeps its wake-up is lost with
    /// it when the process ends, along with the jobs behind it.
    /// </summary>
    protected override async Task CheckTopicAsync(CancellationToken stoppingToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                if (await _adminClient.GetRetentionAsync(Topic, stoppingToken).ConfigureAwait(false) is { } ofTheTopic)
                {
                    _ofTheTopic = ofTheTopic;
                    WarnOfShortRetention(ofTheTopic);
                }

                return;
            }
            catch (Exception ex) when (KafkaTransportRetry.IsRefusal(ex))
            {
                SafeLog.Try((Logger, Error: ex, Topic, Option: RetentionOption, Value: Options.WorkerTopicRetention), static state => state.Logger.LogInformation(
                    state.Error,
                    "How long the Kafka topic {Topic} keeps its messages could not be read, which takes the right to describe its configuration. Make sure that {Option} ({Value}) is not longer than the topic's retention.ms.",
                    state.Topic,
                    state.Option,
                    state.Value));
                return;
            }
            catch (Exception ex)
            {
                if (stoppingToken.IsCancellationRequested)
                    return;

                SafeLog.Try((Logger, Error: ex, Topic), static state => state.Logger.LogDebug(
                    state.Error,
                    "How long the Kafka topic {Topic} keeps its messages could not be read yet; it is tried again.",
                    state.Topic));
            }

            await Task.Delay(AsyncResponseRetry.Backoff(attempt, FirstPause, LongestPause), stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private const string RetentionOption = $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.WorkerTopicRetention)}";

    private void WarnOfShortRetention(KafkaTopicRetention ofTheTopic)
    {
        if (ofTheTopic.Time is { } time && !(Options.WorkerTopicRetention <= time))
        {
            SafeLog.Try((Logger, Topic, Time: time, Option: RetentionOption, Value: Options.WorkerTopicRetention), static state => state.Logger.LogWarning(
                "The Kafka topic {Topic} deletes a message after {Retention} (retention.ms), handled or not, but {Option} is {Value}. This subscriber goes by the topic. Set the option to the topic's value, or less, in every host that runs durable flows, or let the topic keep its messages for longer.",
                state.Topic,
                state.Time,
                state.Option,
                state.Value?.ToString() ?? "null (no limit)"));
        }

        if (ofTheTopic.BytesPerPartition is { } bytes)
        {
            // It takes a partition that stands still, which only flows bring about.
            SafeLog.Try((Logger, Level: _hasFlows ? LogLevel.Warning : LogLevel.Information, Topic, Bytes: bytes), static state => state.Logger.Log(
                state.Level,
                "The Kafka topic {Topic} deletes the oldest messages of a partition once it is larger than {Bytes} bytes (retention.bytes), handled or not. While a durable flow waits, everything written to its partition waits behind it. More than that much of it, and the wake-up of the flow and the jobs behind it are lost. Switch retention.bytes off for this topic (-1), or make sure that it holds what is written during the longest wait.",
                state.Topic,
                state.Bytes));
        }
    }

    protected override string Topic => _topics.WorkerTopic;
    protected override string ConsumerGroup => Options.WorkerConsumerGroup;
    protected override KafkaSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override KafkaSubscriberRole SubscriberRole => KafkaSubscriberRole.Worker;
    protected override WorkerIntakeGate IntakeGate => _intakeGate;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(KafkaDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Payload);
}

internal sealed class KafkaResponseIngressSubscriber : KafkaSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private readonly KafkaTransportTopicSchema _topics;

    /// <summary>Runs the KafkaResponseIngressSubscriber operation.</summary>
    public KafkaResponseIngressSubscriber(
        IOptions<KafkaAsyncResponseTransportOptions> options,
        IKafkaConsumerClientFactory consumerFactory,
        IKafkaProducerClient producer,
        IKafkaAdminClient adminClient,
        IAsyncResponseIngress ingress,
        ILogger<KafkaResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, consumerFactory, producer, adminClient, logger)
    {
        _ingress = ingress;
        States = states;
        _topics = new KafkaTransportTopicSchema(options.Value);
    }

    protected override string Topic => _topics.ResponseTopic;
    protected override string ConsumerGroup => Options.ResponseConsumerGroup;
    protected override KafkaSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override KafkaSubscriberRole SubscriberRole => KafkaSubscriberRole.ResponseIngress;

    /// <inheritdoc />
    protected override bool IsWithinInboundBudget(string payload) => !_ingress.IsOverInboundBudget(payload);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(KafkaDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Payload, delivery.CorrelationId);
}
