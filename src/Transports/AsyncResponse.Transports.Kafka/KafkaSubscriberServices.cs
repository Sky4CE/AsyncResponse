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

    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(KafkaDelivery delivery, CancellationToken cancellationToken);

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>.
    /// <c>BackgroundService.StartAsync</c> does not run <c>ExecuteAsync</c> inline
    /// (Microsoft.Extensions.Hosting.Abstractions 10.0.0 and later), so a throw there would not
    /// fail host startup: it surfaces only through the host's background-exception handling — or
    /// never, when a fast stop discards the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        KafkaMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        KafkaTransportOptionsValidator.EnsureConsumerConfigAccepted(Options, SubscriberRole);
        KafkaTransportOptionsValidator.EnsureProducerConfigAccepted(Options);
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
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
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
                attemptToken => RunSubscriberAsync(serviceDispatcher, attemptToken),
                stoppingToken,
                failures => AsyncResponseRetry.Backoff(
                    failures,
                    Options.SubscriberRetryBaseDelay,
                    Options.SubscriberRetryMaxDelay),
                // Guarded: a logging provider that throws out of this callback would end the
                // supervisor — and with it the subscriber — instead of retrying.
                (ex, retryDelay) => SafeLog.Try(() => Logger.LogWarning(
                    ex,
                    "Kafka subscriber failed for topic {Topic} ({Role}); retrying in {RetryDelay}.",
                    Topic,
                    SubscriberRole,
                    retryDelay)),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay)).ConfigureAwait(false);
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

    private async Task RunSubscriberAsync(KafkaMessageDispatcher? serviceDispatcher, CancellationToken stoppingToken)
    {
        if (Options.CreateTopics)
            await EnsureTopicsAsync(stoppingToken).ConfigureAwait(false);

        var consumer = _consumerFactory.Create(SubscriberRole);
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
                    () => RunPollLoop(consumer, dispatcher, session.Token),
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

    private void RunPollLoop(
        IKafkaConsumerClient consumer,
        KafkaMessageDispatcher dispatcher,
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

            if (message is null)
            {
                dispatcher.WaitBesideWork();
                continue;
            }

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

        // Body-path extraction parses the whole payload, so it is gated on the inbound budget;
        // the field/header path reads metadata only and is unaffected by payload size.
        var correlationId = SubscriberRole is KafkaSubscriberRole.ResponseIngress
            ? IsWithinInboundBudget(payload)
                ? KafkaCorrelationIdExtractor.Extract(message.Headers, payload, Options)
                : null
            : KafkaCorrelationIdExtractor.TryReadHeader(message.Headers, Options.CorrelationIdHeader);

        return new KafkaDelivery(
            message.Topic,
            message.Partition,
            message.Offset,
            payload,
            correlationId,
            message.Headers,
            message.Key);
    }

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
    private readonly IAsyncResponseIngress _ingress;
    private readonly KafkaTransportTopicSchema _topics;
    private readonly WorkerIntakeGate _intakeGate;

    /// <summary>Runs the KafkaWorkerSubscriber operation.</summary>
    public KafkaWorkerSubscriber(
        IOptions<KafkaAsyncResponseTransportOptions> options,
        IKafkaConsumerClientFactory consumerFactory,
        IKafkaProducerClient producer,
        IKafkaAdminClient adminClient,
        IAsyncResponseIngress ingress,
        ILogger<KafkaWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, consumerFactory, producer, adminClient, logger)
    {
        _ingress = ingress;
        _topics = new KafkaTransportTopicSchema(options.Value);
        _intakeGate = new WorkerIntakeGate(hostLifetime);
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
        ILogger<KafkaResponseIngressSubscriber> logger)
        : base(options, consumerFactory, producer, adminClient, logger)
    {
        _ingress = ingress;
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
