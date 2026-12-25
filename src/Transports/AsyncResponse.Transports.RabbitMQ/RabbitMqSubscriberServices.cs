using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text;

namespace AsyncResponse.Transports.RabbitMQ;

internal abstract class RabbitMqSubscriberService : BackgroundService
{
    private readonly IRabbitMqConnectionFactory _connectionFactory;

    /// <summary>Runs the RabbitMqSubscriberService operation.</summary>
    protected RabbitMqSubscriberService(
        IOptions<RabbitMqAsyncResponseOptions> options,
        ILogger logger)
        : this(options, logger, new RabbitMqConnectionFactoryAdapter(options.Value, logger))
    {
    }

    /// <summary>Runs the RabbitMqSubscriberService operation.</summary>
    protected RabbitMqSubscriberService(
        IOptions<RabbitMqAsyncResponseOptions> options,
        ILogger logger,
        IRabbitMqConnectionFactory connectionFactory)
    {
        Options = options.Value;
        Logger = logger;
        _connectionFactory = connectionFactory;
    }

    protected RabbitMqAsyncResponseOptions Options { get; }

    /// <summary>
    /// Runs the pauses of failed deliveries, and the drain after an early ACK; tests replace it before the start.
    /// </summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    protected abstract string QueueName { get; }
    protected abstract RabbitMqSubscriberOptions SubscriberOptions { get; }
    protected abstract RabbitMqSubscriberRole SubscriberRole { get; }

    /// <summary>
    /// The host lifetime whose stop closes this subscriber's intake — the worker subscriber's only;
    /// <c>null</c> for the response subscriber, which keeps serving waiters through the stop.
    /// </summary>
    protected virtual IHostApplicationLifetime? IntakeLifetime => null;
    /// <summary>Ensures the required resource exists.</summary>
    protected abstract Task EnsureTopologyAsync(IRabbitMqChannel channel, CancellationToken cancellationToken);
    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken);

    /// <summary>Deliveries with the same answer are handled one after the other, in their order; <c>null</c> for no order.</summary>
    protected virtual string? OrderOf(RabbitMqDelivery delivery) => null;

    /// <summary>
    /// Validates the subscriber options here, so that a bad one fails the host's start. At the top
    /// of <c>ExecuteAsync</c> it would not: from Microsoft.Extensions.Hosting.Abstractions 10.0.0
    /// on, <c>BackgroundService.StartAsync</c> only queues that method, and a throw there surfaces
    /// only through the host's background-exception handling, or never, when a fast stop discards
    /// the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        _ = QueueName; // Resolving the name enforces its Required check at startup too.
        RabbitMqMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        WarnAboutASharedAddress();
        return base.StartAsync(cancellationToken);
    }

    /// <summary>
    /// A queue renamed to keep two deployments apart, on the exchange and routing key every deployment has by
    /// default: the exchange copies each message to both queues. One application may be set up like that on
    /// purpose, so it is a warning.
    /// </summary>
    private void WarnAboutASharedAddress()
    {
        var isWorker = SubscriberRole is RabbitMqSubscriberRole.Worker;
        var (exchange, routingKey, defaultName) = isWorker
            ? (Options.WorkerExchange, Options.WorkerRoutingKey, RabbitMqAsyncResponseOptions.DefaultWorkerName)
            : (Options.ResponseExchange, Options.ResponseRoutingKey, RabbitMqAsyncResponseOptions.DefaultResponseName);
        if (StringComparer.Ordinal.Equals(QueueName, defaultName)
            || !StringComparer.Ordinal.Equals(exchange, defaultName)
            || !StringComparer.Ordinal.Equals(routingKey, defaultName))
        {
            return;
        }

        var prefix = isWorker ? "Worker" : "Response";
        SafeLog.Try(() => Logger.LogWarning(
            "{QueueOption} is '{Queue}', but {ExchangeOption} and {RoutingKeyOption} still have their default '{DefaultName}'. The exchange copies every message to each queue bound with that key, so if another deployment on this virtual host keeps these two defaults as well, both {Effect}. Give every deployment an exchange, a routing key and a queue of its own. If this is the only deployment here, ignore this.",
            $"{prefix}Queue",
            QueueName,
            $"{prefix}Exchange",
            $"{prefix}RoutingKey",
            defaultName,
            isWorker ? "run every job of either" : "handle every response to either"));
    }

    /// <summary>
    /// "Unlimited" is what the cap of 0 says, and what the application gets nearly everywhere: then no message ever reaches
    /// the dead-letter exchange that may be set beside it. Not on a quorum queue of RabbitMQ 4.0 to 4.2: there the broker drops
    /// the message after a limit of its own, and tells nobody. The type of the queue cannot be seen from here.
    /// </summary>
    private void WarnAboutAnUnlimitedCap()
    {
        if (SubscriberOptions.AckMode is not RabbitMqAckMode.AckAfterHandlerCompletes || SubscriberOptions.MaxDeliveryAttempts > 0)
            return;

        var option = $"{(SubscriberRole is RabbitMqSubscriberRole.Worker ? nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber) : nameof(RabbitMqAsyncResponseOptions.ResponseSubscriber))}.{nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts)}";
        if (!string.IsNullOrWhiteSpace(Options.DeadLetterExchange))
        {
            SafeLog.Try(() => Logger.LogWarning(
                "{OptionName} is 0 (unlimited) for queue {Queue}: a message that always fails is tried again for ever, and none is ever sent to {DeadLetterExchangeOption} '{DeadLetterExchange}', unless the queue has a delivery limit of its own. Set a cap of 5 or more, so that such a message ends there.",
                option,
                QueueName,
                nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange),
                Options.DeadLetterExchange));
            return;
        }

        SafeLog.Try(() => Logger.LogWarning(
            "{OptionName} is 0 (unlimited) for queue {Queue}, and no {DeadLetterExchangeOption} is set. If that is a quorum queue on RabbitMQ 4.0 to 4.2, the broker drops a message after 20 returns (its own delivery-limit), and says nothing; failures {RedeliveryDelay} apart get there within minutes. Set a cap of 5 or more and {DeadLetterExchangeOption}, so that such a message is kept. On any other queue a message that always fails is tried again for ever.",
            option,
            QueueName,
            nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange),
            SubscriberOptions.RedeliveryDelay,
            nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange)));
    }

    /// <summary>
    /// Dead-letter settings that look complete and lead nowhere: a park queue that nothing can get to, and an exchange that
    /// this package declares without a queue behind it. The broker drops what comes there, and says nothing.
    /// </summary>
    private void WarnAboutADeadLetterPathThatLeadsNowhere()
    {
        if (string.IsNullOrWhiteSpace(Options.DeadLetterExchange))
        {
            if (string.IsNullOrWhiteSpace(Options.ParkQueue))
                return;

            SafeLog.Try(() => Logger.LogWarning(
                "{ParkQueueOption} is '{ParkQueue}' for queue {Queue}, but no {DeadLetterExchangeOption} is set. Only a message that a dead-letter exchange has brought back before is parked, so nothing ever gets to the park queue, and a message that has failed for the last time (with a park queue that is its second failure) is dropped by the broker. Set {DeadLetterExchangeOption} and {DeadLetterQueueOption}, or remove the park queue. If a policy of the broker supplies the exchange, ignore this.",
                nameof(RabbitMqAsyncResponseOptions.ParkQueue),
                Options.ParkQueue,
                QueueName,
                nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange),
                nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange),
                nameof(RabbitMqAsyncResponseOptions.DeadLetterQueue)));
        }
        else if (Options.DeclareTopology && string.IsNullOrWhiteSpace(Options.DeadLetterQueue))
        {
            SafeLog.Try(() => Logger.LogWarning(
                "{DeadLetterExchangeOption} is '{DeadLetterExchange}' for queue {Queue}, and {DeadLetterQueueOption} is not set: this package declares the exchange and no queue behind it, and the broker drops what an exchange has no queue for. Set {DeadLetterQueueOption}. If you have bound a queue to that exchange yourself, ignore this.",
                nameof(RabbitMqAsyncResponseOptions.DeadLetterExchange),
                Options.DeadLetterExchange,
                QueueName,
                nameof(RabbitMqAsyncResponseOptions.DeadLetterQueue),
                nameof(RabbitMqAsyncResponseOptions.DeadLetterQueue)));
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var state = States?.Add("rabbitmq", SubscriberRole is RabbitMqSubscriberRole.Worker ? "worker" : "response", QueueName);
        if (IntakeLifetime is { } lifetime)
            await new WorkerIntakeGate(lifetime, States).WaitUntilOpenAsync(state, Logger, Clock, stoppingToken).ConfigureAwait(false);

        var queue = QueueName;
        WarnAboutAnUnlimitedCap();
        WarnAboutADeadLetterPathThatLeadsNowhere();

        // A classic queue does not count a requeue, so the resolved attempt for a plain requeued delivery
        // never exceeds 2 there. Warn once at startup instead of silently never enforcing the cap.
        if (SubscriberOptions.AckMode is RabbitMqAckMode.AckAfterHandlerCompletes
            && SubscriberOptions.MaxDeliveryAttempts > 2)
        {
            SafeLog.Try(() => Logger.LogWarning(
                "RabbitMQ {OptionName} is {MaxDeliveryAttempts} for queue {Queue} ({Role}). If that is a classic queue, attempts beyond 2 cannot be counted: "
                + "RabbitMQ does not count its requeues, so the cap only takes effect once a TTL-retry dead-letter cycle re-delivers the message "
                + "through a dead-letter exchange. Until then the effective cap is 2 — a failing message is rejected on its second delivery rather "
                + "than requeued without limit. When the broker itself has crashed, every message that waits in a classic queue counts as delivered "
                + "before. A quorum queue does count, and there a failing handler gets exactly that many attempts, unless its "
                + "dead-letter exchange leads back in such a cycle: then set ParkQueue as well, or the cycle adds up to as many again.",
                nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts),
                SubscriberOptions.MaxDeliveryAttempts,
                queue,
                SubscriberRole));
        }

        // The dispatcher, and with it the ACK-after-enqueue queue and its workers, belongs to the
        // hosted service and not to one supervised attempt, because disposing it IS the stop-time
        // drain. Owned by an attempt, that drain would run on every channel fault of a host that is
        // NOT stopping (a broker restart, a network blip, a channel-level protocol close):
        // consumption would pause for the whole drain budget, and already-ACKed work would then be
        // dead-lettered as "drain budget lapsed". Each attempt only attaches its channel
        // (AttachChannel), and only the host stop drains.
        //
        // The parks and dead-letter copies belong to the service as well, and to no attempt's channel at
        // all: see RabbitMqPublisher. It does not connect before it is needed.
        var copies = new RabbitMqPublisher(Options, _connectionFactory, "copy of a message", GetType());
        try
        {
            await using var dispatcher = RabbitMqMessageDispatcher.Create(
                HandleMessageAsync,
                Options,
                SubscriberOptions,
                Logger,
                queue,
                SubscriberRole,
                IntakeLifetime,
                copies,
                OrderOf,
                Clock);
            if (state is not null && dispatcher.CountWaitingFlows is { } countWaitingFlows)
                (state.CountWaitingFlows, state.WaitingLimit) = (countWaitingFlows, SubscriberOptions.MaxWaitingJobs);

            await SubscriberSupervisor.RunAsync(
                ct => RunSubscriberAsync(dispatcher, copies, queue, state, ct),
                stoppingToken,
                // Covers failed startup and a mid-run consumer/channel termination alike. Jittered
                // backoff, not NetworkRecoveryInterval (which paces the CLIENT's automatic recovery
                // of an existing connection): a broker restart drops every consumer on every
                // replica at once, and a flat shared delay reconnects them all on the same tick.
                failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                // Guarded: a throwing logging provider must not end the restart loop it reports on.
                (level, ex, retryDelay) => SafeLog.Try(() => Logger.Log(
                    level,
                    ex,
                    "RabbitMQ subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                    queue,
                    SubscriberRole,
                    retryDelay)),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                state: state).ConfigureAwait(false);
        }
        finally
        {
            // After the dispatcher, whose drain still writes copies. Done already, unless the stop came
            // between two attempts.
            await RabbitMqBoundedClose.DisposeWithinAsync(copies, Options.ShutdownTimeout).ConfigureAwait(false);
        }
    }

    private async Task RunSubscriberAsync(RabbitMqMessageDispatcher dispatcher, RabbitMqPublisher copies, string queue, SubscriberState? state, CancellationToken stoppingToken)
    {
        IRabbitMqConnection? connection = null;
        IRabbitMqChannel? channel = null;
        RabbitMqConsumer? consumer = null;
        var closesLapsed = false;

        // At a stop the connection of the copies is closed beside the consumer's, not after it: the startup
        // budget counts one ShutdownTimeout for all closes together.
        Task? copiesClosed = null;
        try
        {
            // Every step up to the consume ends with the stop, whether the broker has answered or not:
            // the client ignores the token once a request is sent, and a stop that waited out the
            // client's own timeout would drain the jobs already ACKed after the host's budget is gone.
            connection = await RabbitMqBoundedClose.UntilCancelledAsync(
                _connectionFactory.CreateConnectionAsync(stoppingToken),
                Options.ShutdownTimeout,
                stoppingToken).ConfigureAwait(false);
            // This channel consumes and settles; it publishes nothing.
            channel = await RabbitMqBoundedClose.UntilCancelledAsync(
                connection.CreateChannelAsync(cancellationToken: stoppingToken),
                Options.ShutdownTimeout,
                stoppingToken).ConfigureAwait(false);
            await RabbitMqBoundedClose.UntilCancelledAsync(EnsureTopologyAsync(channel, stoppingToken), stoppingToken).ConfigureAwait(false);
            await RabbitMqBoundedClose.UntilCancelledAsync(channel.BasicQosAsync(SubscriberOptions.PrefetchCount, stoppingToken), stoppingToken).ConfigureAwait(false);

            // Bound before the first delivery can arrive, released when this attempt ends: a delivery still
            // waiting for a free background slot is then given up.
            using var attached = dispatcher.AttachChannel(channel);

            SafeLog.Try(() => Logger.LogInformation(
                "RabbitMQ subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
                queue,
                SubscriberRole,
                SubscriberOptions.AckMode));

            var consuming = channel.BasicConsumeAsync(
                queue,
                delivery => dispatcher.HandleAsync(delivery, channel, stoppingToken),
                stoppingToken);
            await RabbitMqBoundedClose.UntilCancelledAsync(consuming, stoppingToken).ConfigureAwait(false);
            consumer = await consuming.ConfigureAwait(false);

            // The broker has the consumer, on a channel that is open: that is all a queue without messages lets anybody
            // know, and the heartbeat ends it when the broker is gone. A worker subscriber takes nothing more once its host
            // has begun to stop.
            state?.Receiving();
            using var pausing = IntakeLifetime?.ApplicationStopping.Register(static subscriber => ((SubscriberState?)subscriber)?.Paused(), state);

            // Park until host shutdown or consumer termination. The termination task is the only signal
            // that deliveries stopped (broker-side basic.cancel and channel-level closes raise no
            // exception here), so parking on the stopping token alone would keep a dead subscription
            // alive forever. A registration-fed TCS instead of an infinite Task.Delay: a faulted
            // iteration must not leak one timer + token registration per rebuild.
            var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using (stoppingToken.Register(() => stopped.TrySetResult()))
            {
                var first = await Task.WhenAny(consumer.Terminated, stopped.Task).ConfigureAwait(false);

                // A client-initiated cancel during shutdown also completes Terminated (cancel-ok raises
                // UnregisteredAsync), so termination is a failure only while the host is still running.
                // Throwing hands control to the ExecuteAsync retry loop: the finally below disposes this
                // connection/channel, and the loop rebuilds both plus the consumer after backoff.
                // The dispatcher is NOT drained on this path: it outlives the attempt, its queued
                // already-ACKed work keeps running, and the next attempt's channel is attached to it.
                if (first == consumer.Terminated && !stoppingToken.IsCancellationRequested)
                {
                    var reason = await consumer.Terminated.ConfigureAwait(false);
                    throw new InvalidOperationException(
                        $"RabbitMQ consumer for queue '{queue}' ({SubscriberRole}) stopped receiving: {reason}.");
                }
            }

            using var shutdown = new CancellationTokenSource(Options.ShutdownTimeout);
            try
            {
                // Bounded here as well: the client ignores the token once the request is sent.
                if (!await RabbitMqBoundedClose.WithinAsync(channel.BasicCancelAsync(consumer.ConsumerTag, shutdown.Token), Options.ShutdownTimeout).ConfigureAwait(false))
                    throw new TimeoutException($"The broker did not confirm the consumer cancel within ShutdownTimeout ({Options.ShutdownTimeout}).");
            }
            catch (Exception ex) when (stoppingToken.IsCancellationRequested)
            {
                // A cancel that fails or outlives ShutdownTimeout must not skip the drain below. If its
                // exception left this method, the channel and connection would be disposed first, and
                // the in-flight wait, which exists to precede that close, would come after it, from the
                // service-level `await using`. A consumer still registered meanwhile is harmless: the
                // awaiting dispatcher starts nothing once stoppingToken is cancelled, and the queued
                // one leaves whatever arrives after its drain began un-ACKed until the channel close
                // below requeues it. Guarded, for the same reason: a throwing logging provider must not
                // skip the drain either.
                SafeLog.Try(() => Logger.LogWarning(
                    ex,
                    "RabbitMQ consumer cancel for queue {Queue} ({Role}) failed while stopping; draining and closing the channel anyway.",
                    queue,
                    SubscriberRole));
            }

            // Host stop only (the termination path above threw): drain BEFORE closing the channel and
            // connection (Kafka parity: "leaving the await-using scope drains ... before the consumer
            // commits"). ACK-after-enqueue: the background queue, whose dead-letter copies need their
            // connection. ACK-after-handler: the handler still running, so its ACK lands before the
            // close instead of the close requeueing a finished job for a peer to run again.
            // DisposeAsync is idempotent, so the service-level `await using` unwind is a no-op.
            await dispatcher.DisposeAsync().ConfigureAwait(false);
            copiesClosed = RabbitMqBoundedClose.DisposeWithinAsync(copies, Options.ShutdownTimeout);

            // A fresh budget for the closes. The drain above can run up to BackgroundDrainTimeout,
            // longer than the 5 s ShutdownTimeout, so the token armed for BasicCancel may be cancelled
            // by now: CloseAsync would throw on it, and the connection close would be skipped.
            // The token alone does not bound them, though (RabbitMqBoundedClose). One ShutdownTimeout
            // bounds both closes, as the startup budget counts it; past it they are abandoned, and the
            // connection is aborted and disposed in the background.
            using var closeBudget = new CancellationTokenSource(Options.ShutdownTimeout);
            var closeStarted = Stopwatch.GetTimestamp();
            if (!await RabbitMqBoundedClose.WithinAsync(channel.CloseAsync(closeBudget.Token), Options.ShutdownTimeout).ConfigureAwait(false)
                || !await RabbitMqBoundedClose.WithinAsync(
                    connection.CloseAsync(Options.ShutdownTimeout, closeBudget.Token),
                    Options.ShutdownTimeout - Stopwatch.GetElapsedTime(closeStarted)).ConfigureAwait(false))
            {
                closesLapsed = true;
                RabbitMqBoundedClose.AbortInBackground(connection);
                SafeLog.Try(() => Logger.LogWarning(
                    "Closing the RabbitMQ channel and connection for queue {Queue} ({Role}) did not complete within ShutdownTimeout ({ShutdownTimeout}); aborting the connection. The broker requeues whatever this consumer left un-ACKed.",
                    queue,
                    SubscriberRole,
                    Options.ShutdownTimeout));
            }
        }
        finally
        {
            // A stop that interrupted the build never reached the drain above. It comes first here as
            // well: a broker that does not answer costs the disposes below two ShutdownTimeouts, and
            // jobs already ACKed are lost if the host's budget runs out before they are drained.
            if (consumer is null && stoppingToken.IsCancellationRequested)
            {
                await dispatcher.DisposeAsync().ConfigureAwait(false);
                copiesClosed = RabbitMqBoundedClose.DisposeWithinAsync(copies, Options.ShutdownTimeout);
            }

            // Bounded: disposing a channel that is still open waits for a close the broker may never
            // answer. Lapsed closes left both to the background abort, which has no budget to keep.
            if (!closesLapsed)
            {
                if (channel is not null)
                    await RabbitMqBoundedClose.DisposeWithinAsync(channel, Options.ShutdownTimeout).ConfigureAwait(false);
                if (connection is not null)
                    await RabbitMqBoundedClose.DisposeWithinAsync(connection, Options.ShutdownTimeout).ConfigureAwait(false);
            }

            if (copiesClosed is not null)
                await copiesClosed.ConfigureAwait(false);

            // Only once the connection is gone. Closing it first loses nothing: the broker has taken the
            // running handler's delivery back, or its queue is deleted and there is nothing left to settle.
            // Waiting first would give the client's automatic recovery the time to reconnect and register this
            // attempt's consumer again, holding a prefetch of deliveries for a consumer nobody serves.
            if (consumer is not null)
                await WaitForRunningHandlersAsync(dispatcher, consumer, queue, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Waits for the handlers the lost consumer left running, for at most
    /// <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/>, so that one about to finish is not
    /// overlapped here by the redelivery of its own message. A durable flow that only waits is not waited for.
    /// Past the bound the next consumer's deliveries start beside those still running, so one that never
    /// returns cannot stop consumption. Never throws.
    /// </summary>
    private async Task WaitForRunningHandlersAsync(RabbitMqMessageDispatcher dispatcher, RabbitMqConsumer consumer, string queue, CancellationToken stoppingToken)
    {
        // At a stop nothing is rebuilt, and the dispatcher's own in-flight wait covers the handlers.
        if (stoppingToken.IsCancellationRequested)
            return;

        using var waited = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var done = Task.WhenAll(consumer.HandlersDone, dispatcher.WhenNoneRunsAsync(waited.Token));
        if (done.IsCompletedSuccessfully)
            return;

        // Clamped rather than validated, like that wait: only early ACK validates this option.
        var bound = SubscriberOptions.BackgroundDrainTimeout;
        if (bound <= TimeSpan.Zero)
        {
            waited.Cancel();
            dispatcher.LeaveRunningBehind();
            return;
        }

        if (bound > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            bound = AsyncResponseChannelOptions.MaxTimerBackedTimeout;

        SafeLog.Try(() => Logger.LogInformation(
            "The RabbitMQ consumer for queue {Queue} ({Role}) is gone; waiting up to {DrainTimeout} for the handler it left running before consuming again.",
            queue,
            SubscriberRole,
            bound));
        try
        {
            await done.WaitAsync(bound, stoppingToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            dispatcher.LeaveRunningBehind();
            SafeLog.Try(() => Logger.LogWarning(
                "The RabbitMQ handler on queue {Queue} ({Role}) was still running {DrainTimeout} after its consumer was lost; consuming again beside it.",
                queue,
                SubscriberRole,
                bound));
        }
        catch (OperationCanceledException)
        {
            // The host is stopping: nothing is rebuilt.
        }
        finally
        {
            waited.Cancel(); // nobody asks any more
        }
    }
}

internal sealed class RabbitMqWorkerSubscriber : RabbitMqSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private readonly IHostApplicationLifetime? _hostLifetime;

    /// <summary>Runs the RabbitMqWorkerSubscriber operation.</summary>
    public RabbitMqWorkerSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger)
    {
        _ingress = ingress;
        States = states;
        _hostLifetime = hostLifetime;
    }

    internal RabbitMqWorkerSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqWorkerSubscriber> logger,
        IRabbitMqConnectionFactory connectionFactory,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger, connectionFactory)
    {
        _ingress = ingress;
        States = states;
        _hostLifetime = hostLifetime;
    }

    /// <summary>
    /// Host stop closes the worker intake (<see cref="WorkerIntakeGate"/>): from
    /// <see cref="IHostApplicationLifetime.ApplicationStopping"/> on, the dispatcher starts and
    /// settles no new delivery, so the wake-ups this host's own hand-overs just published go to a
    /// live replica instead of being handed back here.
    /// </summary>
    protected override IHostApplicationLifetime? IntakeLifetime => _hostLifetime;

    /// <summary>
    /// Validates like every subscriber, then warns about the worker configurations in which durable
    /// flows run against RabbitMQ limits the engine cannot see (SQS parity). Unconditionally: every
    /// host registers a durable-flow state store (startup fails without one) and durable-flow jobs
    /// ride this queue whenever a flow runs, which registration cannot tell in advance
    /// (<c>WithDurableFlow</c> is optional on JIT).
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        var start = base.StartAsync(cancellationToken);
        if (SubscriberOptions.AckMode == RabbitMqAckMode.AckAfterHandlerCompletes)
            WarnAboutDurableFlowLimits();
        return start;
    }

    private void WarnAboutDurableFlowLimits()
    {
        if (SubscriberOptions.MaxDeliveryAttempts == 1)
        {
            // Every requeue the broker makes on its own comes back `redelivered`, which resolves to
            // attempt 2 — past a cap of 1, so the pre-execution check rejects it unrun. A host-stop
            // hand-back cannot avoid that: it leaves the delivery un-ACKed precisely so the broker
            // redelivers it; a requeue NACK sets `redelivered` too, and an ACK-and-republish is what
            // the flow engine's hand-over already tried — the hand-back is its fallback when that
            // publish failed, or when the wake-up would only come straight back to this stopping host.
            SafeLog.Try(() => Logger.LogWarning(
                "The RabbitMQ worker subscriber for {Queue} has {OptionName} = 1, and durable-flow jobs ride this queue: every delivery the broker requeues on its own — a flow handed back at host stop, a delivery prefetched but not yet started when host stop began, one taken back under a running handler (a stop that outlives its in-flight wait, a connection loss, consumer_timeout) — comes back redelivered, resolves to attempt 2 and is rejected before its handler runs (dead-lettered, or dropped without a dead-letter exchange). A durable flow's wake-up can be lost that way on a routine deploy, and when the broker itself has crashed, so is every job that waits in a classic queue. Set it to 5 or more, or 0 for unlimited.",
                Options.WorkerQueue,
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts)}"));
        }

        var oneAfterTheOther = RabbitMqWorkerTransport.WaitsOneAfterTheOther(SubscriberOptions);
        if (Options.BrokerConsumerTimeout is { } consumerTimeout
            && RabbitMqWorkerTransport.ResolveMaxInFlightDuration(Options) is { } ceiling
            && consumerTimeout / oneAfterTheOther < ceiling)
        {
            // The transport advertises the floor rather than a share that would hop timers every
            // few seconds (or not at all); what the floor gives up is the guarantee that the last
            // buffered delivery stays inside the timeout when most of the buffer is flows that sleep.
            SafeLog.Try(() => Logger.LogWarning(
                "The RabbitMQ worker subscriber for {Queue} prefetches {PrefetchCount} deliveries, but lets only {MaxWaitingJobs} durable flows wait beside each other. {Count} sleeping flows can then wait one after the other, which leaves each {Share} of BrokerConsumerTimeout ({ConsumerTimeout}), below the {InFlightCeiling} the transport advertises to the durable-flow engine as its in-flight ceiling instead (timers wait in process for at most half of it per delivery). The last one can outlive the broker's consumer_timeout, which ends the consumer and requeues the delivery. Raise {MaxWaitingJobsOption}, or lower {PrefetchOption}.",
                Options.WorkerQueue,
                SubscriberOptions.PrefetchCount,
                SubscriberOptions.MaxWaitingJobs,
                oneAfterTheOther,
                consumerTimeout / oneAfterTheOther,
                consumerTimeout,
                ceiling,
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.MaxWaitingJobs)}",
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.PrefetchCount)}"));
        }
    }

    protected override string QueueName
        => RabbitMqOptionsValidator.Required(Options.WorkerQueue, nameof(Options.WorkerQueue));

    protected override RabbitMqSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override RabbitMqSubscriberRole SubscriberRole => RabbitMqSubscriberRole.Worker;

    /// <summary>Ensures the required resource exists.</summary>
    protected override Task EnsureTopologyAsync(IRabbitMqChannel channel, CancellationToken cancellationToken)
        => RabbitMqTopology.EnsureWorkerAsync(channel, Options, cancellationToken);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(Encoding.UTF8.GetString(delivery.Body.Span));
}

internal sealed class RabbitMqResponseIngressSubscriber : RabbitMqSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Runs the RabbitMqResponseIngressSubscriber operation.</summary>
    public RabbitMqResponseIngressSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, logger)
    {
        _ingress = ingress;
        States = states;
    }

    internal RabbitMqResponseIngressSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqResponseIngressSubscriber> logger,
        IRabbitMqConnectionFactory connectionFactory,
        SubscriberStates? states = null)
        : base(options, logger, connectionFactory)
    {
        _ingress = ingress;
        States = states;
    }

    protected override string QueueName
        => RabbitMqOptionsValidator.Required(Options.ResponseQueue, nameof(Options.ResponseQueue));

    protected override RabbitMqSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override RabbitMqSubscriberRole SubscriberRole => RabbitMqSubscriberRole.ResponseIngress;

    /// <summary>Ensures the required resource exists.</summary>
    protected override Task EnsureTopologyAsync(IRabbitMqChannel channel, CancellationToken cancellationToken)
        => RabbitMqTopology.EnsureResponseAsync(channel, Options, cancellationToken);

    /// <summary>Responses to one wait keep their order.</summary>
    protected override string? OrderOf(RabbitMqDelivery delivery) => Read(delivery).CorrelationId;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken)
    {
        var (messageJson, correlationId) = Read(delivery);
        return _ingress.HandleResponseMessageAsync(messageJson, correlationId);
    }

    /// <summary>The response in <paramref name="delivery"/>. Kept with it, because the id can be deep in the body.</summary>
    private (string Json, string? CorrelationId) Read(RabbitMqDelivery delivery)
    {
        if (delivery.Response is { } read)
            return read;

        var messageJson = Encoding.UTF8.GetString(delivery.Body.Span);
        // Without a body, over the budget: a header may have the id all the same, and its waiter is told by it.
        var correlationId = RabbitMqCorrelationIdExtractor.Extract(delivery, _ingress.IsOverInboundBudget(messageJson) ? string.Empty : messageJson, Options);
        delivery.Response = (messageJson, correlationId);
        return (messageJson, correlationId);
    }
}
