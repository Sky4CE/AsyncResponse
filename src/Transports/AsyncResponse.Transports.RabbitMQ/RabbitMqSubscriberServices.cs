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
    protected ILogger Logger { get; }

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

    /// <summary>
    /// Validates subscriber options here rather than at the top of <c>ExecuteAsync</c>: since
    /// Microsoft.Extensions.Hosting.Abstractions 10.0.0, <c>BackgroundService.StartAsync</c> no
    /// longer runs <c>ExecuteAsync</c> inline, so a throw there surfaces only through the host's
    /// background-exception handling — or never, when a fast stop discards the queued work —
    /// instead of failing host startup synchronously.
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

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var queue = QueueName;

        // A classic queue does not count a requeue, so the resolved attempt for a plain requeued delivery
        // never exceeds 2 there. Warn once at startup instead of silently never enforcing the cap.
        if (SubscriberOptions.AckMode is RabbitMqAckMode.AckAfterHandlerCompletes
            && SubscriberOptions.MaxDeliveryAttempts > 2)
        {
            SafeLog.Try(() => Logger.LogWarning(
                "RabbitMQ {OptionName} is {MaxDeliveryAttempts} for queue {Queue} ({Role}). If that is a classic queue, attempts beyond 2 cannot be counted: "
                + "RabbitMQ does not count its requeues, so the cap only takes effect once a TTL-retry dead-letter cycle re-delivers the message "
                + "through a dead-letter exchange. Until then the effective cap is 2 — a failing message is rejected on its second delivery rather "
                + "than requeued without limit. A quorum queue does count, and there a failing handler gets exactly that many attempts, unless its "
                + "dead-letter exchange leads back in such a cycle: then set ParkQueue as well, or the cycle adds up to as many again.",
                nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts),
                SubscriberOptions.MaxDeliveryAttempts,
                queue,
                SubscriberRole));
        }

        // The dispatcher — and with it the ACK-after-enqueue queue and its workers — belongs to the
        // hosted service, not to one supervised attempt (sibling parity: NATS, SQS, the database
        // transports). Disposing it IS the stop-time drain, so owning it per attempt ran that drain
        // on every channel fault of a host that was NOT stopping: a broker restart, a network blip
        // or a channel-level protocol close paused consumption for the whole drain budget and then
        // dead-lettered already-ACKed work as "drain budget lapsed" — or lost it, because the
        // dead-letter copy rode the channel that had just died. Each attempt attaches its channel
        // instead (AttachChannel), and only the host stop drains.
        //
        // The parks and dead-letter copies belong to the service as well, and to no attempt's channel at
        // all: see RabbitMqPublisher. It does not connect before it is needed.
        var copies = new RabbitMqPublisher(Options, _connectionFactory, "dead-letter copy", GetType());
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
                copies);

            await SubscriberSupervisor.RunAsync(
                ct => RunSubscriberAsync(dispatcher, copies, queue, ct),
                stoppingToken,
                // Covers failed startup and a mid-run consumer/channel termination alike. Jittered
                // backoff, not NetworkRecoveryInterval (which paces the CLIENT's automatic recovery
                // of an existing connection): a broker restart drops every consumer on every
                // replica at once, and a flat shared delay reconnects them all on the same tick.
                failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
                // Guarded: a throwing logging provider must not end the restart loop it reports on.
                (ex, retryDelay) => SafeLog.Try(() => Logger.LogWarning(
                    ex,
                    "RabbitMQ subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.",
                    queue,
                    SubscriberRole,
                    retryDelay)),
                healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay)).ConfigureAwait(false);
        }
        finally
        {
            // After the dispatcher, whose drain still writes copies. Done already, unless the stop came
            // between two attempts.
            await RabbitMqBoundedClose.DisposeWithinAsync(copies, Options.ShutdownTimeout).ConfigureAwait(false);
        }
    }

    private async Task RunSubscriberAsync(RabbitMqMessageDispatcher dispatcher, RabbitMqPublisher copies, string queue, CancellationToken stoppingToken)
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
                // A cancel that fails or outlives ShutdownTimeout must not skip the drain below: thrown
                // out of here, the channel and connection were disposed first and the drain ran later,
                // from the service-level `await using` — dead-letter copies found no channel, and the
                // in-flight wait ran after the close it exists to precede. A consumer still registered
                // meanwhile is harmless: the awaiting dispatcher starts nothing once stoppingToken is
                // cancelled, and the queued one leaves whatever arrives after its drain began un-ACKed
                // until the channel close below requeues it. Guarded, for the same reason: a throwing
                // logging provider must not skip the drain either.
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

            // A fresh budget for the closes (ASB/SQS parity: arm the source right before the call it
            // bounds). The drain above can run up to BackgroundDrainTimeout, longer than the 5 s
            // ShutdownTimeout, so the token armed for BasicCancel was already cancelled by the time
            // it reached CloseAsync — which threw, skipped the connection close, and left both to
            // the dispose on every early-ACK shutdown.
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
            // running handler's delivery back, and after a deleted queue either no handler runs any more
            // (RabbitMqConsumer.Terminated) or the channel it could settle on is gone already. Waiting
            // first would give the client's automatic recovery the time to reconnect and register this
            // attempt's consumer again, holding a prefetch of deliveries for a consumer nobody serves.
            if (consumer is not null)
                await WaitForRunningHandlerAsync(consumer, queue, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Keeps one delivery at a time across a rebuild: waits for the handler the lost consumer left
    /// running, for at most <see cref="RabbitMqSubscriberOptions.BackgroundDrainTimeout"/>, so that a
    /// handler about to finish is not overlapped here by the redelivery of its own message. Past the
    /// bound the next consumer starts beside it, so one that never returns cannot stop consumption.
    /// Never throws.
    /// </summary>
    private async Task WaitForRunningHandlerAsync(RabbitMqConsumer consumer, string queue, CancellationToken stoppingToken)
    {
        // At a stop nothing is rebuilt, and the dispatcher's own in-flight wait covers the handler.
        if (consumer.HandlersDone.IsCompleted || stoppingToken.IsCancellationRequested)
            return;

        // Clamped rather than validated, like that wait: only early ACK validates this option.
        var bound = SubscriberOptions.BackgroundDrainTimeout;
        if (bound <= TimeSpan.Zero)
            return;
        if (bound > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            bound = AsyncResponseChannelOptions.MaxTimerBackedTimeout;

        SafeLog.Try(() => Logger.LogInformation(
            "The RabbitMQ consumer for queue {Queue} ({Role}) is gone; waiting up to {DrainTimeout} for the handler it left running before consuming again.",
            queue,
            SubscriberRole,
            bound));
        try
        {
            await consumer.HandlersDone.WaitAsync(bound, stoppingToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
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
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, logger)
    {
        _ingress = ingress;
        _hostLifetime = hostLifetime;
    }

    internal RabbitMqWorkerSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqWorkerSubscriber> logger,
        IRabbitMqConnectionFactory connectionFactory,
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, logger, connectionFactory)
    {
        _ingress = ingress;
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
                "The RabbitMQ worker subscriber for {Queue} has {OptionName} = 1, and durable-flow jobs ride this queue: every delivery the broker requeues on its own — a flow handed back at host stop, a delivery prefetched but not yet started when host stop began, one taken back under a running handler (a stop that outlives its in-flight wait, a connection loss, consumer_timeout) — comes back redelivered, resolves to attempt 2 and is rejected before its handler runs (dead-lettered, or dropped without a dead-letter exchange). A durable flow's wake-up can be lost that way on a routine deploy. Set it to 5 or more, or 0 for unlimited.",
                Options.WorkerQueue,
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.MaxDeliveryAttempts)}"));
        }

        if (Options.BrokerConsumerTimeout is { } consumerTimeout
            && SubscriberOptions.PrefetchCount > 0
            && RabbitMqWorkerTransport.ResolveMaxInFlightDuration(Options) is { } ceiling
            && consumerTimeout / SubscriberOptions.PrefetchCount < ceiling)
        {
            // The transport advertises the floor rather than a share that would hop timers every
            // few seconds (or not at all); what the floor gives up is the guarantee that the last
            // buffered delivery stays inside the timeout when most of the buffer is parked flows.
            SafeLog.Try(() => Logger.LogWarning(
                "The RabbitMQ worker subscriber for {Queue} prefetches {PrefetchCount} deliveries, which leaves each {Share} of BrokerConsumerTimeout ({ConsumerTimeout}) — below the {InFlightCeiling} the transport advertises to the durable-flow engine as its in-flight ceiling instead (timers wait in process for at most half of it per delivery). When most prefetched deliveries are parked flows, the last one buffered can outlive the broker's consumer_timeout, which ends the consumer and requeues the delivery. Lower {PrefetchOption} to {MaxPrefetch} or less, or raise the broker's consumer_timeout together with BrokerConsumerTimeout.",
                Options.WorkerQueue,
                SubscriberOptions.PrefetchCount,
                consumerTimeout / SubscriberOptions.PrefetchCount,
                consumerTimeout,
                ceiling,
                $"{nameof(RabbitMqAsyncResponseOptions.WorkerSubscriber)}.{nameof(RabbitMqSubscriberOptions.PrefetchCount)}",
                Math.Max(1L, consumerTimeout.Ticks / ceiling.Ticks)));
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
        ILogger<RabbitMqResponseIngressSubscriber> logger)
        : base(options, logger)
    {
        _ingress = ingress;
    }

    internal RabbitMqResponseIngressSubscriber(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<RabbitMqResponseIngressSubscriber> logger,
        IRabbitMqConnectionFactory connectionFactory)
        : base(options, logger, connectionFactory)
    {
        _ingress = ingress;
    }

    protected override string QueueName
        => RabbitMqOptionsValidator.Required(Options.ResponseQueue, nameof(Options.ResponseQueue));

    protected override RabbitMqSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override RabbitMqSubscriberRole SubscriberRole => RabbitMqSubscriberRole.ResponseIngress;

    /// <summary>Ensures the required resource exists.</summary>
    protected override Task EnsureTopologyAsync(IRabbitMqChannel channel, CancellationToken cancellationToken)
        => RabbitMqTopology.EnsureResponseAsync(channel, Options, cancellationToken);

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(RabbitMqDelivery delivery, CancellationToken cancellationToken)
    {
        var messageJson = Encoding.UTF8.GetString(delivery.Body.Span);
        var correlationId = !_ingress.IsOverInboundBudget(messageJson)
            ? RabbitMqCorrelationIdExtractor.Extract(delivery, messageJson, Options)
            : null;
        return _ingress.HandleResponseMessageAsync(messageJson, correlationId);
    }
}
