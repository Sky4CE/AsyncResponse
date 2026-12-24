using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.PostgreSQL;

/// <summary>
/// Base hosted service that consumes one PostgreSQL queue and routes rows to AsyncResponse ingress
/// with configured acknowledgement, redelivery, and dead-letter behavior.
/// </summary>
internal abstract class PostgreSqlSubscriberService : BackgroundService
{
    private readonly PostgreSqlTransportStore _store;
    private readonly WorkerIntakeGate? _intakeGate;
    private readonly Channel<bool> _signals = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        SingleReader = true,
        SingleWriter = false,
        FullMode = BoundedChannelFullMode.DropWrite
    });

    /// <summary>
    /// How long a LISTEN must have been up before its failure starts a new run of reconnect backoff
    /// instead of continuing the current one: the longest delay that backoff can impose, the
    /// healthy-run rule <see cref="SubscriberSupervisor"/> applies to the claim loop. A connection
    /// that is accepted and dropped at once keeps escalating; unrelated drops days apart do not add
    /// up to the maximum delay. A field only so a test can change it.
    /// </summary>
    private readonly TimeSpan _wakeListenerHealthyRun;

    /// <param name="options">The transport options.</param>
    /// <param name="store">The queue store.</param>
    /// <param name="logger">The subscriber's logger.</param>
    /// <param name="intakeGate">The worker subscriber's host-stop intake gate; <c>null</c> for the
    /// response subscriber, which keeps delivering to waiters through host stop.</param>
    protected PostgreSqlSubscriberService(
        IOptions<PostgreSqlAsyncResponseTransportOptions> options,
        PostgreSqlTransportStore store,
        ILogger logger,
        WorkerIntakeGate? intakeGate = null)
    {
        Options = options.Value;
        PostgreSqlTransportOptionsValidator.ValidateCommon(Options);
        _store = store;
        Logger = logger;
        _intakeGate = intakeGate;
        _wakeListenerHealthyRun = AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
    }

    protected PostgreSqlAsyncResponseTransportOptions Options { get; }
    protected ILogger Logger { get; }

    protected abstract string Queue { get; }
    protected abstract PostgreSqlSubscriberOptions SubscriberOptions { get; }
    protected abstract PostgreSqlSubscriberRole Role { get; }
    protected abstract Task HandleMessageAsync(PostgreSqlTransportDelivery delivery, CancellationToken cancellationToken);

    /// <summary>The correlation id of a response: those with the same one stay in order. <c>null</c> for a job.</summary>
    protected virtual string? KeyOf(PostgreSqlTransportDelivery delivery) => null;

    /// <inheritdoc />
    /// <summary>
    /// Validates the subscriber options here, so that a bad one fails the host's start. At the top
    /// of <c>ExecuteAsync</c> it would not: from Microsoft.Extensions.Hosting.Abstractions 10.0.0
    /// on, <c>BackgroundService.StartAsync</c> only queues that method, and a throw there surfaces
    /// only through the host's background-exception handling, or never, when a fast stop discards
    /// the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        PostgreSqlTransportOptionsValidator.ValidateSubscriber(Options, SubscriberOptions, Role.ToString());
        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // ONE dispatcher for the service's lifetime, outliving every supervised attempt below; only
        // the host stopping disposes it. In early-ACK mode it owns the queued and running work
        // whose queue items the ACK already deleted, and its DisposeAsync IS the stop-time drain:
        // wait out BackgroundDrainTimeout, then cancel and dead-letter whatever is still queued.
        // Built inside the attempt, it would run that drain on every poll fault of a host that is
        // NOT stopping (a claim timeout, a deadlock victim, a failover: routine for a loop that
        // polls the database several times a second). Consumption would pause for the whole budget,
        // and healthy already-ACKed work would then be dead-lettered as "drain budget lapsed", or,
        // when the dead-letter write needs the same failing database, survive only as an Error log
        // line.
        await using var dispatcher = new PostgreSqlMessageDispatcher(
            HandleMessageAsync,
            Options,
            SubscriberOptions,
            Logger,
            Role,
            _store.Clock,
            _intakeGate?.HostStopping ?? CancellationToken.None);

        await SubscriberSupervisor.RunAsync(
            attemptToken => RunSubscriberAsync(dispatcher, attemptToken),
            stoppingToken,
            failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
            (ex, delay) => Logger.LogWarning(ex, "PostgreSQL subscriber failed for queue {Queue} ({Role}); retrying in {RetryDelay}.", Queue, Role, delay),
            healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay)).ConfigureAwait(false);
    }

    private async Task RunSubscriberAsync(PostgreSqlMessageDispatcher dispatcher, CancellationToken stoppingToken)
    {
        await _store.EnsureCreatedAsync(stoppingToken).ConfigureAwait(false);
        using var signalCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        // The LISTEN task starts inside the try so ANY escape — a throwing logger provider
        // included — runs the cancelling finally. Disposing signalCts does NOT cancel it, so an
        // escape before the finally would otherwise leave ListenLoopAsync parked in
        // connection.WaitAsync holding a pooled connection, one per retry until pool exhaustion.
        Task? listenTask = null;
        try
        {
            listenTask = Task.Run(() => ListenLoopAsync(signalCts.Token), signalCts.Token);

            // SafeLog: a throwing logging provider here would fail every supervised attempt before
            // its first claim, and the queue would never be consumed.
            SafeLog.Try(() => Logger.LogInformation(
                "PostgreSQL subscriber started. Queue: {Queue}. Role: {Role}. AckMode: {AckMode}.",
                Queue,
                Role,
                SubscriberOptions.AckMode));

            while (!stoppingToken.IsCancellationRequested)
            {
                // A claim starts the lease of its row and counts as an attempt, so there is one only when there is a
                // place for it: after a restart of this loop, earlier ones can still be in hand.
                await dispatcher.WaitForRoomAsync(stoppingToken).ConfigureAwait(false);

                // Worker intake stops at host stop (WorkerIntakeGate): once ApplicationStopping has
                // fired, claim nothing more (the rows stay in the table for a live replica) and
                // wait for this subscriber's own stop. Claiming on through the stop window would
                // take the very wake-ups this host's own flow hand-overs have just published and
                // hand them back: an attempt spent and the row locked until its lease lapses (or,
                // under early ACK, a settled wake-up turned into a dead-letter copy), where a live
                // peer would run it at once.
                if (_intakeGate?.IsClosed == true)
                {
                    await ParkAtHostStopAsync(stoppingToken).ConfigureAwait(false);
                    break;
                }

                var claimed = 0;
                await foreach (var delivery in _store.ClaimBatchAsync(Queue, SubscriberOptions.BatchSize, Options.LockTimeout, stoppingToken, dispatcher.RowsInDoubt).ConfigureAwait(false))
                {
                    claimed++;
                    await dispatcher.DispatchAsync(delivery, KeyOf, stoppingToken).ConfigureAwait(false);

                    // The batch claims lazily, one row per step, so leaving it here claims nothing more.
                    if (_intakeGate?.IsClosed == true)
                        break;
                }

                dispatcher.DatabaseAnswers();
                if (claimed > 0)
                    continue;

                await WaitForSignalOrDelayAsync(stoppingToken).ConfigureAwait(false);
            }
        }
        finally
        {
            await signalCts.CancelAsync().ConfigureAwait(false);
            if (listenTask is not null)
            {
                try
                {
                    await listenTask.WaitAsync(Options.ShutdownTimeout).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is OperationCanceledException or TimeoutException)
                {
                }
            }
        }
    }

    private async Task ListenLoopAsync(CancellationToken cancellationToken)
    {
        // Retry with backoff, mirroring the channel-side listener: a transient LISTEN failure
        // (network blip, failover) must not permanently degrade this subscriber from push wake
        // to poll-only latency for the rest of the process's uptime.
        var failures = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            // Stopwatch timestamp of this attempt's established LISTEN, if it got that far.
            long? listeningSince = null;
            try
            {
                // Queue-scoped: every logical queue of every process shares the one notification
                // channel, so an unscoped listener would be woken by every publish to ANY queue
                // (each response publish would wake every worker subscriber fleet-wide, and vice
                // versa, as would other apps sharing the channel) into a claim that finds nothing.
                await _store.ExecuteListenAsync(
                    () =>
                    {
                        _signals.Writer.TryWrite(true);
                        return Task.CompletedTask;
                    },
                    cancellationToken,
                    Queue,
                    () =>
                    {
                        listeningSince = Stopwatch.GetTimestamp();
                        // One claim per (re)connect: the NOTIFYs sent while no LISTEN was up are
                        // gone, and the rows they announced would wait out EmptyPollDelay.
                        _signals.Writer.TryWrite(true);
                    }).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                // Judged here because the listen call returns only on shutdown; every failure throws.
                if (listeningSince is { } since && Stopwatch.GetElapsedTime(since) >= _wakeListenerHealthyRun)
                    failures = 0;
                failures++;
                var delay = AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
                // SafeLog: a throwing logging provider would end this loop for good, push wake gone
                // for the attempt, and its fault would then escape the attempt's teardown.
                SafeLog.Try(() => Logger.LogWarning(ex, "PostgreSQL LISTEN helper for queue {Queue} failed; retrying in {RetryDelay} (polling continues meanwhile).", Queue, delay));
                try
                {
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    private async Task WaitForSignalOrDelayAsync(CancellationToken cancellationToken)
    {
        // The WhenAny loser is cancelled via the per-iteration linked source (mirroring the
        // channel-side CollectDispatchScopeAsync): an abandoned WaitToReadAsync would otherwise
        // stay parked in the channel's blocked-reader list until the next signal — one per empty
        // poll, accumulating without bound on an idle queue.
        using var iteration = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var delay = Task.Delay(SubscriberOptions.EmptyPollDelay, iteration.Token);
        var signal = _signals.Reader.WaitToReadAsync(iteration.Token).AsTask();
        var completed = await Task.WhenAny(delay, signal).ConfigureAwait(false);
        iteration.Cancel();
        if (completed == signal)
        {
            await signal.ConfigureAwait(false);
            while (_signals.Reader.TryRead(out _))
            {
            }
        }
    }

    // The worker loop's host-stop park: no claim until this subscriber's own stop (the LISTEN wake
    // keeps signalling into the one-slot, drop-on-full channel, which nothing reads any more).
    private async Task ParkAtHostStopAsync(CancellationToken stoppingToken)
    {
        SafeLog.Try((Logger, Queue), static s => s.Logger.LogDebug(
            "PostgreSQL worker subscriber for queue {Queue} stopped claiming: the host is stopping, so the rows are left for a live replica.",
            s.Queue));
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }
}

/// <summary>Consumes worker-job rows and executes them through the AsyncResponse ingress.</summary>
internal sealed class PostgreSqlWorkerSubscriber : PostgreSqlSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <param name="options">The transport options.</param>
    /// <param name="store">The queue store.</param>
    /// <param name="ingress">The ingress the worker jobs run through.</param>
    /// <param name="logger">The subscriber's logger.</param>
    /// <param name="hostLifetime">The host lifetime whose <c>ApplicationStopping</c> stops worker
    /// intake (see <see cref="WorkerIntakeGate"/>); without one the gate never closes.</param>
    public PostgreSqlWorkerSubscriber(
        IOptions<PostgreSqlAsyncResponseTransportOptions> options,
        PostgreSqlTransportStore store,
        IAsyncResponseIngress ingress,
        ILogger<PostgreSqlWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null)
        : base(options, store, logger, new WorkerIntakeGate(hostLifetime))
        => _ingress = ingress;

    protected override string Queue => Options.WorkerQueue;
    protected override PostgreSqlSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override PostgreSqlSubscriberRole Role => PostgreSqlSubscriberRole.Worker;

    protected override Task HandleMessageAsync(PostgreSqlTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Payload);
}

/// <summary>Consumes response rows and feeds them into the AsyncResponse ingress.</summary>
internal sealed class PostgreSqlResponseIngressSubscriber : PostgreSqlSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    public PostgreSqlResponseIngressSubscriber(
        IOptions<PostgreSqlAsyncResponseTransportOptions> options,
        PostgreSqlTransportStore store,
        IAsyncResponseIngress ingress,
        ILogger<PostgreSqlResponseIngressSubscriber> logger)
        : base(options, store, logger)
        => _ingress = ingress;

    protected override string Queue => Options.ResponseQueue;
    protected override PostgreSqlSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override PostgreSqlSubscriberRole Role => PostgreSqlSubscriberRole.ResponseIngress;

    protected override Task HandleMessageAsync(PostgreSqlTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Payload, KeyOf(delivery));

    protected override string? KeyOf(PostgreSqlTransportDelivery delivery)
        => (delivery.CorrelationId ??= new DbCorrelationId(
            _ingress.IsOverInboundBudget(delivery.Payload)
                ? null
                : PostgreSqlCorrelationIdExtractor.Extract(delivery.Headers, delivery.Payload, Options))).Value;
}
