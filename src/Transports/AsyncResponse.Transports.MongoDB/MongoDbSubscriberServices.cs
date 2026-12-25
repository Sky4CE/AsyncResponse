using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.MongoDB;

/// <summary>
/// Base hosted service that consumes one MongoDB queue and routes documents to AsyncResponse ingress
/// with configured acknowledgement, redelivery, and dead-letter behavior.
/// </summary>
internal abstract class MongoDbSubscriberService : BackgroundService
{
    private readonly MongoDbTransportStore _store;
    private readonly WorkerIntakeGate? _intakeGate;
    private readonly Channel<bool> _signals = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        SingleReader = true,
        SingleWriter = false,
        FullMode = BoundedChannelFullMode.DropWrite
    });

    /// <summary>
    /// How long a change stream must have been open before its failure starts a new run of reconnect
    /// backoff instead of continuing the current one: the longest delay that backoff can impose, the
    /// healthy-run rule <see cref="SubscriberSupervisor"/> applies to the claim loop. A stream that
    /// opens and fails at once keeps escalating; unrelated drops days apart do not add up to the
    /// maximum delay. A field only so a test can change it.
    /// </summary>
    private readonly TimeSpan _wakeListenerHealthyRun;

    /// <param name="options">The transport options.</param>
    /// <param name="store">The queue store.</param>
    /// <param name="logger">The subscriber's logger.</param>
    /// <param name="intakeGate">The worker subscriber's host-stop intake gate; <c>null</c> for the
    /// response subscriber, which keeps delivering to waiters through host stop.</param>
    protected MongoDbSubscriberService(
        IOptions<MongoDbAsyncResponseTransportOptions> options,
        MongoDbTransportStore store,
        ILogger logger,
        WorkerIntakeGate? intakeGate = null)
    {
        Options = options.Value;
        MongoDbTransportOptionsValidator.ValidateCommon(Options);
        _store = store;
        Logger = logger;
        _intakeGate = intakeGate;
        _wakeListenerHealthyRun = AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
    }

    protected MongoDbAsyncResponseTransportOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    protected abstract string Queue { get; }
    protected abstract MongoDbSubscriberOptions SubscriberOptions { get; }
    protected abstract MongoDbSubscriberRole Role { get; }
    protected abstract Task HandleMessageAsync(MongoDbTransportDelivery delivery, CancellationToken cancellationToken);

    /// <summary>The correlation id of a response: those with the same one stay in order. <c>null</c> for a job.</summary>
    protected virtual string? KeyOf(MongoDbTransportDelivery delivery) => null;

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
        MongoDbTransportOptionsValidator.ValidateSubscriber(Options, SubscriberOptions, Role.ToString());
        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var state = States?.Add("mongodb", Role is MongoDbSubscriberRole.Worker ? "worker" : "response", Queue);
        if (_intakeGate is { } gate)
            await gate.WaitUntilOpenAsync(state, Logger, _store.Clock, stoppingToken).ConfigureAwait(false);

        // ONE dispatcher for the service's lifetime, outliving every supervised attempt below; only
        // the host stopping disposes it. In early-ACK mode it owns the queued and running work
        // whose queue items the ACK already deleted, and its DisposeAsync IS the stop-time drain:
        // wait out BackgroundDrainTimeout, then cancel and dead-letter whatever is still queued.
        // Built inside the attempt, it would run that drain on every poll fault of a host that is
        // NOT stopping (a claim timeout, a replica-set stepdown: routine for a loop that polls the
        // database several times a second). Consumption would pause for the whole budget, and
        // healthy already-ACKed work would then be dead-lettered as "drain budget lapsed", or, when
        // the dead-letter write needs the same failing database, survive only as an Error log line.
        await using var dispatcher = new MongoDbMessageDispatcher(
            HandleMessageAsync,
            Options,
            SubscriberOptions,
            Logger,
            Role,
            _store.Clock,
            _intakeGate?.HostStopping ?? CancellationToken.None);
        if (state is not null && Role is MongoDbSubscriberRole.Worker)
            (state.CountWaitingFlows, state.WaitingLimit) = (() => dispatcher.Waiting, SubscriberOptions.MaxWaitingJobs);

        var log = new DbSubscriberLog(Logger, "MongoDB", Queue, Role, SubscriberOptions.AckMode, _store.Clock);
        await SubscriberSupervisor.RunAsync(
            attemptToken => RunSubscriberAsync(dispatcher, log, state, attemptToken),
            stoppingToken,
            failures => AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
            log.Failed,
            healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
            state: state).ConfigureAwait(false);
    }

    private async Task RunSubscriberAsync(MongoDbMessageDispatcher dispatcher, DbSubscriberLog log, SubscriberState? state, CancellationToken stoppingToken)
    {
        await _store.EnsureCreatedAsync(stoppingToken).ConfigureAwait(false);
        using var signalCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        // The wake task starts inside the try so ANY escape — a throwing logger provider
        // included — runs the cancelling finally. Disposing signalCts does NOT cancel it, so an
        // escape before the finally would otherwise leave ListenLoopAsync parked on the change
        // stream, leaking a cursor per retry.
        Task? listenTask = null;
        try
        {
            listenTask = Options.UseChangeStreamWake
                ? Task.Run(() => ListenLoopAsync(signalCts.Token), signalCts.Token)
                : Task.CompletedTask;

            while (!stoppingToken.IsCancellationRequested)
            {
                // A claim starts the lease of its document and counts as an attempt, so there is one only when there is a
                // place for it: after a restart of this loop, earlier ones can still be in hand.
                await SubscriberState.WaitForRoomAsync(state, dispatcher.WaitForRoomAsync(stoppingToken)).ConfigureAwait(false);

                // Worker intake stops at host stop (WorkerIntakeGate): once ApplicationStopping has
                // fired, claim nothing more (the documents stay in the collection for a live
                // replica) and wait for this subscriber's own stop. Claiming on through the stop
                // window would take the very wake-ups this host's own flow hand-overs have just
                // published and hand them back: an attempt spent and the document locked until its
                // lease lapses (or, under early ACK, a settled wake-up turned into a dead-letter
                // copy), where a live peer would run it at once.
                if (_intakeGate?.IsClosed == true)
                {
                    state?.Paused();
                    await ParkAtHostStopAsync(stoppingToken).ConfigureAwait(false);
                    break;
                }

                var claimed = 0;
                await foreach (var delivery in _store.ClaimBatchAsync(Queue, SubscriberOptions.BatchSize, Options.LockTimeout, stoppingToken, dispatcher.RowsInDoubt).ConfigureAwait(false))
                {
                    // Said before the job runs, which can take as long as it likes.
                    state?.Receiving();
                    log.Answered();
                    claimed++;
                    await dispatcher.DispatchAsync(delivery, KeyOf, stoppingToken).ConfigureAwait(false);

                    // The batch claims lazily, one document per step, so leaving it here claims
                    // nothing more.
                    if (_intakeGate?.IsClosed == true)
                        break;
                }

                dispatcher.DatabaseAnswers();
                if (claimed > 0)
                    continue;

                state?.Receiving();
                log.Answered();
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
        // Retry with backoff, mirroring the channel-side listener: a transient watch failure
        // (network blip, replica-set stepdown) must not permanently degrade this subscriber from
        // push wake to poll-only latency for the rest of the process's uptime.
        var failures = 0;
        var outage = new DbOutageLog(_store.Clock);
        while (!cancellationToken.IsCancellationRequested)
        {
            // Stopwatch timestamp of this attempt's opened stream, if it got that far.
            long? openedAt = null;
            try
            {
                await _store.WatchQueueAsync(
                    Queue,
                    () =>
                    {
                        _signals.Writer.TryWrite(true);
                        return Task.CompletedTask;
                    },
                    cancellationToken,
                    () =>
                    {
                        openedAt = Stopwatch.GetTimestamp();
                        outage.Ended();
                        // One claim per (re)open: the stream reports nothing inserted while none was
                        // open, and those documents would wait out EmptyPollDelay.
                        _signals.Writer.TryWrite(true);
                    }).ConfigureAwait(false);
                // The stream ended without a fault (an invalidate event): open the next one at once.
                failures = 0;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (MongoDbTransportStore.IsChangeStreamUnsupported(ex))
            {
                // Structural, not transient: a standalone server never grows change streams, so
                // retrying is pointless — the poll loop is the permanent delivery path here.
                SafeLog.Try(() => Logger.LogInformation(
                    "MongoDB change streams are unavailable for queue {Queue} (the server is not a replica set); polling continues at {PollDelay}.",
                    Queue,
                    SubscriberOptions.EmptyPollDelay));
                return;
            }
            catch (Exception ex)
            {
                if (openedAt is { } since && Stopwatch.GetElapsedTime(since) >= _wakeListenerHealthyRun)
                    failures = 0;
                failures++;
                var delay = AsyncResponseRetry.Backoff(failures, Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay);
                // Guarded: a throwing logging provider would end this loop for good, and leave
                // poll-only wakes for the rest of the process's uptime.
                SafeLog.Try((Logger, Level: outage.LevelOf(LogLevel.Warning), Error: ex, Queue, Delay: delay), static s => s.Logger.Log(
                    s.Level, s.Error, "MongoDB change-stream wake for queue {Queue} failed; retrying in {RetryDelay} (polling continues meanwhile).", s.Queue, s.Delay));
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

    // The worker loop's host-stop park: no claim until this subscriber's own stop (the
    // change-stream wake keeps signalling into the one-slot, drop-on-full channel, which nothing
    // reads any more).
    private async Task ParkAtHostStopAsync(CancellationToken stoppingToken)
    {
        SafeLog.Try((Logger, Queue), static s => s.Logger.LogDebug(
            "MongoDB worker subscriber for queue {Queue} stopped claiming: the host is stopping, so the documents are left for a live replica.",
            s.Queue));
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }
}

/// <summary>Consumes worker-job documents and executes them through the AsyncResponse ingress.</summary>
internal sealed class MongoDbWorkerSubscriber : MongoDbSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <param name="options">The transport options.</param>
    /// <param name="store">The queue store.</param>
    /// <param name="ingress">The ingress the worker jobs run through.</param>
    /// <param name="logger">The subscriber's logger.</param>
    /// <param name="hostLifetime">The host lifetime between whose start and stop worker jobs are taken
    /// (see <see cref="WorkerIntakeGate"/>); without one the gate is always open.</param>
    /// <param name="states">Where the subscriber reports how it is doing.</param>
    public MongoDbWorkerSubscriber(
        IOptions<MongoDbAsyncResponseTransportOptions> options,
        MongoDbTransportStore store,
        IAsyncResponseIngress ingress,
        ILogger<MongoDbWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, store, logger, new WorkerIntakeGate(hostLifetime, states))
        => (_ingress, States) = (ingress, states);

    protected override string Queue => Options.WorkerQueue;
    protected override MongoDbSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override MongoDbSubscriberRole Role => MongoDbSubscriberRole.Worker;

    protected override Task HandleMessageAsync(MongoDbTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(delivery.Payload);
}

/// <summary>Consumes response documents and feeds them into the AsyncResponse ingress.</summary>
internal sealed class MongoDbResponseIngressSubscriber : MongoDbSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    public MongoDbResponseIngressSubscriber(
        IOptions<MongoDbAsyncResponseTransportOptions> options,
        MongoDbTransportStore store,
        IAsyncResponseIngress ingress,
        ILogger<MongoDbResponseIngressSubscriber> logger,
        SubscriberStates? states = null)
        : base(options, store, logger)
        => (_ingress, States) = (ingress, states);

    protected override string Queue => Options.ResponseQueue;
    protected override MongoDbSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override MongoDbSubscriberRole Role => MongoDbSubscriberRole.ResponseIngress;

    protected override Task HandleMessageAsync(MongoDbTransportDelivery delivery, CancellationToken cancellationToken)
        => _ingress.HandleResponseMessageAsync(delivery.Payload, KeyOf(delivery));

    // Without a body, over the budget: a header may have the id all the same, and its waiter is told by it.
    protected override string? KeyOf(MongoDbTransportDelivery delivery)
        => (delivery.CorrelationId ??= new DbCorrelationId(MongoDbCorrelationIdExtractor.Extract(
            delivery.Headers, _ingress.IsOverInboundBudget(delivery.Payload) ? string.Empty : delivery.Payload, Options))).Value;
}
