using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncResponse.Transports.GooglePubSub;

internal abstract class GooglePubSubSubscriberService : BackgroundService
{
    /// <summary>Marks <see cref="_hostStoppingAt"/> as not yet stamped.</summary>
    private const long HostStopNotSeen = long.MinValue;

    private readonly Func<SubscriptionName, GooglePubSubSubscriberOptions, CancellationToken, Task<IGooglePubSubSubscriberClient>> _subscriberFactory;
    private readonly IHostApplicationLifetime? _hostLifetime;
    private CancellationTokenRegistration _hostStoppingRegistration;

    /// <summary>Says so when nothing is received because no pull works; one for all clients this service builds.</summary>
    private PullWatch? _pulls;

    /// <summary>The same for acknowledgements and extensions that do not get through.</summary>
    private SettlementWatch? _settlements;

    /// <summary><see cref="Clock"/> timestamp of <c>ApplicationStopping</c>, when the host stop began.</summary>
    private long _hostStoppingAt = HostStopNotSeen;

    /// <summary>Runs the GooglePubSubSubscriberService operation.</summary>
    protected GooglePubSubSubscriberService(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        ILogger logger,
        IHostApplicationLifetime? hostLifetime)
        : this(options, logger, subscriberFactory: null, hostLifetime)
    {
    }

    /// <summary>Runs the GooglePubSubSubscriberService operation.</summary>
    protected GooglePubSubSubscriberService(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        ILogger logger,
        Func<SubscriptionName, GooglePubSubSubscriberOptions, CancellationToken, Task<IGooglePubSubSubscriberClient>>? subscriberFactory,
        IHostApplicationLifetime? hostLifetime)
    {
        Options = options.Value;
        Logger = logger;
        _subscriberFactory = subscriberFactory ?? CreateSubscriberAsync;
        _hostLifetime = hostLifetime;
    }

    protected GooglePubSubAsyncResponseOptions Options { get; }
    protected ILogger Logger { get; }

    /// <summary>Where this subscriber reports how it is doing; <c>null</c> outside a host.</summary>
    protected SubscriberStates? States { get; init; }

    /// <summary>Clocks the host stop and the in-flight drain; replaced by tests to drive them virtually.</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>The Generic Host's default stop budget, assumed when HostShutdownTimeout is validated externally.</summary>
    private static readonly TimeSpan DefaultHostShutdownTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long the stop waits for the handlers already running before it stops the client — the
    /// RabbitMQ in-flight wait's rule: <see cref="GooglePubSubSubscriberOptions.BackgroundDrainTimeout"/>,
    /// shortened to what the host budget still leaves after the client stop
    /// (<c>HostShutdownTimeout − time since the host stop began − ShutdownTimeout</c>), and for the
    /// response subscriber also to what an early-ACK worker subscriber behind it needs for its own
    /// stop. Clamped, never validated: a wait that does not fit only costs a redelivery.
    /// </summary>
    /// <remarks>
    /// Bounded by its own option, not by the whole host budget: a handler parked on an awaited
    /// durable-flow response cannot return until the channel shuts down at provider disposal, after
    /// the host stop, so a wait sized to the host budget would spend all of it on every deploy with
    /// such a flow. Measured from <c>ApplicationStopping</c>, not assumed whole: hosted services
    /// stop one after another, so the response subscriber (stopped first) may already have spent
    /// its own drain. A worker's drain that counts on the whole budget would overrun it, and the
    /// process would exit before the client stop hands the leased messages back. A hosted service
    /// always runs inside a host that registers <see cref="IHostApplicationLifetime"/>; without one
    /// (direct construction) the host stop counts as just begun.
    /// </remarks>
    internal static TimeSpan ResolveInFlightDrainBudget(
        GooglePubSubAsyncResponseOptions options,
        GooglePubSubSubscriberOptions subscriberOptions,
        GooglePubSubSubscriberRole role,
        TimeSpan sinceHostStopBegan)
    {
        // Asked by the transport's marker too, before the subscriber has validated the options: a value that
        // it is about to refuse must not overflow here.
        if (options.ShutdownTimeout < TimeSpan.Zero || options.HostShutdownTimeout < TimeSpan.Zero)
            return TimeSpan.Zero;

        var wait = subscriberOptions.BackgroundDrainTimeout;
        var left = (options.HostShutdownTimeout ?? DefaultHostShutdownTimeout) - sinceHostStopBegan - options.ShutdownTimeout;

        // The response subscriber is registered last, so it stops first, and an early-ACK worker
        // behind it holds jobs Pub/Sub has already forgotten: its validated stop path (client stop,
        // then drain) must still fit, while cutting this wait short only costs a redelivery. Never
        // the other way round: when the worker stops, what the response subscriber spent is already
        // part of sinceHostStopBegan, and reserving it again would leave the worker no wait at all.
        // (A drain outside the timer range fails the worker's own startup; here it must not overflow.)
        if (role is GooglePubSubSubscriberRole.ResponseIngress
            && options.WorkerSubscriber is { AckMode: GooglePubSubAckMode.AckAfterEnqueue } worker
            && worker.BackgroundDrainTimeout > TimeSpan.Zero
            && worker.BackgroundDrainTimeout <= AsyncResponseChannelOptions.MaxTimerBackedTimeout)
        {
            left -= options.ShutdownTimeout + worker.BackgroundDrainTimeout;
        }

        if (left < wait)
            wait = left;

        if (wait <= TimeSpan.Zero)
            return TimeSpan.Zero;

        return wait > AsyncResponseChannelOptions.MaxTimerBackedTimeout
            ? AsyncResponseChannelOptions.MaxTimerBackedTimeout
            : wait;
    }

    private TimeSpan InFlightDrainBudget()
    {
        var stoppingAt = Interlocked.Read(ref _hostStoppingAt);
        var sinceHostStopBegan = stoppingAt == HostStopNotSeen ? TimeSpan.Zero : Clock.GetElapsedTime(stoppingAt);
        return ResolveInFlightDrainBudget(Options, SubscriberOptions, SubscriberRole, sinceHostStopBegan);
    }

    protected abstract string SubscriptionId { get; }
    protected abstract GooglePubSubSubscriberOptions SubscriberOptions { get; }
    protected abstract GooglePubSubSubscriberRole SubscriberRole { get; }

    /// <summary>Keeps responses to one wait in order; <c>null</c> for jobs, which have none.</summary>
    protected virtual ResponseOrder? Order => null;

    /// <summary>Handles the delivered message.</summary>
    protected abstract Task HandleMessageAsync(PubsubMessage message, CancellationToken cancellationToken);

    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private async Task<IGooglePubSubSubscriberClient> CreateSubscriberAsync(
        SubscriptionName subscriptionName,
        GooglePubSubSubscriberOptions subscriberOptions,
        CancellationToken cancellationToken)
    {
        // The token reaches the build itself: a credential or metadata lookup that stalls during a
        // supervised rebuild would otherwise ignore the host stop.
        var subscriber = await CreateBuilder(subscriptionName, subscriberOptions).BuildAsync(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubSubscriberClientAdapter(subscriber);
    }

    /// <summary>The builder of this service's own clients, whose calls it watches.</summary>
    internal SubscriberClientBuilder CreateBuilder(SubscriptionName subscriptionName, GooglePubSubSubscriberOptions subscriberOptions)
        => CreateSubscriberBuilder(subscriptionName, subscriberOptions, _pulls, _settlements, Order);

    /// <summary>
    /// Every streaming-pull knob is set explicitly. Left to the SDK they default to one connection
    /// per CPU, 1,000 outstanding messages <em>per connection</em> and a 60-minute ack-extension
    /// ceiling. The process would then lease thousands of jobs it is not running, and a handler
    /// that outlives the ceiling would have its message redelivered mid-run, with no option to
    /// raise it and nothing that advertises it to the durable-flow engine.
    /// </summary>
    internal static SubscriberClientBuilder CreateSubscriberBuilder(
        SubscriptionName subscriptionName,
        GooglePubSubSubscriberOptions subscriberOptions,
        PullWatch? pulls = null,
        SettlementWatch? settlements = null,
        ResponseOrder? order = null)
    {
        // EmulatorOrProduction honors PUBSUB_EMULATOR_HOST when present (local dev / tests) and uses
        // real Google Cloud otherwise.
        return new SubscriberClientBuilder
        {
            SubscriptionName = subscriptionName,
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction,
            ClientCount = subscriberOptions.ClientCount,
            ApiSettings = new SubscriberServiceApiSettings
            {
                Interceptor = new SubscriberCallInterceptor(pulls, settlements, order),

                // The message of a finished job stays leased for 15 to 60 seconds more. The deadline of a
                // running one is extended 15 seconds before it is over.
                AcknowledgeSettings = RepeatedFor(TimeSpan.FromSeconds(30)),
                ModifyAckDeadlineSettings = RepeatedFor(TimeSpan.FromSeconds(12))
            },
            Settings = new SubscriberClient.Settings
            {
                MaxTotalAckExtension = subscriberOptions.MaxTotalAckExtension,
                // In early-ACK mode, bound the streaming pull to the background queue capacity so the client
                // never holds more un-ACKed messages than the dispatcher can accept. Combined with the
                // dispatcher's write-side backpressure this keeps queue-full NACKs (which burn a configured
                // DeadLetterPolicy's delivery attempts) out of steady-state operation.
                FlowControlSettings = subscriberOptions.AckMode is GooglePubSubAckMode.AckAfterEnqueue
                    ? new Google.Api.Gax.FlowControlSettings(
                        maxOutstandingElementCount: subscriberOptions.BackgroundQueueCapacity,
                        maxOutstandingByteCount: null)
                    : new Google.Api.Gax.FlowControlSettings(
                        maxOutstandingElementCount: subscriberOptions.MaxOutstandingMessages,
                        maxOutstandingByteCount: subscriberOptions.MaxOutstandingBytes)
            }
        };
    }

    /// <summary>
    /// Has the client repeat a call that Pub/Sub does not answer, or answers with UNAVAILABLE, for
    /// <paramref name="whole"/>. Its own five tries are over within a second. Then it drops the call: a finished job runs
    /// again, and a running one is started a second time.
    /// </summary>
    private static CallSettings RepeatedFor(TimeSpan whole)
        => CallSettings.FromExpiration(Expiration.FromTimeout(whole)).WithRetry(RetrySettings.FromExponentialBackoff(
            maxAttempts: int.MaxValue,
            initialBackoff: TimeSpan.FromMilliseconds(100),
            maxBackoff: TimeSpan.FromSeconds(1),
            backoffMultiplier: 2,
            RetrySettings.FilterForStatusCodes(StatusCode.Unavailable, StatusCode.DeadlineExceeded)));

    /// <summary>
    /// Validates the subscriber options here, so that a bad one fails the host's start. At the top
    /// of <c>ExecuteAsync</c> it would not: from Microsoft.Extensions.Hosting.Abstractions 10.0.0
    /// on, <c>BackgroundService.StartAsync</c> only queues that method, and a throw there surfaces
    /// only through the host's background-exception handling, or never, when a fast stop discards
    /// the queued work.
    /// </summary>
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        _ = GooglePubSubOptionsValidator.Required(Options.ProjectId, nameof(Options.ProjectId));
        if (HasOnlyTheOtherSubscription())
            return Task.CompletedTask;

        _ = SubscriptionId; // Resolving the id enforces its Required check at startup too.
        GooglePubSubMessageDispatcher.ValidateOptions(Options, SubscriberOptions, SubscriberRole);
        if (_hostLifetime is not null)
        {
            _hostStoppingRegistration = _hostLifetime.ApplicationStopping.Register(
                static state =>
                {
                    var service = (GooglePubSubSubscriberService)state!;
                    Interlocked.CompareExchange(ref service._hostStoppingAt, service.Clock.GetTimestamp(), HostStopNotSeen);
                },
                this);
        }

        return base.StartAsync(cancellationToken);
    }

    /// <summary>
    /// Whether the application has set the other role's subscription and not this one's: it uses one role only, and this
    /// subscriber has nothing to receive from. Without either of them the start is refused, as for any other required option.
    /// </summary>
    private bool HasOnlyTheOtherSubscription()
    {
        var isWorker = SubscriberRole is GooglePubSubSubscriberRole.Worker;
        var (own, other) = isWorker
            ? (Options.WorkerSubscriptionId, Options.ResponseSubscriptionId)
            : (Options.ResponseSubscriptionId, Options.WorkerSubscriptionId);
        if (!string.IsNullOrWhiteSpace(own) || string.IsNullOrWhiteSpace(other))
            return false;

        SafeLog.Try((Logger, isWorker), static state =>
        {
            if (state.isWorker)
                state.Logger.LogWarning("GooglePubSubAsyncResponseOptions.WorkerSubscriptionId is not set, so this process runs no jobs from Pub/Sub. Set it, unless they are for another application.");
            else
                state.Logger.LogWarning("GooglePubSubAsyncResponseOptions.ResponseSubscriptionId is not set, so this process receives no responses over Pub/Sub. Set it if a wait of this application is answered that way.");
        });
        return true;
    }

    /// <summary>Releases the host-stop registration, then the service.</summary>
    public override void Dispose()
    {
        _hostStoppingRegistration.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var projectId = GooglePubSubOptionsValidator.Required(Options.ProjectId, nameof(Options.ProjectId));
        var subscriptionId = SubscriptionId;
        var subscriptionName = SubscriptionName.FromProjectSubscription(projectId, subscriptionId);
        using var state = States?.Add("google_pubsub", SubscriberRole is GooglePubSubSubscriberRole.Worker ? "worker" : "response", subscriptionId);
        if (SubscriberRole is GooglePubSubSubscriberRole.Worker)
            await new WorkerIntakeGate(_hostLifetime, States).WaitUntilOpenAsync(state, Logger, Clock, stoppingToken).ConfigureAwait(false);

        _pulls = new PullWatch(Logger, subscriptionName.ToString(), SubscriberRole.ToString(), Clock, state);
        _settlements = new SettlementWatch(Logger, subscriptionName.ToString(), SubscriberRole.ToString(), Clock);

        // The transport intentionally has no MaxDeliveryAttempts and no library-managed dead-letter
        // queue for Pub/Sub: capping redelivery is delegated to the subscription's native
        // DeadLetterPolicy. The client cannot cheaply probe whether one is configured, so tell the
        // operator unconditionally instead of failing silently forever on a poison message.
        // The same goes for the RetryPolicy: a subscription without one redelivers a NACKed message
        // immediately, so only RedeliveryDelay lies between the delivery attempts of a DeadLetterPolicy. The
        // package never creates subscriptions and reading one needs an admin client plus
        // pubsub.subscriptions.get, which a consumer identity commonly lacks — so say it here too.
        SafeLog.Try(() => Logger.LogWarning(
            "Pub/Sub redelivery is unbounded for subscription {Subscription} ({Role}): the transport enforces no delivery-attempt cap and has no library dead-letter queue. "
            + "Configure a DeadLetterPolicy on the subscription to cap redeliveries of failing messages, and a RetryPolicy (exponential backoff) with it: "
            + "without one Pub/Sub redelivers a NACKed message immediately, and an outage only has to outlast the delivery attempts times RedeliveryDelay ({RedeliveryDelay}) to dead-letter whatever fails meanwhile.",
            subscriptionName.ToString(),
            SubscriberRole,
            SubscriberOptions.RedeliveryDelay));

        // The dispatcher outlives every supervised attempt; only host stop drains it. A streaming-pull
        // fault (one the SDK does not retry itself, as it does a network blip or UNAVAILABLE: a
        // deleted subscription, a revoked permission) ends an attempt, not the host. Scoped to the
        // attempt, the early-ACK dispatcher's dispose would run its STOP-TIME drain on each of those
        // faults: consumption would pause for up to BackgroundDrainTimeout, and queued work already
        // ACKed at the broker (which Pub/Sub will never redeliver) would then be refused as "drain
        // budget lapsed" on a host that is not stopping. It captures nothing per attempt, so every
        // rebuilt client feeds the same queue.
        // The worker's early-ACK dispatcher also stops acknowledging at ApplicationStopping (the
        // intake gate); a response subscriber keeps serving waiters and is never gated.
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            HandleMessageAsync,
            Options,
            SubscriberOptions,
            Logger,
            subscriptionId,
            SubscriberRole,
            SubscriberRole is GooglePubSubSubscriberRole.Worker ? new WorkerIntakeGate(_hostLifetime) : null,
            Clock,
            Order);
        if (state is not null && dispatcher.CountWaitingFlows is { } countWaitingFlows)
        {
            // Nothing more is received once they have every place.
            state.CountWaitingFlows = countWaitingFlows;
            state.WaitingLimit = SubscriberOptions.MaxOutstandingMessages - 1;
        }

        await SubscriberSupervisor.RunAsync(
            ct => RunSubscriberAsync(subscriptionName, dispatcher, state, ct),
            stoppingToken,
            failures => AsyncResponseRetry.Backoff(
                failures,
                Options.SubscriberRetryBaseDelay,
                Options.SubscriberRetryMaxDelay),
            (level, ex, retryDelay) => Logger.Log(
                level,
                ex,
                "Pub/Sub subscriber failed for subscription {Subscription} ({Role}); retrying in {RetryDelay}.",
                subscriptionName.ToString(),
                SubscriberRole,
                retryDelay),
            healthyRunThreshold: AsyncResponseRetry.MaxAttainableDelay(Options.SubscriberRetryBaseDelay, Options.SubscriberRetryMaxDelay),
            state: state).ConfigureAwait(false);
    }

    private async Task RunSubscriberAsync(
        SubscriptionName subscriptionName,
        GooglePubSubMessageDispatcher dispatcher,
        SubscriberState? state,
        CancellationToken stoppingToken)
    {
        var subscriber = await _subscriberFactory(subscriptionName, SubscriberOptions, stoppingToken).ConfigureAwait(false);
        try
        {
            SafeLog.Try(() => Logger.LogInformation(
                "Pub/Sub subscriber started. Subscription: {Subscription}. Role: {Role}. AckMode: {AckMode}.",
                subscriptionName.ToString(),
                SubscriberRole,
                SubscriberOptions.AckMode));

            // A pull failure the SDK does not retry ends its client: it cancels the handlers' token at
            // once, but completes the run task only after every handler has returned, and the ingress
            // takes no token. With the run task alone awaited, the dead client would stay in place,
            // consuming nothing and logging nothing, for as long as the longest handler runs, which
            // for a flow waiting on a timer or a response can be days. The token is the only prompt
            // sign, so it is watched too; the SDK cancels all handlers of a client together, so the
            // first delivery's token is enough.
            var clientEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watched = 0;
            dispatcher.BeginClient();
            var runTask = subscriber.StartAsync((message, handlerToken) =>
            {
                if (Volatile.Read(ref watched) == 0 && Interlocked.Exchange(ref watched, 1) == 0)
                    handlerToken.UnsafeRegister(static state => ((TaskCompletionSource)state!).TrySetResult(), clientEnded);
                return dispatcher.HandleAsync(message, handlerToken);
            });

            try
            {
                await Task.WhenAny(runTask, clientEnded.Task).WaitAsync(stoppingToken).ConfigureAwait(false);

                // With no handler running, the run task ends right behind the token, and this rethrows
                // the SDK's own error. With one running, it does not: give the client up now, so the
                // retry loop replaces it, and log that error whenever it does surface.
                if (!await CompletesWithinAsync(runTask, dispatcher.InFlightCount > 0 ? MinRunTaskBudget : Options.ShutdownTimeout).ConfigureAwait(false))
                {
                    LogErrorOfAbandonedClient(runTask, subscriptionName);
                    throw new InvalidOperationException(
                        $"The Pub/Sub client for {subscriptionName} ({SubscriberRole}) ended while {dispatcher.InFlightCount} handler(s) are still running, so it consumes nothing more; replacing it. Its own error is logged once those handlers return.");
                }

                // It ended without an error, and nobody stopped it. The one way there that is known (the
                // SDK takes a pull the server refused with CANCELLED for its own stop) is closed by
                // SubscriberCallInterceptor. Returning would end the supervised loop for good — the
                // subscriber off, with nothing logged — so this client is replaced like any other that
                // ended. (If the host stop has begun meanwhile, the supervisor ends quietly.)
                throw new InvalidOperationException(
                    $"The Pub/Sub client for {subscriptionName} ({SubscriberRole}) ended without an error although the host is not stopping, so it consumes nothing more; replacing it.");
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                _pulls?.Stop();

                // ACK-after-handler: let the handlers already running finish — keeping their lease
                // extension and their Ack — before the client stop hands every message still in
                // leasing back, for at most BackgroundDrainTimeout and never past what the host
                // budget leaves for the stop itself. Deliveries arriving meanwhile are held, and
                // handed back only now, immediately before the client stop.
                try
                {
                    await dispatcher.DrainInFlightAsync(InFlightDrainBudget(), Clock).ConfigureAwait(false);
                }
                finally
                {
                    dispatcher.ReleaseHeldDeliveries();
                }

                // Bounded here, not by the SDK: its ShutdownOptions.Timeout only decides when it
                // cancels the handlers' token, and its stop completes only once every handler it
                // started has returned. The ingress takes no token, so one handler outliving the
                // drain (a job parked on an awaited durable-flow response) would hold this stop for
                // the whole remaining host budget. Every hosted service stopped after it (the
                // worker subscriber, behind the response one) would then get an already-cancelled
                // token, and its own drain and client stop would race process exit. One
                // ShutdownTimeout, as the drain budget reserves for it; past it the stop is
                // abandoned.
                var stopStarted = Clock.GetTimestamp();
                var stop = subscriber.StopAsync(
                    new SubscriberClient.ShutdownOptions
                    {
                        // Explicit: the SDK already nacks at once for any timeout under its
                        // 30-second hard-stop window; nothing handled is left to wait for.
                        Mode = SubscriberClient.ShutdownMode.NackImmediately,
                        Timeout = Options.ShutdownTimeout
                    },
                    CancellationToken.None);
                var stopped = await CompletesWithinAsync(stop, Options.ShutdownTimeout).ConfigureAwait(false);
                if (!stopped)
                    ObserveAbandoned(runTask);
                var runTaskBudget = Options.ShutdownTimeout - Clock.GetElapsedTime(stopStarted);
                if (!stopped || !await CompletesWithinAsync(runTask, runTaskBudget > MinRunTaskBudget ? runTaskBudget : MinRunTaskBudget).ConfigureAwait(false))
                {
                    SafeLog.Try(
                        (Logger, Subscription: subscriptionName, Role: SubscriberRole, Options.ShutdownTimeout, InFlight: dispatcher.InFlightCount),
                        static state => state.Logger.LogWarning(
                            "The Pub/Sub subscriber client for {Subscription} ({Role}) did not stop within ShutdownTimeout ({ShutdownTimeout}); {InFlight} handler(s) still running (the SDK's stop waits for every handler it started, and the handlers ignore cancellation). Their messages were already handed back (NackImmediately), so Pub/Sub may redeliver them while they keep running; no longer waiting for the client.",
                            state.Subscription.ToString(),
                            state.Role,
                            state.ShutdownTimeout,
                            state.InFlight));
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Graceful shutdown: the cancellation branch above already stopped the client.
            throw;
        }
        catch
        {
            // A non-shutdown failure abandons the streaming pull: release the client BEFORE the
            // retry loop builds a replacement, or its gRPC channels, pull connection and
            // ack-extension timers stay alive — one leaked client per rebuild.
            await StopSubscriberQuietlyAsync(subscriber).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Best-effort stop of a failed subscriber client, swallowing stop errors: StopAsync is the
    /// seam's only release primitive, and the caller is already propagating the original failure.
    /// </summary>
    private async Task StopSubscriberQuietlyAsync(IGooglePubSubSubscriberClient subscriber)
    {
        try
        {
            // Bounded like the graceful stop: the SDK's stop waits for every handler it started,
            // and the retry loop must not wait on one that ignores its token before it rebuilds.
            if (!await CompletesWithinAsync(
                subscriber.StopAsync(
                    new SubscriberClient.ShutdownOptions
                    {
                        Timeout = Options.ShutdownTimeout
                    },
                    CancellationToken.None),
                Options.ShutdownTimeout).ConfigureAwait(false))
            {
                SafeLog.Try(
                    (Logger, Options.ShutdownTimeout),
                    static state => state.Logger.LogDebug(
                        "Best-effort stop of a failed Pub/Sub subscriber client did not complete within ShutdownTimeout ({ShutdownTimeout}): a handler still running ignores cancellation; no longer waiting for it.",
                        state.ShutdownTimeout));
            }
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger, ex),
                static state => state.Logger.LogDebug(state.ex, "Best-effort stop of a failed Pub/Sub subscriber client did not complete cleanly."));
        }
    }

    /// <summary>
    /// Awaits <paramref name="task"/> for at most <paramref name="budget"/> on <see cref="Clock"/>;
    /// <c>false</c> when the budget lapsed first, the abandoned task's eventual fault observed. A
    /// task that fails within the budget throws what it failed with.
    /// </summary>
    private async Task<bool> CompletesWithinAsync(Task task, TimeSpan budget)
    {
        try
        {
            await task.WaitAsync(budget > TimeSpan.Zero ? budget : TimeSpan.Zero, Clock).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            // Not a filter on IsCompleted: a task can finish between the timer firing and the
            // filter running. The filter would then be false, and the TimeoutException would escape
            // the stop as a fault. Completed by now → it made it (its own fault, if any, is
            // rethrown).
            if (task.IsCompleted)
            {
                await task.ConfigureAwait(false);
                return true;
            }

            ObserveAbandoned(task);
            return false;
        }
    }

    /// <summary>
    /// Logs why a client given up in <see cref="RunSubscriberAsync"/> had ended: its run task
    /// carries the SDK's error, but only once the last handler has returned.
    /// </summary>
    private void LogErrorOfAbandonedClient(Task runTask, SubscriptionName subscriptionName)
        => _ = runTask.ContinueWith(
            ended => SafeLog.Try(
                (Logger, Error: ended.Exception!.GetBaseException(), Subscription: subscriptionName, Role: SubscriberRole),
                static state => state.Logger.LogWarning(
                    state.Error,
                    "The Pub/Sub client replaced earlier for {Subscription} ({Role}) had ended with this error; the SDK reports it only now that its last handler has returned.",
                    state.Subscription.ToString(),
                    state.Role)),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>Observes an abandoned task's eventual fault, so it is never reported as unobserved.</summary>
    private static void ObserveAbandoned(Task task)
        => _ = task.ContinueWith(
            static abandoned => _ = abandoned.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// The least a run task that should be ending gets before it counts as still running. A stop
    /// that finishes close to <c>ShutdownTimeout</c> leaves it no budget, and it would be reported
    /// as not stopping before its continuation can run.
    /// </summary>
    private static readonly TimeSpan MinRunTaskBudget = TimeSpan.FromMilliseconds(100);

}

internal sealed class GooglePubSubWorkerSubscriber : GooglePubSubSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;

    /// <summary>Runs the GooglePubSubWorkerSubscriber operation.</summary>
    public GooglePubSubWorkerSubscriber(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<GooglePubSubWorkerSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger, hostLifetime)
    {
        _ingress = ingress;
        States = states;
    }

    internal GooglePubSubWorkerSubscriber(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<GooglePubSubWorkerSubscriber> logger,
        Func<SubscriptionName, GooglePubSubSubscriberOptions, CancellationToken, Task<IGooglePubSubSubscriberClient>> subscriberFactory,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger, subscriberFactory, hostLifetime)
    {
        _ingress = ingress;
        States = states;
    }

    protected override string SubscriptionId
        => GooglePubSubOptionsValidator.Required(Options.WorkerSubscriptionId, nameof(Options.WorkerSubscriptionId));

    protected override GooglePubSubSubscriberOptions SubscriberOptions => Options.WorkerSubscriber;
    protected override GooglePubSubSubscriberRole SubscriberRole => GooglePubSubSubscriberRole.Worker;

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(PubsubMessage message, CancellationToken cancellationToken)
        => _ingress.HandleWorkerMessageAsync(message.Data.ToStringUtf8());
}

internal sealed class GooglePubSubResponseIngressSubscriber : GooglePubSubSubscriberService
{
    private readonly IAsyncResponseIngress _ingress;
    private ResponseOrder? _order;

    /// <summary>Runs the GooglePubSubResponseIngressSubscriber operation.</summary>
    public GooglePubSubResponseIngressSubscriber(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<GooglePubSubResponseIngressSubscriber> logger,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger, hostLifetime)
    {
        _ingress = ingress;
        States = states;
    }

    internal GooglePubSubResponseIngressSubscriber(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        IAsyncResponseIngress ingress,
        ILogger<GooglePubSubResponseIngressSubscriber> logger,
        Func<SubscriptionName, GooglePubSubSubscriberOptions, CancellationToken, Task<IGooglePubSubSubscriberClient>> subscriberFactory,
        IHostApplicationLifetime? hostLifetime = null,
        SubscriberStates? states = null)
        : base(options, logger, subscriberFactory, hostLifetime)
    {
        _ingress = ingress;
        States = states;
    }

    protected override string SubscriptionId
        => GooglePubSubOptionsValidator.Required(Options.ResponseSubscriptionId, nameof(Options.ResponseSubscriptionId));

    protected override GooglePubSubSubscriberOptions SubscriberOptions => Options.ResponseSubscriber;
    protected override GooglePubSubSubscriberRole SubscriberRole => GooglePubSubSubscriberRole.ResponseIngress;

    protected override ResponseOrder Order => _order ??= new ResponseOrder(CorrelationIdOf, Clock);

    /// <summary>What a response keeps its order by. Its body is read only where the attribute is missing.</summary>
    private string? CorrelationIdOf(PubsubMessage message)
    {
        if (GooglePubSubCorrelationIdExtractor.ReadAttribute(message, Options) is { } id && !string.IsNullOrWhiteSpace(id))
            return id;

        var messageJson = message.Data.ToStringUtf8();
        return _ingress.IsOverInboundBudget(messageJson) ? null : GooglePubSubCorrelationIdExtractor.Extract(message, messageJson, Options);
    }

    /// <summary>Handles the delivered message.</summary>
    protected override Task HandleMessageAsync(PubsubMessage message, CancellationToken cancellationToken)
    {
        var messageJson = message.Data.ToStringUtf8();
        // Over the budget the body is left out: an attribute may have the id all the same, and its waiter is told by it.
        if (!Order.TryGetCorrelationId(message, out var correlationId))
            correlationId = GooglePubSubCorrelationIdExtractor.Extract(message, _ingress.IsOverInboundBudget(messageJson) ? string.Empty : messageJson, Options);

        return _ingress.HandleResponseMessageAsync(messageJson, correlationId);
    }
}
