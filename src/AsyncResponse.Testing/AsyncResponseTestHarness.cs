using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace AsyncResponse.Testing;

/// <summary>Options for <see cref="AsyncResponseTestHarness.StartAsync"/>.</summary>
public sealed class AsyncResponseTestHarnessOptions
{
    /// <summary>The virtual clock's start instant. Default: <see cref="VirtualTimeProvider.DefaultStartTime"/>.</summary>
    public DateTimeOffset? StartTime { get; set; }

    /// <summary>Extra service registrations (fakes for the services your flows and triggers inject).</summary>
    public Action<IServiceCollection>? ConfigureServices { get; set; }

    /// <summary>
    /// Continues the <c>AddAsyncResponse()</c> fluent chain: register flows
    /// (<c>WithDurableFlow</c>), schedules (<c>WithScheduledFlow</c>), context propagators, …
    /// The in-memory channel, transport, and flow store are already registered.
    /// </summary>
    public Action<AsyncResponseRegistrationBuilder>? ConfigureAsyncResponse { get; set; }

    /// <summary>In-memory channel options (timeouts, recovery expiry).</summary>
    public Action<InMemoryAsyncResponseOptions>? Channel { get; set; }

    /// <summary>In-memory worker transport options (concurrency, retry budget).</summary>
    public Action<InMemoryWorkerTransportOptions>? Transport { get; set; }

    /// <summary>Durable-flow engine options (lease durations, step timeout, timer threshold).</summary>
    public Action<DurableFlowOptions>? DurableFlows { get; set; }

    /// <summary>
    /// Bound on how long harness idle-waits spin in <em>real</em> time before failing the test —
    /// the safety net that turns a hang into a diagnosable failure. Default: 10 seconds. Must be
    /// positive, or <see cref="Timeout.InfiniteTimeSpan"/> for no bound at all (stepping through a
    /// test in a debugger): a wait that cannot end then hangs.
    /// </summary>
    public TimeSpan RealTimeGuard { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// What <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/> does when user code is
    /// still executing after the old incarnation's graceful stop lapsed
    /// (<see cref="RealTimeGuard"/>): a step body that ignored its cancellation and is blocked on
    /// something the test controls, for example, or a background service that does not stop. A
    /// simulated restart is <b>cooperative</b> — it discards the process-bound state a crash would
    /// lose, but it cannot terminate a running delegate the way a process kill does — so such an
    /// execution would keep running beside the new incarnation and perform its side effects after
    /// the "restart" returned, proving less than the test claims. Default (<c>false</c>): the
    /// restart fails with <see cref="InvalidOperationException"/> naming what still runs.
    /// <c>true</c>: the executions are abandoned (their leases broken, their provider disposed) and
    /// the restart proceeds; the test then owns the overlap. Engine-owned waits — an awaited step
    /// or an in-process timer, a crashed attempt asleep in the redelivery backoff (one taken before
    /// the stop is dropped by it, one taken during the drain waits on the clock), a delivery polling
    /// for another execution's lease, all on the virtual clock — and jobs that wait behind them for a
    /// worker are not user code and never trip this.
    /// </summary>
    public bool AbandonLingeringExecutionsOnRestart { get; set; }

    /// <summary>
    /// Runs every worker job without the ambient state of its publisher — <see cref="AsyncLocal{T}"/>
    /// values such as a tenant or a principal — as every broker-backed transport does: only what a
    /// registered <see cref="IAsyncResponseContextPropagator"/> carries arrives. Hosted services, the
    /// recovery callbacks of a harness reply, and runs that the test drives itself run without the test's ambient
    /// state as well. Set it when
    /// the application keeps such state and runs on a broker, so that a missing propagator shows in the
    /// test. Default: <c>false</c> — like the in-memory transport in production, the harness hands each
    /// job its publisher's <see cref="ExecutionContext"/>, across a simulated restart too.
    /// </summary>
    public bool DropAmbientContext { get; set; }

    /// <summary>
    /// Flow-execution observers installed into every incarnation (the current one and each
    /// simulated restart). <see cref="FlowTestHarness"/> installs its probe here.
    /// </summary>
    public IList<IDurableFlowExecutionObserver> FlowObservers { get; } = [];

    /// <summary>
    /// Serialized-ledger budget, in UTF-8 bytes, for the harness's in-memory flow store — the
    /// production store's <c>MaxStateBytes</c>, enforced the same way: a start whose initial state
    /// is over it throws <see cref="FlowStateTooLargeException"/> before anything is published, and
    /// a checkpoint over it fails the attempt with that exception (retried, then dead-lettered, as
    /// in production). Set it to the budget of the store you deploy on — the DynamoDB store's
    /// default is 350 000 bytes, Cosmos DB's 1 900 000, MongoDB's 15 000 000 — so a flow whose
    /// ledger that store would refuse fails its test instead of passing it. Like the provider
    /// stores, a <see cref="DurableFlowOptions.LedgerSizeWarningBytes"/> left at its default is
    /// fitted under the budget, and one set at or above it fails <see cref="AsyncResponseTestHarness.StartAsync"/>.
    /// Default: <c>null</c>, unlimited. Must be positive when set.
    /// </summary>
    public long? MaxStateBytes { get; set; }
}

/// <summary>
/// Hosts the complete AsyncResponse engine in process for tests: the in-memory channel (with full
/// lost-subscriber recovery), the in-memory worker transport (with native delayed delivery), the
/// in-memory durable-flow store, and every background service — all running on a
/// <see cref="VirtualTimeProvider"/>. Production-sized timeouts, leases, timers, and cron
/// schedules elapse only when the test calls <see cref="AdvanceAsync(TimeSpan)"/>, so nothing in a test ever
/// sleeps for real.
/// <para>
/// <see cref="SimulateRestartAsync"/> models a redeploy: the service provider (and with it every
/// live waiter and in-flight execution context) is discarded and rebuilt, while the recovery
/// store, the flow ledgers, and scheduled (delayed) worker jobs survive — the durable state a
/// broker- and store-backed deployment would retain. Responses published after the restart route
/// through the real lost-subscriber recovery machinery. Waiter tasks obtained before the restart
/// are cancelled (their process is gone — do not await them across a restart).
/// </para>
/// <para>
/// Hosted services are validated, started, and stopped in the Generic Host's order, and worker jobs run once
/// all of them have started (<see cref="AsyncResponseOptions.TakeJobsBeforeHostStarted"/>). But there is no
/// host around them: no <c>IHostApplicationLifetime</c> (nothing signals <c>ApplicationStopping</c>),
/// no <c>HostOptions</c> (services start one at a time, and a stop is bounded by
/// <see cref="AsyncResponseTestHarnessOptions.RealTimeGuard"/>), and no configuration or environment
/// beyond what the test registers. A background service whose <c>ExecuteAsync</c> fails stops a real
/// host; here the timeout message of every harness wait names it, and <see cref="DisposeAsync"/> throws.
/// </para>
/// <para>For flow-focused tests, <see cref="FlowTestHarness"/> wraps this with step-level tooling.</para>
/// </summary>
public sealed class AsyncResponseTestHarness : IAsyncDisposable
{
    private readonly AsyncResponseTestHarnessOptions _options;
    private readonly InMemoryRecoveryStateStore _recoveryStore;
    private readonly InMemoryFlowStateStore _flowStore;
    private readonly IDurableFlowExecutionObserver[] _observers;
    private readonly QuiesceProbe _quiesce;
    private ServiceProvider _provider = null!;
    private IHostedService[] _started = [];

    /// <summary>The services of the last stop: one that ran out of time in it may have a body still running.</summary>
    private IHostedService[] _stopped = [];

    /// <summary>Background services of the incarnations stopped so far that had failed by then (see <see cref="FaultedBackgroundServices"/>).</summary>
    private (Type Service, Exception Error)[] _backgroundFaults = [];
    private bool _disposed;

    private AsyncResponseTestHarness(AsyncResponseTestHarnessOptions options)
    {
        _options = options;
        _observers = [.. options.FlowObservers];
        Clock = new VirtualTimeProvider(options.StartTime ?? VirtualTimeProvider.DefaultStartTime);
        _quiesce = new QuiesceProbe(Clock, HasLiveWaiter);
        _recoveryStore = new InMemoryRecoveryStateStore(Clock);
        if (options.RealTimeGuard != Timeout.InfiniteTimeSpan
            && (options.RealTimeGuard <= TimeSpan.Zero || options.RealTimeGuard > AsyncResponseChannelOptions.MaxTimerBackedTimeout))
        {
            throw new InvalidOperationException(
                $"{nameof(AsyncResponseTestHarnessOptions)}.{nameof(AsyncResponseTestHarnessOptions.RealTimeGuard)} must be positive and at most " +
                $"{AsyncResponseChannelOptions.MaxTimerBackedTimeout.TotalDays:0.#} days (the .NET timer ceiling), or {nameof(Timeout)}.{nameof(Timeout.InfiniteTimeSpan)} " +
                $"for no bound (got {options.RealTimeGuard}).");
        }

        if (options.MaxStateBytes is <= 0)
            throw new InvalidOperationException($"{nameof(AsyncResponseTestHarnessOptions)}.{nameof(AsyncResponseTestHarnessOptions.MaxStateBytes)} must be positive when configured (got {options.MaxStateBytes}).");
        _flowStore = new InMemoryFlowStateStore(Clock) { MaxStateBytes = options.MaxStateBytes };
    }

    /// <summary>Builds the engine and starts its background services.</summary>
    public static async Task<AsyncResponseTestHarness> StartAsync(Action<AsyncResponseTestHarnessOptions>? configure = null)
    {
        var options = new AsyncResponseTestHarnessOptions();
        configure?.Invoke(options);

        var harness = new AsyncResponseTestHarness(options);
        harness.BuildProvider();
        try
        {
            await harness.StartHostedServicesAsync().ConfigureAwait(false);
        }
        catch
        {
            // The start failure is what the test needs to see: a teardown that fails as well (a
            // started service whose StopAsync throws) must not replace it.
            try
            {
                await harness.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Deliberately swallowed in favour of the start failure rethrown below.
            }

            throw;
        }

        return harness;
    }

    /// <summary>The virtual clock every engine component runs on.</summary>
    public VirtualTimeProvider Clock { get; }

    /// <summary>
    /// The current incarnation's service provider (rebuilt by <see cref="SimulateRestartAsync"/>). The
    /// <see cref="IAsyncResponseIngress"/> in it handles a response as <see cref="PublishAsync{T}"/> publishes one: it
    /// drives the clock over its own short pauses, whether the test calls it or a webhook under test that takes it from here.
    /// </summary>
    public IServiceProvider Services => _provider;

    /// <summary>The fluent waiter builder (recoverable: the in-memory channel supports lost-subscriber callbacks).</summary>
    public IRecoverableAsyncResponseBuilder Builder => _provider.GetRequiredService<IRecoverableAsyncResponseBuilder>();

    /// <summary>The response publisher — the test's stand-in for the remote systems that answer requests.</summary>
    public IAsyncResponsePublisher Publisher => _provider.GetRequiredService<IAsyncResponsePublisher>();

    /// <summary>Durable-flow starter/operations surface.</summary>
    public IDurableFlows Flows => _provider.GetRequiredService<IDurableFlows>();

    /// <summary>
    /// The flow executor, for driving runs directly instead of through the worker queue. The harness treats such
    /// a run like one of the worker's: the clock waits for its code, and so does a simulated restart, which leaves the
    /// run behind when it only waits. Whoever awaits it gets an <see cref="OperationCanceledException"/> then.
    /// </summary>
    public IDurableFlowExecutor FlowExecutor
        => new CountedExecutor(_provider.GetRequiredService<IDurableFlowExecutor>(), _quiesce, Transport, _options.DropAmbientContext);

    /// <summary>The executor of an incarnation, whose runs count as direct ones while they execute here.</summary>
    private sealed class CountedExecutor(IDurableFlowExecutor _inner, QuiesceProbe _quiesce, InMemoryWorkerTransport _transport, bool _dropsAmbientContext) : IDurableFlowExecutor
    {
        public Task ExecuteAsync(string flowId) => CountedAsync(() => _inner.ExecuteAsync(flowId));

        public Task CreateAndExecuteAsync(string flowId, string initialStateJson)
            => CountedAsync(() => _inner.CreateAndExecuteAsync(flowId, initialStateJson));

        // These only write to the ledger and enqueue; no flow code runs in them.
        public Task ResumeAsync(string flowId) => _inner.ResumeAsync(flowId);

        public Task RecoverAsync(string flowId, object payload, string correlationId) => _inner.RecoverAsync(flowId, payload, correlationId);

        public Task FailAsync(string flowId, Exception exception) => _inner.FailAsync(flowId, exception);

        public Task FailAsync(string flowId, Exception exception, string correlationId) => _inner.FailAsync(flowId, exception, correlationId);

        private async Task CountedAsync(Func<Task> run)
        {
            var generation = _quiesce.OnDirectRunStarted();
            try
            {
                await (_dropsAmbientContext ? WithoutAmbientContext(() => RunInItsOwnPlaceAsync(run)) : RunInItsOwnPlaceAsync(run)).ConfigureAwait(false);
            }
            finally
            {
                _quiesce.OnDirectRunFinished(generation);
            }
        }

        /// <summary>
        /// Gives the run a place like a worker's, so that a simulated restart leaves it behind like one of theirs when it
        /// only waits (<see cref="InMemoryWorkerTransport.LeaveWaitingRunsBehind"/>). Whoever awaits it hears of that:
        /// nothing in the dead incarnation would tell them.
        /// </summary>
        private async Task RunInItsOwnPlaceAsync(Func<Task> run)
        {
            // In a job of the worker's it has that one's place.
            if (DeliverySlot.Current is not null)
            {
                await run().ConfigureAwait(false);
                return;
            }

            var slot = _transport.CreateSlotForADirectRun();
            var isLeftBehind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var goesOn = slot.BeforeGoingOn!;
            slot.BeforeGoingOn = () =>
            {
                var staying = goesOn();
                if (!staying.IsCompleted)
                    isLeftBehind.TrySetResult();
                return staying;
            };

            DeliverySlot.SetCurrent(slot);
            await DeliverySlot.TakeTurnAsync().ConfigureAwait(false);
            var running = run();
            if (await Task.WhenAny(running, isLeftBehind.Task).ConfigureAwait(false) != running)
            {
                throw new OperationCanceledException(
                    $"This execution of the flow was waiting when {nameof(SimulateRestartAsync)} ended its incarnation. It does not go on, as in a process that has crashed. Resume the run in the new one.");
            }

            await running.ConfigureAwait(false);
        }
    }

    private InMemoryWorkerTransport Transport => _provider.GetRequiredService<InMemoryWorkerTransport>();

    /// <summary>
    /// The incarnation's flow executor, for the deliveries it has asleep in its lease-contention
    /// poll (engine-owned waits); <c>null</c> when a test replaced the executor, or when it cannot
    /// be resolved (<see cref="TryResolve{T}"/>).
    /// </summary>
    private DurableFlowExecutor? FlowExecutorInternal => TryResolve<IDurableFlowExecutor>() as DurableFlowExecutor;

    /// <summary>
    /// A service of the incarnation, or <c>null</c> when it cannot be resolved (a provider already
    /// disposed, options a failed start rejected): a diagnostic read must never replace the failure
    /// the caller is reporting or cleaning up after.
    /// </summary>
    private T? TryResolve<T>() where T : class
    {
        try
        {
            return _provider.GetService<T>();
        }
        catch (Exception ex) when (ex is ObjectDisposedException or InvalidOperationException or ArgumentException)
        {
            return null;
        }
    }

    /// <summary>
    /// Publishes a response payload to a correlation id (what the remote system would do). A recovery callback that
    /// fails is called again after short pauses, as when the response comes through a broker. While the
    /// publish waits on a virtual timer it armed itself, such as one of these pauses, it drives the clock to that
    /// timer; any other pending publish is bounded by <see cref="AsyncResponseTestHarnessOptions.RealTimeGuard"/>.
    /// </summary>
    /// <exception cref="RecoveryCallbackFailedException">
    /// A recovery callback has failed on every try. A broker would keep the response and deliver it again later.
    /// </exception>
    public Task PublishAsync<T>(T response, string correlationId) where T : IAsyncResponsePayload
        => DrivePublishAsync(() => RepeatLikeTheIngressAsync(() => Publisher.SetResponse(response, correlationId)), correlationId);

    /// <summary>Publishes an exception to a correlation id (a remote failure); driven like <see cref="PublishAsync{T}"/>.</summary>
    public Task PublishExceptionAsync(Exception exception, string correlationId)
        => DrivePublishAsync(() => RepeatLikeTheIngressAsync(() => Publisher.SetException(exception, correlationId)), correlationId);

    /// <summary>
    /// The ladder of <see cref="AsyncResponseIngress"/> for a resume callback that fails: the dispatcher calls it once per
    /// publish, and leaves the repetition to whoever publishes. A failure callback has had its tries by then.
    /// </summary>
    private Task RepeatLikeTheIngressAsync(Func<Task> publish)
        => AsyncResponseRetry.ExecuteAsync(
            async _ =>
            {
                await publish().ConfigureAwait(false);
                return true;
            },
            isTransient: static ex => ex is RecoveryCallbackFailedException { Attempts: 1 },
            maxAttempts: 4,
            baseDelay: TimeSpan.FromMilliseconds(250),
            maxDelay: TimeSpan.FromSeconds(2),
            CancellationToken.None,
            Clock);

    /// <summary>
    /// Runs a publish and, while it is pending, advances the clock to the timers it armed itself.
    /// The in-memory channel runs a lost subscriber's callbacks INSIDE the publish, and a callback
    /// that throws is retried with backoff on the engine clock. Nothing else moves that clock while
    /// the test awaits the publish: a throwing failure callback would hang the test with no bound
    /// and no diagnosis (production finishes the same ladder in under two seconds). Only the
    /// publish's own timers are driven — timers armed on its async flow, never those of work it
    /// enqueues — and only ones due within <see cref="PublishDriveHorizon"/>, so a publish that is
    /// merely slow (a callback doing real work, a flow run it started) never fires unrelated waiter
    /// timeouts, leases, or flow timers; it is bounded by the real-time guard instead, like every
    /// other harness wait.
    /// </summary>
    private async Task DrivePublishAsync(Func<Task> publish, string correlationId)
    {
        var owner = new object();
        var operation = _options.DropAmbientContext
            ? WithoutAmbientContext(() => VirtualTimeProvider.StartAttributed(owner, publish))
            : VirtualTimeProvider.StartAttributed(owner, publish);
        if (operation.IsCompleted)
        {
            await operation.ConfigureAwait(false);
            return;
        }

        var started = TimeProvider.System.GetTimestamp();
        while (!operation.IsCompleted)
        {
            if (RealTimeGuardLapsed(started))
            {
                throw TimedOut(
                    $"The publish to correlation id '{correlationId}' was still running after {_options.RealTimeGuard} of real time.",
                    "The in-memory channel runs a lost subscriber's recovery callbacks inside the publish: check for a callback blocked on " +
                    "something the test controls, one waiting on a virtual timer further away than a retry backoff (advance the clock " +
                    "yourself), or one waiting on the SYSTEM clock instead of the injected TimeProvider.");
            }

            if (Clock.NextTimerDueAtFor(owner) is { } due && due - Clock.GetUtcNow() <= PublishDriveHorizon)
            {
                // A backoff the publish armed on the virtual clock: move time to it, timer by
                // timer, exactly as AdvanceAsync would — and not a step further once the publish
                // has finished. A later wait it armed is no backoff (a waiter timeout a callback
                // armed, say): jumping to it would fire every unrelated timer in between.
                await AdvanceToAsync(due, operation).ConfigureAwait(false);
                continue;
            }

            await Task.WhenAny(operation, Task.Delay(TimeSpan.FromMilliseconds(1))).ConfigureAwait(false);
        }

        await operation.ConfigureAwait(false);
    }

    /// <summary>
    /// The ingress of this container. It tries a response again after a pause while a recovery callback or the channel fails,
    /// and whoever awaits it, a test or a webhook that the test awaits, cannot move the clock meanwhile. A call from inside a
    /// worker job is left alone: there the job waits, not the test, which counts on the clock standing still.
    /// </summary>
    private sealed class DrivingIngress(AsyncResponseTestHarness _harness, IAsyncResponseIngress _inner) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId)
            => WorkerJobScope.Current is null
                ? _harness.DrivePublishAsync(() => _inner.HandleResponseMessageAsync(messageJson, correlationId), correlationId ?? "(none)")
                : _inner.HandleResponseMessageAsync(messageJson, correlationId);

        public Task HandleWorkerMessageAsync(string messageJson) => _inner.HandleWorkerMessageAsync(messageJson);

        public bool IsOverInboundBudget(string messageJson) => _inner.IsOverInboundBudget(messageJson);
    }

    /// <summary>
    /// How far ahead a pending publish drives the clock to a timer it armed: more than twice the
    /// longest step of every in-process retry ladder a publish runs (2 s — the failure-callback,
    /// ingress and flow-start ladders).
    /// </summary>
    private static readonly TimeSpan PublishDriveHorizon = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Advances virtual time by <paramref name="delta"/>, stepping timer-by-timer and letting the
    /// worker pipeline settle between steps, so work a fired timer enqueues (a durable-timer
    /// wake-up that re-arms the next chunk, a retry backoff that re-executes) is honored within
    /// this same advance. A job that is running code gets up to half a second of real time per step to
    /// reach its next wait, and a schedule that is starting a run gets it once per start; then the clock
    /// moves under it, which the harness's timeout messages report.
    /// </summary>
    public Task AdvanceAsync(TimeSpan delta)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(delta, TimeSpan.Zero);
        return AdvanceToAsync(Clock.GetUtcNow() + delta);
    }

    /// <summary>
    /// <see cref="AdvanceAsync(TimeSpan)"/> for code that the harness does not see: a background service, or code under
    /// test that awaits a response directly, outside a worker job. It gets a few milliseconds of real time per step of the
    /// clock, and one that needs more is overtaken. Here the clock stands still while <paramref name="busy"/> says that this
    /// code is working, before each step and once more at the end.
    /// </summary>
    /// <param name="delta">How far to move the clock.</param>
    /// <param name="busy">
    /// Whether the clock has to wait, asked every millisecond or so. Best answered from what the code has reached by the
    /// present time, like the number of ticks a service has finished: right after a timer has fired, the code it wakes has not
    /// begun, and is not working yet.
    /// </param>
    /// <exception cref="TimeoutException">
    /// <paramref name="busy"/> has said so for the whole <see cref="AsyncResponseTestHarnessOptions.RealTimeGuard"/>.
    /// </exception>
    public Task AdvanceAsync(TimeSpan delta, Func<bool> busy)
    {
        ArgumentNullException.ThrowIfNull(busy);
        ArgumentOutOfRangeException.ThrowIfLessThan(delta, TimeSpan.Zero);
        return AdvanceToAsync(Clock.GetUtcNow() + delta, busy: busy);
    }

    /// <summary>
    /// <see cref="AdvanceAsync(TimeSpan)"/> to an absolute instant (never backwards: a target the clock
    /// already passed is complete — also when a second driver, a pending publish, passed it
    /// meanwhile). Stops early, before moving the clock again, once <paramref name="until"/> has
    /// completed.
    /// </summary>
    private async Task AdvanceToAsync(DateTimeOffset target, Task? until = null, Func<bool>? busy = null)
    {
        while (true)
        {
            await SettleAsync(busy).ConfigureAwait(false);
            if (until is { IsCompleted: true })
                return;

            var next = Clock.NextTimerDueAt;
            if (next is null || next > target)
            {
                Clock.AdvanceToAtLeast(target);
                break;
            }

            Clock.AdvanceToAtLeast(next.Value);
        }

        await SettleAsync(busy).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits (bounded by <see cref="AsyncResponseTestHarnessOptions.RealTimeGuard"/> of real time)
    /// until the in-memory worker transport has no queued or executing jobs. Do not call while a
    /// flow is parked on an in-process virtual-time wait — that job stays outstanding until the
    /// clock advances; await the flow's outcome instead.
    /// </summary>
    public async Task WaitForWorkerIdleAsync()
    {
        var started = TimeProvider.System.GetTimestamp();
        while (Transport.OutstandingJobs != 0)
        {
            if (RealTimeGuardLapsed(started))
            {
                throw TimedOut(
                    $"The in-memory worker transport still has {Transport.OutstandingJobs} outstanding job(s) after {_options.RealTimeGuard} of real time.",
                    "A job may be parked on virtual time (advance the clock) or genuinely stuck.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Simulates a redeploy/restart. Durable state survives: recovery registrations, flow ledgers,
    /// and scheduled (delayed) worker jobs — re-published into the new incarnation with their
    /// remaining virtual delay, as a broker would retain them. Everything process-bound dies: live
    /// waiters, subscriptions, in-flight executions (their execution leases are broken, as a real
    /// crash's silence would let them expire, so nothing blocks the new incarnation from taking
    /// their flows over). Queued immediate jobs are drained gracefully before the old incarnation
    /// stops, bounded by the real-time guard.
    /// <para>
    /// Jobs still queued when the stop ends, because waits it could not wait for hold every worker, never
    /// started, so they are carried over too and run in the new incarnation. The wake-up of an execution the stop
    /// abandoned — one parked on an awaited step or an in-process timer, or one whose crashed
    /// attempt was asleep in the transport's redelivery backoff (the restart's stop ends that sleep
    /// without the retry a production host stop would still run) — dies with the old incarnation,
    /// and the new one does not redeliver it: resume those flows explicitly
    /// (<see cref="IDurableFlows.ResumeAsync"/>, <c>FlowRunHandle.ResumeAsync</c>) after the
    /// restart, or, for an awaited step, publish its response, which lost-subscriber recovery
    /// routes into the run.
    /// </para>
    /// </summary>
    /// <param name="whileDown">
    /// Runs between the old incarnation stopping and the new one starting — with no engine
    /// running. Advance the clock here to simulate an outage: <c>Clock.Advance(TimeSpan.FromHours(4))</c>
    /// makes cron schedules skip the occurrences that fell into the downtime, exactly as a real
    /// outage would.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// User code of the old incarnation was still executing after the graceful stop lapsed and
    /// <see cref="AsyncResponseTestHarnessOptions.AbandonLingeringExecutionsOnRestart"/> is off:
    /// the restart is cooperative and cannot kill that code, so it refuses to report a restart
    /// the surviving execution would contradict.
    /// </exception>
    public async Task SimulateRestartAsync(Action? whileDown = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // Retention, not a snapshot: the drain moves every pending delayed job into the transport's
        // retention list and also captures delayed publishes made BY draining jobs (a flow
        // suspending mid-drain), so nothing falls between a pre-stop snapshot and the drain — a
        // broker would keep all of it.
        var dyingTransport = Transport;
        dyingTransport.BeginRetainingDelayedJobs();
        // Crash semantics for a crashed attempt asleep in its retry backoff: the stop ends that
        // sleep and the job dies with this incarnation (resume the flow after the restart),
        // instead of retrying during the drain — as a production host stop lets a job with
        // attempts left do — and running the flow's next steps here, inside the restart.
        dyingTransport.DropInterruptedBackoffs();
        // Resolved BEFORE the provider goes away; abandoned after, once nothing can add to it.
        var dyingChannel = _provider.GetService<InMemoryAsyncResponseChannel>();
        var dyingExecutor = FlowExecutorInternal;
        await StopHostedServicesAsync().ConfigureAwait(false);

        // No worker of the dying incarnation starts another job from here on (a job a freed worker
        // reads is held back for the take below): closed BEFORE the quiescence check, so every
        // execution that could still run user code here is one the check counts.
        dyingTransport.StopStartingJobs();

        // Quiescence check BEFORE the provider is discarded. Executions still running after the bounded stop are ones
        // the stop could not end. Engine-owned waits (an awaited step or an in-process timer, a crashed attempt
        // asleep in the redelivery backoff, a delivery polling for another execution's lease — all on the virtual
        // clock — and a run that waits for a worker which such a wait holds) are expected: their leases are broken
        // below, as after a real crash. Anything beyond them is USER code still running: this restart cannot
        // terminate it (there is no process to kill), so reporting a restart while it keeps executing — and performs
        // side effects after the restart "completed" — would prove less than the test claims. Refuse unless the test
        // opted into owning that overlap. A job still QUEUED never started, so it runs no user code at all. Nor do
        // the engine's own background services. On a machine short of threads they end late, and a test with a short
        // guard would be refused for one of them.
        var lingering = _stopped
            .Where(static service => service is BackgroundService { ExecuteTask.IsCompleted: false }
                && service.GetType().Assembly != typeof(InMemoryWorkerHost).Assembly)
            .Select(static service => $"background service '{service.GetType()}'")
            .ToList();
        if (UserCodeRunning(dyingTransport, dyingExecutor) is > 0 and var executions)
            lingering.Insert(0, $"{executions} execution(s)");
        if (lingering.Count > 0 && !_options.AbandonLingeringExecutionsOnRestart)
        {
            var refusal = new InvalidOperationException(
                $"{nameof(SimulateRestartAsync)} could not establish quiescence: {string.Join(", ", lingering)} of the old incarnation " +
                $"were still running user code after the graceful stop lapsed ({_options.RealTimeGuard} of real time). A simulated " +
                "restart is cooperative — it cannot terminate a running delegate the way a process kill does — so that code would " +
                "keep running beside the new incarnation and perform its side effects after the restart. Let it observe its " +
                "cancellation token or finish before restarting, inject a crash at the checkpoint boundary with " +
                "FlowTestHarness.CrashBeforeStep/CrashAfterStep, or set " +
                $"{nameof(AsyncResponseTestHarnessOptions)}.{nameof(AsyncResponseTestHarnessOptions.AbandonLingeringExecutionsOnRestart)} " +
                "to accept the overlap.");
            LastFailure = refusal;
            throw refusal;
        }

        // From here on this incarnation is dead. What waits in it stays behind, also when a worker becomes free or the
        // clock reaches a timer.
        dyingTransport.LeaveWaitingRunsBehind();

        // Jobs still queued when the stop was cut short never started, so they are
        // carried over like messages a broker still holds — a queued flow start has no ledger yet,
        // and dropped here nothing could ever recover it. Starts are closed, so no worker of this
        // incarnation can take one of them first — not even one freed below, when disposing the
        // provider or abandoning the waiters ends a park: each job runs exactly once, in the new
        // incarnation.
        var unstarted = dyingTransport.TakeUnstartedJobs();

        await _provider.DisposeAsync().ConfigureAwait(false);

        // Hard-crash semantics for whatever survived the graceful stop: a parked execution's
        // lease-renew loop runs on the SHARED virtual clock against the SHARED flow store, so it
        // would keep the lease alive forever and the new incarnation could never take the flow
        // over — the redelivered wake-up would see "executing on another live worker", ack, and
        // the flow would never resume. Breaking the leases is what a real crash's silence does
        // (the lease expires); the zombie's next renewal fails, marks itself lost, and stops. Any
        // zombie retry after that dies against its own disposed provider before touching the
        // store. The quiesce probe's parked entries died with the incarnation too.
        _flowStore.ExpireAllLeases();
        _quiesce.Reset();

        // Same hard-crash semantics for the dead incarnation's response waiters. Their timeout
        // timers were armed on the SHARED virtual clock, so without this they would stay live past
        // the "restart": advancing time would fire them, complete a pre-restart ResponseTask that a
        // crash would leave hanging forever, and run the cleanup that DELETES the registration from
        // the SHARED recovery store — so the late response this scenario exists to test would find
        // no waiter AND no registration, and be silently dropped. Abandoning leaves the
        // registration exactly as a crash does: alive until its TTL, recoverable by the new
        // incarnation.
        if (dyingChannel is not null)
            await dyingChannel.AbandonAllAsync().ConfigureAwait(false);

        // Taken under the transport's retention gate, now that the stop is over: an execution the
        // restart abandoned can still append to the live list.
        var pendingDelayed = dyingTransport.TakeRetainedDelayedJobs();

        // Whatever the dying incarnation queued since the first take — a follow-up published by
        // an execution the dispose or the abandonment above just ended — never started either.
        // This final take reopens starts: a zombie that publishes after it runs its job here and
        // fails loudly against the disposed provider, rather than leaving it unseen in a dead queue.
        var heldBack = dyingTransport.TakeUnstartedJobs(reopen: true);

        // The step barriers see only what the new incarnation does from here on.
        foreach (var observer in _observers)
            (observer as FlowProbe)?.BeginIncarnation();

        whileDown?.Invoke();

        BuildProvider();
        await StartHostedServicesAsync().ConfigureAwait(false);

        // Immediate jobs are readmitted without waiting for queue room: the new workers may all
        // park on waits only the test can end, and a publish waiting for room would then hang the
        // restart with no guard.
        var transport = Transport;
        foreach (var queued in unstarted)
            transport.Readmit(queued);
        foreach (var queued in heldBack)
            transport.Readmit(queued);

        // Each retained job keeps the ExecutionContext its publisher captured, like the unstarted
        // jobs above: re-scheduled from a bare envelope, a carried-over scheduled job would run
        // under the ambient state of the test that called the restart instead of its publisher's.
        var now = Clock.GetUtcNow().UtcDateTime;
        foreach (var retained in pendingDelayed)
        {
            var remaining = retained.Job.NotBeforeUtc is { } notBefore && WorkerJobExecutor.AsUtc(notBefore) > now
                ? WorkerJobExecutor.AsUtc(notBefore) - now
                : TimeSpan.Zero;
            if (remaining > TimeSpan.Zero)
            {
                // Per-hop clamp, as every production publisher applies: NotBeforeUtc rides the
                // envelope, so the executor re-delays the remainder on delivery. Unclamped, a
                // legal 60-day sleep would throw here and silently lose the rest of the list.
                // Scheduled without waiting for a delayed slot: the drain frees every slot
                // before it retains, so the retained set can exceed DelayedJobCapacity, and a
                // slot only frees when a timer fires — on a clock that cannot move while the
                // test is in here.
                var hop = remaining <= transport.MaxPublishDelay ? remaining : transport.MaxPublishDelay;
                transport.ScheduleRetained(retained, hop);
            }
            else
                transport.Readmit(retained);
        }
    }

    internal TimeSpan RealTimeGuard => _options.RealTimeGuard;

    /// <summary>
    /// Whether a wait that began at <paramref name="started"/> has outlasted the real-time guard;
    /// never with an infinite one. Measured on the system's monotonic clock, which a wall-clock
    /// correction on the machine neither shortens nor extends.
    /// </summary>
    private bool RealTimeGuardLapsed(long started)
        => _options.RealTimeGuard != Timeout.InfiniteTimeSpan
            && TimeProvider.System.GetElapsedTime(started) > _options.RealTimeGuard;

    /// <summary>
    /// Settles that spent their whole real-time grace with a job still counted busy (named by the
    /// harness's timeout messages, and inspected by tests): a wait the settle should recognise as
    /// one on the virtual clock shows up here deterministically, where a wall-clock bound on the
    /// advance would be a flake.
    /// </summary>
    internal int SettleBudgetLapses => Volatile.Read(ref _settleBudgetLapses);

    private int _settleBudgetLapses;

    /// <summary>The last failure the harness itself reported to the test: most likely what a failing test fails with.</summary>
    internal Exception? LastFailure { get; private set; }

    /// <summary>
    /// The exception of a harness wait that gave up: what it waited for, then a cause the harness can
    /// see (<see cref="DescribeHeldWorkers"/>), then the general <paramref name="advice"/>.
    /// </summary>
    internal TimeoutException TimedOut(string whatHappened, string advice)
    {
        var timedOut = new TimeoutException($"{whatHappened}{DescribeHeldWorkers()} {advice}{Diagnose()}");
        LastFailure = timedOut;
        return timedOut;
    }

    /// <summary>
    /// Says so when jobs cannot start or go on because every worker is taken, and by what. Moving the clock, the
    /// usual advice, ends a retry backoff, but takes a parked run only towards its timeout.
    /// </summary>
    private string DescribeHeldWorkers()
    {
        if (TryResolve<InMemoryWorkerTransport>() is not { } transport || transport.Slots.Room > 0)
            return "";

        var places = transport.CountPlaces();
        var blocked = transport.OutstandingJobs - transport.ExecutingJobs + places.Wanted;
        if (blocked <= 0)
            return "";

        const string set = $"options.{nameof(AsyncResponseTestHarnessOptions.Transport)} = transport => transport.";
        var description = $" {blocked} job(s) cannot start or go on, because every worker is taken ({nameof(InMemoryWorkerTransportOptions.WorkerCount)} = {transport.Options.WorkerCount}).";
        if (places.Paused > 0)
            description += $" {places.Paused} of them only wait(s) for the clock, in a retry backoff or in the trigger of a step: advance it.";

        // Only past that limit does a parked run keep a worker, and for a second at the longest unless the limit is zero.
        return places.KeptByWaits > 0
            ? $"{description} As many runs wait as may without a worker ({nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs)} = {transport.Options.MaxWaitingJobs}), and the next one keeps its own: {_quiesce.DescribeParked()}. " +
                $"Let one go on first, {(transport.Options.MaxWaitingJobs > 0 ? "advance the clock by a second, " : "")}or raise the limit with {set}{nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs)} = …."
            : $"{description} Let a running job go on, or start more workers with {set}{nameof(InMemoryWorkerTransportOptions.WorkerCount)} = ….";
    }

    /// <summary>Whether a delivery is polling for another execution's lease (see <see cref="DurableFlowExecutor.LeaseContentionWaits"/>).</summary>
    internal bool LeaseContended => FlowExecutorInternal is { LeaseContentionWaits: > 0 };

    /// <summary>
    /// Whether a response to <paramref name="correlationId"/> still reaches a waiter of this incarnation.
    /// A wait ends in the channel; the execution that waited says so only when a thread comes round to
    /// it, and what the harness has recorded of the wait looks live until then. <c>true</c> when it
    /// cannot be told: a test may put a subscriber of its own in front of the in-memory channel.
    /// </summary>
    internal bool HasLiveWaiter(string correlationId)
    {
        if (TryResolve<InMemoryAsyncResponseChannel>() is not { } channel
            || !ReferenceEquals(TryResolve<IRecoverableAsyncResponseSubscriber>(), channel))
        {
            return true;
        }

        // This channel only counts what it holds, so the task is always a completed one.
        return channel.CountActiveSubscribersAsync(correlationId).AsTask().GetAwaiter().GetResult() > 0;
    }

    /// <summary>
    /// What else may explain a harness wait that timed out, for the end of its message: neither the
    /// clock having moved under running code nor a dead background service shows in the wait itself.
    /// Empty when there is nothing to report.
    /// </summary>
    private string Diagnose()
    {
        var lapses = SettleBudgetLapses;
        var diagnosis = lapses == 0
            ? ""
            : $" The harness gave up {lapses} time(s) waiting for a job or a schedule to come to rest ({SettleGrace.TotalMilliseconds:0} ms of real time each) " +
              "before it moved the virtual clock: if a job was still running code, a timer or deadline it set afterwards is later than the test expects, " +
              "and a schedule skips the occurrences the clock has passed.";
        foreach (var fault in _backgroundFaults.Concat(FaultedBackgroundServices()))
            diagnosis += " " + Describe(fault);

        return diagnosis;
    }

    private void BuildProvider()
    {
        var services = new ServiceCollection();

        // The engine clock, the shared durable state, and the harness observers go in FIRST so the
        // TryAdd registrations inside AddAsyncResponse()/With*() adopt them.
        services.AddSingleton<TimeProvider>(Clock);
        services.AddSingleton(_recoveryStore);
        services.AddSingleton(_flowStore);

        // Per incarnation, the harness's own probes are registered through a view stamped with
        // this incarnation: an execution the restart abandoned keeps its executor (and so the view
        // it resolved), and its late events — a zombie's failed attempt — must not rewrite what
        // the new incarnation recorded for the same flow.
        foreach (var observer in _observers)
            services.AddSingleton(observer is FlowProbe probe ? probe.ForCurrentIncarnation() : observer);

        // The watchdog's random jitter keeps replicas from scanning in step. Here there is one process,
        // and a test should meet the same timers in every run. A jitter the test sets itself stays.
        services.PostConfigure<AsyncResponseOptions>(static options => options.Watchdog.IntervalJitter ??= TimeSpan.Zero);

        _options.ConfigureServices?.Invoke(services);

        // What follows goes ahead of AddAsyncResponse and WithInMemoryTransport, whose TryAdds then leave it in place.
        if (_options.DropAmbientContext)
        {
            services.TryAddSingleton<IWorkerTransport>(static provider => new ContextFreeTransport(
                provider.GetRequiredService<InMemoryWorkerTransport>()));
            services.TryAddSingleton(static provider => ActivatorUtilities.CreateInstance<WorkerJobExecutor>(
                provider,
                new PropagatedJobScopes(
                    provider.GetRequiredService<IServiceScopeFactory>(),
                    provider.GetRequiredService<AsyncResponseContextPropagation>())));
        }

        services.TryAddSingleton<IAsyncResponseIngress>(provider => new DrivingIngress(this, AsyncResponseIngress.Create(provider)));

        var builder = services.AddAsyncResponse()
            .WithInMemoryChannel(channel =>
            {
                _options.Channel?.Invoke(channel);
            })
            .WithInMemoryTransport(transport =>
            {
                _options.Transport?.Invoke(transport);
            })
            .WithInMemoryDurableFlows(flows =>
            {
                _options.DurableFlows?.Invoke(flows);
            });

        _options.ConfigureAsyncResponse?.Invoke(builder);

        // Behind every other observer, a test's own included: a step counts as parked once this view
        // hears of it, so an observer notified after it would run in a job that already reads as idle.
        services.AddSingleton(_quiesce.ForCurrentGeneration());

        // Both checks run after EVERY user hook — ConfigureAsyncResponse included, whose builder
        // exposes the same service collection: run before it, they would miss a clock or a logging
        // registration made there.
        //
        // The engine resolves the LAST TimeProvider registration, so a clock registered by the
        // test would silently displace the virtual one: no engine timer ever arms, AdvanceAsync
        // advances a clock nothing reads, and every wait dies as an unexplained RealTimeGuard
        // timeout. Fail construction instead, naming the fix.
        var lastClock = services.LastOrDefault(d => !d.IsKeyedService && d.ServiceType == typeof(TimeProvider));
        if (lastClock is null || !ReferenceEquals(lastClock.ImplementationInstance, Clock))
        {
            throw new InvalidOperationException(
                $"{nameof(AsyncResponseTestHarness)} drives the whole engine on its own virtual clock; a TimeProvider " +
                "registered via ConfigureServices or ConfigureAsyncResponse would displace it and no timer, timeout, lease, " +
                "or backoff would ever elapse. Use harness.Clock / AdvanceAsync instead of registering your own TimeProvider.");
        }

        // After every user hook, as a post-configuration, so a DurableFlowOptions configured by any
        // of them is judged: the same fit-or-refuse rule the provider stores apply between their
        // MaxStateBytes and the ledger-growth warning.
        if (_options.MaxStateBytes is { } maxStateBytes)
            services.PostConfigure<DurableFlowOptions>(flows => FitLedgerWarningUnderCap(flows, maxStateBytes));

        // Fallback only, and only AFTER the user's registrations: AddLogging registers ILogger<>
        // with TryAdd semantics, so a non-Try registration made before them would silently pin
        // NullLogger and swallow the very diagnostics the harness's failure messages tell users
        // to check.
        services.TryAddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    /// <summary>
    /// The provider stores' rule between <c>MaxStateBytes</c> and
    /// <see cref="DurableFlowOptions.LedgerSizeWarningBytes"/>: a warning at or above the cap can
    /// never fire before the cap refuses a checkpoint, so a default one is lowered to three
    /// quarters of the cap and one the test set is refused.
    /// </summary>
    private static void FitLedgerWarningUnderCap(DurableFlowOptions flows, long cap)
    {
        if (flows.LedgerSizeWarningBytes is not { } warning || warning < cap)
            return;

        if (!flows.LedgerSizeWarningBytesConfigured)
        {
            flows.SetLedgerSizeWarningBytesDefault(cap - cap / 4);
            return;
        }

        throw new InvalidOperationException(
            $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.LedgerSizeWarningBytes)} ({warning}) must be below " +
            $"{nameof(AsyncResponseTestHarnessOptions)}.{nameof(AsyncResponseTestHarnessOptions.MaxStateBytes)} ({cap}): the ledger-growth " +
            "warning could never fire before the cap refuses a checkpoint. Lower LedgerSizeWarningBytes, leave it unset (its default is " +
            "fitted under the cap), or set it to null to disable the warning.");
    }

    private async Task StartHostedServicesAsync()
    {
        await (_options.DropAmbientContext ? WithoutAmbientContext(StartEachServiceAsync) : StartEachServiceAsync()).ConfigureAwait(false);
        _schedulesGivenUp = 0;

        // The test may move the clock as soon as this returns. No failure when the guard runs out: it can be
        // short on purpose, and what holds a schedule up can be the test itself. AdvanceAsync then waits
        // once more, and says so if it gives up.
        var started = TimeProvider.System.GetTimestamp();
        while (SchedulesRunning > 0 && !RealTimeGuardLapsed(started))
            await Task.Delay(TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
    }

    /// <summary>
    /// How many schedules (<c>WithScheduledFlow</c>) are running code: starting an occurrence, or not yet
    /// come round to after the start because their thread is late. If the clock moved on now, they would find
    /// several occurrences due and, as after an outage, start the latest one only. A schedule that waits for
    /// the clock holds a timer, be it until its next occurrence or until it repeats a publish that failed.
    /// </summary>
    internal int SchedulesRunning => _started.OfType<ScheduledFlowService>()
        .Where(static scheduler => scheduler.ExecuteTask is { IsCompleted: false })
        .Sum(scheduler => scheduler.RunningLoops < 0 ? 1 : Math.Max(0, scheduler.RunningLoops - Clock.CountTimersOf(scheduler)));

    /// <summary>
    /// Whether the clock has to wait for a schedule: more of them are running than a settle has given up on.
    /// A start gets the grace once. It can wait for something without a timer and without an end, such as room
    /// in a queue whose workers are all taken by parked runs, and cost it at every step of the clock from then on.
    /// </summary>
    private bool MustWaitForASchedule()
    {
        var running = SchedulesRunning;

        // Fewer than that: one sleeps again, or has ended. Its next start is waited for like any other.
        _schedulesGivenUp = Math.Min(_schedulesGivenUp, running);
        return running > _schedulesGivenUp;
    }

    private int _schedulesGivenUp;

    private async Task StartEachServiceAsync()
    {
        // The Generic Host's order: every service is constructed, the options registered with
        // ValidateOnStart are judged, and only then does anything start — between the callbacks of
        // the services that asked for them.
        var hosted = _provider.GetServices<IHostedService>().ToArray();
        _provider.GetService<IStartupValidator>()?.Validate();
        Transport.WatchPlaces();
        var allStarted = new CancellationTokenSource();
        Transport.StartSignal = allStarted.Token;
        var started = new List<IHostedService>(hosted.Length);
        try
        {
            foreach (var service in hosted.OfType<IHostedLifecycleService>())
                await BoundedAsync(service.StartingAsync(CancellationToken.None), service).ConfigureAwait(false);

            foreach (var service in hosted)
            {
                // The timers of a scheduler are told apart: see SchedulesRunning.
                await BoundedAsync(
                    service is ScheduledFlowService
                        ? VirtualTimeProvider.StartAttributed(service, () => service.StartAsync(CancellationToken.None))
                        : service.StartAsync(CancellationToken.None),
                    service).ConfigureAwait(false);
                started.Add(service);
            }

            foreach (var service in hosted.OfType<IHostedLifecycleService>())
                await BoundedAsync(service.StartedAsync(CancellationToken.None), service).ConfigureAwait(false);

            // What a host's ApplicationStarted says: from here on the workers take jobs.
            allStarted.Cancel();
        }
        finally
        {
            // Every service that did start, also when a later one throws: recorded only after the
            // loop, a failed start would leave the earlier services running with nothing to stop
            // them.
            _started = [.. started];
        }
    }

    /// <summary>
    /// Waits for a service to start. One that waits there for the result of a worker job would never do so, because no
    /// job runs before all services have started, and the test would hang. The limit is for that case only.
    /// </summary>
    private async Task BoundedAsync(Task starting, IHostedService service)
    {
        var since = TimeProvider.System.GetTimestamp();
        while (!starting.IsCompleted)
        {
            if (RealTimeGuardLapsed(since) && Transport is { WorkersHaveStarted: false, OutstandingJobs: > 0 and var jobs })
            {
                throw TimedOut(
                    $"Hosted service '{service.GetType()}' was still starting after {_options.RealTimeGuard} of real time, with {jobs} worker job(s) queued.",
                    "Worker jobs run once every hosted service has started, in the harness as in a host. If the service waits for the result of a job, set " +
                    $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.TakeJobsBeforeHostStarted)}, and register it behind the library, through " +
                    $"options.{nameof(AsyncResponseTestHarnessOptions.ConfigureAsyncResponse)}. If it only takes its time, raise options.{nameof(AsyncResponseTestHarnessOptions.RealTimeGuard)}.");
            }

            await Task.WhenAny(starting, Task.Delay(TimeSpan.FromMilliseconds(1))).ConfigureAwait(false);
        }

        await starting.ConfigureAwait(false);
    }

    /// <summary>
    /// Starts <paramref name="operation"/> with none of the caller's <see cref="AsyncLocal{T}"/> state
    /// (<see cref="AsyncResponseTestHarnessOptions.DropAmbientContext"/>), and hands none on to what it
    /// starts in turn.
    /// </summary>
    private static Task WithoutAmbientContext(Func<Task> operation)
    {
        // The transport keeps this one there itself: a publish from inside a job never waits for room, and
        // one from a predicate stops waiting once a worker waits for that predicate.
        var marker = InMemoryWorkerTransport.InJobScope.Marker;
        Task task = null!;
        ExecutionContext.Run(
            VirtualTimeProvider.EmptyContext,
            _ =>
            {
                InMemoryWorkerTransport.InJobScope.Marker = marker;
                task = operation();
            },
            null);
        return task;
    }

    /// <summary>
    /// The in-memory transport without its publishers' ambient state
    /// (<see cref="AsyncResponseTestHarnessOptions.DropAmbientContext"/>). It captures the context a
    /// publish is made under and runs the job in it, so that is where the state is dropped.
    /// </summary>
    private sealed class ContextFreeTransport(InMemoryWorkerTransport _inner) : IDelayedWorkerTransport
    {
        public TimeSpan MaxPublishDelay => _inner.MaxPublishDelay;

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
            => WithoutAmbientContext(() => _inner.PublishAsync(job, cancellationToken));

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => WithoutAmbientContext(() => _inner.PublishAsync(job, delay, cancellationToken));
    }

    /// <summary>
    /// The service scopes of a job executor that restores what the job's envelope carries, for as long as
    /// the job runs. The ingress does that for a job from a broker, by the same rule: it asks the callback
    /// authorizer first, or the job's own context would answer it. The in-memory transport has no need to, as
    /// long as it runs the job in its publisher's context (see <see cref="ContextFreeTransport"/>).
    /// </summary>
    private sealed class PropagatedJobScopes(IServiceScopeFactory _inner, AsyncResponseContextPropagation _propagation) : IServiceScopeFactory
    {
        // Called by the frame that then awaits the job, so what is restored here flows into it.
        public IServiceScope CreateScope()
        {
            var scope = _inner.CreateAsyncScope();
            try
            {
                if (WorkerJobScope.Current is not { } job)
                    return new JobScope(scope, _propagation.Restore(null));

                ReflectionExtensions.ThrowIfNotAuthorized(
                    scope.ServiceProvider.GetService<IAsyncResponseCallbackAuthorizer>(),
                    job.Call.ServiceInterfaceFullName,
                    job.Call.MethodName);
                return new JobScope(scope, _propagation.RestoreFor(job));
            }
            catch
            {
                scope.Dispose();
                throw;
            }
        }

        private sealed class JobScope(AsyncServiceScope _inner, IDisposable _restored) : IServiceScope, IAsyncDisposable
        {
            public IServiceProvider ServiceProvider => _inner.ServiceProvider;

            public void Dispose()
            {
                _inner.Dispose();
                _restored.Dispose();
            }

            public async ValueTask DisposeAsync()
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
                _restored.Dispose();
            }
        }
    }

    private async Task StopHostedServicesAsync()
    {
        // Nothing started, nothing to stop or watch — also after a failed rebuild, whose provider
        // is the disposed one of the incarnation before it.
        if (_started.Length == 0)
            return;

        // Before anything is asked to stop: a background service that ends cancelled after that has
        // merely stopped. Kept for the disposal — a restart replaces the service, not the failure.
        _backgroundFaults = [.. _backgroundFaults, .. FaultedBackgroundServices()];

        // Bounded by the real-time guard: a graceful stop can legitimately hang when a drained job
        // is parked on virtual time; the restart then proceeds like a hard crash and the lease
        // machinery reconciles the leftover execution.
        using var guard = new CancellationTokenSource(_options.RealTimeGuard);
        using var guardBehindTheWorkers = new CancellationTokenSource();
        var deadline = guard.Token;
        var leftParked = false;
        List<Exception>? failures = null;
        await StopEachAsync(static (service, token) => (service as IHostedLifecycleService)?.StoppingAsync(token)).ConfigureAwait(false);
        await StopEachAsync((service, token) => service is InMemoryWorkerHost ? StopWorkerHostAsync(service, token) : service.StopAsync(token)).ConfigureAwait(false);
        await StopEachAsync(static (service, token) => (service as IHostedLifecycleService)?.StoppedAsync(token)).ConfigureAwait(false);

        // A service that stopped behind the worker host may have answered one of the parked flows,
        // which then runs on in this incarnation. It gets to finish, like any job of the drain.
        if (leftParked)
        {
            try
            {
                await AtRestAsync(onlyIfParked: false, deadline).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Out of time, as below.
            }
        }

        _stopped = _started;
        _started = [];
        if (failures is [var single])
            ExceptionDispatchInfo.Throw(single);
        if (failures is not null)
            throw new AggregateException("More than one hosted service failed to stop.", failures);

        // An engine-owned park — an awaited step, an in-process timer on the virtual clock — ends only
        // when the test replies or moves the clock, and neither can happen while the test is awaiting
        // this stop. Waiting it out would therefore always burn the WHOLE guard (10 s by default),
        // once per restart and again per disposal, in a kit whose point is that nothing sleeps for
        // real. The moment a park is all that is left, end the wait: a lapsed guard leads to the same
        // end — the leases are broken right after and the new incarnation takes the execution over,
        // exactly as after a real crash. Only this host waits for the parks. Any other job that does
        // not end does use the guard up, so the services behind this host, the test's own, have one to
        // themselves.
        async Task StopWorkerHostAsync(IHostedService workerHost, CancellationToken token)
        {
            Transport.StopIsSimulated = true;
            using var cutoff = CancellationTokenSource.CreateLinkedTokenSource(token);
            using var stopWatching = new CancellationTokenSource();
            var watcher = AbandonOnceOnlyParkedAsync(cutoff, stopWatching.Token);
            try
            {
                await workerHost.StopAsync(cutoff.Token).ConfigureAwait(false);
            }
            finally
            {
                await stopWatching.CancelAsync().ConfigureAwait(false);
                leftParked = await watcher.ConfigureAwait(false);
                guardBehindTheWorkers.CancelAfter(_options.RealTimeGuard);
                deadline = guardBehindTheWorkers.Token;
            }
        }

        async Task StopEachAsync(Func<IHostedService, CancellationToken, Task?> stop)
        {
            foreach (var service in Enumerable.Reverse(_started))
            {
                try
                {
                    await (stop(service, deadline) ?? Task.CompletedTask).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Hard-crash semantics for whatever did not stop in time.
                }
                catch (Exception ex)
                {
                    // Every service still gets its stop: one whose StopAsync throws must not leave
                    // the services after it running. Reported once all of them have stopped.
                    (failures ??= []).Add(ex);
                }
            }
        }
    }

    /// <summary>
    /// The current incarnation's background services whose <c>ExecuteAsync</c> has ended in an
    /// exception — a cancellation nobody requested included, as for a real host. Such a host watches
    /// that task and stops; unread here, the failure would pass every test.
    /// </summary>
    private IEnumerable<(Type Service, Exception Error)> FaultedBackgroundServices()
    {
        foreach (var service in _started)
        {
            if (service is BackgroundService { ExecuteTask: { IsCompleted: true, IsCompletedSuccessfully: false } execution })
                yield return (service.GetType(), execution.Exception?.GetBaseException() ?? new TaskCanceledException(execution));
        }
    }

    private static string Describe((Type Service, Exception Error) fault)
        => $"Background service '{fault.Service}' has ended with {fault.Error.GetType().Name}, which by default stops a real host: " +
            $"{AsyncResponseDiagnostics.SafeDescription(fault.Error, "no message")}";

    /// <summary>
    /// Cancels <paramref name="cutoff"/> as soon as every execution still running is waiting on the
    /// virtual clock or a reply — an engine-owned park, a crashed attempt asleep in a redelivery
    /// backoff the drain took, or a delivery polling for another execution's lease — and no queued
    /// job can still get a worker. Deliberately does nothing while NOTHING is waiting that way: a
    /// stop that can still make progress is left to finish cleanly, and the real-time guard stays
    /// the backstop for user code that is genuinely stuck. A backoff taken BEFORE the stop is no
    /// such wait: it is bound to the worker host's stopping token, so the host's own stop ends it —
    /// a restart's stop then drops its job (crash semantics), a disposal's retries a bounded one
    /// during the drain (and a failure there IS such a wait). This check starts with the host's
    /// stop, so counting that backoff would cut the stop short at once.
    /// </summary>
    /// <returns>Whether the stop was cut short; <c>false</c> when it finished on its own.</returns>
    private async Task<bool> AbandonOnceOnlyParkedAsync(CancellationTokenSource cutoff, CancellationToken stopWatching)
    {
        try
        {
            await AtRestAsync(onlyIfParked: true, stopWatching).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return false;
        }

        await cutoff.CancelAsync().ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Completes once no execution runs user code and no queued job can still get a worker — with
    /// <paramref name="onlyIfParked"/>, only while something is parked as well.
    /// </summary>
    private async Task AtRestAsync(bool onlyIfParked, CancellationToken cancellationToken)
    {
        var transport = Transport;
        var executor = FlowExecutorInternal;
        var looks = 0;
        while (true)
        {
            // Twice in a row, like the settle: a job between two of its waits can look idle for a
            // moment. Cut short on that, the stop would leave it running, and the restart would
            // refuse.
            var waiting = _quiesce.ParkedCount + transport.DrainBackingOffJobs + (executor?.LeaseContentionWaits ?? 0);
            looks = (waiting > 0 || !onlyIfParked) && !QueuedCanRun(transport) && UserCodeRunning(transport, executor) <= 0 ? looks + 1 : 0;
            if (looks == 2)
                return;

            // The SYSTEM clock: the harness's virtual one is not moving while a test awaits
            // this stop, which is the whole reason the park cannot end by itself.
            await Task.Delay(ParkedStopPollInterval, TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>How often the stop checks whether a park is all that is left.</summary>
    private static readonly TimeSpan ParkedStopPollInterval = TimeSpan.FromMilliseconds(5);

    /// <summary>
    /// Whether a job still queued can get a worker. Queued jobs never started and run no user code, but they
    /// make progress on their own, unless every worker is held by a job that waits for the clock or a reply.
    /// Then they wait for the same. A run that has just parked does not count as holding one: it is about to
    /// give it away.
    /// </summary>
    private static bool QueuedCanRun(InMemoryWorkerTransport transport)
        => transport.OutstandingJobs > transport.ExecutingJobs
            && transport.CountPlaces().HeldByWaits < transport.Options.WorkerCount;

    /// <summary>
    /// Runs whose wait is over and that cannot go on, because every worker is held until the clock moves: by a job
    /// in its retry backoff, or by a timer inside the trigger of a step. (One that is kept by a mere wait is given
    /// to them at once.)
    /// </summary>
    private static int HeldUp(InMemoryWorkerTransport transport)
    {
        var places = transport.CountPlaces();
        return places.Paused >= transport.Options.WorkerCount ? places.Wanted : 0;
    }

    /// <summary>
    /// Executions of <paramref name="transport"/>'s incarnation still running user code: jobs a
    /// worker has taken (queued ones never started) plus inline direct runs, minus the ones waiting
    /// on the virtual clock or a reply — engine-owned parks, crashed attempts asleep in a
    /// redelivery backoff the drain took, deliveries asleep in <paramref name="executor"/>'s
    /// lease-contention poll (which only a moving clock or the holder's release ends: counted as
    /// user code, one duplicate wake-up racing a restart would burn the whole guard and then get it
    /// refused), and runs that wait for a worker held by one of those. A backoff taken before the
    /// stop counts as running: the worker host's stop ends it and the job then retries or leaves
    /// (see <see cref="AbandonOnceOnlyParkedAsync"/>).
    /// </summary>
    private int UserCodeRunning(InMemoryWorkerTransport transport, DurableFlowExecutor? executor)
        => transport.ExecutingJobs - transport.DrainBackingOffJobs - (executor?.LeaseContentionWaits ?? 0) - HeldUp(transport)
            + _quiesce.DirectRunsInFlight - _quiesce.ParkedCount;

    /// <summary>Stops the engine and disposes the current incarnation's services.</summary>
    /// <exception cref="InvalidOperationException">
    /// A background service of this or an earlier incarnation ended in an exception while the harness
    /// was running it — by default that stops a real host. Thrown once everything is torn down.
    /// </exception>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;
        try
        {
            await StopHostedServicesAsync().ConfigureAwait(false);
        }
        finally
        {
            // Also when a service failed to stop: the rest of the incarnation still goes away.
            await _provider.DisposeAsync().ConfigureAwait(false);
        }

        if (_backgroundFaults is [var first, ..])
            throw new InvalidOperationException(string.Join(" ", _backgroundFaults.Select(Describe)), first.Error);
    }

    /// <summary>
    /// Gives worker jobs that are still RUNNING code a real chance to reach their next wait before
    /// the clock moves. Moved under such a job, the clock anchors the timers and deadlines it sets
    /// next beyond the advance target, and fires the timeouts it armed around work still in progress.
    /// <para>
    /// Settled means that nothing is running (<see cref="AnythingRunning"/>), seen twice in a row a
    /// millisecond apart: a job between two of its waits — its backoff has elapsed, its next attempt
    /// has not begun — can look idle for a moment.
    /// </para>
    /// <para>
    /// A virtual timer a job arms is deliberately no sign that it now waits. It is as often a timeout
    /// around work the job is about to do: an awaited step, or any wait made through the builder, arms
    /// its response timeout first and runs the trigger after. So a wait the harness has no count of —
    /// user code waiting on the injected clock, a worker job awaiting a response through the builder —
    /// looks like running code and costs the whole <see cref="SettleGrace"/> at every step of the clock.
    /// A fake that sleeps on the SYSTEM clock longer than the grace is the documented harness
    /// anti-pattern (use the injected TimeProvider): the clock then moves while it sleeps.
    /// </para>
    /// <para>
    /// What <paramref name="busy"/> stands for is the test's own word, so there is no such grace: the clock
    /// waits for as long as it says so, and the advance fails when that is for the whole real-time guard.
    /// </para>
    /// </summary>
    private async Task SettleAsync(Func<bool>? busy)
    {
        var transport = Transport;
        var executor = FlowExecutorInternal;

        // Three rounds whatever the counters say: just-released continuations (a fired timer's write,
        // worker dispatch) have to reach them first.
        var idleLooks = 0;
        for (var round = 0; round < 3; round++)
        {
            await Task.Yield();
            await Task.Delay(TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
            idleLooks = busy?.Invoke() is true || AnythingRunning(transport, executor) ? 0 : idleLooks + 1;
        }

        var asked = TimeProvider.System.GetTimestamp();
        var started = asked;
        while (idleLooks < 2)
        {
            if (busy?.Invoke() is true)
            {
                if (RealTimeGuardLapsed(asked))
                {
                    throw TimedOut(
                        $"The clock has stood at {Clock.GetUtcNow():O} for {_options.RealTimeGuard} of real time, because the callback of {nameof(AdvanceAsync)} still says that the code under test is busy.",
                        "Check what it looks at, and whether that code waits for a timer that is due later: such a wait is not busy.");
                }

                // The grace is for the jobs, once this is over.
                started = TimeProvider.System.GetTimestamp();
            }
            else if (TimeProvider.System.GetElapsedTime(started) >= SettleGrace)
            {
                // The grace ran out with a job still counted busy (see SettleBudgetLapses).
                Interlocked.Increment(ref _settleBudgetLapses);
                _schedulesGivenUp = SchedulesRunning;
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
            idleLooks = busy?.Invoke() is true || AnythingRunning(transport, executor) ? 0 : idleLooks + 1;
        }
    }

    /// <summary>
    /// Real time a settle gives a job that is still running code: generous relative to scheduling
    /// noise, and to what a fake with a little real latency takes. A test that counts
    /// <see cref="SettleBudgetLapses"/> gives more, or a machine that stalls that long adds one.
    /// </summary>
    internal TimeSpan SettleGrace { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Whether any execution or schedule is running code, or a queued job can still get a worker. Not
    /// running is what waits on something only the test can end, each counted by the engine itself once
    /// the wait exists: an engine-owned park (an awaited reply, an in-process flow timer), a retry
    /// backoff, a poll for another execution's lease, and what waits for a worker that one of these holds.
    /// </summary>
    private bool AnythingRunning(InMemoryWorkerTransport transport, DurableFlowExecutor? executor)
        => QueuedCanRun(transport)
            || MustWaitForASchedule()
            || transport.ExecutingJobs - transport.BackingOffJobs - (executor?.LeaseContentionWaits ?? 0) - HeldUp(transport)
                + _quiesce.DirectRunsInFlight > _quiesce.ParkedCount;

    /// <summary>
    /// Tracks flow executions parked on an engine-owned wait: their jobs have started but are idle by
    /// design, waiting on virtual time or a test-published reply. An awaited step counts from its
    /// Waiting event for as long as the channel holds its waiter (<see cref="HasLiveWaiter"/>), and at
    /// the latest until the engine reports the wait over
    /// (<see cref="IInProcessTimerParkObserver.OnAwaitedStepWaitEnded"/>) — not until its Completed
    /// event: an answered step still saves its checkpoint, and a failure flow code catches raises no
    /// event at all, so the entry would mask a genuinely busy job in SettleAsync's guard for the rest
    /// of the run. A timer counts only on the engine's own word that it waits in process
    /// (<see cref="IInProcessTimerParkObserver.OnTimerParkedInProcess"/>), given once its virtual timer
    /// exists; one that suspends, like every child-flow step, ends its job instead. Cleared on restart:
    /// the old incarnation's parked executions die with it.
    /// <para>
    /// One probe spans every incarnation, but each incarnation observes through its own view
    /// (<see cref="ForCurrentGeneration"/>) stamped with the generation it was built in, and a
    /// restart bumps the generation: an execution the restart abandoned keeps the view its
    /// executor resolved, so its late events — a zombie's failed attempt erasing every entry of
    /// its flow — are ignored instead of wiping the new incarnation's park of the same flow.
    /// </para>
    /// </summary>
    private sealed class QuiesceProbe(TimeProvider _clock, Func<string, bool> _hasLiveWaiter)
    {
        /// <summary>
        /// Parked steps, each with what its in-process wait ends on: the end of the hop for a timer, a
        /// reply to the correlation id for an awaited step.
        /// </summary>
        private readonly Dictionary<(string FlowId, string Step), (DateTime? EndsAt, string? CorrelationId)> _parked = [];

        private readonly object _gate = new();
        private int _directRunsInFlight;
        private int _generation;

        /// <summary>
        /// Runs parked right now — runs, not steps: an <c>Until</c> predicate may wait in a step of its
        /// own while the awaited step around it is parked, and both belong to the one job. A timer
        /// entry stops counting once the clock reaches its hop's end: the wait has fired and the job is
        /// running code again — completing the step, or handing the timer over to a fresh delivery,
        /// which ends the job without any observer event (a suspension notifies nothing), so the entry
        /// cannot be removed there. An awaited step stops counting once its waiter is gone: it has its
        /// answer, or its timeout, and only a thread to go on is missing.
        /// </summary>
        public int ParkedCount => Parked().Select(static step => step.FlowId).Distinct(StringComparer.Ordinal).Count();

        /// <summary>The steps parked right now, for a timeout message; empty when none is.</summary>
        public string DescribeParked()
            => string.Join(", ", Parked().Select(static step => $"flow '{step.FlowId}' waits in step '{step.Step}'"));

        private (string FlowId, string Step)[] Parked()
        {
            var now = _clock.GetUtcNow().UtcDateTime;
            KeyValuePair<(string FlowId, string Step), (DateTime? EndsAt, string? CorrelationId)>[] parked;
            lock (_gate)
                parked = [.. _parked];

            return [.. parked
                .Where(entry => entry.Value.EndsAt is { } end
                    ? end > now
                    : entry.Value.CorrelationId is not { } correlationId || _hasLiveWaiter(correlationId))
                .Select(static entry => entry.Key)];
        }

        /// <summary>
        /// Executor attempts running inline (<see cref="FlowExecutor"/>, <c>FlowRunHandle.ExecuteDirectAsync</c>),
        /// which are no jobs of the transport: SettleAsync counts them beside <c>Transport.ExecutingJobs</c>,
        /// since a step they park would otherwise make ParkedCount exceed the executing jobs and let
        /// the clock advance under a direct run still executing user code.
        /// </summary>
        public int DirectRunsInFlight
        {
            get { lock (_gate) return _directRunsInFlight; }
        }

        /// <summary>Counts a direct run in; returns the generation its finish must match.</summary>
        public int OnDirectRunStarted()
        {
            lock (_gate)
            {
                _directRunsInFlight++;
                return _generation;
            }
        }

        /// <summary>
        /// Counts a direct run out — unless a restart reset the count since it started: a direct
        /// run the restart abandoned (a parked one, which does not stop a restart) ends only after
        /// the reset. Decremented then, the count would be -1, and every later check would
        /// under-count one busy direct run until the next restart.
        /// </summary>
        public void OnDirectRunFinished(int generation)
        {
            lock (_gate)
            {
                if (generation == _generation)
                    _directRunsInFlight--;
            }
        }

        public void Reset()
        {
            lock (_gate)
            {
                _parked.Clear();
                _generation++;
                _directRunsInFlight = 0;
            }
        }

        /// <summary>The observer the incarnation being built registers: this probe, stamped with the current generation.</summary>
        public IDurableFlowExecutionObserver ForCurrentGeneration()
        {
            lock (_gate)
                return new GenerationView(this, _generation);
        }

        /// <summary>
        /// An awaited step parks in process, and its job goes on for as long. Nothing is counted for the other
        /// kinds: the engine decides whether a timer parks or suspends only after this event, and says
        /// so itself (<see cref="OnTimerParkedInProcess"/>); a child-flow step always suspends.
        /// </summary>
        private void OnStepWaiting(DurableFlowStepEvent step, int generation)
        {
            if (step.Kind != DurableFlowStepKind.Awaited)
                return;

            lock (_gate)
            {
                if (generation == _generation)
                    _parked[(step.FlowId, step.StepName)] = (EndsAt: null, step.CorrelationId);
            }
        }

        private void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc, int generation)
        {
            lock (_gate)
            {
                if (generation == _generation)
                    _parked[(flowId, stepName)] = (waitEndsAtUtc, CorrelationId: null);
            }
        }

        private void OnStepCompleted(DurableFlowStepEvent step, int generation)
            => RemoveStep(step.FlowId, step.StepName, generation);

        /// <summary>The step's wait is over: its execution is running code again.</summary>
        private void RemoveStep(string flowId, string stepName, int generation)
        {
            lock (_gate)
            {
                if (generation == _generation)
                    _parked.Remove((flowId, stepName));
            }
        }

        /// <summary>
        /// None of the run's waits is left: it finished, or an attempt failed and ended with its waits
        /// unresolved (the redelivery re-parks whatever still applies). Left in place, the stale entry
        /// would offset a genuinely busy job in SettleAsync's guard.
        /// </summary>
        private void RemoveRun(string flowId, int generation) => Remove(flowId, generation, timersOnly: false);

        /// <summary>
        /// A step is starting, and steps run one at a time: a timer still listed is one the flow cancelled
        /// and went on from, whose end nothing reports. An awaited step's end IS reported
        /// (<see cref="IInProcessTimerParkObserver.OnAwaitedStepWaitEnded"/>), so its entry stays: the step
        /// starting may be one its <c>Until</c> predicate runs while it goes on waiting.
        /// </summary>
        private void OnStepStarting(string flowId, int generation) => Remove(flowId, generation, timersOnly: true);

        private void Remove(string flowId, int generation, bool timersOnly)
        {
            lock (_gate)
            {
                if (generation != _generation)
                    return;

                foreach (var (step, wait) in _parked.ToArray())
                {
                    if (string.Equals(step.FlowId, flowId, StringComparison.Ordinal) && (!timersOnly || wait.EndsAt is not null))
                        _parked.Remove(step);
                }
            }
        }

        /// <summary>One incarnation's view of the probe (see <see cref="ForCurrentGeneration"/>).</summary>
        private sealed class GenerationView(QuiesceProbe probe, int generation) : IDurableFlowExecutionObserver, IInProcessTimerParkObserver
        {
            public void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
                => probe.OnTimerParkedInProcess(flowId, stepName, waitEndsAtUtc, generation);

            public void OnAwaitedStepWaitEnded(string flowId, string stepName)
                => probe.RemoveStep(flowId, stepName, generation);

            public ValueTask OnStepStartingAsync(DurableFlowStepEvent step)
            {
                probe.OnStepStarting(step.FlowId, generation);
                return default;
            }

            public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
            {
                probe.OnStepWaiting(step, generation);
                return default;
            }

            public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
            {
                probe.OnStepCompleted(step, generation);
                return default;
            }

            public ValueTask OnRunFinishedAsync(DurableFlowRunEvent run)
            {
                probe.RemoveRun(run.FlowId, generation);
                return default;
            }

            public ValueTask OnRunAttemptFailedAsync(DurableFlowRunEvent run)
            {
                probe.RemoveRun(run.FlowId, generation);
                return default;
            }
        }
    }
}
