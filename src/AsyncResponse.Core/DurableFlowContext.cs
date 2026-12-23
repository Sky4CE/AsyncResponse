using Microsoft.Extensions.Logging;
using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Transactions;

namespace AsyncResponse;

/// <summary>
/// Runtime <see cref="IDurableFlowContext"/> bound to one execution of one flow run. Owns the
/// checkpointed-flow mechanics so flow code doesn't have to: step guards, result memoization, the
/// pending-correlation-id breadcrumb, fresh-start vs re-attach, and the durable resume/failure
/// callbacks that point back at the flow executor.
/// <para>
/// Steps run one at a time (see <see cref="EnterStep"/>), but ledger writes can overlap: an
/// <c>until</c> predicate reports progress on the channel's dispatch path as soon as its waiter
/// exists, which for a re-attaching step is before the step has re-read and re-saved the ledger, and
/// parallel work inside one step body may report progress and set values. Every write takes the
/// lease's gate and applies its changes to the ledger while it holds it (see
/// <see cref="SaveAsync"/>). The ledger's dictionaries are read without the gate as well, so they are
/// replaced, never changed in place.
/// </para>
/// </summary>
internal sealed class DurableFlowContext : IDurableFlowContext
{
    private readonly FlowState _state;
    private readonly IFlowStateStore _store;
    private readonly IAsyncResponseBuilder _builder;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly DurableFlowOptions _options;
    private readonly IAsyncResponseSubscriber _subscriber;
    private readonly IRecoverableAsyncResponseSubscriber? _recoverableSubscriber;
    private readonly ILogger _logger;
    private readonly FlowExecutionLease _lease;
    private readonly TimeProvider _timeProvider;
    private readonly IDurableFlowExecutionObserver[] _observers;
    private readonly IWorkerTransport? _workerTransport;
    private readonly TimeSpan? _channelDefaultWaitTimeout;
    private readonly CancellationToken _hostStopping;
    private readonly CancellationToken _handOverDue;
    private readonly ConcurrentDictionary<string, bool>? _leftAtStop;
    private readonly DateTime? _deliveryStartedUtc;
    private readonly Func<IRecoveryStateStore?>? _recoveryStates;
    // What the committed park of this execution says; null while there is none.
    private string? _suspended;

    // A failure of the engine's own work that left a step undecided: a park that did not commit (see
    // ParkAsync) or was refused (see ThrowIfInTrigger), or a call the engine makes on its own account (see
    // AsEngineAsync). Sticky like _suspended: flow code that swallowed the first throw gets it again from
    // every later context call, and from the executor's flush when the body returns normally.
    private ExceptionDispatchInfo? _engineFailure;

    // Set once this execution has ended the run itself, without its lease (see HeldOutcome.Unstorable).
    private DurableFlowFailedException? _endedRun;

    // The host-stop interruption of an in-process wait that was handed back rather than handed
    // over (see Interrupt). Sticky for the same reason as _engineFailure.
    private ExceptionDispatchInfo? _interrupted;

    // Whether the run is over, once this execution has found out by a look at the ledger (see
    // LookAtLedgerAsync, IsRunOverAsync); null until then. No execution re-attaches to a step of a run
    // that is over, so no recovery registration is left behind for one (see EndWaitAsync).
    private bool? _runOver;

    // The steps that RETURNED in this execution (memoized or freshly completed), each with the call
    // that returned it; see GetStep and ForgetStepsInside. Its own lock: a nested call nobody awaited
    // can end beside the one after it.
    private readonly Dictionary<string, StepToken> _returnedSteps = new(StringComparer.Ordinal);

    // The innermost step call of this context in flight (null when none); see EnterStep.
    private StepToken? _innermostStep;

    // The step call executing on the current async flow. Tells a step called from INSIDE the
    // innermost running step's body (nested: sequential, supported) from a sibling started next to
    // a running step (Task.WhenAll: concurrent, not supported) — the sibling starts from its
    // parent's execution context, which carries the PARENT's token, not the running call's. Bare
    // tokens rather than the context: execution-context snapshots outlive the execution (the
    // in-memory transport keeps one with every delayed wake-up), and must not pin the ledger.
    private static readonly AsyncLocal<StepToken?> ActiveStepOwner = new();

    // When this execution last wrote the ledger, for ProgressPersistenceInterval. Measured on the
    // monotonic clock: after a backward wall-clock step (an NTP correction) "now minus the last
    // write" stays under the interval for the size of the step, and no report was stored meanwhile.
    private const long NeverPersisted = long.MinValue;
    private long _lastPersistence = NeverPersisted;

    // The newest progress report no write has stored yet. The next write takes it along, whoever
    // makes it (see SaveAsync).
    private string? _pendingProgress;

    // The next ledger size (in bytes, as FlowStateSize reports it) that logs the growth warning;
    // long.MaxValue when the warning is disabled. Doubles after every warning so a long run logs
    // O(log n) times.
    private long _nextLedgerSizeWarning;

    /// <summary>
    /// The deepest child-flow nesting a long park supports (see
    /// <see cref="ExtendAncestorLedgersAsync"/>): every ancestor up to the root is refreshed, and a
    /// chain longer than this fails the run terminally instead of being silently truncated — the
    /// previous 16-level cap stopped walking with the root unrefreshed, so a leaf nested 17 deep
    /// parked "successfully" while its root expired underneath it. Cycles are detected separately
    /// (a visited set), so this bounds only the cost of a legitimately absurd nesting.
    /// </summary>
    internal const int MaxAncestorLedgerDepth = 256;

    /// <summary>
    /// How far into an awaited step's wait it first looks at the persisted ledger (see
    /// <see cref="WaitForResponseAsync"/>). The gap doubles after every look, up to
    /// <see cref="MaxLedgerLookGap"/>: a look reads the whole ledger, and a step that waits for days
    /// should cost about a hundred reads a day, not thousands.
    /// </summary>
    internal static readonly TimeSpan FirstLedgerLook = TimeSpan.FromMinutes(1);

    /// <summary>The longest gap between two looks, so about the longest a recovered response stays unnoticed.</summary>
    internal static readonly TimeSpan MaxLedgerLookGap = TimeSpan.FromMinutes(15);

    /// <summary>Creates the context for one execution of the given run.</summary>
    public DurableFlowContext(
        FlowState state,
        IFlowStateStore store,
        IAsyncResponseBuilder builder,
        AsyncResponseContextPropagation propagation,
        DurableFlowOptions options,
        IAsyncResponseSubscriber subscriber,
        IRecoverableAsyncResponseSubscriber? recoverableSubscriber,
        ILogger logger,
        FlowExecutionLease lease,
        TimeProvider? timeProvider = null,
        IDurableFlowExecutionObserver[]? observers = null,
        IWorkerTransport? workerTransport = null,
        TimeSpan? channelDefaultWaitTimeout = null,
        CancellationToken hostStopping = default,
        DateTime? deliveryStartedUtc = null,
        Func<IRecoveryStateStore?>? recoveryStates = null,
        CancellationToken? handOverDue = null,
        ConcurrentDictionary<string, bool>? leftAtStop = null)
    {
        _handOverDue = handOverDue ?? hostStopping;
        _leftAtStop = leftAtStop;
        _state = state;
        _store = store;
        _builder = builder;
        _propagation = propagation;
        _options = options;
        _nextLedgerSizeWarning = InitialLedgerWarningSize(options.EffectiveLedgerSizeWarningBytes, state);
        _subscriber = subscriber;
        _recoverableSubscriber = recoverableSubscriber;
        _logger = logger;
        _lease = lease;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _observers = observers ?? [];
        _workerTransport = workerTransport;
        _channelDefaultWaitTimeout = channelDefaultWaitTimeout;
        _hostStopping = hostStopping;
        _deliveryStartedUtc = deliveryStartedUtc;
        _recoveryStates = recoveryStates;

        // A ledger its start already made large (a 600 KiB input against the 512 KiB default) is
        // past the threshold before anything is saved: warned here, on the run's first execution,
        // or not at all — later executions start at the next doubling (see InitialLedgerWarningSize).
        if (state.Attempts <= 1)
            WarnIfLedgerLarge();
    }

    private DateTime UtcNow => _timeProvider.GetUtcNow().UtcDateTime;

    /// <summary>
    /// Whether <paramref name="step"/> is still waiting for the response to
    /// <paramref name="correlationId"/> — the one test every writer that settles an awaited step
    /// from OUTSIDE its execution applies (lost-subscriber recovery, the correlation-scoped failure
    /// signal, a deposed holder's lease-less checkpoint). A step that faulted on that id is not: a
    /// fault (a timeout, a failed trigger, a faulted wait) keeps the breadcrumb for diagnosis, but
    /// the engine has given up on the id — the step restarts fresh under a new one — and flow code
    /// may already have acted on the fault (the best-effort catch-and-continue pattern). A late
    /// failure for it used to fail that run terminally, and a late response to complete the step
    /// behind the flow's back, flipping the branch it had already taken on the next replay.
    /// </summary>
    internal static bool IsAwaitingResponse(FlowStepState step, string correlationId)
        => !step.Completed
            && !step.Faulted
            && string.Equals(step.PendingCorrelationId, correlationId, StringComparison.Ordinal);

    /// <summary>
    /// Invokes every registered execution observer. Observers run on the execution path by
    /// contract: an observer exception fails this execution attempt exactly like a step failure
    /// (AsyncResponse.Testing injects deterministic crashes through precisely this).
    /// </summary>
    private async ValueTask NotifyStepAsync(
        Func<IDurableFlowExecutionObserver, DurableFlowStepEvent, ValueTask> invoke,
        string stepName,
        DurableFlowStepKind kind,
        string? correlationId = null,
        DateTime? wakeAtUtc = null)
    {
        if (_observers.Length == 0)
            return;

        var stepEvent = new DurableFlowStepEvent(FlowId, stepName, kind, correlationId, wakeAtUtc);
        foreach (var observer in _observers)
            await invoke(observer, stepEvent).ConfigureAwait(false);
    }

    /// <summary>Tells <see cref="IInProcessTimerParkObserver"/> observers a timer step is waiting in process.</summary>
    private void NotifyTimerParkedInProcess(string stepName, DateTime waitEndsAtUtc)
    {
        foreach (var observer in _observers)
        {
            if (observer is IInProcessTimerParkObserver parkObserver)
                parkObserver.OnTimerParkedInProcess(FlowId, stepName, waitEndsAtUtc);
        }
    }

    /// <summary>Tells <see cref="IInProcessTimerParkObserver"/> observers an awaited step's wait is over.</summary>
    private void NotifyAwaitedStepWaitEnded(string stepName)
    {
        foreach (var observer in _observers)
        {
            if (observer is IInProcessTimerParkObserver parkObserver)
                parkObserver.OnAwaitedStepWaitEnded(FlowId, stepName);
        }
    }

    internal bool IsSuspended => _suspended is not null;

    /// <summary>
    /// Whether the ledger already says that the run has failed, because this execution has written it there
    /// although its lease was lost. The executor has only the announcements left to make then.
    /// </summary>
    internal bool HasEndedRun => _endedRun is not null;

    /// <summary>
    /// The host-stop interruption this execution was handed back with (see <see cref="Interrupt"/>),
    /// or <c>null</c>. The executor rethrows it in place of whatever flow code converted it into.
    /// </summary>
    internal ExceptionDispatchInfo? Interruption => _interrupted;

    /// <summary>
    /// The failure of the engine's own work this execution met (see <see cref="AsEngineAsync"/>), or
    /// <c>null</c>. The executor retries the attempt over it even where flow code took it for a failed
    /// step and failed the run.
    /// </summary>
    internal ExceptionDispatchInfo? EngineFailure => _engineFailure;

    /// <inheritdoc />
    public string FlowId => _state.FlowId!;

    /// <inheritdoc />
    public async Task StepAsync(string name, Func<Task> step, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(step);

        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        if (checkpoint.Completed)
            return;

        cancellationToken.ThrowIfCancellationRequested();

        // A checkpoint cancelled mid-write before this step may have committed: settled here,
        // before the body's side effect, not by the compare-and-swap after it — which could then
        // only fail, and the redelivery would run the side effect again.
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await StorePendingProgressAsync(cancellationToken).ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Local).ConfigureAwait(false);
        // Checked again right before the side effect: the store calls and the observers above take as
        // long as they like, and a body started past the lease runs beside the replica that took over.
        _lease.ThrowIfLost();
        await step().ConfigureAwait(false);
        _lease.ThrowIfLost();
        // Deliberately NOT the caller's token (awaited-step parity): the step's side effect has
        // already happened, so the checkpoint is its only record. A cancellation here lost the
        // checkpoint — the redelivered execution re-ran the side effect — and the store's
        // OperationCanceledException tripped MarkLost on a lease whose row was intact.
        await CompleteStepAsync(name, checkpoint, resultJson: null, CancellationToken.None).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TResult> StepAsync<TResult>(string name, Func<Task<TResult>> step, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(step);

        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        if (checkpoint.Completed)
            return ReadStepResult<TResult>(StoredResult(name, checkpoint, typeof(TResult)), out _);

        cancellationToken.ThrowIfCancellationRequested();
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await StorePendingProgressAsync(cancellationToken).ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Local).ConfigureAwait(false);
        // Right before the side effect: see the untyped overload above.
        _lease.ThrowIfLost();
        var result = await step().ConfigureAwait(false);
        _lease.ThrowIfLost();
        var resultJson = AsyncResponseJson.SerializeFlowData(result, out var fieldsLost);
        // Not the caller's token: see the untyped overload above.
        await CompleteStepAsync(name, checkpoint, resultJson, CancellationToken.None).ConfigureAwait(false);
        return FirstRunResult(name, result, resultJson, fieldsLost);
    }

    /// <summary>
    /// What the execution that ran a step's body goes on with: the body's own object. Only a lazy
    /// sequence comes back as the stored copy, because reading the original once more runs the body's
    /// code once more, and the new ids it makes up then are not the ones in the checkpoint.
    /// <para>
    /// The stored copy is read once in any case. A re-run of the flow will read it, and a result that
    /// cannot be read, or not whole, is better heard of now than from a run that fails or goes wrong
    /// weeks later. It does not fail this execution: the body has run, the checkpoint is stored, and a
    /// flow that never looks at the result (a client's response object, returned by a one-line lambda)
    /// works until it is re-run.
    /// </para>
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="result">What its body returned.</param>
    /// <param name="resultJson">What the checkpoint holds.</param>
    /// <param name="fieldsLost">Why the public fields are missing there (see <see cref="AsyncResponseJson.SerializeFlowData{T}"/>), or <c>null</c>.</param>
    private TResult FirstRunResult<TResult>(string name, TResult result, string resultJson, string? fieldsLost)
    {
        TResult stored;
        try
        {
            stored = ReadStepResult<TResult>(resultJson, out var fieldsUnreadable);
            fieldsLost ??= fieldsUnreadable;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name, ResultType: typeof(TResult)),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Flow {FlowId} step '{Step}' has completed, but its stored result of type {ResultType} cannot be read back. This execution goes on with the object the step returned; a re-run of the flow will fail at this step. Return a type that JSON can read back or, if nobody uses the result, return nothing: async () => {{ await ...; }}.",
                    s.FlowId, s.Step, s.ResultType));
            return result;
        }

        if (fieldsLost is not null)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: name, ResultType: typeof(TResult), Reason: fieldsLost),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} step '{Step}' has completed, but part of its result of type {ResultType} is not stored: a re-run of the flow will see it without its public fields, because JSON cannot write or read one of them ({Reason}). A value tuple keeps all its items in public fields. This execution goes on with the object the step returned. Return a type that JSON can write and read back whole.",
                    s.FlowId, s.Step, s.ResultType, s.Reason));
        }

        return IsLazySequence(result) ? stored : result;
    }

    /// <summary>
    /// Whether <paramref name="value"/> may make up its items as it is read: a sequence that is no
    /// collection. The generic collection interfaces are asked about too — a <see cref="HashSet{T}"/>
    /// implements only those, and its stored copy would come back without its comparer.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Only looks for ICollection<T> and IReadOnlyCollection<T> on the runtime type. Where trimming has removed them, " +
                        "the collection comes back as its stored copy, which is what every re-run of the flow gets.")]
    private static bool IsLazySequence(object? value)
        => value is IEnumerable and not (string or ICollection)
            && !Array.Exists(
                value.GetType().GetInterfaces(),
                static type => type.IsGenericType
                    && (type.GetGenericTypeDefinition() == typeof(ICollection<>) || type.GetGenericTypeDefinition() == typeof(IReadOnlyCollection<>)));

    /// <summary>
    /// Stores a progress report <see cref="DurableFlowOptions.ProgressPersistenceInterval"/> held back,
    /// before a local step's body runs. Nothing else is written until that body returns, which can be
    /// hours away, and the step's completion then records its own message: the report was never
    /// stored, and operators read the previous step's message for as long as this one ran.
    /// </summary>
    private Task StorePendingProgressAsync(CancellationToken cancellationToken)
        => Volatile.Read(ref _pendingProgress) is null ? Task.CompletedTask : SaveAsync(cancellationToken);

    /// <inheritdoc />
    public async Task DelayAsync(string name, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");

        // The guard BEFORE the step lookup, like every other step: GetStep inserts into the
        // ledger's step dictionary, and a concurrent sibling (Task.WhenAll over context calls)
        // mutated it — orphan entry persisted with the other step's save, or a torn enumeration
        // inside that save misreported as a lost lease — before the guard ever threw.
        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        if (checkpoint.Completed)
            return;

        // The due time anchors at the FIRST execution that reaches this step and is checkpointed;
        // replays (crash, redeploy, chunked wake-up) wait out the remainder, never restart. The
        // checkpointed instant therefore wins outright — the argument is not even looked at on a
        // replay, exactly as in DelayUntilAsync: an edit to the delay while a run is mid-sleep
        // must not change that run, and least of all fail it (validating the new argument here
        // turned a parked, perfectly valid timer into a terminal failure on resume).
        if (checkpoint.WakeAtUtc is { } persisted)
        {
            await DelayCoreAsync(name, checkpoint, persisted, cancellationToken).ConfigureAwait(false);
            return;
        }

        // Fresh arrival: validate the requested span BEFORE the UtcNow.Add below, so
        // TimeSpan.MaxValue (or any absurd span) surfaces as the terminal sleep-ceiling failure
        // rather than the DateTime overflow the addition would throw first.
        var requested = delay > TimeSpan.Zero ? delay : TimeSpan.Zero;
        ThrowIfSleepBeyondLedger(name, requested);
        await DelayCoreAsync(name, checkpoint, UtcNow.Add(requested), cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task DelayUntilAsync(string name, DateTimeOffset wakeAtUtc, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");

        // Guard first — see DelayAsync.
        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        if (checkpoint.Completed)
            return;

        // The checkpointed instant wins over the argument on replay, so a code edit that changes
        // the target while a run is mid-sleep cannot double- or under-sleep that run.
        await DelayCoreAsync(name, checkpoint, checkpoint.WakeAtUtc ?? wakeAtUtc.UtcDateTime, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The timer itself; the caller holds the step guard (<see cref="EnterStep"/>).</summary>
    private async Task DelayCoreAsync(string name, FlowStepState checkpoint, DateTime wakeAtUtc, CancellationToken cancellationToken)
    {
        // Host stop wins over a caller token it cancelled too (flow code passing ApplicationStopping
        // in): both mean "stop this execution", but only the interruption is read as a hand-back —
        // a plain cancellation cost the delivery a failed attempt on every deploy.
        if (_hostStopping.IsCancellationRequested && cancellationToken.IsCancellationRequested)
            throw Interrupt(new OperationCanceledException(_hostStopping));
        cancellationToken.ThrowIfCancellationRequested();
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Timer, wakeAtUtc: wakeAtUtc).ConfigureAwait(false);

        var remaining = wakeAtUtc - UtcNow;
        var firstPass = checkpoint.WakeAtUtc is null;

        // The ledger bound is settled at the FIRST arm, against the options in force then; a
        // replay never re-litigates the checkpointed sleep against the CURRENT options — raising
        // StateExpiry mid-sleep shrinks the recomputed bound and would terminally fail a parked
        // timer that was valid when it was armed, exactly the class of failure the
        // argument-ignoring contract above rules out.
        if (firstPass)
            ThrowIfSleepBeyondLedger(name, remaining);

        // The skew proof rides the wake-up that carried it, and that wake-up targets the ONE step
        // whose due time is already persisted — the parked timer this delivery re-executes.
        // Claiming it here (one-shot) scopes the forced-early fallback to that step alone: an
        // unrelated later timer in the same replay suspends normally instead of inheriting an
        // exemption that would pin it in process for its full remainder, or fail it on the
        // 49.7-day ceiling below.
        var forcedEarly = !firstPass && WorkerJobSkewScope.TryConsumeForcedEarlyExecution();

        // Known before anything is armed. (ParkAsync asks again, for a wait that only turns out to need it.)
        if (WakesByDelayedDelivery(remaining, forcedEarly) || InProcessHop(forcedEarly) < remaining)
            ThrowIfInTrigger();

        if (firstPass)
        {
            // Persist the breadcrumb BEFORE any wake-up can exist, with a TTL that covers the whole
            // sleep plus the normal idle margin — a run must never out-sleep its own ledger.
            var sleeping = remaining > TimeSpan.Zero ? $"Sleeping until {wakeAtUtc:O}." : null;
            await SaveForSleepAsync(wakeAtUtc, cancellationToken, prepare: () =>
            {
                checkpoint.WakeAtUtc = wakeAtUtc;
                checkpoint.Faulted = false;
                checkpoint.Message = sleeping;
                return true;
            }).ConfigureAwait(false);

            // Re-measured after the checkpoint write: a remainder measured before it made the
            // in-process wait late by however long the save took (mirrors SuspendForTimerAsync,
            // which measures its delay after the park's checkpoints for the same reason).
            remaining = wakeAtUtc - UtcNow;
        }

        if (remaining > TimeSpan.Zero)
        {
            await NotifyStepAsync(static (o, e) => o.OnStepWaitingAsync(e), name, DurableFlowStepKind.Timer, wakeAtUtc: wakeAtUtc).ConfigureAwait(false);

            // Measured again behind the observers, which take as long as they like: an in-process
            // wait is armed relative to the clock at that moment, so a remainder measured before them
            // ended it late by however long they ran.
            remaining = UntilDue(wakeAtUtc);

            // MaxPublishDelay <= zero marks a transport whose delayed capability is unavailable in
            // the current configuration (an SQS FIFO worker queue): suspend-then-throw would strand
            // the run as "sleeping" with no wake-up, so treat it as not delayed-capable at all.
            //
            // The skew marker rules out suspension for a different reason: this delivery only
            // happened because the executor proved (over consecutive hops) that the transport's
            // delay gate and the stamping clock disagree. Suspending again would enqueue a FRESH
            // wake-up whose stall counters start at zero, discarding that proof and looping
            // forever — so the remainder is waited out in process instead, which honors the due
            // time. That fallback needs no new envelope and is the same one non-delayed transports
            // always take.
            if (WakesByDelayedDelivery(remaining, forcedEarly))
            {
                // Suspend instead of waiting here: the delayed wake-up job re-executes the flow at
                // (or chunked toward) the due time, and this run holds no worker, lease, or memory
                // while it sleeps. Mirrors the child-flow suspension ordering: persist, enqueue,
                // throw — a crash between the persist and the enqueue leaves this job unacked, so
                // broker redelivery re-runs the step and re-enqueues the wake-up.
                await SuspendForTimerAsync(name, wakeAtUtc, cancellationToken).ConfigureAwait(false);
                throw new InvalidOperationException("Unreachable.");
            }

            if (!firstPass)
            {
                // Replayed execution about to resume the sleep in process: the executor's
                // unconditional per-attempt save reset the ledger TTL to StateExpiry, and every
                // store recomputes expiry from "now" — a resumed sleep longer than StateExpiry
                // would out-sleep its own ledger and be silently dropped mid-wait. Re-extend to
                // cover the remainder (the suspend path re-extends every pass in SuspendForTimerAsync).
                await SaveForSleepAsync(wakeAtUtc, cancellationToken).ConfigureAwait(false);

                // Re-measured after the re-extension write, for the same reason as the first-pass
                // save above: a remainder measured before it made the wait late by the save's cost.
                remaining = UntilDue(wakeAtUtc);
            }

            // One delivery is never held past the in-process budget: a longer remainder is waited
            // in hops, each under a fresh delivery (see HandOverTimerAsync). Without a budget the
            // hop is the BCL timer ceiling the wait arms (~49.7 days): a longer sleep on a
            // transport with neither delayed delivery nor an in-flight ceiling (Kafka, NATS, Redis
            // Streams) used to fail the run terminally although a hand-over can wait any remainder.
            // Not for a skew-forced wake-up, whose hand-over would drop the skew proof and loop.
            var hop = InProcessHop(forcedEarly);
            var wait = hop is { } budget && budget < remaining ? budget : remaining;

            if (wait > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            {
                throw new DurableFlowFailedException(
                    $"Timer step '{name}' of flow '{FlowId}' sleeps for {remaining.TotalDays:0.#} days, which exceeds the " +
                    $"{AsyncResponseChannelOptions.MaxTimerBackedTimeout.TotalDays:0.#}-day .NET timer ceiling, and " +
                    "this wake-up was released early because the transport's delay gate and the publishing clock disagree, so " +
                    "re-suspending would loop instead of sleeping. Fix the clock skew between the application and the broker/database.");
            }

            await WaitInProcessAsync(name, wakeAtUtc, wait, cancellationToken).ConfigureAwait(false);
            _lease.ThrowIfLost();

            if (wait < remaining)
            {
                // Measured again rather than computed: a timer that fired late may already have
                // covered the rest, and a due timer completes here like any other.
                var left = wakeAtUtc - UtcNow;
                if (left > TimeSpan.Zero)
                {
                    await HandOverTimerAsync(name, wakeAtUtc, cancellationToken).ConfigureAwait(false);
                    throw new InvalidOperationException("Unreachable.");
                }
            }
        }

        await CompleteStepAsync(name, checkpoint, resultJson: null, CancellationToken.None, kind: DurableFlowStepKind.Timer).ConfigureAwait(false);
    }

    /// <summary>Whether a timer with this much left suspends the run on a delayed wake-up instead of waiting in process.</summary>
    private bool WakesByDelayedDelivery(TimeSpan remaining, bool forcedEarly)
        => remaining > _options.TimerInProcessThreshold
            && !forcedEarly
            && _workerTransport is IDelayedWorkerTransport delayedTransport
            && delayedTransport.MaxPublishDelay > TimeSpan.Zero;

    /// <summary>The longest a timer waits in process under one delivery before it is handed over, or <c>null</c> for no bound.</summary>
    private TimeSpan? InProcessHop(bool forcedEarly)
        => InProcessParkBudget() ?? (forcedEarly ? null : AsyncResponseChannelOptions.MaxTimerBackedTimeout);

    /// <summary>
    /// What is left until <paramref name="wakeAtUtc"/>, floored at zero: a near-due remainder can run
    /// out while a save or an observer runs, and <c>Task.Delay</c> rejects a negative span — or, at
    /// exactly -1 ms, waits forever.
    /// </summary>
    private TimeSpan UntilDue(DateTime wakeAtUtc)
    {
        var remaining = wakeAtUtc - UtcNow;
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    /// <summary>
    /// The longest an in-process timer wait may hold one delivery, or <c>null</c> for no bound:
    /// the transport-derived hop (<see cref="TransportParkBudget"/>), shortened further by
    /// <see cref="DurableFlowOptions.MaxInProcessParkDuration"/>, which also supplies a bound when
    /// the transport advertises none. Capped at the BCL timer ceiling the wait arms.
    /// <para>
    /// The transport's half is also capped at what the DELIVERY has left: the in-flight ceiling
    /// minus the time since this delivery's handler started, minus a tenth of the ceiling as
    /// headroom for the hand-over itself. Half the ceiling assumed the steps before the timer took
    /// at most the other half; a delivery that had already spent 20 minutes of a 30-minute
    /// RabbitMQ <c>consumer_timeout</c> then parked for 15 more, and the broker redelivered it
    /// under its live handler. With nothing left the timer hands over at once — that cannot spin,
    /// since the next delivery starts its in-flight clock from zero.
    /// </para>
    /// </summary>
    private TimeSpan? InProcessParkBudget()
    {
        var budget = TransportParkBudget();
        if (budget is { } half && InFlightCeiling() is { } ceiling && _deliveryStartedUtc is { } started)
        {
            var left = ceiling - (UtcNow - started) - ceiling / 10;
            if (left < half)
                budget = left > TimeSpan.Zero ? left : TimeSpan.Zero;
        }

        if (_options.MaxInProcessParkDuration is { } configured && (budget is null || configured < budget))
            budget = configured;

        return budget;
    }

    /// <summary>
    /// The hop the worker transport's in-flight ceiling allows on its own, or <c>null</c> when it
    /// advertises none: half the ceiling (<see cref="IWorkerTransportInFlightLimit"/>) — the other
    /// half is headroom for the steps that ran before the timer in the same delivery and for the
    /// hand-over itself — capped at the BCL timer ceiling.
    /// </summary>
    private TimeSpan? TransportParkBudget()
    {
        if (InFlightCeiling() is not { } ceiling)
            return null;

        var half = ceiling / 2;
        return half > AsyncResponseChannelOptions.MaxTimerBackedTimeout
            ? AsyncResponseChannelOptions.MaxTimerBackedTimeout
            : half;
    }

    private TimeSpan? InFlightCeiling()
        => _workerTransport is IWorkerTransportInFlightLimit { MaxInFlightDuration: { } ceiling } && ceiling > TimeSpan.Zero
            ? ceiling
            : null;

    /// <summary>
    /// In-process timer wait under the execution lease — the fallback for transports without
    /// delayed delivery and for sub-threshold remainders. Cancellation (caller token, lease loss,
    /// host stop) deliberately leaves the due time untouched: the persisted due time is the
    /// breadcrumb, and the next execution waits out the remainder — the timer itself cannot fault.
    /// <para>
    /// Host stop is wired in explicitly. Nothing else ends this wait at shutdown — the lease keeps
    /// renewing for as long as the process lives — so a deploy used to wait a parked handler out
    /// for the transport's whole drain budget and then kill it. A wait the stop interrupts is
    /// HANDED OVER (<see cref="HandOverAtHostStopAsync"/>): checkpoint, immediate wake-up, suspend,
    /// exactly like a hop, so the delivery is acknowledged. Handing the delivery back unsettled
    /// instead made every deploy during one long sleep cost that job a delivery attempt — brokers
    /// count an unsettled redelivery like a failed one — until the transport's attempt cap
    /// dead-lettered the run's only wake-up without ever running it. A wait that STARTS on a host
    /// already stopping is not handed over but handed back: the wake-up a hand-over publishes can
    /// come straight back to this same host's still-running subscriber, and handing that over
    /// again would loop for the length of the shutdown.
    /// </para>
    /// </summary>
    private async Task WaitInProcessAsync(string name, DateTime wakeAtUtc, TimeSpan wait, CancellationToken cancellationToken)
    {
        // Host stop decides even when the caller's token is cancelled with it (see DelayCoreAsync).
        if (_hostStopping.IsCancellationRequested)
            throw Interrupt(new OperationCanceledException(_hostStopping));

        using var linked = cancellationToken.CanBeCanceled || _hostStopping.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lease.LostToken, _hostStopping)
            : null;

        try
        {
            // The timer exists before observers hear of the park: the test harness takes that news as
            // leave to move the virtual clock, and a wait armed after the move would end late by as
            // much. An engine timer for the same reader: the park is reported right here, so arming it
            // must not also read as user code starting a wait of its own. Its end is read first, so
            // the reported one is never later than the timer's.
            var endsAtUtc = UtcNow + wait;
            var timer = EngineGuardTimers.Delay(wait, _timeProvider, linked?.Token ?? _lease.LostToken);

            // Told unconditionally: a skew-forced wake-up (or a transport without delayed delivery)
            // waits in process above the threshold, and a save or an observer that took the remainder
            // under it does too, while observers told Waiting predicted from the remainder of that
            // moment (suspend) and could not know it parks.
            NotifyTimerParkedInProcess(name, endsAtUtc);
            await timer.ConfigureAwait(false);
        }
        catch (OperationCanceledException ex)
        {
            _lease.ThrowIfLost(ex);
            if (_hostStopping.IsCancellationRequested)
            {
                await HandOverAtHostStopAsync(
                    name,
                    "in-process timer",
                    wakeAtUtc,
                    $"Flow {FlowId} sleeping until {wakeAtUtc:O} at step '{name}' (handed over to a fresh delivery at host stop).",
                    recordMessage: true,
                    ex).ConfigureAwait(false);
            }

            throw;
        }
    }

    /// <summary>
    /// Ends an in-process wait at host stop as a hand-over (see <see cref="WaitInProcessAsync"/>, and
    /// <see cref="WaitForResponseAsync"/> for an awaited step): the wake-up is immediate, and whichever
    /// host takes it — a replica still running, or this one after its restart — waits out the remainder
    /// under a delivery whose attempt count starts from zero. When the hand-over cannot commit (the save
    /// or the publish fails) the delivery is handed back instead, as an interruption. Always throws.
    /// </summary>
    /// <param name="name">The waiting step.</param>
    /// <param name="wait">What kind of wait it is, for the log line.</param>
    /// <param name="waitEndsUtc">When the wait ends by itself: the timer's due time, the awaited step's deadline.</param>
    /// <param name="message">What the run is doing meanwhile.</param>
    /// <param name="recordMessage">Whether the ledger says so too, in place of the run's last message.</param>
    /// <param name="stop">The cancellation the wait ended with.</param>
    private async Task HandOverAtHostStopAsync(
        string name,
        string wait,
        DateTime waitEndsUtc,
        string message,
        bool recordMessage,
        OperationCanceledException stop)
    {
        var id = FlowId;
        try
        {
            await ParkAsync(
                waitEndsUtc,
                message,
                () => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id)),
                CancellationToken.None,
                recordFailure: false,
                recordMessage).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not DurableFlowSuspendedException)
        {
            // Guarded: a throwing logging provider replaced the interruption, and the transport
            // counted the hand-back as a failed attempt.
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Wait: wait, Step: name),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Flow {FlowId} could not hand its {Wait} '{Step}' over to a fresh delivery at host stop; the delivery is handed back to the worker transport instead.",
                    s.FlowId,
                    s.Wait,
                    s.Step));
            throw Interrupt(stop);
        }
    }

    /// <summary>
    /// Records and returns the exception an in-process park ends with at host stop when it is not
    /// handed over. A cancellation on purpose (the executor's lease-contention poll throws the same
    /// type): the worker transport treats the job as not executed and redelivers it after the
    /// restart, and neither the step nor the run is faulted. Sticky, like a park (see
    /// <see cref="ThrowIfSuspended"/>): flow code that swallows it must not carry on into the next
    /// step with the timer unfinished, nor return and have the run marked Succeeded.
    /// </summary>
    private DurableFlowInterruptedException Interrupt(Exception cause)
    {
        var interrupted = new DurableFlowInterruptedException(
            $"Host is stopping; durable flow '{FlowId}' left its in-process wait and the delivery is abandoned for redelivery.", cause);
        _interrupted = ExceptionDispatchInfo.Capture(interrupted);
        return interrupted;
    }

    private Task SuspendForTimerAsync(string name, DateTime wakeAtUtc, CancellationToken cancellationToken)
    {
        var id = FlowId;
        return ParkAsync(
            wakeAtUtc,
            $"Flow {FlowId} sleeping until {wakeAtUtc:O} at step '{name}'.",
            // The delay is measured when the wake-up is published, after the park's checkpoints and
            // its renewal join: a remainder measured before them made the wake-up late by however
            // long they took. One already due publishes at once (the builder's zero-delay path).
            () => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id), wakeAtUtc - UtcNow),
            cancellationToken);
    }

    /// <summary>
    /// Ends an in-process hop with time still to sleep: checkpoint, publish an IMMEDIATE wake-up,
    /// suspend. The wake-up replays to this timer — its due time is checkpointed — and waits the
    /// next hop under a new delivery, whose in-flight clock the broker starts from zero. Only ever
    /// called AFTER a hop was waited: the wake-up is not delayed, so publishing it without having
    /// waited would spin deliveries instead of sleeping.
    /// </summary>
    private Task HandOverTimerAsync(string name, DateTime wakeAtUtc, CancellationToken cancellationToken)
    {
        var id = FlowId;
        return ParkAsync(
            wakeAtUtc,
            $"Flow {FlowId} sleeping until {wakeAtUtc:O} at step '{name}' (continuing under a fresh delivery).",
            () => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id)),
            cancellationToken);
    }

    /// <summary>
    /// Commits a park — persist, publish the wake-up — and only then marks this execution
    /// suspended. The executor acknowledges a suspended execution's delivery, so the flag must
    /// never be up before the wake-up exists: raised first (as it used to be), a failed save or
    /// publish left it set, flow code that catches <see cref="Exception"/> around the step carried
    /// on into the next context call, that call threw "suspended", and the delivery was
    /// acknowledged for a run nothing would ever wake — on the child path with a child ledger that
    /// was never enqueued. A failure is kept and surfaced again (see <see cref="ThrowIfSuspended"/>
    /// and <see cref="FlushProgressAsync"/>) so the attempt ends as the retriable failure it is
    /// even when the first throw was swallowed.
    /// <para>
    /// Once committed, this execution stops looking alive: renewal is stopped (and a renewal in
    /// flight joined) BEFORE the wake-up is published, and the lease is released right after it.
    /// The wake-up is the park's own continuation — a child that finishes at once, a timer
    /// hand-over — and it judges the lease in its way by whether it changes; a holder still
    /// renewing while the parked body unwound (user <c>finally</c> blocks, <c>await using</c>, a
    /// catch-and-rethrow of the park's cancellation) had it acknowledged as a duplicate, and the
    /// run stayed Running with nothing queued. See <see cref="FlowExecutionLease.EndForParkAsync"/>.
    /// </para>
    /// </summary>
    private async Task ParkAsync(
        DateTime waitEndsUtc,
        string message,
        Func<Task> publishWakeUp,
        CancellationToken cancellationToken,
        bool recordFailure = true,
        bool recordMessage = true)
    {
        try
        {
            ThrowIfInTrigger();
            await SaveForSleepAsync(waitEndsUtc, cancellationToken, recordMessage ? message : null).ConfigureAwait(false);
            if (!await _lease.PauseRenewalAsync().ConfigureAwait(false))
            {
                // A renewal is still in flight past the join budget (a store call that has not
                // answered). The wake-up judges the lease by whether it changes, so that
                // renewal landing after the publish read as a live holder running another job —
                // the park's own continuation acknowledged as a duplicate, and the release skipped.
                // Nothing is published: the attempt fails as retriable, and its redelivery carries
                // this same job, which a late renewal can never get acknowledged.
                throw new InvalidOperationException(
                    $"Durable flow '{FlowId}' could not park: its execution lease renewal did not stop within {FlowExecutionLease.DisposeJoinLimit} " +
                    "(a flow state store call that has not answered yet), and a renewal landing after the wake-up is published would have " +
                    "that wake-up acknowledged as a duplicate. Nothing was published; the delivery retries from the checkpoint.");
            }

            try
            {
                using var outside = LeaveAmbientTransaction();
                await publishWakeUp().ConfigureAwait(false);
            }
            catch
            {
                // Not parked after all: the attempt carries on as a retriable failure and still
                // owns the run until it ends.
                _lease.ResumeRenewal();
                throw;
            }
        }
        catch (Exception ex) when (recordFailure)
        {
            _engineFailure = ExceptionDispatchInfo.Capture(ex);
            throw;
        }

        _suspended = message;
        await _lease.EndForParkAsync().ConfigureAwait(false);
        throw new DurableFlowSuspendedException(message);
    }

    /// <summary>
    /// Hides the ambient transaction from the rest of the calling method, its asynchronous calls included,
    /// until the result is disposed. For what the engine does on its own account and cannot do again: a
    /// wake-up, or a record of something that exists nowhere else. Flow code may hold a
    /// <see cref="TransactionScope"/> around a context call, and the exception that suspends the run or ends
    /// the attempt leaves that scope without completing it. A wake-up that had joined it, as on PostgreSQL and
    /// SQL Server, was rolled back then, and the delivery acknowledged: nothing woke the run again.
    /// </summary>
    internal static TransactionScope LeaveAmbientTransaction()
        // Not asked first whether there is one: that throws while a scope is complete and not disposed yet.
        => new(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);

    /// <summary>
    /// Refuses to suspend the run from inside the trigger of an awaited step. That step is marked as waiting
    /// already, so the next execution would not run the trigger again but wait, until the step's timeout,
    /// for the answer to a request that has yet to be sent. Kept like a park that did not commit
    /// (<see cref="_engineFailure"/>): the attempt ends as retriable whatever flow code makes of it, and a
    /// corrected flow goes on from there. At host stop the refusal only means that the wait is handed back
    /// instead of handed over (<see cref="HandOverAtHostStopAsync"/>).
    /// </summary>
    private void ThrowIfInTrigger()
    {
        for (var call = Volatile.Read(ref _innermostStep); call is not null; call = call.Parent)
        {
            if (call.Triggering is not { } step)
                continue;

            call.TriggerRefused = true;
            var refusal = new InvalidOperationException(
                $"The trigger of step '{step}' of flow '{FlowId}' cannot suspend the run: the next execution would wait for an answer to a " +
                "request that was never sent. Await the timer or child flow in a step of its own before this one.");
            _engineFailure = ExceptionDispatchInfo.Capture(refusal);
            throw refusal;
        }
    }

    /// <summary>
    /// The longest sleep a run's ledger can survive: the persistence ceiling minus the configured
    /// <see cref="DurableFlowOptions.StateExpiry"/>, so the TTL stamped by
    /// <see cref="SaveForSleepAsync"/> (<c>sleep + StateExpiry</c>) always fits the ceiling with
    /// the full idle margin intact. Allowing sleeps up to the ceiling itself would stamp a TTL
    /// that expires exactly at the due instant — any wake latency or store clock skew then finds
    /// the flow state already gone and strands the run unfinished.
    /// </summary>
    private void ThrowIfSleepBeyondLedger(string name, TimeSpan sleep)
    {
        var maxSleep = AsyncResponseChannelOptions.MaxPersistenceTtl - _options.StateExpiry;
        if (sleep <= maxSleep)
            return;

        throw new DurableFlowFailedException(
            $"Timer step '{name}' of flow '{FlowId}' sleeps for {sleep.TotalDays:0} days; the maximum is " +
            $"{maxSleep.TotalDays:0} days — the {AsyncResponseChannelOptions.MaxPersistenceTtl.TotalDays:0}-day persistence ceiling minus " +
            $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.StateExpiry)} ({_options.StateExpiry.TotalDays:0.#} days) — because ledger TTL " +
            "stamps are computed as \"now + sleep + StateExpiry\" and the ledger must outlive its own wake-up.");
    }

    /// <summary>
    /// Checkpoint save whose TTL covers a known wait window (a timer's sleep, or an awaited step's
    /// timeout): <c>remaining + StateExpiry</c>, saturated at the persistence ceiling. The ordinary
    /// <see cref="SaveAsync"/> TTL bounds <em>idle</em> time between checkpoints; a run parked on a
    /// timer or an awaited response is idle by design for the whole window — and because
    /// <see cref="ThrowIfSleepBeyondLedger"/> caps every sleep at ceiling − StateExpiry (and step
    /// timeouts are timer-bounded far below it), the sum here always carries the full StateExpiry
    /// margin past the due instant.
    /// <para>
    /// The retention floor is anchored to the instant the wait ENDS (<paramref name="waitEndsUtc"/>
    /// + StateExpiry), never to "now + a remainder measured earlier": that one crept forward with
    /// the clock between the measurement and each save, so a second save for the same wait (a
    /// first-pass park checkpoints twice, a hop, a replay) never found the ancestors covered and
    /// rewrote every one of them — bumping each revision — for a floor they already had.
    /// </para>
    /// </summary>
    private async Task SaveForSleepAsync(DateTime waitEndsUtc, CancellationToken cancellationToken, string? message = null, Func<bool>? prepare = null)
    {
        var now = UtcNow;
        var remaining = waitEndsUtc - now;
        var margin = AsyncResponseChannelOptions.MaxPersistenceTtl - _options.StateExpiry;
        var ttl = remaining <= TimeSpan.Zero
            ? _options.StateExpiry
            : remaining >= margin
                ? AsyncResponseChannelOptions.MaxPersistenceTtl
                : remaining + _options.StateExpiry;
        var retainUntil = remaining >= margin
            ? FlowStateRetention.FloorAt(now, AsyncResponseChannelOptions.MaxPersistenceTtl)
            : FlowStateRetention.FloorAt(waitEndsUtc, _options.StateExpiry);

        // The wait outlives this save's own TTL stamp only if every later write of this ledger
        // carries it forward — a spurious early redelivery of the parked run stamps the plain
        // StateExpiry in the executor's per-attempt save before it replays back here. The floor
        // in the ledger is what those writes honor (FlowStateRetention.EffectiveTtl).
        var waits = ttl > _options.StateExpiry;
        await SaveAsync(cancellationToken, ttl: ttl, message: message, prepare: () =>
        {
            if (waits)
                FlowStateRetention.RaiseFloorTo(_state, retainUntil);
            return prepare is null || prepare();
        }).ConfigureAwait(false);

        // A parked ancestor's row must survive this run's whole wait, not just its own idle
        // margin: nothing refreshes an ancestor while it waits on this chain (lease renewal only
        // stamps the lease columns), so a descendant parking beyond the ancestor's StateExpiry
        // silently expired the ancestor and the eventual completion wake-up found no state. Short
        // waits extend it too: a child can go on taking steps long after its parent's last write.
        // Part of the park, not insurance around it: a failure here propagates BEFORE any wake-up
        // is published (every caller publishes after this save), so the delivery is retried from
        // the checkpoint above instead of the run parking on an ancestor that will expire under it.
        if (waits && _state.ParentFlowId is not null)
        {
            await AsEngineAsync(
                async () =>
                {
                    await ExtendAncestorLedgersAsync(FlowStateRetention.AddSaturating(retainUntil, AncestorFloorSlack), cancellationToken).ConfigureAwait(false);
                    return true;
                },
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// How much further than one wait needs an ancestor's retention floor is raised. A child's steps
    /// each end their wait a little later than the step before, so a floor raised to exactly what one
    /// wait needs never covered the next, and every awaited step of a child rewrote the whole ledger
    /// of every ancestor. Steps that start within this slack find the ancestors covered and only read
    /// them.
    /// </summary>
    private TimeSpan AncestorFloorSlack => _options.StateExpiry / 10;

    /// <summary>
    /// Retention extension of the WHOLE ancestor chain whenever this run waits. Each
    /// <see cref="FlowRunStatus.Running"/> ancestor whose <see cref="FlowState.RetainUntilUtc"/>
    /// floor does not yet cover the wait and the idle margin behind it gets it raised to
    /// <paramref name="retainUntil"/> — that much plus <see cref="AncestorFloorSlack"/> — and its row
    /// re-stamped with the matching TTL. A terminal or
    /// operator-suspended run is not waiting on this chain, and an absent row is never resurrected
    /// (the walk stops there and the expired-ancestor failure surfaces on wake-up, as before). A
    /// store failure PROPAGATES: the callers all publish their wake-up only after this returns, so
    /// the park fails with nothing published and the transport redelivers the execution, which
    /// replays to the same step and retries the chain. Swallowing it (an earlier behavior) let the
    /// child park "successfully" — wake-up and all — while the parent it would eventually complete
    /// into expired mid-wait, after which every step past the parent's child-await was lost with
    /// the parent's checkpoints. The chain is walked to the root with cycle detection; a chain
    /// that revisits an id or exceeds <see cref="MaxAncestorLedgerDepth"/> fails the run terminally
    /// (deterministic on every replay) rather than being truncated in silence.
    /// <para>
    /// A LOST compare-and-swap is not success. The previous design treated it as one — "a
    /// concurrent writer means the ancestor is alive and re-stamping its own expiry" — but the
    /// competing write was computed without this park in view: the parent replaying its
    /// child-await from a snapshot taken before this run persisted its sleep stamps the plain
    /// StateExpiry, and the executor's per-attempt save always does. Either one left the parent's
    /// row expiring under a wait this run had just parked into, with its wake-up published. So the
    /// ancestor is re-read after a lost race: when the write that won already carries a floor
    /// reaching this park (another extension of the same chain, or an earlier attempt of this
    /// one), the retention is proven and the walk moves on; otherwise the extension is retried
    /// against the new revision, a bounded number of times. Every write here still advances the
    /// ancestor's revision — it has to, the floor lives in the ledger — so a retry can cost an
    /// actively-executing ancestor one checkpoint (its next save loses the compare-and-swap and
    /// its delivery replays from the last one, now carrying the floor). That is the price of the
    /// guarantee; the earlier eight-attempt <see cref="FlowStateConcurrency.MutateAsync"/> fight
    /// was avoided by ceding the race, and ceding it is what lost the parent. The attempt bound
    /// keeps the fight finite: losing every attempt abandons the park (nothing published) so the
    /// delivery retries it later, exactly like a store failure.
    /// </para>
    /// <para>
    /// Every write of the ancestor after this one carries the floor forward (see
    /// <see cref="FlowStateRetention"/>), so the extension has to land once, not win every race
    /// from here to the wake-up.
    /// </para>
    /// </summary>
    private async Task ExtendAncestorLedgersAsync(DateTime retainUntil, CancellationToken cancellationToken)
    {
        // For the messages below: how long the park keeps the chain.
        var ttl = retainUntil - UtcNow;
        var visited = new HashSet<string>(StringComparer.Ordinal) { FlowId };
        var ancestorId = _state.ParentFlowId;
        while (ancestorId is not null)
        {
            if (!visited.Add(ancestorId))
            {
                // Corrupted ledgers (ParentFlowId loops back into the chain). Deterministic on
                // every replay, so terminal: parking would leave the run waiting on ancestors
                // whose retention can never be established.
                throw new DurableFlowFailedException(
                    $"Flow '{FlowId}' cannot park for {ttl}: its ancestor chain revisits flow '{ancestorId}' (a cycle in ParentFlowId), " +
                    "so the ledgers it would wait on cannot be kept alive. The stored ledgers are inconsistent; the run is failed rather than parked.");
            }

            if (visited.Count > MaxAncestorLedgerDepth + 1)
            {
                throw new DurableFlowFailedException(
                    $"Flow '{FlowId}' cannot park for {ttl}: it is nested more than {MaxAncestorLedgerDepth} child flows deep, and every ancestor's ledger " +
                    "must be kept alive for the wait. Flatten the nesting.");
            }

            try
            {
                ancestorId = await ExtendOneAncestorAsync(ancestorId, retainUntil, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Logged with the chain context, then rethrown AS IS: the park is abandoned with
                // nothing published, the delivery retries, and the store's own exception type
                // stays visible to whoever classifies it upstream.
                SafeLog.Try(() => _logger.LogWarning(
                    ex,
                    "Flow {FlowId} could not extend ancestor flow {AncestorFlowId}'s ledger retention for its {Ttl} park; abandoning the park (no wake-up is published) so the delivery retries it.",
                    FlowId, ancestorId, ttl));
                throw;
            }
        }
    }

    /// <summary>
    /// How many times one ancestor's extension is retried against a revision a concurrent write
    /// took. Each attempt re-reads the ancestor first, and a floor already reaching the park ends
    /// the attempt without a write.
    /// </summary>
    internal const int MaxAncestorExtensionAttempts = 4;

    /// <summary>
    /// Extends one ancestor (see <see cref="ExtendAncestorLedgersAsync"/>) and returns the id of
    /// the next ancestor up, or <c>null</c> when the walk stops here: the row is gone, the run is
    /// not <see cref="FlowRunStatus.Running"/>, or it has no parent.
    /// </summary>
    private async Task<string?> ExtendOneAncestorAsync(string ancestorId, DateTime retainUntil, CancellationToken cancellationToken)
    {
        // What this wait needs. An ancestor that carries that much is covered, slack or not.
        var needed = retainUntil - AncestorFloorSlack;
        for (var attempt = 1; ; attempt++)
        {
            // The TTL this write stamps reaches the absolute floor from wherever the clock is now
            // (never under the plain idle margin).
            var now = UtcNow;
            var ttl = retainUntil - now > _options.StateExpiry ? retainUntil - now : _options.StateExpiry;
            // After a lost compare-and-swap the plain read is what just lied (or raced): a lagging
            // copy that is stale but Running and uncovered would be re-written at the same stale
            // revision on every attempt. Read currently from the second attempt on.
            var ancestor = attempt > 1
                ? await _store.LoadCurrentAsync(ancestorId, cancellationToken).ConfigureAwait(false)
                : await _store.LoadAsync(ancestorId, cancellationToken).ConfigureAwait(false);

            // Stopping here writes nothing, so no revision fence corrects a stale read behind it
            // (see IFlowStateStore.LoadCurrentAsync): under a reused ancestor id a lagging copy
            // still shows the previous run — finished, or carrying its own retention floor — and
            // the walk left the CURRENT run, which is waiting on this very chain, with its plain
            // expiry, to lapse mid-park. Look again, currently, before stopping. A null second
            // look is the authoritative answer and ends the walk here: falling back to the lagging
            // copy would follow a covered previous run's ParentFlowId up a chain that is not this
            // one's and raise the floors of ledgers this park has nothing to do with.
            if (attempt == 1
                && ancestor is not null
                && (ancestor.Status != FlowRunStatus.Running || FlowStateRetention.Covers(ancestor, needed)))
            {
                ancestor = await _store.LoadCurrentAsync(ancestorId, cancellationToken).ConfigureAwait(false);
            }

            if (ancestor is null)
            {
                // Guarded: this runs after this run's own sleep checkpoint, inside the walk whose
                // failure abandons the park — a throwing logging provider turned "ancestor gone,
                // the chain keeps its expiry" into an abandoned park and a retried delivery.
                SafeLog.Try(
                    (Logger: _logger, FlowId, Ttl: ttl, AncestorFlowId: ancestorId),
                    static s => s.Logger.LogWarning(
                        "Flow {FlowId} parked for {Ttl} but ancestor flow {AncestorFlowId} has no state (expired or deleted); its chain keeps the current expiry.",
                        s.FlowId, s.Ttl, s.AncestorFlowId));
                return null;
            }

            if (ancestor.Status != FlowRunStatus.Running)
                return null;

            if (FlowStateRetention.Covers(ancestor, needed))
            {
                // Proven by the re-read: whoever wrote last carried a floor reaching this park
                // (the write that beat a previous attempt, or a sibling park on the same chain).
                return ancestor.ParentFlowId;
            }

            FlowStateRetention.RaiseFloorTo(ancestor, retainUntil);
            var expectedRevision = ancestor.Revision;
            ancestor.Revision = checked(expectedRevision + 1);
            ancestor.UpdatedAtUtc = now;
            if (await _store.TryUpdateAsync(
                    ancestorId,
                    ancestor,
                    expectedRevision,
                    FlowStateRetention.EffectiveTtl(ancestor, ttl, now),
                    leaseId: null,
                    cancellationToken).ConfigureAwait(false))
                return ancestor.ParentFlowId;

            if (attempt >= MaxAncestorExtensionAttempts)
            {
                // Not terminal: the ancestor is being written continuously right now, and the
                // next replay of this step may find it quiet. The park is abandoned with nothing
                // published, so the delivery retries it — the same route a store failure takes.
                throw new InvalidOperationException(
                    $"Flow '{FlowId}' could not extend ancestor flow '{ancestorId}'s ledger retention for its {ttl} park: " +
                    $"a concurrent write advanced the ancestor's revision on each of {attempt} attempts. The park is abandoned so the delivery retries it.");
            }

            // Guarded for the same reason as the gone-ancestor warning above.
            SafeLog.Try(
                (Logger: _logger, FlowId, AncestorFlowId: ancestorId, Attempt: attempt),
                static s => s.Logger.LogDebug(
                    "Flow {FlowId} lost the revision race extending ancestor flow {AncestorFlowId}'s ledger retention (attempt {Attempt}); re-reading it.",
                    s.FlowId, s.AncestorFlowId, s.Attempt));
        }
    }

    /// <inheritdoc />
    public Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload
        => AwaitStepCoreAsync<TResponse>(name, trigger, until: null, timeout, cancellationToken);

    /// <inheritdoc />
    public Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        Func<TResponse, bool> until,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload
    {
        ArgumentNullException.ThrowIfNull(until);
        return AwaitStepCoreAsync<TResponse>(name, trigger, payload => new ValueTask<bool>(until(payload)), timeout, cancellationToken);
    }

    /// <inheritdoc />
    public Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        Func<TResponse, Task<bool>> until,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload
    {
        ArgumentNullException.ThrowIfNull(until);
        return AwaitStepCoreAsync<TResponse>(name, trigger, payload => new ValueTask<bool>(until(payload)), timeout, cancellationToken);
    }

    /// <inheritdoc />
    public Task ReportProgressAsync(string message, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();

        // Replaces a report still waiting to be stored: the last message wins.
        Volatile.Write(ref _pendingProgress, message);
        if (!ProgressWriteIsDue())
            return Task.CompletedTask;

        // Asked again once the write has its turn: of several reports that found the interval over at
        // the same time and queued here, only the first still has a reason to rewrite the ledger — and
        // none has once a write in front took this report along.
        return SaveAsync(cancellationToken, prepare: () => Volatile.Read(ref _pendingProgress) is not null && ProgressWriteIsDue());
    }

    /// <summary>
    /// Refuses a name that the ledger cannot give back: a blank one, or one with half a surrogate pair in
    /// it (an emoji cut in the middle). The JSON the ledger is stored as holds U+FFFD in place of the
    /// half, so after a reload nothing is found under the name any more, and a step whose checkpoint is
    /// never found runs its body again on every replay. Flow ids and correlation ids are refused for the
    /// same reason.
    /// </summary>
    private static void ThrowIfUnusable(string name, string kind, [CallerArgumentExpression(nameof(name))] string? parameter = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name, parameter);
        if (PortableText.IndexOfIllFormedUtf16(name) is var half and >= 0)
        {
            throw new ArgumentException(
                $"{kind} '{DiagnosticText.EscapedExcerpt(name)}' has half of a surrogate pair at index {half}: an emoji or another character " +
                "outside the basic plane was cut in the middle. The ledger cannot store the half, so nothing would be found under this name " +
                "again. Cut the text between characters.",
                parameter);
        }
    }

    private bool ProgressWriteIsDue()
    {
        if (_options.ProgressPersistenceInterval <= TimeSpan.Zero)
            return true;

        var last = Volatile.Read(ref _lastPersistence);
        return last == NeverPersisted || _timeProvider.GetElapsedTime(last) >= _options.ProgressPersistenceInterval;
    }

    /// <inheritdoc />
    public TValue? GetValue<TValue>(string key)
    {
        ThrowIfSuspended();
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        return _state.Values is not null && _state.Values.TryGetValue(key, out var json)
            ? AsyncResponseJson.DeserializeFlowData<TValue>(json, out _)
            : default;
    }

    /// <inheritdoc />
    public Task SetValueAsync<TValue>(string key, TValue value, CancellationToken cancellationToken = default)
    {
        ThrowIfSuspended();
        ThrowIfUnusable(key, "Value key");
        var json = AsyncResponseJson.SerializeFlowData(value, out var fieldsLost);
        if (fieldsLost is not null)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId, Key: key, ValueType: typeof(TValue), Reason: fieldsLost),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} stores the value '{Key}' of type {ValueType} without its public fields, because JSON cannot write one of them ({Reason}). A value tuple keeps all its items in public fields.",
                    s.FlowId, s.Key, s.ValueType, s.Reason));
        }

        return SaveAsync(cancellationToken, prepare: () =>
        {
            // Copied inside the gate, from what the write in front left: overlapping calls keep each
            // other's values, and a reader outside the gate never sees a dictionary being changed.
            var values = _state.Values is { } current
                ? new Dictionary<string, string>(current, StringComparer.Ordinal)
                : new Dictionary<string, string>(StringComparer.Ordinal);
            values[key] = json;
            _state.Values = values;
            return true;
        });
    }

    /// <inheritdoc />
    public async Task<FlowState> AwaitChildFlowAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        string name,
        TInput input,
        string? flowId = null,
        bool failOnChildFailure = true,
        CancellationToken cancellationToken = default)
        where TFlow : class, IDurableFlow<TInput>
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(input);
        if (flowId is not null)
            ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        var requestedChildFlowId = flowId ?? $"{FlowId}:{name}";
        var breadcrumb = checkpoint.ChildFlowId;
        if (breadcrumb is not null && !string.Equals(breadcrumb, requestedChildFlowId, StringComparison.Ordinal))
        {
            throw new DurableFlowFailedException(
                $"Step '{name}' of flow '{FlowId}' is already bound to child flow id '{breadcrumb}', " +
                $"but this execution requested '{requestedChildFlowId}'. A durable step must keep the same child id on every replay.");
        }

        var childFlowId = breadcrumb ?? requestedChildFlowId;
        if (FlowStateConcurrency.FlowIdNotPortable(childFlowId) is { } rejection)
        {
            // Deterministic on every replay, so terminal rather than retriable: the composed id
            // can never become portable, and the constrained stores would reject the child row
            // anyway after a full budget of wasted redeliveries.
            throw new DurableFlowFailedException(
                $"Step '{name}' of flow '{FlowId}' composed a non-portable child flow id. {rejection}");
        }

        var inputJson = AsyncResponseJson.Serialize(input);
        if (checkpoint.Completed)
        {
            var completedChild = DeserializeResult<FlowState>(checkpoint.ResultJson)
                ?? throw new DurableFlowFailedException(
                    $"Completed child step '{name}' of flow '{FlowId}' has no child-state snapshot.");
            ThrowIfChildMismatched<TFlow, TInput>(completedChild, childFlowId, name, inputJson, completed: true);
            ThrowIfChildFailed(completedChild, failOnChildFailure);
            return completedChild;
        }

        // Settled before the child's ledger is created (see StepAsync).
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.ChildFlow).ConfigureAwait(false);

        // Both child reads are current (IFlowStateStore.LoadCurrentAsync). What they return is
        // validated and, when terminal, memoized into THIS parent's ledger — a write fenced by the
        // parent's revision and lease, neither of which covers the child's ledger. A lagging copy
        // under a reused child id showed the previous run: its failure was memoized and failed the
        // parent for good while the current child was still running (its success let the parent
        // go on without the child's result), and a copy bound to different work failed the
        // ownership check terminally. Every replay answered from that memo.
        var child = await AsEngineAsync(() => _store.LoadCurrentAsync(childFlowId, cancellationToken), cancellationToken).ConfigureAwait(false);
        if (child is null)
        {
            if (breadcrumb is not null)
            {
                // The breadcrumb is persisted only after the child state exists, so a missing child
                // here means its ledger expired (StateExpiry) or was deleted while this parent was
                // suspended. Its outcome is unknowable; re-running it blind would re-execute side
                // effects of a possibly-completed run. Fail deterministically instead.
                throw new DurableFlowFailedException(
                    $"Child flow '{childFlowId}' has no state (expired or deleted) while parent flow '{FlowId}' was waiting on step '{name}'. " +
                    "Its outcome is unknown, so it is not re-run automatically. Size DurableFlowOptions.StateExpiry beyond the longest child idle time, " +
                    "or start a new parent run to re-execute the work.");
            }

            // Before anything is created: this step is about to suspend the run (see ParkAsync).
            ThrowIfInTrigger();

            // Create the child BEFORE persisting the breadcrumb: "breadcrumb exists" must always
            // imply "child state existed", which keeps the expired-child check above sound. A crash
            // between the two writes is safe — the child id is deterministic, so the re-delivered
            // parent execution loads this child instead of re-creating it.
            //
            // The input is refused only here, where it would be stored: a parent already past this step, or
            // waiting for a child that an earlier version started, must not fail its replay over it.
            if (ValueTupleGuard.FindIn(typeof(TInput)) is { } tuple)
                throw new ArgumentException(ValueTupleGuard.Refusal($"The input of child flow '{typeof(TFlow).Name}' (step '{name}')", tuple), nameof(input));
            child = CreateChildState<TFlow, TInput>(childFlowId, name, inputJson);
            var fresh = child;
            bool created;
            try
            {
                created = await AsEngineAsync(
                    () => FlowStateConcurrency.TryCreateAsync(
                        _store,
                        childFlowId,
                        fresh,
                        _options.StateExpiry,
                        cancellationToken),
                    cancellationToken).ConfigureAwait(false);
            }
            catch (FlowStateTooLargeException)
            {
                // The input flow code passed is too large for the store: the step's own failure, and no
                // redelivery changes it.
                _engineFailure = null;
                throw;
            }

            if (created)
            {
                // Guarded: the child's ledger now exists. A throw here failed the attempt before the
                // breadcrumb below was persisted; the replay recovers (it loads the child), but a
                // persistent throw dead-lettered a parent whose child was created and never enqueued.
                SafeLog.Try(
                    (Logger: _logger, FlowId, ChildFlowId: childFlowId, Step: name),
                    static s => s.Logger.LogDebug("Flow {FlowId} started child flow {ChildFlowId} for step '{Step}'.", s.FlowId, s.ChildFlowId, s.Step));
            }
            else
            {
                child = await AsEngineAsync(
                    async () => await _store.LoadCurrentAsync(childFlowId, cancellationToken).ConfigureAwait(false)
                        ?? throw new InvalidOperationException($"Child flow '{childFlowId}' was created concurrently but could not be loaded."),
                    cancellationToken).ConfigureAwait(false);
                ThrowIfChildMismatched<TFlow, TInput>(child, childFlowId, name, inputJson);
            }
        }
        else
        {
            // A terminal child behind this step's own breadcrumb is a settled outcome whose
            // ownership the breadcrumb plus ParentFlowId/ParentStepName already prove: the parent's
            // normal wake-up must not fail over a rename or input edit made since the child ran.
            ThrowIfChildMismatched<TFlow, TInput>(
                child,
                childFlowId,
                name,
                inputJson,
                completed: breadcrumb is not null && child.Status is FlowRunStatus.Succeeded or FlowRunStatus.Failed);
        }

        if (breadcrumb is null)
        {
            await SaveAsync(cancellationToken, prepare: () =>
            {
                checkpoint.ChildFlowId = childFlowId;
                checkpoint.Faulted = false;
                checkpoint.Message = $"Waiting for child flow '{childFlowId}'.";
                return true;
            }).ConfigureAwait(false);
        }

        switch (child.Status)
        {
            // A terminal child snapshot is a settled outcome: memoize it uninterruptibly (local
            // and awaited-step parity) so a cancellation here cannot trip MarkLost on a healthy lease.
            // The caller gets the SNAPSHOT — the reduced shape the memo holds (no ambient Context,
            // nested child-step results elided) — on the first completion exactly as on every
            // replay, which reads it back from the memo above. Returning the loaded child here
            // handed the first execution a richer object than any re-execution would ever see, so
            // parent logic could branch differently (or fail) after a restart on a step it had
            // already completed; the whole point of the memo is that the two are indistinguishable.
            case FlowRunStatus.Succeeded:
            {
                var snapshotJson = FlowStateJson.SerializeSnapshot(child);
                await CompleteStepAsync(name, checkpoint, snapshotJson, CancellationToken.None, kind: DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                return MaterializeChildSnapshot(name, snapshotJson);
            }

            case FlowRunStatus.Failed:
            {
                checkpoint.Message = FlowLedgerText.Cap(child.LastMessage);
                var snapshotJson = FlowStateJson.SerializeSnapshot(child);
                await CompleteStepAsync(name, checkpoint, snapshotJson, CancellationToken.None, faulted: true, kind: DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                var snapshot = MaterializeChildSnapshot(name, snapshotJson);
                ThrowIfChildFailed(snapshot, failOnChildFailure);
                return snapshot;
            }

            default:
                await NotifyStepAsync(static (o, e) => o.OnStepWaitingAsync(e), name, DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                await SuspendForChildAsync(childFlowId, child, cancellationToken).ConfigureAwait(false);
                throw new InvalidOperationException("Unreachable.");
        }
    }

    private async Task<TResponse> AwaitStepCoreAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        Func<TResponse, ValueTask<bool>>? until,
        TimeSpan? timeout,
        CancellationToken cancellationToken) where TResponse : IAsyncResponsePayload
    {
        ThrowIfSuspended();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(trigger);

        using var active = EnterStep(name);
        var checkpoint = GetStep(name);
        if (checkpoint.Completed)
            return StoredResponse<TResponse>(name, checkpoint);

        // Re-attach when a previous execution already triggered this step and died waiting; start
        // fresh when there is no breadcrumb or the last attempt faulted (steps are idempotent).
        var reattach = checkpoint.PendingCorrelationId is not null && !checkpoint.Faulted;
        var correlationId = reattach
            ? checkpoint.PendingCorrelationId!
            : AsyncResponseContext.GenerateCorrelationId();
        var stepTimeout = timeout ?? _options.DefaultStepTimeout;
        // The window the ledger must outlive: the resolved step timeout, or — for a timeout-less
        // wait — the channel's declared default waiter timeout, which the channel arms on the
        // waiter below anyway. Null only when the channel declares nothing; such waits keep the
        // historical plain-TTL stamp and re-arm-in-full replays.
        var waitWindow = stepTimeout ?? _channelDefaultWaitTimeout;

        // Settled before the trigger, or before a re-attach adopts a recovered checkpoint's revision
        // (see StepAsync).
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Awaited, correlationId).ConfigureAwait(false);

        if (reattach && checkpoint.AwaitDeadlineUtc is { } awaitDeadline)
        {
            // The deadline persisted at the FIRST arm is the step's fault clock across
            // executions: a replay arms the REMAINDER, never a fresh full window. Recomputing the
            // window per attempt let every redelivery inside the timeout restart both the fault
            // clock and the ledger TTL from zero — a remote system that never answers produced a
            // run that neither completed nor alarmed, kept alive indefinitely.
            var remainingWindow = awaitDeadline - UtcNow;
            if (remainingWindow <= TimeSpan.Zero)
            {
                // The window elapsed while no execution was live. Recovery may have consumed the
                // response and completed the step in that gap — prefer its checkpoint over a
                // fault (same authority argument as the post-registration short-circuit below).
                if (await TryShortCircuitRecoveredCheckpointAsync(name, checkpoint, CancellationToken.None).ConfigureAwait(false))
                    return StoredResponse<TResponse>(name, checkpoint);

                // Settle exactly like the live timeout the waiter would have produced: the fault
                // is recorded so the next execution restarts the step fresh, and the exception
                // propagates as retriable for the transport's bounded redelivery.
                var timedOut = new TimeoutException(
                    $"Timed out waiting for response for correlationId {correlationId}: the await deadline {awaitDeadline:O} " +
                    "elapsed while no execution was live.");
                await SaveFaultAsync(checkpoint, timedOut).ConfigureAwait(false);
                await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
                throw timedOut;
            }

            stepTimeout = remainingWindow;
            waitWindow = remainingWindow;
        }

        // Once waits are being handed over, nobody listens here for the answer to a request that is only sent
        // now: a quick refusal would go past the flow and end the run. So the step is left to the next
        // process, by the wake-up of a hand-over alone, which costs the delivery no attempt. Once per run: where
        // a consumer goes on taking jobs during the stop the wake-up comes straight back, and left again it
        // would go round for as long as the stop takes.
        var nobodyListens = HandsWaitsOver && _handOverDue.IsCancellationRequested;
        if (nobodyListens && !reattach && _leftAtStop?.TryAdd(FlowId, true) != false)
        {
            await HandOverAtHostStopAsync(
                name,
                "start of step",
                UtcNow,
                $"Flow {FlowId} goes on with step '{name}' under a fresh delivery (host stop).",
                recordMessage: false,
                new OperationCanceledException(_hostStopping)).ConfigureAwait(false);
        }

        // Such a wake-up is handed back, and so is a wait taken up again on a host that is stopping, like a
        // timer reached there (see WaitInProcessAsync). Nothing is registered for it; what an earlier
        // execution registered takes the answer meanwhile. A step that has yet to send its request, and has
        // some of the moment left to wait, is not held up, unless its caller's token is cancelled along with
        // the host, when it could only fail.
        if (_hostStopping.IsCancellationRequested
            && (cancellationToken.IsCancellationRequested || nobodyListens || (reattach && HandsWaitsOver)))
        {
            throw Interrupt(new OperationCanceledException(_hostStopping));
        }

        var superseded = reattach ? await FindRegistrationsAsync(correlationId, name).ConfigureAwait(false) : null;
        var judge = JudgingUnderTheLease(until, name, correlationId);
        // With the request out, a channel that cannot take the wait up is no failure of the step.
        var waiter = reattach
            ? await AsEngineAsync(() => CreateWaiterAsync(correlationId, judge, stepTimeout, name), CancellationToken.None).ConfigureAwait(false)
            : await CreateWaiterAsync(correlationId, judge, stepTimeout, name).ConfigureAwait(false);
        var handsOver = HandsWaitsOver && waiter is IRecoveryRetainingWaiter;
        var triggerCompleted = reattach;
        // The stored step is pending on this correlation id and its request may be out: what the next
        // execution re-attaches to when this one ends without the answer (see EndWaitAsync).
        var answerOutstanding = reattach;
        var waitEnded = false;
        var notifyCompletion = false;
        try
        {
            // After the waiter's own registration has been stored: the answer is never without one.
            await RemoveRegistrationsAsync(correlationId, superseded, name).ConfigureAwait(false);

            if (reattach && await TryShortCircuitRecoveredCheckpointAsync(name, checkpoint, CancellationToken.None).ConfigureAwait(false))
            {
                // Lost-subscriber recovery checkpointed this step between our state load and the
                // waiter registration. Its wake-up delivery will find OUR lease alive and ack as
                // a duplicate, so nothing would ever wake the parked wait — take the checkpointed
                // result now instead of waiting out the full step timeout for a response that was
                // already consumed. (Recovery always checkpoints BEFORE enqueueing its wake-up,
                // so a completed persisted checkpoint here is authoritative.)
                answerOutstanding = false;
                return StoredResponse<TResponse>(name, checkpoint);
            }

            if (!reattach)
            {
                // Persist the breadcrumb AFTER the registration exists and BEFORE the send:
                // "breadcrumb persisted" therefore implies "someone is listening", so a crash on
                // either side of the send re-attaches (or times out and restarts the idempotent
                // step) — never a lost run, never a double-send.
                //
                // The fault clock survives crashes and redeliveries only through the deadline (see
                // the re-attach deadline branch above); null when the effective window is unknown,
                // and such waits keep the recompute-per-attempt behavior.
                DateTime? deadline = waitWindow is { } window ? UtcNow.Add(window) : null;
                Func<bool> breadcrumb = () =>
                {
                    checkpoint.PendingCorrelationId = correlationId;
                    checkpoint.PendingPayloadTypeFullName = typeof(TResponse).FullName;
                    checkpoint.Faulted = false;
                    checkpoint.Message = null;
                    checkpoint.AwaitDeadlineUtc = deadline;
                    return true;
                };

                // The ledger must outlive the wait it records, exactly as SaveForSleepAsync covers
                // a timer's sleep: with a wait window longer than StateExpiry, a plain-TTL stamp
                // expires the row (and with it the lease renewal's anchor) mid-wait — the lease is
                // marked lost against a row that no longer exists and the run is unrecoverable. A
                // wait whose window is unknown keeps the plain stamp: bounding open-ended idleness
                // is what StateExpiry is documented to do.
                if (deadline is { } armedUntil)
                    await SaveForSleepAsync(armedUntil, cancellationToken, prepare: breadcrumb).ConfigureAwait(false);
                else
                    await SaveAsync(cancellationToken, prepare: breadcrumb).ConfigureAwait(false);

                // From here on, not from the trigger's return: one that throws may have sent.
                answerOutstanding = true;
                active.Call.Triggering = name;
                try
                {
                    await trigger(correlationId).ConfigureAwait(false);
                }
                finally
                {
                    active.Call.Triggering = null;
                }

                triggerCompleted = true;
            }
            else
            {
                // Replayed execution re-attaching to an in-flight wait: the executor's
                // unconditional per-attempt save reset the ledger TTL to StateExpiry, so a wait
                // window longer than StateExpiry would out-live its own ledger and strand the
                // run mid-wait — re-extend to cover the wait, exactly as the fresh path above
                // and the timer path's replay branch do. With a persisted deadline the window is
                // the REMAINDER (shrunk above); a legacy ledger without one re-extends (and
                // re-arms) the full window — its fault clock restarts, the pre-deadline behavior.
                // A window-less re-attach keeps the plain stamp the executor already wrote.
                if (waitWindow is { } replayWindow)
                    await SaveForSleepAsync(checkpoint.AwaitDeadlineUtc ?? UtcNow.Add(replayWindow), cancellationToken).ConfigureAwait(false);

                SafeLog.Try(
                    (Logger: _logger, FlowId, Step: name, CorrelationId: correlationId),
                    static s =>
                    {
                        if (s.Logger.IsEnabled(LogLevel.Debug))
                        {
                            s.Logger.LogDebug(
                                "Flow {FlowId} step '{Step}' re-attaching to in-flight correlationId {CorrelationId}.",
                                s.FlowId, s.Step, s.CorrelationId);
                        }
                    });
            }

            bool arrived;
            try
            {
                await NotifyStepAsync(static (o, e) => o.OnStepWaitingAsync(e), name, DurableFlowStepKind.Awaited, correlationId).ConfigureAwait(false);

                WarnIfWaitOutlivesInFlightCeiling(name, waitWindow);
                arrived = await WaitForResponseAsync(name, checkpoint, waiter is IRecoveryRetainingWaiter, handsOver, waiter.ResponseTask, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                // On every exit, and before the outcome is checkpointed: from here on this execution
                // is running code again, whether or not flow code catches what the wait ended with.
                NotifyAwaitedStepWaitEnded(name);
            }

            if (!arrived)
            {
                // Recovery consumed the response and checkpointed it, so nothing is outstanding and
                // nothing is written here. The completion is still reported: this process reported the
                // step waiting, and recovery raised the event only where it ran.
                answerOutstanding = false;
                var recovered = StoredResponse<TResponse>(name, checkpoint);
                notifyCompletion = true;
                return recovered;
            }

            var response = await waiter.ResponseTask.ConfigureAwait(false);

            // Deliberately NOT the caller's token: once the response is claimed from the channel
            // it exists nowhere else, so the completion checkpoint must not be interruptible — a
            // cancellation here used to leave `pending` set with the response already consumed,
            // and the redelivered execution re-attached to a correlation id nothing could answer.
            await CompleteStepAsync(name, checkpoint, AsyncResponseJson.Serialize(response), CancellationToken.None, kind: DurableFlowStepKind.Awaited, correlationId: correlationId, notify: false).ConfigureAwait(false);
            notifyCompletion = true;
            return response;
        }
        catch (OperationCanceledException ex) when (triggerCompleted)
        {
            // SETTLE the handoff before deciding. A point-in-time IsCompletedSuccessfully check
            // raced the channel's dispatch: the response could win the task a moment after the
            // check, leaving a consumed response behind a still-pending ledger. Disposing the
            // waiter cancels its response task unless something already completed it (the channel
            // contract since the dispose-cancels fix), so after this await the task is TERMINAL
            // and the decision below is the race's single authoritative outcome.
            //
            // The caller's own token is what gives the wait up for good. Any other cancellation (the
            // lost lease, an observer's timeout) ends this execution only, and so does a host stop,
            // whichever token it reached first: flow code that passes ApplicationStopping along means
            // "stop here", and the next execution waits for the same answer.
            var keepsRegistration = answerOutstanding
                && (_lease.IsLost || _hostStopping.IsCancellationRequested || !cancellationToken.IsCancellationRequested);
            await EndWaitAsync(waiter, keepsRegistration, cancellationToken).ConfigureAwait(false);
            waitEnded = true;

            if (waiter.ResponseTask.IsCompletedSuccessfully)
            {
                // Delivery won the settlement: the channel claimed and acked that message — it
                // exists nowhere else, and re-attaching to its consumed correlation id would park
                // the run until the step timeout. The checkpoint therefore wins over the
                // cancellation: persist the received payload and return it; the caller's token
                // gets its say again at the next step boundary.
                var received = await SettleWonResponseAsync(name, checkpoint, waiter.ResponseTask.Result, correlationId, ex).ConfigureAwait(false);
                notifyCompletion = true;
                return received;
            }

            if (waiter.ResponseTask.IsFaulted)
            {
                // The wait FAULTED — a throwing Until predicate (possibly between the catch
                // filter and the settlement), or the disposal drain abandoning a wedged delivery
                // as AsyncResponseIndeterminateDeliveryException. Either way the message may be
                // consumed: restart the idempotent step fresh, exactly like the general fault
                // path below. The checkpoint records the fault's own message (not the
                // cancellation's) so the ledger says WHY the step restarts.
                var fault = waiter.ResponseTask.Exception?.GetBaseException() ?? ex;
                await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Fault: fault), answered: true).ConfigureAwait(false);
                _lease.ThrowIfLost(fault);
                if (keepsRegistration)
                    await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
                if (_hostStopping.IsCancellationRequested)
                    throw Interrupt(ex);
                throw;
            }

            // Nothing was delivered, so nothing is at risk: a lost lease is now just the takeover
            // signal it always was.
            _lease.ThrowIfLost(ex);

            if (_hostStopping.IsCancellationRequested)
            {
                // Nobody waits any more, and the registration is there for an answer that lands before
                // the next process does. The step keeps the deadline it was given at first, and the
                // ledger its last message, which may be the progress the remote system reported.
                if (handsOver)
                {
                    await HandOverAtHostStopAsync(
                        name,
                        "wait for the response to step",
                        checkpoint.AwaitDeadlineUtc ?? UtcNow,
                        $"Flow {FlowId} waiting for the response to step '{name}' (handed over to a fresh delivery at host stop).",
                        recordMessage: false,
                        ex).ConfigureAwait(false);
                }

                throw Interrupt(ex);
            }

            // Cancellation won the settlement (the task is now canceled; nothing was delivered).
            // WAIT-SIDE cancellation is infrastructure, not a step verdict: the channel cancels
            // in-flight waiters when it is disposed at host shutdown, and the caller's token
            // means "stop this execution", not "the step failed" — the remote operation is still
            // in flight. The persisted breadcrumb must survive untouched so the redelivered
            // execution RE-ATTACHES to the same correlation id; marking the checkpoint faulted
            // here turned every graceful shutdown mid-await into a fresh-correlation restart that
            // re-sent the remote request. (A response that never arrives still faults via the
            // step timeout.)
            //
            // The filter keeps this branch away from TRIGGER-thrown cancellation (an HttpClient
            // timeout surfaces as TaskCanceledException): the request may never have left the
            // process, so that case falls through to the fault path below and restarts fresh.
            throw;
        }
        catch (Exception ex)
        {
            var keepsRegistration = false;
            if (triggerCompleted)
            {
                // The remote request is in flight (or already answered). SETTLE the handoff
                // before deciding, exactly as the cancellation branch does: after this await the
                // response task is terminal and the decision below is authoritative.
                //
                // Unless the wait itself has failed (timed out, say, which restarts the step under a
                // new id below), the next execution re-attaches to it, lease lost or not, and an
                // answer that lands before it does needs the registration.
                keepsRegistration = answerOutstanding && (_lease.IsLost || !waiter.ResponseTask.IsFaulted);
                await EndWaitAsync(waiter, keepsRegistration, cancellationToken).ConfigureAwait(false);
                waitEnded = true;

                if (waiter.ResponseTask.IsCompletedSuccessfully)
                {
                    // The response was won. Task.WaitAsync hands back a completed task BEFORE it
                    // consults the token, so a lease lost in the same instant the response landed
                    // returns the payload and lands here (not in the cancellation branch) when the
                    // fenced completion save trips ThrowIfLost — and the clock-based check inside
                    // that save can trip on its own in the same window. Settled exactly as the
                    // cancellation branch settles it: without this the redelivered execution
                    // re-attached to a consumed correlation id, burned the step timeout, and
                    // re-sent the request.
                    var received = await SettleWonResponseAsync(name, checkpoint, waiter.ResponseTask.Result, correlationId, ex).ConfigureAwait(false);
                    notifyCompletion = true;
                    return received;
                }

                if (!waiter.ResponseTask.IsFaulted)
                {
                    // Nothing was delivered and the wait itself did not fault: the throw came from
                    // OUTSIDE the wait (a step observer, the logger, the replay branch's ledger
                    // re-extension) while the remote request was already sent. Marking the step
                    // faulted here made the redelivered execution mint a fresh correlation id and
                    // send the request AGAIN — the double-send the breadcrumb exists to prevent,
                    // and worse than a real crash, which leaves the breadcrumb intact. Keep it:
                    // the next execution re-attaches, or the persisted deadline faults it.
                    var message = FlowLedgerText.Describe(ex);
                    await SaveAsync(CancellationToken.None, cause: ex, prepare: () =>
                    {
                        checkpoint.Message = message;
                        return true;
                    }).ConfigureAwait(false);
                    throw;
                }
            }

            // Timeout, trigger failure (including trigger-thrown cancellation), or a faulted
            // wait: record it so the next execution restarts this step fresh instead of
            // re-attaching to a dead correlation id. The original failure rides along as `cause`
            // so a rejected save cannot displace it.
            if (triggerCompleted || !answerOutstanding || active.Call.TriggerRefused)
            {
                // Answered, or never sent: a breadcrumb whose save ended in an error may be in the ledger,
                // and one whose trigger was refused is there (see ThrowIfInTrigger).
                await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Fault: ex), answered: triggerCompleted).ConfigureAwait(false);
                _lease.ThrowIfLost(ex);
            }
            else
            {
                // The trigger failed. With the lease lost as well, its request may be on its way, and the
                // next execution re-attaches to it: nothing is recorded then.
                await SaveFaultAsync(checkpoint, ex).ConfigureAwait(false);
            }

            answerOutstanding = false;
            if (keepsRegistration)
                await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
            throw;
        }
        finally
        {
            // Unless a catch above has: the first dispose decides what becomes of the registration.
            if (!waitEnded)
                await EndWaitAsync(waiter, answerOutstanding && _lease.IsLost, cancellationToken).ConfigureAwait(false);

            // Notification is outside the response-settlement catches: an observer failure
            // must end this attempt after its durable checkpoint, not checkpoint and notify twice.
            if (notifyCompletion)
                await NotifyStepAsync(static (o, e) => o.OnStepCompletedAsync(e), name, DurableFlowStepKind.Awaited, correlationId, checkpoint.WakeAtUtc).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether a host stop ends the wait of an awaited step here, to hand it over to a fresh delivery like
    /// a timer's (see <see cref="WaitForResponseAsync"/>). That takes a recovery registration, which is
    /// what catches an answer that lands before the next process waits. And not on the in-memory
    /// transport: a wake-up in its queue comes straight back to this process and dies with it, while the
    /// wait has until the end of the drain for its answer.
    /// </summary>
    private bool HandsWaitsOver => _recoverableSubscriber is not null && _workerTransport is not InMemoryWorkerTransport;

    /// <summary>
    /// Ends this execution's wait: drains a delivery in flight, after which the response task is
    /// terminal, and unsubscribes. An ordinary dispose also deletes the wait's lost-subscriber recovery
    /// registration, which is wrong while the step is not over and only this execution is — its lease
    /// lost, or the attempt failed by something other than the wait. The breadcrumb stays pending then,
    /// and the next execution re-attaches to it, possibly long after (a flow-store outage has to end
    /// first). The registration stays armed for a response landing in between, exactly as it does when
    /// a process dies; deleted, the response found neither a subscriber nor a registration and was
    /// dropped, and the re-attached step waited out its deadline and sent the request again.
    /// </summary>
    /// <param name="waiter">The wait to end.</param>
    /// <param name="answerExpected">
    /// Whether the next execution would re-attach to this wait's correlation id for an answer that may
    /// still come. Kept without one — nothing was sent, the wait itself failed, or the run turns out to
    /// be over (<see cref="IsRunOverAsync"/>) — the registration would read as a stuck flow until it
    /// expired.
    /// </param>
    /// <param name="cancellationToken">The caller's. It ends the look at the ledger this can take, not the dispose.</param>
    private async ValueTask EndWaitAsync<TResponse>(IAsyncResponseWaiter<TResponse> waiter, bool answerExpected, CancellationToken cancellationToken)
        where TResponse : IAsyncResponsePayload
    {
        if (answerExpected
            && waiter is IRecoveryRetainingWaiter retaining
            && !await IsRunOverAsync(waiter.ResponseTask, cancellationToken).ConfigureAwait(false))
        {
            await retaining.DisposeKeepingRecoveryAsync().ConfigureAwait(false);
            return;
        }

        await waiter.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the run is over, for an execution that gives up a wait. A lost lease alone does not say:
    /// someone may have ended or deleted the run, or only suspended it or taken it over, or the store is
    /// down. So the ledger is asked, once per execution. Every doubt comes to "not over": a registration
    /// kept for nothing is reported as a stuck flow until it expires, one deleted too early loses the
    /// answer.
    /// <para>
    /// Only the end of this execution waits for that look. A response that arrives meanwhile, the
    /// caller's token and a host stop each cut it short, and a store that does not answer costs what it
    /// costs any call made from a wait (see <see cref="WaitForStoreAsync"/>).
    /// </para>
    /// </summary>
    private async ValueTask<bool> IsRunOverAsync(Task responseTask, CancellationToken cancellationToken)
    {
        if (_runOver is { } known)
            return known;

        // With the lease held, the run is this execution's own and goes on. A response that is here has
        // settled its registration already, and is waiting to be checkpointed.
        if (!_lease.IsLost || responseTask.IsCompletedSuccessfully)
            return false;

        var over = false;
        using var look = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _hostStopping);
        try
        {
            var read = _store.LoadCurrentAsync(FlowId, look.Token);
            var reading = WaitForStoreAsync(read, look.Token);
            if (!responseTask.IsCompleted && await Task.WhenAny(reading, responseTask).ConfigureAwait(false) != reading)
                look.Cancel();

            await reading.ConfigureAwait(false);
            over = await read.ConfigureAwait(false) is not { Status: FlowRunStatus.Running or FlowRunStatus.Suspended };
        }
        catch (Exception ex)
        {
            if (!look.IsCancellationRequested)
            {
                SafeLog.Try(
                    (Logger: _logger, Error: ex, FlowId),
                    static s => s.Logger.LogDebug(
                        s.Error,
                        "Flow {FlowId} lost its execution lease while a step waited for its response, and its ledger cannot be read; the step's recovery registration stays.",
                        s.FlowId));
            }
        }

        _runOver = over;
        return over;
    }

    /// <summary>
    /// <paramref name="until"/> as the channel gets it. To a channel, a predicate that throws has failed
    /// the wait: it faults the wait and deletes the recovery registration, which is right for a message
    /// the predicate cannot judge. A lost lease says nothing about the message, though, and a predicate
    /// that reports progress is often the first to run into it — its write is refused because someone
    /// suspended the run, or took it over, or because the store is down. Such a message counts as
    /// progress: the lost lease ends the wait, and the registration stays for the answer still to come
    /// (see <see cref="EndWaitAsync"/>).
    /// <para>
    /// Not covered: the answer itself, when the predicate fails this way on it. The channel has consumed
    /// it, as it had when the exception failed the wait, and the re-attached step waits out its deadline.
    /// </para>
    /// </summary>
    private Func<TResponse, ValueTask<bool>>? JudgingUnderTheLease<TResponse>(Func<TResponse, ValueTask<bool>>? until, string name, string correlationId)
    {
        if (until is null)
            return null;

        return async response =>
        {
            try
            {
                return await until(response).ConfigureAwait(false);
            }
            catch (Exception ex) when (_lease.IsLost)
            {
                // Declared, not only read off the clock: this message is gone, so the wait has to end.
                _lease.MarkLost();
                SafeLog.Try(
                    (Logger: _logger, Error: ex, FlowId, Step: name, CorrelationId: correlationId),
                    static s => s.Logger.LogWarning(
                        s.Error,
                        "Flow {FlowId} lost its execution lease while step '{Step}' was judging a message for correlationId {CorrelationId}, and the message is lost. If it was the answer, the step waits until its deadline before it sends its request again.",
                        s.FlowId, s.Step, s.CorrelationId));
                return false;
            }
        };
    }

    /// <summary>
    /// Records that an awaited step faulted, so the next execution restarts it fresh. The fault rides
    /// along as the save's cause, so a rejected save cannot displace it.
    /// </summary>
    private Task SaveFaultAsync(FlowStepState checkpoint, Exception fault)
    {
        var message = FlowLedgerText.Describe(fault);
        return SaveAsync(CancellationToken.None, cause: fault, prepare: () =>
        {
            checkpoint.Faulted = true;
            checkpoint.Message = message;
            return true;
        });
    }

    /// <summary>
    /// Records that an awaited step has failed (<see cref="SaveFaultAsync"/>), and makes sure of it, for a
    /// step that no answer is going to reach any more: the ledger may say that it waits for
    /// <paramref name="correlationId"/>, and the next execution would take that wait up until the step's
    /// timeout. So a record that the store does not take under the lease is offered again without it
    /// (<see cref="CheckpointReceivedWithoutLeaseAsync"/>).
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="checkpoint">Its in-memory checkpoint.</param>
    /// <param name="correlationId">The id it was to wait for.</param>
    /// <param name="failure">What it has failed with.</param>
    /// <param name="answered">
    /// <c>true</c> when the wait has failed, with something consumed like any response: the failure that the
    /// remote system reported, or a message that the predicate choked on. The record is its only trace, so
    /// it is offered until the store takes it, as a response is. Only close to the step's deadline, where a
    /// timeout ends up too, is that not worth holding the delivery for: the next execution restarts the step
    /// then by itself. <c>false</c> when the request was never sent: saving the breadcrumb ended in an error,
    /// which does not mean that the store has not applied it, or the trigger was refused
    /// (<see cref="ThrowIfInTrigger"/>). Only this execution knows then that nothing went out. With nothing in
    /// hand to keep, it makes one more attempt.
    /// </param>
    private async Task RecordStepFailureAsync(string name, FlowStepState checkpoint, string correlationId, HeldOutcome failure, bool answered)
    {
        try
        {
            await SaveFaultAsync(checkpoint, (failure.Fault ?? failure.Unstorable)!).ConfigureAwait(false);
        }
        catch (Exception refusal) when (_lease.IsLost
            && !(answered && failure.Unstorable is null && checkpoint.AwaitDeadlineUtc - UtcNow <= MaxHeldResponseRetryDelay))
        {
            SafeLog.Try(
                (Logger: _logger, Error: refusal, FlowId, Step: name),
                static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} could not record under the lease that step '{Step}' has failed; falling back to the lease-less checkpoint.", s.FlowId, s.Step));
            await CheckpointReceivedWithoutLeaseAsync(name, checkpoint, failure, correlationId, once: !answered).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// An awaited step holds its delivery for the whole wait, and — unlike a timer — it is NOT
    /// handed over to a fresh delivery at the in-process budget, only at host stop: every hop would
    /// take the wait up from the ledger again, with a registration to store and one to remove, and a
    /// response that lands in between would take the way through recovery. On a transport with an
    /// in-flight ceiling a wait longer than the budget can therefore outlive its delivery: the broker
    /// redelivers the job while this handler is still parked, and the copy contends on the execution
    /// lease this handler holds. That is configuration the operator can fix and should hear about —
    /// hence one warning per parked step. Judged against the TRANSPORT's half-ceiling, the budget its
    /// message names:
    /// <see cref="DurableFlowOptions.MaxInProcessParkDuration"/> shortens timer hops only, and
    /// comparing against it warned about a broker ceiling no such step could reach.
    /// </summary>
    private void WarnIfWaitOutlivesInFlightCeiling(string name, TimeSpan? waitWindow)
    {
        if (InFlightCeiling() is not { } ceiling
            || TransportParkBudget() is not { } budget
            || waitWindow <= budget)
        {
            return;
        }

        SafeLog.Try(
            (Logger: _logger, FlowId, Step: name, WaitWindow: waitWindow, Ceiling: ceiling, Budget: budget),
            static s => s.Logger.LogWarning(
            "Flow {FlowId} step '{Step}' waits in process for up to {WaitWindow} for its response, but the worker transport redelivers a job held longer than {InFlightCeiling} even while its handler is alive (in-process budget: {Budget}). Awaited steps are not handed over to a fresh delivery the way timers are, so a response slower than that is awaited under a delivery the broker has already handed to another consumer. Keep the step's timeout within the budget, raise the broker's ceiling, or poll with a durable timer between shorter awaited steps.",
            s.FlowId,
            s.Step,
            s.WaitWindow?.ToString() ?? "an unbounded time",
            s.Ceiling,
            s.Budget));
    }

    /// <summary>
    /// Checkpoints a response that WON the waiter's settlement while the attempt was already
    /// unwinding (a cancellation, or a throw from outside the wait). The one place this is done,
    /// because both unwinding branches need it and each was once fixed without the other.
    /// <para>
    /// The lease is checked AFTER settling, never before. Running ThrowIfLost first threw while
    /// the waiter still held a claimed, channel-acked response: the payload was dropped with no
    /// checkpoint and no re-publish, PendingCorrelationId stayed set, and the redelivered
    /// execution re-attached to a correlation id that could never be answered — one lost response
    /// plus one duplicate remote request. A lost lease cannot write lease-fenced, so the payload
    /// is persisted through the lease-less compare-and-swap the recovery path already uses; only
    /// then is the takeover signal raised, with <paramref name="cause"/> attached.
    /// </para>
    /// <para>
    /// A response that JSON cannot write back can never be stored, and the next one would be no different: the
    /// run ends, as for one that the store cannot take (<see cref="HeldOutcome.Unstorable"/>).
    /// </para>
    /// </summary>
    private async Task<TResponse> SettleWonResponseAsync<TResponse>(
        string name,
        FlowStepState checkpoint,
        TResponse received,
        string correlationId,
        Exception cause)
    {
        string resultJson;
        try
        {
            resultJson = AsyncResponseJson.Serialize(received);
        }
        catch (Exception unstorable)
        {
            await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Unstorable: unstorable), answered: true).ConfigureAwait(false);
            if (_endedRun is null)
                _lease.ThrowIfLost(unstorable);
            throw _endedRun ?? new DurableFlowFailedException(NeverStorable(name, unstorable), unstorable);
        }

        if (!_lease.IsLost)
        {
            try
            {
                await CompleteStepAsync(name, checkpoint, resultJson, CancellationToken.None, kind: DurableFlowStepKind.Awaited, correlationId: correlationId, notify: false).ConfigureAwait(false);
                return received;
            }
            catch (Exception saveFailure) when (_lease.IsLost)
            {
                // The lease lapsed (or the store refused the fenced write) between the check above and
                // this save — every failed fenced save marks it lost. Same rescue as above, or the
                // claimed response is dropped with the breadcrumb still pointing at a consumed id.
                // Guarded: a throwing logging provider must not skip the checkpoint below.
                SafeLog.Try(
                    (Logger: _logger, Error: saveFailure, FlowId, Step: name),
                    static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} step '{Step}' could not checkpoint its claimed response under the lease; falling back to the lease-less checkpoint.", s.FlowId, s.Step));
            }
        }

        await CheckpointReceivedWithoutLeaseAsync(name, checkpoint, new HeldOutcome(resultJson), correlationId, once: false).ConfigureAwait(false);
        if (_endedRun is not null)
            throw _endedRun;
        _lease.ThrowIfLost(cause);
        return received;
    }

    /// <summary>
    /// Re-reads the persisted step checkpoint after the re-attach waiter registration exists and,
    /// when recovery already completed the step, syncs the in-memory ledger so the caller can
    /// short-circuit. Best-effort: a store read failure logs and falls through to the normal wait
    /// (the behavior before this check existed) rather than faulting the step.
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="checkpoint">Its in-memory checkpoint, which takes the stored one's result over.</param>
    /// <param name="cancellationToken">
    /// Ends the look up to and including the read, with nothing adopted. What follows the read is not
    /// cut short: left half done, or done late, it would change the step under the flow code that runs next.
    /// </param>
    private async Task<bool> TryShortCircuitRecoveredCheckpointAsync(string name, FlowStepState checkpoint, CancellationToken cancellationToken)
    {
        try
        {
            // Under the ledger gate: this step's waiter already exists, so its predicate may be
            // storing progress right now, and a revision adopted beside that write would be the one
            // the write is about to move past.
            return await _lease.WithLedgerAsync(async () =>
            {
                // A current read: "not completed" is a decision nothing fences — a lagging copy (a
                // Cosmos session read behind the recovery's write) left the re-attached step waiting
                // out its whole deadline for a response recovery had already checkpointed. Bounded,
                // because it holds the gate every other write of this execution waits for.
                var read = _store.LoadCurrentAsync(FlowId, cancellationToken);
                await WaitForStoreAsync(read, cancellationToken).ConfigureAwait(false);
                var persisted = await read.ConfigureAwait(false);
                if (persisted?.Steps is null
                    || !persisted.Steps.TryGetValue(name, out var persistedStep)
                    || !persistedStep.Completed)
                {
                    return false;
                }

                // Adopt ONLY while the persisted run is still Running. The revision sync below makes
                // the next checkpoint's CAS succeed, so adopting the revision of a writer that ALSO
                // transitioned the run (RecoverAsync's escalation into FailAsync marking it Failed, an
                // operator parking it) would let this execution's next save write the stale in-memory
                // Status/LastMessage over that transition — resurrecting a terminally Failed run.
                // Falling through keeps the stale revision, so the next save loses the CAS and the
                // delivery abandons and retries: the documented outcome for losing a concurrent write.
                if (persisted.Status is not FlowRunStatus.Running)
                    return false;

                // Sync the ledger revision too: the recovery write that completed this step advanced
                // it, and a stale in-memory revision would fail the NEXT checkpoint's compare-and-swap
                // — aborting every execution that took this short-circuit as a phantom "concurrent
                // write" and forcing a pointless redelivery.
                _state.Revision = persisted.Revision;
                checkpoint.Completed = true;
                checkpoint.ResultJson = persistedStep.ResultJson;
                checkpoint.PendingCorrelationId = null;
                checkpoint.PendingPayloadTypeFullName = null;
                checkpoint.Faulted = false;
                checkpoint.Message = persistedStep.Message;
                checkpoint.CompletedAtUtc = persistedStep.CompletedAtUtc;
                MarkStepReturned(name);
                return true;
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException cut) when (cancellationToken.IsCancellationRequested && cut.CancellationToken == cancellationToken)
        {
            // Cut short by the wait it is part of (see LookAtLedgerAsync), which goes on from here.
            return false;
        }
        catch (Exception ex)
        {
            // Guarded: best-effort means falling through to the normal wait — a throwing logging
            // provider escaped this catch and failed the re-attach (or the deadline branch's fault).
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Flow {FlowId} step '{Step}' could not re-read its checkpoint before re-attaching; continuing with the normal wait.",
                    s.FlowId, s.Step));
            return false;
        }
    }

    /// <summary>
    /// The recovery registrations this run has under a step's correlation id. A process that died in the
    /// wait, or handed it over, leaves its registration behind for the answer. The next execution
    /// registers anew, and nothing took the old one away: it stayed until it expired, and a day later the
    /// recovery health check reported a stuck flow that had long finished. (An id derived from the step
    /// would replace the old registration by itself; but then an execution that has lost the run would,
    /// as it clears up, delete the registration of the one that has it.)
    /// <para>
    /// An execution that takes a wait up again asks before it registers, so its own is not among them.
    /// Only registrations with this run's own recovery callback count, whoever else may listen on the id.
    /// Best effort, like the removal: a leftover is a false alarm, not a loss.
    /// </para>
    /// </summary>
    private async Task<IReadOnlyCollection<Guid>?> FindRegistrationsAsync(string correlationId, string stepName)
    {
        if (_recoverableSubscriber is null || _recoveryStates is null)
            return null;

        try
        {
            if (_recoveryStates() is not { } store)
                return null;

            var stored = await BoundedCall.RunAsync(
                token => store.GetAllAsync(correlationId, token),
                RegistrationCallLimit,
                "Reading the step's recovery registrations",
                _lease.LostToken,
                _timeProvider).ConfigureAwait(false);
            List<Guid>? earlier = null;
            foreach (var registration in stored)
            {
                if (RecoversThisRun(registration.ResumeCallback))
                    (earlier ??= []).Add(registration.RegistrationId);
            }

            return earlier;
        }
        catch (Exception ex)
        {
            LogRegistrationsLeftBehind(ex, stepName, correlationId);
            return null;
        }
    }

    /// <summary>
    /// Clears away what is registered under an id on which its step has faulted: the step restarts under
    /// a new one, and no waiter is left to do it.
    /// </summary>
    private async Task RetireRegistrationsAsync(string correlationId, string stepName)
        => await RemoveRegistrationsAsync(
            correlationId,
            await FindRegistrationsAsync(correlationId, stepName).ConfigureAwait(false),
            stepName).ConfigureAwait(false);

    /// <summary>Removes what <see cref="FindRegistrationsAsync"/> found, once nothing depends on it any more.</summary>
    private async Task RemoveRegistrationsAsync(string correlationId, IReadOnlyCollection<Guid>? registrations, string stepName)
    {
        // An execution that has lost the run by now may be looking at the new holder's registration.
        if (registrations is not { Count: > 0 } || _lease.IsLost)
            return;

        try
        {
            await BoundedCall.RunAsync(
                async token =>
                {
                    var store = _recoveryStates!()!;
                    if (store is IRecoveryStateBatchDeletion batch)
                    {
                        await batch.TryDeleteManyAsync(correlationId, registrations, token).ConfigureAwait(false);
                        return;
                    }

                    foreach (var registration in registrations)
                        await store.TryDeleteAsync(correlationId, registration, token).ConfigureAwait(false);
                },
                RegistrationCallLimit,
                "Removing the step's earlier recovery registrations",
                _lease.LostToken,
                _timeProvider).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            LogRegistrationsLeftBehind(ex, stepName, correlationId);
        }
    }

    /// <summary>How long a wait that is being taken up lets the recovery store take over its old registrations.</summary>
    private static readonly TimeSpan RegistrationCallLimit = TimeSpan.FromSeconds(10);

    private void LogRegistrationsLeftBehind(Exception error, string stepName, string correlationId)
        => SafeLog.Try(
            (Logger: _logger, Error: error, FlowId, Step: stepName, CorrelationId: correlationId),
            static s => s.Logger.LogDebug(
                s.Error,
                "Flow {FlowId} could not clear away what earlier executions of step '{Step}' registered under correlationId {CorrelationId}; it expires by itself.",
                s.FlowId, s.Step, s.CorrelationId));

    /// <summary>
    /// Whether <paramref name="callback"/> is the one <see cref="CreateWaiterAsync"/> registers for this
    /// run. The flow id is a string in memory and a <see cref="JsonElement"/> once a store has kept it.
    /// </summary>
    private bool RecoversThisRun(ReflectionCallDto? callback)
        => callback is { MethodName: nameof(IDurableFlowExecutor.RecoverAsync), Params: [{ Placeholder: null, Value: { } flowId }, ..] }
            && string.Equals(callback.ServiceInterfaceFullName, typeof(IDurableFlowExecutor).FullName, StringComparison.Ordinal)
            && flowId switch
            {
                string text => string.Equals(text, FlowId, StringComparison.Ordinal),
                JsonElement { ValueKind: JsonValueKind.String } json => json.ValueEquals(FlowId),
                _ => false
            };

    private async Task<IAsyncResponseWaiter<TResponse>> CreateWaiterAsync<TResponse>(
        string correlationId,
        Func<TResponse, ValueTask<bool>>? until,
        TimeSpan? timeout,
        string stepName) where TResponse : IAsyncResponsePayload
    {
        if (_recoverableSubscriber is not null)
        {
            // The durable safety net: a response landing while no process is executing this flow
            // checkpoints the terminal payload and re-enqueues the run, or terminally fails it —
            // the same at-least-once, idempotency-required contract as hand-registered callbacks.
            var flowId = FlowId;
            Expression<Func<IDurableFlowExecutor, Task>> resume = executor => executor.RecoverAsync(
                flowId,
                Placeholder.Payload<TResponse>()!,
                Placeholder.CorrelationId());
            // Correlation-scoped like the resume target: a dead worker's registration outlives
            // the replacement's, so an unscoped failure let a late error for a superseded
            // correlation id terminally fail a run that was live on another one.
            Expression<Func<IDurableFlowExecutor, Task>> failure = executor => executor.FailAsync(
                flowId,
                Placeholder.Exception(),
                Placeholder.CorrelationId());

            return await _recoverableSubscriber.CreateRecoverableResponseWaiter(
                correlationId,
                CallbackExpressionConverter.ToReflectionCall(resume),
                CallbackExpressionConverter.ToReflectionCall(failure),
                until,
                timeout).ConfigureAwait(false);
        }

        SafeLog.Try(
            (Logger: _logger, FlowId, Step: stepName),
            static s =>
            {
                if (s.Logger.IsEnabled(LogLevel.Debug))
                {
                    s.Logger.LogDebug(
                        "Flow {FlowId} step '{Step}': the configured channel exposes no recoverable subscriber; lost-subscriber recovery is unavailable for this wait.",
                        s.FlowId, s.Step);
                }
            });

        return await _subscriber.CreateResponseWaiter(correlationId, until, timeout).ConfigureAwait(false);
    }

    private FlowState CreateChildState<TFlow, TInput>(string flowId, string parentStepName, string inputJson)
    {
        var now = UtcNow;
        return new FlowState
        {
            FlowId = flowId,
            FlowTypeName = typeof(TFlow).FullName,
            InputTypeName = typeof(TInput).FullName,
            InputJson = inputJson,
            Status = FlowRunStatus.Running,
            LastMessage = $"Child flow started by {FlowId}.",
            CreatedAtUtc = now,
            UpdatedAtUtc = now,
            ParentFlowId = FlowId,
            ParentStepName = parentStepName,
            Context = _propagation.Capture()
        };
    }

    private Task EnqueueChildAsync(string childFlowId)
    {
        var id = childFlowId;
        return _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id));
    }

    private async Task SuspendForChildAsync(string childFlowId, FlowState? child, CancellationToken cancellationToken)
    {
        // Persist the suspension BEFORE the child becomes runnable: once the child is enqueued it
        // can complete and re-execute this parent on another worker at any moment, and a save after
        // that point would clobber the re-execution's newer checkpoints with this stale snapshot.
        // The executor therefore does NOT save again on the suspension path.
        //
        // Cover the child's OWN park window, not just this parent's idle margin. A plain
        // StateExpiry save here (and the executor's per-attempt save above it) SHRANK a ledger the
        // child had already extended through ExtendAncestorLedgersAsync — and nothing re-extends
        // it while the child is parked in-process under a live lease, because that rescue enqueue
        // is acked as redundant and the child never replays. The parent's row then expired
        // mid-park and the child's completion wake-up found no state: the parent run, and every
        // step after this one, silently lost.
        await ParkAsync(
            ChildParkEndsUtc(child),
            $"Flow {FlowId} suspended waiting for child flow {childFlowId}.",
            () => EnqueueChildAsync(childFlowId),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// When the child's own persisted park ends — its pending timer wake or awaited deadline,
    /// whichever is furthest out. "Now" when the child is simply running, which leaves the plain
    /// StateExpiry behavior unchanged.
    /// </summary>
    private DateTime ChildParkEndsUtc(FlowState? child)
    {
        var now = UtcNow;
        if (child?.Steps is not { Count: > 0 } steps)
            return now;

        var furthest = now;
        foreach (var step in steps.Values)
        {
            if (step.Completed)
                continue;

            if (step.WakeAtUtc is { } wakeAt && wakeAt > furthest)
                furthest = wakeAt;

            if (step.AwaitDeadlineUtc is { } deadline && deadline > furthest)
                furthest = deadline;
        }

        return furthest;
    }

    /// <summary>Notes that the running step call returns the result of <paramref name="name"/>.</summary>
    private void MarkStepReturned(string name)
    {
        // The second only for a call whose caller has suppressed the flow of the execution context.
        var call = ActiveStepOwner.Value ?? Volatile.Read(ref _innermostStep)!;
        call.Returned = true;
        lock (_returnedSteps)
            _returnedSteps[name] = call;
    }

    /// <summary>
    /// Frees the names of the steps that returned inside <paramref name="failed"/>, a call that ends
    /// with an exception. Flow code may try that step again, and its body then calls the same steps
    /// again: they answer from their checkpoints, as they do in the next execution. Refused as used
    /// twice, they failed every retry before it reached the call that had failed.
    /// </summary>
    private void ForgetStepsInside(StepToken failed)
    {
        lock (_returnedSteps)
        {
            foreach (var (name, call) in _returnedSteps)
            {
                if (call.IsInside(failed))
                    _returnedSteps.Remove(name);
            }
        }
    }

    /// <summary>
    /// Marks a step call in flight for its whole duration. A flow body is sequential by contract
    /// and nothing here is thread-safe: two steps running at once (<c>Task.WhenAll</c> over two
    /// context calls) interleave their writes of one ledger and one revision counter, which used to
    /// surface — sometimes — as a rejected checkpoint blamed on a lost execution lease. A second
    /// call that starts while one is in flight fails immediately with the actual reason instead.
    /// A step called from INSIDE the innermost running step's own body is sequential and stays
    /// allowed, at any depth. Being inside SOME running step used to be enough, so two calls run
    /// in parallel inside one step's body (<c>StepAsync("outer", () =&gt; Task.WhenAll(...))</c>)
    /// both passed as "nested" and raced exactly as siblings at the top level do.
    /// </summary>
    private StepScope EnterStep(string name)
    {
        // Scoped to the calling step method: an async method's changes to the execution context
        // never flow back to its caller, so the caller never sees this call's token.
        //
        // Top level: nothing of this run is executing.
        var topLevel = new StepToken(parent: null);
        if (Interlocked.CompareExchange(ref _innermostStep, topLevel, null) is null)
        {
            ActiveStepOwner.Value = topLevel;
            return new StepScope(this, topLevel);
        }

        // Nested: made from inside the body of the call that is innermost right now. A token
        // flowing in from anywhere else — a sibling's parent, another execution's finished step
        // captured in an execution context — is never this run's innermost call.
        if (ActiveStepOwner.Value is { Done: false } current)
        {
            var nested = new StepToken(current);
            if (Interlocked.CompareExchange(ref _innermostStep, nested, current) == current)
            {
                ActiveStepOwner.Value = nested;
                return new StepScope(this, nested);
            }
        }

        throw new InvalidOperationException(
            $"Step '{name}' of flow '{FlowId}' was started while another step of the same run was still executing. A durable flow body runs " +
            "its steps sequentially — await each step before starting the next one (no Task.WhenAll over steps, not even inside a " +
            "step's body, and child flows and timers are steps too). Run parallel work inside one step's body, without starting steps in it.");
    }

    /// <summary>One step call in flight, and the call it is nested in.</summary>
    private sealed class StepToken(StepToken? parent)
    {
        public StepToken? Parent { get; } = parent;

        public volatile bool Done;

        /// <summary>Whether the call returned its step's result; one that has ended without it threw.</summary>
        public volatile bool Returned;

        /// <summary>The name of the awaited step whose trigger this call is running at the moment.</summary>
        public volatile string? Triggering;

        /// <summary>Whether that trigger was about to suspend the run (see <see cref="ThrowIfInTrigger"/>).</summary>
        public volatile bool TriggerRefused;

        /// <summary>Whether this call was made from the body of <paramref name="call"/>, at any depth.</summary>
        public bool IsInside(StepToken call)
        {
            for (var outer = Parent; outer is not null; outer = outer.Parent)
            {
                if (ReferenceEquals(outer, call))
                    return true;
            }

            return false;
        }
    }

    private readonly struct StepScope(DurableFlowContext owner, StepToken token) : IDisposable
    {
        public StepToken Call => token;

        public void Dispose()
        {
            if (!token.Returned)
                owner.ForgetStepsInside(token);

            token.Done = true;

            // Pop every finished call off the top: normally just this one, but a nested call that
            // outlived its parent (never awaited) leaves the finished parent beneath it.
            while (Volatile.Read(ref owner._innermostStep) is { Done: true } top)
                Interlocked.CompareExchange(ref owner._innermostStep, top.Parent, top);
        }
    }

    private void ThrowIfSuspended()
    {
        // A committed park first: it released the lease on purpose (see ParkAsync), so the lease
        // check below would misreport it as a takeover.
        if (_suspended is { } parked)
            throw new DurableFlowSuspendedException(parked);
        _lease.ThrowIfLost();
        // Before the failure: a hand-over at host stop that fails on an ancestor's ledger leaves both,
        // and the delivery is handed back.
        _interrupted?.Throw();
        _engineFailure?.Throw();
    }

    /// <summary>
    /// Runs a call that the engine makes on its own account while a step has yet to be decided: it reads
    /// or creates a child's ledger, keeps an ancestor's alive, settles a cancelled write of this run's, or
    /// takes a wait up again whose request is out. (A failed write of this run's own ledger costs the
    /// lease instead, which is just as final.) The failure of such a call says nothing about the step, but
    /// it reached flow code with the run still held, where the documented compensation took it for one: a
    /// healthy run was refunded and failed for good. So it is kept (<see cref="_engineFailure"/>), and the
    /// attempt ends as the retriable failure it is. A cancellation by the caller is not kept, nor is a run
    /// that fails by design (<see cref="DurableFlowFailedException"/>).
    /// </summary>
    private async Task<T> AsEngineAsync<T>(Func<Task<T>> call, CancellationToken cancellationToken)
    {
        try
        {
            return await call().ConfigureAwait(false);
        }
        catch (Exception ex) when (cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
        {
            // Judged by the token, not the type: some drivers report the caller's cancellation as an
            // error of their own, which would read as a failed step.
            throw new OperationCanceledException($"The call on behalf of durable flow '{FlowId}' was cancelled by its caller.", ex, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not (DurableFlowFailedException or DurableFlowLeaseLostException))
        {
            _engineFailure = ExceptionDispatchInfo.Capture(ex);
            throw;
        }
    }

    /// <summary>Settles a checkpoint that its caller cancelled mid-write, if there is one (see <see cref="FlowExecutionLease.ResolveUncertainSaveAsync"/>).</summary>
    private Task SettleUncertainSaveAsync()
    {
        var settled = _lease.ResolveUncertainSaveAsync(_state);
        return settled.IsCompletedSuccessfully
            ? Task.CompletedTask
            : AsEngineAsync(
                async () =>
                {
                    await settled.ConfigureAwait(false);
                    return true;
                },
                CancellationToken.None);
    }

    /// <summary>
    /// Reads a just-memoized child snapshot back through the SAME deserializer the replay branch
    /// uses, so the object handed to the first completion is bit-for-bit what every later
    /// execution receives.
    /// </summary>
    private FlowState MaterializeChildSnapshot(string stepName, string snapshotJson)
        => DeserializeResult<FlowState>(snapshotJson)
            ?? throw new DurableFlowFailedException(
                $"Completed child step '{stepName}' of flow '{FlowId}' has no child-state snapshot.");

    private static void ThrowIfChildFailed(FlowState child, bool failOnChildFailure)
    {
        if (failOnChildFailure && child.Status == FlowRunStatus.Failed)
            throw new DurableFlowFailedException($"Child flow '{child.FlowId}' failed: {child.LastMessage ?? "no message"}");
    }

    private void ThrowIfChildMismatched<TFlow, TInput>(
        FlowState child,
        string childFlowId,
        string stepName,
        string requestedInputJson,
        bool completed = false)
    {
        // A child id is owned by exactly one parent: the notification that resumes a suspended
        // parent follows the child's single ParentFlowId, so a second parent awaiting the same id
        // would suspend and never wake. Reject collisions loudly instead of parking forever.
        if (!string.Equals(child.ParentFlowId, FlowId, StringComparison.Ordinal))
        {
            var owner = child.ParentFlowId is null ? "a run not started by AwaitChildFlowAsync" : $"parent flow '{child.ParentFlowId}'";
            throw new DurableFlowFailedException(
                $"Step '{stepName}' of flow '{FlowId}' awaits child flow id '{childFlowId}', but that id belongs to {owner}. " +
                "Child flow ids are exclusive to the parent that started them — pass a flowId that is unique per parent run " +
                "(the default '{parentFlowId}:{stepName}' id is always safe).");
        }

        if (!string.Equals(child.FlowId, childFlowId, StringComparison.Ordinal)
            || !string.Equals(child.ParentStepName, stepName, StringComparison.Ordinal))
        {
            throw new DurableFlowFailedException(
                $"Child flow id '{childFlowId}' is bound to a different child step than '{stepName}' of parent flow '{FlowId}'. " +
                "A child id is exclusive to one parent step.");
        }

        // Type identity, not the ordinal string (TypeNameIdentity): a generic argument's assembly
        // version is part of FullName, and a deploy that moved it failed every parent whose child
        // was created before it.
        if (!TypeNameIdentity.Same(child.FlowTypeName, typeof(TFlow).FullName))
        {
            if (completed)
            {
                // The same settled-outcome rule as the input check below: ownership is proven by
                // the two checks above (the memo is this parent step's own), so a different type
                // name here is the child class renamed or moved since it finished — not an id
                // collision — and failing the parent would throw that outcome away.
                // Guarded: the memo is the settled outcome; a throwing logging provider must not turn
                // returning it into a failed (and, persistently, dead-lettered) replay.
                SafeLog.Try(
                    (Logger: _logger, FlowId, Step: stepName, ChildFlowId: childFlowId, Requested: typeof(TFlow).FullName, child.FlowTypeName),
                    static s => s.Logger.LogWarning(
                        "Flow {FlowId} step '{Step}' requested child flow {ChildFlowId} as {RequestedFlowType}, but the completed child ran as {PersistedFlowType}; returning the completed child's memoized outcome.",
                        s.FlowId, s.Step, s.ChildFlowId, s.Requested, AsyncResponseTypeResolution.DescribeForDiagnostics(s.FlowTypeName)));
                return;
            }

            throw new DurableFlowFailedException(
                $"Step '{stepName}' of flow '{FlowId}' awaits child flow id '{childFlowId}' as {typeof(TFlow).FullName}, " +
                $"but the persisted run is {AsyncResponseTypeResolution.DescribeForDiagnostics(child.FlowTypeName)}. The flowId collides with a different flow — use a unique child id.");
        }

        // The VALUE is compared, not the JSON shape the serializer happened to give it when the
        // child was created: a member added to TInput since (nulls and defaults are written) made
        // every in-flight parent's replay differ from its own persisted child and fail terminally.
        if (TypeNameIdentity.Same(child.InputTypeName, typeof(TInput).FullName)
            && FlowStateJson.InputEquivalent<TInput>(child.InputJson, requestedInputJson))
        {
            return;
        }

        if (completed)
        {
            // A completed step answers from its memo whatever the current arguments are — a
            // local step never re-reads its lambda, a timer never re-reads its delay. The child
            // finished (possibly weeks ago) and its outcome is settled; failing the PARENT
            // terminally over an input edit made since would throw that outcome away.
            // Guarded like the type-name warning above.
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: stepName, ChildFlowId: childFlowId),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} step '{Step}' requested child flow {ChildFlowId} with a different input type or value than the completed child ran with; returning the completed child's memoized outcome.",
                    s.FlowId, s.Step, s.ChildFlowId));
            return;
        }

        throw new DurableFlowFailedException(
            $"Step '{stepName}' of flow '{FlowId}' requested child flow id '{childFlowId}' with a different input " +
            "type or value than the persisted child. Replays must use semantically identical child input.");
    }

    private FlowStepState GetStep(string name)
    {
        // A name that already RETURNED in this execution is being used for a second step. The
        // checkpoint is keyed by name alone, so the second use would be answered from the first
        // one's memo: a step inside a loop ran its first iteration and silently skipped the rest,
        // returning iteration one's result every time. A step that THREW is not recorded, nor are the
        // steps inside it (see ForgetStepsInside), so retrying it under its name within one execution
        // keeps working.
        bool returned;
        lock (_returnedSteps)
            returned = _returnedSteps.ContainsKey(name);
        if (returned)
        {
            throw new InvalidOperationException(
                $"Step name '{name}' was already used in this execution of flow '{FlowId}'. Checkpoints are keyed by step name, so a second " +
                "step with the same name would be skipped and handed the first one's result. Give every step a unique name — inside a loop, " +
                "put the iteration key in it (for example $\"send-{item.Id}\").");
        }

        var steps = _state.Steps ??= new Dictionary<string, FlowStepState>(StringComparer.Ordinal);
        if (!steps.TryGetValue(name, out var step))
        {
            if (_options.MaxRetainedSteps is { } limit && steps.Count >= limit)
                throw new DurableFlowFailedException(
                    $"Flow '{FlowId}' cannot add step '{name}': its {limit}-step MaxRetainedSteps budget is exhausted. " +
                    "No side effects of this step were started. Partition the work into bounded child flows, or explicitly raise the budget after measuring checkpoint costs.");
            step = new FlowStepState();

            // Replaced, not added to in place: a progress or value write of this run may be
            // serializing the ledger on another thread right now.
            _state.Steps = new Dictionary<string, FlowStepState>(steps, StringComparer.Ordinal) { [name] = step };
        }
        else if (step.Completed)
        {
            // Every caller returns a completed step's memo straight away.
            MarkStepReturned(name);
        }

        return step;
    }

    private async Task CompleteStepAsync(
        string name,
        FlowStepState step,
        string? resultJson,
        CancellationToken cancellationToken,
        bool faulted = false,
        DurableFlowStepKind kind = DurableFlowStepKind.Local,
        string? correlationId = null,
        bool notify = true)
    {
        MarkStepReturned(name);
        await SaveAsync(
            cancellationToken,
            message: faulted ? $"Step '{name}' completed (child flow failed)." : $"Step '{name}' completed.",
            prepare: () =>
            {
                step.Completed = true;
                step.ResultJson = resultJson;
                step.PendingCorrelationId = null;
                // Cleared together with the breadcrumb on EVERY settlement path (the FlowState contract):
                // a stale declared-type name on a completed step would mislead the next recovery pass.
                step.PendingPayloadTypeFullName = null;
                // A memoized failed child keeps Faulted = true so operators can spot the failure on the
                // step itself instead of digging through ResultJson.
                step.Faulted = faulted;
                step.CompletedAtUtc = UtcNow;
                return true;
            }).ConfigureAwait(false);

        // Stateful static form: a capturing lambda would allocate its closure on every completion.
        SafeLog.Try(
            (Logger: _logger, FlowId, Step: name),
            static s =>
            {
                if (s.Logger.IsEnabled(LogLevel.Debug))
                    s.Logger.LogDebug("Flow {FlowId} step '{Step}' completed.", s.FlowId, s.Step);
            });

        if (notify)
            await NotifyStepAsync(static (o, e) => o.OnStepCompletedAsync(e), name, kind, correlationId, step.WakeAtUtc).ConfigureAwait(false);
    }

    /// <summary>
    /// Stores a response that was already claimed and acked by the channel when this execution's lease
    /// had ALREADY been lost — the one case where a lease-fenced write is impossible but the payload
    /// exists nowhere else. Uses the same lease-less compare-and-swap the recovery dispatcher uses, and
    /// re-reads the ledger so it mutates whatever the new owner wrote rather than clobbering it.
    /// <para>
    /// The usual reason for the lost lease is a store that is down for a moment, so a failed attempt is
    /// repeated, with growing gaps of at most <see cref="MaxHeldResponseRetryDelay"/>: until the response
    /// is stored, until the ledger shows that the step does not wait for this id any more, or until the
    /// step's own deadline, after which the next execution restarts the step whatever is stored now. A
    /// host stop gets one last attempt. Given up at the first failure, the response was gone although the
    /// store was back a moment later, and the step waited out its whole timeout for an id that had been
    /// answered.
    /// </para>
    /// <para>
    /// A response the store can never take (<see cref="CanNeverSucceed"/>) is not offered again. It ends the
    /// run instead: a restarted step would repeat a remote operation that has succeeded, and bring the same
    /// response, once per delivery. A step that has failed (<see cref="RecordStepFailureAsync"/>) is marked as
    /// faulted, and restarts. Both only while nobody else has written the ledger: an execution that has taken
    /// the run over may be waiting for the same id in good health.
    /// </para>
    /// <para>
    /// Fenced to THIS attempt, exactly as <c>DurableFlowExecutor.RecoverAsync</c> fences a recovered
    /// payload: the reloaded step must still be pending on <paramref name="correlationId"/> and the
    /// run must still be checkpointable. Losing the lease means a takeover may already have run —
    /// timed the breadcrumb out, re-triggered the step under a NEW correlation id, or failed the
    /// run — and a write keyed only on "step name, not completed" would complete the newer
    /// attempt's pending step with this attempt's stale response (revision CAS cannot catch it:
    /// the mutation deliberately targets the freshly loaded revision). A stale response is
    /// discarded with a warning; the newer attempt's own response is the one that counts.
    /// </para>
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="step">Its in-memory checkpoint, which takes the outcome over.</param>
    /// <param name="held">What there is to record.</param>
    /// <param name="correlationId">The id the step waits for.</param>
    /// <param name="once">Whether nothing was sent under the id. There is nothing in hand then, and one attempt is enough.</param>
    private async Task CheckpointReceivedWithoutLeaseAsync(
        string name,
        FlowStepState step,
        HeldOutcome held,
        string correlationId,
        bool once)
    {
        // One stamp for all attempts: it tells a write of this execution's from anybody else's.
        var completedAtUtc = UtcNow;
        var giveUpAtUtc = step.AwaitDeadlineUtc ?? FlowStateRetention.AddSaturating(completedAtUtc, _options.StateExpiry);
        var failures = 0;

        // The latest revision that this execution can have written: the one it knows, or one more with a
        // breadcrumb in doubt. (Its id was made here, so a ledger that has the id has taken that save.)
        var ownRevision = _state.Revision + (once ? 1 : 0);
        while (true)
        {
            // Asked before the attempt: a stop that comes while it runs still leaves the last one.
            var last = once || _hostStopping.IsCancellationRequested;
            try
            {
                var write = await BoundedCall.RunAsync(
                    token => WriteHeldOutcomeAsync(name, held, ownRevision, correlationId, completedAtUtc, token),
                    last ? LastHeldResponseWriteLimit : HeldResponseWriteLimit,
                    "Storing the outcome of an awaited step",
                    last ? CancellationToken.None : _hostStopping,
                    _timeProvider).ConfigureAwait(false);

                if (write.Written is { } written)
                    WarnIfWriteCrossedLedgerWarning(_logger, _options, written, write.SizeBefore);
                if (write.Stored)
                    AdoptHeldOutcome(name, step, held, correlationId, completedAtUtc);
                else
                    LogHeldOutcomeDropped(name, correlationId, write.Refusal, isResponse: held.Fault is null);
                return;
            }
            catch (Exception ex) when (held.ResultJson is not null && CanNeverSucceed(ex))
            {
                held = new HeldOutcome(Unstorable: ex);
                continue;
            }
            catch (Exception ex)
            {
                if (last || UtcNow >= giveUpAtUtc || CanNeverSucceed(ex))
                {
                    LogHeldOutcomeLost(held.Unstorable ?? ex, name, correlationId, giveUpAtUtc, isResponse: held.Fault is null, once);
                    return;
                }

                // The first failure is worth a warning, not one line per attempt of a long outage.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, FlowId, Step: name, CorrelationId: correlationId, First: failures++ == 0),
                    static s => s.Logger.Log(
                        s.First ? LogLevel.Warning : LogLevel.Debug,
                        s.Error,
                        "Flow {FlowId} holds a response for step '{Step}' (correlationId {CorrelationId}) that the flow store did not take; trying again until it is stored or the step's time is up.",
                        s.FlowId, s.Step, s.CorrelationId));
            }

            await EngineGuardTimers.Delay(
                AsyncResponseRetry.Backoff(failures, HeldResponseRetryBaseDelay, MaxHeldResponseRetryDelay),
                _timeProvider,
                _hostStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private static readonly TimeSpan HeldResponseRetryBaseDelay = TimeSpan.FromMilliseconds(250);

    /// <summary>The longest gap between two attempts to store a response that this execution holds.</summary>
    private static readonly TimeSpan MaxHeldResponseRetryDelay = TimeSpan.FromSeconds(10);

    /// <summary>The time limit of one attempt, against a store that never answers.</summary>
    private static readonly TimeSpan HeldResponseWriteLimit = FlowExecutionLease.DisposeJoinLimit;

    /// <summary>The time limit of the last attempt, which a stopping host waits for.</summary>
    private static readonly TimeSpan LastHeldResponseWriteLimit = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Whether a write that failed like this fails every time: the ledger would be too large or cannot be
    /// read by this build, or the store rejects what it is given. Not that something has been disposed: a
    /// driver says so of a server that leaves a cluster, too, and a store that is really gone goes with a
    /// stopping host.
    /// </summary>
    private static bool CanNeverSucceed(Exception ex)
        => ex is FlowStateTooLargeException or FlowStateUnreadableException or ArgumentException;

    /// <summary>What an execution that has lost its lease has to record for an awaited step. One of the three is set.</summary>
    /// <param name="ResultJson">The response, as the ledger stores it.</param>
    /// <param name="Fault">What the step has failed with. It is marked as faulted, and restarts.</param>
    /// <param name="Unstorable">Why the response can never be stored. That ends the run.</param>
    internal sealed record HeldOutcome(string? ResultJson = null, Exception? Fault = null, Exception? Unstorable = null);

    /// <summary>
    /// What the ledger of a run says that has ended because the response to <paramref name="step"/> can never
    /// be stored.
    /// </summary>
    internal static string NeverStorable(string step, Exception reason)
        => FlowLedgerText.Cap(
            // The store's own words for the reason: a limit that is not its option's, like MySQL's, says how it is lifted.
            $"Step '{step}' has received a response that can never be stored. The run ends here, because sending the request again would " +
            $"repeat the remote operation and bring the same response. {FlowLedgerText.Describe(reason)}");

    /// <summary>What one attempt to store a held response came to.</summary>
    /// <param name="Stored">Whether the ledger holds it (or, for one that cannot be stored, the mark) now.</param>
    /// <param name="Written">The ledger as this attempt wrote it, or <c>null</c> when it wrote nothing.</param>
    /// <param name="SizeBefore">The ledger's size before that write.</param>
    /// <param name="Refusal">Why the response is of no use any more, when it is not stored.</param>
    private sealed record HeldResponseWrite(bool Stored, FlowState? Written, long SizeBefore, string? Refusal);

    /// <summary>
    /// One attempt to record <paramref name="held"/>; anything but a response only up to
    /// <paramref name="ownRevision"/> of the ledger. All it changes is its own: an attempt that was given up
    /// on may still be running beside the next one.
    /// </summary>
    private async Task<HeldResponseWrite> WriteHeldOutcomeAsync(
        string name,
        HeldOutcome held,
        long ownRevision,
        string correlationId,
        DateTime completedAtUtc,
        CancellationToken cancellationToken)
    {
        using var outside = LeaveAmbientTransaction();
        var stored = false;
        FlowState? written = null;
        long sizeBefore = 0;
        string? refusal = null;

        bool Apply(FlowState state)
        {
            stored = false;
            written = null;
            refusal = null;

            // Same eligibility as RecoverAsync: Suspended runs still take the checkpoint
            // (an operator parked the run; the payload exists nowhere else and un-parking
            // replays from it), terminal runs never do.
            if (state.Status is not (FlowRunStatus.Running or FlowRunStatus.Suspended))
            {
                refusal = $"the run is {state.Status}";
                return false;
            }

            if (state.Steps is not { } steps || !steps.TryGetValue(name, out var current))
            {
                refusal = "the step no longer exists in the ledger";
                return false;
            }

            if (current.Completed)
            {
                // An earlier attempt whose reply was lost may have written this.
                stored = current.CompletedAtUtc == completedAtUtc && string.Equals(current.ResultJson, held.ResultJson, StringComparison.Ordinal);
                refusal = "the step is already completed";
                return false;
            }

            if (!IsAwaitingResponse(current, correlationId))
            {
                // Faulted on this id is what the mark is for, whoever set it.
                stored = held.Fault is not null && current.Faulted && string.Equals(current.PendingCorrelationId, correlationId, StringComparison.Ordinal);
                refusal = current.PendingCorrelationId is null
                    ? "the step is no longer pending on any correlation id"
                    : !string.Equals(current.PendingCorrelationId, correlationId, StringComparison.Ordinal)
                        ? "the step is pending on a newer correlation id (a takeover re-triggered it)"
                        : "the step faulted on this correlation id (a takeover timed it out), so it restarts fresh and flow code may already have acted on the fault";
                return false;
            }

            if (held.ResultJson is null && state.Revision > ownRevision)
            {
                refusal = "another execution has the run by now";
                return false;
            }

            sizeBefore = FlowStateSize.Take(state);
            if (held.ResultJson is not null)
            {
                current.Completed = true;
                current.ResultJson = held.ResultJson;
                current.PendingCorrelationId = null;
                current.PendingPayloadTypeFullName = null;
                current.Faulted = false;
                current.CompletedAtUtc = completedAtUtc;
                state.LastMessage = $"Step '{name}' completed (checkpointed after the execution lease was lost).";
            }
            else if (held.Fault is { } fault)
            {
                current.Faulted = true;
                current.Message = FlowLedgerText.Describe(fault);
                state.LastMessage = $"Step '{name}' failed and restarts.";
            }
            else
            {
                current.Faulted = true;
                current.Message = "Its response can never be stored.";
                state.Status = FlowRunStatus.Failed;
                state.LastMessage = NeverStorable(name, held.Unstorable!);
            }

            stored = true;
            written = state;
            return true;
        }

        var found = await FlowStateConcurrency.MutateAsync(_store, FlowId, _options.StateExpiry, _timeProvider, Apply, cancellationToken).ConfigureAwait(false);

        // To let the response go writes nothing, so no fence corrects a stale read behind it: looked at
        // again, currently, as RecoverAsync does.
        if (found && !stored)
        {
            found = await FlowStateConcurrency.MutateAsync(
                new CurrentReadFlowStateStore(_store), FlowId, _options.StateExpiry, _timeProvider, Apply, cancellationToken).ConfigureAwait(false);
        }

        return new HeldResponseWrite(found && stored, written, sizeBefore, found ? refusal : "the ledger no longer exists");
    }

    // What becomes of a held response is logged guarded: a throwing logging provider must neither hide the
    // takeover signal the caller raises next nor keep the in-memory checkpoint from following the stored one.

    private void LogHeldOutcomeLost(Exception error, string name, string correlationId, DateTime waitsUntilUtc, bool isResponse, bool once)
    {
        if (isResponse)
        {
            SafeLog.Try(() => _logger.LogError(
                error,
                "Flow {FlowId} could not store the response it had received for step '{Step}' (correlationId {CorrelationId}), and it is lost. The step goes on waiting for that id until {Deadline:O}; only then is its request sent again.",
                FlowId,
                name,
                correlationId,
                waitsUntilUtc));
            return;
        }

        // A breadcrumb that could not be saved is mostly not there, and then nothing waits.
        SafeLog.Try(() => _logger.Log(
            once ? LogLevel.Warning : LogLevel.Error,
            error,
            "Flow {FlowId} could not record that step '{Step}' has failed (correlationId {CorrelationId}). If the ledger shows it waiting for that id, it goes on waiting until {Deadline:O}; only then is its request sent again.",
            FlowId,
            name,
            correlationId,
            waitsUntilUtc));
    }

    private void LogHeldOutcomeDropped(string name, string correlationId, string? reason, bool isResponse)
    {
        if (isResponse)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "Flow {FlowId} lost its execution lease while step '{Step}' held a claimed response for correlationId {CorrelationId}; the response was discarded because {Reason}.",
                FlowId,
                name,
                correlationId,
                reason));
            return;
        }

        SafeLog.Try(() => _logger.LogDebug(
            "Flow {FlowId} did not record without its execution lease that step '{Step}' has failed (correlationId {CorrelationId}), because {Reason}.",
            FlowId,
            name,
            correlationId,
            reason));
    }

    /// <summary>Says what has been recorded without the lease, and brings the in-memory checkpoint in line.</summary>
    private void AdoptHeldOutcome(string name, FlowStepState step, HeldOutcome held, string correlationId, DateTime completedAtUtc)
    {
        if (held.ResultJson is { } resultJson)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "Flow {FlowId} lost its execution lease while step '{Step}' held a claimed response for correlationId {CorrelationId}; the response was checkpointed without the lease so the takeover resumes from it.",
                FlowId,
                name,
                correlationId));
            step.Completed = true;
            step.ResultJson = resultJson;
            step.PendingCorrelationId = null;
            step.PendingPayloadTypeFullName = null;
            step.CompletedAtUtc = completedAtUtc;
            return;
        }

        step.Faulted = true;
        if (held.Fault is { } fault)
        {
            SafeLog.Try(() => _logger.LogWarning(
                fault,
                "Flow {FlowId} lost its execution lease before it could record that step '{Step}' had failed (correlationId {CorrelationId}); the step was marked as faulted without the lease, so the next execution sends its request again.",
                FlowId,
                name,
                correlationId));
            return;
        }

        _endedRun = new DurableFlowFailedException(NeverStorable(name, held.Unstorable!), held.Unstorable!);
        SafeLog.Try(() => _logger.LogError(
            held.Unstorable,
            "Flow {FlowId} has received a response for step '{Step}' (correlationId {CorrelationId}) that can never be stored. The run ends as failed: sending the request again would repeat the remote operation and bring the same response.",
            FlowId,
            name,
            correlationId));
    }

    /// <summary>
    /// Called by the executor when the flow body returned normally, before it marks the run
    /// Succeeded. Only a swallowed failure is surfaced here; a throttled progress report is NOT
    /// flushed — the executor's terminal save overwrites <see cref="FlowState.LastMessage"/> the
    /// next moment, so writing the whole ledger for it first was a wasted store write per run.
    /// </summary>
    internal Task FlushProgressAsync()
    {
        // The body returned normally although host stop interrupted a wait and flow code swallowed the
        // throw: the wait is unfinished, so the executor must not mark the run Succeeded. The
        // interruption surfaces here, where the executor awaits the body's outcome.
        if (_interrupted is { } interrupted)
            return Task.FromException(interrupted.SourceException);

        // Likewise a swallowed park that failed, or another failure of the engine's own work: the step
        // it left is undecided.
        if (_engineFailure is { } failure)
            return Task.FromException(failure.SourceException);

        return Task.CompletedTask;
    }

    /// <summary>
    /// The one way this context writes its ledger. Overlapping calls take turns
    /// (<see cref="FlowExecutionLease.SaveAsync"/>), and everything a write changes is changed when it
    /// has its turn: no other write can then serialize half of it, or be judged against a revision
    /// this one is still moving.
    /// </summary>
    /// <param name="cancellationToken">Cancels the wait for the turn, and the write.</param>
    /// <param name="cause">The failure this checkpoint records.</param>
    /// <param name="ttl">How long the store keeps the ledger; the plain idle expiry when omitted.</param>
    /// <param name="message">The run's new <see cref="FlowState.LastMessage"/>; a pending progress report when omitted.</param>
    /// <param name="prepare">Applies the caller's changes to the ledger; <c>false</c> writes nothing after all.</param>
    private async Task SaveAsync(
        CancellationToken cancellationToken,
        Exception? cause = null,
        TimeSpan? ttl = null,
        string? message = null,
        Func<bool>? prepare = null)
    {
        string? progress = null;
        bool written;
        try
        {
            written = await _lease.SaveAsync(_state, ttl ?? _options.StateExpiry, cancellationToken, cause, () =>
            {
                if (prepare is not null && !prepare())
                    return false;

                progress = Interlocked.Exchange(ref _pendingProgress, null);
                if ((message ?? progress) is { } text)
                    _state.LastMessage = text;

                Volatile.Write(ref _lastPersistence, _timeProvider.GetTimestamp());
                return true;
            }).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (progress is not null)
        {
            // The caller cancelled this write and it may not have landed, so the report it took along
            // is pending again, unless a newer one is. (Every other failure loses the lease, and with
            // it this execution.)
            Interlocked.CompareExchange(ref _pendingProgress, progress, null);
            throw;
        }

        if (written)
            WarnIfLedgerLarge();
    }

    /// <summary>
    /// The first ledger size this execution warns at: the configured threshold on the run's first
    /// execution (the executor counts it before building the context) — or, on a later one, the
    /// next doubling above the ledger's current size. Every wake-up builds a fresh context, and
    /// starting each one at the bare threshold warned again on the first save of every execution of
    /// a run that was already large (a parent awaiting 200 children logged about 200 warnings), where
    /// the option promises one per doubling over the run. The first execution keeps the bare
    /// threshold because no earlier one can have warned: seeding it at a doubling too meant a ledger
    /// that started past the threshold never logged its first crossing. A crossing made between
    /// executions, by a write outside any context's saves, is warned by that write
    /// (<see cref="WarnIfWriteCrossedLedgerWarning"/>).
    /// </summary>
    private static long InitialLedgerWarningSize(long? threshold, FlowState state)
    {
        if (threshold is not { } next)
            return long.MaxValue;

        if (state.Attempts <= 1)
            return next;

        return NextLedgerWarningBand(next, FlowStateSize.Take(state));
    }

    /// <summary>The first doubling of <paramref name="threshold"/> above <paramref name="estimate"/>, saturating.</summary>
    private static long NextLedgerWarningBand(long threshold, long estimate)
    {
        var next = threshold;
        while (next <= estimate)
        {
            if (next > long.MaxValue / 2)
                return long.MaxValue - 1;
            next *= 2;
        }

        return next;
    }

    /// <summary>
    /// The growth warning for a ledger write made outside a context's own saves: a lease-less
    /// checkpoint (a recovered response, a response won after the lease was lost). The next
    /// execution seeds its first warning at the
    /// next doubling above the ledger's size (see <see cref="InitialLedgerWarningSize"/>), so a
    /// crossing such a write makes is logged here or never: when the write took the estimate from
    /// below a doubling of the threshold to at or past it.
    /// </summary>
    internal static void WarnIfWriteCrossedLedgerWarning(ILogger logger, DurableFlowOptions options, FlowState written, long sizeBefore)
    {
        if (options.EffectiveLedgerSizeWarningBytes is not { } threshold)
            return;

        // Guarded here rather than by each caller: every caller runs this right after a durable
        // write (a recovered or lease-less checkpoint) and before the work that must follow it —
        // the step-completed event, the run's wake-up — which a throwing logging provider skipped.
        var size = FlowStateSize.Take(written);
        if (size >= NextLedgerWarningBand(threshold, sizeBefore))
        {
            SafeLog.Try(
                (Logger: logger, State: written, Size: size, Threshold: threshold),
                static s => LogLedgerLarge(s.Logger, s.State, s.Size, s.Threshold));
        }
    }

    /// <summary>
    /// The growth warning for the executor's own save of this execution's ledger — a retriable
    /// failure's message — judged exactly like this context's saves: against the band seeded from
    /// the ledger as this execution loaded it (see <see cref="InitialLedgerWarningSize"/>) and
    /// raised by every warning since. A crossing only that message makes is warned once, by the
    /// attempt that first persists it; a redelivery that fails the same way writes the same message
    /// back and loads a ledger already that large, so it does not repeat the warning. Measuring the
    /// crossing from the in-memory ledger before that save instead re-warned on every redelivery
    /// whose progress report had shortened the message in between.
    /// </summary>
    internal void WarnIfLedgerLargeAfterExecutorSave() => WarnIfLedgerLarge();

    /// <summary>
    /// Every checkpoint rewrites the whole ledger, so a run whose steps retain sizeable results
    /// pays a persistence cost that grows with each completed step (about N²/2 step-results
    /// serialized over a run of N similar steps) until it hits the store's hard cap. The
    /// <see cref="DurableFlowOptions.LedgerSizeWarningBytes"/> threshold turns that curve into an
    /// early operator signal: one warning when it is first crossed, another at each doubling.
    /// </summary>
    private void WarnIfLedgerLarge()
    {
        if (_nextLedgerSizeWarning == long.MaxValue)
            return;

        // The size the store measured for the write that just happened (see FlowStateSize) — the
        // same bytes its MaxStateBytes cap judges, so the warning fires before the cap does.
        var size = FlowStateSize.Take(_state);
        if (size < _nextLedgerSizeWarning)
            return;

        // Advance first and log guarded: this runs after the durable write, so a throwing logging
        // provider must neither fail the committed save nor re-warn (and re-throw) on every later one.
        // Next warning at the next doubling of the CURRENT size (a single huge result may have
        // skipped several thresholds at once), saturating instead of overflowing.
        _nextLedgerSizeWarning = size > long.MaxValue / 2 ? long.MaxValue - 1 : size * 2;
        SafeLog.Try(
            (Logger: _logger, State: _state, Size: size, Threshold: _options.EffectiveLedgerSizeWarningBytes),
            static s => LogLedgerLarge(s.Logger, s.State, s.Size, s.Threshold));
    }

    private static void LogLedgerLarge(ILogger logger, FlowState state, long estimate, long? threshold)
        => logger.LogWarning(
            "Durable flow {FlowId} ledger is roughly {LedgerBytes} bytes over {StepCount} step(s), past the {Threshold}-byte LedgerSizeWarningBytes threshold. Every checkpoint rewrites the whole ledger, so persistence cost now grows with each completed step and the store's MaxStateBytes cap is the hard limit. Keep step results small (persist large data yourself and pass references) or partition a long history into child flows.",
            state.FlowId,
            estimate,
            state.Steps?.Count ?? 0,
            threshold);

    /// <summary>
    /// The awaited step's wait: ended by the response, the caller's token, lease loss, or, with
    /// <paramref name="endsAtHostStop"/>, a moment after the host has begun to stop (see
    /// <see cref="DurableFlowExecutor.HandOverDue"/>). The caller then hands the wait over to a fresh
    /// delivery, like a timer's (<see cref="HandOverAtHostStopAsync"/>). Held until the process died instead, the delivery
    /// came back as a failed attempt at every deploy, and a step that outlived as many deploys as the
    /// transport allows attempts lost the run's only wake-up: its timeout never fired.
    /// <para>
    /// Without <paramref name="endsAtHostStop"/> the wait goes on until the channel shuts down: nothing
    /// would catch an answer that lands after it (see <see cref="HandsWaitsOver"/>), so giving it up early
    /// could only lose one.
    /// </para>
    /// <para>
    /// The answer can also turn up in the ledger. A channel that cannot reach this process for a moment
    /// (a dropped connection) hands the response to lost-subscriber recovery in another one. That
    /// checkpoints the step and publishes a wake-up, which finds this execution's lease alive and is
    /// acknowledged as a duplicate. Nothing else would end this wait before the step's timeout, so it
    /// looks at the persisted ledger now and then (<see cref="LookAtLedgerAsync"/>): first after
    /// <see cref="FirstLedgerLook"/>, then at growing gaps.
    /// </para>
    /// </summary>
    /// <returns>
    /// <c>true</c> once <paramref name="responseTask"/> has delivered the response; <c>false</c> when the
    /// ledger had it, and <paramref name="checkpoint"/> now does.
    /// </returns>
    private async Task<bool> WaitForResponseAsync(
        string name,
        FlowStepState checkpoint,
        bool keepsRecovery,
        bool endsAtHostStop,
        Task responseTask,
        CancellationToken cancellationToken)
    {
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _lease.LostToken,
            endsAtHostStop ? _handOverDue : CancellationToken.None);
        var gap = FirstLedgerLook;
        while (true)
        {
            // How this ended is read off the task, not off an exception: the step's own
            // TimeoutException and the end of the gap look alike. An engine timer, because the step is
            // already reported as waiting (see EngineGuardTimers).
            await EngineGuardTimers.WaitAsync(responseTask, gap, _timeProvider, ends.Token)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

            if (!responseTask.IsCompleted)
            {
                // Awaited rather than thrown from the token: that is a TaskCanceledException, which flow
                // code that bounds a step with a token of its own may be catching.
                if (ends.IsCancellationRequested)
                    await Task.FromCanceled(ends.Token).ConfigureAwait(false);

                // A response ends a look under way, as it ends the wait.
                using var look = CancellationTokenSource.CreateLinkedTokenSource(ends.Token);
                var looking = LookAtLedgerAsync(name, checkpoint, keepsRecovery, look.Token);
                if (await Task.WhenAny(looking, responseTask).ConfigureAwait(false) != looking)
                    look.Cancel();

                // A response that arrives while the ledger's answer is being taken over still wins. The
                // step's timeout does not, since the answer is there; reading its exception observes it.
                if (await looking.ConfigureAwait(false) && !responseTask.IsCompletedSuccessfully)
                {
                    _ = responseTask.Exception;
                    return false;
                }
            }

            if (responseTask.IsCompleted)
            {
                await responseTask.ConfigureAwait(false);
                return true;
            }

            gap = gap * 2 < MaxLedgerLookGap ? gap * 2 : MaxLedgerLookGap;
        }
    }

    /// <summary>
    /// One look at the persisted ledger from an awaited step's wait. <c>true</c> when recovery had
    /// completed the step there and <paramref name="checkpoint"/> took the result over. A run that
    /// someone else has ended or suspended gives this execution up, as its next write would have: until
    /// then it held a worker slot for a response it could not use. A look that fails changes nothing;
    /// the next one looks again.
    /// </summary>
    private async Task<bool> LookAtLedgerAsync(string name, FlowStepState checkpoint, bool keepsRecovery, CancellationToken cancellationToken)
    {
        try
        {
            // A current read: a lagging copy would go on showing the step pending.
            var read = _store.LoadCurrentAsync(FlowId, cancellationToken);
            await WaitForStoreAsync(read, cancellationToken).ConfigureAwait(false);

            // Gone (expired, or deleted): the lease's next renewal finds that out.
            if (await read.ConfigureAwait(false) is not { } persisted)
                return false;

            var completed = persisted.Steps is { } steps && steps.TryGetValue(name, out var step) && step.Completed;

            if (persisted.Status is not FlowRunStatus.Running)
            {
                // A suspended run still takes a response that is on its way, so a wait for one is given
                // up only where the recovery registration outlives it (see EndWaitAsync).
                if (persisted.Status is FlowRunStatus.Suspended && !completed && !keepsRecovery)
                    return false;

                _runOver = persisted.Status is not FlowRunStatus.Suspended;
                throw _lease.Abandon($"someone else set the run to {persisted.Status} while step '{name}' was waiting for its response");
            }

            if (completed)
            {
                // A checkpoint of this execution's own is what normally proves, ahead of the next step's
                // side effect, that no other worker has the run by now. Taking the result over writes
                // none, so the store is asked.
                await WaitForStoreAsync(_lease.ConfirmAsync(), cancellationToken).ConfigureAwait(false);

                // Reads once more with the ledger gate held, and adopts what it finds there.
                if (!await TryShortCircuitRecoveredCheckpointAsync(name, checkpoint, cancellationToken).ConfigureAwait(false))
                    return false;

                SafeLog.Try(
                    (Logger: _logger, FlowId, Step: name),
                    static s => s.Logger.LogInformation(
                        "Flow {FlowId} step '{Step}' continues with a response that lost-subscriber recovery checkpointed while this execution was still waiting for it.",
                        s.FlowId, s.Step));
                return true;
            }

            // A long wait writes nothing else, so this is where a report that
            // ProgressPersistenceInterval held back gets stored. After the read, never ahead of it: with
            // the step recovered elsewhere this write could only be refused, and the lease the adoption
            // above needs would go with it, as it would if the store cannot even be read.
            if (ProgressWriteIsDue())
                await WaitForStoreAsync(StorePendingProgressAsync(CancellationToken.None), cancellationToken).ConfigureAwait(false);

            return false;
        }
        catch (OperationCanceledException cut) when (cut.CancellationToken == cancellationToken)
        {
            // Cut short: by the response, the caller's token, or the lost lease.
            return false;
        }
        catch (Exception ex) when (ex is not DurableFlowLeaseLostException)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Flow {FlowId} step '{Step}' could not look at its ledger, or store a held-back progress report there, while waiting for its response.",
                    s.FlowId, s.Step));
            return false;
        }
    }

    /// <summary>
    /// Waits for a store call made from a step's wait, but no longer than
    /// <see cref="FlowExecutionLease.DisposeJoinLimit"/> and <paramref name="cancellationToken"/> allow,
    /// whether or not the store honours a token of its own: a call that never answers must not hold up
    /// the response. The fault of a call left behind is observed.
    /// </summary>
    private Task WaitForStoreAsync(Task call, CancellationToken cancellationToken)
    {
        _ = call.ContinueWith(
            static faulted => _ = faulted.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return EngineGuardTimers.WaitAsync(call, FlowExecutionLease.DisposeJoinLimit, _timeProvider, cancellationToken);
    }

    private static TResult DeserializeResult<TResult>(string? resultJson)
        => resultJson is null ? default! : JsonSafety.SafeDeserialize<TResult>(resultJson)!;

    /// <summary>A local step's result, which is stored with its public fields.</summary>
    private static TResult ReadStepResult<TResult>(string resultJson, out string? fieldsLost)
        => AsyncResponseJson.DeserializeFlowData<TResult>(resultJson, out fieldsLost)!;

    /// <summary>The response a completed awaited step has stored.</summary>
    private TResponse StoredResponse<TResponse>(string name, FlowStepState checkpoint)
        => DeserializeResult<TResponse>(StoredResult(name, checkpoint, typeof(TResponse)));

    /// <summary>
    /// The stored result of a completed step, for a call that wants one. A result that is null is stored
    /// as such, so a checkpoint without any was written by a step that had none: the flow was edited after
    /// this run had passed it. Answered with a default value, the run went on with an empty id or a zero
    /// that nobody had ever returned. An ordinary exception, not a terminal one: with the flow corrected,
    /// the run goes on.
    /// </summary>
    private string StoredResult(string name, FlowStepState checkpoint, Type resultType)
        => checkpoint.ResultJson ?? throw new InvalidOperationException(
            $"Step '{name}' of flow '{FlowId}' has completed without a result, and the flow now asks it for a {resultType}. The step returned " +
            "nothing when this run passed it. Give the step that returns the result a name of its own, so that it runs for this run too, or call " +
            "this one without a result as before.");
}
