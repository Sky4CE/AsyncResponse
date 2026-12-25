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
    // null from the moment on when a trigger is left behind (see HangsAsync): the next attempt may run in this place.
    private volatile DeliverySlot? _slot;
    // Tells this execution when somebody else in the process has written its ledger (see WaitForResponseAsync).
    private readonly FlowSignals.Watch? _ledgerWatch;
    // Counts this delivery while it waits for a flow store that is away (see GoOnInTurnAsync).
    private readonly DeliveriesWithoutStore _withoutStore;
    // What the committed park of this execution says; null while there is none.
    private string? _suspended;

    // A failure that is no step's own and left one undecided: a park that did not commit (see ParkAsync), a
    // call the engine makes on its own account (see AsEngineAsync), an observer that threw (see NotifyStepAsync), or a
    // step where it cannot run (see ThrowIfCannotSuspend, ThrowIfInPredicate). Sticky like _suspended: flow code that
    // swallowed the first throw gets it again from every later context call, and from the executor's flush when the
    // body returns normally.
    private ExceptionDispatchInfo? _engineFailure;

    // Set once this execution has ended the run itself, without its lease (see HeldOutcome.Unstorable).
    private DurableFlowFailedException? _endedRun;

    // The host-stop interruption of a call that was handed back rather than handed over (see Interrupt).
    // Sticky for the same reason as _engineFailure.
    private ExceptionDispatchInfo? _interrupted;

    // Whether it has left a step undecided. A report or a value that the stop has refused has not: the body of a
    // step may go on without it and do its work, which is not to be repeated then.
    private bool _stepInterrupted;

    // Trips once the flow has returned or thrown while an awaited step or a timer of its own was still waiting (see
    // GiveUp). Never disposed: there is nothing to free.
    private readonly CancellationTokenSource _flowIsOver = new();

    // Whether the run ends with that, so that nobody will want what was waited for.
    private bool _runEnds;

    // Whether the run is over, once this execution has found out by a look at the ledger (see
    // LookAtLedgerAsync, IsRunOverAsync); null until then. No execution re-attaches to a step of a run
    // that is over, so no recovery registration is left behind for one (see EndWaitAsync).
    private bool? _runOver;

    // The steps that RETURNED in this execution (memoized or freshly completed), each with the call
    // that returned it; see GetStep and ForgetStepsInside. Its own lock: a nested call nobody awaited
    // can end beside the one after it.
    private readonly Dictionary<string, StepToken> _returnedSteps = new(StringComparer.Ordinal);

    // The innermost step call of this context in flight (null when none); see EnterStep. NoMoreSteps once
    // the flow has returned (see FlushProgressAsync).
    private StepToken? _innermostStep;

    private static readonly StepToken NoMoreSteps = new(string.Empty, DurableFlowStepKind.Local, parent: null);

    // The step call executing on the current async flow. Tells a step called from INSIDE the
    // innermost running step's body (nested: sequential, supported) from a sibling started next to
    // a running step (Task.WhenAll: concurrent, not supported) — the sibling starts from its
    // parent's execution context, which carries the PARENT's token, not the running call's. Bare
    // tokens rather than the context: execution-context snapshots outlive the execution (the
    // in-memory transport keeps one with every delayed wake-up), and must not pin the ledger.
    private static readonly AsyncLocal<StepToken?> ActiveStepOwner = new();

    // The steps whose wait this execution has begun itself (see IsOfEarlierExecution).
    private readonly HashSet<string> _waitsBegunHere = new(StringComparer.Ordinal);

    // Whether it does not count at the moment, because it only waits where an earlier one did (see TakeUpWait).
    private bool _waitsAgain;

    // When this execution last wrote the ledger, for ProgressPersistenceInterval. Measured on the
    // monotonic clock: after a backward step of the wall clock (an NTP correction) "now minus the
    // last write" would stay under the interval for the size of the step, and no report would be
    // stored meanwhile.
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
    /// chain longer than this fails the run terminally. A walk that stops short without a word would
    /// leave the root to expire underneath a leaf that has parked "successfully". Cycles are detected
    /// separately (a visited set), so this bounds only the cost of a legitimately absurd nesting.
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

    /// <summary>
    /// The longest a run that may go on waits for its turn among the jobs of its subscriber (see
    /// <see cref="DeliverySlots"/>) before it is handed over to a fresh delivery. Long enough for the ordinary job in
    /// front to end, since the wake-up goes to the end of the queue. Short enough for a job that takes hours, or one
    /// that waits for something this very run holds, not to stop it for as long.
    /// </summary>
    internal static readonly TimeSpan TurnLimit = TimeSpan.FromMinutes(5);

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
        ConcurrentDictionary<string, bool>? leftAtStop = null,
        DeliverySlot? slot = null,
        FlowSignals.Watch? ledgerWatch = null,
        DeliveriesWithoutStore? withoutStore = null)
    {
        _slot = slot;
        _ledgerWatch = ledgerWatch;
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
        _withoutStore = withoutStore ?? new DeliveriesWithoutStore(logger, _timeProvider);
        _observers = observers ?? [];
        _workerTransport = workerTransport;
        _channelDefaultWaitTimeout = channelDefaultWaitTimeout;
        _hostStopping = hostStopping;
        _deliveryStartedUtc = deliveryStartedUtc;
        _recoveryStates = recoveryStates;

        lease.Follow(state);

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
    /// may already have acted on the fault (the best-effort catch-and-continue pattern). If it still
    /// counted, a late failure would fail that run terminally, and a late response would complete the
    /// step behind the flow's back: the next replay would take the branch that the flow did not.
    /// </summary>
    internal static bool IsAwaitingResponse(FlowStepState step, string correlationId)
        => !step.Completed
            && !step.Faulted
            && string.Equals(step.PendingCorrelationId, correlationId, StringComparison.Ordinal);

    /// <summary>
    /// Invokes every registered execution observer. Observers run on the execution path by
    /// contract: an observer exception fails this execution attempt
    /// (AsyncResponse.Testing injects deterministic crashes through precisely this). It is no failure of
    /// the step, but flow code cannot tell, so it is kept like one of the engine's own work
    /// (<see cref="_engineFailure"/>): the attempt ends with it whatever flow code makes of it.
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
        try
        {
            foreach (var observer in _observers)
                await invoke(observer, stepEvent).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _engineFailure = ExceptionDispatchInfo.Capture(ex);
            throw;
        }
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
    /// The host-stop interruption this execution was handed back with (see <see cref="Interrupt"/>, and
    /// <see cref="FlowExecutionLease.Interruption"/> for a lease that was in doubt),
    /// or <c>null</c>. The executor rethrows it in place of whatever flow code converted it into.
    /// </summary>
    internal ExceptionDispatchInfo? Interruption => _interrupted ?? _lease.Interruption;

    /// <summary>
    /// The failure of the engine's own work this execution met (see <see cref="AsEngineAsync"/>), or
    /// <c>null</c>. The executor retries the attempt over it even where flow code took it for a failed
    /// step and failed the run.
    /// </summary>
    internal ExceptionDispatchInfo? EngineFailure => _engineFailure;

    // The step call that threw last, unless one has returned since.
    private volatile StepToken? _failedStep;

    /// <summary>
    /// The step that a failure of this execution goes back to, as far as anybody can tell: the last one that threw, unless
    /// the flow has dealt with that and got a result from another step since. For the log.
    /// </summary>
    internal string? FailedStep => _failedStep?.Name;

    /// <inheritdoc />
    public string FlowId => _state.FlowId!;

    /// <inheritdoc />
    public async Task StepAsync(string name, Func<Task> step, CancellationToken cancellationToken = default)
    {
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(step);

        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.Local, cancellationToken).ConfigureAwait(false));
        try
        {
            var checkpoint = GetStep(name, active.Call);
            if (checkpoint.Completed)
            {
                WarnIfSkippedInTrigger(active.Call);
                return;
            }

            ThrowIfCancelled(cancellationToken);

            // A checkpoint cancelled mid-write before this step may have committed: settled here,
            // before the body's side effect, not by the compare-and-swap after it — which could then
            // only fail, and the redelivery would run the side effect again.
            await SettleUncertainSaveAsync().ConfigureAwait(false);
            await StorePendingProgressAsync(cancellationToken).ConfigureAwait(false);
            await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Local).ConfigureAwait(false);
            // Asked again right before the side effect: the store calls and the observers above take as
            // long as they like, and a body started past the lease runs beside the replica that took over.
            await SettleLeaseAsync().ConfigureAwait(false);
            ThrowIfOver();
            try
            {
                await step().ConfigureAwait(false);
            }
            catch (Exception ex) when (IsHostStop(ex, cancellationToken))
            {
                throw Interrupt(ex);
            }

            // And after it: a body that got through only by swallowing the interruption of a step in it, or a failure of
            // the engine's, has not done its work. The replay runs it again.
            ThrowIfOver(afterBody: true);

            // Deliberately NOT the caller's token (awaited-step parity): the step's side effect has
            // already happened, and the checkpoint is its only record. Without it the replay would
            // repeat the side effect.
            await CompleteStepAsync(name, checkpoint, resultJson: null, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (active.Call.FailsWith(ex))
        {
            throw;
        }
    }

    /// <inheritdoc />
    public async Task<TResult> StepAsync<TResult>(string name, Func<Task<TResult>> step, CancellationToken cancellationToken = default)
    {
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(step);

        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.Local, cancellationToken).ConfigureAwait(false));
        try
        {
            var checkpoint = GetStep(name, active.Call);
            if (checkpoint.Completed)
            {
                WarnIfSkippedInTrigger(active.Call);
                return ReadStepResult<TResult>(StoredResult(name, checkpoint, typeof(TResult)), out _);
            }

            ThrowIfCancelled(cancellationToken);
            await SettleUncertainSaveAsync().ConfigureAwait(false);
            await StorePendingProgressAsync(cancellationToken).ConfigureAwait(false);
            await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Local).ConfigureAwait(false);
            // Right before the side effect, and after it: see the untyped overload above.
            await SettleLeaseAsync().ConfigureAwait(false);
            ThrowIfOver();
            TResult result;
            try
            {
                result = await step().ConfigureAwait(false);
            }
            catch (Exception ex) when (IsHostStop(ex, cancellationToken))
            {
                throw Interrupt(ex);
            }

            ThrowIfOver(afterBody: true);
            var resultJson = AsyncResponseJson.SerializeFlowData(result, out var fieldsLost);
            // Not the caller's token: see the untyped overload above.
            await CompleteStepAsync(name, checkpoint, resultJson, CancellationToken.None).ConfigureAwait(false);
            return FirstRunResult(name, result, resultJson, fieldsLost);
        }
        catch (Exception ex) when (active.Call.FailsWith(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// A step inside a trigger runs once per run, a trigger once per request. When the trigger runs again for a new
    /// request, after a time-out for example, the step answers from its checkpoint. That is right for a step beside
    /// the request, but if it is what sends the request, nobody learns the new correlation id.
    /// </summary>
    private void WarnIfSkippedInTrigger(StepToken call)
    {
        if (TriggerAround(call) is not { } trigger)
            return;

        SafeLog.Try(
            (Logger: _logger, FlowId, Step: call.Name, Trigger: trigger.Name),
            static s => s.Logger.LogWarning(
                "Flow {FlowId} sends a new request for step '{Step}', and step '{InnerStep}' inside its trigger was not run again, because it has completed for an earlier request. If that step is what sends the request, nothing has been sent this time, and the wait can only time out. Send the request in the trigger itself, not in a step.",
                s.FlowId, s.Trigger, s.Step));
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

        if (!typeof(TResult).IsValueType
            && result is not null
            && stored is not null
            && ComesBackAsAnotherType(result.GetType(), stored.GetType()))
        {
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: name, Returned: result.GetType(), Stored: stored.GetType()),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} step '{Step}' has returned a {ReturnedType}, and a re-run of the flow will see a {StoredType} in its place, because that is what the stored JSON is read back as. Code that asks for the type (is, switch) would go another way then. Return data to branch on, or mark the declared type [JsonPolymorphic], with a [JsonDerivedType] for each derived one.",
                    s.FlowId, s.Step, s.Returned, s.Stored));
        }

        return IsLazySequence(result) ? stored : result;
    }

    /// <summary>
    /// Whether flow code can tell a step's result from its stored copy by the type. Not where both are sequences: a step
    /// that declares an interface of theirs promises no particular one, and a list comes back for an array or a set. Nor
    /// where nobody can ask for the type, because the compiler or a proxy generator has made it up.
    /// </summary>
    private static bool ComesBackAsAnotherType(Type returned, Type stored)
        => returned != stored
            && !(typeof(IEnumerable).IsAssignableFrom(returned) && typeof(IEnumerable).IsAssignableFrom(stored))
            && !returned.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false)
            && !returned.Assembly.IsDynamic;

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
    /// hours away, and the step's completion then records its own message: the report would never be
    /// stored, and operators would read the previous step's message for as long as this one runs.
    /// </summary>
    private Task StorePendingProgressAsync(CancellationToken cancellationToken)
        => Volatile.Read(ref _pendingProgress) is null ? Task.CompletedTask : SaveAsync(cancellationToken);

    /// <inheritdoc />
    public async Task DelayAsync(string name, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");

        // The guard BEFORE the step lookup, like every other step: GetStep adds an entry to the
        // ledger's steps. Looked up first, a concurrent sibling (Task.WhenAll over context calls)
        // would add one before the guard refuses it, and the running step's save would store it.
        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.Timer, cancellationToken).ConfigureAwait(false));
        ThrowIfInPredicate(active.Call);
        var checkpoint = GetStep(name, active.Call);
        if (checkpoint.Completed)
            return;

        // The due time anchors at the FIRST execution that reaches this step and is checkpointed;
        // replays (crash, redeploy, chunked wake-up) wait out the remainder, never restart. The
        // checkpointed instant therefore wins outright — the argument is not even looked at on a
        // replay, exactly as in DelayUntilAsync: an edit to the delay while a run is mid-sleep
        // must not change that run, and least of all fail it (validating the new argument here
        // could turn a parked, perfectly valid timer into a terminal failure on resume).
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
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");

        // Guard first — see DelayAsync.
        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.Timer, cancellationToken).ConfigureAwait(false));
        ThrowIfInPredicate(active.Call);
        var checkpoint = GetStep(name, active.Call);
        if (checkpoint.Completed)
            return;

        // The checkpointed instant wins over the argument on replay, so a code edit that changes
        // the target while a run is mid-sleep cannot double- or under-sleep that run.
        await DelayCoreAsync(name, checkpoint, checkpoint.WakeAtUtc ?? wakeAtUtc.UtcDateTime, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The timer itself; the caller holds the step guard (<see cref="EnterStep"/>).</summary>
    private async Task DelayCoreAsync(string name, FlowStepState checkpoint, DateTime wakeAtUtc, CancellationToken cancellationToken)
    {
        ThrowIfCancelled(cancellationToken);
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

        // Judged before anything is armed, and alike on every transport: past the threshold a timer suspends the
        // run, or it waits here for so long that the process may well die meanwhile.
        if (remaining > _options.TimerInProcessThreshold)
            ThrowIfCannotSuspend(CurrentCall);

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

            // Re-measured after the checkpoint write: a remainder measured before it would end the
            // in-process wait late by however long the save took (mirrors SuspendForTimerAsync,
            // which measures its delay after the park's checkpoints for the same reason).
            remaining = wakeAtUtc - UtcNow;
        }

        if (remaining > TimeSpan.Zero)
        {
            await NotifyStepAsync(static (o, e) => o.OnStepWaitingAsync(e), name, DurableFlowStepKind.Timer, wakeAtUtc: wakeAtUtc).ConfigureAwait(false);

            // Measured again behind the observers, which take as long as they like: an in-process
            // wait is armed relative to the clock at that moment, so a remainder measured before them
            // would end it late by however long they ran.
            remaining = UntilDue(wakeAtUtc);

            // Stored with whatever is stored next: each way from here on begins with that.
            var isTakenUp = IsOfEarlierExecution(name, isUnderWay: !firstPass);
            if (isTakenUp)
                TakeUpWait();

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

            // Neither a skew-forced wake-up nor the timer of a trigger can be handed over (see the hops below).
            var canHandOver = !forcedEarly && TriggerAround(CurrentCall) is null;
            if (TradesMessageIn(begunEarlier: isTakenUp && canHandOver, cancellationToken))
            {
                await TradeMessageInAsync(
                    name,
                    wakeAtUtc,
                    $"Flow {FlowId} sleeping until {wakeAtUtc:O} at step '{name}' (continuing under a fresh delivery).",
                    recordMessage: true).ConfigureAwait(false);
            }

            if (!firstPass)
            {
                // A replay about to resume the sleep in process covers the remainder again, as the
                // suspend path does on every pass (SuspendForTimerAsync). The executor's per-attempt
                // save stamped the plain StateExpiry, raised only to the retention floor in the
                // ledger. A ledger may have none: this run's when a host wrote it that does not know
                // the floor, an ancestor's when that was suspended as the timer was first reached. A
                // sleep that outlives such a ledger would be silently dropped mid-wait.
                await SaveForSleepAsync(wakeAtUtc, cancellationToken).ConfigureAwait(false);

                // Re-measured after the re-extension write, for the same reason as after the
                // first-pass save above.
                remaining = UntilDue(wakeAtUtc);
            }

            // One delivery is never held past the in-process budget: a longer remainder is waited
            // in hops, each under a fresh delivery (see HandOverTimerAsync). Without a budget (Redis Streams)
            // the hop is the ceiling of a .NET timer, ~49.7 days. No hops for a skew-forced
            // wake-up, whose hand-over would drop the skew proof and loop, nor for the short timer of a trigger,
            // which cannot be handed over (see ThrowIfCannotSuspend).
            var hop = TriggerAround(CurrentCall) is null ? InProcessHop(forcedEarly) : null;
            var wait = hop is { } budget && budget < remaining ? budget : remaining;

            if (wait > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            {
                throw new DurableFlowFailedException(
                    $"Timer step '{name}' of flow '{FlowId}' sleeps for {remaining.TotalDays:0.#} days, which exceeds the " +
                    $"{AsyncResponseChannelOptions.MaxTimerBackedTimeout.TotalDays:0.#}-day .NET timer ceiling, and " +
                    "this wake-up was released early because the transport's delay gate and the publishing clock disagree, so " +
                    "re-suspending would loop instead of sleeping. Fix the clock skew between the application and the broker/database.");
            }

            Turn turn;
            var waited = false;
            using var waiting = new FlowExecutionLease.Wait(_lease);
            try
            {
                // Inside a trigger the lease is that of a step that sends its request.
                if (TriggerAround(CurrentCall) is null)
                    waiting.Begin();
                await WaitInProcessAsync(name, wakeAtUtc, wait, cancellationToken).ConfigureAwait(false);
                _lease.ThrowIfLost();

                // Measured again rather than computed: a timer that fired late may already have
                // covered the rest, and a due timer completes here like any other.
                if (wait < remaining && wakeAtUtc > UtcNow)
                {
                    await HandOverTimerAsync(name, wakeAtUtc, cancellationToken).ConfigureAwait(false);
                    throw new InvalidOperationException("Unreachable.");
                }

                waited = true;
            }
            finally
            {
                // After the hand-over, which has a broker's limit on the delivery to keep.
                turn = await ReturnToSlotAsync().ConfigureAwait(false);
                if (!waited)
                {
                    waiting.Dispose();
                    await GoOnWithFailureAsync(name, turn).ConfigureAwait(false);
                }
            }

            // Once its turn has come, the checkpoint below tells whether the run is still this execution's.
            if (!turn.HasCome)
                await HandOverTurnAsync(name, wakeAtUtc, turn).ConfigureAwait(false);

            // Still part of the wait: a store that is away is waited for, and the place goes to the next job meanwhile.
            await CompleteStepAsync(name, checkpoint, resultJson: null, CancellationToken.None, kind: DurableFlowStepKind.Timer).ConfigureAwait(false);
            turn = _slot is { OnlyWaits: true } ? await ReturnToSlotAsync().ConfigureAwait(false) : new Turn(HasCome: true, Waited: null);
            waiting.Dispose();
            await GoOnInTurnAsync(name, turn).ConfigureAwait(false);
            return;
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
    /// what the transport allows (<see cref="CeilingBudget"/>) or the message (<see cref="MessageBudget"/>), shortened further by
    /// <see cref="DurableFlowOptions.MaxInProcessParkDuration"/>, which also supplies a bound when
    /// neither has one. Capped at the BCL timer ceiling the wait arms.
    /// </summary>
    private TimeSpan? InProcessParkBudget()
    {
        var budget = Shorter(CeilingBudget(), MessageBudget());
        return Shorter(budget, _options.MaxInProcessParkDuration);
    }

    private static TimeSpan? Shorter(TimeSpan? one, TimeSpan? other)
        => one is null || other < one ? other : one;

    /// <summary>
    /// The hop the transport allows (<see cref="TransportParkBudget"/>), capped at what the DELIVERY has left: the in-flight ceiling
    /// minus the time since this delivery's handler started, minus a tenth of the ceiling as
    /// headroom for the hand-over itself. Half the ceiling is safe only if the steps before the
    /// timer took at most the other half: a delivery that has already spent 20 minutes of a 30-minute
    /// RabbitMQ <c>consumer_timeout</c> would park for 15 more, and the broker would redeliver it
    /// under its live handler. With nothing left the timer hands over at once — that cannot spin,
    /// since the next delivery starts its in-flight clock from zero.
    /// </summary>
    private TimeSpan? CeilingBudget()
    {
        var budget = TransportParkBudget();
        if (budget is { } half && InFlightCeiling() is { } ceiling && _deliveryStartedUtc is { } started)
        {
            var left = ceiling - (UtcNow - started) - ceiling / 10;
            if (left < half)
                budget = left > TimeSpan.Zero ? left : TimeSpan.Zero;
        }

        return budget;
    }

    /// <summary>
    /// Half of what this delivery's message has left before the broker drops it (<see cref="DeliverySlot.MessageEndsUtc"/>), or
    /// <c>null</c> when it keeps it. The other half is for a broker that takes no message in for a while.
    /// <para>
    /// Never less than <see cref="ShortestHop"/>. A message that has spent its time in the queue is at its end when it
    /// arrives, and to a clock that is ahead of the broker's every message may look like that.
    /// </para>
    /// </summary>
    private TimeSpan? MessageBudget()
    {
        if (_slot?.MessageEndsUtc is not { } endsUtc)
            return null;

        var half = (endsUtc - UtcNow) / 2;
        return half < ShortestHop ? ShortestHop
            : half > AsyncResponseChannelOptions.MaxTimerBackedTimeout ? AsyncResponseChannelOptions.MaxTimerBackedTimeout
            : half;
    }

    /// <summary>The shortest wait under one message before the next one takes over because it ends: at most two of them a minute.</summary>
    internal static readonly TimeSpan ShortestHop = TimeSpan.FromSeconds(30);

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
    /// renewing for as long as the process lives — so a deploy would wait a parked handler out for
    /// the transport's whole drain budget and then kill it. A wait the stop interrupts is HANDED OVER
    /// (<see cref="HandOverAtHostStopAsync"/>): checkpoint, immediate wake-up, suspend, exactly like a
    /// hop, so the delivery is acknowledged. Brokers count an unsettled redelivery like a failed one:
    /// handed back instead, the job would lose a delivery attempt at every deploy during one long sleep,
    /// until the transport's attempt cap dead-letters the run's only wake-up. A wait that STARTS on a
    /// host already stopping is not handed over but handed back: the wake-up a hand-over publishes can
    /// come straight back to this same host's still-running subscriber, and handing that over again
    /// would loop for the length of the shutdown.
    /// </para>
    /// </summary>
    private async Task WaitInProcessAsync(string name, DateTime wakeAtUtc, TimeSpan wait, CancellationToken cancellationToken)
    {
        // Host stop decides even when the caller's token is cancelled with it (see ThrowIfCancelled).
        if (_hostStopping.IsCancellationRequested)
            throw Interrupt(new OperationCanceledException(_hostStopping));

        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lease.LostToken, _hostStopping, _flowIsOver.Token);

        try
        {
            // The timer exists before observers hear of the park: the test harness takes that news as
            // leave to move the virtual clock, and a wait armed after the move would end late by as
            // much. An engine timer for the same reader: the park is reported right here, so arming it
            // must not also read as user code starting a wait of its own. Its end is read first, so
            // the reported one is never later than the timer's.
            var endsAtUtc = UtcNow + wait;
            var timer = EngineGuardTimers.Delay(wait, _timeProvider, ends.Token);

            // Told unconditionally: a skew-forced wake-up (or a transport without delayed delivery)
            // waits in process above the threshold, and a save or an observer that took the remainder
            // under it does too, while observers told Waiting predicted from the remainder of that
            // moment (suspend) and could not know it parks.
            NotifyTimerParkedInProcess(name, endsAtUtc);

            // Inside a trigger the place is kept: the step around it is on the clock already, and behind a long
            // job its request would go out late.
            if (TriggerAround(CurrentCall) is null)
                _slot?.Leave();
            else if (_slot is not null)
                timer = _slot.PauseAsync(timer);
            await timer.ConfigureAwait(false);
        }
        catch (OperationCanceledException ex)
        {
            await SettleLeaseAsync().ConfigureAwait(false);
            _lease.ThrowIfLost(ex);
            if (_hostStopping.IsCancellationRequested && !_flowIsOver.IsCancellationRequested)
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
    /// Flow code goes on after an in-process wait: waits until it is this run's turn among the jobs of its
    /// subscriber, whose place it gave away (see <see cref="DeliverySlots"/>).
    /// <para>
    /// Not when this delivery is over, because the run is parked, handed back or lost, or the flow has ended without
    /// this step: flow code only unwinds then, and the acknowledgement must not wait for another job. And no longer
    /// than <see cref="TurnLimit"/>, or until the flow ends without this step after all, or the host stops: the job that
    /// has the place may keep it for hours, or until the process ends. (The in-memory transport goes on with its jobs
    /// until the end of its drain, and does not take a wake-up any more by then. The run waits for its turn among them.)
    /// </para>
    /// </summary>
    private async Task<Turn> ReturnToSlotAsync()
    {
        // The store's word comes first: flow code does not go on without it, and would hold the place for nothing.
        await SettleLeaseAsync().ConfigureAwait(false);

        // Without a place, and it has not waited since: its code went on beside another job, and still does.
        if (_slot is null or { State: DeliverySlotState.Without } || OnlyUnwinds)
            return new Turn(HasCome: true, Waited: null);

        var drains = _workerTransport is InMemoryWorkerTransport;
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(_lease.LostToken, _flowIsOver.Token, drains ? CancellationToken.None : _hostStopping);
        var returning = _slot.ReturnAsync(giveUp.Token);
        TimeSpan? waited = null;
        if (_slot.State is DeliverySlotState.Running)
        {
            // Its turn has come at once. What may take a moment is the transport, which counts the delivery again.
            await returning.ConfigureAwait(false);
        }
        else if (!returning.IsCompleted)
        {
            var since = _timeProvider.GetTimestamp();
            using var ended = new CancellationTokenSource();
            var limit = EngineGuardTimers.Delay(TurnLimit, _timeProvider, ended.Token);
            if (await Task.WhenAny(returning, limit).ConfigureAwait(false) == limit && !(drains && _hostStopping.IsCancellationRequested))
                giveUp.Cancel();

            await returning.ConfigureAwait(false);
            ended.Cancel();
            waited = _timeProvider.GetElapsedTime(since);
        }

        if (_flowIsOver.IsCancellationRequested)
            return new Turn(HasCome: true, Waited: null);

        // The store was away for longer than the lease while the run waited for its turn: once more from the beginning.
        if (_lease.IsInDoubt)
            return await ReturnToSlotAsync().ConfigureAwait(false);

        return new Turn(
            _slot.State is not DeliverySlotState.Without || _lease.IsLost || (drains && _hostStopping.IsCancellationRequested),
            waited);
    }

    /// <summary>
    /// Ends a doubt about the lease that has come up during a wait, which takes as long as the store is away (see
    /// <see cref="FlowExecutionLease.SettledAsync"/>). Not for a flow that is over: nothing would go on after that.
    /// </summary>
    private async Task SettleLeaseAsync()
    {
        try
        {
            if (!_flowIsOver.IsCancellationRequested)
                await _lease.SettledAsync(_flowIsOver.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_flowIsOver.IsCancellationRequested)
        {
            // The flow has ended meanwhile.
        }
    }

    /// <summary>
    /// Whether this delivery is over, because the run is parked, handed back or lost, or the flow has ended without the
    /// step it was waiting in: no more flow code goes on then.
    /// </summary>
    private bool OnlyUnwinds => _suspended is not null || _stepInterrupted || _flowIsOver.IsCancellationRequested || _lease.IsLost;

    /// <summary>How a run has come back from a wait.</summary>
    /// <param name="HasCome">Whether flow code may go on now. Otherwise it would run beside another job.</param>
    /// <param name="Waited">How long that took; <c>null</c> when the run did not have to wait for it.</param>
    private readonly record struct Turn(bool HasCome, TimeSpan? Waited);

    /// <summary>
    /// Hands a run over whose wait has ended, and whose turn has not come (<see cref="ReturnToSlotAsync"/>): any
    /// replica may take the wake-up, and flow code unwinds here and lets go of what it holds, which may be what the
    /// job in its place is waiting for. At host stop, as many as wait for their turn would otherwise go on at once,
    /// beside that job. Always throws.
    /// </summary>
    private async Task HandOverTurnAsync(string name, DateTime waitEndsUtc, Turn turn)
    {
        var message = $"Flow {FlowId} waiting for its turn after step '{name}' (handed over to a fresh delivery).";
        if (_hostStopping.IsCancellationRequested)
        {
            await HandOverAtHostStopAsync(name, "turn after step", waitEndsUtc, message, recordMessage: false, new OperationCanceledException(_hostStopping))
                .ConfigureAwait(false);
        }

        SafeLog.Try(
            (Logger: _logger, FlowId, Step: name, Waited: turn.Waited ?? TimeSpan.Zero),
            static s => s.Logger.LogWarning(
                "Flow {FlowId} has what it was waiting for in step '{Step}', but for {Waited} no place among the running jobs of this subscriber has become free. The run goes on under a fresh delivery, on whichever replica takes it. A job that takes longer than that has the place, or one that waits for a lock which a flow holds across an awaited step. Raise the subscriber's MaxConcurrency or add replicas if this happens often.",
                s.FlowId, s.Step, s.Waited));

        // One that cannot commit is a failed attempt like any other. An interruption would tell the subscriber that its
        // host is stopping.
        var id = FlowId;
        await ParkAsync(
            waitEndsUtc,
            message,
            () => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id)),
            CancellationToken.None,
            recordMessage: false).ConfigureAwait(false);
    }

    /// <summary>
    /// Flow code goes on after a wait whose outcome is stored. The turn may have been a long time coming: a worker that has
    /// taken the run over meanwhile goes on from the stored outcome, and flow code must not do so here as well.
    /// <para>
    /// That is still part of the wait, the hand-over of a run whose turn does not come included. A store that is away is waited
    /// for, and the place goes to the next job meanwhile. The run needs another turn after that.
    /// </para>
    /// </summary>
    private async Task GoOnInTurnAsync(string name, Turn turn)
    {
        _lease.ThrowIfLost();
        if (turn is { HasCome: true, Waited: null })
            return;

        using var waiting = _lease.BeginWait();
        do
        {
            if (!turn.HasCome)
                await HandOverTurnAsync(name, UtcNow, turn).ConfigureAwait(false);

            var change = await AsEngineAsync(
                () => new PatientFlowStateStore(_store, FlowId, _options, _slot, _withoutStore, _timeProvider, _hostStopping)
                    .AskAsync(_ => ReadWhatHasChangedAsync(name), CancellationToken.None),
                CancellationToken.None).ConfigureAwait(false);
            if (change is not null)
                throw _lease.Abandon(change);

            turn = _slot is { OnlyWaits: true } ? await ReturnToSlotAsync().ConfigureAwait(false) : new Turn(HasCome: true, Waited: null);
            _lease.ThrowIfLost();
        }
        while (turn is not { HasCome: true, Waited: null });
    }

    /// <summary>
    /// Flow code goes on with the failure of a wait, also when its turn has not come: it has to hear of it, and a replay
    /// would only send the request again. Not when the run turns out to be no longer this execution's (see
    /// <see cref="ReadWhatHasChangedAsync"/>).
    /// </summary>
    private async Task GoOnWithFailureAsync(string name, Turn turn)
    {
        // Before the run's own code can end the process. A step that has failed has stored it already; one that flow code
        // has given up by its own token has stored nothing.
        if (_waitsAgain && !OnlyUnwinds)
        {
            await SaveAsync(CancellationToken.None, prepare: () =>
            {
                CountAgain();
                return true;
            }).ConfigureAwait(false);
        }

        if (turn.Waited is not { } waited)
            return;

        if (!turn.HasCome)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: name, Waited: waited),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} goes on without its turn after the failure of step '{Step}', beside another job: for {Waited} no place among the running jobs of this subscriber has become free.",
                    s.FlowId, s.Step, s.Waited));

            if (!_hostStopping.IsCancellationRequested)
                await _slot!.GoOnWithoutTurnAsync().ConfigureAwait(false);
        }

        string? change;
        try
        {
            change = await ReadWhatHasChangedAsync(name).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not DurableFlowLeaseLostException)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} could not look at its ledger before it goes on with the failure of step '{Step}'.", s.FlowId, s.Step));
            return;
        }

        if (change is not null)
            throw _lease.Abandon(change);
    }

    /// <summary>
    /// What someone else has done to the run since this execution last wrote its ledger, or <c>null</c> for nothing. An
    /// operator who sets the run aside, or a failure reported for it, does not take the lease, and only the next write
    /// would show it. Before a step's side effect that write is usually a moment old, but not after a long wait for
    /// the turn.
    /// </summary>
    private async Task<string?> ReadWhatHasChangedAsync(string name)
        => await ReadLedgerAsync(CancellationToken.None).ConfigureAwait(false) switch
        {
            (null, _) => $"its ledger was gone when its turn came after step '{name}'",
            ({ Status: not FlowRunStatus.Running } ledger, _) => $"someone else set the run to {ledger.Status} while it waited for its turn after step '{name}'",
            (_, true) => $"someone else wrote the run's ledger while it waited for its turn after step '{name}'",
            _ => null
        };

    /// <summary>
    /// The ledger as it is now, and whether somebody else has written it since this execution did. Read with the ledger
    /// gate held: a write of this execution's own that is under way is no news, and nor is one whose outcome it does not know.
    /// </summary>
    private Task<(FlowState? Ledger, bool IsChanged)> ReadLedgerAsync(CancellationToken cancellationToken)
        => _lease.WithLedgerAsync(async () =>
        {
            var read = _store.LoadCurrentAsync(FlowId, cancellationToken);
            await WaitForStoreAsync(read, cancellationToken).ConfigureAwait(false);
            var ledger = await read.ConfigureAwait(false);
            return (ledger, !_lease.IsWhereWeLeftIt(_state, ledger));
        }, cancellationToken);

    /// <summary>
    /// Whether an earlier execution has begun the wait that step <paramref name="name"/> has come to. Asked at each wait, and
    /// not for the execution as a whole: a step whose failure flow code has caught begins anew in every execution, and the
    /// run may then go on waiting where it did.
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="isUnderWay">Whether its checkpoint says that the wait has begun.</param>
    private bool IsOfEarlierExecution(string name, bool isUnderWay)
    {
        lock (_waitsBegunHere)
        {
            if (isUnderWay)
                return !_waitsBegunHere.Contains(name);

            _waitsBegunHere.Add(name);
            return false;
        }
    }

    /// <summary>
    /// Asked before each in-process wait: whether to trade the message in first (<see cref="TradeMessageInAsync"/>).
    /// That is when an earlier execution began the wait, and this is not the first delivery of the message. Not for a run
    /// that gets no further (<see cref="DurableFlowExecutor.MayHaveFreshMessage"/>).
    /// <para>
    /// Not on a host that is stopping. It hands the delivery back, and a consumer that still takes jobs there would get
    /// the fresh message at once.
    /// </para>
    /// </summary>
    private bool TradesMessageIn(bool begunEarlier, CancellationToken cancellationToken)
        => begunEarlier && DurableFlowExecutor.MayHaveFreshMessage(_state)
            && _slot is { IsRedelivery: true }
            && !_hostStopping.IsCancellationRequested && !cancellationToken.IsCancellationRequested;

    /// <summary>
    /// The run has got further, so the executions before that count no longer (see
    /// <see cref="FlowState.AttemptsWithoutProgress"/>).
    /// </summary>
    private void NoteProgress()
    {
        _state.AttemptsWithoutProgress = null;
        _waitsAgain = false;
    }

    /// <summary>
    /// Takes this execution out of the count of those that lead nowhere, for as long as it only waits where an earlier one
    /// did: whatever ends the process meanwhile is not this run. That is no progress either. Otherwise a step that fails
    /// every time would never come to a limit, as long as something ends the process now and then while it waits.
    /// <para>
    /// Not only at the first wait of an execution: a run can begin a step anew whose failure its code has caught before,
    /// and then wait on where it did.
    /// </para>
    /// </summary>
    private void TakeUpWait()
    {
        if (_waitsAgain || _state.AttemptsWithoutProgress is not { } count)
            return;

        _state.AttemptsWithoutProgress = count > 1 ? count - 1 : null;
        _waitsAgain = true;
    }

    /// <summary>The run goes on without what it waited for, or the attempt has failed: it counts like any other.</summary>
    private void CountAgain()
    {
        if (!_waitsAgain)
            return;

        _state.AttemptsWithoutProgress = _state.AttemptsWithoutProgress.GetValueOrDefault() + 1;
        _waitsAgain = false;
    }

    /// <summary>
    /// Has a run take its wait up again under a fresh message, where the broker counts every delivery of the old one and
    /// lets nobody set the count back (see <see cref="DeliverySlot.IsRedelivery"/>). Each process that ends while the run
    /// waits in it would otherwise cost an attempt, and the last one the run, although nothing of its own has failed. The
    /// fresh message is not traded in, so this does not go round.
    /// <para>
    /// Throws once the run is parked. Returns when the broker has not taken the wake-up: the run waits under this delivery
    /// then. Any other failure is the attempt's, as it would be without this.
    /// </para>
    /// </summary>
    /// <param name="name">The waiting step.</param>
    /// <param name="waitEndsUtc">When the wait ends by itself: the timer's due time, the awaited step's deadline.</param>
    /// <param name="message">What the run is doing meanwhile.</param>
    /// <param name="recordMessage">Whether the ledger says so too, in place of the run's last message.</param>
    private async Task TradeMessageInAsync(string name, DateTime waitEndsUtc, string message, bool recordMessage)
    {
        var id = FlowId;
        Exception? refused = null;
        try
        {
            await ParkAsync(
                waitEndsUtc,
                message,
                async () =>
                {
                    try
                    {
                        await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id)).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        refused = ex;
                        throw;
                    }
                },
                CancellationToken.None,
                recordMessage: recordMessage).ConfigureAwait(false);
        }
        catch (Exception ex) when (ReferenceEquals(ex, refused) && !_lease.IsLost)
        {
            _engineFailure = null;
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogWarning(
                    s.Error,
                    "Flow {FlowId} could not publish a fresh wake-up before it goes on waiting in step '{Step}', and waits under its redelivered message. The broker counts every delivery of that one: should more processes end while the run waits, it may be dead-lettered although nothing has failed.",
                    s.FlowId, s.Step));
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
            // Guarded: a throwing logging provider would replace the interruption, and the transport
            // would count the hand-back as a failed attempt.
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
    /// Records and returns the exception a call ends with at host stop when the run is not handed
    /// over. A cancellation on purpose (the executor's lease-contention poll throws the same
    /// type): the worker transport treats the job as not executed and redelivers it after the
    /// restart, and neither the step nor the run is faulted. Sticky, like a park (see
    /// <see cref="ThrowIfOver"/>): flow code that swallows it must not carry on into the next
    /// step with this one unfinished, nor return and have the run marked Succeeded.
    /// </summary>
    /// <param name="cause">What the call has ended with.</param>
    /// <param name="ofStep">Whether a step is left undecided by it (see <see cref="_stepInterrupted"/>).</param>
    private DurableFlowInterruptedException Interrupt(Exception cause, bool ofStep = true)
    {
        var interrupted = new DurableFlowInterruptedException(
            $"Host is stopping; durable flow '{FlowId}' stops here, and its delivery is handed back for redelivery.", cause);
        _interrupted = ExceptionDispatchInfo.Capture(interrupted);
        _stepInterrupted |= ofStep;
        return interrupted;
    }

    /// <summary>
    /// Ends a call whose caller has cancelled it. A host that is stopping decides, also where it has cancelled the
    /// caller's token itself (flow code that passes <c>ApplicationStopping</c> along): both mean "stop here", but
    /// only the interruption is read as a hand-back. A plain cancellation costs the delivery a failed attempt.
    /// </summary>
    private void ThrowIfCancelled(CancellationToken cancellationToken)
    {
        if (StopsWithTheHost(cancellationToken))
            throw Interrupt(new OperationCanceledException(_hostStopping));
        cancellationToken.ThrowIfCancellationRequested();
    }

    private bool StopsWithTheHost(CancellationToken cancellationToken)
        => _hostStopping.IsCancellationRequested && cancellationToken.IsCancellationRequested;

    /// <summary>
    /// Whether what a call made with the caller's token has thrown is to be read as the stop of the host. Judged by
    /// the token, not the type: some drivers report a cancelled command as an error of their own. A replay makes
    /// the call again, so nothing is lost by it, except where the run has been decided or is not this execution's
    /// any more.
    /// </summary>
    private bool IsHostStop(Exception ex, CancellationToken cancellationToken)
        => StopsWithTheHost(cancellationToken)
            && ex is not (DurableFlowInterruptedException or DurableFlowFailedException or DurableFlowLeaseLostException);

    private Task SuspendForTimerAsync(string name, DateTime wakeAtUtc, CancellationToken cancellationToken)
    {
        var id = FlowId;
        return ParkAsync(
            wakeAtUtc,
            $"Flow {FlowId} sleeping until {wakeAtUtc:O} at step '{name}'.",
            // The delay is measured when the wake-up is published, after the park's checkpoints and
            // its renewal join: a remainder measured before them would make the wake-up late by however
            // long they took. One already due publishes at once (the builder's zero-delay path).
            () => _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id), wakeAtUtc - UtcNow),
            cancellationToken,
            endsWithFlow: true);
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
            cancellationToken,
            endsWithFlow: true);
    }

    /// <summary>
    /// Commits a park — persist, publish the wake-up — and only then marks this execution
    /// suspended. The executor acknowledges a suspended execution's delivery, so the flag must
    /// never be up before the wake-up exists. Raised first, it would stay up after a failed save or
    /// publish: flow code that catches <see cref="Exception"/> around the step would carry on into the
    /// next context call, that call would throw "suspended", and the delivery would be acknowledged for
    /// a run nothing will ever wake — on the child path with a child ledger that was never enqueued. A
    /// failure is kept and surfaced again (see <see cref="ThrowIfOver"/> and
    /// <see cref="FlushProgressAsync"/>) so the attempt ends as the retriable failure it is even when
    /// the first throw was swallowed.
    /// <para>
    /// Once committed, this execution stops looking alive: renewal is stopped (and a renewal in
    /// flight joined) BEFORE the wake-up is published, and the lease is released right after it.
    /// The wake-up is the park's own continuation — a child that finishes at once, a timer
    /// hand-over — and it judges the lease in its way by whether it changes. A holder that still
    /// renews while the parked body unwinds (user <c>finally</c> blocks, <c>await using</c>, a
    /// catch-and-rethrow of the park's cancellation) would have it acknowledged as a duplicate, and the
    /// run would stay Running with nothing queued. See <see cref="FlowExecutionLease.EndForParkAsync"/>.
    /// </para>
    /// </summary>
    /// <param name="waitEndsUtc">When the wait ends that the run is parked for.</param>
    /// <param name="message">What the run is doing meanwhile.</param>
    /// <param name="publishWakeUp">Publishes what wakes the run up again.</param>
    /// <param name="cancellationToken">The caller's.</param>
    /// <param name="recordFailure">Whether a park that does not commit is kept as <see cref="_engineFailure"/>.</param>
    /// <param name="recordMessage">Whether the ledger says so too, in place of the run's last message.</param>
    /// <param name="endsWithFlow">Whether the wait is given up once the flow has ended without it (see <see cref="GiveUp"/>).</param>
    private async Task ParkAsync(
        DateTime waitEndsUtc,
        string message,
        Func<Task> publishWakeUp,
        CancellationToken cancellationToken,
        bool recordFailure = true,
        bool recordMessage = true,
        bool endsWithFlow = false)
    {
        try
        {
            ThrowIfCannotSuspend(CurrentCall);
            await SaveForSleepAsync(waitEndsUtc, cancellationToken, recordMessage ? message : null).ConfigureAwait(false);
            if (!await _lease.PauseRenewalAsync().ConfigureAwait(false))
            {
                // A renewal may still land: a store call that has not answered (see
                // PauseRenewalAsync). The wake-up judges the lease by whether it changes, so a renewal
                // that lands after the publish would read as a live holder running another job, and the
                // park's own continuation would be acknowledged as a duplicate.
                // Nothing is published: the attempt fails as retriable, and its redelivery carries
                // this same job, which a late renewal can never get acknowledged.
                throw new InvalidOperationException(
                    $"Durable flow '{FlowId}' could not park: its execution lease renewal did not stop within {FlowExecutionLease.DisposeJoinLimit} " +
                    "(a flow state store call that has not answered yet), and a renewal landing after the wake-up is published would have " +
                    "that wake-up acknowledged as a duplicate. Nothing was published; the delivery retries from the checkpoint.");
            }

            try
            {
                if (endsWithFlow)
                    _flowIsOver.Token.ThrowIfCancellationRequested();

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
        catch (Exception ex) when (recordFailure && !(endsWithFlow && _flowIsOver.IsCancellationRequested))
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
    /// the attempt leaves that scope without completing it. A wake-up that joins it, as on PostgreSQL and
    /// SQL Server, would be rolled back then, and the delivery acknowledged: nothing would wake the run again.
    /// </summary>
    internal static TransactionScope LeaveAmbientTransaction()
        // Not asked first whether there is one: that throws while a scope is complete and not disposed yet.
        => new(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);

    /// <summary>
    /// Refuses to suspend the run where that cannot be: inside the trigger of an awaited step, or its predicate
    /// (<see cref="ThrowIfInPredicate"/>). The step is marked as waiting already, so the next execution would not run
    /// the trigger again but wait, until the step's timeout, for the answer to a request that has yet to be sent. At
    /// host stop this only means that a short wait is handed back instead of handed over
    /// (<see cref="HandOverAtHostStopAsync"/>). Kept like a park that did not commit (<see cref="_engineFailure"/>): the
    /// attempt ends as retriable whatever flow code makes of it, and a corrected flow goes on from there.
    /// </summary>
    private void ThrowIfCannotSuspend(StepToken call)
    {
        ThrowIfInPredicate(call);
        if (TriggerAround(call) is not { } trigger)
            return;

        throw Refuse(
            $"The trigger of step '{trigger.Name}' of flow '{FlowId}' cannot suspend the run: the next execution would wait for an answer to a " +
            "request that was never sent. Await the timer or child flow in a step of its own before this one.");
    }

    /// <summary>
    /// Refuses an awaited step inside the trigger of another one. When the outer step times out, its trigger sends the
    /// request again under a new correlation id, and the inner step would be answered from its checkpoint: its own
    /// request would not be sent again. (A local step may run there; see <see cref="WarnIfSkippedInTrigger"/>.) Kept
    /// like the refusal above.
    /// </summary>
    private void ThrowIfAwaitedInTrigger(StepToken call)
    {
        if (TriggerAround(call) is not { } trigger)
            return;

        throw Refuse(
            $"Step '{call.Name}' of flow '{FlowId}' cannot run inside the trigger of step '{trigger.Name}': when that step times out, its trigger " +
            "sends the request again under a new correlation id, and an awaited step inside it would be skipped then. Await it in a step of its " +
            "own before this one.");
    }

    /// <summary>
    /// Refuses, inside the predicate of an awaited step, what waits: another awaited step, a timer, a child flow that has
    /// not ended. The next messages would queue up behind it, and a call that suspends the run would take the message
    /// in hand with it. A local step may run there, and does so once for the whole wait (see <see cref="GetStep"/>).
    /// Kept like the refusals of a trigger; <see cref="JudgingMessages"/> says what becomes of the message.
    /// </summary>
    private void ThrowIfInPredicate(StepToken call)
    {
        for (var outer = call.Parent; outer is not null; outer = outer.Parent)
        {
            if (outer.IsPredicate)
            {
                throw Refuse(
                    $"Step '{call.Name}' of flow '{FlowId}' cannot run inside the predicate of step '{outer.Name}': an awaited step, a timer or a " +
                    "child flow that has not ended would hold up every later message. Only a local step (StepAsync) may run there. Wait once the " +
                    "answer is in, in a step of its own after this one.");
            }
        }
    }

    /// <summary>
    /// The awaited step whose trigger makes <paramref name="call"/>, at whatever depth inside it; <c>null</c> for any other
    /// call, one that a predicate makes while the trigger is still running included.
    /// </summary>
    private static StepToken? TriggerAround(StepToken call)
    {
        for (var outer = call.Parent; outer is { IsPredicate: false }; outer = outer.Parent)
        {
            if (outer.Triggering)
                return outer;
        }

        return null;
    }

    /// <summary>The step call this code runs for. (The second only for one whose caller has suppressed the flow of the execution context.)</summary>
    private StepToken CurrentCall => ActiveStepOwner.Value ?? Volatile.Read(ref _innermostStep)!;

    /// <summary>Keeps the refusal of something flow code asked for in the wrong place (see <see cref="_engineFailure"/>).</summary>
    private InvalidOperationException Refuse(string message)
    {
        var refusal = new InvalidOperationException(message);
        _engineFailure = ExceptionDispatchInfo.Capture(refusal);
        return refusal;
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
    /// + StateExpiry), never to "now + a remainder measured earlier". That one would creep forward with
    /// the clock between the measurement and each save: a second save for the same wait (a first-pass
    /// park checkpoints twice, a hop, a replay) would never find the ancestors covered, and would
    /// rewrite every one of them — bumping each revision — for a floor they already have.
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
        // stamps the lease columns). A descendant parking beyond the ancestor's StateExpiry would
        // silently expire the ancestor, and the eventual completion wake-up would find no state. Short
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
    /// wait needs would never cover the next, and every awaited step of a child would rewrite the whole
    /// ledger of every ancestor. Steps that start within this slack find the ancestors covered and only
    /// read them.
    /// </summary>
    private TimeSpan AncestorFloorSlack => _options.StateExpiry / 10;

    /// <summary>
    /// Retention extension of the WHOLE ancestor chain whenever this run waits. Each
    /// <see cref="FlowRunStatus.Running"/> ancestor whose <see cref="FlowState.RetainUntilUtc"/>
    /// floor does not yet cover the wait and the idle margin behind it gets it raised to
    /// <paramref name="retainUntil"/> — that much plus <see cref="AncestorFloorSlack"/> — and its row
    /// re-stamped with the matching TTL. The walk stops at a terminal or operator-suspended run, which
    /// is not waiting on this chain, and at an absent row, which is never resurrected.
    /// <para>
    /// A store failure PROPAGATES: the callers all publish their wake-up only after this returns, so
    /// the park fails with nothing published and the transport redelivers the execution, which
    /// replays to the same step and retries the chain. Swallowed, it would let the child park
    /// "successfully" while the parent it will complete into expires mid-wait, and every step past the
    /// parent's child-await would be lost with the parent's checkpoints. The chain is walked to the
    /// root with cycle detection; a chain that revisits an id or exceeds
    /// <see cref="MaxAncestorLedgerDepth"/> fails the run terminally (deterministic on every replay)
    /// rather than being truncated in silence.
    /// </para>
    /// <para>
    /// A LOST compare-and-swap is not success. The write that won proves only that the ancestor is
    /// alive, not that it knows of this park: the executor's per-attempt save stamps the plain
    /// StateExpiry, and so does a parent that parks again on a look at this run from before its sleep
    /// was stored. The ancestor's row would then expire under this run's wait. So the ancestor is
    /// re-read after a lost race: when the write that won already carries a floor reaching this park
    /// (another extension of the same chain, or an earlier attempt of this one), the retention is
    /// proven and the walk moves on; otherwise the extension is tried again against the new revision,
    /// <see cref="MaxAncestorExtensionAttempts"/> attempts in all. Losing every one abandons the park
    /// (nothing published) so the delivery retries it later, exactly like a store failure.
    /// </para>
    /// <para>
    /// Every write here advances the ancestor's revision — it has to, the floor lives in the ledger —
    /// so it can cost an actively-executing ancestor one checkpoint: its next save loses the
    /// compare-and-swap and its delivery replays from the last one, now carrying the floor. Every
    /// write of the ancestor after this one carries the floor forward (see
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
            // the walk would leave the CURRENT run, which is waiting on this very chain, with its
            // plain expiry, to lapse mid-park. Look again, currently, before stopping. A null second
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
                // failure abandons the park — a throwing logging provider would turn "ancestor gone,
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
        ThrowIfOver();

        // Replaces a report still waiting to be stored: the last message wins.
        Volatile.Write(ref _pendingProgress, message);
        if (!ProgressWriteIsDue())
            return Task.CompletedTask;

        // Asked again once the write has its turn: of several reports that found the interval over at
        // the same time and queued here, only the first still has a reason to rewrite the ledger — and
        // none has once a write in front took this report along.
        return SaveAsync(cancellationToken, prepare: () => Volatile.Read(ref _pendingProgress) is not null && ProgressWriteIsDue(), ofStep: false);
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
        ThrowIfOver();
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        return _state.Values is not null && _state.Values.TryGetValue(key, out var json)
            ? AsyncResponseJson.DeserializeFlowData<TValue>(json, out _)
            : default;
    }

    /// <inheritdoc />
    public Task SetValueAsync<TValue>(string key, TValue value, CancellationToken cancellationToken = default)
    {
        ThrowIfOver();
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
            // Only a new key: a run that sets the same one at every start, and then ends its process, gets no further.
            if (!values.ContainsKey(key))
                NoteProgress();
            values[key] = json;
            _state.Values = values;
            return true;
        }, ofStep: false);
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
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(input);
        if (flowId is not null)
            ArgumentException.ThrowIfNullOrWhiteSpace(flowId);

        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.ChildFlow, cancellationToken).ConfigureAwait(false));
        var checkpoint = GetStep(name, active.Call);
        var breadcrumb = checkpoint.ChildFlowId;
        if (breadcrumb is not null && flowId is not null && !string.Equals(breadcrumb, flowId, StringComparison.Ordinal))
        {
            throw new DurableFlowFailedException(
                $"Step '{name}' of flow '{FlowId}' is already bound to child flow id '{breadcrumb}', " +
                $"but this execution requested '{flowId}'. A durable step must keep the same child id on every replay.");
        }

        // The id in the ledger is the child's, whichever it is: the engine may have had to take another than its first choice,
        // and the build that has started the child may have had other rules for ids. So only a new one is judged.
        var childFlowId = breadcrumb ?? flowId ?? ChildFlowIds.FirstChoice(FlowId, name);
        if (breadcrumb is null && FlowStateConcurrency.FlowIdNotPortable(childFlowId) is { } rejection)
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

        ThrowIfCancelled(cancellationToken);

        // Settled before the child's ledger is created (see StepAsync).
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.ChildFlow).ConfigureAwait(false);

        // Both child reads are current (IFlowStateStore.LoadCurrentAsync). What they return is
        // validated and, when terminal, memoized into THIS parent's ledger — a write fenced by the
        // parent's revision and lease, neither of which covers the child's ledger. Under a reused child
        // id a lagging copy can still show the previous run. Its failure would be memoized and fail the
        // parent for good while the current child is still running, its success would let the parent go
        // on without the child's result, and every replay would answer from that memo. A copy bound to
        // different work would fail the ownership check terminally.
        var child = await AsEngineAsync(() => _store.LoadCurrentAsync(childFlowId, cancellationToken), cancellationToken).ConfigureAwait(false);
        if (breadcrumb is not null && (child is null || !IsChildOfStep(child, name)))
        {
            // The breadcrumb is persisted only after the child state exists, so a missing child
            // here means its ledger expired (StateExpiry) or was deleted while this parent was
            // suspended, also where another run has its id by now. Its outcome is unknowable;
            // re-running it blind would re-execute side effects of a possibly-completed run. Fail
            // deterministically instead.
            throw new DurableFlowFailedException(
                $"Child flow '{childFlowId}' has no state (expired or deleted{(child is null ? "" : ", and another run has its id by now")}) while parent flow '{FlowId}' was waiting on step '{name}'. " +
                "Its outcome is unknown, so it is not re-run automatically. Size DurableFlowOptions.StateExpiry beyond the longest child idle time, " +
                "or start a new parent run to re-execute the work.");
        }

        var created = false;
        for (var taken = 1; ; taken++)
        {
            if (child is null)
            {
                // Before anything is created: this step is about to suspend the run (see ParkAsync).
                ThrowIfCannotSuspend(active.Call);

                // Create the child BEFORE persisting the breadcrumb: "breadcrumb exists" must always
                // imply "child state existed", which keeps the expired-child check above sound. A crash
                // between the two writes is safe — the child id is deterministic, so the re-delivered
                // parent execution loads this child instead of re-creating it. (Where it finds another id
                // to be free, it creates another child, and the first one is never executed: only what the
                // breadcrumb names is enqueued.)
                //
                // The input is refused only here, where it would be stored: a parent already past this step, or
                // waiting for a child that exists already, must not fail its replay over it.
                if (ValueTupleGuard.FindIn(typeof(TInput)) is { } tuple)
                    throw new ArgumentException(ValueTupleGuard.Refusal($"The input of child flow '{typeof(TFlow).Name}' (step '{name}')", tuple), nameof(input));
                child = CreateChildState<TFlow, TInput>(childFlowId, name, inputJson);
                var fresh = child;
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
                    // Guarded: the child's ledger now exists. A throw here would fail the attempt before the
                    // breadcrumb below is persisted. The replay recovers (it loads the child), but a throw
                    // that repeats would dead-letter a parent whose child was created and never enqueued.
                    SafeLog.Try(
                        (Logger: _logger, FlowId, ChildFlowId: childFlowId, Step: name),
                        static s => s.Logger.LogDebug("Flow {FlowId} started child flow {ChildFlowId} for step '{Step}'.", s.FlowId, s.ChildFlowId, s.Step));
                    break;
                }

                child = await AsEngineAsync(
                    async () => await _store.LoadCurrentAsync(childFlowId, cancellationToken).ConfigureAwait(false)
                        ?? throw new InvalidOperationException($"Child flow '{childFlowId}' was created concurrently but could not be loaded."),
                    cancellationToken).ConfigureAwait(false);
            }

            // With an id that the engine has chosen, somebody else's run makes no parent fail: the child gets another id.
            if (breadcrumb is not null || flowId is not null || IsChildOfStep(child, name) || taken >= ChildFlowIds.MaxChoices)
                break;

            childFlowId = ChooseAnotherChildId(name, childFlowId, child, taken);
            child = await AsEngineAsync(() => _store.LoadCurrentAsync(childFlowId, cancellationToken), cancellationToken).ConfigureAwait(false);
        }

        if (!created)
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
            if (child.Status is not (FlowRunStatus.Succeeded or FlowRunStatus.Failed))
                ThrowIfCannotSuspend(active.Call);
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
            // and awaited-step parity) so a cancellation here cannot leave the memo in doubt.
            // The caller gets the SNAPSHOT — the reduced shape the memo holds (no ambient Context,
            // nested child-step results elided) — on the first completion exactly as on every
            // replay, which reads it back from the memo above. The loaded child is a richer object
            // than any re-execution will ever see: returned here, it could have parent logic branch
            // differently (or fail) after a restart, on a step it has already completed.
            case FlowRunStatus.Succeeded:
            {
                var snapshotJson = FlowStateJson.SerializeSnapshot(child);
                await CompleteStepAsync(name, checkpoint, snapshotJson, CancellationToken.None, kind: DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                return MaterializeChildSnapshot(name, snapshotJson);
            }

            case FlowRunStatus.Failed:
            {
                var snapshotJson = FlowStateJson.SerializeSnapshot(child);
                await CompleteStepAsync(name, checkpoint, snapshotJson, CancellationToken.None, failedChild: child, kind: DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                var snapshot = MaterializeChildSnapshot(name, snapshotJson);
                ThrowIfChildFailed(snapshot, failOnChildFailure);
                return snapshot;
            }

            default:
                await NotifyStepAsync(static (o, e) => o.OnStepWaitingAsync(e), name, DurableFlowStepKind.ChildFlow).ConfigureAwait(false);
                if (breadcrumb is not null)
                    TakeUpWait();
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
        ThrowIfOver();
        ThrowIfUnusable(name, "Step name");
        ArgumentNullException.ThrowIfNull(trigger);

        using var active = EnterStep(await TakeStepAsync(name, DurableFlowStepKind.Awaited, cancellationToken).ConfigureAwait(false));
        ThrowIfInPredicate(active.Call);
        ThrowIfAwaitedInTrigger(active.Call);
        var checkpoint = GetStep(name, active.Call);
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
        // waiter below anyway. Null only when the channel declares nothing: the ledger then gets the
        // plain TTL, and every replay waits in full again.
        var waitWindow = stepTimeout ?? _channelDefaultWaitTimeout;

        // Settled before the trigger, or before a re-attach adopts a recovered checkpoint's revision
        // (see StepAsync).
        await SettleUncertainSaveAsync().ConfigureAwait(false);
        await NotifyStepAsync(static (o, e) => o.OnStepStartingAsync(e), name, DurableFlowStepKind.Awaited, correlationId).ConfigureAwait(false);

        if (reattach && checkpoint.AwaitDeadlineUtc is { } awaitDeadline)
        {
            // The deadline persisted at the FIRST arm is the step's fault clock across
            // executions: a replay arms the REMAINDER, never a fresh full window. Recomputed per
            // attempt, the window would let every redelivery inside the timeout restart both the fault
            // clock and the ledger TTL from zero: with a remote system that never answers, the run
            // would neither complete nor raise an alarm, and stay alive indefinitely.
            var remainingWindow = awaitDeadline - UtcNow;
            if (remainingWindow <= TimeSpan.Zero)
            {
                await EndAtDeadlineAsync(name, checkpoint, correlationId, awaitDeadline, "while no execution was live").ConfigureAwait(false);
                return StoredResponse<TResponse>(name, checkpoint);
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

        // Before anything is registered: what an earlier execution registered takes the answer meanwhile. (Not where
        // that cannot be; see HandsWaitsOver.)
        var isTakenUp = IsOfEarlierExecution(name, isUnderWay: reattach);
        if (isTakenUp)
            TakeUpWait();
        if (TradesMessageIn(begunEarlier: isTakenUp && HandsWaitsOver, cancellationToken))
        {
            // An answer that was recovered since this execution read its ledger. The wake-up that came with it finds the
            // run taken, and the ledger would refuse the checkpoint of the hand-over.
            if (await TryShortCircuitRecoveredCheckpointAsync(name, checkpoint, CancellationToken.None).ConfigureAwait(false))
                return StoredResponse<TResponse>(name, checkpoint);

            await TradeMessageInAsync(
                name,
                checkpoint.AwaitDeadlineUtc ?? UtcNow,
                $"Flow {FlowId} waiting for the response to step '{name}' (continuing under a fresh delivery).",
                recordMessage: false).ConfigureAwait(false);
        }

        IReadOnlyCollection<Guid>? superseded = null;
        // Never disposed: a predicate that outlasts the wait may still cancel it, and there is nothing to free.
        var cannotJudge = until is null ? null : new CancellationTokenSource();
        var judge = until is null ? null : JudgingMessages(until, active.Call, correlationId, cannotJudge!, cancellationToken);
        IAsyncResponseWaiter<TResponse>? waiter;
        try
        {
            // A channel that cannot take the wait up is no failure of the step: its request is out already, or has
            // not been sent.
            waiter = await AsEngineAsync(() => RegisterAsync(stepTimeout), CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (!reattach && IsRefusedForGood(ex, typeof(TResponse)))
        {
            _engineFailure = null;
            throw;
        }
        catch (Exception ex) when (ChannelOutage.IsMarked(ex))
        {
            _engineFailure = null;
            waiter = await WaitForChannelAsync(name, checkpoint, correlationId, reattach, stepTimeout, RegisterAsync, ex, cancellationToken).ConfigureAwait(false);
            if (waiter is null)
                return StoredResponse<TResponse>(name, checkpoint);
        }

        async Task<IAsyncResponseWaiter<TResponse>> RegisterAsync(TimeSpan? window)
        {
            // Ahead of each try, so this execution's own registration is not among them.
            if (reattach)
                superseded = await FindRegistrationsAsync(correlationId, name).ConfigureAwait(false);
            return await CreateWaiterAsync(correlationId, judge, window, name).ConfigureAwait(false);
        }

        if (!reattach && _flowIsOver.IsCancellationRequested)
        {
            // The flow has ended without this step, whose request has not been sent. Nobody wants the answer.
            await waiter.DisposeAsync().ConfigureAwait(false);
            _flowIsOver.Token.ThrowIfCancellationRequested();
        }

        var handsOver = HandsWaitsOver && waiter is IRecoveryRetainingWaiter;
        var triggerCompleted = reattach;
        // The stored step is pending on this correlation id and its request may be out: what the next
        // execution re-attaches to when this one ends without the answer (see EndWaitAsync).
        var answerOutstanding = reattach;
        var waitEnded = false;
        var notifyCompletion = false;
        using var waiting = new FlowExecutionLease.Wait(_lease);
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
                await EndWaitAsync(waiter, answerExpected: false, cancellationToken).ConfigureAwait(false);
                waitEnded = true;

                // The run has no place when it has waited for the channel.
                await GoOnInTurnAsync(name, await ReturnToSlotAsync().ConfigureAwait(false)).ConfigureAwait(false);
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
                // and such a wait starts its clock anew at every attempt.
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
                active.Call.Triggering = true;
                try
                {
                    // As in a wait made through the builder: a job that the trigger enqueues, and outbound code
                    // that asks for the ambient id, belong to this request.
                    using var ambient = AsyncResponseContext.PushCorrelationId(correlationId);
                    await trigger(correlationId).ConfigureAwait(false);
                }
                finally
                {
                    active.Call.Triggering = false;
                }

                triggerCompleted = true;
            }
            else
            {
                // A replay re-attaching to an in-flight wait covers the wait again, exactly as the
                // fresh path above does and for the reason a timer's replay does it (see
                // DelayCoreAsync): a wait that outlives its ledger would strand the run. With a
                // persisted deadline the window is the REMAINDER (shrunk above); a ledger without one
                // gets the full window again, and its fault clock restarts. A window-less re-attach
                // keeps the stamp the executor already wrote, and stores only that this execution
                // waits again.
                if (waitWindow is { } replayWindow)
                    await SaveForSleepAsync(checkpoint.AwaitDeadlineUtc ?? UtcNow.Add(replayWindow), cancellationToken).ConfigureAwait(false);
                else if (_waitsAgain)
                    await SaveAsync(cancellationToken).ConfigureAwait(false);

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

                var hop = HandOverAfter(name, handsOver, waitWindow);

                waiting.Begin();

                // With the answer here already there is no wait, and no turn to lose over it.
                if (!waiter.ResponseTask.IsCompleted && !OnlyUnwinds) // or nobody would take the place back
                    _slot?.Leave();
                arrived = hop is { } time
                    ? await WaitOrHandOverAsync(name, checkpoint, active.Call, waiter, time, cannotJudge?.Token ?? CancellationToken.None, cancellationToken).ConfigureAwait(false)
                    : await WaitForResponseAsync(name, checkpoint, waiter is IRecoveryRetainingWaiter, handsOver, waiter.ResponseTask, cannotJudge?.Token ?? CancellationToken.None, cancellationToken).ConfigureAwait(false);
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
            // it exists nowhere else, so the completion checkpoint must not be interruptible. A
            // cancellation here would leave `pending` set with the response already consumed, and the
            // redelivered execution would re-attach to a correlation id nothing can answer.
            await CompleteStepAsync(name, checkpoint, AsyncResponseJson.Serialize(response), CancellationToken.None, kind: DurableFlowStepKind.Awaited, correlationId: correlationId, notify: false).ConfigureAwait(false);
            notifyCompletion = true;
            return response;
        }
        catch (OperationCanceledException ex) when (triggerCompleted && _suspended is null)
        {
            await SettleLeaseAsync().ConfigureAwait(false);

            // SETTLE the handoff before deciding. A point-in-time IsCompletedSuccessfully check
            // would race the channel's dispatch: the response can win the task a moment after the
            // check, and leave a consumed response behind a still-pending ledger. Disposing the
            // waiter cancels its response task unless something already completed it (see
            // IAsyncResponseWaiter.ResponseTask), so after this await the task is TERMINAL
            // and the decision below is the race's single authoritative outcome.
            //
            // The caller's own token is what gives the wait up for good, and so does a flow that ends its run
            // without this step. Any other cancellation (the lost lease, an observer's timeout) ends this
            // execution only, and so does a host stop, whichever token it reached first: flow code that passes
            // ApplicationStopping along means "stop here", and the next execution waits for the same answer.
            var keepsRegistration = answerOutstanding
                && (_lease.IsLost
                    || (_flowIsOver.IsCancellationRequested ? !_runEnds : _hostStopping.IsCancellationRequested || !cancellationToken.IsCancellationRequested));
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
                if (await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Fault: fault), answered: true).ConfigureAwait(false) && keepsRegistration)
                    await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
                _lease.ThrowIfLost(fault);
                if (_hostStopping.IsCancellationRequested)
                    throw Interrupt(ex);
                throw;
            }

            // Nothing was delivered, so nothing is at risk: a lost lease only says that another
            // worker may have the run.
            _lease.ThrowIfLost(ex);

            // The flow has ended, and with it what this execution does about the step (see GiveUp).
            if (_flowIsOver.IsCancellationRequested)
                throw;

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

            // The wait has ended because a message could not be judged any more (see JudgingMessages).
            _engineFailure?.Throw();

            // Cancellation won the settlement (the task is now canceled; nothing was delivered).
            // WAIT-SIDE cancellation is infrastructure, not a step verdict: the channel cancels
            // in-flight waiters when it is disposed at host shutdown, and the caller's token
            // means "stop this execution", not "the step failed" — the remote operation is still
            // in flight. The persisted breadcrumb must survive untouched so the redelivered
            // execution RE-ATTACHES to the same correlation id; marking the checkpoint faulted
            // here would turn every graceful shutdown mid-await into a fresh-correlation restart
            // that sends the remote request again. (A response that never arrives still faults via
            // the step timeout.)
            //
            // The filter keeps this branch away from TRIGGER-thrown cancellation (an HttpClient
            // timeout surfaces as TaskCanceledException): the request may never have left the
            // process, so that case falls through to the fault path below and restarts fresh.
            throw;
        }
        catch (Exception ex) when (_suspended is null)
        {
            var keepsRegistration = false;
            await SettleLeaseAsync().ConfigureAwait(false);
            var isRecorded = false;
            if (triggerCompleted)
            {
                // The remote request is in flight (or already answered). SETTLE the handoff
                // before deciding, exactly as the cancellation branch does: after this await the
                // response task is terminal and the decision below is authoritative.
                //
                // Unless the wait itself has failed (timed out, say, which restarts the step under a
                // new id below), the next execution re-attaches to it, lease lost or not, and an
                // answer that lands before it does needs the registration.
                keepsRegistration = answerOutstanding && !checkpoint.Faulted && (_lease.IsLost || !waiter.ResponseTask.IsFaulted);
                await EndWaitAsync(waiter, keepsRegistration, cancellationToken).ConfigureAwait(false);
                waitEnded = true;

                if (waiter.ResponseTask.IsCompletedSuccessfully)
                {
                    // The response was won. Task.WaitAsync hands back a completed task BEFORE it
                    // consults the token, so a lease lost in the same instant the response landed
                    // returns the payload and lands here (not in the cancellation branch) when the
                    // fenced completion save trips ThrowIfLost — and the clock-based check inside
                    // that save can trip on its own in the same window. Settled exactly as the
                    // cancellation branch settles it: otherwise the redelivered execution would
                    // re-attach to a consumed correlation id, burn the step timeout, and send the
                    // request again.
                    var received = await SettleWonResponseAsync(name, checkpoint, waiter.ResponseTask.Result, correlationId, ex).ConfigureAwait(false);
                    notifyCompletion = true;
                    return received;
                }

                if (!waiter.ResponseTask.IsFaulted)
                {
                    // Nothing was delivered and the wait itself did not fault: the throw came from
                    // OUTSIDE the wait (a step observer, the logger, the replay branch's ledger
                    // re-extension) while the remote request was already sent. A step marked as
                    // faulted would send it AGAIN, under a fresh correlation id: the double-send the
                    // breadcrumb exists to prevent. Keep it: the next execution re-attaches, or the
                    // persisted deadline faults it.
                    var message = FlowLedgerText.Describe(ex);
                    await SaveAsync(
                        CancellationToken.None,
                        cause: ex,
                        prepare: () =>
                        {
                            checkpoint.Message = message;
                            CountAgain();
                            return true;
                        },
                        makeRoom: () => HalveMessage(checkpoint)).ConfigureAwait(false);
                    throw;
                }
            }
            else if (answerOutstanding && ex is not DurableFlowFailedException)
            {
                // The trigger has failed, and that does not say that nothing came of its request: the remote system may
                // do the work within the call and publish the outcome, and only the reply to the call is lost. So the
                // wait is ended here, too, before anything is decided, and what it has got counts for more. (Not against
                // a trigger that fails the run by design, which is flow code's decision.)
                //
                // But first the failure is stored, while somebody listens here: what comes meanwhile counts as well, and what
                // comes later is ignored. With nobody here and the step still waiting by the ledger, a refusal would go to
                // recovery, which ends the run over it, and flow code would not hear of it.
                if (!waiter.ResponseTask.IsCompleted && !_lease.IsLost)
                {
                    try
                    {
                        await SaveFaultAsync(checkpoint, ex).ConfigureAwait(false);
                        isRecorded = true;
                    }
                    catch (Exception)
                    {
                        // Offered again below, unless something has come.
                    }
                }

                // The registration stays until the failure is recorded. That may not come about, and the step is pending
                // then. And the dispose that keeps it also judges what is still on its way from the server.
                keepsRegistration = true;
                await EndWaitAsync(waiter, keepsRegistration, cancellationToken).ConfigureAwait(false);
                waitEnded = true;

                if (waiter.ResponseTask.IsCompletedSuccessfully)
                {
                    WarnOfFailedTrigger(name, correlationId, ex, "The step goes on with that answer. The trigger does not run again, so " + (active.Call.FailedInTrigger is { } undone
                        ? $"step '{undone.Name}' inside it, which has failed, stays undone."
                        : "what it had yet to do stays undone."));
                    checkpoint.Message = null;
                    var received = await SettleWonResponseAsync(name, checkpoint, waiter.ResponseTask.Result, correlationId, ex).ConfigureAwait(false);
                    notifyCompletion = true;
                    return received;
                }

                if (RefusalIn(waiter.ResponseTask) is { } refusal)
                {
                    WarnOfFailedTrigger(name, correlationId, ex, "The step fails over that answer.");
                    if (await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Fault: refusal), answered: true).ConfigureAwait(false))
                        await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
                    _lease.ThrowIfLost(refusal);
                    ExceptionDispatchInfo.Throw(refusal);
                }
            }

            // Timeout, trigger failure (including trigger-thrown cancellation), or a faulted
            // wait: record it so the next execution restarts this step fresh instead of
            // re-attaching to a dead correlation id. The original failure rides along as `cause`
            // so a rejected save cannot displace it.
            //
            // The same whatever has become of the lease: only a trigger that has returned leaves a wait behind. (A breadcrumb
            // may be in the ledger although saving it ended in an error.)
            if (!isRecorded)
                isRecorded = await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Fault: ex), answered: triggerCompleted).ConfigureAwait(false);
            answerOutstanding = false;
            if (keepsRegistration && isRecorded)
                await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
            _lease.ThrowIfLost(ex);

            // Only what a replay does again. The outcome of a wait has been consumed, and flow code has to hear it.
            if (!triggerCompleted && IsHostStop(ex, cancellationToken))
                throw Interrupt(ex);
            throw;
        }
        finally
        {
            // Unless a catch above or a hand-over has: the first dispose decides what becomes of the registration.
            if (!waitEnded && _suspended is null)
                await EndWaitAsync(waiter, answerOutstanding && _lease.IsLost, cancellationToken).ConfigureAwait(false);

            // The answer is stored by now, so waiting for the turn cannot cost it.
            var turn = await ReturnToSlotAsync().ConfigureAwait(false);
            waiting.Dispose();

            // Notification is outside the response-settlement catches: an observer failure
            // must end this attempt after its durable checkpoint, not checkpoint and notify twice.
            if (!notifyCompletion)
            {
                await GoOnWithFailureAsync(name, turn).ConfigureAwait(false);
            }
            else
            {
                await NotifyStepAsync(static (o, e) => o.OnStepCompletedAsync(e), name, DurableFlowStepKind.Awaited, correlationId, checkpoint.WakeAtUtc).ConfigureAwait(false);
                await GoOnInTurnAsync(name, turn).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The deadline of a step has passed while nobody could wait for its answer. Recovery may have consumed the
    /// response and completed the step in that gap. This returns then: its checkpoint is preferred over a
    /// fault (same authority argument as the post-registration short-circuit in <see cref="AwaitStepCoreAsync"/>). Otherwise settles
    /// exactly like the live timeout the waiter would have produced: the fault is recorded so the next execution
    /// restarts the step fresh, and the exception propagates as retriable for the transport's bounded redelivery.
    /// </summary>
    private async Task EndAtDeadlineAsync(string name, FlowStepState checkpoint, string correlationId, DateTime deadline, string during)
    {
        if (await TryShortCircuitRecoveredCheckpointAsync(name, checkpoint, CancellationToken.None).ConfigureAwait(false))
            return;

        var timedOut = new TimeoutException(
            $"Timed out waiting for response for correlationId {correlationId}: the await deadline {deadline:O} elapsed {during}.");
        await SaveFaultAsync(checkpoint, timedOut).ConfigureAwait(false);
        await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
        throw timedOut;
    }

    /// <summary>
    /// Waits until the response channel takes up the wait of step <paramref name="name"/>, which it could not because it is out
    /// of reach (<see cref="ChannelOutage"/>). Nothing has failed that is the flow's: the request has not been sent, or is out
    /// already. So the run gives its place to other jobs and tries again and again, until something happens that ends
    /// any other wait.
    /// <para>
    /// For <see cref="ChannelPatience"/> at most. A server may leave a call that is not allowed without an answer, and a
    /// permission that is missing looks like an outage then, which nobody ends. The attempt fails after that, and the
    /// next one begins anew, until the transport has had enough of them.
    /// </para>
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="checkpoint">Its in-memory checkpoint.</param>
    /// <param name="correlationId">The id it waits for.</param>
    /// <param name="reattach">Whether its request is out already.</param>
    /// <param name="stepTimeout">How long it may take from now on.</param>
    /// <param name="register">One try, for a wait of the given length.</param>
    /// <param name="outage">What the first try has failed with.</param>
    /// <param name="cancellationToken">The caller's.</param>
    /// <returns>The wait, or <c>null</c> when the step has got its answer from recovery meanwhile. Either way flow code may go on.</returns>
    private async Task<IAsyncResponseWaiter<TResponse>?> WaitForChannelAsync<TResponse>(
        string name,
        FlowStepState checkpoint,
        string correlationId,
        bool reattach,
        TimeSpan? stepTimeout,
        Func<TimeSpan?, Task<IAsyncResponseWaiter<TResponse>>> register,
        Exception outage,
        CancellationToken cancellationToken) where TResponse : IAsyncResponsePayload
    {
        // The server that has the channel often has the ledgers as well.
        using var waiting = _lease.BeginWait();
        // The in-memory transport goes on with its jobs until the end of its drain (see HandsWaitsOver).
        var hostStopping = _workerTransport is InMemoryWorkerTransport ? CancellationToken.None : _hostStopping;
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lease.LostToken, _flowIsOver.Token, hostStopping);
        var deadline = reattach ? checkpoint.AwaitDeadlineUtc : null;
        var since = _timeProvider.GetTimestamp();
        var lookedAt = since;
        var gap = FirstLedgerLook;
        var warnAgainAt = LongChannelOutage;
        var hop = HandsWaitsOver ? MessageBudget() : null;
        try
        {
            for (var failures = 1; ; failures++)
            {
                var away = _timeProvider.GetElapsedTime(since);
                if (away >= ChannelPatience)
                {
                    // No failure of the step's, whatever flow code makes of it (see AsEngineAsync).
                    var givesUp = new InvalidOperationException(
                        $"Step '{name}' of flow '{FlowId}' could not begin to wait for its response: the response channel has been out of reach for {ChannelPatience}. " +
                        $"The delivery is retried. {PermissionHint}", outage);
                    _engineFailure = ExceptionDispatchInfo.Capture(givesUp);
                    throw givesUp;
                }

                // At first, and then at growing distances: an outage is the same news for every flow.
                var isNews = failures == 1 || away >= warnAgainAt;
                if (away >= warnAgainAt)
                    warnAgainAt *= 2;
                SafeLog.Try(
                    (Logger: _logger, Level: isNews ? LogLevel.Warning : LogLevel.Debug, Error: outage, FlowId, Step: name, Away: away, Hint: away >= LongChannelOutage ? " " + PermissionHint : string.Empty),
                    static s => s.Logger.Log(
                        s.Level,
                        s.Error,
                        "Flow {FlowId} cannot wait for the response to step '{Step}' yet, because the response channel is out of reach, for {Away} so far. Other jobs run meanwhile, and the step goes on once the channel is back; after {Limit} the attempt fails.{Hint}",
                        s.FlowId, s.Step, s.Away, ChannelPatience, s.Hint));

                if (!OnlyUnwinds)
                    _slot?.Leave();

                // No delivery is held for longer than its message lives. This does not go on for ever: an execution that cannot
                // begin its step has led nowhere, and counts.
                if (away >= hop && DurableFlowExecutor.MayHaveFreshMessage(_state))
                {
                    hop = null;
                    await TradeMessageInAsync(
                        name,
                        deadline ?? UtcNow,
                        $"Flow {FlowId} waiting for the response channel in step '{name}' (continuing under a fresh delivery).",
                        recordMessage: false).ConfigureAwait(false);
                }

                var pause = AsyncResponseRetry.Backoff(failures, ChannelRetryBaseDelay, MaxChannelRetryDelay);
                await EngineGuardTimers.Delay(Until(deadline, pause), _timeProvider, ends.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                await ThrowIfNoLongerWaitingAsync().ConfigureAwait(false);

                // Recovery may complete the step in another process, as during any wait.
                if (reattach && _timeProvider.GetElapsedTime(lookedAt) >= gap)
                {
                    if (await LookAtLedgerAsync(name, checkpoint, keepsRecovery: _recoverableSubscriber is not null, ends.Token).ConfigureAwait(false))
                        return await GoOnWithoutWaitAsync().ConfigureAwait(false);
                    lookedAt = _timeProvider.GetTimestamp();
                    gap = gap * 2 < MaxLedgerLookGap ? gap * 2 : MaxLedgerLookGap;
                }

                var window = deadline is null ? stepTimeout : deadline - UtcNow;
                if (window <= TimeSpan.Zero && deadline is { } passed)
                {
                    await EndAtDeadlineAsync(name, checkpoint, correlationId, passed, "while the response channel was out of reach").ConfigureAwait(false);
                    return await GoOnWithoutWaitAsync().ConfigureAwait(false);
                }

                try
                {
                    var registering = register(window);
                    await EngineGuardTimers.WaitAsync(registering, Until(deadline, AsyncResponseChannelOptions.MaxTimerBackedTimeout), _timeProvider, ends.Token)
                        .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    if (!registering.IsCompleted)
                    {
                        // It cannot be cancelled, and takes as long as the channel's own limits.
                        _ = TakeBackAsync(registering, name, checkpoint.AwaitDeadlineUtc, reattach ? correlationId : null);
                        continue;
                    }

                    var waiter = await registering.ConfigureAwait(false);
                    if (reattach)
                    {
                        // The run waits on. But a lease in doubt would be lost with the end of this wait.
                        await SettleLeaseAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        // The request is flow code's to send, in its turn. Where that, or the flow store, took a while, the
                        // time of the wait has been running, and the step is to have all of it.
                        var registeredAt = _timeProvider.GetTimestamp();
                        var turn = await ReturnToSlotAsync().ConfigureAwait(false);
                        if (turn is not { HasCome: true, Waited: null } || _timeProvider.GetElapsedTime(registeredAt) > TimeSpan.FromSeconds(1))
                        {
                            await waiter.DisposeAsync().ConfigureAwait(false);
                            await GoOnInTurnAsync(name, turn).ConfigureAwait(false);
                            waiter = await register(stepTimeout).ConfigureAwait(false);
                        }
                    }

                    SafeLog.Try(
                        (Logger: _logger, FlowId, Step: name, Outage: _timeProvider.GetElapsedTime(since)),
                        static s => s.Logger.LogInformation(
                            "Flow {FlowId} goes on with step '{Step}': the response channel is back after {Outage}.",
                            s.FlowId, s.Step, s.Outage));
                    return waiter;
                }
                catch (Exception ex) when (ChannelOutage.IsMarked(ex))
                {
                    outage = ex;
                }
                catch (Exception ex) when (!OnlyUnwinds)
                {
                    // Like the failure of the first try (see AsEngineAsync).
                    _engineFailure ??= ExceptionDispatchInfo.Capture(ex);
                    throw;
                }
            }
        }
        catch
        {
            // Flow code hears of it in its turn, and is at work again then.
            var turn = await ReturnToSlotAsync().ConfigureAwait(false);
            waiting.Dispose();
            await GoOnWithFailureAsync(name, turn).ConfigureAwait(false);
            throw;
        }

        // Timers drop the fraction of a millisecond. A wait of less than one would be none, and this loop would go round and
        // round until the clock has moved.
        TimeSpan Until(DateTime? end, TimeSpan atMost)
        {
            var left = end is { } endsUtc ? TimeSpan.FromMilliseconds(Math.Ceiling(UntilDue(endsUtc).TotalMilliseconds)) : atMost;
            return left < atMost ? left : atMost;
        }

        async Task<IAsyncResponseWaiter<TResponse>?> GoOnWithoutWaitAsync()
        {
            await GoOnInTurnAsync(name, await ReturnToSlotAsync().ConfigureAwait(false)).ConfigureAwait(false);
            return null;
        }

        async Task ThrowIfNoLongerWaitingAsync()
        {
            if (!ends.IsCancellationRequested)
                return;

            _lease.ThrowIfLost(outage);
            _flowIsOver.Token.ThrowIfCancellationRequested();
            if (hostStopping.IsCancellationRequested)
            {
                // Once per run, like a step that is first reached at the stop (see AwaitStepCoreAsync).
                var stop = new OperationCanceledException(hostStopping);
                if (HandsWaitsOver && _leftAtStop?.TryAdd(FlowId, true) != false)
                {
                    await HandOverAtHostStopAsync(
                        name,
                        "wait for the response channel in step",
                        deadline ?? UtcNow,
                        $"Flow {FlowId} goes on with step '{name}' under a fresh delivery (host stop).",
                        recordMessage: false,
                        stop).ConfigureAwait(false);
                }

                throw Interrupt(stop);
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private static readonly TimeSpan ChannelRetryBaseDelay = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// The longest that one attempt waits for a response channel that is away. Most outages are shorter, and the attempts that a
    /// transport allows cover some hours more.
    /// </summary>
    internal static readonly TimeSpan ChannelPatience = TimeSpan.FromHours(1);

    /// <summary>From when on such an outage is worth another word, and then each time it has lasted twice as long.</summary>
    private static readonly TimeSpan LongChannelOutage = TimeSpan.FromMinutes(5);

    private const string PermissionHint =
        "If the channel works otherwise, look at this host's permissions on it: a server may leave a call that is not allowed without an answer.";

    /// <summary>The longest gap between two tries to reach a response channel that is away.</summary>
    private static readonly TimeSpan MaxChannelRetryDelay = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Ends a wait that comes about after this execution has given up asking for it. What it has got by then the channel has
    /// handed out for good, so an answer is stored for the next execution. (<paramref name="pendingOn"/> is the id of a
    /// request that is out, and <c>null</c> when none is.)
    /// </summary>
    private async Task TakeBackAsync<TResponse>(Task<IAsyncResponseWaiter<TResponse>> registering, string name, DateTime? deadline, string? pendingOn)
        where TResponse : IAsyncResponsePayload
    {
        try
        {
            // The registration of the execution that sent the request is still there, so this one takes its own away.
            var waiter = await registering.ConfigureAwait(false);
            await waiter.DisposeAsync().ConfigureAwait(false);
            if (pendingOn is null || waiter.ResponseTask.IsCanceled)
                return;

            var failure = waiter.ResponseTask.Exception?.GetBaseException();
            var held = failure is null ? new HeldOutcome(AsyncResponseJson.Serialize(waiter.ResponseTask.Result))
                : OversizedResponse.IsMarked(failure) ? new HeldOutcome(Unstorable: failure)
                : new HeldOutcome(Fault: failure);
            var step = new FlowStepState { PendingCorrelationId = pendingOn, AwaitDeadlineUtc = deadline };
            await CheckpointReceivedWithoutLeaseAsync(name, step, held with { IsLate = true }, pendingOn).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} had given up asking the response channel to wait for step '{Step}', and the channel did not either.", s.FlowId, s.Step));
        }
    }

    /// <summary>
    /// What a wait has failed with that counts for more than the failure of its trigger: the refusal that the remote system
    /// has published, or what the predicate has thrown at its answer. <c>null</c> where nothing has come. Also where the wait
    /// itself has given up, on time or on a delivery in progress: like the trigger's own failure, that leaves the outcome open.
    /// </summary>
    private static Exception? RefusalIn(Task response)
        => response.Exception?.GetBaseException() is { } failure and not (TimeoutException or AsyncResponseIndeterminateDeliveryException)
            ? failure
            : null;

    /// <summary>The log is all that has the failure of a trigger whose request has had an outcome.</summary>
    private void WarnOfFailedTrigger(string name, string correlationId, Exception failure, string consequence)
        => SafeLog.Try(
            (Logger: _logger, Error: failure, FlowId, Step: name, CorrelationId: correlationId, Consequence: consequence),
            static s => s.Logger.LogWarning(
                s.Error,
                "Flow {FlowId}: the trigger of step '{Step}' has failed, but its request went out, and the answer to it is here (correlationId {CorrelationId}). {Consequence}",
                s.FlowId, s.Step, s.CorrelationId, s.Consequence));

    /// <summary>
    /// Whether a channel has refused to register a new wait for a reason that no retry changes: a timeout that no
    /// timer can keep, or a payload type that does not say what a late response means. That is the step's own
    /// failure. The channel's word alone does not tell: drivers use <see cref="InvalidOperationException"/> for an
    /// exhausted connection pool, too.
    /// </summary>
    private bool IsRefusedForGood(Exception ex, Type responseType)
        => ex is ArgumentException
            || (ex is InvalidOperationException && _recoverableSubscriber is not null && !AsyncResponsePayloadReflection.OverridesOnRecovery(responseType));

    /// <summary>
    /// Whether the wait of an awaited step can be handed over to a fresh delivery like a timer's: at host stop (see
    /// <see cref="WaitForResponseAsync"/>), and when it outlasts its message (see <see cref="WaitOrHandOverAsync"/>).
    /// That takes a recovery registration, which is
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
    /// a process dies. Without it the response would find neither a subscriber nor a registration and be
    /// dropped, and the re-attached step would wait out its deadline and send the request again.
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
    /// the predicate cannot judge. But a predicate that reports progress is often the first to run into
    /// something that says nothing about the message: the lease is lost, a call of the engine's own has failed,
    /// an observer has thrown, the host is stopping, the caller has given the wait up, or the predicate waits itself,
    /// which is refused there (see <see cref="ThrowIfInPredicate"/>).
    /// The request is out, so such a message counts as progress. The wait ends, since no other message can be
    /// judged either, and the breadcrumb and the registration stay for the answer still to come (see
    /// <see cref="EndWaitAsync"/>).
    /// <para>
    /// Not covered: the answer itself, when the predicate fails this way on it. The channel has consumed
    /// it, and the re-attached step waits out its deadline.
    /// </para>
    /// </summary>
    /// <param name="until">The predicate of flow code.</param>
    /// <param name="call">The call of the awaited step.</param>
    /// <param name="correlationId">The id it waits for.</param>
    /// <param name="cannotJudge">Ends the wait.</param>
    /// <param name="cancellationToken">The caller's, which ends the wait too.</param>
    private Func<TResponse, ValueTask<bool>> JudgingMessages<TResponse>(
        Func<TResponse, ValueTask<bool>> until,
        StepToken call,
        string correlationId,
        CancellationTokenSource cannotJudge,
        CancellationToken cancellationToken)
        => async response =>
        {
            // For what the predicate calls; an async method's change does not reach its caller. One token for each
            // message: a step may come again with the next one, but not within one (see GetStep).
            ActiveStepOwner.Value = new StepToken(call.Name, call.Kind, call) { IsPredicate = true };
            Interlocked.Increment(ref call.MessagesInHand);
            try
            {
                return await until(response).ConfigureAwait(false);
            }
            catch (Exception ex) when (_lease.IsLost || _interrupted is not null || _engineFailure is not null
                || cancellationToken.IsCancellationRequested || _flowIsOver.IsCancellationRequested)
            {
                SafeLog.Try(
                    (Logger: _logger, Error: ex, FlowId, Step: call.Name, CorrelationId: correlationId),
                    static s => s.Logger.LogWarning(
                        s.Error,
                        "Flow {FlowId} was giving up its wait for step '{Step}' (correlationId {CorrelationId}) while its predicate had a message in hand, and the message is lost. If it was the answer, the step waits until its deadline before it sends its request again.",
                        s.FlowId, s.Step, s.CorrelationId));
                // Declared, where it was only read off the clock: this message is gone, so the wait has to end.
                if (_lease.IsLost)
                    _lease.MarkLost();
                // Not on this thread, which the end of the wait has to wait for.
                _ = cannotJudge.CancelAsync();
                return false;
            }
            finally
            {
                Interlocked.Decrement(ref call.MessagesInHand);
            }
        };

    /// <summary>
    /// Records that an awaited step faulted, so the next execution restarts it fresh. The fault rides
    /// along as the save's cause, so a rejected save cannot displace it.
    /// </summary>
    private Task SaveFaultAsync(FlowStepState checkpoint, Exception fault)
    {
        var message = FlowLedgerText.Describe(fault);
        return SaveAsync(
            CancellationToken.None,
            cause: fault,
            prepare: () =>
            {
                checkpoint.Faulted = true;
                checkpoint.Message = message;
                CountAgain();
                return true;
            },
            makeRoom: () =>
            {
                if (HalveMessage(checkpoint))
                    return true;

                // Of no use to a step that has failed.
                if (checkpoint.PendingPayloadTypeFullName is null)
                    return false;

                checkpoint.PendingPayloadTypeFullName = null;
                return true;
            });
    }

    /// <summary>
    /// Takes half of what <paramref name="step"/> says out of a ledger that has no room for it (see
    /// <see cref="FlowLedgerText.Halve"/>); <c>false</c> when it says nothing any more.
    /// </summary>
    private static bool HalveMessage(FlowStepState step)
    {
        if (step.Message is not { } message)
            return false;

        step.Message = FlowLedgerText.Halve(message);
        return true;
    }

    /// <summary>
    /// Records that an awaited step has failed (<see cref="SaveFaultAsync"/>), and makes sure of it, for a
    /// step that no answer is going to reach any more: the ledger may say that it waits for
    /// <paramref name="correlationId"/>, and the next execution would take that wait up until the step's
    /// timeout. So a record that the store does not take under the lease is offered again without it, until the store
    /// takes it (<see cref="CheckpointReceivedWithoutLeaseAsync"/>).
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="checkpoint">Its in-memory checkpoint.</param>
    /// <param name="correlationId">The id it was to wait for.</param>
    /// <param name="failure">What it has failed with.</param>
    /// <param name="answered">
    /// <c>true</c> when the wait has failed, mostly with something consumed like any response: the failure that the
    /// remote system reported, or a message that the predicate choked on. The record is its only trace. Only close to
    /// the step's deadline, where a timeout ends up too, is it not worth holding the delivery for: the next execution
    /// restarts the step then by itself. <c>false</c> when nothing was sent, for all this execution knows, which nobody
    /// else can find out: the trigger has failed or was refused (<see cref="ThrowIfCannotSuspend"/>), or it never ran,
    /// because saving the breadcrumb ended in an error, which does not mean that the store has not applied it.
    /// </param>
    /// <returns>Whether the ledger has it, so that nobody waits under <paramref name="correlationId"/> any more.</returns>
    private async Task<bool> RecordStepFailureAsync(string name, FlowStepState checkpoint, string correlationId, HeldOutcome failure, bool answered)
    {
        // The remote system has done the work, and its next answer would be no smaller: the run ends here, whoever has asked.
        if (failure.Fault is { } fault && OversizedResponse.IsMarked(fault))
        {
            if (await RecordStepFailureAsync(name, checkpoint, correlationId, new HeldOutcome(Unstorable: fault), answered).ConfigureAwait(false))
                await RetireRegistrationsAsync(correlationId, name).ConfigureAwait(false);
            if (_endedRun is null)
                _lease.ThrowIfLost(fault);
            throw _endedRun ?? new DurableFlowFailedException(NeverStorable(name, fault), fault);
        }

        try
        {
            await SaveFaultAsync(checkpoint, (failure.Fault ?? failure.Unstorable)!).ConfigureAwait(false);
            return true;
        }
        catch (Exception refusal) when (_lease.IsLost && IsWorthHolding())
        {
            SafeLog.Try(
                (Logger: _logger, Error: refusal, FlowId, Step: name),
                static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} could not record under the lease that step '{Step}' has failed; falling back to the lease-less checkpoint.", s.FlowId, s.Step));
            return await CheckpointReceivedWithoutLeaseAsync(name, checkpoint, failure with { NeverSent = !answered }, correlationId).ConfigureAwait(false);
        }

        // Without the breadcrumb on its way to the store nobody can take a wait up.
        bool IsWorthHolding() => answered
            ? failure.Unstorable is not null || checkpoint.AwaitDeadlineUtc - UtcNow > MaxHeldResponseRetryDelay || checkpoint.AwaitDeadlineUtc is null
            : string.Equals(checkpoint.PendingCorrelationId, correlationId, StringComparison.Ordinal);
    }

    /// <summary>
    /// After how long the wait of an awaited step goes on under a fresh message (<see cref="WaitOrHandOverAsync"/>), or
    /// <c>null</c> when it stays with the one it has. That is when the wait outlasts the message
    /// (<see cref="MessageBudget"/>), which nothing would replace, or a ceiling of the transport (<see cref="CeilingBudget"/>).
    /// <para>
    /// A hand-over has a price: the flow is replayed, and a refusal that arrives between two waits goes through recovery, which
    /// ends the run without flow code. So one at a ceiling is worth it only every hour or less often. Under a lower ceiling the broker
    /// delivers the job again now and then, which the engine recognises
    /// (<see cref="FlowLeaseContentionVerdict.HolderOwnJobRedelivered"/>). And <see cref="DurableFlowOptions.MaxInProcessParkDuration"/>
    /// is for timers only.
    /// </para>
    /// <para>
    /// How often the run has led nowhere (<see cref="DurableFlowExecutor.MayHaveFreshMessage"/>) does not matter here, as it does
    /// not for timers: an execution that has waited until then does not go round.
    /// </para>
    /// <para>
    /// A wait that stays although it is longer than that is worth a warning, once per wait: the operator can do something about
    /// it. Nothing of this where the transport itself looks after waiting flows (<see cref="ILooksAfterWaitingFlows"/>).
    /// </para>
    /// </summary>
    private TimeSpan? HandOverAfter(string name, bool handsOver, TimeSpan? waitWindow)
    {
        if (_workerTransport is ILooksAfterWaitingFlows { LooksAfterWaitingFlows: true })
            return null;

        var byMessage = MessageBudget();
        var byCeiling = TransportParkBudget();
        var hop = handsOver ? Shorter(byMessage, byCeiling >= ShortestHopAtACeiling ? CeilingBudget() : null) : null;
        if (!Outlasts(hop))
            hop = null;

        if (hop is null && Outlasts(byMessage))
        {
            WarnThatWaitStays(
                name,
                handsOver,
                waitWindow,
                byMessage!.Value,
                $"the broker drops the message that wakes the run up at {_slot?.MessageEndsUtc:O}, and if this process ends after that, nothing continues the run until its answer comes or somebody resumes it");
        }
        else if (Outlasts(byCeiling) && !(hop <= byCeiling))
        {
            WarnThatWaitStays(
                name,
                handsOver,
                waitWindow,
                byCeiling!.Value,
                $"the worker transport redelivers a job held longer than {InFlightCeiling()} even while its handler is alive, and each time that costs a delivery");
        }

        // Many flows may have begun to wait at the same moment, and are not to come back all at once.
        return hop is { } time ? Longer(time * (1 - Random.Shared.NextDouble() / 10), ShortestHop) : null;

        bool Outlasts(TimeSpan? budget) => budget is not null && !(waitWindow <= budget);
    }

    private static TimeSpan Longer(TimeSpan one, TimeSpan other) => one > other ? one : other;

    /// <summary>How far apart the hand-overs of a wait have to be that a ceiling of the transport asks for.</summary>
    private static readonly TimeSpan ShortestHopAtACeiling = TimeSpan.FromHours(1);

    private void WarnThatWaitStays(string name, bool handsOver, TimeSpan? waitWindow, TimeSpan budget, string limit)
        => SafeLog.Try(
            (Logger: _logger, FlowId, Step: name, WaitWindow: waitWindow, Budget: budget, Limit: limit, Reason:
                handsOver ? "the hand-overs would be less than an hour apart" : "the response channel keeps nothing that would catch an answer in between"),
            static s => s.Logger.LogWarning(
                "Flow {FlowId} step '{Step}' waits in process for up to {WaitWindow} for its response, longer than the in-process budget of {Budget}: {Limit}. The wait is not handed over to a fresh message, because {Reason}. Keep the step's timeout within the budget, raise the broker's limit, or poll with a durable timer between shorter awaited steps.",
                s.FlowId,
                s.Step,
                s.WaitWindow?.ToString() ?? "an unbounded time",
                s.Budget,
                s.Limit,
                s.Reason));

    /// <summary>
    /// <see cref="WaitForResponseAsync"/> for a wait that outlasts the message of its delivery (<see cref="HandOverAfter"/>). After
    /// <paramref name="hop"/> it is handed over to a fresh one, and this call throws that the run is suspended. The next
    /// execution takes the wait up again, with the same id and deadline: no request is sent, no attempt is counted, and an
    /// answer that lands in between is recovered.
    /// <para>
    /// As long as the store or the broker does not take part, the wait stays here and is heard here, and the hand-over is
    /// tried again: there is half of the message's life left for that.
    /// </para>
    /// </summary>
    private async Task<bool> WaitOrHandOverAsync<TResponse>(
        string name,
        FlowStepState checkpoint,
        StepToken call,
        IAsyncResponseWaiter<TResponse> waiter,
        TimeSpan hop,
        CancellationToken cannotJudge,
        CancellationToken cancellationToken) where TResponse : IAsyncResponsePayload
    {
        var failures = 0;
        var postponed = 0;
        while (true)
        {
            using var cut = CancellationTokenSource.CreateLinkedTokenSource(cannotJudge);
            var waiting = WaitForResponseAsync(name, checkpoint, keepsRecovery: true, endsAtHostStop: true, waiter.ResponseTask, cut.Token, cancellationToken);
            await EngineGuardTimers.WaitAsync(waiting, hop, _timeProvider).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (waiting.IsCompleted)
                return await waiting.ConfigureAwait(false);

            // To its end, a look at the ledger included. That can renew the lease, and a lease that changes behind the fresh
            // message would have it take this execution for alive.
            cut.Cancel();
            await ((Task)waiting).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            using var ends = CancellationTokenSource.CreateLinkedTokenSource(cannotJudge, cancellationToken, _lease.LostToken, _flowIsOver.Token, _handOverDue);
            if (!waiting.IsCanceled || ends.IsCancellationRequested)
                return await waiting.ConfigureAwait(false);

            // The end of the wait allows a predicate only so much time for the message that it has in hand.
            if (Volatile.Read(ref call.MessagesInHand) > 0 && postponed++ < MaxPostponements)
            {
                hop = ShortestHop;
                continue;
            }

            // The store is away. The hand-over would wait for it, and nobody would listen here meanwhile.
            if (_lease.IsInDoubt)
            {
                hop = FirstHandOverRetryDelay;
                continue;
            }

            Exception? refusal;
            try
            {
                // Asked first: a checkpoint that a store refuses costs the lease, and the wait with it.
                if (await LookAtLedgerAsync(name, checkpoint, keepsRecovery: true, ends.Token, throwsFailure: true).ConfigureAwait(false))
                    return false;
                if (ends.IsCancellationRequested || waiter.ResponseTask.IsCompleted)
                    continue;

                refusal = await HandWaitOverAsync(name, checkpoint, waiter).ConfigureAwait(false);
                if (refusal is null)
                    continue; // The answer was faster.
            }
            catch (Exception ex) when (ex is not DurableFlowLeaseLostException && _suspended is null && _engineFailure is null && !_lease.IsLost)
            {
                refusal = ex;
            }

            hop = AsyncResponseRetry.Backoff(++failures, FirstHandOverRetryDelay, MaxHandOverRetryDelay);
            SafeLog.Try(
                (Logger: _logger, Error: refusal, FlowId, Step: name, Pause: hop, First: failures == 1),
                static s => s.Logger.Log(
                    s.First ? LogLevel.Warning : LogLevel.Debug,
                    s.Error,
                    "Flow {FlowId} waits in step '{Step}' for longer than its message is good for, and could not be handed over to a fresh one. It goes on waiting here, and tries again in {Pause}. Should this process end after the message is gone, IDurableFlows.ResumeAsync continues the run.",
                    s.FlowId, s.Step, s.Pause));
        }
    }

    private static readonly TimeSpan FirstHandOverRetryDelay = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan MaxHandOverRetryDelay = TimeSpan.FromMinutes(15);

    /// <summary>How often, at <see cref="ShortestHop"/> each, a hand-over waits for a predicate that is at work.</summary>
    private const int MaxPostponements = 10;

    /// <summary>
    /// Has a fresh message go on with the wait of step <paramref name="name"/>, and ends it here once that is out: a broker that
    /// takes none in leaves everything as it is. Throws once the run is parked.
    /// </summary>
    /// <returns>
    /// What the hand-over has failed with, for the store or the broker did not take part, or <c>null</c> when the answer came
    /// before the wait had ended here.
    /// </returns>
    private async Task<Exception?> HandWaitOverAsync<TResponse>(string name, FlowStepState checkpoint, IAsyncResponseWaiter<TResponse> waiter)
        where TResponse : IAsyncResponsePayload
    {
        var id = FlowId;
        var isOut = false;
        var isAnswered = false;
        try
        {
            await ParkAsync(
                checkpoint.AwaitDeadlineUtc ?? UtcNow,
                $"Flow {FlowId} waiting for the response to step '{name}' (continuing under a fresh delivery).",
                async () =>
                {
                    await _builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync(id)).ConfigureAwait(false);
                    isOut = true;

                    // The lease is still held, so an answer that was faster is this execution's to store. The fresh message
                    // finds the run alive then, or over.
                    await EndWaitAsync(waiter, answerExpected: true, CancellationToken.None).ConfigureAwait(false);
                    isAnswered = !waiter.ResponseTask.IsCanceled;
                    if (isAnswered)
                        throw new OperationCanceledException($"The wait for step '{name}' of flow '{id}' has ended before it was handed over.");

                    await StoreLastReportAsync(name).ConfigureAwait(false);
                },
                CancellationToken.None,
                recordMessage: false).ConfigureAwait(false);
        }
        catch (Exception ex) when (isAnswered || (!isOut && ex is not DurableFlowFailedException && _lease is { IsLost: false, IsBeingRenewed: true }))
        {
            // The wait goes on here: its answer has come, or no fresh message is out and the run is still held. (A predicate may
            // have failed in the meantime. That still counts.)
            if (ReferenceEquals(_engineFailure?.SourceException, ex))
                _engineFailure = null;
            return isAnswered ? null : ex;
        }

        return null;
    }

    /// <summary>
    /// What the predicate has reported since the checkpoint of the hand-over. One try, for no longer than a store call from a wait may
    /// take: the fresh message is out, nobody renews the lease any more, and the run is not to fail over a report.
    /// </summary>
    private async Task StoreLastReportAsync(string name)
    {
        if (Volatile.Read(ref _pendingProgress) is null)
            return;

        try
        {
            await WaitForStoreAsync(SaveAsync(CancellationToken.None, isNote: true), CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (Logger: _logger, Error: ex, FlowId, Step: name),
                static s => s.Logger.LogDebug(s.Error, "Flow {FlowId} could not store the last progress report of step '{Step}' as its wait was handed over.", s.FlowId, s.Step));
        }
    }

    /// <summary>
    /// Checkpoints a response that WON the waiter's settlement while the attempt was already
    /// unwinding (a cancellation, or a throw from outside the wait). The one place this is done,
    /// because both unwinding branches need it.
    /// <para>
    /// The lease is checked AFTER settling, never before. ThrowIfLost would otherwise throw while
    /// the waiter still holds a claimed, channel-acked response: the payload would be dropped with no
    /// checkpoint and no re-publish, PendingCorrelationId would stay set, and the redelivered
    /// execution would re-attach to a correlation id that can never be answered — one lost response
    /// plus one duplicate remote request. A lost lease cannot write lease-fenced, so the payload
    /// is persisted through the lease-less compare-and-swap the recovery path uses too; only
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

        var stored = await CheckpointReceivedWithoutLeaseAsync(name, checkpoint, new HeldOutcome(resultJson), correlationId).ConfigureAwait(false);
        if (_endedRun is not null)
            throw _endedRun;
        if (stored && _lease.IsLost)
        {
            // Declared, where it was only read off the clock: the caller raises the event for a call that returns.
            _lease.MarkLost();

            // The run has got further by this. Once the delivery has failed, the executor may ask whether a fresh message is allowed.
            NoteProgress();

            // The only chance for observers to hear of it: a replay answers from the stored result without an
            // event. What one of them throws must not hide that the run is lost.
            try
            {
                await NotifyStepAsync(static (o, e) => o.OnStepCompletedAsync(e), name, DurableFlowStepKind.Awaited, correlationId).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                cause = ex;
            }
        }

        _lease.ThrowIfLost(cause);
        return received;
    }

    /// <summary>
    /// Re-reads the persisted step checkpoint after the re-attach waiter registration exists and,
    /// when recovery already completed the step, syncs the in-memory ledger so the caller can
    /// short-circuit. Best-effort: a store read failure logs and falls through to the normal wait
    /// rather than faulting the step.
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
                // A current read: "not completed" is a decision nothing fences. Going by a lagging copy
                // (a Cosmos session read behind the recovery's write), the re-attached step would wait
                // out its whole deadline for a response recovery has already checkpointed. Bounded,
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
                NoteProgress();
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
            // provider would escape this catch and fail the re-attach (or the deadline branch's fault).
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
    /// registers anew and has to take the old one away: left behind, it would stay until it expires, and
    /// after a day the recovery health check would report a stuck flow that may have long finished. (An id
    /// derived from the step would replace the old registration by itself; but then an execution that has
    /// lost the run would, as it clears up, delete the registration of the one that has it.)
    /// <para>
    /// An execution that takes a wait up again asks before it registers, so its own is not among them.
    /// Only registrations with this run's own recovery callback count, whoever else may listen on the id.
    /// Best effort, like the removal: a leftover is a false alarm, not a loss.
    /// </para>
    /// </summary>
    private async Task<IReadOnlyCollection<Guid>?> FindRegistrationsAsync(string correlationId, string stepName, bool evenWithoutLease = false)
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
                evenWithoutLease ? CancellationToken.None : _lease.LostToken,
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
    /// a new one, and no waiter is left to do it. Only once the ledger says so. Then nobody waits under that id, whoever
    /// has the run by now.
    /// </summary>
    private async Task RetireRegistrationsAsync(string correlationId, string stepName)
        => await RemoveRegistrationsAsync(
            correlationId,
            await FindRegistrationsAsync(correlationId, stepName, evenWithoutLease: true).ConfigureAwait(false),
            stepName,
            evenWithoutLease: true).ConfigureAwait(false);

    /// <summary>Removes what <see cref="FindRegistrationsAsync"/> found, once nothing depends on it any more.</summary>
    private async Task RemoveRegistrationsAsync(string correlationId, IReadOnlyCollection<Guid>? registrations, string stepName, bool evenWithoutLease = false)
    {
        // An execution that has lost the run by now may be looking at the new holder's registration.
        if (registrations is not { Count: > 0 } || (_lease.IsLost && !evenWithoutLease))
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
                evenWithoutLease ? CancellationToken.None : _lease.LostToken,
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
            // the replacement's, so an unscoped failure would let a late error for a superseded
            // correlation id terminally fail a run that is live on another one.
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
        // Cover the child's OWN park window, not just this parent's idle margin. The child raises this
        // ledger's floor itself when it parks (ExtendAncestorLedgersAsync), but not while this run is
        // suspended by an operator, and a host that does not know the floor drops it. Nothing makes up
        // for that while the child is parked in-process under a live lease: the enqueue below is acked
        // as redundant, and the child does not replay. With a plain StateExpiry stamp this row could
        // then expire mid-park, and the child's completion wake-up would find no state: the parent run,
        // and every step after this one, silently lost.
        await ParkAsync(
            ChildParkEndsUtc(child),
            $"Flow {FlowId} suspended waiting for child flow {childFlowId}.",
            () => EnqueueChildAsync(childFlowId),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// When the child's own persisted park ends — its pending timer wake or awaited deadline,
    /// whichever is furthest out. "Now" when the child is simply running, which gives this ledger the
    /// plain StateExpiry.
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
        var call = CurrentCall;
        call.Returned = true;
        _failedStep = null;
        if (TriggerAround(call) is { } trigger)
            trigger.FailedInTrigger = null;
        lock (_returnedSteps)
            _returnedSteps[name] = call;
    }

    /// <summary>
    /// Frees the names of the steps that returned inside <paramref name="failed"/>, a call that ends
    /// with an exception. Flow code may try that step again, and its body then calls the same steps
    /// again: they answer from their checkpoints, as they do in the next execution. Refused as used
    /// twice, they would fail every retry before it reaches the call that has failed.
    /// </summary>
    private void ForgetStepsInside(StepToken failed)
    {
        _failedStep = failed;
        if (TriggerAround(failed) is { } trigger)
            trigger.FailedInTrigger = failed;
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
    /// context calls) would interleave their writes of one ledger and one revision counter. So a
    /// call that starts while another is in flight fails immediately, with the actual reason.
    /// A step called from INSIDE the innermost running step's own body is sequential and stays
    /// allowed, at any depth. Of two calls run in parallel inside one step's body
    /// (<c>StepAsync("outer", () =&gt; Task.WhenAll(...))</c>) only one can be the innermost.
    /// <para>
    /// A call from the predicate of an awaited step is made from inside that step: its messages are judged one at a
    /// time while it waits.
    /// </para>
    /// </summary>
    /// <param name="call">What <see cref="TakeStepAsync"/> has answered.</param>
    private StepScope EnterStep(StepToken call)
    {
        // Scoped to the calling step method: an async method's changes to the execution context
        // never flow back to its caller, so the caller never sees this call's token.
        ActiveStepOwner.Value = call;
        return new StepScope(this, call);
    }

    /// <summary>
    /// Takes the right to run step <paramref name="name"/> (see <see cref="EnterStep"/>), or refuses it.
    /// <para>
    /// The trigger of an awaited step and its predicate are the exception to "one at a time": a quick remote system
    /// answers while the trigger is still at work. That a step of the one meets a step of the other is no mistake of the
    /// flow, so the later one waits until the other has ended. It waits for that step only, not for the trigger or the
    /// predicate it belongs to, which may be waiting for this one.
    /// </para>
    /// </summary>
    private ValueTask<StepToken> TakeStepAsync(string name, DurableFlowStepKind kind, CancellationToken cancellationToken)
        => TryTakeStep(name, kind, out var ahead) is { } call
            ? new ValueTask<StepToken>(call)
            : new ValueTask<StepToken>(TakeStepBehindAsync(ahead!, name, kind, cancellationToken));

    /// <summary>
    /// The longest that a step in a trigger waits for one in the predicate, or the other way round. Longer than such a
    /// step takes, as a rule. But the body of one may wait for something that only comes after the other, and nothing else
    /// would end that before the deadline of the awaited step.
    /// </summary>
    internal static readonly TimeSpan StepAheadLimit = TimeSpan.FromMinutes(5);

    private async Task<StepToken> TakeStepBehindAsync(StepToken ahead, string name, DurableFlowStepKind kind, CancellationToken cancellationToken)
    {
        using var letsGo = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lease.LostToken, _flowIsOver.Token);
        while (true)
        {
            try
            {
                await EngineGuardTimers.WaitAsync(ahead.WhenEndedAsync(), StepAheadLimit, _timeProvider, letsGo.Token).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                if (!ahead.Done)
                {
                    throw new InvalidOperationException(
                        $"Step '{name}' of flow '{FlowId}' has waited {StepAheadLimit} for step '{ahead.Name}' to end. One of them runs in the trigger " +
                        $"of step '{CurrentCall.Name}' and the other in its predicate, and steps run one at a time. If the body of '{ahead.Name}' " +
                        $"waits for something that only comes after '{name}', neither can go on. Otherwise it takes too long for a trigger or a " +
                        "predicate: give that work a step of its own, before or after the awaited one.");
                }
            }
            catch (OperationCanceledException) when (letsGo.IsCancellationRequested)
            {
                // Whose token it was says what the call ends with, below.
            }

            ThrowIfOver();
            ThrowIfCancelled(cancellationToken);
            if (TryTakeStep(name, kind, out var next) is { } call)
                return call;

            ahead = next!;
        }
    }

    /// <summary>One try to make a call of step <paramref name="name"/> the innermost one of the run.</summary>
    /// <param name="name">The step.</param>
    /// <param name="kind">What it is.</param>
    /// <param name="ahead">The step to wait for when there is no call yet.</param>
    /// <returns>The call, or <c>null</c> when it has to wait.</returns>
    private StepToken? TryTakeStep(string name, DurableFlowStepKind kind, out StepToken? ahead)
    {
        ahead = null;

        // The flow has ended without the step it was waiting in. What it has left running starts no other.
        if (_flowIsOver.IsCancellationRequested)
            throw HasEnded();

        // A call that has ended is in nobody's way, not even in the moment before it has taken itself off.
        TakeOffEndedCalls();

        // Top level: nothing of this run is executing.
        var topLevel = new StepToken(name, kind, parent: null);
        var innermost = Interlocked.CompareExchange(ref _innermostStep, topLevel, null);
        if (innermost is null)
            return topLevel;

        if (ReferenceEquals(innermost, NoMoreSteps))
            throw HasEnded();

        // Nested: made from inside the body of the call that is innermost right now. A token
        // flowing in from anywhere else — a sibling's parent, another execution's finished step
        // captured in an execution context — is never this run's innermost call.
        if (ActiveStepOwner.Value is { Done: false } caller)
        {
            var nested = new StepToken(name, kind, caller);
            innermost = Interlocked.CompareExchange(ref _innermostStep, nested, nested.Beneath);
            if (ReferenceEquals(innermost, nested.Beneath))
                return nested;

            ahead = StepBeside(nested, innermost);
            if (ahead is not null)
                return null;
        }

        throw new InvalidOperationException(
            $"Step '{name}' of flow '{FlowId}' was started while another step of the same run was still executing. A durable flow body runs " +
            "its steps sequentially — await each step before starting the next one (no Task.WhenAll over steps, not even inside a " +
            "step's body, and child flows and timers are steps too). Run parallel work inside one step's body, without starting steps in it.");
    }

    /// <summary>
    /// The step that keeps <paramref name="call"/> waiting, when one of the two was made by the trigger of an awaited step and
    /// the other by its predicate: the outermost one there that is still at work. A step that has not awaited one inside it
    /// can have ended before that one, and to wait for it would be no wait. <c>null</c> for any other step at work.
    /// </summary>
    private static StepToken? StepBeside(StepToken call, StepToken? innermost)
    {
        StepToken? atWork = null;
        for (var running = innermost; running is not null; running = running.Beneath)
        {
            if (!running.Done)
                atWork = running;

            // With all of them ended since, the caller comes back at once, and takes them off.
            if (ReferenceEquals(running.Beneath, call.Beneath))
                return running.IsOfPredicate == call.IsOfPredicate ? null : atWork ?? running;
        }

        return null;
    }

    /// <summary>
    /// Takes the calls that have ended off the top: normally just one, but a nested call that outlived its parent (never
    /// awaited) leaves the finished parent beneath it.
    /// </summary>
    private void TakeOffEndedCalls()
    {
        while (Volatile.Read(ref _innermostStep) is { Done: true } top)
            Interlocked.CompareExchange(ref _innermostStep, top.Beneath, top);
    }

    /// <summary>
    /// One step call in flight, and the call it is made from. Or, with <see cref="IsPredicate"/> set, the predicate of
    /// the awaited step <see cref="Parent"/> while it judges one message, for the calls that it makes.
    /// </summary>
    private sealed class StepToken(string name, DurableFlowStepKind kind, StepToken? parent)
    {
        private TaskCompletionSource? _ended;

        public string Name { get; } = name;

        public DurableFlowStepKind Kind { get; } = kind;

        public StepToken? Parent { get; } = parent;

        public bool IsPredicate { get; init; }

        /// <summary>Whether the predicate of an awaited step has made this call.</summary>
        public bool IsOfPredicate => Parent is { IsPredicate: true };

        /// <summary>The call that is the innermost one again when this one has ended.</summary>
        public StepToken? Beneath => Parent is { IsPredicate: true } predicate ? predicate.Parent : Parent;

        public volatile bool Done;

        /// <summary>Whether the call returned its step's result; one that has ended without it threw.</summary>
        public volatile bool Returned;

        /// <summary>How many messages the predicate of this awaited step is judging at the moment.</summary>
        public int MessagesInHand;

        /// <summary>Whether this call, an awaited step's, is running its trigger at the moment.</summary>
        public volatile bool Triggering;

        /// <summary>For an awaited step: the step inside its trigger that threw last, unless one has returned there since.</summary>
        public volatile StepToken? FailedInTrigger;

        /// <summary>What a local step has failed with, for a flow that has not awaited it (see <see cref="EndWhatIsLeftAsync"/>).</summary>
        public ExceptionDispatchInfo? Failure { get; private set; }

        /// <summary>Takes note of <paramref name="failure"/>, as an exception filter that never catches it.</summary>
        public bool FailsWith(Exception failure)
        {
            Failure = ExceptionDispatchInfo.Capture(failure);
            return false;
        }

        /// <summary>Completes once this call has ended.</summary>
        public Task WhenEndedAsync()
        {
            var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var ended = Interlocked.CompareExchange(ref _ended, created, null) ?? created;
            if (Done)
                ended.TrySetResult();
            return ended.Task;
        }

        /// <summary>The call is <see cref="Done"/>, and no longer the innermost one.</summary>
        public void TellItHasEnded()
        {
            // Between the two: whoever asks from now on sees that it is done, and whoever has asked is seen here.
            Interlocked.MemoryBarrier();
            _ended?.TrySetResult();
        }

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
            owner.TakeOffEndedCalls();
            token.TellItHasEnded();
        }
    }

    /// <summary>
    /// Refuses a context call, or a step whose body has run, once this execution is over: the run is parked, has
    /// ended, is lost or handed back, or a failure of the engine's own has left a step undecided. Flow code that
    /// swallowed what said so first gets it again here.
    /// </summary>
    /// <param name="afterBody">Whether a step's body has run, so that only what may have kept it from its work counts.</param>
    private void ThrowIfOver(bool afterBody = false)
    {
        // A committed park first: it released the lease on purpose (see ParkAsync), so the lease
        // check below would misreport it as a takeover.
        if (_suspended is { } parked)
            throw new DurableFlowSuspendedException(parked);
        ThrowIfEnded();
        _lease.ThrowIfLost();
        // Before the failure: a hand-over at host stop that fails on an ancestor's ledger leaves both,
        // and the delivery is handed back.
        if (_stepInterrupted || !afterBody)
            _interrupted?.Throw();
        _engineFailure?.Throw();
    }

    /// <summary>
    /// Refuses what flow code has left running, or calls, after the run has ended. The executor gives the ledger
    /// its outcome when the terminal write has its turn (see <see cref="FlowExecutionLease.SaveAsync"/>), and holds
    /// the lease until observers and the parent have been told. Until then nothing else would keep such a call from
    /// putting its text over the outcome's, or from running a step of a run that is over.
    /// </summary>
    private void ThrowIfEnded()
    {
        if (_state.Status is not FlowRunStatus.Running)
            throw HasEnded();
    }

    private DurableFlowLeaseLostException HasEnded()
        => new(FlowId,
            $"Durable flow '{FlowId}' has ended, and its context takes no more calls. This one was made, or was still running, after the flow " +
            "had returned or thrown. Await every call before the flow does either.");

    /// <summary>
    /// Runs a call that the engine makes on its own account while a step has yet to be decided: it reads
    /// or creates a child's ledger, keeps an ancestor's alive, settles a cancelled write of this run's, or
    /// has the channel register a wait. (A failed write of this run's own ledger costs the lease instead, which
    /// is just as final.) The failure of such a call says nothing about the step. Flow code cannot tell, though,
    /// and the documented compensation would refund a healthy run and fail it for good. So the failure is kept
    /// (<see cref="_engineFailure"/>), and the attempt ends as retriable. A cancellation by the caller is not
    /// kept, nor is a run that fails by design (<see cref="DurableFlowFailedException"/>).
    /// </summary>
    private async Task<T> AsEngineAsync<T>(Func<Task<T>> call, CancellationToken cancellationToken)
    {
        try
        {
            return await call().ConfigureAwait(false);
        }
        catch (Exception ex) when (IsHostStop(ex, cancellationToken))
        {
            throw Interrupt(ex);
        }
        catch (Exception ex) when (cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
        {
            // Judged by the token, not the type: some drivers report the caller's cancellation as an
            // error of their own, which would read as a failed step.
            throw new OperationCanceledException($"The call on behalf of durable flow '{FlowId}' was cancelled by its caller.", ex, cancellationToken);
        }
        catch (DurableFlowInterruptedException ex)
        {
            // The host has stopped while the call waited for a store that is away.
            throw Interrupt(ex);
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

    /// <summary>Whether <paramref name="child"/> is the one that this run has started in step <paramref name="stepName"/>.</summary>
    private bool IsChildOfStep(FlowState child, string stepName)
        => string.Equals(child.ParentFlowId, FlowId, StringComparison.Ordinal)
            && string.Equals(child.ParentStepName, stepName, StringComparison.Ordinal);

    /// <summary>Who has started <paramref name="run"/>, for a message.</summary>
    private static string OwnerOf(FlowState run)
        => run.ParentFlowId is { } parent
            ? $"parent flow '{DiagnosticText.EscapedExcerpt(parent, DurableFlowOptions.MaxFlowIdLength)}'"
            : "a run not started by AwaitChildFlowAsync";

    /// <summary>
    /// The id that the child of step <paramref name="name"/> gets, because <paramref name="takenId"/>, the last one the engine
    /// has chosen for it, is that of <paramref name="owner"/> (see <see cref="ChildFlowIds"/>).
    /// </summary>
    private string ChooseAnotherChildId(string name, string takenId, FlowState owner, int taken)
    {
        var childFlowId = ChildFlowIds.NextChoice(_state, name, taken);
        SafeLog.Try(
            (Logger: _logger, FlowId, Step: name, TakenId: takenId, Owner: owner, ChildFlowId: childFlowId),
            static s => s.Logger.LogWarning(
                "Flow {FlowId} step '{Step}' cannot give its child flow the id '{TakenId}', which belongs to {Owner}. The child gets the id '{ChildFlowId}' instead, which the step's checkpoint names as well. " +
                "Whoever may choose the id of a run can take the one of a child: ids that come from outside need a prefix of the application's own.",
                s.FlowId, s.Step, s.TakenId, OwnerOf(s.Owner), s.ChildFlowId));
        return childFlowId;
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
            throw new DurableFlowFailedException(
                $"Step '{stepName}' of flow '{FlowId}' awaits child flow id '{childFlowId}', but that id belongs to {OwnerOf(child)}. " +
                "Child flow ids are exclusive to the parent that started them — pass a flowId that is unique per parent run, " +
                "or none: the engine then takes one that is free.");
        }

        if (!string.Equals(child.FlowId, childFlowId, StringComparison.Ordinal)
            || !string.Equals(child.ParentStepName, stepName, StringComparison.Ordinal))
        {
            throw new DurableFlowFailedException(
                $"Child flow id '{childFlowId}' is bound to a different child step than '{stepName}' of parent flow '{FlowId}'. " +
                "A child id is exclusive to one parent step.");
        }

        // Type identity, not the ordinal string (TypeNameIdentity): a generic argument's assembly
        // version is part of FullName, and a deploy that moves it would fail every parent whose child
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
        // child was created: after a member was added to TInput (nulls and defaults are written), the
        // replay of every in-flight parent would differ from its own persisted child and fail terminally.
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

    /// <summary>
    /// The checkpoint of step <paramref name="name"/>, for the call <paramref name="call"/>. Refuses a name that has
    /// already RETURNED in this execution: the checkpoint is keyed by name alone, so a second step would be answered
    /// from the first one's memo, and a step inside a loop would run its first iteration and silently skip the rest.
    /// A step that THREW is not recorded, nor are the steps inside it (see <see cref="ForgetStepsInside"/>), so
    /// retrying it under its name within one execution works.
    /// <para>
    /// The predicate of an awaited step is asked again for every message, and calls the same steps again. There the
    /// memo is what it wants: the step runs once for the whole wait.
    /// </para>
    /// </summary>
    private FlowStepState GetStep(string name, StepToken call)
    {
        StepToken? returned;
        lock (_returnedSteps)
            _returnedSteps.TryGetValue(name, out returned);
        var cameWithAnEarlierMessage = returned?.Parent is { IsPredicate: true } earlier
            && call.Parent is { IsPredicate: true } now
            && !ReferenceEquals(earlier, now)
            && ReferenceEquals(earlier.Parent, now.Parent);
        if (returned is not null && !cameWithAnEarlierMessage)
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
        FlowState? failedChild = null,
        DurableFlowStepKind kind = DurableFlowStepKind.Local,
        string? correlationId = null,
        bool notify = true)
    {
        MarkStepReturned(name);
        var attemptsBefore = _state.AttemptsWithoutProgress;
        var written = await SaveAsync(
            cancellationToken,
            message: failedChild is not null ? $"Step '{name}' completed (child flow failed)." : $"Step '{name}' completed.",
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
                step.Faulted = failedChild is not null;
                if (failedChild is not null)
                    step.Message = FlowLedgerText.Cap(failedChild.LastMessage);
                step.CompletedAtUtc = UtcNow;
                NoteProgress();
                return true;
            },
            makeRoom: failedChild is null
                ? null
                : () =>
                {
                    if (!step.Completed)
                        return HalveMessage(step);

                    // The child has ended: a replay reads the same outcome from the child's own ledger. It is no
                    // progress then, or a run that comes this far every time and ends its process would have no limit.
                    step.Completed = false;
                    step.ResultJson = null;
                    step.CompletedAtUtc = null;
                    _state.AttemptsWithoutProgress = attemptsBefore;
                    return true;
                }).ConfigureAwait(false);
        if (!written)
            return;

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
    /// host stop gets one last attempt. Given up at the first failure, the response would be gone, and the
    /// step would wait out its whole timeout for an id that has been answered.
    /// </para>
    /// <para>
    /// A response the store can never take (<see cref="CanNeverSucceed"/>) is not offered again. It ends the
    /// run instead: a restarted step would repeat a remote operation that has succeeded, and bring the same
    /// response, once per delivery. A step that has failed (<see cref="RecordStepFailureAsync"/>) is marked as
    /// faulted, and restarts.
    /// </para>
    /// <para>
    /// Once another execution has had the run, only what the remote system has sent is recorded: a response, also one that can
    /// never be stored, or a refusal (<see cref="IsRefusal"/>). It was taken off the channel here, and whoever waits for that id
    /// now waits in vain. Any other failure is this execution's own, and the other one may be waiting in good health.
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
    /// <para>
    /// A step that this execution has itself marked as failed, over its trigger, is as good as pending until flow code hears of it.
    /// </para>
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="step">Its in-memory checkpoint, which takes the outcome over.</param>
    /// <param name="held">What there is to record.</param>
    /// <param name="correlationId">The id the step waits for.</param>
    /// <returns>Whether the ledger has the outcome.</returns>
    private async Task<bool> CheckpointReceivedWithoutLeaseAsync(
        string name,
        FlowStepState step,
        HeldOutcome held,
        string correlationId)
    {
        // One stamp for all attempts: it tells a write of this execution's from anybody else's.
        var completedAtUtc = UtcNow;
        var giveUpAtUtc = step.AwaitDeadlineUtc ?? FlowStateRetention.AddSaturating(completedAtUtc, _options.StateExpiry);
        var failures = 0;

        var text = LedgerTextOf(name, held);
        var whole = true;
        while (true)
        {
            // Asked before the attempt: a stop that comes while it runs still leaves the last one.
            var last = _hostStopping.IsCancellationRequested;
            TimeSpan pause;
            try
            {
                var write = await BoundedCall.RunAsync(
                    token => WriteHeldOutcomeAsync(name, held, text, whole, correlationId, completedAtUtc, token),
                    last ? LastHeldResponseWriteLimit : HeldResponseWriteLimit,
                    "Storing the outcome of an awaited step",
                    last ? CancellationToken.None : _hostStopping,
                    _timeProvider).ConfigureAwait(false);

                if (write.Written is { } written)
                    WarnIfWriteCrossedLedgerWarning(_logger, _options, written, write.SizeBefore);
                if (write.Stored)
                    AdoptHeldOutcome(name, step, held, correlationId, completedAtUtc);
                else
                    LogHeldOutcomeDropped(name, correlationId, write, held);
                return write.Stored;
            }
            catch (FlowStateTooLargeException) when (whole || text is not null)
            {
                // Offered again without the engine's own words about it, and with less and less of a failure's text.
                whole = false;
                text = text is null ? null : FlowLedgerText.Halve(text);
                continue;
            }
            catch (Exception ex) when (held.ResultJson is not null && CanNeverSucceed(ex))
            {
                held = held with { ResultJson = null, Unstorable = ex };
                text = LedgerTextOf(name, held);
                whole = true;
                continue;
            }
            catch (Exception ex)
            {
                if (last || UtcNow >= giveUpAtUtc || CanNeverSucceed(ex) || FlowStoreOutages.IsTooOften(failures, giveUpAtUtc - completedAtUtc))
                {
                    LogHeldOutcomeLost(held.Unstorable ?? ex, name, correlationId, giveUpAtUtc, held);
                    return false;
                }

                // The first failure is worth a warning, not one line per attempt of a long outage.
                SafeLog.Try(
                    (Logger: _logger, Error: ex, FlowId, Step: name, CorrelationId: correlationId, First: failures++ == 0, What: held.NeverSent ? "knows that the request was not sent" : "holds a response"),
                    static s => s.Logger.Log(
                        s.First ? LogLevel.Warning : LogLevel.Debug,
                        s.Error,
                        "Flow {FlowId} {What} for step '{Step}' (correlationId {CorrelationId}), and the flow store did not take that; trying again until it is stored or the step's time is up.",
                        s.FlowId, s.What, s.Step, s.CorrelationId));
                pause = FlowStoreOutages.PauseAfter(_store, ex, AsyncResponseRetry.Backoff(failures, HeldResponseRetryBaseDelay, MaxHeldResponseRetryDelay));
            }

            // Unless the wait has given the place away already: an outage can take as long as it likes.
            if (!held.IsLate)
                _slot?.Leave();
            await EngineGuardTimers.Delay(pause, _timeProvider, _hostStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await FlowStoreOutages.PauseForRealAsync().ConfigureAwait(false);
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
    /// <param name="NeverSent">Whether the step has failed before its request was sent, for all anybody knows. No answer is in hand then.</param>
    /// <param name="IsLate">
    /// Whether the execution had given the wait up before it came about (<see cref="TakeBackAsync"/>). Flow code may be at work by
    /// now, and its place among the running jobs is not to be given away over this.
    /// </param>
    internal sealed record HeldOutcome(string? ResultJson = null, Exception? Fault = null, Exception? Unstorable = null, bool NeverSent = false, bool IsLate = false);

    /// <summary>
    /// Whether <paramref name="fault"/> is what the remote system has answered. Every channel hands that on as a plain
    /// exception with the sender's message, since no other type crosses the wire. A time-out, a message that the predicate has
    /// choked on and a wait that the channel gave up have types of their own.
    /// </summary>
    private static bool IsRefusal(Exception fault) => fault.GetType() == typeof(Exception);

    /// <summary>What the ledger says of a failure in <paramref name="held"/>; <c>null</c> for a response.</summary>
    private static string? LedgerTextOf(string step, HeldOutcome held)
        => held.Fault is { } fault ? FlowLedgerText.Describe(fault)
            : held.Unstorable is { } reason ? NeverStorable(step, reason)
            : null;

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
    /// <param name="IsAwaited">Whether the ledger shows the step waiting for that id all the same.</param>
    private sealed record HeldResponseWrite(bool Stored, FlowState? Written, long SizeBefore, string? Refusal, bool IsAwaited);

    /// <summary>
    /// One attempt to record <paramref name="held"/>; what is no answer of the remote system only while no other execution
    /// has had the run. All it changes is its own: an attempt that was given up on may
    /// still be running beside the next one. Unless <paramref name="whole"/>, the ledger has had no room for that: it
    /// gets what is left of a failure's <paramref name="text"/>, and nothing else that it can do without.
    /// </summary>
    private async Task<HeldResponseWrite> WriteHeldOutcomeAsync(
        string name,
        HeldOutcome held,
        string? text,
        bool whole,
        string correlationId,
        DateTime completedAtUtc,
        CancellationToken cancellationToken)
    {
        using var outside = LeaveAmbientTransaction();
        var stored = false;
        FlowState? written = null;
        long sizeBefore = 0;
        string? refusal = null;
        var isAwaited = false;

        bool Apply(FlowState state)
        {
            stored = false;
            written = null;
            refusal = null;
            isAwaited = false;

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
                // A write whose reply was lost may have been this one, the fenced one before it included. An equal
                // result is as good as its own whoever wrote it.
                stored = held.ResultJson is not null && string.Equals(current.ResultJson, held.ResultJson, StringComparison.Ordinal);
                refusal = "the step is already completed";
                return false;
            }

            // By the time a late wait comes about, flow code has heard how the step has ended.
            var isFaultedByUs = current.Faulted && string.Equals(current.PendingCorrelationId, correlationId, StringComparison.Ordinal)
                && state.Attempts == _state.Attempts && held is { Fault: null, IsLate: false };
            if (!isFaultedByUs && !IsAwaitingResponse(current, correlationId))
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

            // Every execution counts itself as it begins. Whoever else has written the ledger, an operator, a child, a recovery,
            // does not wait for the answer.
            if (state.Attempts != _state.Attempts && (held.NeverSent || (held.Fault is { } fault && !IsRefusal(fault))))
            {
                refusal = "another execution has the run by now";
                isAwaited = true;
                return false;
            }

            sizeBefore = FlowStateSize.Take(state);
            if (held.ResultJson is not null)
            {
                current.Completed = true;
                current.ResultJson = held.ResultJson;
                current.PendingCorrelationId = null;
                current.PendingPayloadTypeFullName = null;
                if (current.Faulted)
                    current.Message = null;
                current.Faulted = false;
                current.CompletedAtUtc = completedAtUtc;
                state.AttemptsWithoutProgress = null;
                if (whole)
                    state.LastMessage = $"Step '{name}' completed (checkpointed after the execution lease was lost).";
            }
            else
            {
                current.Faulted = true;
                if (!whole)
                    current.PendingPayloadTypeFullName = null;

                if (held.Fault is not null)
                {
                    current.Message = text;
                    if (whole)
                        state.LastMessage = $"Step '{name}' failed and restarts.";
                }
                else
                {
                    state.Status = FlowRunStatus.Failed;
                    state.LastMessage = text;
                    current.Message = whole ? "Its response can never be stored." : null;
                }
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

        return new HeldResponseWrite(found && stored, written, sizeBefore, found ? refusal : "the ledger no longer exists", isAwaited);
    }

    // What becomes of a held response is logged guarded: a throwing logging provider must neither hide the
    // takeover signal the caller raises next nor keep the in-memory checkpoint from following the stored one.

    private void LogHeldOutcomeLost(Exception error, string name, string correlationId, DateTime waitsUntilUtc, HeldOutcome held)
    {
        if (held.Fault is null)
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

        SafeLog.Try(() => _logger.LogError(
            error,
            "Flow {FlowId} could not record that step '{Step}' has failed (correlationId {CorrelationId}). If the ledger shows it waiting for that id, it goes on waiting until {Deadline:O}; only then is its request sent again.",
            FlowId,
            name,
            correlationId,
            waitsUntilUtc));
    }

    private void LogHeldOutcomeDropped(string name, string correlationId, HeldResponseWrite write, HeldOutcome held)
    {
        if (held.Fault is null)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "Flow {FlowId} lost its execution lease while step '{Step}' held a claimed response for correlationId {CorrelationId}; the response was discarded because {Reason}.",
                FlowId,
                name,
                correlationId,
                write.Refusal));
            return;
        }

        // A request that was not sent mostly has nobody waiting for its answer, and that is as it should be.
        SafeLog.Try(() => _logger.Log(
            held.NeverSent && !write.IsAwaited ? LogLevel.Debug : LogLevel.Warning,
            "Flow {FlowId} did not record without its execution lease that step '{Step}' has failed (correlationId {CorrelationId}), because {Reason}.",
            FlowId,
            name,
            correlationId,
            write.Refusal));
    }

    /// <summary>Says what has been recorded without the lease, and brings the in-memory checkpoint in line.</summary>
    private void AdoptHeldOutcome(string name, FlowStepState step, HeldOutcome held, string correlationId, DateTime completedAtUtc)
    {
        // The execution that has the run by now may be waiting in this process, for this very answer.
        _ledgerWatch?.Announce();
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
            step.Faulted = false;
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
    /// Runs the body of the flow. When it throws, what it has left running is ended before the exception goes on (see
    /// <see cref="EndWhatIsLeftAsync"/>), as <see cref="FlushProgressAsync"/> does for a body that returns. An attempt that
    /// has failed counts, wherever it was; the executor stores that with the failure.
    /// </summary>
    internal async Task RunAsync(Func<Task> flow)
    {
        try
        {
            await flow().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await EndWhatIsLeftAsync(runEnds: ex is DurableFlowFailedException).ConfigureAwait(false);
            CountAgain();
            throw;
        }
    }

    /// <summary>
    /// Called by the executor when the flow body returned normally, before it marks the run
    /// Succeeded. A failure that flow code swallowed is surfaced here, and what the flow has left running is ended
    /// (<see cref="EndWhatIsLeftAsync"/>). A throttled progress report is not flushed: the executor's terminal save
    /// overwrites <see cref="FlowState.LastMessage"/> the next moment.
    /// </summary>
    internal async Task FlushProgressAsync()
    {
        // The park has committed, whatever else this execution has met: its wake-up is out.
        if (_suspended is not null)
            return;

        // The body returned normally although host stop interrupted a wait and flow code swallowed the
        // throw: the wait is unfinished, so the executor must not mark the run Succeeded. The
        // interruption surfaces here, where the executor awaits the body's outcome.
        //
        // Likewise a swallowed park that failed, or another failure of the engine's own work: the step
        // it left is undecided, and the attempt has failed.
        //
        // Either is raised only once what the flow has left running has ended: the delivery goes back with the throw, and
        // the next process would do the work of a step beside this one.
        var failure = _interrupted ?? _engineFailure;
        var ofWhatIsLeft = await EndWhatIsLeftAsync(runEnds: failure is null).ConfigureAwait(false);
        failure = _interrupted ?? failure ?? ofWhatIsLeft;
        if (_suspended is not null || failure is null)
            return;

        CountAgain();
        failure.Throw();
    }

    /// <summary>
    /// Ends the calls that the flow has left running when it returns or throws, instead of awaiting them. No step starts
    /// after that.
    /// <list type="bullet">
    /// <item>A local step is waited for, under the lease, as if the flow had awaited it: its body is at work, and with
    /// nothing stored the next delivery would do the same beside it, or once more.</item>
    /// <item>So is the call that starts a child flow. It waits for nothing in process, and ends by suspending the
    /// run.</item>
    /// <item>The wait of an awaited step or a timer is given up (<see cref="GiveUp"/>), also one inside a local step, which
    /// then ends without its result. A flow limits a wait like this: <c>Task.WhenAny</c> over the step and a delay, and
    /// then it returns.</item>
    /// <item>A trigger knows nothing of that, and one that hangs would keep the run, and the place it runs in. So it is
    /// waited for no longer than <see cref="TriggerLimit"/>. The attempt fails then, and the next one waits for the
    /// answer.</item>
    /// </list>
    /// </summary>
    /// <param name="runEnds">Whether the run ends with the flow; otherwise the next execution takes up what is left.</param>
    /// <returns>What a call that was waited for has failed with, or <c>null</c>.</returns>
    private async Task<ExceptionDispatchInfo?> EndWhatIsLeftAsync(bool runEnds)
    {
        ExceptionDispatchInfo? failure = null;
        while (Interlocked.CompareExchange(ref _innermostStep, NoMoreSteps, null) is { } left && !ReferenceEquals(left, NoMoreSteps))
        {
            // The one flow code has called; the others run inside it, and the outermost wait among them is given up.
            StepToken? wait = null;
            while (true)
            {
                if (left.Kind is DurableFlowStepKind.Awaited or DurableFlowStepKind.Timer)
                    wait = left;
                if (left.Beneath is not { Done: false } outer)
                    break;
                left = outer;
            }

            var ended = left.WhenEndedAsync();
            if (wait is not null)
            {
                GiveUp(wait, runEnds);
                if (wait.Triggering && await HangsAsync(wait, ended).ConfigureAwait(false) is { } hangs)
                    return failure ?? hangs;
            }

            await ended.ConfigureAwait(false);
            if (ReferenceEquals(left, wait))
                continue;

            // What a local step fails with when the wait inside it is given up says nothing about the run.
            failure ??= _interrupted ?? _engineFailure ?? (left.Kind is DurableFlowStepKind.Local && wait is null ? left.Failure : null);
        }

        return failure;
    }

    /// <summary>The longest that a flow which has ended waits for a trigger it has left running.</summary>
    internal static readonly TimeSpan TriggerLimit = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Waits for the trigger of <paramref name="call"/> until <paramref name="ended"/>, for <see cref="TriggerLimit"/> at most.
    /// </summary>
    /// <returns>What the attempt fails with when the trigger has not returned by then, or <c>null</c>.</returns>
    private async Task<ExceptionDispatchInfo?> HangsAsync(StepToken call, Task ended)
    {
        try
        {
            await EngineGuardTimers.WaitAsync(ended, TriggerLimit, _timeProvider).ConfigureAwait(false);
            return null;
        }
        catch (TimeoutException) when (call.Triggering)
        {
            // The run does not end with this: the next execution takes the wait up, and needs its registration.
            _runEnds = false;

            // What the trigger does once it returns is no longer part of this delivery.
            _slot = null;
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: call.Name, Limit: TriggerLimit),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} has ended while the trigger of its step '{Step}' was still running, and that has not returned for {Limit}. The attempt ends without it, and the next one waits for the answer. Give what the trigger calls a time limit.",
                    s.FlowId, s.Step, s.Limit));
            return ExceptionDispatchInfo.Capture(new TimeoutException(
                $"Flow '{FlowId}' has ended while the trigger of its step '{call.Name}' was still running, and the trigger has not returned within {TriggerLimit}."));
        }
        catch (TimeoutException)
        {
            return null; // The trigger has returned, and the call is about to end.
        }
    }

    /// <summary>
    /// Has the wait of <paramref name="call"/>, an awaited step or a timer, end now: the flow is over. Nobody listens any
    /// more then, and where the run ends as well, no recovery registration is left behind that would wake a finished run.
    /// </summary>
    private void GiveUp(StepToken call, bool runEnds)
    {
        if (_flowIsOver.IsCancellationRequested)
            return;

        _runEnds = runEnds;
        if (runEnds)
        {
            SafeLog.Try(
                (Logger: _logger, FlowId, Step: call.Name),
                static s => s.Logger.LogWarning(
                    "Flow {FlowId} has ended while its step '{Step}' was still waiting. The wait is given up, and an answer that comes later is ignored. That is as it should be where the flow limits a wait with Task.WhenAny; otherwise await the step.",
                    s.FlowId, s.Step));
        }

        // Not on this thread: the end of the wait may run flow code that is still waiting for it.
        _ = _flowIsOver.CancelAsync();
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
    /// <param name="makeRoom">
    /// For the record of a failure, which must not be refused for the size of its own text: takes something out of
    /// what <paramref name="prepare"/> has applied when the store does refuse the ledger, or says <c>false</c> when
    /// there is nothing left to take.
    /// </param>
    /// <param name="ofStep">Whether a step is left undecided when the host's stop cancels the write (see <see cref="Interrupt"/>).</param>
    /// <param name="isNote">Whether the write is not worth repeating when the store is away.</param>
    /// <returns><c>true</c> once all of it is written; <c>false</c> when nothing is, or only what <paramref name="makeRoom"/> has left.</returns>
    private async Task<bool> SaveAsync(
        CancellationToken cancellationToken,
        Exception? cause = null,
        TimeSpan? ttl = null,
        string? message = null,
        Func<bool>? prepare = null,
        Func<bool>? makeRoom = null,
        bool ofStep = true,
        bool isNote = false)
    {
        string? progress = null;
        string? messageBefore = null;
        var shortened = false;

        bool Apply()
        {
            // Asked in turn: the terminal write may have been in front of this one.
            ThrowIfEnded();
            if (prepare is not null && !prepare())
                return false;

            progress = Interlocked.Exchange(ref _pendingProgress, null);
            messageBefore = _state.LastMessage;
            if ((message ?? progress) is { } text)
                _state.LastMessage = text;

            Volatile.Write(ref _lastPersistence, _timeProvider.GetTimestamp());
            return true;
        }

        bool Shorten(FlowState state)
        {
            shortened = true;
            state.LastMessage = messageBefore;
            return makeRoom!();
        }

        try
        {
            var written = await _lease.SaveAsync(_state, ttl ?? _options.StateExpiry, cancellationToken, cause, Apply, makeRoom is null ? null : Shorten, isNote).ConfigureAwait(false);
            if (written)
                WarnIfLedgerLarge();
            return written && !shortened;
        }
        catch (OperationCanceledException ex)
        {
            // The caller cancelled this write and it may not have landed, so the report it took along
            // is pending again, unless a newer one is. (Every other failure loses the lease, and with
            // it this execution.)
            if (progress is not null)
                Interlocked.CompareExchange(ref _pendingProgress, progress, null);
            if (IsHostStop(ex, cancellationToken))
                throw Interrupt(ex, ofStep);
            throw;
        }
    }

    /// <summary>
    /// The first ledger size this execution warns at: the configured threshold on the run's first
    /// execution (the executor counts it before building the context) — or, on a later one, the
    /// next doubling above the ledger's current size. Every wake-up builds a fresh context. Started at
    /// the bare threshold, each one would warn again on its first save once the run is large (a parent
    /// awaiting 200 children would log about 200 warnings), where the option promises one per doubling
    /// over the run. The first execution keeps the bare threshold because no earlier one can have
    /// warned: a ledger that starts past the threshold would otherwise never log its first crossing. A
    /// crossing made between executions, by a write outside any context's saves, is warned by that write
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
        // the step-completed event, the run's wake-up — which a throwing logging provider would skip.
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
    /// back and loads a ledger already that large, so it does not repeat the warning. Measured from the
    /// in-memory ledger before that save, the crossing would be warned again on every redelivery whose
    /// progress report has shortened the message in between.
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
    /// The awaited step's wait: ended by the response, the caller's token, a predicate that can judge no more
    /// messages (<paramref name="cannotJudge"/>), a flow that has ended without it (<see cref="GiveUp"/>), lease loss, or, with
    /// <paramref name="endsAtHostStop"/>, a moment after the host has begun to stop (see
    /// <see cref="DurableFlowExecutor.HandOverDue"/>). The caller then hands the wait over to a fresh
    /// delivery, like a timer's (<see cref="HandOverAtHostStopAsync"/>). Held until the process dies, the
    /// delivery would come back as a failed attempt at every deploy, and a step that outlives as many
    /// deploys as the transport allows attempts would lose the run's only wake-up: its timeout would
    /// never fire.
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
    /// <see cref="FirstLedgerLook"/>, then at growing gaps. And at once when it is this process that has written there
    /// (<see cref="FlowLedgerWrites"/>).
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
        CancellationToken cannotJudge,
        CancellationToken cancellationToken)
    {
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            cannotJudge,
            _lease.LostToken,
            _flowIsOver.Token,
            endsAtHostStop ? _handOverDue : CancellationToken.None);
        var gap = FirstLedgerLook;
        Task? answerOrSignal = null;
        while (true)
        {
            // How this ended is read off the task, not off an exception: the step's own
            // TimeoutException and the end of the gap look alike. An engine timer, because the step is
            // already reported as waiting (see EngineGuardTimers).
            answerOrSignal ??= _ledgerWatch is null ? responseTask : Task.WhenAny(responseTask, _ledgerWatch.Signalled);
            await EngineGuardTimers.WaitAsync(answerOrSignal, gap, _timeProvider, ends.Token)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

            var outOfTurn = false;
            if (!responseTask.IsCompleted)
            {
                // Awaited rather than thrown from the token: that is a TaskCanceledException, which flow
                // code that bounds a step with a token of its own may be catching.
                if (ends.IsCancellationRequested)
                    await Task.FromCanceled(ends.Token).ConfigureAwait(false);

                // Before the look, so that a write it does not see any more is another signal.
                outOfTurn = _ledgerWatch?.Reset() is true;
                if (outOfTurn)
                    answerOrSignal = null;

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

            if (!outOfTurn)
                gap = gap * 2 < MaxLedgerLookGap ? gap * 2 : MaxLedgerLookGap;
        }
    }

    /// <summary>
    /// One look at the persisted ledger from an awaited step's wait. <c>true</c> when recovery had
    /// completed the step there and <paramref name="checkpoint"/> took the result over. A run that
    /// someone else has ended or suspended gives this execution up, as its next write would: until
    /// then it waits for a response it cannot use. So does a ledger that someone else has written in any other way, if
    /// only to suspend the run and let it go again. A look that fails changes nothing; the next one looks again.
    /// </summary>
    /// <param name="name">The step.</param>
    /// <param name="checkpoint">Its in-memory checkpoint.</param>
    /// <param name="keepsRecovery">Whether the recovery registration outlives the wait, so that this can be given up.</param>
    /// <param name="cancellationToken">Ends the look.</param>
    /// <param name="throwsFailure">For a caller that has to know whether the store has answered.</param>
    private async Task<bool> LookAtLedgerAsync(
        string name,
        FlowStepState checkpoint,
        bool keepsRecovery,
        CancellationToken cancellationToken,
        bool throwsFailure = false)
    {
        // Also an execution that has ended meanwhile, by a flow that threw and left this step waiting.
        _lease.ThrowIfLost();

        // The renewal loop is asking the store already.
        if (_lease.IsInDoubt)
            return false;

        try
        {
            // A current read: a lagging copy would go on showing the step pending.
            var read = _store.LoadCurrentAsync(FlowId, cancellationToken);
            await WaitForStoreAsync(read, cancellationToken).ConfigureAwait(false);

            // Gone (expired, or deleted): the lease's next renewal finds that out.
            if (await read.ConfigureAwait(false) is not { } persisted)
                return false;

            var step = persisted.Steps?.GetValueOrDefault(name);
            var completed = step is { Completed: true };
            var isChanged = false;
            if (keepsRecovery && !completed && persisted.Revision != _state.Revision)
            {
                // Somebody else's write, or one of this execution's own that is under way.
                (var ledger, isChanged) = await ReadLedgerAsync(cancellationToken).ConfigureAwait(false);
                if (ledger is null)
                    return false;

                persisted = ledger;
                step = persisted.Steps?.GetValueOrDefault(name);
                completed = step is { Completed: true };
            }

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

            // The remote system has refused, and an execution that had the run before has recorded that. The answer will not come
            // a second time.
            if (step is { Faulted: true } && string.Equals(step.PendingCorrelationId, checkpoint.PendingCorrelationId, StringComparison.Ordinal))
            {
                checkpoint.Faulted = true;
                throw _lease.Abandon($"an earlier execution of the run has recorded that step '{name}' has failed");
            }

            if (isChanged)
                throw _lease.Abandon($"someone else wrote the run's ledger while step '{name}' was waiting for its response");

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
        catch (Exception ex) when (!throwsFailure && ex is not DurableFlowLeaseLostException)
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
    /// this run had passed it. Answered with a default value, the run would go on with an empty id or a zero
    /// that nobody has ever returned. An ordinary exception, not a terminal one: with the flow corrected,
    /// the run goes on.
    /// </summary>
    private string StoredResult(string name, FlowStepState checkpoint, Type resultType)
        => checkpoint.ResultJson ?? throw new InvalidOperationException(
            $"Step '{name}' of flow '{FlowId}' has completed without a result, and the flow now asks it for a {resultType}. The step returned " +
            "nothing when this run passed it. Give the step that returns the result a name of its own, so that it runs for this run too, or call " +
            "this one without a result as before.");
}
