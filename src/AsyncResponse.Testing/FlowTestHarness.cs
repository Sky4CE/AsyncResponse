using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace AsyncResponse.Testing;

/// <summary>
/// Durable-flow test harness: runs real flows on the in-memory engine
/// (<see cref="AsyncResponseTestHarness"/>) with step-level observation, scripted replies to
/// awaited steps, deterministic crash injection at step boundaries, and virtual-time control for
/// durable timers — without touching the flow class under test.
/// <para>
/// <see cref="StartFlowAsync{TFlow, TInput}"/> runs the whole production pipeline: the worker
/// queue executes the run, crashes ride the transport's redelivery-with-backoff, and
/// <see cref="AsyncResponseTestHarness.AdvanceAsync(TimeSpan)"/> drives retries, timers, and schedules. Once
/// the worker has let go of a run — after a simulated restart, say —
/// <see cref="FlowRunHandle.ExecuteDirectAsync"/> runs a further attempt inline, and an injected
/// crash then surfaces to the caller as <see cref="SimulatedCrashException"/>.
/// </para>
/// </summary>
public sealed class FlowTestHarness : IAsyncDisposable
{
    private readonly FlowProbe _probe;

    private FlowTestHarness(AsyncResponseTestHarness engine, FlowProbe probe)
    {
        Engine = engine;
        _probe = probe;
    }

    /// <summary>Builds the engine (with the flow probe installed) and starts it.</summary>
    public static async Task<FlowTestHarness> StartAsync(Action<AsyncResponseTestHarnessOptions>? configure = null)
    {
        var probe = new FlowProbe();
        var engine = await AsyncResponseTestHarness.StartAsync(options =>
        {
            configure?.Invoke(options);
            options.FlowObservers.Add(probe);
        }).ConfigureAwait(false);
        probe.TimedOut = engine.TimedOut;
        probe.HasLiveWaiter = engine.HasLiveWaiter;
        return new FlowTestHarness(engine, probe);
    }

    /// <summary>The underlying engine harness (publisher, builder, clock, restart).</summary>
    public AsyncResponseTestHarness Engine { get; }

    /// <summary>The virtual clock (shorthand for <c>Engine.Clock</c>).</summary>
    public VirtualTimeProvider Clock => Engine.Clock;

    /// <summary>Advances virtual time (shorthand for <c>Engine.AdvanceAsync</c>).</summary>
    public Task AdvanceAsync(TimeSpan delta) => Engine.AdvanceAsync(delta);

    /// <summary>
    /// Advances virtual time and waits while <paramref name="busy"/> says that code the harness does not see is working
    /// (shorthand for <see cref="AsyncResponseTestHarness.AdvanceAsync(TimeSpan, Func{bool})"/>).
    /// </summary>
    public Task AdvanceAsync(TimeSpan delta, Func<bool> busy) => Engine.AdvanceAsync(delta, busy);

    /// <summary>
    /// Starts a flow through the production pipeline (ledger create + worker-queue wake-up) and
    /// returns its handle. An id whose earlier run is gone from the store — expired after
    /// <see cref="DurableFlowOptions.StateExpiry"/>, or deleted — starts a new run, so everything the
    /// harness recorded under the id is forgotten first and the handle answers for the new run only.
    /// </summary>
    public async Task<FlowRunHandle> StartFlowAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        TInput input,
        string? flowId = null)
        where TFlow : class, IDurableFlow<TInput>
    {
        if (flowId is not null)
            await ForgetEarlierRunAsync(flowId).ConfigureAwait(false);

        var id = await Engine.Flows.StartAsync<TFlow, TInput>(input, flowId).ConfigureAwait(false);
        return Attach(id);
    }

    /// <summary>
    /// Drops what the probe recorded under <paramref name="flowId"/> when that run's ledger is gone:
    /// the recorded finish of the old run would answer
    /// <see cref="FlowRunHandle.WaitForFinishedAsync"/> for the new one, before it has even started.
    /// </summary>
    private async Task ForgetEarlierRunAsync(string flowId)
    {
        if (!_probe.HasRecorded(flowId))
            return;

        try
        {
            if (await Engine.Flows.GetStateAsync(flowId).ConfigureAwait(false) is not null)
                return;
        }
        catch (Exception)
        {
            // Unreadable is not gone, and the start that follows reports a failing store itself.
            return;
        }

        _probe.Forget(flowId);
    }

    /// <summary>Attaches a handle to an existing run (e.g. one started by a cron schedule).</summary>
    public FlowRunHandle Attach(string flowId)
        => new(this, flowId);

    /// <summary>
    /// Arms a one-shot crash that fires when <paramref name="stepName"/> is next about to execute
    /// (before any of its side effects). The execution attempt fails with
    /// <see cref="SimulatedCrashException"/> and the run resumes from its last checkpoint on the
    /// next delivery — the flow class under test needs no instrumentation. Pass
    /// <paramref name="flowId"/> when more than one run (concurrent flows, or a parent and its
    /// child) can reach the step: an unscoped crash fires on whichever run gets there first, so a
    /// test could pass without the intended run ever exercising its recovery path. A crash that has
    /// not fired by then fails <see cref="DisposeAsync"/>.
    /// </summary>
    public void CrashBeforeStep(string stepName, string? flowId = null)
        => _probe.ArmCrash(stepName, beforeStep: true, flowId);

    /// <summary>
    /// Arms a one-shot crash that fires right after <paramref name="stepName"/>'s completion
    /// checkpoint persists — the classic "died between the checkpoint and the next step" window.
    /// Pass <paramref name="flowId"/> to pin the crash to one run; see
    /// <see cref="CrashBeforeStep"/>.
    /// </summary>
    public void CrashAfterStep(string stepName, string? flowId = null)
        => _probe.ArmCrash(stepName, beforeStep: false, flowId);

    internal FlowProbe Probe => _probe;

    /// <summary>Stops the engine and disposes the current incarnation's services.</summary>
    /// <exception cref="InvalidOperationException">
    /// A crash armed with <see cref="CrashBeforeStep"/> or <see cref="CrashAfterStep"/> has not
    /// fired, so the test did not exercise the recovery it asked for. Thrown once everything is torn
    /// down. An <c>await using</c> lets a disposal's exception replace the one the test body threw:
    /// the last failure of the harness's own waits is therefore the inner exception, and to see any
    /// other, run the test again without the crash. Also thrown for a background service that failed
    /// (see <see cref="AsyncResponseTestHarness.DisposeAsync"/>); with both, or with a service that
    /// failed to stop, an <see cref="AggregateException"/> carries each.
    /// </exception>
    public async ValueTask DisposeAsync()
    {
        // Judged as the test left it. The stop may still run queued jobs, and a crash that fires in
        // there is one the test has seen nothing of either.
        var unfired = _probe.DisarmCrash() is { } crash
            ? new InvalidOperationException(
                $"The crash armed {crash} has not fired, so this test did not exercise the recovery it asked for. " +
                "Check the step name, the side and the flow id, and arm the crash before the run can pass the step. " +
                "If the test had failed already, this hides its own exception: run it again without the crash to see that one.",
                Engine.LastFailure)
            : null;

        try
        {
            await Engine.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception teardown) when (unfired is not null)
        {
            throw new AggregateException("An armed crash has not fired, and the harness failed to stop.", unfired, teardown);
        }

        if (unfired is not null)
            throw unfired;
    }
}

/// <summary>A handle on one flow run under test.</summary>
public sealed class FlowRunHandle
{
    private readonly FlowTestHarness _harness;

    internal FlowRunHandle(FlowTestHarness harness, string flowId)
    {
        _harness = harness;
        FlowId = flowId;
    }

    /// <summary>The run id.</summary>
    public string FlowId { get; }

    /// <summary>Loads the run's current persisted state (its ledger), or <c>null</c> when none exists.</summary>
    public Task<FlowState?> GetStateAsync()
        => _harness.Engine.Flows.GetStateAsync(FlowId);

    /// <summary>
    /// Executes the run inline on the calling thread (no worker queue): returns when the executor
    /// attempt finishes — completed, suspended (timer/child parked), or failed. An injected crash
    /// or a step exception propagates to the caller; call again to simulate the next delivery.
    /// <para>
    /// For a run the worker has let go of. <see cref="FlowTestHarness.StartFlowAsync{TFlow, TInput}"/>
    /// publishes the start job, so the worker executes every run first, and while it does, an inline
    /// attempt only waits for the run's execution lease, on the virtual clock. The worker is out of
    /// the way after <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/> has abandoned its
    /// execution, while a crashed attempt waits out its redelivery backoff, and once
    /// <see cref="AsyncResponseTestHarness.WaitForWorkerIdleAsync"/> returns.
    /// </para>
    /// <para>
    /// An attempt that waits for a reply or for the clock needs the test to go on: do not await it
    /// before replying or advancing.
    /// </para>
    /// </summary>
    /// <exception cref="TimeoutException">
    /// The attempt got nowhere for <see cref="AsyncResponseTestHarnessOptions.RealTimeGuard"/>: the
    /// clock did not move and the run recorded nothing.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// The attempt was waiting when <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/> ended its incarnation.
    /// </exception>
    public async Task ExecuteDirectAsync()
    {
        var engine = _harness.Engine;
        var attempt = engine.FlowExecutor.ExecuteAsync(FlowId);
        while (true)
        {
            var progress = Progress();
            try
            {
                await attempt.WaitAsync(engine.RealTimeGuard, TimeProvider.System).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException)
            {
                // A step's own timeout, or an attempt that ended just now: its outcome, not the guard's.
                if (attempt.IsCompleted)
                {
                    await attempt.ConfigureAwait(false);
                    return;
                }

                // Not a hang while the test moves the clock or the run goes on, however long that takes.
                if (Progress() != progress)
                    continue;

                // Given up, not ended: whatever it ends with later is nobody's to await.
                _ = attempt.ContinueWith(
                    static task => _ = task.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
                throw engine.TimedOut(
                    $"The inline execution of flow '{FlowId}' got nowhere for {engine.RealTimeGuard} (real time).",
                    engine.LeaseContended
                        ? "It waits for the run's execution lease: the worker is executing this run, as it does with every run StartFlowAsync starts. " +
                          "Use ExecuteDirectAsync once the worker has let go of the run, after SimulateRestartAsync for example."
                        : "If it waits for a reply or for the virtual clock, do not await it before replying or advancing.");
            }
        }

        (DateTimeOffset Now, int Events) Progress() => (engine.Clock.GetUtcNow(), Events.Count);
    }

    /// <summary>Re-enqueues the run on the worker queue (the operator's resume action).</summary>
    public Task ResumeAsync()
        => _harness.Engine.Flows.ResumeAsync(FlowId);

    /// <summary>
    /// How many times <paramref name="stepName"/> actually started executing (memoized skips excluded),
    /// across every incarnation of the engine: a simulated restart does not reset the count.
    /// </summary>
    public int StepExecutions(string stepName)
        => _harness.Probe.CountEvents(FlowId, stepName, FlowProbe.EventKind.Starting);

    /// <summary>Every recorded step event for this run, in order, across simulated restarts.</summary>
    public IReadOnlyList<FlowProbeEvent> Events
        => _harness.Probe.EventsFor(FlowId);

    /// <summary>
    /// Waits (bounded by the harness real-time guard) until <paramref name="stepName"/> is parked
    /// awaiting its response, and returns the correlation id to answer. The park is held in
    /// process, so after <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/> only the NEW
    /// incarnation's park satisfies it (resume the run first) — never the dead incarnation's. Nor does
    /// a wait whose failure the flow caught and went on from: only the step's next park does.
    /// </summary>
    public async Task<string> WaitForAwaitingStepAsync(string stepName)
    {
        var stepEvent = await _harness.Probe.WaitForAsync(
            FlowId,
            e => e.Kind == FlowProbe.EventKind.Waiting && e.Step.Kind == DurableFlowStepKind.Awaited && e.Step.StepName == stepName,
            _harness.Engine.RealTimeGuard,
            $"step '{stepName}' of flow '{FlowId}' to be awaiting a response").ConfigureAwait(false);
        return stepEvent.Step.CorrelationId!;
    }

    /// <summary>
    /// Waits until a timer step is parked, returning its due time (advance the clock past it to
    /// wake the run). After <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/>, a timer
    /// that waited in process (at or below <see cref="DurableFlowOptions.TimerInProcessThreshold"/>)
    /// counts only once the new incarnation parks it again, like
    /// <see cref="WaitForAwaitingStepAsync"/>; a suspended timer's wake-up is carried over, so its
    /// wait still counts.
    /// </summary>
    public async Task<DateTime> WaitForTimerStepAsync(string stepName)
    {
        var stepEvent = await _harness.Probe.WaitForAsync(
            FlowId,
            e => e.Kind == FlowProbe.EventKind.Waiting && e.Step.Kind == DurableFlowStepKind.Timer && e.Step.StepName == stepName,
            _harness.Engine.RealTimeGuard,
            $"timer step '{stepName}' of flow '{FlowId}' to be sleeping").ConfigureAwait(false);
        return stepEvent.Step.WakeAtUtc!.Value;
    }

    /// <summary>
    /// Waits until the given step's completion checkpoint persists. A checkpoint is durable, so
    /// one persisted before <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/> still
    /// satisfies it.
    /// </summary>
    public Task WaitForStepCompletedAsync(string stepName)
        => _harness.Probe.WaitForAsync(
            FlowId,
            e => e.Kind == FlowProbe.EventKind.Completed && e.Step.StepName == stepName,
            _harness.Engine.RealTimeGuard,
            $"step '{stepName}' of flow '{FlowId}' to complete");

    /// <summary>Waits until the run reaches a terminal status and returns it.</summary>
    public async Task<FlowRunStatus> WaitForFinishedAsync()
    {
        var finished = await _harness.Probe.WaitForRunAsync(
            FlowId,
            _harness.Engine.RealTimeGuard,
            $"flow '{FlowId}' to finish").ConfigureAwait(false);
        return finished.Status;
    }

    /// <summary>
    /// Answers the run's currently awaited step: replies to the correlation id of the most recent
    /// awaited-step wait (optionally the named step's). Progress-aware steps take several replies —
    /// non-terminal payloads keep the wait open exactly as in production.
    /// <para>
    /// After <see cref="AsyncResponseTestHarness.SimulateRestartAsync"/>, the new incarnation's
    /// wait once the run has recorded anything in it; until then — nothing has re-executed the run
    /// — the wait that survived the restart, which lost-subscriber recovery routes into the run.
    /// When the re-executed step may arm a fresh correlation id (its deadline lapsed while the
    /// engine was down), resume the run and await <see cref="WaitForAwaitingStepAsync"/> before
    /// replying.
    /// </para>
    /// </summary>
    public async Task ReplyAsync<T>(T response, string? stepName = null) where T : IAsyncResponsePayload
    {
        var correlationId = await NextReplyTargetAsync(stepName).ConfigureAwait(false);
        await _harness.Engine.PublishAsync(response, correlationId).ConfigureAwait(false);
    }

    /// <summary>Fails the run's currently awaited step with an exception (a remote failure).</summary>
    public async Task ReplyExceptionAsync(Exception exception, string? stepName = null)
    {
        var correlationId = await NextReplyTargetAsync(stepName).ConfigureAwait(false);
        await _harness.Engine.PublishExceptionAsync(exception, correlationId).ConfigureAwait(false);
    }

    // One call resolves the live un-answered wait or parks for the NEXT one. History replayed here
    // would hand back an already-answered or abandoned correlation id, and the reply published to
    // it would be silently dropped.
    private Task<string> NextReplyTargetAsync(string? stepName)
        => _harness.Probe.WaitForNextAwaitedAsync(
            FlowId,
            stepName,
            _harness.Engine.RealTimeGuard,
            stepName is null
                ? $"flow '{FlowId}' to be awaiting any step"
                : $"step '{stepName}' of flow '{FlowId}' to be awaiting a response");
}

/// <summary>One observation recorded by the flow probe.</summary>
/// <param name="Kind">Which lifecycle point.</param>
/// <param name="Step">The step event as reported by the executor.</param>
public readonly record struct FlowProbeEvent(FlowProbe.EventKind Kind, DurableFlowStepEvent Step);

/// <summary>
/// The harness's <see cref="IDurableFlowExecutionObserver"/>: records step events per run, wakes
/// waiters, and throws armed one-shot crashes. Public only for the event-kind enum and the
/// recorded-event type; tests interact through <see cref="FlowTestHarness"/>.
/// </summary>
public sealed class FlowProbe : IDurableFlowExecutionObserver
{
    /// <summary>Step lifecycle points the probe records.</summary>
    public enum EventKind
    {
        /// <summary>The step is about to execute (<see cref="IDurableFlowExecutionObserver.OnStepStartingAsync"/>).</summary>
        Starting = 0,

        /// <summary>The step is durably parked (<see cref="IDurableFlowExecutionObserver.OnStepWaitingAsync"/>).</summary>
        Waiting = 1,

        /// <summary>The step's checkpoint persisted (<see cref="IDurableFlowExecutionObserver.OnStepCompletedAsync"/>).</summary>
        Completed = 2
    }

    private readonly object _gate = new();
    private readonly ConcurrentDictionary<string, List<Recorded>> _events = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DurableFlowRunEvent> _finished = new(StringComparer.Ordinal);
    private readonly List<Waiter> _waiters = [];
    private readonly List<RunWaiter> _runWaiters = [];
    private (string Step, bool Before, string? FlowId)? _armedCrash;

    /// <summary>
    /// The engine incarnation events are recorded in, bumped by each simulated restart (under
    /// <c>_gate</c>). The history keeps every incarnation — counts and the event timeline span
    /// restarts — but a barrier skips an IN-PROCESS park an earlier incarnation recorded: that park
    /// died with its process, and a test it is handed back to could answer a correlation id the
    /// re-executed step has already replaced. Everything else stays visible across a restart — a
    /// completion checkpoint, a suspended timer whose wake-up the restart carried over — because it
    /// describes durable state that is still true.
    /// </summary>
    private int _incarnation;

    /// <summary>
    /// Per run, where its latest failed execution attempt ended: the incarnation it ran in and the
    /// length of the run's event list at that moment. An awaited step's Waiting recorded before
    /// it is no longer a live wait — the attempt released it, and a faulted step (a waiter
    /// timeout, a published failure the flow does not treat as terminal) re-executes under a
    /// fresh correlation id, so the old one is dead (<see cref="IsDeadAwaitedPark"/>). Only the
    /// current incarnation's marker counts. Under <c>_gate</c>.
    /// </summary>
    private readonly Dictionary<string, (int Incarnation, int EventCount)> _attemptEnded = new(StringComparer.Ordinal);

    /// <summary>
    /// Per run, the positions of its awaited Waiting events whose wait has ended while the step has not
    /// completed: a checkpoint still being saved, or a failure on its way to flow code. The step's
    /// Completed event takes the entry out; another step starting means that flow code caught the
    /// failure and went on, and the event is marked <see cref="Recorded.LeftBehind"/>. Under <c>_gate</c>.
    /// </summary>
    private readonly Dictionary<string, List<int>> _endedWaits = new(StringComparer.Ordinal);

    /// <summary>Builds the exception of a wait that times out (see <see cref="AsyncResponseTestHarness.TimedOut"/>).</summary>
    internal Func<string, string, TimeoutException>? TimedOut { get; set; }

    /// <summary>Whether a response to a correlation id still reaches a waiter (see <see cref="AsyncResponseTestHarness.HasLiveWaiter"/>).</summary>
    internal Func<string, bool>? HasLiveWaiter { get; set; }

    /// <summary>Whether anything is recorded under <paramref name="flowId"/>.</summary>
    internal bool HasRecorded(string flowId) => _events.ContainsKey(flowId) || _finished.ContainsKey(flowId);

    /// <summary>Forgets the run recorded under <paramref name="flowId"/>: its id is about to name a new one.</summary>
    internal void Forget(string flowId)
    {
        lock (_gate)
        {
            _events.TryRemove(flowId, out _);
            _finished.TryRemove(flowId, out _);
            _attemptEnded.Remove(flowId);
            _endedWaits.Remove(flowId);
        }
    }

    /// <summary>Starts a new incarnation (<see cref="AsyncResponseTestHarness.SimulateRestartAsync"/>).</summary>
    internal void BeginIncarnation()
    {
        lock (_gate)
        {
            _incarnation++;
            _endedWaits.Clear();
        }
    }

    /// <summary>
    /// The observer the incarnation being built registers: this probe, with failed attempts and ended
    /// waits stamped by the incarnation they ran in. An execution a simulated restart abandoned keeps
    /// its executor, and its attempt then fails AFTER the restart (its waiter was abandoned).
    /// Counted as a failure of the live run, it would mark the wait that survived the restart
    /// dead, and a reply meant for that wait would park for a park that never comes.
    /// </summary>
    internal IDurableFlowExecutionObserver ForCurrentIncarnation()
    {
        lock (_gate)
            return new IncarnationView(this, _incarnation);
    }

    internal void ArmCrash(string stepName, bool beforeStep, string? flowId = null)
    {
        lock (_gate)
        {
            // One slot, so a second arm would silently discard a still-unfired first one — and
            // the test would pass without ever exercising the crash it asked for. Fail loudly
            // instead; arm the next crash after the current one fires.
            if (_armedCrash is { } armed)
                throw new InvalidOperationException(
                    $"A crash is already armed for step '{armed.Step}' ({(armed.Before ? "before" : "after")} the step) and has not fired yet; " +
                    "arm one crash at a time, after the previous one has fired.");

            _armedCrash = (stepName, beforeStep, flowId);
        }
    }

    /// <summary>Disarms a crash that has not fired and says which one it was; <c>null</c> when none is armed.</summary>
    internal string? DisarmCrash()
    {
        lock (_gate)
        {
            if (_armedCrash is not { } armed)
                return null;

            _armedCrash = null;
            return $"{(armed.Before ? "before" : "after")} step '{armed.Step}'" + (armed.FlowId is null ? "" : $" of flow '{armed.FlowId}'");
        }
    }

    ValueTask IDurableFlowExecutionObserver.OnStepStartingAsync(DurableFlowStepEvent step)
    {
        Record(EventKind.Starting, step);
        MaybeCrash(step.StepName, beforeStep: true, step.FlowId);
        return default;
    }

    ValueTask IDurableFlowExecutionObserver.OnStepWaitingAsync(DurableFlowStepEvent step)
    {
        Record(EventKind.Waiting, step);
        return default;
    }

    ValueTask IDurableFlowExecutionObserver.OnStepCompletedAsync(DurableFlowStepEvent step)
    {
        Record(EventKind.Completed, step);
        MaybeCrash(step.StepName, beforeStep: false, step.FlowId);
        return default;
    }

    ValueTask IDurableFlowExecutionObserver.OnRunAttemptFailedAsync(DurableFlowRunEvent run)
    {
        int incarnation;
        lock (_gate)
            incarnation = _incarnation;

        RecordAttemptEnded(run.FlowId, incarnation);
        return default;
    }

    /// <summary>Marks in <see cref="_attemptEnded"/> how far <paramref name="flowId"/>'s event list had come when its attempt ended.</summary>
    private void RecordAttemptEnded(string flowId, int incarnation)
    {
        var list = _events.GetOrAdd(flowId, static _ => []);
        lock (_gate)
        {
            // A stale incarnation's attempt — a zombie a restart abandoned — says nothing about
            // the waits of the live run.
            if (incarnation == _incarnation)
                _attemptEnded[flowId] = (incarnation, list.Count);
        }
    }

    /// <summary>
    /// Marks an awaited step's latest Waiting event as over (<see cref="Recorded.WaitEnded"/>). Per event,
    /// not per run: an Until predicate may await another step, whose wait ends while the outer one goes on.
    /// </summary>
    private void RecordWaitEnded(string flowId, string stepName, int incarnation)
    {
        if (!_events.TryGetValue(flowId, out var list))
            return;

        lock (_gate)
        {
            if (incarnation != _incarnation)
                return; // As above: a stale incarnation's.

            var index = list.FindLastIndex(recorded =>
                recorded.Event is { Kind: EventKind.Waiting, Step.Kind: DurableFlowStepKind.Awaited }
                && recorded.Event.Step.StepName == stepName);
            // An execution that never got as far as Waiting ends no recorded wait.
            if (index >= 0 && list[index].Incarnation == incarnation)
                EndWait(flowId, list, index);
        }
    }

    /// <summary>
    /// Marks <paramref name="list"/>[<paramref name="index"/>], a Waiting event, as over. Told twice as a
    /// rule, by the reply lookup and by the engine; the first one counts. Caller holds <c>_gate</c>.
    /// </summary>
    private void EndWait(string flowId, List<Recorded> list, int index)
    {
        if (list[index].WaitEnded)
            return;

        list[index] = list[index] with { WaitEnded = true };
        if (!_endedWaits.TryGetValue(flowId, out var ended))
            _endedWaits[flowId] = ended = [];
        ended.Add(index);
    }

    /// <summary>
    /// Settles the run's <see cref="_endedWaits"/> against an event just recorded. Caller holds <c>_gate</c>.
    /// </summary>
    private void SettleEndedWaits(string flowId, List<Recorded> list, FlowProbeEvent recorded)
    {
        if (!_endedWaits.TryGetValue(flowId, out var ended))
            return;

        if (recorded.Kind == EventKind.Completed)
        {
            ended.RemoveAll(index => list[index].Event.Step.StepName == recorded.Step.StepName);
        }
        else if (recorded.Kind == EventKind.Starting)
        {
            foreach (var index in ended)
                list[index] = list[index] with { LeftBehind = true };
            ended.Clear();
        }
    }

    /// <summary>
    /// Whether <paramref name="list"/>[<paramref name="index"/>] is an awaited step's Waiting that
    /// a later failed attempt of the current incarnation released. Caller holds <c>_gate</c>.
    /// </summary>
    private bool IsDeadAwaitedPark(string flowId, List<Recorded> list, int index)
        => list[index].Event is { Kind: EventKind.Waiting, Step.Kind: DurableFlowStepKind.Awaited }
            && _attemptEnded.TryGetValue(flowId, out var ended)
            && ended.Incarnation == _incarnation
            && index < ended.EventCount;

    ValueTask IDurableFlowExecutionObserver.OnRunFinishedAsync(DurableFlowRunEvent run)
    {
        _finished[run.FlowId] = run;
        RunWaiter[] due;
        lock (_gate)
        {
            due = [.. _runWaiters.Where(w => w.FlowId == run.FlowId)];
            _runWaiters.RemoveAll(w => w.FlowId == run.FlowId);
        }

        foreach (var waiter in due)
            waiter.Completion.TrySetResult(run);
        return default;
    }

    private void MaybeCrash(string stepName, bool beforeStep, string flowId)
    {
        lock (_gate)
        {
            // A flow-scoped arm only fires on ITS run: the slot is process-wide and one-shot, so
            // an unscoped crash intended for run B could be consumed by run A (or a child flow
            // reusing the step name) reaching the step first — and B's recovery assertion then
            // passes without the recovery path ever executing.
            if (_armedCrash is not { } armed
                || armed.Step != stepName
                || armed.Before != beforeStep
                || (armed.FlowId is not null && !string.Equals(armed.FlowId, flowId, StringComparison.Ordinal)))
            {
                return;
            }

            _armedCrash = null;
        }

        throw new SimulatedCrashException(stepName, beforeStep);
    }

    private void Record(EventKind kind, DurableFlowStepEvent step)
    {
        var recorded = new FlowProbeEvent(kind, step);
        var list = _events.GetOrAdd(step.FlowId, static _ => []);
        Waiter[] due;
        lock (_gate)
        {
            // An awaited step always parks in process; a timer that does is marked once the engine
            // reports it (RecordInProcessPark).
            list.Add(new Recorded(recorded, _incarnation, InProcessPark: kind == EventKind.Waiting && step.Kind == DurableFlowStepKind.Awaited));
            SettleEndedWaits(step.FlowId, list, recorded);
            due = [.. _waiters.Where(w => w.FlowId == step.FlowId && w.Predicate(recorded))];
            foreach (var waiter in due)
                _waiters.Remove(waiter);
        }

        foreach (var waiter in due)
            waiter.Completion.TrySetResult(recorded);
    }

    /// <summary>
    /// Marks a timer step's latest Waiting event as a park held IN PROCESS, which dies with its
    /// incarnation. A timer that suspends instead ends its job, and its wake-up is a scheduled job a
    /// restart carries over. The engine chooses only after that event, so this takes its own report.
    /// Predicted from the remainder at the event, the choice would come out wrong when the clock moves
    /// in between, and for a skewed wake-up that waits out a remainder above the threshold: a restart
    /// would then hide a wait that has survived it, or offer one that has not.
    /// </summary>
    private void RecordInProcessPark(string flowId, string stepName, int incarnation)
    {
        if (!_events.TryGetValue(flowId, out var list))
            return;

        lock (_gate)
        {
            var index = list.FindLastIndex(recorded =>
                recorded.Event is { Kind: EventKind.Waiting, Step.Kind: DurableFlowStepKind.Timer }
                && recorded.Event.Step.StepName == stepName);
            if (index >= 0 && list[index].Incarnation == incarnation)
                list[index] = list[index] with { InProcessPark = true };
        }
    }

    internal int CountEvents(string flowId, string stepName, EventKind kind)
    {
        if (!_events.TryGetValue(flowId, out var list))
            return 0;

        lock (_gate)
            return list.Count(r => r.Event.Kind == kind && r.Event.Step.StepName == stepName);
    }

    internal IReadOnlyList<FlowProbeEvent> EventsFor(string flowId)
    {
        if (!_events.TryGetValue(flowId, out var list))
            return [];

        lock (_gate)
            return [.. list.Select(r => r.Event)];
    }

    internal string? LatestAwaitedCorrelationId(string flowId, string? stepName)
    {
        lock (_gate)
        {
            return _events.TryGetValue(flowId, out var list) && LatestAwaited(flowId, list, stepName) is var index and >= 0
                ? list[index].Event.Step.CorrelationId
                : null;
        }
    }

    /// <summary>
    /// The position of the wait <see cref="LatestAwaitedCorrelationId"/> answers with, or -1. Caller holds
    /// <c>_gate</c>.
    /// </summary>
    private int LatestAwaited(string flowId, List<Recorded> list, string? stepName)
    {

        // Walking backwards, remember the correlation ids of already-answered awaited steps: a
        // Waiting event whose step has a LATER Completed event is consumed — a reply published to
        // that dead correlation id is silently dropped by the channel, and the caller's
        // null-fallback (wait for the run's NEXT awaited step to park) is the correct path.
        // Progress-aware steps stay un-completed across non-terminal replies, so repeated replies
        // to the same live correlation id still resolve here. Only the NEWEST Waiting of each step
        // is considered live at all: a faulted attempt leaves no Completed event behind, and
        // returning its abandoned correlation id (an older Waiting of a step the run has since
        // restarted with a fresh id) would park the caller's reply forever. Nor is a Waiting the
        // run's latest failed attempt released, before any retry has parked again, or one whose
        // wait has ended while its attempt went on: a reply would go to a correlation id whose
        // waiter and registration are gone, and be silently dropped (see IsDeadAwaitedPark and
        // Recorded.WaitEnded).
        //
        // Across a simulated restart: once the run has recorded anything in the new incarnation,
        // only that incarnation counts (its wait may carry a fresh id). Before that — nothing has
        // re-executed the run yet — the wait that survived the restart is still the live one: a
        // reply to it is routed into the run by lost-subscriber recovery, as for a response that
        // arrives while a real process is down.
        var incarnation = _incarnation;
        var currentOnly = list.Exists(r => r.Incarnation == incarnation);
        HashSet<string>? answered = null;
        HashSet<string>? seenWaitingSteps = null;
        for (var index = list.Count - 1; index >= 0; index--)
        {
            if (currentOnly && list[index].Incarnation != incarnation)
                break;

            var candidate = list[index].Event;
            if (candidate.Kind == EventKind.Completed
                && candidate.Step.Kind == DurableFlowStepKind.Awaited
                && candidate.Step.CorrelationId is { } answeredCid)
            {
                (answered ??= new HashSet<string>(StringComparer.Ordinal)).Add(answeredCid);
                continue;
            }

            if (candidate.Kind == EventKind.Waiting
                && candidate.Step.Kind == DurableFlowStepKind.Awaited
                && candidate.Step.CorrelationId is { } correlationId)
            {
                if (IsDeadAwaitedPark(flowId, list, index) || (list[index].WaitEnded && list[index].Incarnation == incarnation))
                    continue;

                var newestForStep = (seenWaitingSteps ??= new HashSet<string>(StringComparer.Ordinal)).Add(candidate.Step.StepName);
                if (!newestForStep || answered?.Contains(correlationId) == true)
                    continue;

                if (stepName is null || candidate.Step.StepName == stepName)
                    return index;
            }
        }

        return -1;
    }

    /// <summary>
    /// Returns the newest un-answered awaited-step correlation id, or waits for the run's NEXT
    /// awaited park when none is live. The look at the history runs under the same gate as the
    /// waiter registration, so a park recorded in between cannot be skipped — and, unlike a history
    /// replay, an already-answered Waiting is never returned (a reply published to a consumed
    /// correlation id is silently dropped by the channel): what the history still shows as waiting is
    /// checked with the channel (<see cref="HasLiveWaiter"/>), a park that has only just been recorded
    /// included — the step's own trigger may have been answered already.
    /// </summary>
    internal async Task<string> WaitForNextAwaitedAsync(
        string flowId,
        string? stepName,
        TimeSpan realTimeGuard,
        string description)
    {
        // Every further turn uses up one recorded wait: the one the channel says is over.
        while (true)
        {
            Waiter? waiter = null;
            string? correlationId = null;
            List<Recorded>? list;
            int index;
            lock (_gate)
            {
                index = _events.TryGetValue(flowId, out list) ? LatestAwaited(flowId, list, stepName) : -1;
                if (index >= 0)
                {
                    correlationId = list![index].Event.Step.CorrelationId!;
                    // A wait that survived a restart has no waiter: recovery takes the reply.
                    if (list[index].Incarnation != _incarnation)
                        return correlationId;
                }
                else
                {
                    waiter = new Waiter(
                        flowId,
                        e => e.Kind == EventKind.Waiting
                            && e.Step.Kind == DurableFlowStepKind.Awaited
                            && e.Step.CorrelationId is not null
                            && (stepName is null || e.Step.StepName == stepName),
                        new TaskCompletionSource<FlowProbeEvent>(TaskCreationOptions.RunContinuationsAsynchronously));
                    _waiters.Add(waiter);
                }
            }

            if (correlationId is not null)
            {
                if (HasLiveWaiter is null || HasLiveWaiter(correlationId))
                    return correlationId;

                lock (_gate)
                {
                    // Unless a restart, or a new run under the id, has come in between.
                    if (_events.TryGetValue(flowId, out var current) && ReferenceEquals(current, list) && current[index].Incarnation == _incarnation)
                        EndWait(flowId, current, index);
                }

                continue;
            }

            try
            {
                await AwaitBoundedAsync(waiter!.Completion.Task, realTimeGuard, description).ConfigureAwait(false);
            }
            finally
            {
                // Same cleanup contract as WaitForAsync below: timed-out waiters must not accumulate.
                lock (_gate)
                    _waiters.Remove(waiter!);
            }
        }
    }

    internal async Task<FlowProbeEvent> WaitForAsync(
        string flowId,
        Func<FlowProbeEvent, bool> predicate,
        TimeSpan realTimeGuard,
        string description)
    {
        Waiter waiter;
        lock (_gate)
        {
            if (_events.TryGetValue(flowId, out var list))
            {
                // Replay NEWEST match first: a faulted attempt leaves an older Waiting event for a
                // step the run has since restarted with a fresh correlation id (nothing ever
                // Completes the abandoned one). Replayed front to back, the abandoned event would
                // be handed back: a reply to its correlation id is silently dropped, and the live
                // wait never resolves. An in-process park an earlier incarnation recorded is
                // skipped: after a simulated restart it would come straight back, before the new
                // incarnation has parked at all (and with the old id, when the re-executed step
                // arms a fresh one). Only the park: a checkpoint or a suspended timer recorded
                // before the restart is still true, and the replay records neither again. Nor is an
                // awaited park the run's latest failed attempt released: the retry parks again,
                // possibly under a fresh correlation id. Nor one whose failure flow code caught and
                // went on from.
                for (var index = list.Count - 1; index >= 0; index--)
                {
                    if ((list[index].InProcessPark && list[index].Incarnation != _incarnation)
                        || IsDeadAwaitedPark(flowId, list, index)
                        || list[index].LeftBehind)
                    {
                        continue;
                    }

                    if (predicate(list[index].Event))
                        return list[index].Event;
                }
            }

            waiter = new Waiter(flowId, predicate, new TaskCompletionSource<FlowProbeEvent>(TaskCreationOptions.RunContinuationsAsynchronously));
            _waiters.Add(waiter);
        }

        try
        {
            return await AwaitBoundedAsync(waiter.Completion.Task, realTimeGuard, description).ConfigureAwait(false);
        }
        finally
        {
            // A satisfied waiter was already removed by Record; a timed-out one would otherwise
            // stay registered forever — its predicate re-evaluated on every future event and its
            // completion source retained. The gate makes the removal race-safe against a Record
            // completing it at the same moment (either way it leaves the list exactly once).
            lock (_gate)
                _waiters.Remove(waiter);
        }
    }

    internal async Task<DurableFlowRunEvent> WaitForRunAsync(string flowId, TimeSpan realTimeGuard, string description)
    {
        RunWaiter waiter;
        lock (_gate)
        {
            if (_finished.TryGetValue(flowId, out var finished))
                return finished;

            waiter = new RunWaiter(flowId, new TaskCompletionSource<DurableFlowRunEvent>(TaskCreationOptions.RunContinuationsAsynchronously));
            _runWaiters.Add(waiter);
        }

        try
        {
            return await AwaitBoundedAsync(waiter.Completion.Task, realTimeGuard, description).ConfigureAwait(false);
        }
        finally
        {
            // Same cleanup contract as WaitForAsync: timed-out run waiters must not accumulate.
            lock (_gate)
                _runWaiters.Remove(waiter);
        }
    }

    /// <summary>Registered-but-unsatisfied waiters — exposed so tests can prove timed-out waits don't leak.</summary>
    internal int PendingWaiterCount
    {
        get
        {
            lock (_gate)
                return _waiters.Count + _runWaiters.Count;
        }
    }

    private async Task<T> AwaitBoundedAsync<T>(Task<T> task, TimeSpan realTimeGuard, string description)
    {
        // The guard runs on REAL time deliberately: it bounds a hung test regardless of what the
        // virtual clock is doing (which may be exactly what is broken).
        try
        {
            return await task.WaitAsync(realTimeGuard, TimeProvider.System).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            var whatHappened = $"Timed out after {realTimeGuard} (real time) waiting for {description}.";
            const string advice =
                "If the flow is sleeping on a timer or a retry backoff, advance the virtual clock first. " +
                "A run whose last execution failed and exhausted the transport's retry budget also never " +
                "finishes — it stays Running with its wake-up dropped; check the logs for 'dropping it'.";
            throw TimedOut?.Invoke(whatHappened, advice) ?? new TimeoutException($"{whatHappened} {advice}");
        }
    }

    /// <summary>One recorded event.</summary>
    /// <param name="Event">What the engine reported.</param>
    /// <param name="Incarnation">The incarnation it was recorded in.</param>
    /// <param name="InProcessPark">A Waiting whose wait dies with that incarnation (see <see cref="RecordInProcessPark"/>).</param>
    /// <param name="WaitEnded">
    /// An awaited step's Waiting whose wait is over: a reply to its correlation id reaches nobody from
    /// there on. No event says so — the step's Completed one follows its checkpoint, and a failure flow
    /// code catches raises none. Read by the reply lookup only: a barrier for a step that has completed
    /// still answers from history.
    /// </param>
    /// <param name="LeftBehind">
    /// ... and which the flow went on from without completing the step: it caught the failure, then
    /// started another step, or the same one under a fresh correlation id. A barrier skips it.
    /// </param>
    private readonly record struct Recorded(FlowProbeEvent Event, int Incarnation, bool InProcessPark, bool WaitEnded = false, bool LeftBehind = false);

    private sealed record Waiter(string FlowId, Func<FlowProbeEvent, bool> Predicate, TaskCompletionSource<FlowProbeEvent> Completion);

    private sealed record RunWaiter(string FlowId, TaskCompletionSource<DurableFlowRunEvent> Completion);

    /// <summary>One incarnation's view of the probe (see <see cref="ForCurrentIncarnation"/>).</summary>
    private sealed class IncarnationView(FlowProbe probe, int incarnation) : IDurableFlowExecutionObserver, IInProcessTimerParkObserver
    {
        private IDurableFlowExecutionObserver Probe => probe;

        public void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
            => probe.RecordInProcessPark(flowId, stepName, incarnation);

        public void OnAwaitedStepWaitEnded(string flowId, string stepName)
            => probe.RecordWaitEnded(flowId, stepName, incarnation);

        public ValueTask OnStepStartingAsync(DurableFlowStepEvent step) => Probe.OnStepStartingAsync(step);

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step) => Probe.OnStepWaitingAsync(step);

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step) => Probe.OnStepCompletedAsync(step);

        public ValueTask OnRunFinishedAsync(DurableFlowRunEvent run) => Probe.OnRunFinishedAsync(run);

        public ValueTask OnRunAttemptFailedAsync(DurableFlowRunEvent run)
        {
            probe.RecordAttemptEnded(run.FlowId, incarnation);
            return default;
        }
    }
}
