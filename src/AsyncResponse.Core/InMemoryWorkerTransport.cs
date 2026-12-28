using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using System.Collections.Concurrent;
using System.Transactions;

namespace AsyncResponse;

/// <summary>
/// An in-memory <see cref="IWorkerTransport"/> backed by a bounded
/// <see cref="Channel{T}"/>, registered by <c>AddAsyncResponse().WithInMemoryTransport()</c>.
/// Jobs run in the current process and survive only as long as it does — use a broker-backed
/// transport for durability. Intended for development, tests, and single-node deployments.
/// <para>
/// Envelopes have broker wire parity: each publish serializes the job to its wire JSON and the
/// worker receives an instance materialized from it — <c>[JsonIgnore]</c> argument state is
/// excluded, post-publish mutations are invisible, and a non-serializable argument throws at
/// <see cref="PublishAsync(WorkerJobEnvelope, CancellationToken)"/> — so behavior observed here
/// carries over unchanged to every broker-backed transport.
/// </para>
/// <para>
/// Because the job stays in-process, the enqueuer's <see cref="ExecutionContext"/> is captured and
/// the job runs under it (see <see cref="InMemoryWorkerHost"/>), so ambient <see cref="AsyncLocal{T}"/>
/// state — trace id, principal, logging scope — flows automatically without any serializable
/// context propagator. The one exception is an ambient <see cref="Transaction"/>: a job is a unit of
/// work of its own and never runs in its enqueuer's. A job that a running job enqueues runs under the
/// context that one was started in. So what the first enqueuer had reaches the whole chain, and what a job
/// sets or opens itself reaches the next one only through a propagator, as on every other transport.
/// </para>
/// </summary>
public sealed class InMemoryWorkerTransport : IWorkerTransport, IDelayedWorkerTransport
{
    private readonly Channel<QueuedJob> _queue;
    private readonly TimeProvider _timeProvider;
    private readonly object _delayedGate = new();
    private readonly Dictionary<DelayedJob, ITimer> _delayedJobs = [];
    private int _outstanding;
    private volatile bool _draining;

    /// <summary>
    /// One slot per delayed job the transport may hold, from acceptance until the fired job has
    /// entered the queue (or was dropped). Neither queue bound covers delayed jobs: every scheduled
    /// publish retains its materialized envelope and captured execution context, and when a burst's
    /// timers fire, each starts an asynchronous channel write that pends outside the bounded queue.
    /// Without a bound of their own, a flood of scheduled jobs would grow the process with neither
    /// configured capacity giving a signal. Bounded by
    /// <see cref="InMemoryWorkerTransportOptions.DelayedJobCapacity"/>: an external publisher waits
    /// for a slot (honoring its cancellation token); a publish from inside a running job is
    /// rejected instead, as its immediate follow-ups are at the overflow bound — a worker waiting
    /// for a slot that only a fired timer entering the queue (through that worker) frees would be
    /// waiting on itself.
    /// </summary>
    private readonly SemaphoreSlim _delayedSlots;

    /// <summary>Creates a transport with default bounded-queue options.</summary>
    public InMemoryWorkerTransport()
        : this(Microsoft.Extensions.Options.Options.Create(new InMemoryWorkerTransportOptions()))
    {
    }

    /// <summary>Creates a transport with configured capacity and worker concurrency.</summary>
    public InMemoryWorkerTransport(IOptions<InMemoryWorkerTransportOptions> options, TimeProvider? timeProvider = null)
    {
        Options = options.Value;
        Options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _queue = Channel.CreateBounded<QueuedJob>(new BoundedChannelOptions(Options.QueueCapacity)
        {
            // Never a single reader, even with one worker: AsyncResponse.Testing's simulated
            // restart also takes unstarted jobs out (TakeUnstartedJobs) beside the worker loops.
            SingleReader = false,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
            AllowSynchronousContinuations = false
        });
        _delayedSlots = new SemaphoreSlim(Options.DelayedJobCapacity, Options.DelayedJobCapacity);
        // With a limit of 0 every wait keeps its worker because the application wants it so: nothing to report.
        Slots = new DeliverySlots(Options.WorkerCount, Options.MaxWaitingJobs, Options.MaxWaitingJobs == 0 ? null : WarnThatManyWait, _timeProvider);
        AsyncResponseDiagnostics.TrackInMemoryOverflow(this);
    }

    internal ChannelReader<QueuedJob> Reader => _queue.Reader;

    /// <summary>
    /// The places of the jobs that run, one for each worker. A durable flow that only waits gives its place to
    /// the next job, and takes one back before its own code goes on.
    /// </summary>
    internal DeliverySlots Slots { get; }

    // In words of its own: no message is held for a waiting flow here, and a replica would not help.
    private void WarnThatManyWait(int waiting)
        => SafeLog.Try((Logger: DrainLogger, Waiting: waiting, Options.MaxWaitingJobs), static state => state.Logger?.LogWarning(
            "{Waiting} durable flows wait in this process, more than InMemoryWorkerTransportOptions.MaxWaitingJobs ({Limit}) allows for. The jobs behind them still run, but one at a time, and each further flow that waits holds them up for a second. Raise the option if as many are meant to wait.",
            state.Waiting, state.MaxWaitingJobs));

    internal InMemoryWorkerTransportOptions Options { get; }

    /// <summary>
    /// Follow-up jobs published from inside a running job that did not fit the bounded queue. They
    /// are already counted in <c>_outstanding</c>, so the drain cannot complete the writer while
    /// any remain; a job that ends moves them into the queue while it has room, and the rest present
    /// when a worker is free go ahead of the queue (<see cref="TryStartNext"/>). Bounded by
    /// <see cref="InMemoryWorkerTransportOptions.InJobOverflowCapacity"/> (tracked in
    /// <see cref="_overflowDepth"/>): unbounded, a fan-out handler could retain every follow-up
    /// envelope and its captured ExecutionContext until the process ran out of memory, with the
    /// configured queue capacity giving no signal at all.
    /// </summary>
    private readonly ConcurrentQueue<QueuedJob> _overflow = new();
    private int _overflowDepth;

    /// <summary>
    /// Serializes <see cref="PumpOverflow"/>: with multiple workers, an unguarded
    /// peek/write/dequeue interleaving lets two pumpers write the same job twice and then dequeue
    /// a job that was never written — a duplicated execution plus a silently lost job.
    /// </summary>
    private readonly object _overflowPumpGate = new();

    /// <summary>Follow-up jobs currently held past the queue's capacity (the overflow-depth gauge and test inspection).</summary>
    internal int OverflowDepth => Volatile.Read(ref _overflowDepth);

    /// <summary>
    /// Moves overflow jobs into the queue while it has room. Called before a job is reported finished, and
    /// by whoever adds to the overflow. On its own this does NOT drain the overflow, see
    /// <see cref="TryStartNext"/>.
    /// </summary>
    internal void PumpOverflow()
    {
        lock (_overflowPumpGate)
        {
            while (_overflow.TryPeek(out var queued))
            {
                if (!_queue.Writer.TryWrite(queued))
                    return;

                _overflow.TryDequeue(out _);
                Interlocked.Decrement(ref _overflowDepth);
            }
        }
    }

    /// <summary>How many follow-ups still go ahead of the next read of the queue. Under the pump gate.</summary>
    private int _followUpsFirst;

    /// <summary>Whether the last job taken came from the queue. Under the pump gate.</summary>
    private bool _queueRead;

    /// <summary>
    /// Completes with <c>true</c> once a job waits for a worker, and with <c>false</c> when the drained queue is
    /// complete. What the overflow holds counts: it can be all there is while the job that would move it into
    /// the queue at its end only waits.
    /// </summary>
    internal ValueTask<bool> WaitForJobAsync()
        => OverflowDepth > 0 ? new ValueTask<bool>(true) : _queue.Reader.WaitToReadAsync();

    /// <summary>
    /// Takes the next job for the caller, which has a place to run it, and counts it as started
    /// (<see cref="ExecutingJobs"/>). <c>false</c> when there is none.
    /// <para>
    /// Follow-ups held in the overflow go first, as many as there are when their turn comes, then one job from
    /// the queue. Room in the queue does not reach them: a read hands it to an external producer, for as long
    /// as one waits. Nor may a chain of follow-ups, each publishing the next, keep the queued jobs waiting.
    /// </para>
    /// <para>
    /// Until then a job stays where it is, so what has not started can be taken out again
    /// (<see cref="TakeUnstartedJobs"/>). Under the pump gate, for the reason <see cref="PumpOverflow"/> has, and
    /// so that no job starts once starts are closed.
    /// </para>
    /// </summary>
    internal bool TryStartNext(out QueuedJob queued)
    {
        lock (_overflowPumpGate)
        {
            if (_startsClosed)
            {
                HoldBackWhatIsLeft();
                queued = default;
                return false;
            }

            if (_queueRead)
            {
                _queueRead = false;
                _followUpsFirst = OverflowDepth;
            }

            if (_followUpsFirst > 0 && TryTakeOverflow(out queued))
            {
                _followUpsFirst--;
                return true;
            }

            _followUpsFirst = 0;
            if (_queue.Reader.TryRead(out queued))
            {
                _queueRead = true;
                OnJobStarted(queued);
                return true;
            }

            return TryTakeOverflow(out queued);
        }
    }

    /// <summary>Takes the oldest follow-up out of the overflow and counts it as started.</summary>
    internal bool TryTakeOverflow(out QueuedJob queued)
    {
        lock (_overflowPumpGate)
        {
            queued = default;
            if (_startsClosed || !_overflow.TryDequeue(out queued))
                return false;

            Interlocked.Decrement(ref _overflowDepth);
            OnJobStarted(queued);
            return true;
        }
    }

    /// <summary>
    /// Sets aside what is queued, still outstanding, for <see cref="TakeUnstartedJobs"/>. Left where it is, it
    /// would call for a worker again and again. Caller holds the pump gate.
    /// </summary>
    private void HoldBackWhatIsLeft()
    {
        while (_queue.Reader.TryRead(out var queued))
            (_heldBack ??= []).Add(queued);

        while (_overflow.TryDequeue(out var followUp))
        {
            Interlocked.Decrement(ref _overflowDepth);
            (_heldBack ??= []).Add(followUp);
        }
    }

    /// <summary>
    /// Set once this transport starts no more jobs: by the host when its stop may wait no longer
    /// (<see cref="GiveUpUnstartedJobs"/>), and by AsyncResponse.Testing when a simulated restart has stopped
    /// this incarnation, until its final <see cref="TakeUnstartedJobs"/>. A worker that becomes free after that
    /// would run a job beside the restart's take, against services that are disposed a moment later. Under the
    /// pump gate.
    /// </summary>
    private bool _startsClosed;
    private List<QueuedJob>? _heldBack;

    /// <summary>Jobs that called for a worker after starts were closed (test inspection).</summary>
    internal int HeldBackJobs
    {
        get { lock (_overflowPumpGate) return _heldBack?.Count ?? 0; }
    }

    /// <summary>
    /// AsyncResponse.Testing only: closes starts (see <see cref="_startsClosed"/>). Called before
    /// the restart's quiescence check, so every execution that could still run user code in this
    /// incarnation is one the check counts.
    /// </summary>
    internal void StopStartingJobs()
    {
        lock (_overflowPumpGate)
            _startsClosed = true;
    }

    /// <summary>
    /// AsyncResponse.Testing only: set by a simulated restart before it stops this incarnation,
    /// whose stop models a crash. A job whose retry backoff the stop interrupts is then dropped —
    /// its crashed attempt dies with the incarnation — instead of retrying during the drain, as a
    /// production host stop lets a job with attempts left do. Retried there, the flow's next steps
    /// would run in the dying incarnation, inside the restart, and a crash-then-restart test could
    /// not assert that nothing runs before its explicit resume.
    /// </summary>
    internal bool DropsInterruptedBackoffs => _dropInterruptedBackoffs;

    private volatile bool _dropInterruptedBackoffs;

    /// <summary>AsyncResponse.Testing only: see <see cref="DropsInterruptedBackoffs"/>.</summary>
    internal void DropInterruptedBackoffs() => _dropInterruptedBackoffs = true;

    /// <summary>
    /// Admits a follow-up job to the overflow if it is under its capacity. Never once the writer has completed:
    /// nobody reads the overflow any more, so the job would be reported published and never run. Under the pump
    /// gate, so that what the end of a stop gives up (<see cref="GiveUpUnstartedJobs"/>) includes it, or it is
    /// refused.
    /// </summary>
    private bool TryEnqueueOverflow(QueuedJob queued)
    {
        lock (_overflowPumpGate)
        {
            if (_writerCompleted || OverflowDepth >= Options.InJobOverflowCapacity)
                return false;

            Interlocked.Increment(ref _overflowDepth);
            _overflow.Enqueue(queued);

            // The publisher need not be a running job, whose end would pump (see Readmit).
            PumpOverflow();
            return true;
        }
    }

    /// <summary>
    /// A completion predicate that the in-memory channel runs on the flow of a publisher that is no job.
    /// </summary>
    internal interface IPredicateFlow
    {
        /// <summary>
        /// Completes once a worker waits for the predicate to end: a running job has published to the same
        /// wait, and its response is in line behind the one the predicate looks at.
        /// </summary>
        Task WorkerWaits { get; }
    }

    /// <summary>
    /// Marks the ambient flow as "executing a worker job", so a publish made beneath it is
    /// recognised as follow-up work rather than an external producer.
    /// </summary>
    internal static class InJobScope
    {
        // Stands for a job on a flow that is not the one the job was started on.
        private static readonly object PartOfAJob = new();

        // For a job's flow the context the job was started in, or PartOfAJob. For a predicate's an IPredicateFlow.
        // null for a flow that is neither.
        private static readonly AsyncLocal<object?> _flow = new();

        public static bool IsActive => _flow.Value is not (null or IPredicateFlow);

        /// <summary>
        /// The context the job of this flow was started in: the one for the jobs it publishes. <c>null</c> where there is no
        /// job, or where the caller has a context apart from the job's: what that one publishes runs in its publisher's.
        /// </summary>
        public static ExecutionContext? StartedIn => _flow.Value as ExecutionContext;

        /// <summary>The predicate the caller runs in, unless its flow is a job's.</summary>
        public static IPredicateFlow? Predicate => _flow.Value as IPredicateFlow;

        /// <summary>
        /// The marker itself, for work that goes on apart from this flow and still belongs to it. Not with the context of the
        /// job: whoever leaves the flow does so to get away from that.
        /// </summary>
        public static object? Marker
        {
            get => _flow.Value is ExecutionContext ? PartOfAJob : _flow.Value;
            set => _flow.Value = value;
        }

        /// <summary>
        /// Must be called from INSIDE the <see cref="ExecutionContext.Run"/> that restores the
        /// enqueue-time context (or, with no captured context, immediately around the execute
        /// call). Run replaces ambient AsyncLocal state wholesale with the captured snapshot, so a
        /// flag raised outside it never reaches the handler at all. Nothing clears it: Run restores
        /// the caller's context when it returns, and the no-context path raises it on a flow that
        /// ends with the job. It also clears <see cref="TimerAttribution"/>, scoped the same way:
        /// a job is never part of the operation that enqueued it — nor of its transaction.
        /// </summary>
        /// <param name="startedIn">See <see cref="StartedIn"/>.</param>
        public static void MarkActive(ExecutionContext? startedIn = null)
        {
            _flow.Value = startedIn ?? PartOfAJob;
            TimerAttribution.Current = null;

            // A TransactionScope with async flow is ambient state too and came along with the
            // enqueuer's context. The job's writes would then commit or vanish with the enqueuer's,
            // although the job reported success, and both would use one transaction at a time.
            // Assigned without looking first: reading it throws while the scope is complete and not
            // disposed yet. Without a transaction this costs one thread-static and one AsyncLocal
            // read, and allocates nothing.
            Transaction.Current = null;
        }

        /// <summary>
        /// Keeps the marker where a captured context has replaced the flow it was raised on: the
        /// in-memory channel runs a wait's completion predicate on the publisher's flow, under the
        /// context of whoever waits. On a worker's flow, what the predicate enqueues is follow-up
        /// work all the same. Where a job waits, its own marker is in that context.
        /// </summary>
        public static void StayActive()
        {
            if (!IsActive)
                _flow.Value = PartOfAJob;
        }

        /// <summary>
        /// Marks the flow as a predicate's, unless it is a job's. What the predicate enqueues is an external
        /// producer's work then and waits for room, but only until a worker waits for the predicate: that
        /// worker may be the only one to make the room.
        /// </summary>
        public static void EnterPredicate(IPredicateFlow predicate)
        {
            if (!IsActive)
                _flow.Value = predicate;
        }
    }

    /// <summary>
    /// AsyncResponse.Testing only: the operation that virtual timers created on the ambient flow are
    /// attributed to — a pending harness publish, which drives the clock to the timers it armed
    /// itself (its callbacks' retry backoffs). Always <c>null</c> in production. Kept here rather
    /// than in the testing kit because this transport is what must clear it: every job captures its
    /// enqueuer's ExecutionContext, so a job a recovery callback enqueues inside the publish — a
    /// flow run, a delayed job — would inherit the attribution, and the publish would drive the
    /// clock to that job's lease renewals, step timeouts or due time, firing every unrelated timer
    /// in between. Cleared when a job starts (<see cref="InJobScope.MarkActive"/>) and suspended
    /// while a delayed job's due-time timer is armed.
    /// </summary>
    internal static class TimerAttribution
    {
        private static readonly AsyncLocal<object?> _owner = new();

        public static object? Current
        {
            get => _owner.Value;
            set => _owner.Value = value;
        }
    }
    internal ILogger? DrainLogger { get; set; }

    /// <summary>Jobs accepted but not yet finished (queued + executing). Test-harness idle probe.</summary>
    internal int OutstandingJobs => Volatile.Read(ref _outstanding);

    private int _executing;
    private int _backingOff;
    private int _drainBackingOff;

    /// <summary>
    /// AsyncResponse.Testing only: the slots of the jobs that have started, once somebody asks for them
    /// (<see cref="WatchPlaces"/>). Under the pump gate.
    /// </summary>
    private HashSet<DeliverySlot>? _watched;

    /// <summary>
    /// Jobs a worker has taken and not yet finished — running, waiting with or without a place, or
    /// sleeping in the retry backoff; the rest of <see cref="OutstandingJobs"/> has not started.
    /// Test-harness quiescence probe: a job that never started runs no user code.
    /// </summary>
    internal int ExecutingJobs => Volatile.Read(ref _executing);

    /// <summary>Executing jobs currently asleep in the in-process retry backoff (test inspection).</summary>
    internal int BackingOffJobs => Volatile.Read(ref _backingOff);

    /// <summary>
    /// The part of <see cref="BackingOffJobs"/> asleep in a backoff taken DURING the shutdown
    /// drain — the only backoff that is a wait on the transport's clock through a stop, rather
    /// than user code (test-harness quiescence probe). A backoff taken before the stop is bound to
    /// the host's stopping token: it ends the moment the host's stop begins — its job then retries
    /// at once when attempts are bounded (and a failure there is a drain backoff), or is dropped
    /// when they are not or a simulated restart stops the host (<see cref="DropsInterruptedBackoffs"/>)
    /// — so the stop still makes progress past it.
    /// </summary>
    internal int DrainBackingOffJobs => Volatile.Read(ref _drainBackingOff);

    /// <summary>
    /// The jobs of the flow engine that have started and not ended, for the report of a stop that leaves them
    /// (<see cref="GiveUpUnstartedJobs"/>). Under the pump gate.
    /// </summary>
    private readonly HashSet<WorkerJobEnvelope> _flowJobs = new(ReferenceEqualityComparer.Instance);

    /// <summary>A job has started in the place of the caller's flow. Under the pump gate.</summary>
    private void OnJobStarted(QueuedJob queued)
    {
        Interlocked.Increment(ref _executing);
        if (IsFlowJob(queued.Job))
            _flowJobs.Add(queued.Job);
        Watch(DeliverySlot.Current);
    }

    internal void OnJobStopped(QueuedJob queued)
    {
        Interlocked.Decrement(ref _executing);
        if (IsFlowJob(queued.Job))
        {
            lock (_overflowPumpGate)
                _flowJobs.Remove(queued.Job);
        }

        Unwatch(DeliverySlot.Current);
    }

    private static readonly string FlowExecutorName = typeof(IDurableFlowExecutor).FullName!;

    private static bool IsFlowJob(WorkerJobEnvelope job)
        => string.Equals(job.Call.ServiceInterfaceFullName, FlowExecutorName, StringComparison.Ordinal);

    /// <summary>
    /// Logs a line about a job. <paramref name="line"/> begins its placeholders with <c>{Target}.{Method}</c>, and gets
    /// the run behind them when the job is the flow engine's: a run whose wake-up is gone has to be resumed by its id.
    /// </summary>
    internal static void Log(ILogger? logger, LogLevel level, Exception? error, WorkerJobEnvelope job, string line, params object?[] arguments)
    {
        if (logger is null)
            return;

        if (AsyncResponseContextPropagation.FlowIdOf(job) is { } flowId)
            logger.Log(level, error, line.Replace("{Method}", "{Method} of durable flow {FlowId}", StringComparison.Ordinal), [job.Call.ServiceInterfaceFullName, job.Call.MethodName, flowId, .. arguments]);
        else
            logger.Log(level, error, line, [job.Call.ServiceInterfaceFullName, job.Call.MethodName, .. arguments]);
    }

    internal void OnBackoffStarted(bool duringDrain)
    {
        Interlocked.Increment(ref _backingOff);
        if (duringDrain)
            Interlocked.Increment(ref _drainBackingOff);
    }

    internal void OnBackoffEnded(bool duringDrain)
    {
        if (duringDrain)
            Interlocked.Decrement(ref _drainBackingOff);
        Interlocked.Decrement(ref _backingOff);
    }

    /// <summary>AsyncResponse.Testing only: makes <see cref="CountPlaces"/> work. Called before the workers start.</summary>
    internal void WatchPlaces()
    {
        lock (_overflowPumpGate)
            _watched ??= [];
    }

    internal void Watch(DeliverySlot? slot)
    {
        if (_watched is null || slot is null)
            return;

        slot.BeforeGoingOn = () => StayBehindAsync(slot);
        lock (_overflowPumpGate)
            _watched.Add(slot);
    }

    /// <summary>Never completes; set once this incarnation has been given up (<see cref="LeaveWaitingRunsBehind"/>).</summary>
    private volatile TaskCompletionSource? _leftBehind;

    /// <summary>
    /// AsyncResponse.Testing only: a simulated restart gives this incarnation up. A run that only waits by then (for
    /// an answer, a timer, a worker) does not go on here any more, whatever becomes free: in a crashed process it
    /// would not either. Its lease is broken, but it learns that at the next renewal, and flow code that goes on
    /// before would run the next step beside the new incarnation.
    /// </summary>
    internal void LeaveWaitingRunsBehind() => _leftBehind ??= new TaskCompletionSource();

    /// <summary>
    /// AsyncResponse.Testing only: a place for a run that the test drives itself. No worker waits for it, so it is not
    /// among the <see cref="Slots"/>, but a restart leaves the run behind like a worker's.
    /// </summary>
    internal DeliverySlot CreateSlotForADirectRun()
    {
        var slot = new DeliverySlot(new DeliverySlots(places: 1, waitingLimit: 1));
        slot.BeforeGoingOn = () => StayBehindAsync(slot);
        return slot;
    }

    private Task StayBehindAsync(DeliverySlot slot)
    {
        // A wake-up that has not begun with its run is let go: it fails against the disposed provider, and gives the
        // lease back that it may have taken. Held here, it would keep that from the new incarnation.
        if (_leftBehind is not { } never || !slot.ExecutesRun)
            return Task.CompletedTask;

        slot.Leave(); // for what still has to fail like that
        return never.Task;
    }

    internal void Unwatch(DeliverySlot? slot)
    {
        if (_watched is null || slot is null)
            return;

        lock (_overflowPumpGate)
            _watched.Remove(slot);
    }

    /// <summary>AsyncResponse.Testing only: what the jobs that have started do about their places (see <see cref="Places"/>).</summary>
    internal Places CountPlaces()
    {
        lock (_overflowPumpGate)
        {
            var paused = 0;
            var kept = 0;
            var wanted = 0;
            foreach (var slot in _watched ?? [])
            {
                switch (slot.State)
                {
                    // Also when the job sleeps in its backoff by now: whoever comes back gets such a place.
                    case DeliverySlotState.Idle:
                        kept++;
                        break;
                    case DeliverySlotState.Running when slot.Pauses:
                        paused++;
                        break;
                    case DeliverySlotState.Entering or DeliverySlotState.Returning:
                        wanted++;
                        break;
                }
            }

            return new Places(paused, kept, wanted);
        }
    }

    /// <param name="Paused">How many are held until the clock moves: by a job in its retry backoff, or by a timer inside the trigger of a step.</param>
    /// <param name="KeptByWaits">How many are held by a flow that only waits, past <see cref="InMemoryWorkerTransportOptions.MaxWaitingJobs"/>.</param>
    /// <param name="Wanted">How many started jobs want one: their wait is over, and their code goes on in a place only.</param>
    internal readonly record struct Places(int Paused, int KeptByWaits, int Wanted)
    {
        /// <summary>How many workers become free only when the clock moves or a reply comes.</summary>
        public int HeldByWaits => Paused + KeptByWaits;
    }

    /// <summary>
    /// Raised immediately BEFORE the drain completes the writer. Admission to the overflow checks
    /// it: nothing reads the overflow once the queue has completed (the workers have left their
    /// read loops), so a job admitted there after completion would be reported published and
    /// never run. Raised first so a publisher that finds the writer completed also finds the flag.
    /// </summary>
    private volatile bool _writerCompleted;

    private void CompleteWriter()
    {
        _writerCompleted = true;
        _queue.Writer.TryComplete();
    }

    /// <summary>
    /// Delayed jobs currently held: waiting on their due-time timer, or fired and waiting for
    /// queue room (the <c>asyncresponse.worker.inmemory_delayed_jobs</c> gauge and test inspection).
    /// Counts slots, so a job a simulated restart scheduled past the capacity
    /// (<see cref="ScheduleRetained"/>) is not included.
    /// </summary>
    internal int DelayedJobsHeld => Options.DelayedJobCapacity - _delayedSlots.CurrentCount;

    /// <summary>The delayed jobs currently waiting on their due-time timers (test inspection).</summary>
    internal IReadOnlyList<WorkerJobEnvelope> SnapshotDelayedJobs()
    {
        lock (_delayedGate)
        {
            if (_delayedJobs.Count == 0)
                return [];

            var envelopes = new WorkerJobEnvelope[_delayedJobs.Count];
            var index = 0;
            foreach (var delayed in _delayedJobs.Keys)
                envelopes[index++] = delayed.Envelope;
            return envelopes;
        }
    }

    /// <summary>
    /// AsyncResponse.Testing only. From this call on, the shutdown drain RETAINS delayed jobs in
    /// the returned list instead of dropping them, and a delayed publish that arrives while the
    /// transport is draining (a flow suspending mid-drain) is retained instead of rejected —
    /// modeling the broker that keeps scheduled messages across a redeploy. A snapshot taken before
    /// the stop cannot do this: it misses both the drain-time publishes and any job armed between
    /// the snapshot and the drain. Read the list only after the stop has completed. Each entry
    /// keeps the <see cref="ExecutionContext"/> its publisher captured, so a retained job still
    /// runs under the ambient state it was scheduled under after the restart re-schedules it, like
    /// a job that never started (<see cref="TakeUnstartedJobs"/>). An envelope alone would be
    /// re-scheduled under the restart caller's context.
    /// </summary>
    internal List<QueuedJob> BeginRetainingDelayedJobs()
    {
        lock (_delayedGate)
            return _drainRetention ??= [];
    }

    private List<QueuedJob>? _drainRetention;

    /// <summary>
    /// AsyncResponse.Testing only: takes what the drain retained so far (see
    /// <see cref="BeginRetainingDelayedJobs"/>), under the same gate every retention append runs
    /// under — an execution the restart abandoned can still suspend and append after the stop, and
    /// enumerating the live list beside that append could throw or lose an entry.
    /// </summary>
    internal QueuedJob[] TakeRetainedDelayedJobs()
    {
        lock (_delayedGate)
        {
            if (_drainRetention is not { Count: > 0 } retained)
                return [];

            QueuedJob[] taken = [.. retained];
            retained.Clear();
            return taken;
        }
    }

    /// <summary>
    /// AsyncResponse.Testing only: schedules a delayed job the previous incarnation's "broker" retained
    /// across a simulated restart. It takes a delayed slot when one is free and is scheduled WITHOUT one
    /// otherwise — never waits for one. The drain frees every slot before it retains, so a flow suspending
    /// mid-drain is retained on top of the jobs that already held them and the retained set can exceed
    /// <see cref="InMemoryWorkerTransportOptions.DelayedJobCapacity"/>. Waiting for a slot here would mean
    /// waiting for a timer to fire on a virtual clock that cannot move while the test is inside the restart
    /// — a hang with no guard. A broker keeps every scheduled message regardless of a consumer's in-process
    /// bound, which is what this models. The job keeps the <see cref="ExecutionContext"/> its publisher
    /// captured (<see cref="BeginRetainingDelayedJobs"/>).
    /// </summary>
    internal void ScheduleRetained(QueuedJob queued, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(queued.Job);
        if (delay <= TimeSpan.Zero || delay > MaxPublishDelay)
            throw new ArgumentOutOfRangeException(nameof(delay), delay, $"Delay must be positive and at most {MaxPublishDelay.TotalDays:0.#} days (the .NET timer ceiling).");

        using var spanStop = AsyncResponseDiagnostics.StopOnExit(StartDelayedPublish(queued.Job, delay));
        ScheduleDelayed(queued, delay, holdsSlot: _delayedSlots.Wait(0));
    }

    /// <summary>
    /// Takes every job still waiting for a worker — held back after starts closed, queued, or held in
    /// the overflow — out of this transport: to drop them (<see cref="GiveUpUnstartedJobs"/>), or for a
    /// simulated restart of AsyncResponse.Testing to carry over (a stop cut short leaves them there). None of
    /// them ever started, so re-admitting them into the next incarnation cannot run anything twice;
    /// taking them OUT keeps a worker of this incarnation that frees up later (an abandoned park
    /// ending) from running them as well. Each is finished here, so the outstanding count — and the
    /// drain's writer completion — stays exact. Each keeps its enqueuer's captured
    /// <see cref="ExecutionContext"/>, so a carried-over job still sees the ambient state it was
    /// published under. Starts stay closed (<see cref="StopStartingJobs"/>) unless
    /// <paramref name="reopen"/> — the restart's final take, once the provider is gone: whatever a
    /// zombie publishes after that runs here as usual and fails loudly against the disposed
    /// provider, instead of waiting unseen for a take that never comes.
    /// </summary>
    internal QueuedJob[] TakeUnstartedJobs(bool reopen = false)
    {
        List<QueuedJob>? taken = null;

        // Under the pump gate: a finishing worker pumping the overflow into the queue between the
        // two loops would otherwise move a job past both — and a worker reading the queue starts
        // (or holds back) its job under the same gate.
        lock (_overflowPumpGate)
        {
            if (_heldBack is { Count: > 0 } heldBack)
            {
                (taken ??= []).AddRange(heldBack);
                heldBack.Clear();
            }

            while (_queue.Reader.TryRead(out var queued))
                (taken ??= []).Add(queued);

            while (_overflow.TryDequeue(out var followUp))
            {
                Interlocked.Decrement(ref _overflowDepth);
                (taken ??= []).Add(followUp);
            }

            _startsClosed = !reopen;
        }

        if (taken is null)
            return [];

        foreach (var _ in taken)
            OnJobFinished();
        return [.. taken];
    }

    /// <summary>
    /// AsyncResponse.Testing only: the harness ends the stop of an incarnation itself, as soon as only waits are
    /// left, and what has not started by then is its own to carry over.
    /// </summary>
    internal bool StopIsSimulated { get; set; }

    /// <summary>
    /// The host's stop may wait no longer: whatever has not started never will. It is taken out, so that no
    /// worker that becomes free now starts it while the services it needs are being disposed, and nothing more
    /// is accepted. <c>null</c> when the stop is a simulated one (<see cref="StopIsSimulated"/>).
    /// </summary>
    internal LeftAtTheStop? GiveUpUnstartedJobs()
    {
        if (StopIsSimulated)
            return null;

        lock (_overflowPumpGate)
        {
            // First, so that a publisher that waits for room is told that its job was not accepted.
            CompleteWriter();
            var heldBack = OverflowDepth;
            var unstarted = TakeUnstartedJobs();
            return new LeftAtTheStop(
                unstarted.Length - heldBack,
                heldBack,
                ExecutingJobs,
                [.. _flowJobs.Concat(unstarted.Select(static queued => queued.Job)).Select(AsyncResponseContextPropagation.FlowIdOf).OfType<string>().Distinct(StringComparer.Ordinal)]);
        }
    }

    /// <summary>What a stop leaves.</summary>
    /// <param name="Queued">How many jobs were queued.</param>
    /// <param name="HeldBack">How many follow-ups were held back in the overflow.</param>
    /// <param name="Running">How many jobs have started and not ended.</param>
    /// <param name="Flows">The runs all these jobs belong to, as far as they are the flow engine's.</param>
    internal sealed record LeftAtTheStop(int Queued, int HeldBack, int Running, IReadOnlyList<string> Flows);

    /// <summary>
    /// Whether all that is left are durable flows that wait: no job is queued, none runs, and none sleeps in its backoff.
    /// </summary>
    internal bool OnlyWaitsAreLeft => OutstandingJobs == Slots.Waiting && BackingOffJobs == 0;

    /// <summary>
    /// AsyncResponse.Testing only: admits a job a simulated restart carries over for immediate
    /// execution — one the previous incarnation accepted but never started
    /// (<see cref="TakeUnstartedJobs"/>), or a retained delayed job already due — WITHOUT waiting
    /// for queue room: past the capacity it joins the overflow, whatever that holds. A publish
    /// waiting for room hangs the restart whenever this incarnation's workers are all parked on
    /// waits only the test can end; the previous incarnation held these jobs already, and a
    /// broker keeps every message it holds. The job runs under the <see cref="ExecutionContext"/>
    /// its enqueuer captured (<see cref="TakeUnstartedJobs"/>, <see cref="BeginRetainingDelayedJobs"/>).
    /// </summary>
    internal void Readmit(QueuedJob queued)
    {
        ArgumentNullException.ThrowIfNull(queued.Job);
        Interlocked.Increment(ref _outstanding);
        if (_queue.Writer.TryWrite(queued))
            return;

        Interlocked.Increment(ref _overflowDepth);
        _overflow.Enqueue(queued);

        // Nothing else pumps for a job added from outside a worker: the queue can drain and every
        // worker go idle between the failed write and the enqueue, stranding it. Pumped now, it
        // is either in the queue or behind a queued job whose completion pumps it.
        PumpOverflow();
    }

    /// <summary>
    /// Begins the shutdown drain. Called by <see cref="InMemoryWorkerHost"/> when the host starts
    /// stopping. The writer is deliberately NOT completed while anything is queued or running:
    /// accepted jobs were promised in-process execution, and a draining job may legitimately
    /// enqueue follow-up work (a durable-flow parent wake-up, a recovery re-enqueue) that must not
    /// hit a closed channel — losing it would strand the dependent flow with no redelivery to
    /// recover it. The last finishing job completes the writer instead, once the transport is idle.
    /// <para>
    /// Pending DELAYED jobs are different: their due time may be days away, and holding shutdown
    /// for them would hang the host. They are dropped with a warning — the in-memory transport is
    /// process-local by contract, so delayed jobs share the process's lifetime — and so is one a
    /// job the drain runs publishes (a flow suspending on a timer mid-drain), whose park then
    /// commits. A durable flow sleeping on such a wake-up must be resumed explicitly after restart
    /// (or use a broker transport, whose delayed messages survive). The test harness opts out of the drop via
    /// <see cref="BeginRetainingDelayedJobs"/> and re-publishes the retained jobs into the next
    /// incarnation.
    /// </para>
    /// </summary>
    internal void BeginShutdownDrain()
    {
        _draining = true;
        Slots.PauseNoMore(); // what is still queued behind a wait has only this stop to run in

        KeyValuePair<DelayedJob, ITimer>[] pending;
        List<QueuedJob>? retention;
        lock (_delayedGate)
        {
            pending = [.. _delayedJobs];
            _delayedJobs.Clear();
            retention = _drainRetention;

            // Retention Adds run under the same lock as the delayed-publish Add: a flow
            // suspending mid-drain appends to this same List concurrently, and two
            // unsynchronized List<T>.Add calls can silently lose a wake-up or throw mid-grow.
            if (retention is not null)
            {
                foreach (var (job, _) in pending)
                    retention.Add(job.Queued);
            }
        }

        foreach (var (job, timer) in pending)
        {
            timer.Dispose();
            // The slot is freed whether the job is retained (it is re-published into the next
            // incarnation's transport, which has its own slots) or dropped.
            job.ReleaseSlot();
            if (retention is not null)
                continue;

            // SafeLog: this runs inside the host's stop cancellation, and a logging provider that
            // throws would abort the loop before the writer below is completed — the workers would
            // then park in their reads until the host's stop budget runs out.
            SafeLog.Try((Logger: DrainLogger, job.Envelope), static state => Log(state.Logger, LogLevel.Warning, null, state.Envelope,
                "Dropping delayed in-memory worker job {Target}.{Method} due at {NotBeforeUtc} at shutdown; in-memory delayed jobs do not survive the process. A durable flow waiting on this wake-up must be resumed explicitly after restart.",
                state.Envelope.NotBeforeUtc));
        }

        // Interlocked read pairs with the increment in PublishAsync: either this sees the
        // publisher's count (the finishing job completes the writer) or the publisher's write
        // lands before completion. Only a publish initiated after the transport is already idle
        // and draining can observe a completed channel.
        if (Interlocked.CompareExchange(ref _outstanding, 0, 0) == 0)
            CompleteWriter();
    }

    /// <summary>
    /// Called by the worker host after a dequeued job finished (successfully or not). A job counts
    /// as outstanding from publish until here, so follow-up publishes made while it runs always
    /// find the writer open during the drain.
    /// </summary>
    internal void OnJobFinished()
    {
        if (Interlocked.Decrement(ref _outstanding) == 0 && _draining)
            CompleteWriter();
    }

    /// <inheritdoc/>
    public async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        job = MaterializeFromWire(job);

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "inmemory");
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        Interlocked.Increment(ref _outstanding);
        try
        {
            var queued = Queue(job, activity);

            // A publish made from INSIDE a running job must never wait for queue capacity. The
            // workers are the only consumers, so a worker that parks in WriteAsync against a full
            // queue is waiting on itself: with the default WorkerCount = 1 one in-job publish past
            // capacity wedges the transport permanently — no job ever completes, _outstanding never
            // reaches zero, the shutdown drain never completes the writer, and the whole backlog is
            // lost at process exit. Durable flows publish from inside jobs routinely (child start,
            // parent wake-up), so this is reachable in ordinary use, not an exotic case.
            //
            // Bypassing the bound for these is the safe side of the trade: the capacity exists as
            // backpressure on EXTERNAL producers, and follow-up work is a continuation of work the
            // queue already admitted. The bypass is itself bounded (InJobOverflowCapacity): past
            // it the publish is REJECTED, never parked — the publishing job fails and rides the
            // in-process redelivery ladder, which is the only backpressure a worker can be given
            // without waiting on itself. The catch below undoes this publish's outstanding count.
            //
            // A completion predicate on an external publisher's flow is an external producer as well,
            // and waits. But it holds up the next response of its wait, and when that comes from a
            // running job, a worker waits for the predicate, and the predicate for a worker. From
            // then on its publish is follow-up work.
            if (InJobScope.IsActive)
                AdmitFollowUp(queued);
            else if (InJobScope.Predicate is { } predicate)
                await WriteFromPredicateAsync(queued, predicate, cancellationToken).ConfigureAwait(false);
            else
                await WriteWhenThereIsRoomAsync(queued, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // OnJobFinished, not a bare decrement: if this failed publish is the last thing the
            // drain was waiting on (the drain observed the incremented count and declined to
            // complete the writer), a bare decrement leaves an empty, never-completed channel —
            // the workers park in ReadAllAsync forever and shutdown stalls to the host's budget.
            OnJobFinished();
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    private readonly TaskCompletionSource _workerHostStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _workersStarting = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _roomNeeded = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The host has come to the workers among its services. They take jobs once the application has started.</summary>
    internal void OnWorkerHostStarted() => _workerHostStarted.TrySetResult();

    /// <summary>The workers take jobs now.</summary>
    internal void OnWorkersStarting()
    {
        _workerHostStarted.TrySetResult();
        _workersStarting.TrySetResult();
    }

    /// <summary>Whether the workers take jobs.</summary>
    internal bool WorkersHaveStarted => _workersStarting.Task.IsCompleted;

    /// <summary>
    /// Completes when a publisher has waited for room for <see cref="RoomLimit"/> while the workers wait for the application
    /// to start: they have to begin early.
    /// </summary>
    internal Task RoomIsNeeded => _roomNeeded.Task;

    /// <summary>
    /// AsyncResponse.Testing only: fires when the harness has started every service, which is when a host says that the
    /// application has started.
    /// </summary>
    internal CancellationToken? StartSignal { get; set; }

    /// <summary>
    /// How long a publisher waits for room while the host has not come to the workers. It starts its services one
    /// after the other: a publisher that goes on beside that start has its room as soon as the workers run, but
    /// one that the start itself waits for would wait for ever, and the host with it.
    /// </summary>
    internal static readonly TimeSpan WorkerStartLimit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long a publisher waits for room while the workers wait for the application to start. That start may be waiting
    /// for this publisher, so they begin then. Shorter than <see cref="WorkerStartLimit"/>, which ends in a failure: a probe
    /// that watches the start must not run out over it.
    /// </summary>
    internal static readonly TimeSpan RoomLimit = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The clock of these limits, which only their tests replace. Real time and not the clock of
    /// the transport: a virtual one stands still while the host starts.
    /// </summary>
    internal TimeProvider WorkerStartClock { get; set; } = TimeProvider.System;

    private ValueTask WriteWhenThereIsRoomAsync(QueuedJob queued, CancellationToken cancellationToken)
        => _workersStarting.Task.IsCompleted
            ? _queue.Writer.WriteAsync(queued, cancellationToken)
            : new ValueTask(WriteBeforeTheWorkersStartAsync(queued, cancellationToken));

    private Task WriteBeforeTheWorkersStartAsync(QueuedJob queued, CancellationToken cancellationToken)
        => WaitForRoomOrWorkersAsync(
            token => _queue.Writer.WriteAsync(queued, token).AsTask(),
            queued.Job,
            $"{nameof(InMemoryWorkerTransportOptions.QueueCapacity)} = {Options.QueueCapacity}",
            cancellationToken);

    /// <summary>The same for a place among the delayed jobs.</summary>
    private Task WaitForDelayedSlotAsync(WorkerJobEnvelope job, CancellationToken cancellationToken)
        => _workersStarting.Task.IsCompleted
            ? _delayedSlots.WaitAsync(cancellationToken)
            : WaitForRoomOrWorkersAsync(
                _delayedSlots.WaitAsync,
                job,
                $"{nameof(InMemoryWorkerTransportOptions.DelayedJobCapacity)} = {Options.DelayedJobCapacity}",
                cancellationToken);

    private async Task WaitForRoomOrWorkersAsync(Func<CancellationToken, Task> room, WorkerJobEnvelope job, string limit, CancellationToken cancellationToken)
    {
        using var refusal = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var waiting = room(refusal.Token);

        // Only until the workers run. From then on they make the room, however long their jobs take.
        if (!await OneCompletesAsync(waiting, _workerHostStarted.Task, WorkerStartLimit).ConfigureAwait(false))
            await refusal.CancelAsync().ConfigureAwait(false);
        else if (!await OneCompletesAsync(waiting, _workersStarting.Task, RoomLimit).ConfigureAwait(false))
            _roomNeeded.TrySetResult();

        try
        {
            await waiting.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new InvalidOperationException(
                $"The in-memory worker transport has no room for another job ({job.Call.ServiceInterfaceFullName}.{job.Call.MethodName}; {nameof(InMemoryWorkerTransportOptions)}.{limit}), " +
                $"and its workers have not started within {WorkerStartLimit.TotalSeconds:0.#} seconds. They start with the host's hosted services, in the order of their registration, " +
                "so a hosted service whose StartAsync waits here keeps them, and the host, from starting. " +
                "Register that service after AddAsyncResponse(), publish once the host has started, or raise the capacity.");
        }
    }

    private async Task<bool> OneCompletesAsync(Task first, Task second, TimeSpan limit)
    {
        try
        {
            await Task.WhenAny(first, second).WaitAsync(limit, WorkerStartClock).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            // The tasks themselves: that of WhenAny completes on a thread of the pool, which is late when the pool is busy.
            return first.IsCompleted || second.IsCompleted;
        }
    }

    /// <summary>Takes follow-up work in without waiting: into the queue, into the overflow, or not at all.</summary>
    private void AdmitFollowUp(QueuedJob queued)
    {
        if (_queue.Writer.TryWrite(queued) || TryEnqueueOverflow(queued))
            return;

        // A running job keeps the writer open, so past this only code that OUTLIVED its job gets here (a
        // fire-and-forget task inherits the flag with the job's execution context), or a job that outlived the
        // host's stop. It gets what any other publisher gets then.
        var call = queued.Job.Call;
        if (_writerCompleted)
        {
            throw new ChannelClosedException(
                $"The in-memory worker transport completed its shutdown drain and no longer accepts jobs ({call.ServiceInterfaceFullName}.{call.MethodName} was published after it).");
        }

        AsyncResponseDiagnostics.RecordInMemoryOverflowRejection();
        throw new InvalidOperationException(
            $"The in-memory worker transport rejected a follow-up job ({call.ServiceInterfaceFullName}.{call.MethodName}) {FollowUpOrigin}: " +
            $"the queue is full ({nameof(InMemoryWorkerTransportOptions)}.{nameof(InMemoryWorkerTransportOptions.QueueCapacity)} = {Options.QueueCapacity}) and the in-job overflow is at its capacity " +
            $"({nameof(InMemoryWorkerTransportOptions)}.{nameof(InMemoryWorkerTransportOptions.InJobOverflowCapacity)} = {Options.InJobOverflowCapacity}). Follow-up publishes never wait for queue room " +
            $"(a worker waiting on itself would deadlock), so {FollowUpFate}, raise the capacities, or add workers to drain the backlog.");
    }

    // Who is refused, and what comes of it: the two kinds of publisher whose jobs do not wait.
    private static string FollowUpOrigin => InJobScope.IsActive
        ? "published from inside a running job"
        : "published by a completion predicate that a worker waits for";

    private static string FollowUpFate => InJobScope.IsActive
        ? "the publishing job fails and is redelivered — make its publishes idempotent"
        : "the predicate fails, and its wait with it — catch this in the predicate";

    private async Task WriteFromPredicateAsync(QueuedJob queued, IPredicateFlow predicate, CancellationToken cancellationToken)
    {
        if (!_queue.Writer.TryWrite(queued)
            && !await WaitUnlessAWorkerWaitsAsync(token => WriteWhenThereIsRoomAsync(queued, token).AsTask(), predicate, cancellationToken).ConfigureAwait(false))
        {
            AdmitFollowUp(queued);
        }
    }

    /// <summary>
    /// Waits for room as an external producer does, in the queue or for a delayed slot, for as long as no
    /// worker waits for <paramref name="predicate"/>. <c>false</c> once one does, with nothing taken.
    /// </summary>
    private static async Task<bool> WaitUnlessAWorkerWaitsAsync(
        Func<CancellationToken, Task> room,
        IPredicateFlow predicate,
        CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var waiting = room(stop.Token);
        if (await Task.WhenAny(waiting, predicate.WorkerWaits).ConfigureAwait(false) != waiting)
            await stop.CancelAsync().ConfigureAwait(false);

        try
        {
            await waiting.ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    // -----------------------------------------------------------------------------------------
    // IDelayedWorkerTransport

    /// <inheritdoc/>
    /// <remarks>The in-process timer wheel has no per-hop cap; delays are bounded only by the BCL timer ceiling.</remarks>
    public TimeSpan MaxPublishDelay => TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <inheritdoc/>
    public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        if (delay <= TimeSpan.Zero)
            return PublishAsync(job, cancellationToken);
        if (delay > MaxPublishDelay)
            throw new ArgumentOutOfRangeException(nameof(delay), delay, $"Delay must be at most {MaxPublishDelay.TotalDays:0.#} days (the .NET timer ceiling).");

        cancellationToken.ThrowIfCancellationRequested();
        job = MaterializeFromWire(job);

        // Capacity is reserved BEFORE the job is accepted, and held until the fired job has
        // entered the queue (WriteFiredAsync) or the drain dropped it — the delayed set and the
        // fired-but-pending writes together never exceed DelayedJobCapacity. A publish from
        // inside a running job never waits (see _delayedSlots): rejected, like an immediate
        // follow-up at the overflow bound, so the publishing job fails and is redelivered.
        if (InJobScope.IsActive)
        {
            if (!_delayedSlots.Wait(0))
                throw DelayedRejection(job);

            var activity = StartDelayedPublish(job, delay);
            using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
            ScheduleDelayed(Queue(job, activity), delay);
            return Task.CompletedTask;
        }

        return PublishDelayedFromOutsideAsync(job, delay, cancellationToken);
    }

    private InvalidOperationException DelayedRejection(WorkerJobEnvelope job)
    {
        AsyncResponseDiagnostics.RecordInMemoryDelayedRejection();
        return new InvalidOperationException(
            $"The in-memory worker transport rejected a delayed job ({job.Call.ServiceInterfaceFullName}.{job.Call.MethodName}) {FollowUpOrigin}: " +
            $"{nameof(InMemoryWorkerTransportOptions)}.{nameof(InMemoryWorkerTransportOptions.DelayedJobCapacity)} ({Options.DelayedJobCapacity}) delayed jobs are already scheduled. " +
            $"Follow-up publishes never wait for room (a worker waiting on itself would deadlock), so {FollowUpFate}, or raise the capacity.");
    }

    private async Task PublishDelayedFromOutsideAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken)
    {
        // Before the wait: a publisher that has suppressed the flow has done so for this call, and not for what is behind it.
        var suppressed = ExecutionContext.IsFlowSuppressed();
        var queued = Queue(job, published: null);
        var publishedAt = _timeProvider.GetTimestamp();

        // Backpressure on an external producer, exactly as the bounded queue is for its immediate
        // publishes: the wait ends when a scheduled job fires and enters the queue, a drain drops
        // the scheduled set, or the caller's token cancels. In a completion predicate it also ends
        // when a worker waits for that, as an immediate publish's does (see above).
        if (InJobScope.Predicate is not { } predicate)
        {
            await WaitForDelayedSlotAsync(job, cancellationToken).ConfigureAwait(false);
        }
        else if (!_delayedSlots.Wait(0)
            && !await WaitUnlessAWorkerWaitsAsync(token => WaitForDelayedSlotAsync(job, token), predicate, cancellationToken).ConfigureAwait(false))
        {
            throw DelayedRejection(job);
        }

        // The due time counts from the publish, and not from when there was a place.
        var left = delay - _timeProvider.GetElapsedTime(publishedAt);
        if (left > TimeSpan.Zero)
        {
            using var spanStop = AsyncResponseDiagnostics.StopOnExit(StartDelayedPublish(job, left));
            ScheduleDelayed(queued, left);
            return;
        }

        _delayedSlots.Release();
        await PublishNowAsync().ConfigureAwait(false);

        Task PublishNowAsync()
        {
            if (!suppressed || ExecutionContext.IsFlowSuppressed())
                return PublishAsync(job, cancellationToken);

            using (ExecutionContext.SuppressFlow())
                return PublishAsync(job, cancellationToken);
        }
    }

    private static Activity? StartDelayedPublish(WorkerJobEnvelope job, TimeSpan delay)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        activity?.SetTag("asyncresponse.transport", "inmemory");
        activity?.SetTag("asyncresponse.worker.delay_seconds", delay.TotalSeconds);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);
        return activity;
    }

    /// <summary>
    /// Arms the timer for a job whose slot is already reserved (or, for
    /// <see cref="ScheduleRetained"/> only, one scheduled without a slot:
    /// <paramref name="holdsSlot"/> <c>false</c>); releases the slot when the job cannot be armed.
    /// The job runs under <paramref name="queued"/>'s captured context when it fires.
    /// </summary>
    private void ScheduleDelayed(QueuedJob queued, TimeSpan delay, bool holdsSlot = true)
    {
        var job = queued.Job;
        var delayed = new DelayedJob(this, queued, holdsSlot);
        lock (_delayedGate)
        {
            if (_draining)
            {
                // Nothing is armed here either way, so the reserved slot goes back.
                delayed.ReleaseSlot();

                // Harness restart: a flow suspending mid-drain parks its wake-up with "the
                // broker" instead of faulting the draining job (and stalling the stop on the
                // redelivery backoff) — with its publisher's captured context, which the restart
                // re-schedules it under.
                if (_drainRetention is { } retained)
                {
                    retained.Add(delayed.Queued);
                    return;
                }

                // Same contract as the shutdown drain below: delayed in-memory jobs share the
                // process lifetime, and a publish racing shutdown is dropped loudly, not queued
                // onto a channel that will complete underneath it.
                if (InJobScope.IsActive)
                {
                    // Published by a job the drain is running — a durable flow suspending on a
                    // timer. A throw here would fail that job: its park would become a failed
                    // attempt, the drain's retry ladder would replay the flow up to
                    // MaxDeliveryAttempts times (each failing the same way, re-running whatever
                    // follows its last checkpoint) and then drop it with an Error. The wake-up is
                    // dropped exactly as if it had been armed a moment before the drain began, and
                    // the park it belongs to commits: the flow is left sleeping, to be resumed
                    // explicitly after restart. SafeLog: this arm returns, so a logging provider
                    // that throws must not turn it back into a failure.
                    SafeLog.Try((Logger: DrainLogger, Job: job), static state => Log(state.Logger, LogLevel.Warning, null, state.Job,
                        "Dropping delayed in-memory worker job {Target}.{Method} published by a job during the shutdown drain; in-memory delayed jobs do not survive the process. A durable flow waiting on this wake-up must be resumed explicitly after restart."));
                    return;
                }

                DrainLogger?.LogWarning(
                    "Rejecting delayed in-memory worker job {Target}.{Method} published during shutdown; in-memory delayed jobs do not survive the process.",
                    job.Call.ServiceInterfaceFullName, job.Call.MethodName);
                throw new InvalidOperationException("The in-memory worker transport is shutting down and no longer accepts delayed jobs.");
            }

            // The timer is created inside the gate so a concurrent drain either sees it in the map
            // (and disposes it) or the publish observed _draining above. One-shot; Fire removes it.
            // Never attributed to a harness publish that scheduled it (TimerAttribution): its due
            // time may be hours away.
            ITimer timer;
            var attribution = TimerAttribution.Current;
            TimerAttribution.Current = null;
            try
            {
                timer = _timeProvider.CreateTimer(static state => ((DelayedJob)state!).Fire(), delayed, delay, Timeout.InfiniteTimeSpan);
            }
            catch
            {
                // Not armed, so nothing will ever fire — or drain — this job: hand the reserved
                // slot back before the publish fails. Kept, every failed arming (a time provider
                // already disposed by a finished test fixture, a provider that rejects the delay)
                // would burn one of DelayedJobCapacity for the life of the transport, and once they
                // are gone every delayed publish would be rejected or block forever.
                delayed.ReleaseSlot();
                throw;
            }
            finally
            {
                TimerAttribution.Current = attribution;
            }

            _delayedJobs.Add(delayed, timer);
        }
    }

    private void FireDelayed(DelayedJob delayed)
    {
        ITimer? timer;
        lock (_delayedGate)
        {
            if (!_delayedJobs.Remove(delayed, out timer))
                return; // The shutdown drain already claimed (and dropped) it.

            // Count as outstanding INSIDE the gate, atomically with the removal. Incremented after
            // the lock is released, the job could be missed by a drain that snapshots in between:
            // it would see neither the timer-map entry nor the count, neither retain nor wait for
            // this job, and complete the writer underneath the write below.
            Interlocked.Increment(ref _outstanding);
        }

        timer.Dispose();
        _ = WriteFiredAsync(delayed);
    }

    private async Task WriteFiredAsync(DelayedJob delayed)
    {
        try
        {
            await _queue.Writer.WriteAsync(delayed.Queued).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            // OnJobFinished, not a bare decrement, on both failure paths: if this count is the
            // last one a drain is waiting on, only the drain-aware decrement completes the writer
            // (TryComplete on an already-completed channel is a no-op here).
            OnJobFinished();
            SafeLog.Try((Logger: DrainLogger, delayed.Envelope), static state => Log(state.Logger, LogLevel.Warning, null, state.Envelope,
                "Dropping delayed in-memory worker job {Target}.{Method}: its due time fired after the transport completed its shutdown drain. A durable flow waiting on this wake-up must be resumed explicitly after restart."));
        }
        catch (Exception ex)
        {
            OnJobFinished();
            SafeLog.Try((Logger: DrainLogger, Error: ex, delayed.Envelope), static state => Log(state.Logger, LogLevel.Error, state.Error, state.Envelope,
                "Failed to enqueue fired delayed in-memory worker job {Target}.{Method}."));
        }
        finally
        {
            // Held from acceptance through the pending write: the job is now either in the
            // bounded queue (counted there) or dropped.
            delayed.ReleaseSlot();
        }
    }

    // Wire parity for EVERY job, in-process included: the envelope the worker receives is
    // re-materialized from the publisher's wire JSON — the same representation a broker delivery
    // carries, [JsonIgnore] argument state excluded, post-publish mutations invisible, and a
    // non-serializable argument failing HERE, at the publish, exactly where every broker transport
    // fails it. The caller's live envelope would let tests and single-node deployments run on state
    // no broker-backed transport can deliver. The publish serializes with the transports' wire
    // options and re-binds with the broker ingress's case-insensitive options. The enqueuer's
    // captured ExecutionContext still flows: ambient AsyncLocal state is this transport's
    // documented in-process feature, not envelope state.
    private static WorkerJobEnvelope MaterializeFromWire(WorkerJobEnvelope job)
        => AsyncResponseJson.DeserializeCaseInsensitive<WorkerJobEnvelope>(AsyncResponseJson.SerializeToUtf8Bytes(job))!;

    /// <summary>Identity handle for one scheduled delayed job (reference equality keys the timer map).</summary>
    private sealed class DelayedJob(InMemoryWorkerTransport owner, QueuedJob queued, bool holdsSlot)
    {
        public QueuedJob Queued { get; } = queued;
        public WorkerJobEnvelope Envelope => Queued.Job;

        public void Fire() => owner.FireDelayed(this);

        /// <summary>
        /// Returns this job's delayed slot. A no-op for a job scheduled without one
        /// (<see cref="ScheduleRetained"/>): releasing a slot it never took would push the
        /// semaphore past its capacity.
        /// </summary>
        public void ReleaseSlot()
        {
            if (holdsSlot)
                owner._delayedSlots.Release();
        }
    }

    /// <summary>
    /// Pairs a job with the context it is to run in: that of its publisher, and for a job that a running job publishes
    /// the one that job was started in. A logging scope or a span that is open at such a publish would be around everything
    /// the next job does, and a job that continues itself would collect one of each per hop.
    /// </summary>
    /// <param name="job">The job.</param>
    /// <param name="published">The span of the publish. The next job's becomes its child, and the trace goes on.</param>
    private static QueuedJob Queue(WorkerJobEnvelope job, Activity? published)
        => InJobScope.StartedIn is not { } started || ExecutionContext.IsFlowSuppressed()
            ? new QueuedJob(job, ExecutionContext.Capture())
            : new QueuedJob(job, WithSpan(started, published), IsHandedOn: true);

    /// <summary><paramref name="context"/> with <paramref name="span"/> as its current one, if there is one.</summary>
    private static ExecutionContext WithSpan(ExecutionContext context, Activity? span)
    {
        if (span is null)
            return context;

        var result = context;
        try
        {
            ExecutionContext.Run(
                context,
                _ =>
                {
                    Activity.Current = span;
                    result = ExecutionContext.Capture() ?? context;
                },
                null);
        }
        catch
        {
            // Whoever listens for a change of the current span runs in there. It costs the link, not the job.
        }

        return result;
    }

    /// <summary>A queued job paired with the execution context it is to run in (see <see cref="Queue"/>).</summary>
    /// <param name="Job">The job.</param>
    /// <param name="Context">The context; <c>null</c> when its publisher had suppressed the flow.</param>
    /// <param name="IsHandedOn">Whether the context is not the publisher's.</param>
    internal readonly record struct QueuedJob(WorkerJobEnvelope Job, ExecutionContext? Context, bool IsHandedOn = false)
    {
        /// <summary>
        /// Whether the job needs what the propagators captured when it was published, because its context does not bring it.
        /// </summary>
        public bool NeedsPropagatedContext => (Context is null || IsHandedOn) && Job.Context is { Count: > 0 };
    }
}

/// <summary>Capacity and concurrency options for the process-local worker transport.</summary>
public sealed class InMemoryWorkerTransportOptions
{
    private static readonly TimeSpan DefaultRetryBaseDelay = TimeSpan.FromSeconds(2.5);
    private TimeSpan? _retryBaseDelay;

    /// <summary>
    /// Maximum queued jobs before publishers asynchronously wait until a worker makes room. The workers begin
    /// when the application has started (<see cref="AsyncResponseOptions.TakeJobsBeforeHostStarted"/>), or before
    /// that when a publisher has waited for five seconds. A hosted service that is registered ahead of the library waits
    /// for 30 seconds at most, because no worker can begin behind it, and then its publish throws
    /// <see cref="InvalidOperationException"/>. Default: 1024. Delayed jobs are bounded separately by
    /// <see cref="DelayedJobCapacity"/>.
    /// </summary>
    public int QueueCapacity { get; set; } = 1024;

    /// <summary>
    /// Number of jobs that may execute concurrently. A durable flow that only waits (see
    /// <see cref="MaxWaitingJobs"/>) does not count. Default: 1.
    /// </summary>
    public int WorkerCount { get; set; } = 1;

    /// <summary>
    /// Durable flows that may wait in process (for the answer to an awaited step, for a timer, for the
    /// lease of their run) without keeping a worker from its next job. Such a flow takes a worker again
    /// before its own code goes on, ahead of jobs that have not started. Past the limit the jobs behind still
    /// run, but only one at a time while waiting flows keep every other worker, and each further flow that waits holds
    /// them up for a second. So a loop that starts flows without end comes to a full queue
    /// (<see cref="QueueCapacity"/>). A warning says so. <c>0</c>: every wait keeps its worker. Default: 4096, as for the other jobs that this transport
    /// holds in memory. No broker keeps a message for a waiting flow here, so there is no reason for less: it costs
    /// its service scope, and a renewal of its lease in the flow store every few seconds.
    /// </summary>
    public int MaxWaitingJobs { get; set; } = 4096;

    /// <summary>
    /// Maximum number of follow-up jobs — publishes made from <em>inside</em> a running job, such
    /// as a durable flow starting a child or a child waking its parent, or by the completion
    /// predicate of an in-memory wait while a worker waits for that predicate — held beyond
    /// <see cref="QueueCapacity"/>. Follow-up publishes never wait for queue room (the workers are
    /// the only consumers, so a worker waiting for capacity would be waiting on itself; with the
    /// default <see cref="WorkerCount"/> of 1, forever) and spill into this overflow instead. Past
    /// it a follow-up publish throws <see cref="InvalidOperationException"/>: the publishing job
    /// fails and is redelivered by the in-process retry ladder, so make in-job publishes
    /// idempotent; a predicate that does not catch it fails its wait. Sized so an ordinary fan-out
    /// never hits it while a runaway one is bounded — every held job retains its materialized
    /// envelope and captured execution context. The current depth is the <c>asyncresponse.worker.inmemory_overflow_depth</c> gauge; rejections
    /// count on <c>asyncresponse.worker.inmemory_overflow_rejections</c>. Default: 4096.
    /// </summary>
    public int InJobOverflowCapacity { get; set; } = 4096;

    /// <summary>
    /// Maximum number of delayed jobs — <c>EnqueueWorkerAsync(..., delay)</c> and the wake-ups
    /// behind suspended durable-flow timers — the transport holds at once: waiting on their due
    /// time, or fired and waiting for queue room. Neither <see cref="QueueCapacity"/> nor
    /// <see cref="InJobOverflowCapacity"/> covers them, and every held job retains its
    /// materialized envelope and captured execution context. At the bound a delayed publish from
    /// outside a job waits (honoring its cancellation token) until a scheduled job enters the
    /// queue; one made from <em>inside</em> a running job — a flow parking on a timer — or by a
    /// completion predicate that a worker waits for, never waits (a worker waiting for room only a
    /// fired timer draining through that worker can free would be waiting on itself) and throws
    /// <see cref="InvalidOperationException"/> instead: the publishing job fails and is redelivered by the in-process retry ladder, so make in-job
    /// publishes idempotent. The current count is the
    /// <c>asyncresponse.worker.inmemory_delayed_jobs</c> gauge; in-job rejections count on
    /// <c>asyncresponse.worker.inmemory_delayed_rejections</c>. Size it above the number of
    /// flows you expect to be sleeping at once on this transport. Default: 4096.
    /// </summary>
    public int DelayedJobCapacity { get; set; } = 4096;

    /// <summary>
    /// Maximum number of delivery attempts before a failing job is dropped, with an error log and
    /// a <c>dropped</c> outcome on the worker-jobs counter. The process-local queue has no broker
    /// to redeliver, so retries run in-process with backoff and occupy the worker slot while they
    /// run — the same head-of-line trade the Kafka transport documents. This is what honors the
    /// durable-flow redelivery contract on this transport: a transiently failing wake-up (a lease
    /// held a beat too long, a revision conflict's designed "abandon and let the delivery retry")
    /// gets its retry instead of silently stranding the flow. <c>0</c> means unlimited retries —
    /// the job retries until it succeeds, holding its worker slot while it does, until the host
    /// stops: its next failure during the shutdown drain, or a stop that interrupts its retry
    /// backoff, drops it (with the same error log and <c>dropped</c> outcome) so the jobs queued
    /// behind it still drain. With a positive value the remaining attempts keep running during
    /// the drain, with pauses of at most 100 ms in which the jobs behind run. Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>
    /// Initial delay between in-process retry attempts; it doubles up to <see cref="RetryMaxDelay"/>. At the
    /// defaults the five attempts are spread over 17.5 seconds, so a job outlasts an outage of about that length of
    /// something it calls. The failing job keeps its worker meanwhile, and the jobs behind it do not run into the same
    /// outage. Default: <c>2.5s</c>, or <see cref="RetryMaxDelay"/> where that is shorter.
    /// </summary>
    public TimeSpan RetryBaseDelay
    {
        get => _retryBaseDelay
            ?? (RetryMaxDelay > TimeSpan.Zero && RetryMaxDelay < DefaultRetryBaseDelay ? RetryMaxDelay : DefaultRetryBaseDelay);
        set => _retryBaseDelay = value;
    }

    /// <summary>Maximum delay between in-process retry attempts. Default: <c>5s</c>.</summary>
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The stop budget of the host, a mirror of <c>Microsoft.Extensions.Hosting.HostOptions.ShutdownTimeout</c>, which
    /// this package cannot read. All hosted services share it, and one durable flow that waits would use it up: the
    /// workers stop once the flow has ended. So when half of the budget is over and only waiting flows are left, the
    /// workers' stop ends without them, and the services that stop behind it have the other half. The flows end
    /// with the process then, as they do at the end of the budget. <c>null</c>: the workers wait for as long as the host
    /// does. Default: 30 seconds, the Generic Host's own.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    internal void Validate()
    {
        if (QueueCapacity <= 0)
            throw new InvalidOperationException($"{nameof(QueueCapacity)} must be positive.");
        if (WorkerCount <= 0)
            throw new InvalidOperationException($"{nameof(WorkerCount)} must be positive.");
        if (MaxWaitingJobs < 0)
            throw new InvalidOperationException($"{nameof(MaxWaitingJobs)} must be zero (every waiting flow keeps its worker) or positive.");
        if (InJobOverflowCapacity < 0)
            throw new InvalidOperationException($"{nameof(InJobOverflowCapacity)} must be zero (no overflow: a follow-up publish that finds the queue full is rejected) or positive.");
        if (DelayedJobCapacity <= 0)
            throw new InvalidOperationException($"{nameof(DelayedJobCapacity)} must be positive: durable-flow timers on this transport are delayed jobs.");
        if (MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{nameof(MaxDeliveryAttempts)} must be zero (unlimited) or positive.");
        if (RetryBaseDelay <= TimeSpan.Zero)
            throw new InvalidOperationException($"{nameof(RetryBaseDelay)} must be positive.");
        if (RetryMaxDelay < RetryBaseDelay)
            throw new InvalidOperationException($"{nameof(RetryMaxDelay)} must be at least {nameof(RetryBaseDelay)}.");
        // Bounded by the BCL timer ceiling: a value Task.Delay rejects would fail at the FIRST
        // retry, get swallowed by the worker loop's backstop, and drop the job without its
        // configured attempts or the terminal `dropped` outcome — the exact silent loss the
        // redelivery loop exists to prevent.
        if (RetryMaxDelay > AsyncResponseChannelOptions.MaxTimerBackedTimeout)
            throw new InvalidOperationException(
                $"{nameof(RetryMaxDelay)} must be at most {AsyncResponseChannelOptions.MaxTimerBackedTimeout.TotalDays:0.#} days (the .NET timer ceiling).");
        if (HostShutdownTimeout is { } budget && (budget <= TimeSpan.Zero || budget > AsyncResponseChannelOptions.MaxTimerBackedTimeout))
            throw new InvalidOperationException(
                $"{nameof(HostShutdownTimeout)} must be positive and at most {AsyncResponseChannelOptions.MaxTimerBackedTimeout.TotalDays:0.#} days (the .NET timer ceiling) when set, or null for no limit of the workers' own.");
    }
}

/// <summary>
/// Background consumer for <see cref="InMemoryWorkerTransport"/>: takes a job from the queue whenever one of
/// its places (<see cref="InMemoryWorkerTransport.Slots"/>) is free and executes it via
/// <see cref="WorkerJobExecutor"/>, under the enqueuer's captured <see cref="ExecutionContext"/> so ambient
/// context flows in-process. Failures are logged and never break the loop.
/// <para>
/// The first job is taken once the application has started, as by the worker subscribers of the brokers
/// (<see cref="AsyncResponseOptions.TakeJobsBeforeHostStarted"/>). What is published before is queued.
/// </para>
/// <para>
/// Deliberately a plain <see cref="IHostedService"/>, not a <see cref="BackgroundService"/>: since
/// Microsoft.Extensions.Hosting.Abstractions 10.0.0, <c>BackgroundService.StartAsync</c> queues
/// <c>ExecuteAsync</c> to the thread pool and DISCARDS the queued work when the stopping token
/// fires before the pool runs it. The shutdown-drain hook is installed inside the execution loop,
/// so a fast start→stop under thread-pool pressure would never install it: pending delayed jobs
/// would be neither dropped loudly nor retained (the test harness's simulated restart would lose
/// the wake-ups it has to keep), and accepted queued jobs would sit unread forever. The worker loop
/// and the drain hook are part of this host's STARTED contract, so they come up synchronously
/// inside <see cref="StartAsync"/>, before it returns.
/// </para>
/// </summary>
internal sealed class InMemoryWorkerHost(
    InMemoryWorkerTransport _transport,
    WorkerJobExecutor _executor,
    ILogger<InMemoryWorkerHost> _logger,
    TimeProvider? _timeProvider = null,
    IHostApplicationLifetime? _hostLifetime = null,
    AsyncResponseContextPropagation? _propagation = null,
    SubscriberStates? _states = null) : IHostedService, IDisposable
{
    /// <summary>After this long the log says why no job has run yet: a hosted service may be waiting for one.</summary>
    private static readonly TimeSpan LongStart = TimeSpan.FromSeconds(30);

    /// <summary>How often a stop looks whether only waiting flows are left.</summary>
    private static readonly TimeSpan StopPollInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The longest pause between two attempts of a job while the workers stop.</summary>
    private static readonly TimeSpan DrainBackoff = TimeSpan.FromMilliseconds(100);

    /// <summary>The most flows that one line of the log names.</summary>
    private const int MaxNamedFlows = 20;

    private CancellationTokenSource? _stopping;
    private Task? _execution;
    private SubscriberState? _state;
    private CancellationTokenRegistration _onHostStopping;
    private StrongBox<long>? _hostStopBegan;
    private bool _reported;

    /// <summary>Starts the worker loop and installs the shutdown-drain hook, synchronously.</summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (_states?.Add("inmemory", "worker", "the in-memory queue") is { } state)
        {
            _state = state;
            state.CountWaitingFlows = () => _transport.Slots.Waiting;
            state.WaitingLimit = _transport.Options.MaxWaitingJobs is > 0 and var limit ? limit : null;
        }

        if (_hostLifetime?.ApplicationStopping is { CanBeCanceled: true } hostStopping)
            _onHostStopping = hostStopping.UnsafeRegister(static host => ((InMemoryWorkerHost)host!).OnHostStopping(), this);

        if (HasStarted(ApplicationStarted))
            _transport.OnWorkersStarting();
        else
            _transport.OnWorkerHostStarted();

        // Not linked to the token of the start. That one trips as well when a stop is asked for while the host still starts. The host
        // starts its other services all the same and stops them all after that, and the jobs it has accepted are due then.
        _stopping = new CancellationTokenSource();
        _execution = RunAsync(_stopping.Token);
        return _execution.IsCompleted ? _execution : Task.CompletedTask;
    }

    /// <summary>
    /// Signals the drain (synchronously, via the stop registration) and waits for the workers to
    /// finish what was accepted, bounded by <paramref name="cancellationToken"/>:
    /// the same contract <c>BackgroundService.StopAsync</c> has. Flows that wait have half of the host's budget
    /// (<see cref="InMemoryWorkerTransportOptions.HostShutdownTimeout"/>). What is left then is reported.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_execution is null)
            return;

        try
        {
            _stopping!.Cancel();
        }
        finally
        {
            var cutoff = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var registration = cancellationToken.Register(
                static state => ((TaskCompletionSource)state!).TrySetResult(), cutoff);
            using var over = new CancellationTokenSource();
            var onlyWaits = WaitUntilOnlyWaitsAreLeftAsync(over.Token);
            await Task.WhenAny(_execution, cutoff.Task, onlyWaits).ConfigureAwait(false);
            await over.CancelAsync().ConfigureAwait(false);
            if (!_execution.IsCompleted)
                GiveUpWhatIsLeft(await onlyWaits.ConfigureAwait(false) ? StopEnds.WithWaitsLeft : StopEnds.OutOfTime);
            _state?.Dispose();
        }
    }

    private void OnHostStopping()
    {
        // While the host still starts, this only says that a stop will follow. The time for it runs from when it does.
        if (_hostLifetime!.ApplicationStarted.IsCancellationRequested)
            Volatile.Write(ref _hostStopBegan, new StrongBox<long>((_timeProvider ?? TimeProvider.System).GetTimestamp()));
    }

    /// <summary>
    /// Completes with <c>true</c> once half of the host's stop is over and only durable flows that wait are left, and with
    /// <c>false</c> when <paramref name="over"/> trips. The host stops its services one after the other with one budget for
    /// all, and nothing ends such a wait but its answer: the services behind the workers would get no time.
    /// </summary>
    private async Task<bool> WaitUntilOnlyWaitsAreLeftAsync(CancellationToken over)
    {
        try
        {
            // The testing kit ends the stop of an incarnation itself.
            if (!_transport.StopIsSimulated && _transport.Options.HostShutdownTimeout is { } budget)
            {
                // Counted from the host's own stop: services that stop before the workers have used up some of it.
                var clock = _timeProvider ?? TimeProvider.System;
                var began = Volatile.Read(ref _hostStopBegan)?.Value ?? clock.GetTimestamp();
                if (budget / 2 - clock.GetElapsedTime(began) is var left && left > TimeSpan.Zero)
                    await Task.Delay(left, clock, over).ConfigureAwait(false);

                while (!_transport.OnlyWaitsAreLeft)
                    await Task.Delay(StopPollInterval, clock, over).ConfigureAwait(false);
                return true;
            }
        }
        catch (Exception)
        {
            // The stop is over, or the clock arms no timer. Then the host's own limit is left.
        }

        await Task.Delay(Timeout.InfiniteTimeSpan, over).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return false;
    }

    /// <summary>Why the workers leave something behind.</summary>
    private enum StopEnds
    {
        OutOfTime,
        WithWaitsLeft,
        BeforeTheStart
    }

    /// <summary>
    /// Nothing outlives the process here, and nobody else knows that these jobs were accepted: the flow starts
    /// among them have a ledger that says Running, and nothing that would ever run them.
    /// </summary>
    private void GiveUpWhatIsLeft(StopEnds how)
    {
        if (_transport.GiveUpUnstartedJobs() is not { } left || left is { Queued: 0, HeldBack: 0, Running: 0 } || _reported)
            return;

        _reported = true;

        for (var job = 0; job < left.Queued + left.HeldBack; job++)
            AsyncResponseDiagnostics.RecordWorkerOutcome("dropped");

        SafeLog.Try((Logger: _logger, Left: left, How: how, Budget: _transport.Options.HostShutdownTimeout), static state =>
        {
            var (left, flows) = (state.Left, NameFlows(state.Left.Flows));
            if (state.How is StopEnds.BeforeTheStart)
            {
                state.Logger.LogWarning(
                    "The application stopped before it had started, and the in-memory worker transport takes no job until then: {Dropped} job(s) that were published in that time never ran and are dropped. Durable flows among them, to be resumed explicitly after the restart (IDurableFlows.ResumeAsync): {Flows}.",
                    left.Queued + left.HeldBack, flows);
            }
            else if (state.How is StopEnds.WithWaitsLeft && left.Queued + left.HeldBack == 0)
            {
                state.Logger.LogWarning(
                    "{Running} durable flow(s) still wait in the in-memory worker transport. Half of the host's stop is over (InMemoryWorkerTransportOptions.HostShutdownTimeout is {Budget}), and the rest is for the services that stop behind the workers, so these flows end with the process. They have to be resumed explicitly after the restart (IDurableFlows.ResumeAsync): {Flows}.",
                    left.Running, state.Budget, flows);
            }
            else
            {
                state.Logger.LogWarning(
                    "The in-memory worker transport could not finish its work before the host's stop had to end (HostOptions.ShutdownTimeout): {Queued} job(s) queued and {HeldBack} follow-up job(s) held back behind the full queue never started and are dropped, and {Running} job(s) running or waiting end with the process. Durable flows among them, to be resumed explicitly after the restart (IDurableFlows.ResumeAsync): {Flows}.",
                    left.Queued, left.HeldBack, left.Running, flows);
            }
        });

        static string NameFlows(IReadOnlyList<string> flows)
            => flows.Count == 0
                ? "none"
                : string.Join(", ", flows.Take(MaxNamedFlows)) + (flows.Count > MaxNamedFlows ? $" and {flows.Count - MaxNamedFlows} more" : "");
    }

    /// <summary>Parity with <c>BackgroundService.Dispose</c>: cancel, never dispose the source — a
    /// still-draining worker may hold its token.</summary>
    public void Dispose()
    {
        _stopping?.Cancel();
        _onHostStopping.Dispose();
        _state?.Dispose();
    }

    /// <summary>
    /// Fires when the whole application has started. One that never does where jobs need not wait for that: the
    /// application wants it so, or nobody says when it has started.
    /// </summary>
    private CancellationToken ApplicationStarted
        => _states is { TakesJobsBeforeHostStarted: true }
            ? CancellationToken.None
            : _transport.StartSignal ?? _hostLifetime?.ApplicationStarted ?? CancellationToken.None;

    private static bool HasStarted(CancellationToken applicationStarted)
        => !applicationStarted.CanBeCanceled || applicationStarted.IsCancellationRequested;

    /// <summary>
    /// Waits until the workers may take their first job. A host starts its services one after the other. A job that runs
    /// before the last one has started would miss what that one prepares, and end in the middle when that start fails.
    /// </summary>
    /// <returns><c>false</c> when the workers are stopped, or their host is disposed, and the application has not started.</returns>
    private async Task<bool> WaitForTheApplicationAsync(CancellationToken applicationStarted, CancellationToken stoppingToken)
    {
        _state?.Paused();
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(applicationStarted, stoppingToken);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var registration = ends.Token.UnsafeRegister(static ended => ((TaskCompletionSource)ended!).TrySetResult(), ended);
        var begins = Task.WhenAny(ended.Task, _transport.RoomIsNeeded);
        var explained = false;
        while (!begins.IsCompleted)
        {
            try
            {
                await begins.WaitAsync(explained ? Timeout.InfiniteTimeSpan : LongStart, _transport.WorkerStartClock).ConfigureAwait(false);
            }
            catch (TimeoutException) when (_transport.OutstandingJobs == 0)
            {
                // Nobody can be waiting for a job.
            }
            catch (TimeoutException)
            {
                explained = true;
                SafeLog.Try(_logger, static logger => logger.LogWarning(
                    "No in-memory worker job is run before the application has started, and it has been starting for {Time}. If one of its hosted services waits for the result of a job in StartAsync, set {Option} to true.",
                    LongStart,
                    $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.TakeJobsBeforeHostStarted)}"));
            }
        }

        if (applicationStarted.IsCancellationRequested)
            return true;
        if (stoppingToken.IsCancellationRequested)
            return false;

        SafeLog.Try((Logger: _logger, _transport.Options), static state => state.Logger.LogWarning(
            "A job has waited {Time} for room in the in-memory worker transport while the application is still starting. The start may be waiting for whoever publishes it, so the workers begin now, before the application has started. Publish that many jobs once it has started, or raise InMemoryWorkerTransportOptions.QueueCapacity ({QueueCapacity}), or DelayedJobCapacity ({DelayedJobCapacity}) for delayed ones.",
            InMemoryWorkerTransport.RoomLimit, state.Options.QueueCapacity, state.Options.DelayedJobCapacity));
        return true;
    }

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        _transport.DrainLogger = _logger;

        // Shutdown quiesces instead of cancelling the readers: accepted jobs were promised
        // in-process execution, so the workers drain the queue — including follow-up work those
        // jobs enqueue while draining — and the writer completes only once the transport is idle.
        // The drain is bounded because the queue is bounded and each job's follow-ups are finite.
        using var stopRegistration = stoppingToken.Register(static state =>
            ((InMemoryWorkerTransport)state!).BeginShutdownDrain(), _transport);

        try
        {
            await RunJobsAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Host shutdown.
        }
    }

    private async Task RunJobsAsync(CancellationToken stoppingToken)
    {
        // Off the caller's thread before the first read. A queue that already holds jobs (published before the
        // host started, e.g. by an earlier hosted service's StartAsync) completes it synchronously, and a job's
        // synchronous prefix would run INSIDE StartAsync: the host's start would wait for a whole CPU-bound or
        // blocking handler, for ever if that waits for a service started later. Onto the thread pool, never the
        // caller's SynchronizationContext (which Task.Yield posts to): that of a UI thread runs nothing while
        // the thread blocks. The drain hook is already installed by RunAsync.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        if (!_transport.WorkersHaveStarted)
        {
            if (!await WaitForTheApplicationAsync(ApplicationStarted, stoppingToken).ConfigureAwait(false))
            {
                GiveUpWhatIsLeft(StopEnds.BeforeTheStart);
                return;
            }

            _transport.OnWorkersStarting();
        }

        _state?.Receiving();

        // Deliberately no cancellation token: the loop ends when the completed queue is empty, never by
        // abandoning accepted jobs mid-queue. With several workers more of these may begin than there are jobs,
        // because each looks for its job on a thread of its own: one that finds none ends.
        var runNext = () => RunNextJobAsync(stoppingToken);
        while (await _transport.WaitForJobAsync().ConfigureAwait(false))
            await _transport.Slots.RunAsync(runNext).ConfigureAwait(false);

        await _transport.Slots.WhenAllEndedAsync().ConfigureAwait(false);
    }

    private async Task RunNextJobAsync(CancellationToken stoppingToken)
    {
        // The place first, then the job: a flow that comes back from a wait may have been quicker.
        await DeliverySlot.TakeTurnAsync().ConfigureAwait(false);
        if (_transport.TryStartNext(out var queued))
            await RunJobAsync(queued, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>Runs a job the transport already counted as started (<see cref="InMemoryWorkerTransport.TryStartNext"/>).</summary>
    private async Task RunJobAsync(InMemoryWorkerTransport.QueuedJob queued, CancellationToken stoppingToken)
    {
        try
        {
            // Every log call on this path goes through SafeLog: a logging provider that throws
            // must not skip the bookkeeping in the finally below (a leaked outstanding count
            // keeps the drain from ever completing the writer) or escape into the worker loop.
            // Static lambdas with explicit state, here and in the redelivery loop: a capturing
            // lambda allocates its closure when the enclosing scope is entered — per job, on the
            // success path too — although the log line only runs on a drain or a failure.
            if (stoppingToken.IsCancellationRequested)
            {
                SafeLog.Try((Logger: _logger, queued.Job.Call), static state =>
                {
                    if (state.Logger.IsEnabled(LogLevel.Debug))
                        state.Logger.LogDebug("Draining in-memory worker job {Target}.{Method} during shutdown.", state.Call.ServiceInterfaceFullName, state.Call.MethodName);
                });
            }

            await ExecuteWithRedeliveryAsync(queued, stoppingToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Backstop only — the redelivery loop already contains job failures. Nothing may
            // break this loop: it is the transport's delivery guarantee for everything still
            // queued behind the current job.
            SafeLog.Try((Logger: _logger, Error: ex, queued.Job), static state => InMemoryWorkerTransport.Log(
                state.Logger, LogLevel.Error, state.Error, state.Job, "In-memory worker job {Target}.{Method} failed."));
        }
        finally
        {
            // Before OnJobFinished: the overflow entries are still counted in the outstanding total
            // that gates the drain's writer completion.
            _transport.OnJobStopped(queued);
            _transport.PumpOverflow();
            _transport.OnJobFinished();
        }
    }

    /// <summary>
    /// The transport's stand-in for broker redelivery: a failing job is retried in place with exponential backoff up to
    /// <see cref="InMemoryWorkerTransportOptions.MaxDeliveryAttempts"/> (0 = unlimited). Durable-flow wake-ups ride
    /// this queue and rely on redelivery for crash and contention recovery, so a job dropped on its first failure could
    /// strand a flow that a broker-backed transport would recover. Retries deliberately run during the shutdown drain
    /// too: accepted jobs were promised in-process execution, and the retry budget is bounded when attempts are. The
    /// backoff SLEEP is not: a stop request ends it — a bounded job then retries at once, riding the drain's capped
    /// backoff from there, while an unlimited one (<c>0</c>) is dropped (loudly) so the jobs queued behind it still
    /// drain; a simulated restart's stop drops a bounded one too
    /// (<see cref="InMemoryWorkerTransport.DropsInterruptedBackoffs"/>). A delivery the flow engine hands back at host
    /// stop (<see cref="DurableFlowInterruptedException"/>) is not a failure at all and is never retried.
    /// </summary>
    private async Task ExecuteWithRedeliveryAsync(InMemoryWorkerTransport.QueuedJob queued, CancellationToken stoppingToken)
    {
        var options = _transport.Options;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await (attempt == 1 ? RunAsync(queued) : RunAgainAsync(queued)).ConfigureAwait(false);
                return;
            }
            catch (DurableFlowInterruptedException ex)
            {
                // Handed back by contract — raised on ApplicationStopping, possibly before this
                // host's own stop has begun — and a broker would redeliver it after the restart.
                // This queue cannot: the job dies with the process. A retry would only re-run a
                // flow that throws the same interruption at once, and in the end drop it with an
                // Error and a `dropped` outcome — every parked flow, every deploy. So the job is
                // abandoned here: no retry, no failure outcome, and ONE warning naming the explicit
                // resume the lost wake-up now needs. Only this type: any other cancellation — a
                // job's own HttpClient timeout, say — is a failure like any other, even during the
                // drain, and rides the ladder below (no job can observe this host's stopping
                // token).
                SafeLog.Try((Logger: _logger, Error: ex, queued.Job, Attempt: attempt), static state => InMemoryWorkerTransport.Log(
                    state.Logger, LogLevel.Warning, state.Error, state.Job,
                    "In-memory worker job {Target}.{Method} was interrupted by host shutdown on attempt {Attempt} and is abandoned without a retry; in-memory jobs do not survive the process. A durable flow waiting on this job must be resumed explicitly after restart.",
                    state.Attempt));
                return;
            }
            catch (Exception ex)
            {
                if (options.MaxDeliveryAttempts > 0 && attempt >= options.MaxDeliveryAttempts)
                {
                    // No broker, no dead-letter queue: dropping is the terminal outcome, so it is
                    // loud — an error log plus a distinct `dropped` outcome on the worker-jobs
                    // counter (broker transports dead-letter here instead).
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job, Attempt: attempt), static state => InMemoryWorkerTransport.Log(
                        state.Logger, LogLevel.Error, state.Error, state.Job,
                        "In-memory worker job {Target}.{Method} failed after {Attempts} attempts; dropping it. A durable flow waiting on this job must be recovered or resumed explicitly.",
                        state.Attempt));
                    AsyncResponseDiagnostics.RecordWorkerOutcome("dropped");
                    return;
                }

                var delay = RetryDelay(options, attempt);
                if (stoppingToken.IsCancellationRequested && options.MaxDeliveryAttempts > 0)
                {
                    // The shutdown drain IS this token's cancellation (BeginShutdownDrain is its
                    // registration), so every drain-time failure lands here with the token already
                    // set. A sleep bound to it would throw before it begins, and
                    // MaxDeliveryAttempts would be 1 for the whole drain: one failure would drop
                    // the job with its remaining attempts unspent, stranding the durable flow
                    // behind it exactly when lease contention peaks. Accepted jobs were promised
                    // in-process execution, so the bounded ladder still runs. Its pauses are short,
                    // because the services that stop behind the workers share the host's time with it.
                    var drainDelay = delay < DrainBackoff ? delay : DrainBackoff;
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job, Attempt: attempt, Delay: drainDelay), static state => InMemoryWorkerTransport.Log(
                        state.Logger, LogLevel.Warning, state.Error, state.Job,
                        "In-memory worker job {Target}.{Method} failed on attempt {Attempt} during the shutdown drain; retrying in {Delay}.",
                        state.Attempt, state.Delay));
                    await BackOffAsync(Task.Delay(drainDelay, _timeProvider ?? TimeProvider.System), duringDrain: true).ConfigureAwait(false);
                    continue;
                }

                // Alerts go by the level. Without a limit no attempt is the last one, so each is an Error.
                var level = options.MaxDeliveryAttempts > 0 ? LogLevel.Warning : LogLevel.Error;
                SafeLog.Try((Logger: _logger, Level: level, Error: ex, queued.Job, Attempt: attempt, Delay: delay), static state => InMemoryWorkerTransport.Log(
                    state.Logger, state.Level, state.Error, state.Job,
                    "In-memory worker job {Target}.{Method} failed on attempt {Attempt}; retrying in {Delay}.",
                    state.Attempt, state.Delay));
                try
                {
                    await BackOffAsync(Task.Delay(delay, _timeProvider ?? TimeProvider.System, stoppingToken), duringDrain: false).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // Without the token this sleep would park the (single, by default) worker for
                    // up to RetryMaxDelay per attempt through the whole shutdown drain, and every
                    // job queued behind the failing one would be lost when the bounded stop
                    // returns. A simulated restart's stop models a crash and drops it like an
                    // unlimited job (DropsInterruptedBackoffs).
                    if (options.MaxDeliveryAttempts > 0 && !_transport.DropsInterruptedBackoffs)
                    {
                        // Bounded attempts keep what is left of their budget, exactly as a failure
                        // one moment later — during the drain — would: the next attempt runs now,
                        // and a failure there takes the drain's capped backoff above. Dropped here,
                        // a job the drain promised to run would lose its remaining attempts, and
                        // the durable flow behind it would be stranded, for a failure that merely
                        // happened just before the stop instead of just after it.
                        SafeLog.Try((Logger: _logger, Error: ex, queued.Job, Attempt: attempt), static state => InMemoryWorkerTransport.Log(
                            state.Logger, LogLevel.Warning, state.Error, state.Job,
                            "In-memory worker job {Target}.{Method} failed on attempt {Attempt} and host shutdown interrupted its retry backoff; retrying it now, during the shutdown drain.",
                            state.Attempt));
                        continue;
                    }

                    // Unlimited retries (or a simulated crash): nothing bounds the ladder, so the
                    // stop drops the job to let the jobs queued behind it drain.
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job, Attempt: attempt), static state => InMemoryWorkerTransport.Log(
                        state.Logger, LogLevel.Error, state.Error, state.Job,
                        "In-memory worker job {Target}.{Method} failed on attempt {Attempt} and host shutdown interrupted its retry backoff; dropping it so the jobs queued behind it can drain. A durable flow waiting on this job must be recovered or resumed explicitly.",
                        state.Attempt));
                    AsyncResponseDiagnostics.RecordWorkerOutcome("dropped");
                    return;
                }
            }
        }
    }

    /// <summary>
    /// Awaits a retry-backoff sleep, counted in <see cref="InMemoryWorkerTransport.BackingOffJobs"/>
    /// — and, for one the drain took, in <see cref="InMemoryWorkerTransport.DrainBackingOffJobs"/> —
    /// while it lasts. Takes the ALREADY-STARTED delay, so the count never runs ahead of the timer
    /// it stands for: the test harness reads a drain-counted job as one waiting on the (virtual)
    /// clock.
    /// </summary>
    private async Task BackOffAsync(Task sleep, bool duringDrain)
    {
        _transport.OnBackoffStarted(duringDrain);
        try
        {
            var slot = DeliverySlot.Current!;
            if (duringDrain && !_transport.StopIsSimulated)
            {
                // Behind the others: a job that needs a service which has stopped fails every time, and there can be many of them.
                // The healthy ones in the queue have only this stop to run in.
                slot.Leave();
                await sleep.ConfigureAwait(false);
                await slot.ReturnAsync(CancellationToken.None).ConfigureAwait(false);
                return;
            }

            // The place stays with the job, unless the attempt has ended without one (RunAgainAsync).
            await slot.PauseAsync(sleep).ConfigureAwait(false);
        }
        finally
        {
            _transport.OnBackoffEnded(duringDrain);
        }
    }

    /// <summary>
    /// Runs another attempt of a job that has started. It needs a place like the first one, and that one can have
    /// ended without: it gave up while it waited for the lease of its run, or it had lost that lease when its wait
    /// was over (see <see cref="DeliverySlot.ReturnAsync"/>).
    /// </summary>
    private async Task RunAgainAsync(InMemoryWorkerTransport.QueuedJob queued)
    {
        var slot = DeliverySlot.Current!;
        if (slot.State is DeliverySlotState.Without)
            slot.Leave(); // only then does it get one again
        await slot.ReturnAsync(CancellationToken.None).ConfigureAwait(false);
        await RunAsync(queued).ConfigureAwait(false);
    }

    private static TimeSpan RetryDelay(InMemoryWorkerTransportOptions options, int attempt)
    {
        // Exponential backoff from the base delay, saturating at the max. Computed in ticks with
        // a pre-shift comparison so neither pathological attempt counts (unlimited retries) nor a
        // pathological base delay can overflow before the saturation check.
        var exponent = Math.Min(attempt - 1, 20);
        var baseTicks = options.RetryBaseDelay.Ticks;
        var maxTicks = options.RetryMaxDelay.Ticks;
        return baseTicks > maxTicks >> exponent
            ? options.RetryMaxDelay
            : TimeSpan.FromTicks(baseTicks << exponent);
    }

    private Task RunAsync(InMemoryWorkerTransport.QueuedJob queued)
    {
        // Under the context the job was queued with, so that it inherits those ambient AsyncLocals. One whose publisher had
        // suppressed the flow has none, and runs in the workers' own.
        // The in-job marker is raised INSIDE that Run: the restore replaces ambient AsyncLocal
        // state with the enqueue-time snapshot, so a marker raised around this call would be wiped
        // before the handler ever saw it — and a publish the handler makes would take the
        // capacity-waiting path the marker exists to avoid. The job's place is set there too: a job that
        // was enqueued by another one would otherwise find the place of that one, and give it away.
        //
        // The span is detached because this context holds the enqueuer's. A job that enqueues its
        // successor would otherwise keep the span of every job before it in memory.
        var context = queued.Context;
        if (context is null || (queued.IsHandedOn && HasMoreThan(context, queued.Job.Context)))
            context = ExecutionContext.Capture()!;

        var slot = DeliverySlot.Current;
        Task task = null!;
        ExecutionContext.Run(
            context,
            _ =>
            {
                DeliverySlot.SetCurrent(slot);
                InMemoryWorkerTransport.InJobScope.MarkActive(context);
                task = queued.NeedsPropagatedContext
                    ? RestoreAndExecuteAsync(queued.Job)
                    : _executor.ExecuteAsync(queued.Job, detachParentSpan: true);
            },
            null);
        return task;
    }

    /// <summary>
    /// Whether a propagator finds something in <paramref name="context"/> that a job was published without: whoever published
    /// it had put its tenant aside. A propagator can restore a value, but not take one away, so the job must not run there.
    /// It begins a trace of its own then, like a job from a broker.
    /// </summary>
    private bool HasMoreThan(ExecutionContext context, IReadOnlyDictionary<string, string>? published)
    {
        var hasMore = false;
        ExecutionContext.Run(
            context,
            _ =>
            {
                try
                {
                    hasMore = _propagation?.Capture()?.Keys.Any(key => published?.ContainsKey(key) != true) is true;
                }
                catch
                {
                    hasMore = true; // It cannot tell. Without that context the job is right either way.
                }
            },
            null);
        return hasMore;
    }

    /// <summary>
    /// Runs a job that does not have its publisher's context, under what the propagators captured when it was published: as
    /// the ingress does for a job from a broker.
    /// </summary>
    private async Task RestoreAndExecuteAsync(WorkerJobEnvelope job)
    {
        using var restored = _propagation?.RestoreFor(job);
        await _executor.ExecuteAsync(job, detachParentSpan: true).ConfigureAwait(false);
    }
}
