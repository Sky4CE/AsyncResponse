using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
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
/// work of its own and never runs in its enqueuer's.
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
    /// entered the queue (or was dropped). Neither queue bound covered delayed jobs: every
    /// scheduled publish retained its materialized envelope and captured execution context
    /// against no limit at all, and when a burst's timers fired, each started an asynchronous
    /// channel write that pended outside the bounded queue — so a flood of scheduled jobs grew
    /// the process without either configured capacity giving a signal. Bounded by
    /// <see cref="InMemoryWorkerTransportOptions.DelayedJobCapacity"/>: an external publisher
    /// waits for a slot (honoring its cancellation token); a publish from inside a running job
    /// is rejected instead, as its immediate follow-ups are at the overflow bound — a worker
    /// waiting for a slot that only a fired timer entering the queue (through that worker) frees
    /// would be waiting on itself.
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
        AsyncResponseDiagnostics.TrackInMemoryOverflow(this);
    }

    internal ChannelReader<QueuedJob> Reader => _queue.Reader;
    internal InMemoryWorkerTransportOptions Options { get; }

    /// <summary>
    /// Follow-up jobs published from inside a running job that did not fit the bounded queue. They
    /// are already counted in <c>_outstanding</c>, so the drain cannot complete the writer while
    /// any remain; a worker that finishes a job moves them into the queue while it has room and
    /// runs the rest present at that moment itself before it reads the queue again
    /// (<see cref="TryTakeOverflow"/>). Bounded by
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
    /// Moves overflow jobs into the queue while it has room, so idle workers can share them.
    /// Called by a worker before it reports a job finished. On its own this does NOT drain the
    /// overflow — see <see cref="TryTakeOverflow"/>.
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

    /// <summary>
    /// Hands the oldest overflow job straight to the calling worker, bypassing the queue. A
    /// bounded channel gives a slot freed by a read directly to a producer already parked in
    /// <c>WriteAsync</c>, so while ANY external producer (or fired delayed job) is waiting for
    /// room, <see cref="PumpOverflow"/>'s <c>TryWrite</c> finds the queue full every single time:
    /// under sustained external load the overflow never drained at all. Follow-up work — a child
    /// flow's start, a parent's wake-up — starved behind an endless supply of NEW external work,
    /// the overflow filled, and every job that published a follow-up then failed at the bound and
    /// was eventually dropped. Follow-ups continue work the queue already admitted, so the worker
    /// that just finished a job runs them before it takes anything new; external producers stay
    /// parked meanwhile, which is the backpressure the capacity exists to apply.
    /// <para>
    /// Under the pump gate: an unguarded dequeue between a pumper's peek and its dequeue would run
    /// one job twice and drop the next. The job is counted as started under the same gate, and
    /// none is handed out once a simulated restart has closed starts (<see cref="StopStartingJobs"/>).
    /// </para>
    /// </summary>
    internal bool TryTakeOverflow(out QueuedJob queued)
    {
        lock (_overflowPumpGate)
        {
            queued = default;
            if (_startsClosed || !_overflow.TryDequeue(out queued))
                return false;

            Interlocked.Decrement(ref _overflowDepth);
            OnJobStarted();
            return true;
        }
    }

    /// <summary>
    /// Starts a job a worker just read from the queue — counted in <see cref="ExecutingJobs"/> —
    /// unless a simulated restart has closed starts (<see cref="StopStartingJobs"/>): the job is
    /// then held back, still outstanding, for <see cref="TakeUnstartedJobs"/> to carry over. Under
    /// the pump gate, so a read racing the restart's take either started before the starts closed
    /// (and the restart's quiescence check counts it) or is held back — never started behind it.
    /// </summary>
    internal bool TryStartJob(QueuedJob queued)
    {
        lock (_overflowPumpGate)
        {
            if (_startsClosed)
            {
                (_heldBack ??= []).Add(queued);
                return false;
            }

            OnJobStarted();
            return true;
        }
    }

    /// <summary>
    /// AsyncResponse.Testing only: set once a simulated restart has stopped this incarnation. From
    /// then on no worker starts another job — not one read from the queue (held back instead, see
    /// <see cref="TryStartJob"/>), not one from the overflow — until the restart's final
    /// <see cref="TakeUnstartedJobs"/> reopens starts. Without it a worker freed after the stop (a
    /// lingering execution ending, a park ended by a background reply) read a job beside the
    /// restart's take and ran it in the dying incarnation, against a provider disposed a moment
    /// later — failing on every attempt and dropped, never carried over. Under the pump gate.
    /// </summary>
    private bool _startsClosed;
    private List<QueuedJob>? _heldBack;

    /// <summary>Jobs a worker read after a simulated restart closed starts (test inspection).</summary>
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
    /// ran in the dying incarnation, inside the restart, and a crash-then-restart test could no
    /// longer assert that nothing ran before its explicit resume.
    /// </summary>
    internal bool DropsInterruptedBackoffs => _dropInterruptedBackoffs;

    private volatile bool _dropInterruptedBackoffs;

    /// <summary>AsyncResponse.Testing only: see <see cref="DropsInterruptedBackoffs"/>.</summary>
    internal void DropInterruptedBackoffs() => _dropInterruptedBackoffs = true;

    /// <summary>
    /// Admits a follow-up job to the overflow if it is under its capacity. The depth is reserved
    /// with a compare-and-swap BEFORE the enqueue, so concurrent in-job publishers (several
    /// workers) cannot overshoot the bound between a check and an add.
    /// </summary>
    private bool TryEnqueueOverflow(QueuedJob queued)
    {
        while (true)
        {
            var depth = Volatile.Read(ref _overflowDepth);
            if (depth >= Options.InJobOverflowCapacity)
                return false;

            if (Interlocked.CompareExchange(ref _overflowDepth, depth + 1, depth) == depth)
            {
                _overflow.Enqueue(queued);
                return true;
            }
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
        private static readonly object Job = new();

        // Job, the predicate the flow runs (IPredicateFlow), or null for a flow that is neither.
        private static readonly AsyncLocal<object?> _flow = new();

        public static bool IsActive => ReferenceEquals(_flow.Value, Job);

        /// <summary>The predicate the caller runs in, unless its flow is a job's.</summary>
        public static IPredicateFlow? Predicate => _flow.Value as IPredicateFlow;

        /// <summary>The marker itself, for work that goes on apart from this flow and still belongs to it.</summary>
        public static object? Marker
        {
            get => _flow.Value;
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
        public static void MarkActive()
        {
            _flow.Value = Job;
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
        /// work all the same.
        /// </summary>
        public static void StayActive() => _flow.Value = Job;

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
    /// AsyncResponse.Testing only: the operation that virtual timers created on the ambient flow
    /// are attributed to — a pending harness publish, which drives the clock to the timers it armed
    /// itself (its callbacks' retry backoffs). Always <c>null</c> in production. Kept here rather
    /// than in the testing kit because this transport is what must clear it: every job captures its
    /// enqueuer's ExecutionContext, so a job a recovery callback enqueued inside the publish — a
    /// flow run, a delayed job — inherited the attribution, and the publish drove the clock to that
    /// job's lease renewals, step timeouts or due time, firing every unrelated timer in between.
    /// Cleared when a job starts (<see cref="InJobScope.MarkActive"/>) and suspended while a delayed
    /// job's due-time timer is armed.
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
    /// Jobs a worker has taken and not yet finished — running, parked on an engine wait, or
    /// sleeping in the retry backoff; the rest of <see cref="OutstandingJobs"/> is still waiting
    /// for a worker. Test-harness quiescence probe: a job that never started runs no user code.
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

    internal void OnJobStarted() => Interlocked.Increment(ref _executing);

    internal void OnJobStopped() => Interlocked.Decrement(ref _executing);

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
    /// modeling the broker that keeps scheduled messages across a redeploy. A snapshot taken
    /// before the stop cannot do this: it misses both the drain-time publishes and any job armed
    /// between the snapshot and the drain. Read the list only after the stop has completed. Each
    /// entry keeps the <see cref="ExecutionContext"/> its publisher captured, so a retained job
    /// still runs under the ambient state it was scheduled under after the restart re-schedules
    /// it — like a job that never started (<see cref="TakeUnstartedJobs"/>), and unlike an
    /// envelope alone, which re-scheduling captured under the restart caller's context instead.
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
    /// AsyncResponse.Testing only: schedules a delayed job the previous incarnation's "broker"
    /// retained across a simulated restart. It takes a delayed slot when one is free and is
    /// scheduled WITHOUT one otherwise — never waits for one. The drain frees every slot before it
    /// retains, so a flow suspending mid-drain is retained on top of the jobs that already held
    /// them and the retained set can exceed <see cref="InMemoryWorkerTransportOptions.DelayedJobCapacity"/>;
    /// waiting for a slot here meant waiting for a timer to fire on a virtual clock that cannot
    /// move while the test is inside the restart — a hang with no guard. A broker keeps every
    /// scheduled message regardless of a consumer's in-process bound, which is what this models.
    /// The job keeps the <see cref="ExecutionContext"/> its publisher captured
    /// (<see cref="BeginRetainingDelayedJobs"/>).
    /// </summary>
    internal void ScheduleRetained(QueuedJob queued, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(queued.Job);
        if (delay <= TimeSpan.Zero || delay > MaxPublishDelay)
            throw new ArgumentOutOfRangeException(nameof(delay), delay, $"Delay must be positive and at most {MaxPublishDelay.TotalDays:0.#} days (the .NET timer ceiling).");

        ScheduleDelayed(queued, delay, holdsSlot: _delayedSlots.Wait(0));
    }

    /// <summary>
    /// AsyncResponse.Testing only: takes every job still waiting for a worker — held back by a
    /// worker after starts closed, queued, or held in the overflow — out of this transport, for a
    /// simulated restart to carry over (a stop cut short behind a park leaves them there). None of
    /// them ever started, so re-admitting them into the next incarnation cannot run anything twice;
    /// taking them OUT keeps a worker of this incarnation that frees up later (an abandoned park
    /// ending) from running them as well. Each is finished here, so the outstanding count — and the
    /// drain's writer completion — stays exact. Each keeps its enqueuer's captured
    /// <see cref="ExecutionContext"/>, so a carried-over job still sees the ambient state it was
    /// published under. Starts stay closed (<see cref="StopStartingJobs"/>) unless
    /// <paramref name="reopen"/> — the restart's final take, once the provider is gone: whatever a
    /// zombie publishes after that runs here as before and fails loudly against the disposed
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

            // SafeLog: this runs inside the host's stop cancellation, and a throwing logging
            // provider aborted the loop before the writer below was completed — the workers then
            // parked in their reads until the host's stop budget ran out.
            var logger = DrainLogger;
            SafeLog.Try(() => logger?.LogWarning(
                "Dropping delayed in-memory worker job {Target}.{Method} due at {NotBeforeUtc} at shutdown; in-memory delayed jobs do not survive the process. A durable flow waiting on this wake-up must be resumed explicitly after restart.",
                job.Envelope.Call.ServiceInterfaceFullName, job.Envelope.Call.MethodName, job.Envelope.NotBeforeUtc));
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
            var queued = new QueuedJob(job, ExecutionContext.Capture());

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
                await _queue.Writer.WriteAsync(queued, cancellationToken).ConfigureAwait(false);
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

    /// <summary>Takes follow-up work in without waiting: into the queue, into the overflow, or not at all.</summary>
    private void AdmitFollowUp(QueuedJob queued)
    {
        if (_queue.Writer.TryWrite(queued))
            return;

        // Never into the overflow once the writer has completed: the workers have left
        // their read loops and nothing would run it. A running job keeps the writer open
        // (it is outstanding), so only code that OUTLIVED its job gets here — a
        // fire-and-forget task inherits the flag with the job's execution context — and
        // it gets what any other publisher after the drain gets.
        if (!_writerCompleted && TryEnqueueOverflow(queued))
        {
            // The publisher need not be a running job, whose end would pump (see Readmit).
            PumpOverflow();
            return;
        }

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
            && !await WaitUnlessAWorkerWaitsAsync(token => _queue.Writer.WriteAsync(queued, token).AsTask(), predicate, cancellationToken).ConfigureAwait(false))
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

            ScheduleDelayed(new QueuedJob(job, ExecutionContext.Capture()), delay);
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
        // Backpressure on an external producer, exactly as the bounded queue is for its immediate
        // publishes: the wait ends when a scheduled job fires and enters the queue, a drain drops
        // the scheduled set, or the caller's token cancels. In a completion predicate it also ends
        // when a worker waits for that, as an immediate publish's does (see above).
        if (InJobScope.Predicate is not { } predicate)
        {
            await _delayedSlots.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        else if (!_delayedSlots.Wait(0)
            && !await WaitUnlessAWorkerWaitsAsync(_delayedSlots.WaitAsync, predicate, cancellationToken).ConfigureAwait(false))
        {
            throw DelayedRejection(job);
        }

        ScheduleDelayed(new QueuedJob(job, ExecutionContext.Capture()), delay);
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
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "inmemory");
        activity?.SetTag("asyncresponse.worker.delay_seconds", delay.TotalSeconds);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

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
                    // timer. A throw here failed that job: its park became a failed attempt, the
                    // drain's retry ladder replayed the flow up to MaxDeliveryAttempts times (each
                    // failing the same way, re-running whatever followed its last checkpoint) and
                    // then dropped it with an Error. The wake-up is dropped exactly as if it had
                    // been armed a moment before the drain began, and the park it belongs to
                    // commits: the flow is left sleeping, to be resumed explicitly after restart.
                    // SafeLog: this arm returns, so a logging provider that throws must not turn
                    // it back into a failure.
                    SafeLog.Try((Logger: DrainLogger, job.Call), static state => state.Logger?.LogWarning(
                        "Dropping delayed in-memory worker job {Target}.{Method} published by a job during the shutdown drain; in-memory delayed jobs do not survive the process. A durable flow waiting on this wake-up must be resumed explicitly after restart.",
                        state.Call.ServiceInterfaceFullName, state.Call.MethodName));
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
                // slot back before the publish fails. Without this every failed arming (a time
                // provider already disposed by a finished test fixture, a provider that rejects
                // the delay) burned one of DelayedJobCapacity for the life of the transport, and
                // once they were gone every delayed publish was rejected or blocked forever.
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

            // Count as outstanding INSIDE the gate, atomically with the removal: incremented
            // after the lock released, a drain snapshotting in that window saw neither the
            // timer-map entry nor the count — it neither retained nor waited for this job and
            // completed the writer underneath the write below.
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
            SafeLog.Try((Logger: DrainLogger, delayed.Envelope.Call), static state => state.Logger?.LogWarning(
                "Dropping delayed in-memory worker job {Target}.{Method}: its due time fired after the transport completed its shutdown drain.",
                state.Call.ServiceInterfaceFullName, state.Call.MethodName));
        }
        catch (Exception ex)
        {
            OnJobFinished();
            SafeLog.Try((Logger: DrainLogger, Error: ex, delayed.Envelope.Call), static state => state.Logger?.LogError(state.Error,
                "Failed to enqueue fired delayed in-memory worker job {Target}.{Method}.",
                state.Call.ServiceInterfaceFullName, state.Call.MethodName));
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
    // fails it. Handing the caller's live envelope through (the old path) let tests and single-node
    // deployments run on state no broker-backed transport can deliver. The publish serializes with
    // the transports' wire options and re-binds with the broker ingress's case-insensitive options.
    // The enqueuer's captured ExecutionContext still flows: ambient AsyncLocal state is this
    // transport's documented in-process feature, not envelope state.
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

    /// <summary>A queued job paired with the ambient execution context captured when it was enqueued.</summary>
    internal readonly record struct QueuedJob(WorkerJobEnvelope Job, ExecutionContext? Context);
}

/// <summary>Capacity and concurrency options for the process-local worker transport.</summary>
public sealed class InMemoryWorkerTransportOptions
{
    /// <summary>
    /// Maximum queued jobs before publishers asynchronously wait. Default: 1024. Delayed jobs
    /// are bounded separately by <see cref="DelayedJobCapacity"/>.
    /// </summary>
    public int QueueCapacity { get; set; } = 1024;

    /// <summary>Number of jobs that may execute concurrently. Default: 1.</summary>
    public int WorkerCount { get; set; } = 1;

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
    /// the drain, each backoff capped at <see cref="RetryBaseDelay"/>. Default: <c>5</c>.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 5;

    /// <summary>Initial delay between in-process retry attempts (doubles per attempt). Default: <c>100ms</c>.</summary>
    public TimeSpan RetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Maximum delay between in-process retry attempts. Default: <c>5s</c>.</summary>
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromSeconds(5);

    internal void Validate()
    {
        if (QueueCapacity <= 0)
            throw new InvalidOperationException($"{nameof(QueueCapacity)} must be positive.");
        if (WorkerCount <= 0)
            throw new InvalidOperationException($"{nameof(WorkerCount)} must be positive.");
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
    }
}

/// <summary>
/// Background consumer for <see cref="InMemoryWorkerTransport"/>: drains the queue and executes
/// each job via <see cref="WorkerJobExecutor"/>, under the enqueuer's captured
/// <see cref="ExecutionContext"/> so ambient context flows in-process. Failures are logged and
/// never break the loop.
/// <para>
/// Deliberately a plain <see cref="IHostedService"/>, not a <see cref="BackgroundService"/>:
/// since Microsoft.Extensions.Hosting.Abstractions 10.0.0, <c>BackgroundService.StartAsync</c>
/// queues <c>ExecuteAsync</c> to the thread pool and DISCARDS the queued work when the stopping
/// token fires before the pool runs it. The shutdown-drain hook is installed inside the
/// execution loop, so a fast start→stop under thread-pool pressure never installed it — pending
/// delayed jobs were neither dropped loudly nor retained (the test harness's simulated restart
/// lost retained wake-ups exactly this way), and accepted queued jobs sat unread forever. The
/// worker loops and the drain hook are part of this host's STARTED contract, so they come up
/// synchronously inside <see cref="StartAsync"/>, before it returns.
/// </para>
/// </summary>
internal sealed class InMemoryWorkerHost(
    InMemoryWorkerTransport _transport,
    WorkerJobExecutor _executor,
    ILogger<InMemoryWorkerHost> _logger,
    TimeProvider? _timeProvider = null) : IHostedService, IDisposable
{
    private CancellationTokenSource? _stopping;
    private Task? _execution;

    /// <summary>Starts the worker loops and installs the shutdown-drain hook, synchronously.</summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _stopping = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _execution = RunAsync(_stopping.Token);
        return _execution.IsCompleted ? _execution : Task.CompletedTask;
    }

    /// <summary>
    /// Signals the drain (synchronously, via the stop registration) and waits for the workers to
    /// finish what was accepted, bounded by <paramref name="cancellationToken"/> — the same
    /// contract <c>BackgroundService.StopAsync</c> has.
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
            await Task.WhenAny(_execution, cutoff.Task).ConfigureAwait(false);
        }
    }

    /// <summary>Parity with <c>BackgroundService.Dispose</c>: cancel, never dispose the source — a
    /// still-draining worker may hold its token.</summary>
    public void Dispose() => _stopping?.Cancel();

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
            var workers = new Task[_transport.Options.WorkerCount];
            for (var index = 0; index < workers.Length; index++)
                workers[index] = RunWorkerAsync(stoppingToken);
            await Task.WhenAll(workers).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Host shutdown.
        }
    }

    private async Task RunWorkerAsync(CancellationToken stoppingToken)
    {
        // Off the caller's thread before the first read. A queue that already holds jobs (published
        // before the host started, e.g. by an earlier hosted service's StartAsync) completes the
        // read synchronously, so without this each backlog job's synchronous prefix — a whole
        // CPU-bound or blocking handler — ran INSIDE StartAsync: host startup waited for the
        // backlog, spent its startup timeout on it, and deadlocked when a handler waited on a
        // service started later. The drain hook is already installed by RunAsync. Onto the thread
        // pool, never the caller's SynchronizationContext (which Task.Yield posts to): a host
        // started on a UI thread, or under any single-threaded context, ran no worker until that
        // thread pumped — and deadlocked if it then blocked on a job's result.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

        // Deliberately no cancellation token on the read: the loop ends when the completed queue
        // is empty, never by abandoning accepted jobs mid-queue.
        await foreach (var queued in _transport.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            // Counted as started under the pump gate — or held back for a simulated restart.
            if (!_transport.TryStartJob(queued))
                continue;

            await RunJobAsync(queued, stoppingToken).ConfigureAwait(false);

            // Follow-up work first: whatever the pump could not place in the queue is run here,
            // BEFORE the next read — the read is what hands the freed slot to a parked external
            // producer, and it would keep doing so for as long as one is waiting (see
            // TryTakeOverflow). Each follow-up is an outstanding job in its own right and is
            // finished through the same path as a queued one, pump included — so whenever the
            // queue does have room, idle workers share a large fan-out instead of this worker
            // running all of it serially.
            //
            // Bounded by the overflow present when the burst starts: a follow-up's own
            // follow-up finds the queue just as full (nothing has read it), so an unbounded burst
            // ran a whole chain — a sequential child orchestration, a job that re-enqueues
            // itself — before any job already waiting in the queue, for as long as the chain
            // kept going. What the burst adds waits for the next one, one queue read later:
            // follow-ups still beat parked producers, and queued jobs still advance.
            for (var burst = _transport.OverflowDepth; burst > 0 && _transport.TryTakeOverflow(out var followUp); burst--)
                await RunJobAsync(followUp, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>Runs a job the transport already counted as started (TryStartJob / TryTakeOverflow).</summary>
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
            SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call), static state => state.Logger.LogError(
                state.Error, "In-memory worker job {Target}.{Method} failed.", state.Call.ServiceInterfaceFullName, state.Call.MethodName));
        }
        finally
        {
            // Before OnJobFinished: this job just freed a slot, and the overflow entries are
            // still counted in the outstanding total that gates the drain's writer completion.
            _transport.OnJobStopped();
            _transport.PumpOverflow();
            _transport.OnJobFinished();
        }
    }

    /// <summary>
    /// The transport's stand-in for broker redelivery: a failing job is retried in place with
    /// exponential backoff up to <see cref="InMemoryWorkerTransportOptions.MaxDeliveryAttempts"/>
    /// (0 = unlimited) — durable-flow wake-ups ride this queue and rely on redelivery for crash
    /// and contention recovery, so dropping a job on its first failure (the old behavior) could
    /// strand a flow that a broker-backed transport would have recovered. Retries deliberately
    /// run during the shutdown drain too: accepted jobs were promised in-process execution, and
    /// the retry budget is bounded when attempts are. The backoff SLEEP is not: a stop request
    /// ends it — a bounded job then retries at once, riding the drain's capped backoff from there,
    /// while an unlimited one (<c>0</c>) is dropped (loudly) so the jobs queued behind it still
    /// drain; a simulated restart's stop drops a bounded one too
    /// (<see cref="InMemoryWorkerTransport.DropsInterruptedBackoffs"/>). A delivery the flow engine hands back at host stop
    /// (<see cref="DurableFlowInterruptedException"/>) is not a failure at all and is never retried.
    /// </summary>
    private async Task ExecuteWithRedeliveryAsync(InMemoryWorkerTransport.QueuedJob queued, CancellationToken stoppingToken)
    {
        var options = _transport.Options;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await RunAsync(queued).ConfigureAwait(false);
                return;
            }
            catch (DurableFlowInterruptedException ex)
            {
                // Handed back by contract — raised on ApplicationStopping, possibly before this
                // host's own stop has begun — and a broker would redeliver it after the restart.
                // This queue cannot: the job dies with the process. Retrying only re-ran a flow
                // that threw the same interruption at once (and then dropped it with an Error and
                // a `dropped` outcome — every parked flow, every deploy), so the job is abandoned
                // here: no retry, no failure outcome, and ONE warning naming the explicit resume
                // the lost wake-up now needs. Only this type: any other cancellation — a job's own
                // HttpClient timeout, say — is a failure like any other, even during the drain,
                // and rides the ladder below (no job can observe this host's stopping token).
                SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt), static state => state.Logger.LogWarning(state.Error,
                    "In-memory worker job {Target}.{Method} was interrupted by host shutdown on attempt {Attempt} and is abandoned without a retry; in-memory jobs do not survive the process. A durable flow waiting on this job must be resumed explicitly after restart.",
                    state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt));
                return;
            }
            catch (Exception ex)
            {
                if (options.MaxDeliveryAttempts > 0 && attempt >= options.MaxDeliveryAttempts)
                {
                    // No broker, no dead-letter queue: dropping is the terminal outcome, so it is
                    // loud — an error log plus a distinct `dropped` outcome on the worker-jobs
                    // counter (broker transports dead-letter here instead).
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt), static state => state.Logger.LogError(state.Error,
                        "In-memory worker job {Target}.{Method} failed after {Attempts} attempts; dropping it. A durable flow waiting on this job must be recovered or resumed explicitly.",
                        state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt));
                    AsyncResponseDiagnostics.RecordWorkerOutcome("dropped");
                    return;
                }

                var delay = RetryDelay(options, attempt);
                if (stoppingToken.IsCancellationRequested && options.MaxDeliveryAttempts > 0)
                {
                    // The shutdown drain IS this token's cancellation (BeginShutdownDrain is its
                    // registration), so every drain-time failure lands here with the token already
                    // set — and binding the sleep below to it made MaxDeliveryAttempts effectively
                    // 1 for the whole drain: the delay threw before it began, and one failure
                    // dropped the job with its remaining attempts unspent, stranding the durable
                    // flow behind it exactly when lease contention peaks. Accepted jobs were
                    // promised in-process execution, so the bounded ladder still runs; each backoff
                    // is capped at the base delay so a failing job cannot park the worker behind
                    // the jobs queued after it.
                    var drainDelay = delay < options.RetryBaseDelay ? delay : options.RetryBaseDelay;
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt, Delay: drainDelay), static state => state.Logger.LogWarning(state.Error,
                        "In-memory worker job {Target}.{Method} failed on attempt {Attempt} during the shutdown drain; retrying in {Delay}.",
                        state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt, state.Delay));
                    await BackOffAsync(Task.Delay(drainDelay, _timeProvider ?? TimeProvider.System), duringDrain: true).ConfigureAwait(false);
                    continue;
                }

                SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt, Delay: delay), static state => state.Logger.LogWarning(state.Error,
                    "In-memory worker job {Target}.{Method} failed on attempt {Attempt}; retrying in {Delay}.",
                    state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt, state.Delay));
                try
                {
                    await BackOffAsync(Task.Delay(delay, _timeProvider ?? TimeProvider.System, stoppingToken), duringDrain: false).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // Without the token this sleep parked the (single, by default) worker for up to
                    // RetryMaxDelay per attempt through the whole shutdown drain, and every job
                    // queued behind the failing one was lost when the bounded stop returned.
                    // A simulated restart's stop models a crash and drops it like an unlimited
                    // job (DropsInterruptedBackoffs).
                    if (options.MaxDeliveryAttempts > 0 && !_transport.DropsInterruptedBackoffs)
                    {
                        // Bounded attempts keep what is left of their budget, exactly as a failure
                        // one moment later — during the drain — would: the next attempt runs now,
                        // and a failure there takes the drain's capped backoff above. Dropping here
                        // lost the remaining attempts of a job the drain promised to run, and
                        // stranded the durable flow behind it, for a failure that merely happened
                        // just before the stop instead of just after it.
                        SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt), static state => state.Logger.LogWarning(state.Error,
                            "In-memory worker job {Target}.{Method} failed on attempt {Attempt} and host shutdown interrupted its retry backoff; retrying it now, during the shutdown drain.",
                            state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt));
                        continue;
                    }

                    // Unlimited retries (or a simulated crash): nothing bounds the ladder, so the
                    // stop drops the job to let the jobs queued behind it drain.
                    SafeLog.Try((Logger: _logger, Error: ex, queued.Job.Call, Attempt: attempt), static state => state.Logger.LogError(state.Error,
                        "In-memory worker job {Target}.{Method} failed on attempt {Attempt} and host shutdown interrupted its retry backoff; dropping it so the jobs queued behind it can drain. A durable flow waiting on this job must be recovered or resumed explicitly.",
                        state.Call.ServiceInterfaceFullName, state.Call.MethodName, state.Attempt));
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
            await sleep.ConfigureAwait(false);
        }
        finally
        {
            _transport.OnBackoffEnded(duringDrain);
        }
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
        // No captured context (flow suppressed): execute directly.
        if (queued.Context is null)
        {
            InMemoryWorkerTransport.InJobScope.MarkActive();
            return _executor.ExecuteAsync(queued.Job, detachParentSpan: true);
        }

        // Run under the enqueue-time ExecutionContext so the job inherits its ambient AsyncLocals.
        // The in-job marker is raised INSIDE that Run: the restore replaces ambient AsyncLocal
        // state with the enqueue-time snapshot, so a marker raised around this call would be wiped
        // before the handler ever saw it — and a publish the handler makes would take the
        // capacity-waiting path the marker exists to avoid.
        //
        // The span is detached because this context holds the enqueuer's. A job that enqueues its
        // successor would otherwise keep the span of every job before it in memory.
        Task? task = null;
        ExecutionContext.Run(
            queued.Context,
            _ =>
            {
                InMemoryWorkerTransport.InJobScope.MarkActive();
                task = _executor.ExecuteAsync(queued.Job, detachParentSpan: true);
            },
            null);
        return task!;
    }

}
