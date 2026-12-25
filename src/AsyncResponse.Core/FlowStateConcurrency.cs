using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Runtime.ExceptionServices;

namespace AsyncResponse;

/// <summary>Coordinates atomic flow creation, optimistic updates, and one active executor per flow id.</summary>
internal static class FlowStateConcurrency
{
    private const int MaxUpdateAttempts = 8;

    public static Task<bool> TryCreateAsync(
        IFlowStateStore store,
        string flowId,
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        EnsurePortableFlowId(flowId);

        state.Revision = 0;
        return store.TryCreateAsync(flowId, state, ttl, cancellationToken);
    }

    /// <summary>
    /// Throws <see cref="ArgumentException"/> for an id that fails <see cref="FlowIdNotPortable"/>.
    /// Called by every create, and by <c>IDurableFlows.StartAsync</c> BEFORE it publishes the start
    /// job — the publish is the start's commit point, so a job for an id no store would accept must
    /// never leave the process.
    /// </summary>
    internal static void EnsurePortableFlowId(string flowId)
    {
        if (FlowIdNotPortable(flowId) is { } rejection)
            throw new ArgumentException(rejection, nameof(flowId));
    }

    /// <summary>
    /// Whether an existing ledger describes the same start as the requested one: same flow type,
    /// same input type (both by type identity — <see cref="TypeNameIdentity"/> — so the assembly
    /// versions inside a generic name do not count), and semantically identical input. The one idempotency test
    /// for flow ids, shared by the starter (which reports a mismatch to its caller as
    /// <see cref="DurableFlowIdConflictException"/>) and the executor's start target (which drops
    /// the job on a mismatch) so the two can never disagree about what "the same run" means.
    /// <para>
    /// Input is compared by VALUE (<paramref name="inputEquivalent"/>:
    /// <see cref="FlowStateJson.InputEquivalent{TInput}"/> on the starter; on the executor the
    /// registration's round trip, or for a flow executed by reflection the same round trip through
    /// the input type resolved from the ledger once it passed the flow-contract check), as child
    /// starts are. Inputs are written with their nulls and defaults, so their JSON changes shape as
    /// soon as the input type gains a member. Compared by shape, an idempotent re-start (the
    /// scheduler's startup re-drive of a never-executed occurrence, a caller's retry across a deploy)
    /// would then be reported as a conflict, and the published start job dropped with the run stuck
    /// behind it. The JSON shape decides only when no delegate is passed, or the executor's
    /// reflection path cannot resolve the input type or it fails that check.
    /// </para>
    /// </summary>
    internal static bool IsSameStart(
        FlowState existing,
        string? flowTypeName,
        string? inputTypeName,
        string? inputJson,
        Func<string?, string, bool>? inputEquivalent = null)
        => TypeNameIdentity.Same(existing.FlowTypeName, flowTypeName)
            && TypeNameIdentity.Same(existing.InputTypeName, inputTypeName)
            && (inputEquivalent ?? FlowStateJson.JsonEquivalent)(existing.InputJson, inputJson ?? string.Empty);

    /// <summary>
    /// Enforces the portable flow-id contract on every final id at creation — the single door all
    /// creates walk through. The limits are independent, because the stores disagree about what an
    /// id may be, and an id that works on one store and fails on another is not portable:
    /// <list type="bullet">
    /// <item>length in UTF-16 code units, for the 400-unit <c>flow_id</c> columns (SQL Server,
    /// MySQL, Oracle, EF Core);</item>
    /// <item>length in UTF-8 <em>bytes</em>, for Cosmos DB, whose 1023-byte id limit a 400-unit id
    /// exceeds once the characters are non-ASCII (up to three bytes per unit, four for a
    /// surrogate pair);</item>
    /// <item>the characters themselves — Cosmos rejects <c>/</c>, <c>\</c>, <c>?</c> and <c>#</c>
    /// in an id, and control characters break every store's diagnostics, as do line separators and
    /// controls of the writing direction (<see cref="PortableText.IndexOfControlCharacter"/>);</item>
    /// <item>no surrounding spaces — SQL Server pads the shorter operand of an equality
    /// comparison (binary collations included) and MySQL's <c>utf8mb4_bin</c> is PAD SPACE, so
    /// <c>flow</c> and <c>flow&#160;</c> are ONE key to those databases while the engine treats
    /// them as two runs.</item>
    /// </list>
    /// Case is deliberately NOT folded here: ids are compared ordinally throughout, and the
    /// relational stores pin a binary collation on the column so the database agrees.
    /// Returns the rejection message, or <c>null</c> when the id is portable.
    /// </summary>
    internal static string? FlowIdNotPortable(string flowId)
    {
        // Length-guarded before the [0]/[^1] probe below: this is the single door every create
        // walks through and its contract is to RETURN a rejection, so an empty id must not throw
        // IndexOutOfRangeException out of the very method whose job is to explain bad ids.
        if (flowId.Length == 0)
            return "Flow id is empty. A run needs an id to be addressable by its wake-ups, child flows, and recovery callbacks.";

        if (flowId.Length > DurableFlowOptions.MaxFlowIdLength)
        {
            return $"Flow id '{Excerpt(flowId)}' is {flowId.Length} UTF-16 code units; the portable maximum is " +
                $"{DurableFlowOptions.MaxFlowIdLength} ({nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.MaxFlowIdLength)} — the flow_id " +
                "column length in the SQL Server, MySQL, Oracle, and EF Core stores). " + BudgetGuidance;
        }

        // Checked BEFORE the byte count, which would otherwise be measured against the U+FFFD an
        // encoder substitutes rather than against the id the caller passed.
        if (PortableText.IndexOfIllFormedUtf16(flowId) is var illFormed and >= 0)
            return PortableText.IllFormedUtf16Rejection("Flow id", Excerpt(flowId), flowId[illFormed], illFormed);

        var utf8Bytes = System.Text.Encoding.UTF8.GetByteCount(flowId);
        if (utf8Bytes > DurableFlowOptions.MaxFlowIdBytes)
        {
            return $"Flow id '{Excerpt(flowId)}' is {utf8Bytes} UTF-8 bytes; the portable maximum is " +
                $"{DurableFlowOptions.MaxFlowIdBytes} ({nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.MaxFlowIdBytes)} — the Cosmos DB " +
                "id limit). A non-ASCII character costs up to three bytes (four for a surrogate pair), so a count of characters " +
                "does not bound the byte length. " + BudgetGuidance;
        }

        if (flowId[0] == ' ' || flowId[^1] == ' ')
        {
            return $"Flow id '{Excerpt(flowId)}' begins or ends with a space. SQL Server pads the shorter operand of an equality " +
                "comparison — binary collations included — and MySQL's utf8mb4_bin is PAD SPACE, so an id with trailing spaces is " +
                "the SAME key as one without to those stores, while the engine compares them ordinally and treats them as two " +
                "different flows. Trim the id.";
        }

        if (flowId.AsSpan().IndexOfAny("/\\?#") is var reserved and >= 0)
        {
            return $"Flow id '{Excerpt(flowId)}' contains the character '{flowId[reserved]}', which is not portable: Cosmos DB rejects " +
                "'/', '\\', '?' and '#' in an id. Use a separator the stores agree on, such as ':' or '-'.";
        }

        if (PortableText.IndexOfControlCharacter(flowId) is var control and >= 0)
            return PortableText.ControlCharacterRejection("Flow id", Excerpt(flowId), flowId[control], control);

        return null;
    }

    private const string BudgetGuidance =
        "Budget root ids for growth: child flows append \":{stepName}\" to the parent id, and scheduled flows wrap the schedule " +
        "name as \"sched:{name}:{timestamp}\".";

    // Escaped, not merely truncated: the ids quoted here are rejected because they are malformed,
    // and a start job's id is written by whoever can publish to the worker stream. Quoted raw, a
    // CR/LF inside it would write a log line of its own.
    private static string Excerpt(string flowId) => DiagnosticText.EscapedExcerpt(flowId);

    public static async Task<FlowExecutionLease?> TryAcquireExecutionLeaseAsync(
        IFlowStateStore store,
        string flowId,
        DurableFlowOptions options,
        ILogger logger,
        TimeProvider? timeProvider = null,
        CancellationToken cancellationToken = default,
        string? jobTag = null,
        IServiceScopeFactory? renewalScopes = null,
        FlowLeaseReleases? releases = null)
    {
        ValidateOptions(options);

        var clock = timeProvider ?? TimeProvider.System;

        // The job driving this execution is recorded IN the lease id, so it lands atomically with
        // the acquire on every store and comes back through ObserveLeaseAsync: a later delivery of
        // that same job can then tell it is contending with its own first delivery (see
        // FlowLeaseContention). Without a job identity this is the plain 32-character id.
        var leaseId = FlowLeaseContention.NewLeaseId(jobTag);

        // Stamp the deadline BEFORE the call, not after it returns. The store starts the lease when
        // it executes the command; every millisecond after that — network latency, a delayed
        // continuation, a GC pause between the response arriving and this line running — is lease
        // time already spent. Anchored afterwards, that time would count as still owned: a worker
        // could believe it holds a 60 s lease 20 s past the point where another replica may take it.
        // Anchored first, the client's deadline can only be EARLIER than the server's, the safe side.
        var acquiredAt = LeaseTermStart.Now(clock);

        if (!await store.TryAcquireLeaseAsync(
                flowId,
                leaseId,
                options.ExecutionLeaseDuration,
                cancellationToken).ConfigureAwait(false))
            return null;

        // A delivery that had to wait for its store has asked more than once, and the lease counts from the last time.
        var delivery = store as PatientFlowStateStore;

        // The constructor is throw-free after the option bounds above: it only assigns fields,
        // records the pre-call anchor, and starts the renewal loop (whose first Task.Delay faults
        // the loop task, never the constructor). Were that ever to change, lease expiry is the
        // backstop for the persisted row.
        return new FlowExecutionLease(
            delivery?.Inner ?? store,
            flowId,
            leaseId,
            options,
            logger,
            clock,
            delivery?.LeaseAskedAt ?? acquiredAt,
            renewalScopes,
            releases,
            delivery?.Slot,
            delivery?.HostStopping ?? CancellationToken.None);
    }

    /// <summary>
    /// Reads the ledger, applies <paramref name="mutate"/> to it and writes it back without a lease, again if
    /// another write came in between.
    /// </summary>
    /// <param name="store">The flow state store.</param>
    /// <param name="flowId">The run.</param>
    /// <param name="ttl">How long the store keeps the ledger, raised to its retention floor.</param>
    /// <param name="timeProvider">The clock; the system's by default.</param>
    /// <param name="mutate">Changes the ledger; <c>false</c> writes nothing.</param>
    /// <param name="cancellationToken">Cancels the calls to the store.</param>
    /// <param name="makeRoom">What the ledger can do without if the store refuses it for its size (see <see cref="WriteAsync"/>).</param>
    /// <returns><c>false</c> when there is no ledger.</returns>
    public static async Task<bool> MutateAsync(
        IFlowStateStore store,
        string flowId,
        TimeSpan ttl,
        TimeProvider? timeProvider,
        Func<FlowState, bool> mutate,
        CancellationToken cancellationToken = default,
        Func<FlowState, bool>? makeRoom = null)
    {
        for (var attempt = 0; attempt < MaxUpdateAttempts; attempt++)
        {
            var state = await store.LoadAsync(flowId, cancellationToken).ConfigureAwait(false);
            if (state is null)
                return false;

            if (!mutate(state))
                return true;

            var expectedRevision = state.Revision;
            state.Revision = checked(expectedRevision + 1);
            var nowUtc = (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime;
            state.UpdatedAtUtc = nowUtc;
            if (await WriteAsync(
                    store,
                    flowId,
                    state,
                    expectedRevision,
                    // A lease-bypassing write (recovery, failure signal, operator) never shrinks a
                    // live run's ledger under a park it knows nothing about.
                    FlowStateRetention.EffectiveTtl(state, ttl, nowUtc),
                    leaseId: null,
                    makeRoom,
                    cancellationToken).ConfigureAwait(false))
                return true;
        }

        throw new InvalidOperationException(
            $"Durable flow '{flowId}' changed repeatedly while applying a recovery update; retry the operation.");
    }

    /// <summary>
    /// One conditional write. A ledger that the store refuses for its size is offered again for as long as
    /// <paramref name="makeRoom"/> takes something out of it. The store refuses it before it sends anything, so nothing
    /// is in doubt between two attempts, and a lease that fences them is as good as before.
    /// </summary>
    internal static Task<bool> WriteAsync(
        IFlowStateStore store,
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId,
        Func<FlowState, bool>? makeRoom,
        CancellationToken cancellationToken)
        => makeRoom is null
            ? store.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken)
            : WriteWhatFitsAsync(store, flowId, state, expectedRevision, ttl, leaseId, makeRoom, cancellationToken);

    private static async Task<bool> WriteWhatFitsAsync(
        IFlowStateStore store,
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId,
        Func<FlowState, bool> makeRoom,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            try
            {
                return await store.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken).ConfigureAwait(false);
            }
            catch (FlowStateTooLargeException)
            {
                if (!makeRoom(state))
                    throw;
            }
        }
    }

    /// <summary>
    /// Takes out of a ledger what a run can do without: its message first, by halves, then the steps that were
    /// entered and have stored nothing, which read like steps never entered, and last the number of its attempts without
    /// progress, whose absence only puts the limit on them off. For the engine's own writes: the count of an
    /// attempt, a recovered response, the end of the run. They add a few bytes, or the text of a failure, to a ledger that
    /// may have no room for them, and refused for that, they would be refused at every delivery. The log has the whole text.
    /// </summary>
    /// <returns><c>false</c> when nothing of the kind is left.</returns>
    internal static bool MakeRoom(FlowState state)
    {
        if (state.LastMessage is { } message)
        {
            state.LastMessage = FlowLedgerText.Halve(message);
            return true;
        }

        if (state.Steps is { } steps && steps.Values.Any(HoldsNothing))
        {
            // Replaced, not changed in place: it is read without the ledger gate as well.
            state.Steps = steps.Where(static step => !HoldsNothing(step.Value)).ToDictionary(StringComparer.Ordinal);
            return true;
        }

        if (state.AttemptsWithoutProgress is null)
            return false;

        state.AttemptsWithoutProgress = null;
        return true;

        static bool HoldsNothing(FlowStepState step) => step is
        {
            Completed: false,
            Faulted: false,
            ResultJson: null,
            Message: null,
            PendingCorrelationId: null,
            ChildFlowId: null,
            WakeAtUtc: null
        };
    }

    internal static void ValidateOptions(DurableFlowOptions options)
    {
        // Upper bounds close the "passes validation, throws mid-operation" gap — but only on the
        // knobs that actually reach the failing sink. StateExpiry and ExecutionLeaseDuration become
        // "now + value" stamps (store TTLs and lease deadlines) and never arm a timer themselves,
        // so they get the persistence bound; DefaultStepTimeout and ExecutionLeaseRenewInterval arm
        // BCL timers, so they get the timer ceiling; ProgressPersistenceInterval is only ever
        // compared against elapsed time (DurableFlowContext.ReportProgressAsync), so any
        // non-negative value is representable — a 60-day lease or progress throttle is a valid
        // configuration and must not fail startup.
        AsyncResponseChannelOptions.EnsurePersistedTtl(options.StateExpiry, nameof(DurableFlowOptions), nameof(options.StateExpiry));
        if (options.DefaultStepTimeout is { } defaultStepTimeout)
            AsyncResponseChannelOptions.EnsureTimerBacked(defaultStepTimeout, nameof(DurableFlowOptions), nameof(options.DefaultStepTimeout));
        AsyncResponseChannelOptions.EnsurePersistedTtl(options.ExecutionLeaseDuration, nameof(DurableFlowOptions), nameof(options.ExecutionLeaseDuration));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.ExecutionLeaseRenewInterval, nameof(DurableFlowOptions), nameof(options.ExecutionLeaseRenewInterval));
        if (options.LedgerSizeWarningBytes is { } ledgerWarning && ledgerWarning <= 0)
        {
            throw new InvalidOperationException(
                $"{nameof(DurableFlowOptions)}.{nameof(options.LedgerSizeWarningBytes)} must be positive, or null to disable the warning (got {ledgerWarning}).");
        }
        if (options.MaxRetainedSteps is <= 0)
            throw new InvalidOperationException($"{nameof(DurableFlowOptions)}.{nameof(options.MaxRetainedSteps)} must be positive, or null to disable the budget.");
        if (options.ExecutionLeaseRenewInterval >= options.ExecutionLeaseDuration)
        {
            throw new InvalidOperationException(
                $"{nameof(DurableFlowOptions)}.{nameof(options.ExecutionLeaseRenewInterval)} must be shorter than " +
                $"{nameof(DurableFlowOptions.ExecutionLeaseDuration)}.");
        }
        // Compared against elapsed time only (the contention poll arms pollDelay-sized timers), so
        // any positive value is representable; zero or less would cap the store-driven wait below
        // "no wait at all", which is a misconfiguration rather than a way to disable the feature.
        if (options.MaxLeaseContentionWait <= TimeSpan.Zero)
            throw new InvalidOperationException($"{nameof(DurableFlowOptions)}.{nameof(options.MaxLeaseContentionWait)} must be positive (got {options.MaxLeaseContentionWait}).");
        if (options.ProgressPersistenceInterval < TimeSpan.Zero)
            throw new InvalidOperationException($"{nameof(DurableFlowOptions)}.{nameof(options.ProgressPersistenceInterval)} cannot be negative.");
        // Timer remainders at or under the threshold arm an in-process Task.Delay, so the knob is
        // timer-backed; zero legitimately means "always suspend".
        AsyncResponseChannelOptions.EnsureTimerBackedAllowZero(options.TimerInProcessThreshold, nameof(DurableFlowOptions), nameof(options.TimerInProcessThreshold));
        // Here with the rest, not only in the lazily built starter, which a worker-only host never
        // resolves. A zero (easily read as "always hand over", like TimerInProcessThreshold's zero)
        // would turn every in-process timer into a hot publish/acquire/save loop.
        options.ValidateInProcessPark();
    }
}

/// <summary>One distributed durable-flow execution lease.</summary>
internal sealed class FlowExecutionLease : IAsyncDisposable
{
    private readonly IFlowStateStore _store;
    private readonly string _flowId;
    private readonly string _leaseId;
    private readonly DurableFlowOptions _options;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    // Where each renewal gets a store of its own from; null when _store may be called at any time.
    private readonly IServiceScopeFactory? _renewalScopes;
    private readonly FlowLeaseReleases? _releases;
    private readonly CancellationTokenSource _stop = new();
    private readonly CancellationTokenSource _lost = new();
    private readonly Task _deadline;
    // Renewal alone can be paused (a park about to publish its wake-up) and restarted (that
    // publish failed), so its loop and stop signal are replaceable; _stop still ends both loops.
    private CancellationTokenSource _renewalStop;
    private Task _renewal;
    // When the current lease term was anchored — the acquire, then each successful renewal — on both
    // clocks, in one immutable object: a renewal exchanges the pair as a single reference (see
    // StartTerm), so the execution path never pairs one term's timestamp with another's wall clock.
    // The term is over once ExecutionLeaseDuration has passed on EITHER clock (see Remaining), because
    // each is blind to something the store's own clock is not. A backward wall-clock step (an NTP
    // correction) during a renewal outage holds a wall-clock deadline open by the size of the step. A
    // suspended host (system sleep, hibernation, a VM paused, or restored from a snapshot) resumes
    // with a monotonic clock that did not count the pause, while its wall clock has stepped forward
    // over it. Judged by either clock alone, step bodies would go on starting beside the replica that
    // has taken the run over.
    private LeaseTermStart _term;
    // When each renewal was sent that the store has not answered: under way, given up on, or ended in an error. The
    // store may yet carry out each of them, and change the lease with it. See MayARenewalStillLand.
    private readonly List<long> _unansweredRenewals = [];
    private int _disposed;
    // How many waits of the run are under way (see BeginWait). A term that ends meanwhile leaves the lease in doubt.
    private int _waits;
    // Whether the store has said that the lease had run out, and the ledger has not been compared since: somebody else may
    // have had the run in between. Written by the renewal loop only.
    private volatile bool _hadRunOut;
    // The ledger as this execution knows it, for that comparison; null until it has been read.
    private volatile FlowState? _ledger;
    // Completed, and replaced, whenever a doubt has ended (see SettledAsync).
    private TaskCompletionSource _settled = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // The place of the delivery, which a run gives away while it waits for its store.
    private readonly DeliverySlot? _slot;
    private readonly CancellationToken _hostStopping;
    // Whether the host has stopped before a doubt was settled.
    private volatile bool _stoppedInDoubt;
    // 1 once the lease has been released — by a committed park, or by disposal. See EndForParkAsync.
    private int _ended;
    private Task<bool>? _end;
    // Whether the store has confirmed that release.
    private bool _released;

    // Every write of this execution's ledger, and every read whose answer is adopted into the
    // in-memory one, holds this gate. Flow code can write from more than one place at once — a
    // progress report from an `until` predicate while the step re-extends its ledger, reports from
    // parallel work inside one step body — and those writes share one FlowState. If two overlapped,
    // the second would move its revision while a store still holds the first one's serialized JSON:
    // the stored revision and the one inside the JSON would disagree, and the ledger could never be
    // loaded again.
    // Never disposed: a write can still hold it, or wait for it, when the execution ends (and there is
    // nothing to free, since nobody asks it for a wait handle).
    private readonly SemaphoreSlim _ledgerGate = new(1, 1);

    // Captured at construction like LostToken, and for the same reason. Cancelled once the lease has
    // been released, so a write waiting at the gate then is told rather than left behind.
    private readonly CancellationToken _endedToken;

    // A checkpoint its caller cancelled mid-write, or that got no answer from a store that is away, whose
    // outcome is unknown until ResolveUncertainSaveAsync reads the ledger back. Written under the ledger gate only.
    private UncertainSave? _uncertainSave;

    /// <summary>
    /// What such a checkpoint would have left in the store had it committed: the
    /// revision it expected (it wrote the next one) and the fields that tell this execution's
    /// write from another writer's at the same revision.
    /// </summary>
    private sealed record UncertainSave(long ExpectedRevision, DateTime UpdatedAtUtc, FlowRunStatus Status, string? LastMessage);

    /// <summary>
    /// Longest single wait the deadline watcher arms. ExecutionLeaseDuration is validated as a
    /// PERSISTENCE bound, not a timer bound (see <see cref="FlowStateConcurrency.ValidateOptions"/>) —
    /// a 60-day lease is a legal configuration — so the watcher sleeps in chunks and re-reads the
    /// deadline rather than handing an out-of-range delay to a BCL timer.
    /// </summary>
    private static readonly TimeSpan MaxDeadlineChunk = TimeSpan.FromDays(1);

    /// <summary>
    /// Budget for joining the renewal and deadline loops: when a park pauses the renewal, which lets one
    /// that is under way finish, and at the end of the execution, which gives up on it and has nothing to
    /// wait for but a store that blocks the thread it is called on. Past the budget the loops are
    /// abandoned, and the server-side lease expires on its own.
    /// </summary>
    internal static readonly TimeSpan DisposeJoinLimit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Budget for the final lease release on disposal. The release is one conditional write, so
    /// ten seconds is generous; past it the call is abandoned (cancelled, its outcome observed)
    /// and the server-side lease expires on its own — the same recovery the abandoned renewal
    /// loops rely on. Separate from <see cref="DisposeJoinLimit"/> because the two hang for
    /// different reasons: the loops are joined first and are usually idle, while the release is
    /// a fresh store call that a wedged connection can hold indefinitely even after a clean join.
    /// </summary>
    private static readonly TimeSpan ReleaseLimit = TimeSpan.FromSeconds(10);

    /// <param name="store">The flow state store the lease was acquired through.</param>
    /// <param name="flowId">The flow the lease protects.</param>
    /// <param name="leaseId">The identity of this lease within the flow's row.</param>
    /// <param name="options">Validated durable-flow options.</param>
    /// <param name="logger">Sink for renewal and deadline watcher events.</param>
    /// <param name="timeProvider">Clock used for deadline computation; <see cref="TimeProvider.System"/> when omitted.</param>
    /// <param name="acquiredAt">
    /// Both clocks as read BEFORE the acquire call went out — the conservative start of the lease this
    /// instance was handed. Omitted only by callers that construct a lease without an acquire round
    /// trip (tests), where "now" is exact.
    /// </param>
    /// <param name="renewalScopes">
    /// Given for a store that is not a singleton: each renewal then resolves one from a scope of its own.
    /// The renewal runs on a timer, beside the flow's code, and a scoped store may share its <c>DbContext</c>
    /// or connection with that code. Used at the same time, a context refuses the second caller: the lease would
    /// run out under a step that is only busy, and the step would run again.
    /// </param>
    /// <param name="releases">Told once the lease has been given back.</param>
    /// <param name="slot">The place of the delivery, where one counts.</param>
    /// <param name="hostStopping">Tripped when the host begins to stop: from then on nothing waits for the store any more.</param>
    public FlowExecutionLease(
        IFlowStateStore store,
        string flowId,
        string leaseId,
        DurableFlowOptions options,
        ILogger logger,
        TimeProvider? timeProvider = null,
        LeaseTermStart? acquiredAt = null,
        IServiceScopeFactory? renewalScopes = null,
        FlowLeaseReleases? releases = null,
        DeliverySlot? slot = null,
        CancellationToken hostStopping = default)
    {
        _store = store;
        _renewalScopes = renewalScopes;
        _releases = releases;
        _slot = slot;
        _hostStopping = hostStopping;
        _flowId = flowId;
        _leaseId = leaseId;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        LostToken = _lost.Token;
        _endedToken = _stop.Token;
        _term = acquiredAt ?? LeaseTermStart.Now(_timeProvider);
        _renewalStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);

        // The term has been running since before the store was asked. A store that took its time over the answer has used up some
        // of what is left for the first renewal.
        var firstRenewal = options.ExecutionLeaseRenewInterval - _term.Elapsed(_timeProvider);
        _renewal = RenewLoopAsync(_renewalStop.Token, firstRenewal > TimeSpan.Zero ? firstRenewal : TimeSpan.Zero);
        _deadline = DeadlineLoopAsync();
    }

    /// <summary>
    /// What is left of the current lease term, by whichever clock has seen more of it pass (see
    /// <see cref="_term"/>): zero or less once <c>ExecutionLeaseDuration</c> is over. Erring towards
    /// "over" is the safe side: a forward wall-clock step longer than what is left costs one retried
    /// delivery, a missed suspension runs a step body beside the new holder's.
    /// </summary>
    private TimeSpan Remaining()
        => _options.ExecutionLeaseDuration - Volatile.Read(ref _term).Elapsed(_timeProvider);

    /// <summary>
    /// Cancelled once this lease is lost. Captured at construction, so it stays readable after the
    /// lease is disposed: a write can still be waiting at the ledger gate then.
    /// </summary>
    public CancellationToken LostToken { get; }

    /// <summary>
    /// Whether this lease can still fence a write. Callers holding a claimed, unrecorded result
    /// use it to choose the lease-less persistence path BEFORE surfacing the takeover signal.
    /// Not while it is only in doubt (<see cref="IsInDoubt"/>).
    /// </summary>
    public bool IsLost => _lost.IsCancellationRequested
        || Volatile.Read(ref _ended) != 0
        || (HasRunOut && Volatile.Read(ref _waits) == 0);

    /// <summary>
    /// Whether nobody can say at the moment whose the run is: the lease has run out while the run only waited. So the wait goes
    /// on, and the renewal loop asks the store until it has an answer. Before that no flow code may go on, and nothing is
    /// written: see <see cref="SettledAsync"/>.
    /// <para>
    /// Mostly the store is away for everybody then, and nobody else could take the run over. But it may be this process alone
    /// that cannot get to it, and the wake-up in its hands is what another one would need. So this lasts for
    /// <see cref="DurableFlowOptions.MaxLeaseContentionWait"/> at most, and only as long as the store's failures are those of an
    /// outage (<see cref="FlowStoreOutages"/>): a login that it refuses would be refused in an hour, too. The lease is lost then.
    /// </para>
    /// </summary>
    internal bool IsInDoubt => Volatile.Read(ref _waits) > 0
        && HasRunOut
        && !_lost.IsCancellationRequested
        && Volatile.Read(ref _ended) == 0;

    /// <summary>By this host's clocks, or by the store's own word.</summary>
    private bool HasRunOut => _hadRunOut || Remaining() <= TimeSpan.Zero;

    /// <summary>
    /// One wait of the run, for an answer, a timer, its turn or its store, from <see cref="Begin"/> until it is disposed. The
    /// run has no code at work meanwhile, so a lease that runs out is only in doubt (<see cref="IsInDoubt"/>).
    /// </summary>
    internal sealed class Wait(FlowExecutionLease lease) : IDisposable
    {
        private bool _isUnderWay;

        public void Begin()
        {
            _isUnderWay = true;
            Interlocked.Increment(ref lease._waits);
        }

        public void Dispose()
        {
            if (!_isUnderWay)
                return;

            _isUnderWay = false;
            if (Interlocked.Decrement(ref lease._waits) == 0 && lease.HasRunOut && Volatile.Read(ref lease._ended) == 0)
                lease.MarkLost();
        }
    }

    internal Wait BeginWait()
    {
        var wait = new Wait(this);
        wait.Begin();
        return wait;
    }

    /// <summary>
    /// Completes once it is known whether the run is still this execution's: at once, unless the lease is in doubt
    /// (<see cref="IsInDoubt"/>). The run waits without a place for that. When the host stops first, the lease is lost.
    /// </summary>
    /// <param name="cancellationToken">Ends the wait and leaves the lease in doubt.</param>
    internal Task SettledAsync(CancellationToken cancellationToken = default)
        => IsInDoubt ? WaitForTheStoreAsync(cancellationToken) : Task.CompletedTask;

    private async Task WaitForTheStoreAsync(CancellationToken cancellationToken)
    {
        _slot?.Leave();
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _hostStopping);
        while (true)
        {
            // Read ahead of the question, so an answer that comes in between is not missed.
            var settled = Volatile.Read(ref _settled).Task;
            if (!IsInDoubt)
                return;

            if (ends.IsCancellationRequested)
                break;

            await settled.WaitAsync(ends.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        cancellationToken.ThrowIfCancellationRequested();
        _stoppedInDoubt = true;
        MarkLost();
    }

    /// <summary>A doubt has ended, one way or the other.</summary>
    private void TellThatItIsSettled()
        => Interlocked.Exchange(ref _settled, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();

    /// <summary>
    /// The ledger that the run's checkpoints are made from: whether somebody else has had the run is told by its revision,
    /// once the lease has run out.
    /// </summary>
    internal void Follow(FlowState state) => _ledger = state;

    /// <summary>
    /// Throws when the lease is lost. <paramref name="cause"/> (e.g. the exception that made the
    /// caller check) is attached as the inner exception so the real failure is not discarded.
    /// <para>
    /// A passed deadline counts as lost even before any renewal fails: the renewal loop only
    /// observes loss on a store round-trip, so a pause (GC, a suspended host or VM, a debugger)
    /// longer than the lease lets another worker take over while this side has seen nothing —
    /// its next step body would then run concurrently with the new holder's. Checkpoints are
    /// lease-fenced; side effects are fenced only by this guard, so it is conservative near the
    /// boundary by design: retrying from the checkpoint is always safe, a concurrent step is not.
    /// </para>
    /// <para>
    /// A lease in doubt passes: whoever goes on after this waits for the store first (<see cref="SettledAsync"/>). When the
    /// host has stopped before the store had an answer, nothing has failed, and the delivery is handed back.
    /// </para>
    /// </summary>
    public void ThrowIfLost(Exception? cause = null)
    {
        // Released on purpose (see EndForParkAsync), not lost: nothing is fenced by it any more,
        // and the run's successor may already hold a lease of its own.
        if (Volatile.Read(ref _ended) != 0)
            throw new DurableFlowLeaseLostException(_flowId, $"Durable flow '{_flowId}' has released its execution lease (the run parked, or the execution ended); this execution checkpoints nothing more.", cause);

        if (!_lost.IsCancellationRequested && (!HasRunOut || Volatile.Read(ref _waits) > 0))
            return;

        MarkLost();
        if (_stoppedInDoubt)
        {
            var interrupted = new DurableFlowInterruptedException(
                $"Host is stopping, and the flow store, which is away, has not said whether durable flow '{_flowId}' is still this worker's; its delivery is handed back for redelivery.", cause);
            Interruption = ExceptionDispatchInfo.Capture(interrupted);
            throw interrupted;
        }

        throw new DurableFlowLeaseLostException(_flowId, $"Durable flow '{_flowId}' lost its execution lease; the worker will retry from the last checkpoint.", cause);
    }

    /// <summary>What <see cref="ThrowIfLost"/> has handed the delivery back with, whatever flow code has made of it; or <c>null</c>.</summary>
    internal ExceptionDispatchInfo? Interruption { get; private set; }

    /// <summary>
    /// Has the store confirm, by renewing it now, that this lease is still the one it holds, and throws
    /// when it is not. For an execution that goes on from a step without a checkpoint of its own: that
    /// checkpoint is what otherwise proves, ahead of the next side effect, that no other worker has
    /// taken the run over since the last renewal.
    /// </summary>
    internal async Task ConfirmAsync()
    {
        ThrowIfLost();

        // Anchored before the call, like every renewal.
        var renewedAt = LeaseTermStart.Now(_timeProvider);
        if (!await SendRenewalAsync(_store, LostToken).ConfigureAwait(false))
        {
            MarkLost();
            ThrowIfLost();
        }

        StartTerm(renewedAt);
    }

    /// <summary>
    /// Counts the lease from <paramref name="start"/> on, unless a renewal that was sent later has been answered
    /// already: the store may take its time over the answer to one of them.
    /// </summary>
    private void StartTerm(LeaseTermStart start)
    {
        var running = Volatile.Read(ref _term);
        while (start.Timestamp >= running.Timestamp)
        {
            var seen = Interlocked.CompareExchange(ref _term, start, running);
            if (ReferenceEquals(seen, running))
                return;
            running = seen;
        }
    }

    /// <summary>
    /// Gives the run up because the ledger shows that this execution's next write can only be refused:
    /// the end a refused write has, for a caller that found out by reading. The lease counts as lost
    /// from here on; the caller throws the returned exception.
    /// </summary>
    internal DurableFlowLeaseLostException Abandon(string reason)
    {
        MarkLost();
        return new DurableFlowLeaseLostException(_flowId, $"Durable flow '{_flowId}' abandons this execution: {reason}. The delivery is handed back and reads the run again.");
    }

    /// <summary>
    /// Checkpoints <paramref name="state"/> under this lease, one ledger write of the execution at a
    /// time (see <see cref="_ledgerGate"/>): a call made while another write is in flight waits for it,
    /// then builds on the revision that one left.
    /// <para>
    /// A write that meets an outage of the store (<see cref="FlowStoreOutages"/>) is repeated, with growing pauses: until the
    /// term is over that was running when the store went away, and once a doubt is settled if the run only waits. What it
    /// records has happened, and the redelivery of an execution that gives up here does it again. On a host that stops it is
    /// not repeated.
    /// </para>
    /// </summary>
    /// <param name="state">The execution's ledger.</param>
    /// <param name="ttl">How long the store keeps it, raised to the ledger's retention floor.</param>
    /// <param name="cancellationToken">
    /// Ends the wait for the gate with nothing written, or cancels the write itself — whose outcome is
    /// then unknown until <see cref="ResolveUncertainSaveAsync"/> settles it. A lost lease ends the
    /// wait too, and is reported before a cancelled token.
    /// </param>
    /// <param name="cause">The failure this checkpoint records: attached to a lost-lease exception, or logged beside a store failure.</param>
    /// <param name="prepare">
    /// Applies the caller's changes to <paramref name="state"/>. Runs with the gate held, right before
    /// the revision moves, so a write already being serialized never sees half of them. Returns
    /// <c>false</c> when there is nothing left to write; a throw writes nothing and leaves the lease
    /// alone. Must not call back into this lease.
    /// </param>
    /// <param name="makeRoom">
    /// What the ledger can do without if the store refuses it for its size (see
    /// <see cref="FlowStateConcurrency.WriteAsync"/>), for the engine's own records: an attempt, or how it or the run
    /// has ended. The gate and the lease are held meanwhile. A checkpoint of flow code has none. What it was to store is
    /// in <paramref name="state"/> and not in the ledger then, so the refusal ends the lease like any failed write:
    /// no step may run after it, a compensation least of all.
    /// </param>
    /// <param name="isNote">
    /// Whether this only notes how an attempt has failed, or the last report of a wait that somebody else goes on with. That is
    /// not worth the worker's place during an outage, so it is not repeated: the next delivery waits for the store without one.
    /// </param>
    /// <returns><c>true</c> once written; <c>false</c> when <paramref name="prepare"/> declined.</returns>
    public async Task<bool> SaveAsync(
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default,
        Exception? cause = null,
        Func<bool>? prepare = null,
        Func<FlowState, bool>? makeRoom = null,
        bool isNote = false)
    {
        Follow(state);
        var checkpoint = new Checkpoint(state, ttl, cause, prepare, makeRoom);
        LeaseTermStart? wentAwayIn = null;
        for (var failures = 1; ; failures++)
        {
            await EnterLedgerAsync(cancellationToken, cause).ConfigureAwait(false);
            try
            {
                if (await SaveCoreAsync(checkpoint, cancellationToken).ConfigureAwait(false) is { } isWritten)
                    return isWritten;
            }
            finally
            {
                _ledgerGate.Release();
            }

            // The store is away. All that follows goes without the ledger gate, which a doubt is settled under.
            var isFirst = wentAwayIn is null;
            wentAwayIn ??= Volatile.Read(ref _term);
            var left = _options.ExecutionLeaseDuration - wentAwayIn.Elapsed(_timeProvider);
            if (isNote)
            {
                MarkLost();
            }
            else if (left > TimeSpan.Zero && !_hostStopping.IsCancellationRequested && !FlowStoreOutages.IsTooOften(failures, _options.ExecutionLeaseDuration))
            {
                SafeLog.Try(
                    (Lease: this, Error: checkpoint.Outage!.SourceException, First: isFirst),
                    static s => s.Lease._logger.Log(
                        s.First ? LogLevel.Warning : LogLevel.Debug,
                        s.Error,
                        "Durable flow {FlowId} could not store a checkpoint, because its flow store is away; trying again for as long as the run is this worker's.",
                        s.Lease._flowId));
                await PauseBeforeRepeatingAsync(checkpoint.Outage!.SourceException, failures, left, cancellationToken).ConfigureAwait(false);
            }
            else if (IsInDoubt)
            {
                await SettledAsync(cancellationToken).ConfigureAwait(false);
                wentAwayIn = null;
                failures = 0;
            }
            else
            {
                // A run that only waits has not failed because its host stops.
                _stoppedInDoubt |= _hostStopping.IsCancellationRequested && Volatile.Read(ref _waits) > 0;
                MarkLost();
            }

            if (IsLost)
            {
                if (cause is not null)
                    LogCauseOfFailedCheckpoint(cause);
                if (_stoppedInDoubt)
                    ThrowIfLost(checkpoint.Outage!.SourceException);
                checkpoint.Outage!.Throw();
            }
        }
    }

    /// <summary>One checkpoint on its way to the store, however many tries that takes.</summary>
    private sealed class Checkpoint(FlowState state, TimeSpan ttl, Exception? cause, Func<bool>? prepare, Func<FlowState, bool>? makeRoom)
    {
        public FlowState State => state;

        public TimeSpan Ttl => ttl;

        public Exception? Cause => cause;

        public Func<bool>? Prepare => prepare;

        public Func<FlowState, bool>? MakeRoom => makeRoom;

        /// <summary>
        /// Its time stamp, which tells it from anybody else's write. Set with the first try, when the caller's changes have
        /// been made, and the same for all of them: a try that got no answer may be carried out behind the next one.
        /// </summary>
        public DateTime? StampUtc { get; set; }

        /// <summary>What the store, which is away, has failed with at the last try.</summary>
        public ExceptionDispatchInfo? Outage { get; set; }
    }

    /// <summary>
    /// The pause between two tries of a checkpoint: short at first, except after a former primary has refused it
    /// (<see cref="FlowStoreOutages.PauseAfter"/>), never longer than the term lasts, and over at once when the
    /// caller, the host or the lease gives up. The place is given away only while the run waits anyway; flow code that is at
    /// work keeps it.
    /// </summary>
    private async Task PauseBeforeRepeatingAsync(Exception outage, int failures, TimeSpan left, CancellationToken cancellationToken)
    {
        var pause = FlowStoreOutages.PauseAfter(
            _store, outage, AsyncResponseRetry.Backoff(failures, FlowStoreOutages.BaseDelay, FlowStoreOutages.MaxDelay));
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _hostStopping, LostToken, _endedToken);
        var timer = EngineGuardTimers.Delay(pause < left ? pause : left, _timeProvider, ends.Token);
        if (Volatile.Read(ref _waits) > 0)
            _slot?.Leave();
        else if (_slot is not null)
            timer = _slot.PauseAsync(timer);
        await timer.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await FlowStoreOutages.PauseForRealAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Runs <paramref name="body"/> with the ledger gate held and the lease checked, writing nothing
    /// itself: for reading the persisted ledger and adopting its revision, which must not happen while
    /// a write of this execution is in flight. <paramref name="body"/> must not call
    /// <see cref="SaveAsync"/> or <see cref="ResolveUncertainSaveAsync"/> — the gate is not re-entrant.
    /// <paramref name="cancellationToken"/> ends the wait for the gate, nothing more.
    /// </summary>
    public async Task<T> WithLedgerAsync<T>(Func<Task<T>> body, CancellationToken cancellationToken = default)
    {
        await EnterLedgerAsync(cancellationToken, cause: null).ConfigureAwait(false);
        try
        {
            return await body().ConfigureAwait(false);
        }
        finally
        {
            _ledgerGate.Release();
        }
    }

    /// <summary>
    /// Takes the ledger gate; the caller releases it. The lease is judged before the wait — a lost
    /// one is the answer that matters, and beats a token cancelled as well — and again once inside,
    /// because it can be lost, or released by a park, while a write in front is in flight. Nothing is
    /// written here, so a cancelled wait leaves no outcome to settle. A lease in doubt is waited for, but not inside: whoever
    /// settles the doubt needs the gate.
    /// </summary>
    private async Task EnterLedgerAsync(CancellationToken cancellationToken, Exception? cause)
    {
        while (true)
        {
            await SettledAsync(cancellationToken).ConfigureAwait(false);
            ThrowIfLost(cause);
            cancellationToken.ThrowIfCancellationRequested();

            // Tried without waiting first: uncontended, as it nearly always is, this completes
            // synchronously and allocates nothing.
            if (!await _ledgerGate.WaitAsync(0, cancellationToken).ConfigureAwait(false))
                await WaitForLedgerAsync(cancellationToken, cause).ConfigureAwait(false);

            try
            {
                ThrowIfLost(cause);
                cancellationToken.ThrowIfCancellationRequested();
                if (!IsInDoubt)
                    return;
            }
            catch
            {
                _ledgerGate.Release();
                throw;
            }

            _ledgerGate.Release();
        }
    }

    /// <summary>
    /// Waits for the write in front, but not past the caller's token or this lease, lost or released:
    /// a store call that never answers would otherwise hold every later write for as long as the
    /// process lives.
    /// </summary>
    private async Task WaitForLedgerAsync(CancellationToken cancellationToken, Exception? cause)
    {
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, LostToken, _endedToken);
        try
        {
            await _ledgerGate.WaitAsync(ends.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            ThrowIfLost(cause);
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
    }

    /// <summary>One try to write a checkpoint; the caller holds the ledger gate.</summary>
    /// <returns>
    /// Whether it is written: <c>false</c> when there was nothing to write, <c>null</c> when the store is away and the try may
    /// be repeated. Every other failure is thrown, and costs the lease.
    /// </returns>
    private async Task<bool?> SaveCoreAsync(Checkpoint checkpoint, CancellationToken cancellationToken)
    {
        var state = checkpoint.State;
        var isRepeated = checkpoint.StampUtc is not null;

        // An earlier checkpoint whose caller cancelled it mid-write may have committed after all, and so may the last try of
        // this one: settled first, or this write's compare-and-swap would be judged against a revision the
        // store moved past on this execution's own account, and the execution abandoned as a lost
        // race (see ResolveUncertainSaveAsync).
        if (_uncertainSave is not null)
        {
            if (await SettleForCheckpointAsync(checkpoint).ConfigureAwait(false) is not { } hasLanded)
                return null;
            if (hasLanded && isRepeated)
                return true;
        }

        // After the settlement, which may have adopted a later revision, and before the stamps and
        // the retention floor below, which judge the state as it is about to be written.
        if (!isRepeated && checkpoint.Prepare is { } prepare && !prepare())
            return false;

        var expectedRevision = state.Revision;
        state.Revision = checked(expectedRevision + 1);
        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;
        var stampUtc = checkpoint.StampUtc ??= nowUtc;
        state.UpdatedAtUtc = stampUtc;

        // What this write would be recognised by, should its outcome become unknown below. Read before
        // it goes out: the executor puts a failed attempt's message on the state without waiting for a
        // turn here. Read afterwards, a report that flow code cancelled as it failed would carry that
        // message, not match the one in the ledger, and be taken for another writer's.
        var (status, message) = (state.Status, state.LastMessage);

        // Room that was made for this write has changed the message since.
        UncertainSave InDoubt() => new(expectedRevision, stampUtc, status, checkpoint.MakeRoom is null ? message : state.LastMessage);

        try
        {
            if (await FlowStateConcurrency.WriteAsync(
                    _store,
                    _flowId,
                    state,
                    expectedRevision,
                    // Every checkpoint carries the ledger's retention floor forward (see
                    // FlowStateRetention): the executor's per-attempt save and an ancestor's
                    // re-park stamp the plain StateExpiry, which must not shrink a ledger that a
                    // descendant has extended for a wait still in progress.
                    FlowStateRetention.EffectiveTtl(state, checkpoint.Ttl, nowUtc),
                    _leaseId,
                    checkpoint.MakeRoom,
                    cancellationToken).ConfigureAwait(false))
                return true;
        }
        catch (Exception ex) when (cancellationToken.IsCancellationRequested)
        {
            // The CALLER cancelled the write — flow code's own token on a progress, value, park or
            // breadcrumb save. That says nothing about the lease, so it stays: marked lost here, it
            // would make every later context call fail with a wrong "lost its execution lease", and the
            // attempt's failure checkpoint would be skipped. Judged by the TOKEN, not the exception's
            // type: SqlClient and ODP.NET report a cancellation that interrupts a running command as
            // their own exception ("Operation cancelled by user", ORA-01013), and only one raised
            // before the command ran as OperationCanceledException.
            //
            // Nor does it say the write did not happen: the server may have applied it before the
            // cancellation reached it (an attention that arrives after the autocommit UPDATE, an
            // HTTP request the store already holds). The outcome is recorded as UNKNOWN and settled
            // by a read before the next step body or checkpoint (see ResolveUncertainSaveAsync). Taken
            // for a failure, a write that did commit would let the next step's side effect run ahead of
            // a compare-and-swap that can only fail, and another writer would be blamed for it.
            state.Revision = expectedRevision;
            _uncertainSave = InDoubt();
            if (ex is OperationCanceledException)
                throw;
            throw new OperationCanceledException(
                $"Durable flow '{_flowId}' checkpoint was cancelled by its caller; whether it committed is settled before the next step runs.",
                ex,
                cancellationToken);
        }
        catch (Exception ex) when (FlowStoreOutages.IsOutage(_store, ex))
        {
            // The store may have carried it out all the same: like one that its caller has cancelled.
            state.Revision = expectedRevision;
            _uncertainSave = InDoubt();
            checkpoint.Outage = ExceptionDispatchInfo.Capture(ex);
            return null;
        }
        catch
        {
            state.Revision = expectedRevision;
            MarkLost();

            // Keeps the failure this save was recording from vanishing behind the store's own.
            if (checkpoint.Cause is { } cause)
                LogCauseOfFailedCheckpoint(cause);
            throw;
        }

        state.Revision = expectedRevision;
        if (isRepeated)
        {
            // An earlier try may have been carried out late, behind the look at the ledger.
            _uncertainSave = InDoubt();
            if (await SettleForCheckpointAsync(checkpoint).ConfigureAwait(false) is not false and var hasLanded)
                return hasLanded;
        }

        MarkLost();
        throw await CreateSaveRejectedExceptionAsync(expectedRevision, checkpoint.Cause, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Settles the save in doubt for a checkpoint that comes behind it: whether it has landed, or <c>null</c> when the store is
    /// away and cannot be asked.
    /// </summary>
    private async Task<bool?> SettleForCheckpointAsync(Checkpoint checkpoint)
    {
        try
        {
            return await ResolveUncertainSaveCoreAsync(checkpoint.State).ConfigureAwait(false);
        }
        catch (Exception ex) when (!LostToken.IsCancellationRequested && FlowStoreOutages.IsOutage(_store, ex))
        {
            checkpoint.Outage = ExceptionDispatchInfo.Capture(ex);
            return null;
        }
        catch
        {
            // A settle read that failed leaves this checkpoint unwritten like any failed write,
            // and marks the lease lost like one, as every throwing save does. The executor then
            // takes its lost-lease path and saves nothing more, and flow code that catches the
            // exception cannot run another step on top of a checkpoint the ledger does not have.
            MarkLost();
            if (checkpoint.Cause is { } cause)
                LogCauseOfFailedCheckpoint(cause);
            throw;
        }
    }

    /// <summary>
    /// Settles a checkpoint whose outcome is unknown, because its caller cancelled it mid-write or the store gave no
    /// answer (see <see cref="SaveAsync"/>), with
    /// one current read, before anything else runs on this execution's account: the context calls
    /// it ahead of every step body, and every checkpoint ahead of its own write.
    /// <list type="bullet">
    /// <item>The ledger still at the revision the write expected: it did not commit. Carry on.</item>
    /// <item>The ledger at the revision it wrote, carrying its stamp: it committed. That revision is
    /// adopted, so the next compare-and-swap is judged against what this execution wrote itself.</item>
    /// <item>Anything else — another writer (a recovery, a failure signal, an operator status
    /// change) moved the ledger, or it is gone: the lease is marked lost and the execution
    /// abandoned, as for any lost race, with the checkpoint in question named.</item>
    /// </list>
    /// Read through <see cref="IFlowStateStore.LoadCurrentAsync"/>, since a lagging copy would show
    /// the expected revision for a write that did commit, and bounded by <see cref="LostToken"/>. A
    /// failed read propagates with the outcome still unknown, and the next caller settles it again;
    /// inside a checkpoint it is repeated with the write in an outage, and otherwise fails that checkpoint, which marks
    /// the lease lost like any failed checkpoint write. Takes the ledger gate when there is something to settle.
    /// <para>
    /// A lease in doubt is settled first (<see cref="SettledAsync"/>): what comes next may be a step's side effect.
    /// </para>
    /// </summary>
    public Task ResolveUncertainSaveAsync(FlowState state)
        => Volatile.Read(ref _uncertainSave) is null && !IsInDoubt ? Task.CompletedTask : ResolveUncertainSaveGatedAsync(state);

    private async Task ResolveUncertainSaveGatedAsync(FlowState state)
    {
        await EnterLedgerAsync(CancellationToken.None, cause: null).ConfigureAwait(false);
        try
        {
            // Looked at again: a checkpoint in front of this call settles it for itself.
            if (_uncertainSave is not null)
                await ResolveUncertainSaveCoreAsync(state).ConfigureAwait(false);
        }
        finally
        {
            _ledgerGate.Release();
        }
    }

    /// <summary>The settlement itself; the caller holds the ledger gate.</summary>
    /// <returns>Whether the save in doubt has landed.</returns>
    private async Task<bool> ResolveUncertainSaveCoreAsync(FlowState state)
    {
        var uncertain = _uncertainSave!;
        ThrowIfLost();

        // Not the caller's token: the caller's cancellation is what left the outcome unknown, and
        // this read is what settles it. The lease's own token, though: a wedged store must not
        // pin the step past the lease deadline, when nothing here may run any more anyway.
        var current = await _store.LoadCurrentAsync(_flowId, LostToken).ConfigureAwait(false);
        if (IsWhereWeLeftIt(state, current))
            return state.Revision != uncertain.ExpectedRevision;

        MarkLost();
        throw new DurableFlowLeaseLostException(_flowId,
            $"Durable flow '{_flowId}' could not confirm a checkpoint of unknown outcome, cancelled mid-write or without an answer from the store (revision {uncertain.ExpectedRevision} -> {uncertain.ExpectedRevision + 1}): " +
            (current is null
                ? "its ledger entry is gone (expired or deleted)"
                : $"the ledger now reads revision {current.Revision}, written by someone else (a recovery, failure signal, or operator status change)") +
            "; the worker abandons this execution and the delivery retries from the last checkpoint.");
    }

    /// <summary>
    /// Whether <paramref name="current"/>, the ledger as it is stored, is what this execution's last write has left. A save in
    /// doubt is settled by that: one that has landed moves the revision of <paramref name="state"/>. The caller holds the
    /// ledger gate.
    /// </summary>
    internal bool IsWhereWeLeftIt(FlowState state, FlowState? current)
    {
        if (_uncertainSave is not { } uncertain)
            return current is not null && current.Revision == state.Revision;

        _uncertainSave = null;
        if (current?.Revision == uncertain.ExpectedRevision)
            return true;

        if (current is null
            || current.Revision != uncertain.ExpectedRevision + 1
            || current.UpdatedAtUtc?.Ticks != uncertain.UpdatedAtUtc.Ticks
            || current.Status != uncertain.Status
            || !string.Equals(current.LastMessage, uncertain.LastMessage, StringComparison.Ordinal))
        {
            return false;
        }

        state.Revision = current.Revision;
        return true;
    }

    private void LogCauseOfFailedCheckpoint(Exception cause)
        => SafeLog.Try(
            (Logger: _logger, Cause: cause, FlowId: _flowId),
            static s => s.Logger.LogWarning(s.Cause, "Durable flow '{FlowId}' failed to checkpoint; the failure it was recording is attached here.", s.FlowId));

    /// <summary>
    /// Builds the exception for a rejected checkpoint write. The store's compare-and-swap only
    /// returns <c>false</c>, so the reason is diagnosed with a best-effort re-read: a revision
    /// conflict — a concurrent lease-bypassing writer such as <c>RecoverAsync</c>, <c>FailAsync</c>,
    /// or an operator parking the run — is reported as such, not as a lost lease, so that no operator
    /// hunts a lease problem that is not there. What happens is the same either way: the lease is
    /// abandoned (<see cref="MarkLost"/> already ran) and the delivery retries from the last
    /// checkpoint; <paramref name="cause"/> rides along as the inner exception so the failure that
    /// triggered the save is not discarded.
    /// </summary>
    private async Task<InvalidOperationException> CreateSaveRejectedExceptionAsync(
        long expectedRevision,
        Exception? cause,
        CancellationToken cancellationToken)
    {
        var reason = "its execution lease was no longer held (expired or taken over)";
        try
        {
            var current = await _store.LoadAsync(_flowId, cancellationToken).ConfigureAwait(false);
            if (current is null)
                reason = "its ledger entry is gone (expired or deleted)";
            else if (current.Revision != expectedRevision)
                reason = $"a concurrent write advanced the ledger (revision {expectedRevision} -> {current.Revision}: a recovery, failure signal, or operator status change won the race)";
        }
        catch
        {
            // Best-effort diagnosis only — the rejection itself is what matters.
        }

        return new DurableFlowLeaseLostException(_flowId,
            $"Durable flow '{_flowId}' could not checkpoint because {reason}; the worker abandons this execution and the delivery retries from the last checkpoint.",
            cause);
    }

    /// <param name="stop">Ends the loop.</param>
    /// <param name="firstWait">
    /// How long before the first renewal: a full interval for a freshly acquired lease, zero for a
    /// renewal restarted after a pause (see <see cref="ResumeRenewal"/>).
    /// </param>
    private async Task RenewLoopAsync(CancellationToken stop, TimeSpan firstWait)
    {
        // A FAILED beat retries on a short backoff instead of waiting out another full interval
        // (the database transports' lock renewal does the same): with the default 60 s lease and
        // 20 s interval, two failed beats — a 25-second store blip — would lose a healthy lease.
        // Floored at a millisecond: a zero wait would spin. The retries back off from there (see
        // RenewalRetryDelay). A lease in doubt has no end that they would have to come ahead of.
        var interval = _options.ExecutionLeaseRenewInterval;
        var retryInterval = TimeSpan.FromTicks(Math.Max(
            TimeSpan.TicksPerMillisecond,
            Math.Min(Math.Min(TimeSpan.TicksPerSecond, _options.ExecutionLeaseDuration.Ticks / 10), interval.Ticks)));
        var wait = firstWait;
        var failures = 0;
        var saidItGoesOn = false;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await EngineGuardTimers.Delay(wait, _timeProvider, stop).ConfigureAwait(false);

                // Given up, and run out: there is nothing left to hold.
                if (_lost.IsCancellationRequested && HasRunOut)
                    return;

                // Same anchoring rule as acquisition: the renewed lease starts when the store runs
                // the command, so the term is measured from before the call, not from whenever
                // the answer gets back here. Published only on success, so a failed renewal never
                // extends anything.
                var renewedAt = LeaseTermStart.Now(_timeProvider);

                // Not cancelled by a park's pause, only by the end of the execution: a store goes on with a
                // request its caller has given up on (see PauseRenewalAsync). And by its limit: on a
                // connection that has died silently it would wait past the end of the lease, while a retry
                // gets another connection.
                var limit = RenewalLimit(_options.ExecutionLeaseDuration, Remaining());
                if (!await EngineGuardTimers.RunAsync(RenewAsync, limit, "The renewal", _timeProvider, _endedToken).ConfigureAwait(false))
                {
                    MarkLost();
                    return;
                }

                var hasBeenInDoubt = Remaining() <= TimeSpan.Zero;
                StartTerm(renewedAt);
                TellThatItIsSettled();
                wait = interval;
                if (failures > 0 && hasBeenInDoubt)
                {
                    SafeLog.Try(this, static lease => lease._logger.LogInformation(
                        "The flow store is back, and the run of durable flow {FlowId} is still this worker's; it goes on from its wait.",
                        lease._flowId));
                }

                failures = 0;
            }
            catch (Exception) when (stop.IsCancellationRequested)
            {
                // Stopped — by a park's pause or by the end of the execution — whatever the call in
                // flight threw on the way out: a renewal cancelled mid-command surfaces as the
                // driver's own exception (SqlClient, ODP.NET), and is no renewal failure.
                return;
            }
            catch (Exception ex)
            {
                failures++;
                var left = Remaining();
                var hasRunOut = left <= TimeSpan.Zero;
                var onlyWaits = Volatile.Read(ref _waits) > 0;

                // Without its lease a run waits on only for a store that is away. For how long, the deadline watcher knows.
                var goesOn = hasRunOut && onlyWaits && FlowStoreOutages.IsOutage(_store, ex);
                var isGivenUpHere = hasRunOut && !goesOn && !_lost.IsCancellationRequested;
                if (!hasRunOut)
                    wait = RenewalRetryDelay(failures, retryInterval, interval, left);
                else if (goesOn)
                    wait = AsyncResponseRetry.Backoff(failures, retryInterval, interval < FlowStoreOutages.MaxDelay ? interval : FlowStoreOutages.MaxDelay);
                else
                    MarkLost();

                // Also where that is past the end of the lease, which the deadline watcher sees to: sooner it would be in vain.
                wait = FlowStoreOutages.PauseAfter(_store, ex, wait);

                // Decided first, logged second, and guarded: a logging provider that throws would end
                // this loop, and nothing would renew the lease for the rest of the execution. Only the
                // first failure of a streak is a warning, or a store outage would log one per retry
                // per running flow. That a wait outlasts its lease is said once as well, and that it ends
                // over what the store says: nothing else would show that.
                var level = failures == 1 || (isGivenUpHere && onlyWaits) ? LogLevel.Warning
                    : goesOn && !saidItGoesOn ? LogLevel.Information
                    : LogLevel.Debug;
                saidItGoesOn = goesOn;
                SafeLog.Try(
                    (Lease: this, Level: level, Error: ex, HasRunOut: hasRunOut, OnlyWaits: onlyWaits, GoesOn: goesOn, Wait: wait),
                    static s =>
                    {
                        if (s.GoesOn)
                            s.Lease._logger.Log(s.Level, s.Error, "The execution lease of durable flow {FlowId} has run out, because its flow store has not answered. The flow only waits, so it goes on waiting, for {Limit} at most; asking the store again in {RetryDelay}.", s.Lease._flowId, s.Lease._options.MaxLeaseContentionWait, s.Wait);
                        else if (s.HasRunOut && s.OnlyWaits)
                            s.Lease._logger.Log(s.Level, s.Error, "The flow store does not renew the execution lease of durable flow {FlowId}, which has run out, for a reason that waiting does not change. The wait ends here, and the delivery goes back to the worker transport, so that another replica can take the run.", s.Lease._flowId);
                        else if (s.HasRunOut)
                            s.Lease._logger.Log(s.Level, s.Error, "Failed to renew durable flow {FlowId} execution lease; it has reached its deadline, and this execution is abandoned.", s.Lease._flowId);
                        else
                            s.Lease._logger.Log(s.Level, s.Error, "Failed to renew durable flow {FlowId} execution lease; retrying in {RetryDelay}, backing off, until it succeeds or the lease expires.", s.Lease._flowId, s.Wait);
                    });

                if (hasRunOut && !goesOn)
                    return;

                if (goesOn)
                    await FlowStoreOutages.PauseForRealAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// How long one renewal may take: at most a third of the lease, which leaves time for others after one that gets no
    /// answer, and at most half of what is <paramref name="left"/> of it, so that they come closer together as it nears
    /// its end. But a second in any case, which a healthy store may need over a fresh connection, and never more than a
    /// .NET timer can wait for.
    /// <para>
    /// With nothing left there is no end to come ahead of, and up to four calls to make (see
    /// <see cref="RenewOrTakeAgainAsync"/>): the whole lease then, or half a minute of a longer one.
    /// </para>
    /// </summary>
    private static TimeSpan RenewalLimit(TimeSpan lease, TimeSpan left)
        => TimeSpan.FromTicks(Math.Clamp(
            left > TimeSpan.Zero ? Math.Min(lease.Ticks / 3, left.Ticks / 2) : Math.Min(lease.Ticks, DisposeJoinLimit.Ticks),
            TimeSpan.TicksPerSecond,
            AsyncResponseChannelOptions.MaxTimerBackedTimeout.Ticks));

    /// <summary>One renewal, through a store of its own when the execution's may be busy (see the constructor).</summary>
    private async Task<bool> RenewAsync(CancellationToken cancellationToken)
    {
        if (_renewalScopes is null)
            return await RenewOrTakeAgainAsync(_store, cancellationToken).ConfigureAwait(false);

        await using var scope = new FlowServiceScope(_renewalScopes, _flowId, _logger);
        return await RenewOrTakeAgainAsync(scope.ServiceProvider.GetRequiredService<IFlowStateStore>(), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Asks the store for the lease of a run, and says whether the run is still this execution's.
    /// <para>
    /// A store that was away for longer than the lease refuses to renew it. While the run only waits, the lease is then taken
    /// again under the same id, which no store refuses to the one who has it, or had it last. Whether somebody else has had the
    /// run in between is told by the ledger: every execution writes it as it begins.
    /// </para>
    /// <para>
    /// The lease is asked for anew only by a store that has just answered. So hardly any such call is left without an answer, to
    /// be carried out at some later time, when the run may have gone on elsewhere.
    /// </para>
    /// </summary>
    private async Task<bool> RenewOrTakeAgainAsync(IFlowStateStore store, CancellationToken cancellationToken)
    {
        if (!await SendRenewalAsync(store, cancellationToken).ConfigureAwait(false))
        {
            if (Volatile.Read(ref _waits) == 0 || _lost.IsCancellationRequested)
                return false;

            // Noted first: what becomes of the call may stay unknown, and the next renewal succeed because of it.
            _hadRunOut = true;
            if (!await SendAsync(static (s, lease, token) => s.TryAcquireLeaseAsync(lease._flowId, lease._leaseId, lease._options.ExecutionLeaseDuration, token), store, cancellationToken).ConfigureAwait(false))
                return false;
        }

        if (!_hadRunOut)
            return true;

        if (!await IsUnchangedAsync(store, cancellationToken).ConfigureAwait(false))
        {
            // Taken for nothing. Whoever has the run is not to wait for it.
            await store.ReleaseLeaseAsync(_flowId, _leaseId, cancellationToken).ConfigureAwait(false);
            return false;
        }

        _hadRunOut = false;
        return true;
    }

    /// <summary>Whether the run is where this execution has left it, for a lease that had run out and is held again.</summary>
    private async Task<bool> IsUnchangedAsync(IFlowStateStore store, CancellationToken cancellationToken)
    {
        // The delivery has just begun: whatever it reads now is the present state.
        if (_ledger is not { } ledger)
            return true;

        await _ledgerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await store.LoadCurrentAsync(_flowId, cancellationToken).ConfigureAwait(false) is { Status: FlowRunStatus.Running } current
                && IsWhereWeLeftIt(ledger, current);
        }
        finally
        {
            _ledgerGate.Release();
        }
    }

    /// <summary>Asks the store to renew the lease.</summary>
    private Task<bool> SendRenewalAsync(IFlowStateStore store, CancellationToken cancellationToken)
        => SendAsync(static (s, lease, token) => s.TryRenewLeaseAsync(lease._flowId, lease._leaseId, lease._options.ExecutionLeaseDuration, token), store, cancellationToken);

    /// <summary>Makes a call that changes the lease, and keeps count of those that the store has not answered.</summary>
    private async Task<bool> SendAsync(
        Func<IFlowStateStore, FlowExecutionLease, CancellationToken, Task<bool>> call,
        IFlowStateStore store,
        CancellationToken cancellationToken)
    {
        var sentAt = _timeProvider.GetTimestamp();
        lock (_unansweredRenewals)
            _unansweredRenewals.Add(sentAt);
        var granted = await call(store, this, cancellationToken).ConfigureAwait(false);

        // Not after an exception, a cancellation included: that says nothing about what the store still does.
        lock (_unansweredRenewals)
            _unansweredRenewals.Remove(sentAt);
        return granted;
    }

    /// <summary>
    /// For how long a call may still reach the store that got no answer: a little longer than TCP goes on sending what the other
    /// side has not acknowledged, which on Linux is a quarter of an hour.
    /// </summary>
    internal static readonly TimeSpan LateRenewalLimit = TimeSpan.FromMinutes(20);

    /// <summary>
    /// Whether the store may yet carry out a renewal that it has not answered, and change the lease with it. One that is older than
    /// <see cref="LateRenewalLimit"/> is forgotten, as soon as the store has answered a later one.
    /// </summary>
    private bool MayARenewalStillLand()
    {
        var answeredSince = Volatile.Read(ref _term).Timestamp;
        lock (_unansweredRenewals)
        {
            _unansweredRenewals.RemoveAll(sentAt => sentAt < answeredSince && _timeProvider.GetElapsedTime(sentAt) > LateRenewalLimit);
            return _unansweredRenewals.Count > 0;
        }
    }

    /// <summary>
    /// The wait before the next renewal attempt after <paramref name="failures"/> consecutive
    /// failed ones: half-jitter exponential backoff from <paramref name="retryInterval"/>, capped at
    /// the renew interval and at half the time the lease has <paramref name="left"/> — never under
    /// <paramref name="retryInterval"/>. A fixed one-second cadence would put about twenty times the
    /// ordinary renewal load on a store that is failing, for every running flow. Backoff alone would
    /// stretch the last waits past the deadline, and the lease would be lost although the store came
    /// back just before it. Capped at half of what is left, the attempts keep landing before the
    /// deadline, closer together as it nears.
    /// </summary>
    internal static TimeSpan RenewalRetryDelay(int failures, TimeSpan retryInterval, TimeSpan interval, TimeSpan left)
    {
        var cap = Math.Max(retryInterval.Ticks, Math.Min(interval.Ticks, left.Ticks / 2));
        return AsyncResponseRetry.Backoff(failures, retryInterval, TimeSpan.FromTicks(cap));
    }

    /// <summary>
    /// Cancels <see cref="LostToken"/> when the lease deadline passes, on a clock of its own.
    /// <para>
    /// <see cref="RenewLoopAsync"/> cannot be trusted to do this: it judges the lease between two
    /// renewals only, and a store that blocks the calling thread holds it for as long as it likes.
    /// Checkpoints stay fenced regardless (<see cref="ThrowIfLost"/> and the lease-fenced CAS both
    /// check the clock), but anything watching the TOKEN — a wait, a linked operation — would see
    /// nothing. This loop re-reads the deadline each pass, so a successful renewal simply pushes it
    /// out, and it fires whether or not the renewal path is responsive.
    /// </para>
    /// <para>
    /// While the run only waits it is the end of a doubt that counts (see <see cref="IsInDoubt"/>), and the same goes for that.
    /// </para>
    /// </summary>
    private async Task DeadlineLoopAsync()
    {
        long? inDoubtSince = null;
        try
        {
            while (!_stop.IsCancellationRequested && !_lost.IsCancellationRequested)
            {
                // Read ahead of the rest, so that no news in between is missed.
                var settled = Volatile.Read(ref _settled).Task;
                var remaining = Remaining();
                if (remaining > TimeSpan.Zero)
                {
                    inDoubtSince = null;
                    await EngineGuardTimers.Delay(InOneTimer(remaining), _timeProvider, _stop.Token).ConfigureAwait(false);
                    continue;
                }

                if (Volatile.Read(ref _waits) == 0)
                {
                    // Marked first, logged second and guarded: a throwing logging provider must not
                    // leave LostToken live past the deadline, the one thing this loop exists to fire.
                    MarkLost();
                    SafeLog.Try(this, static lease => lease._logger.LogWarning(
                        "Durable flow {FlowId} execution lease reached its deadline without a successful renewal; abandoning this execution.",
                        lease._flowId));
                    return;
                }

                // The renewal loop settles the doubt, or the wait ends first (see Wait.Dispose). Its time runs from here and not
                // from the end of the lease, so that a host which was suspended for hours asks the store before it gives up.
                inDoubtSince ??= _timeProvider.GetTimestamp();
                var patience = _options.MaxLeaseContentionWait - _timeProvider.GetElapsedTime(inDoubtSince.Value);
                if (patience <= TimeSpan.Zero)
                {
                    MarkLost();
                    SafeLog.Try(this, static lease => lease._logger.LogWarning(
                        "Durable flow {FlowId} has waited on without its execution lease for {Limit}, and its flow store has not answered this process. The wait ends here, and the delivery goes back to the worker transport, so that a replica which can reach the store takes the run.",
                        lease._flowId, lease._options.MaxLeaseContentionWait));
                    return;
                }

                await EngineGuardTimers.WaitAsync(settled, InOneTimer(patience), _timeProvider, _stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            // Normal completion: the execution finished and disposal stopped the watcher.
        }
    }

    /// <summary>
    /// <paramref name="time"/> as one timer of the deadline watcher takes it: <see cref="MaxDeadlineChunk"/> at most, and in whole
    /// milliseconds, rounded up. A timer leaves out the rest, and the loop would go round without a pause until that is over.
    /// </summary>
    private static TimeSpan InOneTimer(TimeSpan time)
        => time < MaxDeadlineChunk ? TimeSpan.FromMilliseconds(Math.Ceiling(time.TotalMilliseconds)) : MaxDeadlineChunk;

    /// <summary>Declares this lease lost: <see cref="LostToken"/> is cancelled, and every later write refused.</summary>
    internal void MarkLost()
    {
        try
        {
            _lost.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // Disposal won the race.
        }

        TellThatItIsSettled();
    }

    /// <summary>
    /// Stops renewing and waits for a renewal already in flight to land, so that from here on the
    /// lease in the store never changes again on this execution's account. A park calls it after
    /// its checkpoint and BEFORE it publishes the wake-up (and so does the executor for a wake-up whose
    /// turn does not come): that wake-up judges the lease it finds
    /// by whether it changes (<see cref="FlowLeaseContention"/>), and a renewal landing after its
    /// first look reads as a live holder executing a different job — proof enough to acknowledge
    /// it as a duplicate, although it is the park's own continuation. That is also why the call in flight is
    /// left to finish rather than cancelled: cancelling it ends the wait here, not the request the server may
    /// already be working on. The deadline watcher keeps running. Bounded like disposal.
    /// <para>
    /// A renewal that never got an answer may still land long after it was given up on (<see cref="MayARenewalStillLand"/>).
    /// Only a lease that is gone is out of its reach, since a store renews none but the one it holds. So the
    /// lease is released here then, ahead of the wake-up instead of right after it.
    /// </para>
    /// </summary>
    /// <returns>
    /// <c>false</c> when a renewal may still land: one did not finish within <see cref="DisposeJoinLimit"/>,
    /// or the store has not confirmed the release. The caller must not publish anything then that judges this
    /// lease by whether it changes.
    /// </returns>
    internal async Task<bool> PauseRenewalAsync()
    {
        _renewalStop.Cancel();
        try
        {
            await EngineGuardTimers.WaitAsync(_renewal, DisposeJoinLimit, _timeProvider).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Past the budget the verdict stands even should the renewal land a moment later: it
            // was still in flight when the budget ran out.
            return false;
        }
        catch
        {
            // The loop swallows its own failures; one that faulted anyway has still ended, which is
            // all a pause needs.
        }

        if (!MayARenewalStillLand())
            return true;

        await EndAsync().ConfigureAwait(false);
        if (_released)
            return true;

        // Given up, and nobody can say whether it is gone. The attempt ends like one that has lost the run, and
        // so with the reason why it could not park.
        MarkLost();
        return false;
    }

    /// <summary>Whether the lease is being renewed: not between <see cref="PauseRenewalAsync"/> and <see cref="ResumeRenewal"/>, nor after its end.</summary>
    internal bool IsBeingRenewed => !_renewalStop.IsCancellationRequested;

    /// <summary>
    /// Restarts the renewal <see cref="PauseRenewalAsync"/> stopped — the park's publish failed, so
    /// the execution goes on (as the retriable failure it is) and still owns the run. The first
    /// renewal is due at once, not a full interval later: the publish ran through the builder's
    /// retry ladder with nothing renewing, so the lease may have little left — waiting another
    /// interval would let it lapse, and the attempt's failure checkpoint would be refused with it.
    /// A lease that the pause had to release does not come back: the attempt ends like one that has lost the run.
    /// </summary>
    internal void ResumeRenewal()
    {
        if (Volatile.Read(ref _ended) != 0)
        {
            MarkLost();
            return;
        }

        if (_stop.IsCancellationRequested || _lost.IsCancellationRequested || !_renewal.IsCompleted)
            return;

        _renewalStop.Dispose();
        _renewalStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        _renewal = RenewLoopAsync(_renewalStop.Token, TimeSpan.Zero);
    }

    /// <summary>
    /// Releases the lease as soon as a park has committed (checkpoint written, wake-up published),
    /// so that the wake-up (a child finishing at once, a timer hand-over) finds it free on its next
    /// poll. The executor disposes the lease only after the flow body has unwound: every user
    /// <c>finally</c>, <c>await using</c> and <c>catch (OperationCanceledException)</c> on the way
    /// out, since a park is a cancellation. The wake-up would wait behind all of that. Idempotent with
    /// disposal, which afterwards only frees resources. Every later use of this lease to fence a write
    /// throws (see <see cref="ThrowIfLost"/>).
    /// </summary>
    internal Task EndForParkAsync() => EndAsync();

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        if (!await EndAsync().ConfigureAwait(false))
        {
            // Loops abandoned: leave the cancellation sources undisposed for them.
            return;
        }

        _stop.Dispose();
        _renewalStop.Dispose();
        _lost.Dispose();
    }

    // Called on the execution path only (a park, or the pause before it, then disposal after the body
    // returned), never concurrently: the first call does the work and every later one observes its outcome.
    private Task<bool> EndAsync() => _end ??= EndCoreAsync();

    /// <summary>
    /// Stops both loops and releases the lease; <c>false</c> when the loops had to be abandoned. Does
    /// not take the ledger gate: a write still in flight is fenced by its revision and lease id and is
    /// refused once the lease is released, so there is nothing to wait for — and waiting would hold a
    /// finished delivery for as long as a store call that never answers.
    /// </summary>
    private async Task<bool> EndCoreAsync()
    {
        Volatile.Write(ref _ended, 1);
        TellThatItIsSettled();
        _stop.Cancel();
        var loops = Task.WhenAll(_renewal, _deadline);
        try
        {
            // Bounded join (see DisposeJoinLimit): both loops swallow their own exceptions, so an
            // abandoned task cannot fault unobserved.
            await EngineGuardTimers.WaitAsync(loops, DisposeJoinLimit, _timeProvider).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!loops.IsCompleted)
        {
            // The store blocks the loop's own thread, so releasing the lease through it would hang
            // this disposal all over again. Skip the release (the server-side lease expires) and
            // leave the cancellation sources undisposed for the abandoned loops.
            SafeLog.Try(this, static lease => lease._logger.LogWarning(
                "Durable flow {FlowId} execution lease loops did not stop within {DisposeJoinLimit}; abandoning them (the lease will expire server-side).",
                lease._flowId,
                DisposeJoinLimit));
            return false;
        }
        catch
        {
            // A loop that faulted anyway (they swallow their own failures) has still ended: the
            // release below must not be skipped for it, nor its fault thrown out of a disposal
            // that follows a run already saved and notified.
        }

        // Bounded release (see ReleaseLimit), with a token the store can honor. Without a bound it
        // would keep a FINISHED execution's disposal — and with it the executor's `await using`, the
        // job's DI scope, the worker slot, and the transport acknowledgement — pending for as long as a
        // wedged store takes to answer, which can be forever.
        var releaseCancellation = new CancellationTokenSource();
        Task? release = null;
        try
        {
            release = _store.ReleaseLeaseAsync(_flowId, _leaseId, releaseCancellation.Token);
            await EngineGuardTimers.WaitAsync(release, ReleaseLimit, _timeProvider).ConfigureAwait(false);
            _released = true;
            _releases?.Announce(_flowId);
            releaseCancellation.Dispose();
        }
        catch (TimeoutException) when (release is { IsCompleted: false })
        {
            // The budget lapsed with the store still silent (a TimeoutException thrown BY the
            // store completes the task first and takes the branch below). Cancel what can be
            // cancelled, observe whatever the abandoned call eventually does, and move on: the
            // server-side lease expires on its own, exactly as when the renewal loops are abandoned.
            releaseCancellation.Cancel();
            ObserveAbandonedRelease(release, releaseCancellation);
            SafeLog.Try(this, static lease => lease._logger.LogWarning(
                "Durable flow {FlowId} execution lease release did not complete within {ReleaseLimit}; abandoning it (the lease will expire server-side).",
                lease._flowId,
                ReleaseLimit));
        }
        catch (Exception ex)
        {
            releaseCancellation.Dispose();
            SafeLog.Try((Lease: this, Error: ex), static s => s.Lease._logger.LogWarning(s.Error, "Failed to release durable flow {FlowId} execution lease; it will expire.", s.Lease._flowId));
        }

        return true;
    }

    /// <summary>
    /// Attaches the one continuation an abandoned release needs: its eventual fault is observed
    /// (and logged, so a store that finally answers with an error is not an unobserved-task
    /// event) and the cancellation source it still holds is disposed only once it can no longer
    /// be touched.
    /// </summary>
    private void ObserveAbandonedRelease(Task release, CancellationTokenSource releaseCancellation)
        => _ = release.ContinueWith(
            (task, state) =>
            {
                var (lease, cancellation) = ((FlowExecutionLease, CancellationTokenSource))state!;
                cancellation.Dispose();
                SafeLog.Try((Lease: lease, Task: task), static s =>
                {
                    if (s.Task.IsFaulted)
                    {
                        s.Lease._logger.LogWarning(
                            s.Task.Exception?.GetBaseException(),
                            "The abandoned release of durable flow {FlowId}'s execution lease eventually failed; the lease expires server-side.",
                            s.Lease._flowId);
                    }
                    else
                    {
                        s.Lease._logger.LogDebug(
                            "The abandoned release of durable flow {FlowId}'s execution lease eventually completed ({Status}).",
                            s.Lease._flowId,
                            s.Task.Status);
                    }
                });
            },
            (this, releaseCancellation),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
}

/// <summary>
/// The instant a <see cref="FlowExecutionLease"/> term is measured from, read off both clocks and
/// immutable, so the pair is always replaced as one.
/// </summary>
/// <param name="Timestamp">The monotonic clock (<see cref="TimeProvider.GetTimestamp"/>).</param>
/// <param name="Utc">The wall clock.</param>
internal sealed record LeaseTermStart(long Timestamp, DateTimeOffset Utc)
{
    /// <summary>Reads both clocks now.</summary>
    public static LeaseTermStart Now(TimeProvider clock) => new(clock.GetTimestamp(), clock.GetUtcNow());

    /// <summary>
    /// How long ago that was, by the clock that says longest: the monotonic one cannot be stepped back,
    /// the wall clock counts the time a suspended host did not run.
    /// </summary>
    public TimeSpan Elapsed(TimeProvider clock)
    {
        var monotonic = clock.GetElapsedTime(Timestamp);
        var wall = clock.GetUtcNow() - Utc;
        return wall > monotonic ? wall : monotonic;
    }
}

/// <summary>
/// Arms the timers the engine marks as its own for the test kit. There are two kinds. The HANG GUARDS
/// — the execution lease's renew and deadline loops, the limit of each renewal, the bounded joins and release of its
/// disposal (<see cref="FlowExecutionLease.DisposeJoinLimit"/>) — bound real I/O, a store call that never
/// answers, while the execution is running code: they are no wait of its own. The others are waits the
/// harness already counts by other means: a timer step waiting in process and an awaited step (both
/// reported as parked, the latter while it looks at its ledger now and then), the executor's
/// lease-contention poll (<see cref="DurableFlowExecutor.LeaseContentionWaits"/>), and the wait for a turn
/// (<see cref="InMemoryWorkerTransport.CountPlaces"/>), which only its limit is a timer of.
/// <para>
/// In production they behave exactly like <c>Task.Delay</c> / <c>WaitAsync</c> on the injected clock.
/// Under a virtual clock they are attributed to <see cref="Owner"/>
/// (<see cref="InMemoryWorkerTransport.TimerAttribution"/>), which leaves them out of the clock's
/// <c>NextWaitDueAt</c>. They still fire in order as the clock moves.
/// </para>
/// </summary>
internal static class EngineGuardTimers
{
    /// <summary>The attribution every hang-guard timer carries under a virtual clock.</summary>
    internal static readonly object Owner = new();

    /// <summary><c>Task.Delay(delay, timeProvider, cancellationToken)</c>, attributed as a hang guard.</summary>
    public static Task Delay(TimeSpan delay, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        // The system clock has no settle to inform: skip the ambient-state writes (each AsyncLocal
        // write allocates an execution context) on the production path.
        if (ReferenceEquals(timeProvider, TimeProvider.System))
            return Task.Delay(delay, timeProvider, cancellationToken);

        // The timer is created synchronously inside Task.Delay, so the attribution only has to
        // hold for the call; restored at once, it never leaks into the caller's flow.
        var previous = InMemoryWorkerTransport.TimerAttribution.Current;
        InMemoryWorkerTransport.TimerAttribution.Current = Owner;
        try
        {
            return Task.Delay(delay, timeProvider, cancellationToken);
        }
        finally
        {
            InMemoryWorkerTransport.TimerAttribution.Current = previous;
        }
    }

    /// <summary><see cref="BoundedCall.RunAsync{T}"/> for a store call of the engine's, attributed as a hang guard.</summary>
    public static Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> call, TimeSpan limit, string what, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        if (ReferenceEquals(timeProvider, TimeProvider.System))
            return BoundedCall.RunAsync(call, limit, what, cancellationToken, timeProvider);

        // The limit is armed before the first await, like the timers above.
        var previous = InMemoryWorkerTransport.TimerAttribution.Current;
        InMemoryWorkerTransport.TimerAttribution.Current = Owner;
        try
        {
            return BoundedCall.RunAsync(call, limit, what, cancellationToken, timeProvider);
        }
        finally
        {
            InMemoryWorkerTransport.TimerAttribution.Current = previous;
        }
    }

    /// <summary><c>task.WaitAsync(timeout, timeProvider, cancellationToken)</c>, attributed as a hang guard.</summary>
    public static Task WaitAsync(Task task, TimeSpan timeout, TimeProvider timeProvider, CancellationToken cancellationToken = default)
    {
        if (ReferenceEquals(timeProvider, TimeProvider.System))
            return task.WaitAsync(timeout, timeProvider, cancellationToken);

        var previous = InMemoryWorkerTransport.TimerAttribution.Current;
        InMemoryWorkerTransport.TimerAttribution.Current = Owner;
        try
        {
            return task.WaitAsync(timeout, timeProvider, cancellationToken);
        }
        finally
        {
            InMemoryWorkerTransport.TimerAttribution.Current = previous;
        }
    }
}
