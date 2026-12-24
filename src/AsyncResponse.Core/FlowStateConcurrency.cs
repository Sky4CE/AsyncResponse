using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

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
    /// in an id, and control characters break every store's diagnostics;</item>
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

        foreach (var character in flowId)
        {
            if (character is '/' or '\\' or '?' or '#' || char.IsControl(character))
            {
                return $"Flow id '{Excerpt(flowId)}' contains the character '{(char.IsControl(character) ? $"\\u{(int)character:x4}" : character.ToString())}', " +
                    "which is not portable: Cosmos DB rejects '/', '\\', '?' and '#' in an id, and control characters corrupt " +
                    "diagnostics. Use a separator the stores agree on, such as ':' or '-'.";
            }
        }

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

        // The constructor is throw-free after the option bounds above: it only assigns fields,
        // records the pre-call anchor, and starts the renewal loop (whose first Task.Delay faults
        // the loop task, never the constructor). Were that ever to change, lease expiry is the
        // backstop for the persisted row.
        return new FlowExecutionLease(store, flowId, leaseId, options, logger, clock, acquiredAt, renewalScopes, releases);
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
    // Renewals that the store has been sent and has not answered: under way, given up on, or ended in an error. The
    // store may yet carry out each of them, and change the lease with it. See PauseRenewalAsync.
    private int _unansweredRenewals;
    private int _disposed;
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

    // A checkpoint its caller cancelled mid-write, whose outcome is unknown until
    // ResolveUncertainSaveAsync reads the ledger back. Written under the ledger gate only.
    private UncertainSave? _uncertainSave;

    /// <summary>
    /// What a caller-cancelled checkpoint would have left in the store had it committed: the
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
    public FlowExecutionLease(
        IFlowStateStore store,
        string flowId,
        string leaseId,
        DurableFlowOptions options,
        ILogger logger,
        TimeProvider? timeProvider = null,
        LeaseTermStart? acquiredAt = null,
        IServiceScopeFactory? renewalScopes = null,
        FlowLeaseReleases? releases = null)
    {
        _store = store;
        _renewalScopes = renewalScopes;
        _releases = releases;
        _flowId = flowId;
        _leaseId = leaseId;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        LostToken = _lost.Token;
        _endedToken = _stop.Token;
        _term = acquiredAt ?? LeaseTermStart.Now(_timeProvider);
        _renewalStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        _renewal = RenewLoopAsync(_renewalStop.Token, options.ExecutionLeaseRenewInterval);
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
    /// </summary>
    public bool IsLost => _lost.IsCancellationRequested
        || Volatile.Read(ref _ended) != 0
        || Remaining() <= TimeSpan.Zero;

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
    /// </summary>
    public void ThrowIfLost(Exception? cause = null)
    {
        // Released on purpose (see EndForParkAsync), not lost: nothing is fenced by it any more,
        // and the run's successor may already hold a lease of its own.
        if (Volatile.Read(ref _ended) != 0)
            throw new DurableFlowLeaseLostException(_flowId, $"Durable flow '{_flowId}' has released its execution lease (the run parked, or the execution ended); this execution checkpoints nothing more.", cause);

        if (!_lost.IsCancellationRequested && Remaining() > TimeSpan.Zero)
            return;

        MarkLost();
        throw new DurableFlowLeaseLostException(_flowId, $"Durable flow '{_flowId}' lost its execution lease; the worker will retry from the last checkpoint.", cause);
    }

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
    /// <returns><c>true</c> once written; <c>false</c> when <paramref name="prepare"/> declined.</returns>
    public async Task<bool> SaveAsync(
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken = default,
        Exception? cause = null,
        Func<bool>? prepare = null,
        Func<FlowState, bool>? makeRoom = null)
    {
        await EnterLedgerAsync(cancellationToken, cause).ConfigureAwait(false);
        try
        {
            return await SaveCoreAsync(state, ttl, cancellationToken, cause, prepare, makeRoom).ConfigureAwait(false);
        }
        finally
        {
            _ledgerGate.Release();
        }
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
    /// written here, so a cancelled wait leaves no outcome to settle.
    /// </summary>
    private async Task EnterLedgerAsync(CancellationToken cancellationToken, Exception? cause)
    {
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
        }
        catch
        {
            _ledgerGate.Release();
            throw;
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

    /// <summary>The write itself; the caller holds the ledger gate.</summary>
    private async Task<bool> SaveCoreAsync(
        FlowState state,
        TimeSpan ttl,
        CancellationToken cancellationToken,
        Exception? cause,
        Func<bool>? prepare,
        Func<FlowState, bool>? makeRoom)
    {
        // An earlier checkpoint whose caller cancelled it mid-write may have committed after all:
        // settled first, or this write's compare-and-swap would be judged against a revision the
        // store moved past on this execution's own account, and the execution abandoned as a lost
        // race (see ResolveUncertainSaveAsync).
        if (_uncertainSave is not null)
        {
            try
            {
                await ResolveUncertainSaveCoreAsync(state).ConfigureAwait(false);
            }
            catch
            {
                // A settle read that failed leaves this checkpoint unwritten like any failed write,
                // and marks the lease lost like one, as every throwing save does. The executor then
                // takes its lost-lease path and saves nothing more, and flow code that catches the
                // exception cannot run another step on top of a checkpoint the ledger does not have.
                MarkLost();
                if (cause is not null)
                    LogCauseOfFailedCheckpoint(cause);
                throw;
            }
        }

        // After the settlement, which may have adopted a later revision, and before the stamps and
        // the retention floor below, which judge the state as it is about to be written.
        if (prepare is not null && !prepare())
            return false;

        var expectedRevision = state.Revision;
        state.Revision = checked(expectedRevision + 1);
        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;
        state.UpdatedAtUtc = nowUtc;

        // What this write would be recognised by, should its outcome become unknown below. Read before
        // it goes out: the executor puts a failed attempt's message on the state without waiting for a
        // turn here. Read afterwards, a report that flow code cancelled as it failed would carry that
        // message, not match the one in the ledger, and be taken for another writer's.
        var (status, message) = (state.Status, state.LastMessage);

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
                    FlowStateRetention.EffectiveTtl(state, ttl, nowUtc),
                    _leaseId,
                    makeRoom,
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
            // Room that was made for this write has changed the message since.
            _uncertainSave = new UncertainSave(expectedRevision, nowUtc, status, makeRoom is null ? message : state.LastMessage);
            if (ex is OperationCanceledException)
                throw;
            throw new OperationCanceledException(
                $"Durable flow '{_flowId}' checkpoint was cancelled by its caller; whether it committed is settled before the next step runs.",
                ex,
                cancellationToken);
        }
        catch
        {
            state.Revision = expectedRevision;
            MarkLost();

            // Keeps the failure this save was recording from vanishing behind the store's own.
            if (cause is not null)
                LogCauseOfFailedCheckpoint(cause);
            throw;
        }

        state.Revision = expectedRevision;
        MarkLost();
        throw await CreateSaveRejectedExceptionAsync(expectedRevision, cause, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Settles a checkpoint whose caller cancelled it mid-write (see <see cref="SaveAsync"/>) with
    /// one current read, before anything else runs on this execution's account: the context calls
    /// it ahead of every step body, and every checkpoint ahead of its own write.
    /// <list type="bullet">
    /// <item>The ledger still at the revision the write expected: it did not commit. Carry on.</item>
    /// <item>The ledger at the revision it wrote, carrying its stamp: it committed. That revision is
    /// adopted, so the next compare-and-swap is judged against what this execution wrote itself.</item>
    /// <item>Anything else — another writer (a recovery, a failure signal, an operator status
    /// change) moved the ledger, or it is gone: the lease is marked lost and the execution
    /// abandoned, as for any lost race, with the cancelled checkpoint named.</item>
    /// </list>
    /// Read through <see cref="IFlowStateStore.LoadCurrentAsync"/>, since a lagging copy would show
    /// the expected revision for a write that did commit, and bounded by <see cref="LostToken"/>. A
    /// failed read propagates with the outcome still unknown, and the next caller settles it again;
    /// inside a checkpoint it fails that checkpoint, which marks the lease lost like any failed
    /// checkpoint write. Takes the ledger gate when there is something to settle.
    /// </summary>
    public Task ResolveUncertainSaveAsync(FlowState state)
        => Volatile.Read(ref _uncertainSave) is null ? Task.CompletedTask : ResolveUncertainSaveGatedAsync(state);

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
    private async Task ResolveUncertainSaveCoreAsync(FlowState state)
    {
        var uncertain = _uncertainSave!;
        ThrowIfLost();

        // Not the caller's token: the caller's cancellation is what left the outcome unknown, and
        // this read is what settles it. The lease's own token, though: a wedged store must not
        // pin the step past the lease deadline, when nothing here may run any more anyway.
        var current = await _store.LoadCurrentAsync(_flowId, LostToken).ConfigureAwait(false);
        _uncertainSave = null;
        if (current?.Revision == uncertain.ExpectedRevision)
            return;

        if (current is not null
            && current.Revision == uncertain.ExpectedRevision + 1
            && current.UpdatedAtUtc?.Ticks == uncertain.UpdatedAtUtc.Ticks
            && current.Status == uncertain.Status
            && string.Equals(current.LastMessage, uncertain.LastMessage, StringComparison.Ordinal))
        {
            state.Revision = current.Revision;
            return;
        }

        MarkLost();
        throw new DurableFlowLeaseLostException(_flowId,
            $"Durable flow '{_flowId}' could not confirm the checkpoint its caller cancelled mid-write (revision {uncertain.ExpectedRevision} -> {uncertain.ExpectedRevision + 1}): " +
            (current is null
                ? "its ledger entry is gone (expired or deleted)"
                : $"the ledger now reads revision {current.Revision}, written by someone else (a recovery, failure signal, or operator status change)") +
            "; the worker abandons this execution and the delivery retries from the last checkpoint.");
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
        // RenewalRetryDelay).
        var interval = _options.ExecutionLeaseRenewInterval;
        var retryInterval = TimeSpan.FromTicks(Math.Max(
            TimeSpan.TicksPerMillisecond,
            Math.Min(Math.Min(TimeSpan.TicksPerSecond, _options.ExecutionLeaseDuration.Ticks / 10), interval.Ticks)));
        var wait = firstWait;
        var failures = 0;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await EngineGuardTimers.Delay(wait, _timeProvider, stop).ConfigureAwait(false);

                // Same anchoring rule as acquisition: the renewed lease starts when the store runs
                // the command, so the term is measured from before the call, not from whenever
                // the answer gets back here. Published only on success, so a failed renewal never
                // extends anything.
                var renewedAt = LeaseTermStart.Now(_timeProvider);

                // Not cancelled by a park's pause, only by the end of the execution: a store goes on with a
                // request its caller has given up on (see PauseRenewalAsync). And by its limit: on a
                // connection that has died silently it would wait past the end of the lease, while a retry
                // gets another connection.
                if (!await EngineGuardTimers.RunAsync(RenewAsync, RenewalLimit(_options.ExecutionLeaseDuration, Remaining()), "The renewal", _timeProvider, _endedToken).ConfigureAwait(false))
                {
                    MarkLost();
                    return;
                }

                StartTerm(renewedAt);
                wait = interval;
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
                if (left > TimeSpan.Zero)
                    wait = RenewalRetryDelay(failures, retryInterval, interval, left);
                else
                    MarkLost();

                // Decided first, logged second, and guarded: a logging provider that throws would end
                // this loop, and nothing would renew the lease for the rest of the execution. Only the
                // first failure of a streak is a warning, or a store outage would log one per retry
                // per running flow.
                SafeLog.Try(
                    (Lease: this, Error: ex, First: failures == 1, Lost: left <= TimeSpan.Zero, Wait: wait),
                    static s =>
                    {
                        var level = s.First ? LogLevel.Warning : LogLevel.Debug;
                        if (s.Lost)
                            s.Lease._logger.Log(level, s.Error, "Failed to renew durable flow {FlowId} execution lease; it has reached its deadline, and this execution is abandoned.", s.Lease._flowId);
                        else
                            s.Lease._logger.Log(level, s.Error, "Failed to renew durable flow {FlowId} execution lease; retrying in {RetryDelay}, backing off, until it succeeds or the lease expires.", s.Lease._flowId, s.Wait);
                    });

                if (left <= TimeSpan.Zero)
                    return;
            }
        }
    }

    /// <summary>
    /// How long one renewal may take: at most a third of the lease, which leaves time for others after one that gets no
    /// answer, and at most half of what is <paramref name="left"/> of it, so that they come closer together as it nears
    /// its end. But a second in any case, which a healthy store may need over a fresh connection, and never more than a
    /// .NET timer can wait for.
    /// </summary>
    private static TimeSpan RenewalLimit(TimeSpan lease, TimeSpan left)
        => TimeSpan.FromTicks(Math.Clamp(
            Math.Min(lease.Ticks / 3, left.Ticks / 2),
            TimeSpan.TicksPerSecond,
            AsyncResponseChannelOptions.MaxTimerBackedTimeout.Ticks));

    /// <summary>One renewal, through a store of its own when the execution's may be busy (see the constructor).</summary>
    private async Task<bool> RenewAsync(CancellationToken cancellationToken)
    {
        if (_renewalScopes is null)
            return await SendRenewalAsync(_store, cancellationToken).ConfigureAwait(false);

        await using var scope = new FlowServiceScope(_renewalScopes, _flowId, _logger);
        return await SendRenewalAsync(scope.ServiceProvider.GetRequiredService<IFlowStateStore>(), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Asks the store to renew the lease, and keeps count of the calls it has not answered.</summary>
    private async Task<bool> SendRenewalAsync(IFlowStateStore store, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _unansweredRenewals);
        var renewed = await store.TryRenewLeaseAsync(_flowId, _leaseId, _options.ExecutionLeaseDuration, cancellationToken).ConfigureAwait(false);

        // Not after an exception, a cancellation included: that says nothing about what the store still does.
        Interlocked.Decrement(ref _unansweredRenewals);
        return renewed;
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
    /// </summary>
    private async Task DeadlineLoopAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested && !_lost.IsCancellationRequested)
            {
                var remaining = Remaining();

                if (remaining <= TimeSpan.Zero)
                {
                    // Marked first, logged second and guarded: a throwing logging provider must not
                    // leave LostToken live past the deadline, the one thing this loop exists to fire.
                    MarkLost();
                    SafeLog.Try(this, static lease => lease._logger.LogWarning(
                        "Durable flow {FlowId} execution lease reached its deadline without a successful renewal; abandoning this execution.",
                        lease._flowId));
                    return;
                }

                await EngineGuardTimers.Delay(
                    remaining < MaxDeadlineChunk ? remaining : MaxDeadlineChunk,
                    _timeProvider,
                    _stop.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            // Normal completion: the execution finished and disposal stopped the watcher.
        }
    }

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
    /// A renewal that never got an answer may still land at any time, however long ago it was given up on.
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

        if (Volatile.Read(ref _unansweredRenewals) == 0)
            return true;

        await EndAsync().ConfigureAwait(false);
        if (_released)
            return true;

        // Given up, and nobody can say whether it is gone. The attempt ends like one that has lost the run, and
        // so with the reason why it could not park.
        MarkLost();
        return false;
    }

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
