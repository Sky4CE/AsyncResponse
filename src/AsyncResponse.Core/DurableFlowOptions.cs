namespace AsyncResponse;

/// <summary>
/// Common options for durable flows (<see cref="IDurableFlows"/>), configured on the selected
/// <c>With*DurableFlows(...)</c> registration. Provider option types derive from this class so
/// flow-engine and state-store settings live in one configuration block.
/// </summary>
public class DurableFlowOptions
{
    /// <summary>
    /// The portable flow-id length contract in UTF-16 characters: the longest final flow id every
    /// bundled state store accepts (SQL Server, MySQL, Oracle, and EF Core declare <c>flow_id</c>
    /// as a 400-character column). Every id is validated when its state is created — root ids
    /// passed to <see cref="IDurableFlows.StartAsync{TFlow,TInput}"/>, composed child ids
    /// (<c>{parentId}:{stepName}</c>), and scheduled occurrence ids
    /// (<c>sched:{name}:{timestamp}</c>, validated at registration) — so an id cannot work on one
    /// store and fail on another, or work as a root and fail once a suffix is appended.
    /// <para>
    /// Length is only one of the three portability rules; see <see cref="MaxFlowIdBytes"/> and the
    /// character restrictions documented with it.
    /// </para>
    /// </summary>
    public const int MaxFlowIdLength = 400;

    /// <summary>
    /// The portable flow-id size contract in UTF-8 <em>bytes</em> — the Cosmos DB id limit, which
    /// a 400-character id cannot be assumed to satisfy: characters outside the Basic Latin range
    /// cost two to four bytes each, so 400 CJK characters are 1200 bytes.
    /// <para>
    /// Ids must also avoid <c>/</c>, <c>\</c>, <c>?</c> and <c>#</c> (Cosmos rejects them outright),
    /// control characters, line and paragraph separators (U+2028, U+2029) and controls of the writing
    /// direction (such as U+200E). Ids are compared ORDINALLY everywhere, and the relational stores
    /// pin a binary collation on the column so the database agrees — two ids differing only in
    /// case are two different flows.
    /// </para>
    /// </summary>
    public const int MaxFlowIdBytes = 1023;

    /// <summary>
    /// How long persisted flow state lives; the TTL is refreshed on every checkpoint, so it bounds
    /// the *idle* time of a run, not its total duration. Must comfortably exceed the longest gap
    /// between checkpoints. An awaited step or a timer is no such gap: its ledger is kept for the
    /// whole wait plus this value. A wait made through <c>IAsyncResponseBuilder</c> inside a local
    /// step's body does count: such a step can outlast the ledger, and the run is then lost. The
    /// default is double the 7-day default step-timeout chain (<see cref="DefaultStepTimeout"/> →
    /// channel <c>DefaultTimeout</c> → <c>RecoveryStateExpiry</c>). Default: 14 days.
    /// </summary>
    public TimeSpan StateExpiry { get; set; } = TimeSpan.FromDays(14);

    /// <summary>
    /// Default timeout for awaited steps that don't pass one explicitly. <c>null</c> uses the
    /// configured channel's default wait timeout.
    /// </summary>
    public TimeSpan? DefaultStepTimeout { get; set; }

    /// <summary>
    /// Distributed execution-lease duration. A worker renews the lease while flow code is running;
    /// another replica may take over after this interval if the worker disappears. A checkpoint that the flow store cannot
    /// take because it is down is repeated for as long. Default: 1 minute.
    /// </summary>
    public TimeSpan ExecutionLeaseDuration { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How often an active execution renews its lease. Must be shorter than
    /// <see cref="ExecutionLeaseDuration"/>. A renewal that gets no answer counts as failed after a third of the
    /// lease, or half of what is left of it if that is less (but not under a second), and is repeated like any other
    /// that fails. Default: 20 seconds.
    /// </summary>
    public TimeSpan ExecutionLeaseRenewInterval { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// The longest one wake-up stays parked behind an execution lease held by another worker
    /// because of the expiry the STORE reports for it. A wake-up that meets a held lease waits the
    /// holder's <em>persisted</em> expiry out (so a deployment that shortened
    /// <see cref="ExecutionLeaseDuration"/> still takes over a crashed owner's longer lease), and
    /// that expiry is data the waiting host does not control: a store clock hours ahead of this
    /// host, or an expiry column that reads back shifted, would otherwise park the delivery for as
    /// long as the bad value says, polling the store the whole time.
    /// Past this budget the wake-up fails with <c>DurableFlowLeaseContendedException</c> and the
    /// worker transport redelivers it, exactly as when the lease outlives its persisted expiry.
    /// This host's own lease window (<see cref="ExecutionLeaseDuration"/> +
    /// <see cref="ExecutionLeaseRenewInterval"/>) is always waited, whatever this is set to. Raise
    /// it when a deployment legitimately issues leases longer than the default. Default: 1 hour.
    /// <para>
    /// Also how long one delivery waits for a flow store that is down, while other jobs run: a wake-up or a start from its
    /// first call on, a flow that only waits from the end of its lease on. Past it the delivery goes back to the worker
    /// transport, as a failed attempt as a rule: it may be this host alone that cannot reach the store, and another one takes
    /// the run then.
    /// </para>
    /// </summary>
    public TimeSpan MaxLeaseContentionWait { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How long after the ledger was last written — by a checkpoint or by an earlier report —
    /// <c>ReportProgressAsync</c> does not write it again for a message alone. A report inside the
    /// interval is held back, and a newer one replaces it: the run's next checkpoint stores it, and a
    /// local step stores it before its body starts. Set to zero to persist every report.
    /// Default: 1 second.
    /// </summary>
    public TimeSpan ProgressPersistenceInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Timer remainders at or under this threshold wait in process (under the execution lease)
    /// instead of suspending the run for a delayed wake-up job — a broker round-trip for a
    /// two-second sleep costs more than it frees. Longer remainders suspend when the registered
    /// transport supports native delayed delivery (<see cref="IDelayedWorkerTransport"/>); on
    /// transports without it every timer waits in process regardless of this value. Zero always
    /// prefers suspension. On every transport this is also the longest timer that may run inside the
    /// trigger of an awaited step, where a run cannot be suspended. Default: 10 seconds.
    /// </summary>
    public TimeSpan TimerInProcessThreshold { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The longest a durable timer holds ONE worker delivery while it waits in process. A timer
    /// that cannot suspend (the transport has no native delayed delivery, or the remainder is under
    /// <see cref="TimerInProcessThreshold"/>) waits under the execution lease with its delivery
    /// unsettled, and some brokers cap how long that may last no matter how alive the handler is
    /// (<see cref="IWorkerTransportInFlightLimit"/>: Google Pub/Sub's <c>MaxTotalAckExtension</c>,
    /// RabbitMQ's <c>consumer_timeout</c>, SQS's 12-hour visibility ceiling) — past it the broker
    /// hands the same job to another consumer while the first handler is still sleeping. A longer
    /// sleep is therefore waited in hops: the timer parks for at most this long, then checkpoints,
    /// publishes an immediate wake-up for the run and ends the delivery; the wake-up replays to
    /// the same timer (its due time is checkpointed) and parks the next hop under a fresh
    /// delivery whose in-flight clock starts again.
    /// <para>
    /// <c>null</c> (the default) derives the hop from the transport: half of the ceiling it
    /// advertises — never more than the delivery has left of that ceiling once the steps before
    /// the timer ran, less a tenth of it as headroom — or, when it advertises none, one wait for
    /// the whole remainder up to the ~49.7-day .NET timer ceiling (a longer sleep is waited in hops
    /// of that length). A value can only shorten a transport-derived hop (the shorter of the two
    /// applies) or supply one for a transport that advertises no ceiling, e.g. a custom transport
    /// or a broker policy the library cannot see. Must be positive and at most the .NET timer
    /// ceiling (~49.7 days). For timers only; the guide on timers says when an awaited step is handed over.
    /// </para>
    /// </summary>
    public TimeSpan? MaxInProcessParkDuration { get; set; }

    /// <summary>
    /// Ledger size, in bytes, past which the executor logs a warning naming the flow — once when the
    /// threshold is first crossed and again at each doubling, so a long run logs a handful of times,
    /// not once per step. The size is the UTF-8 length of the ledger as the store serialized it for
    /// the write, the same bytes its <c>MaxStateBytes</c> judges; a custom store that does not
    /// measure it is judged by a lower-bound estimate. Every checkpoint rewrites the <em>whole</em>
    /// ledger, so persistence cost grows with each completed step: a run of N steps with similar
    /// result sizes serializes about N²/2 step-results over its lifetime, and the store's
    /// <c>MaxStateBytes</c> (or the provider's item cap) is the hard limit. The warning is the early
    /// signal to keep step results small (persist large data yourself and pass references) or to
    /// partition a long history into child flows. <c>null</c> disables it. Must be positive. Default:
    /// 512 KiB; the DynamoDB store's options default it to 256 KiB, under that store's 350 000-byte
    /// <c>MaxStateBytes</c>.
    /// <para>
    /// A threshold at or above the store's <c>MaxStateBytes</c> could never fire before the cap
    /// refuses a checkpoint. Left at its default, it is lowered to three quarters of the cap; set
    /// explicitly, the bundled stores refuse it when they validate their options.
    /// </para>
    /// </summary>
    public long? LedgerSizeWarningBytes
    {
        get => _ledgerSizeWarningBytes;
        set
        {
            _ledgerSizeWarningBytes = value;
            LedgerSizeWarningBytesConfigured = true;
        }
    }

    private long? _ledgerSizeWarningBytes = 512 * 1024;

    /// <summary>
    /// Whether the application chose <see cref="LedgerSizeWarningBytes"/>: a value it set is
    /// validated against the store's cap, a default is fitted under it (see
    /// <see cref="EffectiveLedgerSizeWarningBytes"/>).
    /// </summary>
    internal bool LedgerSizeWarningBytesConfigured { get; private set; }

    /// <summary>A store's own default for <see cref="LedgerSizeWarningBytes"/>, which does not count as the application's choice.</summary>
    internal void SetLedgerSizeWarningBytesDefault(long? value) => _ledgerSizeWarningBytes = value;

    /// <summary>
    /// The threshold the ledger-growth warning uses: <see cref="LedgerSizeWarningBytes"/>, except
    /// that a default at or above the store's <see cref="IFlowStateSizeCap.MaxStateBytes"/> is
    /// lowered to three quarters of the cap. Left above it, the default would never fire, and a
    /// growing ledger would be refused before it is ever warned about: an application may configure
    /// any cap, also one below 512 KiB.
    /// </summary>
    internal long? EffectiveLedgerSizeWarningBytes
        => _ledgerSizeWarningBytes is { } warning
            && !LedgerSizeWarningBytesConfigured
            && this is IFlowStateSizeCap { MaxStateBytes: { } cap }
            && warning >= cap
                ? cap - cap / 4
                : _ledgerSizeWarningBytes;

    /// <summary>
    /// Maximum distinct steps retained in one run. Default: 256. A new step beyond this budget
    /// fails terminally BEFORE its side effects; replay of existing steps is always allowed.
    /// Bound long histories with child flows and keep large results in external storage.
    /// Every checkpoint still writes the whole ledger: this bounds history growth, it does not
    /// make checkpoints incremental. Set null to opt out after measuring the workload.
    /// </summary>
    public int? MaxRetainedSteps { get; set; } = 256;

    /// <summary>
    /// Accepts the risk of running the worker subscriber in early ACK (<c>AckAfterEnqueue</c>)
    /// while durable flows are registered, suppressing the startup error. Durable-flow wake-ups
    /// ride the worker queue and rely on broker redelivery for crash recovery; with early ACK, a
    /// process crash after the ACK but before execution strands the run as <c>Running</c> with no
    /// lease and no queued job, and only an operator <c>ResumeAsync(flowId)</c> can revive it.
    /// A host stop adds a second loss mode: a wake-up already ACKed that the engine hands back on
    /// the stopping host cannot be redelivered. Worker subscribers take no new delivery from
    /// <c>ApplicationStopping</c> on, but a job queued before the stop can still reach such a wait;
    /// transports that can dead-letter write a <c>handed_back_after_commit</c> copy, while Azure
    /// Service Bus, SQS and Google Pub/Sub only report it through <c>OnBackgroundFailure</c>
    /// (logged at Error) — resume the flow explicitly.
    /// Leave <c>false</c> (the default) unless that loss mode is acceptable. Default: false.
    /// </summary>
    public bool AllowEarlyAckWorkerSubscriber { get; set; }

    /// <summary>
    /// Validation of <see cref="MaxInProcessParkDuration"/>, part of every durable-flow option check
    /// (<c>FlowStateConcurrency.ValidateOptions</c>: host startup, the executor, the starter): the
    /// hop arms a BCL timer, so an over-ceiling value would pass registration and throw only when
    /// the first timer parks — inside a delivery, as a retriable failure that dead-letters the run —
    /// and a non-positive one would turn every in-process timer into a hot hand-over loop.
    /// </summary>
    internal void ValidateInProcessPark()
    {
        if (MaxInProcessParkDuration is { } park)
            AsyncResponseChannelOptions.EnsureTimerBacked(park, nameof(DurableFlowOptions), nameof(MaxInProcessParkDuration));
    }
}

/// <summary>
/// Options of a durable-flow store that refuses a ledger over a serialized size, so the ledger-growth
/// warning can be fitted under that cap (see <see cref="DurableFlowOptions.EffectiveLedgerSizeWarningBytes"/>).
/// </summary>
internal interface IFlowStateSizeCap
{
    /// <summary>The store's serialized-ledger budget in bytes; <c>null</c> when unlimited.</summary>
    long? MaxStateBytes { get; }
}
