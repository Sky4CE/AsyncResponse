using System.Text.Json.Serialization;

namespace AsyncResponse;

/// <summary>Lifecycle of a durable flow run.</summary>
public enum FlowRunStatus
{
    /// <summary>The run is executing or waiting to be (re-)executed.</summary>
    Running = 0,

    /// <summary>The flow body completed; every step checkpointed as done.</summary>
    Succeeded = 1,

    /// <summary>
    /// The run was terminally failed — by a <see cref="DurableFlowFailedException"/>, or by the
    /// lost-subscriber failure route of an awaited step.
    /// </summary>
    Failed = 2,

    /// <summary>
    /// The run is parked by an operator (<see cref="IDurableFlows.SuspendAsync"/>). Wake-ups and failure
    /// signals are ignored while suspended, so a dead-lettered run cannot be resurrected or terminally
    /// failed behind the operator's back by a late response. A recovered TERMINAL response is not discarded:
    /// it is checkpointed into the suspended run's ledger without waking it, so un-parking
    /// replays from that preserved result. Not terminal: <see cref="IDurableFlows.ResumeAsync"/> sets the
    /// status back to <see cref="Running"/> and replays the run from its checkpoints. A parent awaiting a
    /// suspended child keeps waiting.
    /// </summary>
    Suspended = 3
}

/// <summary>
/// The persisted state of one durable flow run: which steps completed (with memoized results),
/// which awaited step is in flight, and the run's status. This is the flow's entire durable
/// memory — the "ledger" of the checkpointed-flow pattern, owned by the library.
/// <para>
/// <b>Contract warning:</b> instances are serialized into the flow state store and must remain
/// readable across deployments. Treat property names as a wire contract — additive changes only;
/// <see cref="SchemaVersion"/> lets readers reject entries written with an unrecognized schema
/// (see <see cref="FlowStateSchema"/>).
/// </para>
/// </summary>
public sealed class FlowState
{
    /// <summary>The required wire schema version this state was written with.</summary>
    [JsonRequired]
    public int SchemaVersion { get; set; } = FlowStateSchema.Current;

    /// <summary>
    /// Optimistic-concurrency revision maintained by durable flow stores. It starts at zero and is
    /// incremented on every conditional checkpoint so a stale executor cannot overwrite newer state.
    /// </summary>
    public long Revision { get; set; }

    /// <summary>The flow run id.</summary>
    public string? FlowId { get; set; }

    /// <summary>Full name of the flow class, resolved through DI on every (re-)execution.</summary>
    public string? FlowTypeName { get; set; }

    /// <summary>Full name of the input type.</summary>
    public string? InputTypeName { get; set; }

    /// <summary>The flow input, serialized as JSON.</summary>
    public string? InputJson { get; set; }

    /// <summary>The run's lifecycle status.</summary>
    public FlowRunStatus Status { get; set; }

    /// <summary>
    /// The most recent progress or outcome message (operator-facing). A failure's message longer
    /// than 8,192 characters is stored cut, ending in a truncation marker: recording a failure must
    /// not fail on the size of its text. The logs keep the whole of it.
    /// </summary>
    public string? LastMessage { get; set; }

    /// <summary>UTC timestamp the run was created.</summary>
    public DateTime? CreatedAtUtc { get; set; }

    /// <summary>UTC timestamp of the last persisted change.</summary>
    public DateTime? UpdatedAtUtc { get; set; }

    /// <summary>How many times the flow body has been entered (start, resumes, redeliveries).</summary>
    public int Attempts { get; set; }

    /// <summary>
    /// How many executions in a row have led nowhere: the flow was entered, and since then no step, timer or child
    /// flow has completed, and no value was stored under a new key. An execution that takes up a wait again which an
    /// earlier one began does not count, unless flow code goes on without what it waited for.
    /// <para>
    /// While there are few, a wake-up that has to wait may be published anew, so that it waits under a message with a
    /// delivery count of one: the end of a process that a run only waits in costs it no attempt then. From the fifth on
    /// the deliveries of the message count, and the limit of the transport ends a run that gets no further.
    /// </para>
    /// Additive wire property: absent while there is none, on ledgers written before it existed, and after a write
    /// by a host that does not know it.
    /// </summary>
    public int? AttemptsWithoutProgress { get; set; }

    /// <summary>Per-step checkpoints, keyed by the step's stable name.</summary>
    public Dictionary<string, FlowStepState>? Steps { get; set; }

    /// <summary>The flow's user key/value bag (values serialized as JSON).</summary>
    public Dictionary<string, string>? Values { get; set; }

    /// <summary>Parent flow run id when this run was started by <see cref="IDurableFlowContext.AwaitChildFlowAsync{TFlow, TInput}"/>.</summary>
    public string? ParentFlowId { get; set; }

    /// <summary>Parent step name that is waiting for this child flow, when any.</summary>
    public string? ParentStepName { get; set; }

    /// <summary>
    /// Serialized ambient context captured when the run was started (see
    /// <see cref="IAsyncResponseContextPropagator"/>), restored before every (re-)execution —
    /// which may happen in a different deployment. <c>null</c> when there was none: the run then executes
    /// without one, whoever wakes it up.
    /// </summary>
    public Dictionary<string, string>? Context { get; set; }

    /// <summary>
    /// Retention floor: the earliest UTC instant this ledger may be allowed to expire, stamped when
    /// this run — or a descendant flow waiting on this chain — starts to wait on a timer or an awaited
    /// response, however short: the end of the wait plus the ordinary idle <c>StateExpiry</c>. On an
    /// ancestor it is set a tenth of <c>StateExpiry</c> further out, so a child's next waits find it
    /// covered instead of rewriting the ancestor's ledger each time. Every ledger write of a
    /// non-terminal run honors it: the TTL a checkpoint stamps is raised to reach this instant, so a
    /// concurrent checkpoint that knows nothing about the wait (an ancestor's replay, an executor's
    /// per-attempt save) cannot shrink the retention back under one that is still in progress.
    /// Additive wire property: absent on ledgers written before it existed and on runs that never
    /// waited. Ignored once the run is terminal.
    /// </summary>
    public DateTime? RetainUntilUtc { get; set; }

    /// <summary>
    /// The UTF-8 size of the JSON a store last read for, or serialized from, this instance, until
    /// the ledger-growth warning takes it (Core's <c>FlowStateSize</c>). Never persisted.
    /// </summary>
    [JsonIgnore]
    internal long? MeasuredUtf8Bytes { get; set; }
}

/// <summary>One step's checkpoint inside <see cref="FlowState"/>.</summary>
public sealed class FlowStepState
{
    /// <summary>Whether the step completed; completed steps are skipped on re-runs.</summary>
    public bool Completed { get; set; }

    /// <summary>The step's memoized result (or terminal response payload), serialized as JSON.</summary>
    public string? ResultJson { get; set; }

    /// <summary>
    /// The correlation id of the in-flight awaited operation — the breadcrumb a re-run uses to
    /// re-attach instead of re-triggering. Cleared when the step completes.
    /// </summary>
    public string? PendingCorrelationId { get; set; }

    /// <summary>
    /// Full name of the awaited step's declared response type, recorded alongside
    /// <see cref="PendingCorrelationId"/>. Lost-subscriber recovery serializes its checkpoint AS
    /// this type so the wire shape replay deserializes (polymorphic discriminators included) —
    /// the recovered payload's runtime type may be a derived type whose runtime-type
    /// serialization would not round-trip through the declared type. Cleared when the step
    /// completes. Additive: absent on ledgers written before it existed, in which case recovery
    /// falls back to the payload's runtime type.
    /// </summary>
    public string? PendingPayloadTypeFullName { get; set; }

    /// <summary>
    /// The awaited step's fault deadline — the first arm's instant plus its resolved wait window —
    /// persisted alongside <see cref="PendingCorrelationId"/> so a re-attaching execution arms the
    /// REMAINDER of the window instead of a fresh full one: the fault clock survives crashes,
    /// redeliveries, and lease losses, and a deadline found already elapsed faults the step exactly
    /// like a live timeout. Additive wire property: absent on ledgers written before it existed,
    /// and for waits whose effective window is unknown — such re-attaches arm the full window
    /// again. Not cleared when the step completes: it then tells which deadline the step had.
    /// </summary>
    public DateTime? AwaitDeadlineUtc { get; set; }

    /// <summary>
    /// Whether the last attempt of this step faulted (timeout or exception); a faulted awaited
    /// step is restarted fresh instead of re-attached.
    /// </summary>
    public bool Faulted { get; set; }

    /// <summary>The step's most recent message (progress or failure); a long failure message is cut like <see cref="FlowState.LastMessage"/>.</summary>
    public string? Message { get; set; }

    /// <summary>Child flow run id when this checkpoint is waiting for a child flow.</summary>
    public string? ChildFlowId { get; set; }

    /// <summary>
    /// The durable timer's due time when this step is a <c>DelayAsync</c>/<c>DelayUntilAsync</c>
    /// timer. Persisted when the timer is first reached, so replays wait out the <em>remainder</em>
    /// instead of restarting the delay, and a wake-up delivered early re-parks until this instant.
    /// Not cleared when the step completes: it then tells when the timer was due. Additive wire
    /// property: absent on ledgers written before timers existed.
    /// </summary>
    public DateTime? WakeAtUtc { get; set; }

    /// <summary>UTC timestamp the step completed.</summary>
    public DateTime? CompletedAtUtc { get; set; }
}

/// <summary>
/// Wire-schema version stamp for <see cref="FlowState"/>. Readers reject versions not explicitly
/// supported by the build instead of guessing compatibility.
/// </summary>
public static class FlowStateSchema
{
    /// <summary>The current wire schema version written by this build.</summary>
    public const int Current = 1;

    /// <summary>
    /// Returns <c>true</c> only for a schema version explicitly supported by this build. An older
    /// version is added only together with a tested migration path for it.
    /// </summary>
    public static bool IsReadable(int entryVersion) => entryVersion == Current;
}
