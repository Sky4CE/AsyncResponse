namespace AsyncResponse;

/// <summary>
/// A durable multi-step flow: plain sequential C# whose steps are checkpointed, so the flow can be
/// killed at any point (crash, redeploy, redelivery) and re-run safely — completed steps are
/// skipped, the in-flight awaited step is re-attached, and everything after continues.
/// <para>
/// Implement the flow as ordinary code: conditionals, loops, and data flow are all allowed. The
/// only rules are that each step has a stable unique name (names are persisted in the flow state)
/// and that step bodies are safe to re-execute when the library cannot prove they completed
/// (at-least-once, like every other delivery guarantee in AsyncResponse).
/// </para>
/// <para>
/// Register the implementation in DI (e.g. <c>services.AddScoped&lt;MyFlow&gt;()</c>) and start it with
/// <see cref="IDurableFlows.StartAsync{TFlow,TInput}"/>. The flow class name is persisted in the
/// flow state and resolved when the flow is executed or resumed — treat the class name as a wire
/// contract (rename with a forwarding type, like recovery-callback names).
/// </para>
/// </summary>
/// <typeparam name="TInput">
/// The flow's input, persisted as JSON with the flow state and handed to every (re-)execution.
/// Use one serializable record; capture nothing through closures. Not a value tuple: JSON does not
/// store its items, and a start with one is refused.
/// </typeparam>
public interface IDurableFlow<in TInput>
{
    /// <summary>
    /// The flow body. Invoked on start and on every resume/redelivery — always from the top, with
    /// completed steps skipping via their checkpoints. Must therefore be safe to call repeatedly.
    /// </summary>
    /// <param name="flow">The step context: checkpointed steps, awaited steps, progress, values.</param>
    /// <param name="input">The input the flow was started with, rehydrated from the flow state.</param>
    Task ExecuteAsync(IDurableFlowContext flow, TInput input);
}

/// <summary>
/// Terminates a durable flow run as <see cref="FlowRunStatus.Failed"/> without transport
/// redelivery. Any other exception thrown from a flow is treated as retriable: it propagates to
/// the worker transport, which redelivers the flow run with bounded attempts and dead-letters it
/// when they are exhausted.
/// </summary>
public sealed class DurableFlowFailedException : Exception
{
    /// <summary>Creates a terminal flow failure with an operator-facing message.</summary>
    public DurableFlowFailedException(string message) : base(message)
    {
    }

    /// <summary>Creates a terminal flow failure wrapping the causing exception.</summary>
    public DurableFlowFailedException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

/// <summary>
/// Thrown by <c>IDurableFlows.StartAsync</c> when the requested flow id already exists bound to a
/// different flow type or a semantically different input — the idempotent-start contract accepts
/// only exact retries. Derives from <see cref="InvalidOperationException"/> for compatibility with
/// callers that catch that. The distinct type exists so callers running deterministic-id races
/// (the scheduled-flow service, outbox-style starters) can tell <em>this id is taken with other
/// data</em> apart from every other <see cref="InvalidOperationException"/> a start can throw —
/// treating, say, an input-factory failure as a benign duplicate would report an occurrence as
/// having run when nothing ran.
/// </summary>
public sealed class DurableFlowIdConflictException : InvalidOperationException
{
    /// <summary>Creates the conflict with an operator-facing message naming the flow id.</summary>
    public DurableFlowIdConflictException(string message) : base(message)
    {
    }
}

/// <summary>
/// Thrown by <c>IDurableFlows.StartAsync</c> when the flow's start job could not be published to the
/// worker transport after retries. <b>Nothing was persisted</b>: the publish is the start's commit
/// point (the job carries the initial ledger and its execution creates the run), so a failed
/// publish leaves no orphaned <c>Running</c> ledger behind — the caller simply retries the start.
/// <see cref="FlowId"/> carries the id the start would have used, including a generated one, so a
/// retry can reuse it and stay idempotent: an identical start of an id that already exists
/// re-enqueues the existing run rather than creating a second one.
/// <para>
/// Publication is retried before this surfaces, so it means the transport stayed unavailable, not
/// that it blinked. The ambiguous case is deliberately included: a publish that may or may not
/// have landed also throws here. If it did land, the job creates and runs the flow on its own; a
/// retried start with the SAME id then dedupes against that run, while a retry with a fresh
/// generated id starts a second, independent run — supply deterministic ids where callers retry.
/// </para>
/// <para>
/// The caller's own cancellation token firing during the publish is not a dispatch failure and
/// surfaces as an <see cref="OperationCanceledException"/> instead. It is just as ambiguous, so it
/// carries the id the same way: named in its message and stored in <c>Exception.Data["FlowId"]</c>.
/// </para>
/// <para>
/// Inside the caller's transaction (a <c>TransactionScope</c>) a failed publish is not repeated. Do not repeat
/// the start in the same transaction either, which the database may already have rolled back: roll it back and
/// repeat the whole unit of work. <see cref="Exception.InnerException"/> is the transport's own error. If it
/// says that the transport cannot take part in the transaction, as Azure Service Bus cannot next to a
/// database, start the flow after it.
/// </para>
/// </summary>
public sealed class DurableFlowNotDispatchedException : InvalidOperationException
{
    /// <summary>Creates the failure for <paramref name="flowId"/>.</summary>
    public DurableFlowNotDispatchedException(string flowId, Exception? innerException = null)
        : this(
            flowId,
            $"Durable flow '{flowId}' could not be started: its worker job was not published, so nothing " +
            $"was persisted and nothing is scheduled to execute it. Retry the start with this same flow id — an " +
            $"identical start is idempotent, so a job that did land is not duplicated.",
            innerException)
    {
    }

    private DurableFlowNotDispatchedException(string flowId, string message, Exception? innerException)
        : base(message, innerException)
        => FlowId = flowId;

    /// <summary>The failure of a start inside the caller's transaction, where only that can be repeated.</summary>
    internal static DurableFlowNotDispatchedException InTransaction(string flowId, Exception innerException)
        => new(
            flowId,
            $"Durable flow '{flowId}' could not be started: its worker job was not published in the ambient transaction. " +
            "The database may have rolled that back already, so do not repeat the start inside it: roll it back and repeat the whole " +
            "unit of work. If the transport cannot take part in the transaction at all (see the inner exception), start the flow after it.",
            innerException);

    /// <summary>The id the start would have used, so a caller can retry idempotently with it.</summary>
    public string FlowId { get; }
}
