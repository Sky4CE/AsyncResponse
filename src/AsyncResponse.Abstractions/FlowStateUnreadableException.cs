namespace AsyncResponse;

/// <summary>
/// Thrown when a durable-flow ledger row exists but this build cannot interpret it: its JSON is
/// malformed, a field the store needs is missing, the flow id or the revision inside its JSON is
/// not the one it is stored under, or it carries a schema version outside
/// <see cref="FlowStateSchema.IsReadable"/>.
/// <para>
/// It keeps apart two answers of <see cref="IFlowStateStore.LoadAsync"/>. A <c>null</c> load means
/// the run is genuinely gone — never started, already pruned, TTL expired — and the only correct
/// response is to acknowledge the wake-up and stop. An unreadable ledger means the opposite: the
/// run is still there, still <see cref="FlowRunStatus.Running"/>, and the message being handled is
/// very likely its only remaining wake-up. A replica that took the second for the first would
/// report success and acknowledge that wake-up, and a live flow would be left with nothing to
/// resume it.
/// </para>
/// <para>
/// The realistic source is a rolling deployment, which is what the schema gate is for: an older
/// replica draws a job whose ledger a newer replica has already rewritten. Throwing routes that job
/// into the transport's normal retry/dead-letter path, where a replica that <em>can</em> read the
/// ledger gets its turn and an operator sees the ones that nothing can.
/// </para>
/// </summary>
public sealed class FlowStateUnreadableException : InvalidOperationException
{
    /// <summary>Creates the exception for <paramref name="flowId"/>.</summary>
    public FlowStateUnreadableException(string flowId, string reason, Exception? innerException = null)
        : base(
            $"Durable flow '{flowId}' has a stored ledger that this build cannot read ({reason}). " +
            "The run still exists and must not be acknowledged as complete; the delivery is retried " +
            "or dead-lettered so a build that can read it, or an operator, resolves it.",
            innerException)
    {
        FlowId = flowId;
        Reason = reason;
    }

    /// <summary>The flow whose ledger could not be read.</summary>
    public string FlowId { get; }

    /// <summary>Why the ledger could not be read, for metrics and operator triage.</summary>
    public string Reason { get; }
}
