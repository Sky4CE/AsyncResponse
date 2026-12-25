namespace AsyncResponse;

/// <summary>
/// Ends the wake-up of a run that gets no further, on a transport that counts its attempts only for as long as the process lives (see
/// <see cref="DeliverySlot.AttemptLimit"/>). That transport dead-letters the wake-up at once, without another attempt.
/// </summary>
internal sealed class DurableFlowGivenUpException(string flowId, int executions)
    : Exception(
        $"The last {executions} executions of durable flow '{flowId}' have led nowhere: each has failed, or ended with its process, before a step was completed. " +
        "Its wake-up is given up without another one. Look for what ends the process or fails the flow, then wake the run up with " +
        $"{nameof(IDurableFlows)}.{nameof(IDurableFlows.ResumeAsync)}; it has all its attempts again.")
{
    /// <summary>How many executions in a row have led nowhere.</summary>
    public int Executions { get; } = executions;
}
