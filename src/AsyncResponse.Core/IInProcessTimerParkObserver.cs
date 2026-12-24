namespace AsyncResponse;

/// <summary>
/// Internal companion to <see cref="IDurableFlowExecutionObserver"/> for observers that must know
/// how a timer step actually waits. <see cref="IDurableFlowExecutionObserver.OnStepWaitingAsync"/>
/// fires before the engine decides between suspending (a delayed wake-up job) and waiting in
/// process, so an observer can only predict that choice from the remainder and the in-process
/// threshold — and the prediction is wrong for a skew-forced wake-up, which waits out a remainder
/// above the threshold in process rather than re-suspend and lose its skew proof. The test
/// harness's quiesce probe implements this so it counts such a wait as parked instead of as a job
/// still running user code.
/// </summary>
internal interface IInProcessTimerParkObserver
{
    /// <summary>
    /// A timer step of <paramref name="flowId"/> is about to wait in process until
    /// <paramref name="waitEndsAtUtc"/> (one hop: the end of this delivery's wait, not necessarily
    /// the step's due time), with its delivery open.
    /// </summary>
    void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc);

    /// <summary>
    /// The wait of an awaited step of <paramref name="flowId"/> has ended — with a response, a fault, or
    /// a cancellation — and its execution is running again. Raised before the outcome is checkpointed or
    /// surfaced to flow code, on every exit. <see cref="IDurableFlowExecutionObserver"/> reports only a
    /// completed step, and only after its checkpoint: a failure flow code catches raises nothing there,
    /// and an observer counting parked executions would go on counting that step for the rest of the
    /// run.
    /// </summary>
    void OnAwaitedStepWaitEnded(string flowId, string stepName)
    {
    }
}
