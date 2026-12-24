namespace AsyncResponse;

/// <summary>
/// Thrown when a durable-flow wake-up could not acquire the execution lease and cannot be
/// acknowledged as a duplicate either: it found no proof that the run is executing on a live worker,
/// or it proved a live worker that is executing <em>this same job</em>.
/// <para>
/// A held lease is not proof of a live holder: the holder may have died inside its unexpired
/// lease window, and the message being handled is then very likely the run's only remaining
/// wake-up. The engine acknowledges a contended wake-up as a duplicate only on evidence — the
/// lease was renewed or taken over while the wake-up waited (see
/// <see cref="IFlowStateStore.ObserveLeaseAsync"/>) — never because its <em>own</em> configured
/// lease window elapsed: the lease in the way may have been issued by another deployment with a
/// longer <c>ExecutionLeaseDuration</c>, and acknowledging on local configuration would strand such
/// a run as <see cref="FlowRunStatus.Running"/> forever.
/// </para>
/// <para>
/// In the second case a broker in-flight ceiling lapsed under a running handler and the broker
/// handed the same job out again. The holder is alive, but this delivery is the only copy of the
/// wake-up the broker still has: acknowledged, nothing would be redelivered if the holder's process
/// ended. It is thrown as soon as the holder has renewed its lease once, on a transport that cannot
/// delay a publish; how soon the wake-up is looked at again is up to that transport. One that can
/// delay gets a copy of the wake-up instead, due after the lease, unless the run gets no further
/// (<see cref="FlowState.AttemptsWithoutProgress"/>): a copy begins with a delivery count of one, and
/// such a run has to reach the delivery limit.
/// </para>
/// <para>
/// Throwing keeps the wake-up with the worker transport, whose retry policy redelivers it and
/// whose dead-letter queue is the alarm if the contention never resolves.
/// </para>
/// </summary>
public sealed class DurableFlowLeaseContendedException : InvalidOperationException
{
    /// <summary>Creates the exception for <paramref name="flowId"/>.</summary>
    public DurableFlowLeaseContendedException(string flowId, string reason)
        : base(
            $"Durable flow '{flowId}' wake-up could not acquire the execution lease and cannot be acknowledged as a duplicate ({reason}). " +
            "The worker transport keeps it and redelivers it.")
    {
        FlowId = flowId;
        Reason = reason;
    }

    /// <summary>The flow whose execution lease stayed contended.</summary>
    public string FlowId { get; }

    /// <summary>Why the contention could not be resolved, for operator triage.</summary>
    public string Reason { get; }

    /// <summary>
    /// Whether the lease is held by a live execution of <em>this same job</em>: the second case above.
    /// Nothing failed, and the contention ends by itself, because the holder either finishes the run or
    /// dies and lets the lease lapse. A transport that counts delivery attempts itself should therefore
    /// keep the job and try it again without counting. False in the first case, which may never end (a
    /// store that reports no leases, a skewed clock), and for a run that gets no further where another
    /// one would get a copy of its wake-up: those have to count.
    /// </summary>
    public bool IsHeldByOwnJob { get; init; }
}
