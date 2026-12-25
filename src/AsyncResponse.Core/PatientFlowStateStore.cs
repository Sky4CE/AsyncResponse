using System.Runtime.ExceptionServices;

namespace AsyncResponse;

/// <summary>
/// The flow store as a delivery uses it while no flow code is at work: until its run begins, and for the look at the ledger
/// with which a run goes on from a wait. A call that meets an outage (<see cref="FlowStoreOutages"/>) waits for the store in
/// hand, as a wake-up waits for a lease that somebody else holds: the place goes to the next job meanwhile, and no attempt is
/// used up. A delivery that failed at once would come back a few seconds later, and its attempts would be over long before the
/// store is back, for every run at the same time.
/// <para>
/// For <see cref="DurableFlowOptions.MaxLeaseContentionWait"/> altogether. After that the transport gets the failure, and with
/// it its limit on attempts.
/// </para>
/// </summary>
internal sealed class PatientFlowStateStore(
    IFlowStateStore inner,
    string runId,
    DurableFlowOptions options,
    DeliverySlot? slot,
    DeliveriesWithoutStore waiting,
    TimeProvider clock,
    CancellationToken hostStopping) : IFlowStateStore
{
    /// <summary>The store itself, for the lease and for the run, which deal with an outage in their own way.</summary>
    public IFlowStateStore Inner => inner;

    /// <summary>The place of the delivery.</summary>
    public DeliverySlot? Slot => slot;

    /// <summary>The stop of the host, which ends the wait.</summary>
    public CancellationToken HostStopping => hostStopping;

    /// <summary>For how long the delivery has waited for its store, all outages together. (It makes one call after the other.)</summary>
    public TimeSpan AwayFor { get; private set; }

    /// <summary>When the lease was asked for that has been granted: it counts from there (see <see cref="FlowExecutionLease"/>).</summary>
    public LeaseTermStart? LeaseAskedAt { get; private set; }

    public void ValidateCreate(string flowId, FlowState state, TimeSpan ttl) => inner.ValidateCreate(flowId, state, ttl);

    /// <summary>One that got no answer may have been carried out. The caller finds the ledger then, and it is that of the same start.</summary>
    public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        => AskAsync(token => inner.TryCreateAsync(flowId, state, ttl, token), cancellationToken);

    public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        => AskAsync(token => inner.LoadAsync(flowId, token), cancellationToken);

    public Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        => AskAsync(token => inner.LoadCurrentAsync(flowId, token), cancellationToken);

    public Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
        => AskAsync(token => inner.ObserveLeaseAsync(flowId, token), cancellationToken);

    /// <summary>One that got no answer may have been granted. A store gives a lease again to the one who has it.</summary>
    public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => AskAsync(
            token =>
            {
                LeaseAskedAt = LeaseTermStart.Now(clock);
                return inner.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, token);
            },
            cancellationToken);

    public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        => inner.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

    public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        => inner.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

    public Task<bool> TryUpdateAsync(
        string flowId,
        FlowState state,
        long expectedRevision,
        TimeSpan ttl,
        string? leaseId = null,
        CancellationToken cancellationToken = default)
        => inner.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

    public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
        => inner.TryDeleteAsync(flowId, cancellationToken);

    /// <summary>
    /// Makes <paramref name="call"/>, and makes it again for as long as the store is away. It may be made of several calls to the
    /// store, if it may begin anew.
    /// </summary>
    /// <param name="call">The call.</param>
    /// <param name="cancellationToken">For the call. Once it has tripped, what the call throws is no outage.</param>
    /// <exception cref="DurableFlowInterruptedException">The host has stopped first.</exception>
    public async Task<T> AskAsync<T>(Func<CancellationToken, Task<T>> call, CancellationToken cancellationToken)
    {
        Exception outage;
        try
        {
            return await call(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsOutage(ex))
        {
            outage = ex;
        }

        var since = clock.GetTimestamp();
        waiting.Add();
        try
        {
            for (var failures = 1; ; failures++)
            {
                await PauseAsync(outage, failures, since).ConfigureAwait(false);
                try
                {
                    var answer = await call(cancellationToken).ConfigureAwait(false);
                    waiting.NoteReturn(runId, clock.GetElapsedTime(since));
                    return answer;
                }
                catch (Exception ex) when (IsOutage(ex))
                {
                    outage = ex;
                }
            }
        }
        finally
        {
            waiting.Remove();
            AwayFor += clock.GetElapsedTime(since);
        }

        bool IsOutage(Exception ex) => !cancellationToken.IsCancellationRequested && FlowStoreOutages.IsOutage(inner, ex);
    }

    /// <summary>The pause before the next try. Throws when there is to be none.</summary>
    private async Task PauseAsync(Exception outage, int failures, long since)
    {
        var left = options.MaxLeaseContentionWait - AwayFor - clock.GetElapsedTime(since);
        if (left <= TimeSpan.Zero || FlowStoreOutages.IsTooOften(failures, options.MaxLeaseContentionWait))
            ExceptionDispatchInfo.Throw(outage);

        waiting.NoteOutage(runId, outage, options.MaxLeaseContentionWait);
        slot?.Leave();
        var pause = FlowStoreOutages.PauseAfter(inner, outage, AsyncResponseRetry.Backoff(failures, FlowStoreOutages.BaseDelay, FlowStoreOutages.MaxDelay));
        await EngineGuardTimers.Delay(pause < left ? pause : left, clock, hostStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await FlowStoreOutages.PauseForRealAsync().ConfigureAwait(false);
        if (hostStopping.IsCancellationRequested)
        {
            throw new DurableFlowInterruptedException(
                $"Host is stopping; durable flow '{DiagnosticText.EscapedExcerpt(runId, DurableFlowOptions.MaxFlowIdLength)}' was waiting for its flow store, which is away, and its wake-up is abandoned for redelivery.",
                outage);
        }
    }
}
