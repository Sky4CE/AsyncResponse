namespace AsyncResponse;

/// <summary>
/// Internal companion to <see cref="IAsyncResponseWaiter{T}"/>, implemented by every channel's
/// waiter, for a caller whose wait ends although the wait itself has not: a durable-flow execution
/// that lost its lease stops waiting, and the run's next execution re-attaches to the same
/// correlation id. An ordinary dispose deletes the wait's lost-subscriber recovery registration, so
/// a response landing between the two executions would find neither a subscriber nor a registration
/// and be dropped: an outage of the flow store would lose responses that a crash of the process
/// keeps.
/// </summary>
internal interface IRecoveryRetainingWaiter
{
    /// <summary>
    /// Ends the wait exactly as <see cref="IAsyncDisposable.DisposeAsync"/> does — deliveries already
    /// accepted are drained, the subscription ends, and the response task is terminal once this
    /// completes — but leaves the recovery registration armed, to be consumed by lost-subscriber
    /// recovery or to expire. A response the drain still delivered has settled the wait, so its
    /// registration is deleted as usual. Idempotent, and a later <c>DisposeAsync</c> is a no-op: it
    /// must not delete what this kept.
    /// </summary>
    ValueTask DisposeKeepingRecoveryAsync();
}
