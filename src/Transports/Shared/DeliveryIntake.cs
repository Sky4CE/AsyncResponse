namespace AsyncResponse.Transports;

// Shared source for the transports whose subscriber hands its deliveries to DeliverySlots and gives back
// what it has received but not started with a call of its own (SQS, Azure Service Bus): each csproj pulls
// this file in via <Compile Include="..\Shared\DeliveryIntake.cs" />, so it compiles INTO each provider
// assembly, like SubscriberSupervisor.cs.

/// <summary>
/// Whether a subscriber still starts deliveries. Its receive loop asks before every receive, and every
/// delivery asks before user code runs: it may have waited for its turn for a long time by then.
/// </summary>
internal sealed class DeliveryIntake(WorkerIntakeGate? gate, CancellationToken stopping) : IDisposable
{
    /// <summary>Trips whenever <see cref="IsClosed"/> turns true, for a delivery that waits for its turn.</summary>
    private readonly CancellationTokenSource _closed = CancellationTokenSource.CreateLinkedTokenSource(
        stopping,
        gate?.HostStopping ?? CancellationToken.None);

    /// <summary>
    /// <c>true</c> once nothing more is to be started: the subscriber is stopping, on the worker role the
    /// host is, or the flow engine has said so (<see cref="Close"/>).
    /// </summary>
    public bool IsClosed => stopping.IsCancellationRequested || HostIsStopping || _closed.IsCancellationRequested;

    /// <summary>Whether the worker role's host-stop gate is what closed the intake.</summary>
    public bool HostIsStopping => gate?.IsClosed == true;

    /// <summary>
    /// The flow engine has handed a delivery back because the host is stopping. Every job started from now
    /// on would be handed back the same way, and among them are the wake-ups that the engine publishes for a
    /// replica that goes on running. The gate says the same earlier, where the host registers a lifetime.
    /// </summary>
    public void Close() => _closed.Cancel();

    /// <summary>
    /// Waits until it is the turn of the delivery on this async flow (<see cref="DeliverySlots"/>).
    /// <c>false</c> when it is not to be started any more: the intake has closed, or its turn has not come
    /// within <paramref name="patience"/>, for a delivery whose hold ends by itself. The caller gives it back then.
    /// </summary>
    public async Task<bool> WaitForTurnAsync(TimeSpan patience, TimeProvider clock)
    {
        // Left behind when the wait ends first: the slot goes with the delivery.
        var turn = DeliverySlot.TakeTurnAsync();
        if (!turn.IsCompleted)
            await turn.WaitAsync(patience, clock, _closed.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        return turn.IsCompleted && !IsClosed;
    }

    /// <inheritdoc/>
    public void Dispose() => _closed.Dispose();
}
