namespace AsyncResponse.Transports;

// Shared source for the transports whose settlement is a call to a broker that may not answer (SQS, Azure
// Service Bus, NATS): each csproj pulls this file in via
// <Compile Include="..\Shared\StopBudget.cs" />, so it compiles INTO each provider assembly, like
// SubscriberSupervisor.cs.

/// <summary>
/// One <c>ShutdownTimeout</c>, shared by the steps of a subscriber's stop that startup validation counts
/// as a single term. Its clock starts at the first step drawing from it, or at the stop if one is waiting then;
/// a later step gets what is left.
/// Deliveries that end side by side may share one (<see cref="Restart"/>).
/// </summary>
internal sealed class StopBudget(TimeSpan budget, TimeProvider clock)
{
    /// <summary>Marks a clock that has not been started: no timestamp is that low.</summary>
    private const long NotStarted = long.MinValue;

    private long _startedAt = NotStarted;

    /// <summary>What is left of the budget; the first call starts its clock.</summary>
    public TimeSpan Remaining()
    {
        var startedAt = Volatile.Read(ref _startedAt);
        if (startedAt == NotStarted)
        {
            var now = clock.GetTimestamp();
            var first = Interlocked.CompareExchange(ref _startedAt, now, NotStarted);
            startedAt = first == NotStarted ? now : first;
        }

        var left = budget - clock.GetElapsedTime(startedAt);
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    /// <summary>
    /// Starts the clock over, for what a handler that has just returned leaves to be settled. Nothing
    /// bounds how long a handler runs on through the stop, so what others settled before must not have
    /// used up its time. The stop still ends within one budget of the last handler. To be called only once
    /// the subscriber is stopping.
    /// </summary>
    public void Restart() => Volatile.Write(ref _startedAt, clock.GetTimestamp());

    /// <summary>
    /// Waits for a settlement. While the subscriber runs there is no limit: the message stays held, and
    /// giving up would only run its job a second time. Once <paramref name="stopping"/> has
    /// tripped the wait ends with this budget, in a <see cref="TimeoutException"/>, and the call is left
    /// running. Without that limit a call on a dead connection holds the stop for the client library's
    /// own retries, minutes long, and whatever the stop still has to do (draining the early-ACKed jobs
    /// and reporting the lost ones) never happens.
    /// </summary>
    public async ValueTask SettleAsync(ValueTask settlement, string what, CancellationToken stopping)
    {
        if (settlement.IsCompleted)
        {
            await settlement.ConfigureAwait(false);
            return;
        }

        var pending = settlement.AsTask();

        // The clock starts with the stop itself, on the thread that stops the subscriber. Another thread may get
        // round to this wait only later, and then the stop would last that much longer than startup validation counts.
        using (stopping.UnsafeRegister(static budget => ((StopBudget)budget!).Remaining(), this))
            await pending.WaitAsync(stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        if (pending.IsCompleted)
        {
            await pending.ConfigureAwait(false);
            return;
        }

        await BoundedCall.RunAsync(_ => pending, Remaining(), what, CancellationToken.None, clock).ConfigureAwait(false);
    }
}
