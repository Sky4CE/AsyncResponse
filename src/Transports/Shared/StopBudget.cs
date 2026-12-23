namespace AsyncResponse.Transports;

// Shared source for the transports whose settlement is a call to a cloud service (SQS, Azure Service
// Bus): each csproj pulls this file in via <Compile Include="..\Shared\StopBudget.cs" />, so it
// compiles INTO each provider assembly, like SubscriberSupervisor.cs.

/// <summary>
/// One <c>ShutdownTimeout</c>, shared by the steps of a subscriber's stop that startup validation counts
/// as a single term. Its clock starts at the first step drawing from it; a later step gets what is left.
/// </summary>
internal sealed class StopBudget(TimeSpan budget, TimeProvider clock)
{
    private long? _startedAt;

    /// <summary>What is left of the budget; the first call starts its clock.</summary>
    public TimeSpan Remaining()
    {
        _startedAt ??= clock.GetTimestamp();
        var left = budget - clock.GetElapsedTime(_startedAt.Value);
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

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
        await pending.WaitAsync(stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (pending.IsCompleted)
        {
            await pending.ConfigureAwait(false);
            return;
        }

        await BoundedCall.RunAsync(_ => pending, Remaining(), what, CancellationToken.None, clock).ConfigureAwait(false);
    }
}
