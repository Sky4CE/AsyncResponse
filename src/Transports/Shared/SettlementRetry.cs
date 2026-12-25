namespace AsyncResponse.Transports;

// Shared source for the transports that settle a delivery with a call of their own: each csproj pulls this
// file in via <Compile Include="..\Shared\SettlementRetry.cs" />, so it compiles INTO each provider
// assembly, like SubscriberSupervisor.cs.

/// <summary>
/// Settles a delivery, and repeats that while the broker or database does not take it. A handler that has
/// succeeded is not run again because of one lost round trip: given up at once, the delivery comes back when
/// its hold lapses, and is run a second time or counted as a failure.
/// </summary>
internal static class SettlementRetry
{
    private static readonly TimeSpan FirstPause = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(1);

    /// <summary>How long a settlement may fail before <c>onStillFailing</c> hears of it. A blip is over by then.</summary>
    private static readonly TimeSpan QuietTime = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Runs <paramref name="settle"/> until it succeeds, fails for good, or the budget is used up; then the
    /// last failure is thrown.
    /// </summary>
    /// <param name="settle">One try. Has to be safe to repeat after one whose reply was lost.</param>
    /// <param name="isTransient">Whether another try can help.</param>
    /// <param name="budget">
    /// How long to go on while the subscriber runs: as long as the hold on the delivery is good for. The
    /// caller keeps the hold alive meanwhile where it can.
    /// </param>
    /// <param name="stopBudget">
    /// The same once <paramref name="stopping"/> has tripped, counted from the first try. A try that gets no
    /// answer is not waited for any longer either: what the stop still has to do needs the rest of the host's
    /// time. Startup validation has to count it.
    /// </param>
    /// <param name="what">What is settled, to begin the sentence "… did not finish within 5s".</param>
    /// <param name="stopping">The stop of the subscriber or the host, whichever comes first.</param>
    /// <param name="clock">The clock that everything here runs on.</param>
    /// <param name="onStillFailing">Told once, with the failure and how long it has been going on.</param>
    /// <param name="leftAtStop">
    /// What is left of the stop's time, for a subscriber whose steps share one budget (<c>StopBudget.Remaining</c>). In
    /// place of <paramref name="stopBudget"/>, which would count the same seconds by a clock of its own. Also asked at the
    /// moment of the stop, by the thread that stops the subscriber: a budget whose clock starts with the first question
    /// then starts with the stop, however late this wait gets to go on.
    /// </param>
    public static async Task RunAsync(
        Func<Task> settle,
        Func<Exception, bool> isTransient,
        TimeSpan budget,
        TimeSpan stopBudget,
        string what,
        CancellationToken stopping,
        TimeProvider clock,
        Action<Exception, TimeSpan>? onStillFailing = null,
        Func<TimeSpan>? leftAtStop = null)
    {
        using var fromTheStopOn = leftAtStop is null ? default : stopping.UnsafeRegister(static ask => ((Func<TimeSpan>)ask!)(), leftAtStop);
        var started = clock.GetTimestamp();
        var said = false;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await WaitForAsync(settle(), started, stopBudget, leftAtStop, what, stopping, clock).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                // Asked in the body, not in a filter, where a fault of the predicate would read as "no".
                if (!isTransient(ex))
                    throw;

                var pause = AsyncResponseRetry.Backoff(attempt, FirstPause, LongestPause);
                var failing = clock.GetElapsedTime(started);
                if (stopping.IsCancellationRequested ? pause >= Left(started, stopBudget, leftAtStop, clock) : failing + pause >= budget)
                    throw;

                if (!said && failing >= QuietTime)
                {
                    said = true;
                    onStillFailing?.Invoke(ex, failing);
                }

                await Task.Delay(pause, clock, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Waits for one try: without a limit of its own while the subscriber runs, and from the moment it stops,
    /// which may be in the middle of the try, only until the stop's budget is used up. The try is left running
    /// then and may still get through.
    /// </summary>
    private static async Task WaitForAsync(
        Task settlement, long started, TimeSpan stopBudget, Func<TimeSpan>? leftAtStop, string what, CancellationToken stopping, TimeProvider clock)
    {
        if (!settlement.IsCompleted)
            await settlement.WaitAsync(stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (settlement.IsCompleted)
        {
            await settlement.ConfigureAwait(false);
            return;
        }

        var left = Left(started, stopBudget, leftAtStop, clock);
        await BoundedCall.RunAsync(_ => settlement, left > TimeSpan.Zero ? left : TimeSpan.Zero, what, CancellationToken.None, clock).ConfigureAwait(false);
    }

    /// <summary>What is left of the time that a stop has for this settlement.</summary>
    private static TimeSpan Left(long started, TimeSpan stopBudget, Func<TimeSpan>? leftAtStop, TimeProvider clock)
        => leftAtStop?.Invoke() ?? stopBudget - clock.GetElapsedTime(started);
}
