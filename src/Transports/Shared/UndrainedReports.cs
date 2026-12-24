namespace AsyncResponse.Transports;

// Shared source for the transports that can write no copy of a message they have already settled (SQS, Azure
// Service Bus, Google Pub/Sub): each csproj pulls this file in via
// <Compile Include="..\Shared\UndrainedReports.cs" />, so it compiles INTO each provider assembly, like
// SubscriberSupervisor.cs.

/// <summary>
/// The <c>OnBackgroundFailure</c> reports of the early-ACKed messages that a stop could not start any more.
/// The broker has forgotten these messages, so a report is all that is left of one.
/// </summary>
internal static class UndrainedReports
{
    /// <summary>
    /// Makes the report of every one of <paramref name="undrained"/>, in order, and returns how many had
    /// finished when the stop goes on. Each is waited for before the next one is made while
    /// <paramref name="reserve"/> lasts. The rest is still made after that, only no longer waited for: what
    /// the process has left to live may be enough for them. <see cref="StopTimeReports"/> keeps the
    /// application's callbacks off the stop path.
    /// </summary>
    /// <param name="undrained">The messages, already taken off the background queue.</param>
    /// <param name="report">One report; <c>true</c> when the callback ran to its end. Never throws.</param>
    /// <param name="reserve">What the stop has kept of its drain budget for the reports.</param>
    public static async Task<int> RunAsync<T>(IReadOnlyList<T> undrained, Func<T, Task<bool>> report, TimeSpan reserve)
    {
        var finished = 0;
        using var reserveEnds = new CancellationTokenSource(reserve);
        var waiting = reserveEnds.Token;
        await StopTimeReports.RunAsync(
            async () =>
            {
                foreach (var message in undrained)
                {
                    var reporting = report(message);
                    await ((Task)reporting).WaitAsync(waiting).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    if (reporting is { IsCompletedSuccessfully: true, Result: true })
                        Interlocked.Increment(ref finished);
                }
            },
            waiting).ConfigureAwait(false);

        // A callback that still holds the loop's thread leaves it running.
        return Volatile.Read(ref finished);
    }
}
