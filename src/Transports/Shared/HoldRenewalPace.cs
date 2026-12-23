namespace AsyncResponse.Transports;

// Shared source for the transports whose subscriber renews a hold the broker lets lapse (an SQS
// visibility timeout, a Service Bus lock): each csproj pulls this file in via
// <Compile Include="..\Shared\HoldRenewalPace.cs" />, so it compiles INTO each provider assembly, like
// SubscriberSupervisor.cs.

/// <summary>
/// How long one attempt to renew the hold on a message may take, and how soon a failed one is repeated.
/// The hold must outlast the handler, so neither may use up what is left of it: each gets at most half,
/// which always leaves room for another attempt.
/// </summary>
internal static class HoldRenewalPace
{
    /// <summary>The least an ordinary attempt gets: a short interval says nothing about how long a call takes.</summary>
    private static readonly TimeSpan OrdinaryAttempt = TimeSpan.FromSeconds(5);

    /// <summary>The floor of an attempt, and the first pause after a failed one.</summary>
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The limit of one attempt: a renewal <paramref name="interval"/>, but at most half of what is
    /// <paramref name="left"/> of the hold (<c>null</c> when that is not known).
    /// </summary>
    public static TimeSpan AttemptLimit(TimeSpan interval, TimeSpan? left)
        => AtMostHalf(interval > OrdinaryAttempt ? interval : OrdinaryAttempt, left, Second);

    /// <summary>
    /// The pause after <paramref name="failures"/> failed attempts in a row: about a second at first
    /// (a tenth of a shorter interval), doubling up to the <paramref name="interval"/>, and at most half
    /// of what is <paramref name="left"/> of the hold.
    /// </summary>
    public static TimeSpan RetryDelay(int failures, TimeSpan interval, TimeSpan? left)
    {
        var tenth = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, interval.Ticks / 10));
        var first = tenth < Second ? tenth : Second;
        return AtMostHalf(AsyncResponseRetry.Backoff(failures, first, interval), left, first);
    }

    private static TimeSpan AtMostHalf(TimeSpan time, TimeSpan? left, TimeSpan floor)
    {
        // A hold that has lapsed by this host's clock is still worth renewing: until a peer has taken
        // the message, a late renewal keeps it here.
        if (left is not { } hold || hold <= TimeSpan.Zero || time <= hold / 2)
            return time;

        return hold / 2 > floor ? hold / 2 : floor;
    }
}
