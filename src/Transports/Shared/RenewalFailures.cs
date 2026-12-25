namespace AsyncResponse.Transports;

// Shared source for the transports whose subscriber keeps and settles every open delivery with calls of their
// own (SQS, Azure Service Bus, Google Pub/Sub): each csproj pulls this file in via
// <Compile Include="..\Shared\RenewalFailures.cs" />, so it compiles INTO each provider assembly, like
// SubscriberSupervisor.cs.

/// <summary>
/// Tells which of a subscriber's failed renewals, or settlements, is worth a warning. There can be hundreds of open
/// deliveries while durable flows wait, and an outage fails the calls for all of them at once: one warning says so, and
/// one more every few minutes for as long as calls fail.
/// </summary>
internal sealed class RenewalFailures
{
    /// <summary>The least time between two warnings.</summary>
    internal static readonly TimeSpan BetweenWarnings = TimeSpan.FromMinutes(5);

    private readonly object _gate = new();
    private long? _lastWarning;

    /// <summary>
    /// Whether to warn about a call that has failed just now. Not to be asked about one that nobody hears of:
    /// the answer <c>true</c> is given only once.
    /// </summary>
    public bool IsToBeWarnedAbout(TimeProvider clock)
    {
        lock (_gate)
        {
            if (_lastWarning is { } last && clock.GetElapsedTime(last) < BetweenWarnings)
                return false;

            _lastWarning = clock.GetTimestamp();
            return true;
        }
    }
}
