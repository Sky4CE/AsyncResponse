namespace AsyncResponse.Transports;

// Shared source for the transports whose subscriber renews the hold on every open delivery by itself (SQS,
// Azure Service Bus): each csproj pulls this file in via
// <Compile Include="..\Shared\RenewalFailures.cs" />, so it compiles INTO each provider assembly, like
// SubscriberSupervisor.cs.

/// <summary>
/// Tells which of a subscriber's failed renewals is worth a warning. There can be hundreds of open deliveries
/// while durable flows wait, and an outage fails the renewals of all of them at once: one warning says so, and
/// one more every few minutes for as long as renewals fail.
/// </summary>
internal sealed class RenewalFailures
{
    /// <summary>The least time between two warnings.</summary>
    internal static readonly TimeSpan BetweenWarnings = TimeSpan.FromMinutes(5);

    private readonly object _gate = new();
    private long? _lastWarning;

    /// <summary>
    /// Whether to warn about a renewal that has failed just now. Not to be asked about one that nobody hears of:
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
