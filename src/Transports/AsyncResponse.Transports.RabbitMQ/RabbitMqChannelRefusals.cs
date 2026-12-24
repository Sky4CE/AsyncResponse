namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// For how long the channel has not been able to say who is to get a response, as one subscriber has seen it. A channel
/// answers that way for a while after an outage (<see cref="RecoveryStateUnconfirmedException"/>), and during one it cannot
/// be reached at all (<see cref="ChannelOutage"/>). Nothing is wrong with the response then, so its attempts do not count:
/// all of them together are over in seconds, and a response given up reaches neither its waiter nor its recovery callback.
/// <para>
/// The two follow each other, and each has the whole <see cref="Limit"/>: a long outage must not use up the time that the
/// channel needs when it is back.
/// </para>
/// </summary>
internal sealed class RabbitMqChannelRefusals(TimeProvider clock)
{
    /// <summary>
    /// How long that goes on without counting, for one response and for all of the subscriber's together. A channel can tell
    /// again 90 seconds after its connection, or a node, is back, and after 3 minutes on a Redis Cluster that has lost a
    /// node for good. What is still refused then has a problem that waiting does not solve.
    /// </summary>
    internal static readonly TimeSpan Limit = TimeSpan.FromMinutes(4);

    private readonly object _gate = new();
    private long? _since;
    private long _last;
    private bool _isAway;

    /// <summary>
    /// Notes that <paramref name="delivery"/> was refused. Returns whether it may wait and be tried again without counting.
    /// </summary>
    /// <param name="delivery">The response.</param>
    /// <param name="isAway">The channel could not be reached. Otherwise it was, and cannot tell yet.</param>
    /// <param name="begins">Whether it is the first after a time in which the channel could tell.</param>
    public bool MayWait(RabbitMqDelivery delivery, bool isAway, out bool begins)
    {
        lock (_gate)
        {
            var now = clock.GetTimestamp();

            // A quiet time as long as the limit ends it too: whatever comes later is another outage.
            begins = _since is null || clock.GetElapsedTime(_last, now) >= Limit;
            if (begins || (_isAway && !isAway))
                _since = now;
            _last = now;
            _isAway = isAway;

            // Its own time begins anew once only: it may be this very response that takes the connection down each time.
            if (delivery.RefusedAt is null)
            {
                delivery.RefusedAt = now;
            }
            else if (delivery is { RefusedByOutage: true, RefusedAnew: false } && !isAway)
            {
                delivery.RefusedAt = now;
                delivery.RefusedAnew = true;
            }

            delivery.RefusedByOutage = isAway;
            return clock.GetElapsedTime(_since!.Value, now) < Limit
                && clock.GetElapsedTime(delivery.RefusedAt.Value, now) < Limit;
        }
    }

    /// <summary>A response that had been refused was taken: the channel can tell again.</summary>
    public void End()
    {
        lock (_gate)
            _since = null;
    }
}
