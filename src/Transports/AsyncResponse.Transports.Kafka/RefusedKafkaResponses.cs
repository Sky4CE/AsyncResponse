using System.Globalization;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// The header of a response that was put back to the end of its partition, because the channel was away or could
/// not tell yet who is to get it, or because this build cannot read it (<c>KafkaMessageDispatcher.IsTooEarly</c>). Nothing
/// else of the record is changed. Anybody who may write to the response topic can write such a header too, so nothing in it may
/// hold a response up or keep it from being given up.
/// </summary>
/// <param name="RefusedSince">When the response was refused for the first time. Once that is long enough ago, its attempts count.</param>
/// <param name="PutBackAt">When this copy was written. It is not put back again right after that.</param>
/// <param name="Attempts">The failed attempts counted so far: a copy does not start afresh.</param>
/// <param name="ConsumerGroup">
/// The group whose copy it is. Any other group that reads the topic has had the response itself. Two groups
/// that put back each other's copies would double their number every time.
/// </param>
internal readonly record struct KafkaPutBackHeader(DateTimeOffset RefusedSince, DateTimeOffset PutBackAt, int Attempts, string ConsumerGroup)
{
    internal const string Key = "asyncResponsePutBack";

    public KafkaTransportHeader ToHeader()
        => KafkaTransportHeader.Utf8(Key, string.Create(CultureInfo.InvariantCulture, $"{RefusedSince:O};{PutBackAt:O};{Attempts};{ConsumerGroup}"));

    /// <summary>Null for a response that was not put back, and for a header that makes no sense: that response counts as a new one.</summary>
    public static KafkaPutBackHeader? Read(IReadOnlyList<KafkaTransportHeader> headers)
        => KafkaCorrelationIdExtractor.TryReadHeader(headers, Key)?.Split(';', 4) is [var refusedSince, var putBackAt, var attempts, var consumerGroup]
            && DateTimeOffset.TryParseExact(refusedSince, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var since)
            && DateTimeOffset.TryParseExact(putBackAt, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var at)
            && int.TryParse(attempts, NumberStyles.None, CultureInfo.InvariantCulture, out var counted)
                ? new KafkaPutBackHeader(since, at, counted, consumerGroup)
                : null;
}

/// <summary>
/// For how long the channel has refused responses, as one subscriber has seen it. One time for all of its
/// responses: a state that lasts would otherwise cost every refused response the whole wait anew, and everybody
/// behind it as well where it cannot be put back.
/// </summary>
internal sealed class ChannelRefusals(TimeProvider clock)
{
    private readonly object _gate = new();
    private readonly Throttle _warnings = new(TimeSpan.FromMinutes(1));
    private bool _refusing;
    private bool _away;
    private long _since;
    private long _likeThisSince;
    private long _last;

    /// <summary>
    /// Notes a refusal by a channel that is <paramref name="away"/>, or that is back and cannot tell yet who is to get
    /// a response. Returns for how long refusals have been going on, and for how long like this one. The second time
    /// begins anew when the channel comes back, because it needs a while then, however long the outage was, and when
    /// it goes away again. A quiet period as long as the wait itself ends both: whatever comes later is another
    /// outage.
    /// </summary>
    public (TimeSpan Refusing, TimeSpan LikeThis) Note(bool away)
    {
        lock (_gate)
        {
            var now = clock.GetTimestamp();
            if (!_refusing || clock.GetElapsedTime(_last, now) >= KafkaMessageDispatcher.UnconfirmedResponseWait)
            {
                _refusing = true;
                _since = now;
                _likeThisSince = now;
            }
            else if (away != _away)
            {
                _likeThisSince = now;
            }

            _away = away;
            _last = now;
            return (clock.GetElapsedTime(_since, now), clock.GetElapsedTime(_likeThisSince, now));
        }
    }

    /// <summary>
    /// Whether a refusal deserves a Warning: the first one of an outage does, given for how long it has been
    /// going on, and one a minute after that. Every response that arrives meanwhile is refused.
    /// </summary>
    public bool IsWorthAWarning(TimeSpan refusingFor) => _warnings.TryPass() || refusingFor == TimeSpan.Zero;

    /// <summary>A response that had been refused was taken: the channel can tell again.</summary>
    public void End()
    {
        lock (_gate)
        {
            _refusing = false;
        }
    }
}
