using System.Globalization;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// The header of a response that was put back to the end of its partition, because the channel could not
/// tell yet who is to get it (<see cref="RecoveryStateUnconfirmedException"/>). Nothing else of the record
/// is changed.
/// </summary>
/// <param name="RefusedSince">When the channel refused the response for the first time. Once that is long enough ago, its attempts count.</param>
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
/// For how long the channel has not been able to tell who is to get a response, as one subscriber has seen
/// it. One time for all of its responses: a state that lasts would otherwise cost every refused response
/// the whole wait anew, and everybody behind it as well where it cannot be put back.
/// </summary>
internal sealed class ChannelRefusals(TimeProvider clock)
{
    private readonly object _gate = new();
    private bool _refusing;
    private long _since;
    private long _last;

    /// <summary>
    /// Notes a refusal, and returns for how long they have been going on. A quiet period as long as the wait
    /// itself ends that time too: whatever comes later is another outage.
    /// </summary>
    public TimeSpan Note()
    {
        lock (_gate)
        {
            var now = clock.GetTimestamp();
            if (!_refusing || clock.GetElapsedTime(_last, now) >= KafkaMessageDispatcher.UnconfirmedResponseWait)
            {
                _refusing = true;
                _since = now;
            }

            _last = now;
            return clock.GetElapsedTime(_since, now);
        }
    }

    /// <summary>A response that had been refused was taken: the channel can tell again.</summary>
    public void End()
    {
        lock (_gate)
        {
            _refusing = false;
        }
    }
}
