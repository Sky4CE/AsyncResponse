namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// The producer's <c>message.max.bytes</c>, for whoever has to know it before a record is produced. It is kept once the application's
/// hook has run. A hook that fails for now (a secret store that is not up yet) may set another limit the next time, so what stands
/// in for the limit then is good for that one question only.
/// </summary>
internal sealed class KafkaMessageLimit(KafkaAsyncResponseTransportOptions options)
{
    private int _known; // 0: not yet

    public int Bytes
    {
        get
        {
            var known = Volatile.Read(ref _known);
            if (known == 0 && KafkaProducerClientAdapter.TryResolveMessageMaxBytes(options, out known))
                Volatile.Write(ref _known, known);

            return known;
        }
    }
}
