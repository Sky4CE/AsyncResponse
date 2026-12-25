using Confluent.Kafka;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text;
using System.Text.Json;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a Kafka topic.
/// </summary>
/// <remarks>
/// The correlation id is carried in a message header and doubles as the partition key, so all jobs
/// of one flow stay ordered within their partition; jobs without a correlation id are spread
/// randomly over the partitions. The producer is idempotent with <c>acks=all</c>, and transient
/// broker failures are retried with bounded exponential backoff before the exception is returned to
/// the caller.
/// </remarks>
public sealed class KafkaWorkerTransport : IWorkerTransport, IWorkerTransportInFlightLimit
{
    private readonly KafkaAsyncResponseTransportOptions _options;
    private readonly IKafkaProducerClient _producer;
    private readonly IKafkaAdminClient? _adminClient;
    private readonly KafkaTransportTopicSchema _topics;
    private readonly object _creationGate = new();
    private readonly KafkaMessageLimit _messageLimit;
    private volatile Task? _topicCreation;

    /// <summary>Runs the KafkaWorkerTransport operation.</summary>
    public KafkaWorkerTransport(IOptions<KafkaAsyncResponseTransportOptions> options)
        : this(
            options,
            new KafkaProducerClientAdapter(KafkaTransportOptionsValidatorWithValue(options)),
            new KafkaAdminClientAdapter(options.Value))
    {
    }

    internal KafkaWorkerTransport(
        IOptions<KafkaAsyncResponseTransportOptions> options,
        IKafkaProducerClient producer,
        IKafkaAdminClient? adminClient = null)
    {
        _options = options.Value;
        KafkaTransportOptionsValidator.ValidateCommon(_options);
        _producer = producer;
        _adminClient = adminClient;
        _topics = new KafkaTransportTopicSchema(_options);
        _messageLimit = new KafkaMessageLimit(_options);
    }

    /// <summary>
    /// How old the wake-up of a durable flow may get: as old as the worker topic lets a record get
    /// (<see cref="KafkaAsyncResponseTransportOptions.WorkerTopicRetention"/>), from when it was written. Kafka does not hand a
    /// record out again under a running handler, but it deletes one at that age, and with it what a crash after that would
    /// need. <c>null</c> when that option is <c>null</c>, and when the worker subscriber uses
    /// <see cref="KafkaAckMode.AckAfterEnqueue"/>: the record is committed before its handler starts, and nobody
    /// reads it again.
    /// </summary>
    public TimeSpan? MaxInFlightDuration
        => _options.WorkerSubscriber.AckMode is KafkaAckMode.AckAfterEnqueue ? null : _options.WorkerTopicRetention;

    private static KafkaAsyncResponseTransportOptions KafkaTransportOptionsValidatorWithValue(
        IOptions<KafkaAsyncResponseTransportOptions> options)
    {
        KafkaTransportOptionsValidator.ValidateCommon(options.Value);
        return options.Value;
    }

    /// <summary>Publishes the supplied message.</summary>
    public async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "kafka");
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", _topics.WorkerTopic);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        try
        {
            var payload = Encoding.UTF8.GetBytes(AsyncResponseJson.Serialize(job));
            var headers = CreateMessageHeaders(job.CorrelationId, _options);
            var key = string.IsNullOrWhiteSpace(job.CorrelationId) ? null : job.CorrelationId;
            ThrowIfCannotBeBuried(key, payload, headers);

            var creation = TopicCreation();
            KafkaPublishResult result;
            try
            {
                result = await ProduceAsync(retryMissingTopic: creation is null).ConfigureAwait(false);
            }
            catch (KafkaException missing) when (creation is not null && KafkaTransportRetry.IsMissingTopic(missing))
            {
                await CreateMissingTopicAsync(creation, missing, cancellationToken).ConfigureAwait(false);
                result = await ProduceAsync(retryMissingTopic: true).ConfigureAwait(false);
            }

            activity?.SetTag("messaging.kafka.destination.partition", result.Partition);
            activity?.SetTag("messaging.kafka.message.offset", result.Offset);

            Task<KafkaPublishResult> ProduceAsync(bool retryMissingTopic)
                => KafkaTransportRetry.ExecuteAsync(
                    token => _producer.PublishAsync(
                        _topics.WorkerTopic,
                        key,
                        payload,
                        headers,
                        token),
                    _options.PublishMaxAttempts,
                    _options.PublishRetryBaseDelay,
                    _options.PublishRetryMaxDelay,
                    cancellationToken,
                    retryMissingTopic);
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// The creation of the worker topic, if it is missing; null when that is not this package's job. The
    /// subscriber creates it too, but in the background, and in a host that publishes while it is starting
    /// only after that publish has returned. The producer does not let the broker create it instead, with
    /// the broker's partition count and replication factor.
    /// <para>
    /// One call serves every publish of the process, and runs on no caller's token. Publishes do not wait
    /// for it either: it needs a connection of its own and the controller, which a topic that exists does
    /// not, and the produce itself waits a while for one that does not. The next call begins only when a
    /// produce has found the topic missing in spite of <paramref name="after"/>, the one before it.
    /// </para>
    /// </summary>
    private Task? TopicCreation(Task? after = null)
    {
        if (!_options.CreateTopics || _adminClient is null)
            return null;

        if (_topicCreation is { } known && (known != after || !known.IsCompleted))
            return known;

        lock (_creationGate)
        {
            if (_topicCreation is null || (_topicCreation == after && _topicCreation.IsCompleted))
            {
                var creation = Task.Run(() => _adminClient.EnsureTopicsAsync(
                    [_topics.WorkerTopic],
                    _options.TopicNumPartitions,
                    _options.TopicReplicationFactor,
                    CancellationToken.None));

                // Its failure is no reason to refuse a publish: the topic may well exist, and only creating
                // one is not permitted. A produce that finds it missing asks again and reports the answer.
                _ = creation.ContinueWith(
                    static failed => _ = failed.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
                _topicCreation = creation;
            }

            return _topicCreation;
        }
    }

    /// <summary>
    /// A produce has found the worker topic missing: it was deleted, or its first creation found no broker.
    /// All publishes that this happens to wait for one new creation, each for as long as its own caller does.
    /// </summary>
    private async Task CreateMissingTopicAsync(Task before, KafkaException missing, CancellationToken cancellationToken)
    {
        try
        {
            await TopicCreation(after: before)!.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception failure) when (!cancellationToken.IsCancellationRequested)
        {
            throw new KafkaException(
                new Error(
                    missing.Error.Code,
                    $"Kafka topic '{_topics.WorkerTopic}' does not exist, and it could not be created: {AsyncResponseDiagnostics.SafeDescription(failure, failure.GetType().Name)}"),
                failure);
        }

        await Task.Delay(KafkaTransportRetry.TopicDiscoveryDelay, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Refuses a job whose dead-letter copy could never fit the producer's <c>message.max.bytes</c>
    /// (from <see cref="KafkaAsyncResponseTransportOptions.ConfigureProducer"/>, default 1,048,588):
    /// the copy carries the record plus the burial headers, and only the two exception-text headers
    /// can be shortened. A job within that margin of the limit, accepted here, would fail its
    /// handler and could then never be buried — librdkafka rejects the copy locally on every
    /// attempt — so its partition would stay stalled on it. Checked only while dead-lettering is
    /// enabled (without it nothing is ever copied, and librdkafka still enforces the limit itself).
    /// </summary>
    private void ThrowIfCannotBeBuried(string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers)
    {
        if (!_options.DeadLetterEnabled)
            return;

        var recordBytes = KafkaMessageDispatcher.EstimateRecordSize(key, payload, headers);
        var burialBytes = KafkaMessageDispatcher.BurialOverheadBytes(_topics.WorkerTopic, _options.WorkerConsumerGroup);
        var limit = _messageLimit.Bytes;
        if (recordBytes + burialBytes > limit)
            throw new KafkaRecordTooLargeException(_topics.WorkerTopic, recordBytes, burialBytes, limit);
    }

    internal static IReadOnlyList<KafkaTransportHeader> CreateMessageHeaders(
        string? correlationId,
        KafkaAsyncResponseTransportOptions options)
    {
        var correlationHeader = KafkaTransportOptionsValidator.Required(
            options.CorrelationIdHeader,
            nameof(options.CorrelationIdHeader));

        return string.IsNullOrWhiteSpace(correlationId)
            ? []
            : [KafkaTransportHeader.Utf8(correlationHeader, correlationId)];
    }
}

/// <summary>
/// A worker job refused before it was produced: the record plus the headers its dead-letter copy
/// would add exceed the producer's <c>message.max.bytes</c>, so a failed run of it could never be
/// buried. Nothing was published; the refusal is deterministic, so it is not retried.
/// </summary>
internal sealed class KafkaRecordTooLargeException(string topic, long recordBytes, long burialBytes, int messageMaxBytes)
    : InvalidOperationException(
        $"The worker job for Kafka topic '{topic}' encodes to about {recordBytes} bytes (key, value and headers), and its dead-letter copy " +
        $"would add up to {burialBytes} bytes of burial headers — over the producer's message.max.bytes ({messageMaxBytes}), so a failed " +
        "run of it could never be buried and would stall its partition for good. Nothing was published. Put large " +
        "arguments behind a claim check (persist the data and pass a reference), or raise MessageMaxBytes through " +
        $"{nameof(KafkaAsyncResponseTransportOptions)}.{nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer)} (and the topics' " +
        "max.message.bytes on the broker).")
{
    public long RecordBytes { get; } = recordBytes;
    public long BurialBytes { get; } = burialBytes;
    public int MessageMaxBytes { get; } = messageMaxBytes;
}
