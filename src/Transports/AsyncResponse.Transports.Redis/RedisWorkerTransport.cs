using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Diagnostics;
using System.Text.Json;

namespace AsyncResponse.Transports.Redis;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a Redis stream.
/// </summary>
/// <remarks>
/// Redis Streams provide durable queueing and consumer-group acknowledgement. Publishing uses XADD
/// bounded by <see cref="RedisAsyncResponseTransportOptions.StreamMaxLength"/> — a full stream
/// refuses the publish instead of evicting unprocessed jobs — and transient Redis failures (a full
/// stream included) are retried with bounded exponential backoff before the exception is returned
/// to the caller.
/// </remarks>
public sealed class RedisWorkerTransport : IWorkerTransport
{
    private readonly RedisAsyncResponseTransportOptions _options;
    private readonly IRedisStreamDatabase _database;
    private readonly RedisTransportKeySchema _keys;
    private readonly TimeSpan _publishDedupTtl;

    /// <summary>Runs the RedisWorkerTransport operation.</summary>
    public RedisWorkerTransport(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IConnectionMultiplexer multiplexer)
        : this(
            options,
            new RedisStreamDatabaseAdapter(
                multiplexer.GetDatabase(),
                RedisTransportOptionsValidatorWithValue(options).OperationTimeout))
    {
    }

    internal RedisWorkerTransport(
        IOptions<RedisAsyncResponseTransportOptions> options,
        IRedisStreamDatabase database)
    {
        _options = options.Value;
        RedisTransportOptionsValidator.ValidateCommon(_options);
        ValidatePublishOptions(_options);
        _database = database;
        _keys = new RedisTransportKeySchema(_options);
        _publishDedupTtl = RedisTransportRetry.DedupTtl(_options);
    }

    private static RedisAsyncResponseTransportOptions RedisTransportOptionsValidatorWithValue(
        IOptions<RedisAsyncResponseTransportOptions> options)
    {
        RedisTransportOptionsValidator.ValidateCommon(options.Value);
        ValidatePublishOptions(options.Value);
        return options.Value;
    }

    private static void ValidatePublishOptions(RedisAsyncResponseTransportOptions options)
    {
        _ = new RedisTransportKeySchema(options).WorkerStream;
        _ = RedisTransportOptionsValidator.Required(options.PayloadField, nameof(options.PayloadField));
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
        activity?.SetTag("asyncresponse.transport", "redis");
        activity?.SetTag("messaging.system", "redis");
        activity?.SetTag("messaging.destination.name", _keys.WorkerStream.ToString());
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        try
        {
            var fields = CreateMessageFields(
                AsyncResponseJson.Serialize(job),
                job.CorrelationId,
                _options);
            // Identity pinned OUTSIDE the retry loop (MongoDB/ASB/SQS parity): a retry after an
            // ambiguous timeout — the adapter abandons the in-flight XADD best-effort while the
            // multiplexer keeps running it — must not append the same worker job twice. The
            // server-side marker makes the retried append a no-op instead.
            var publishId = Guid.NewGuid().ToString("N");
            var capacity = CapacityOfThisPublish(_options.StreamMaxLength);
            var dedupKey = _keys.WorkerPublishDedupKey(publishId);
            var messageId = await RedisTransportRetry.ExecuteAsync(
                token => _database.StreamAddOnceAsync(
                    _keys.WorkerStream,
                    dedupKey,
                    _publishDedupTtl,
                    fields,
                    capacity,
                    // The group whose settled entries a full stream may drop: the worker
                    // subscriber's. Nothing it has not settled is ever removed.
                    _options.WorkerConsumerGroup,
                    token),
                _options.PublishMaxAttempts,
                _options.PublishRetryBaseDelay,
                _options.PublishRetryMaxDelay,
                cancellationToken).ConfigureAwait(false);

            // Null: a previous attempt's append already committed — the job is on the stream once.
            if (!messageId.IsNull)
                activity?.SetTag("messaging.message.id", messageId.ToString());
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// The capacity the publish is held to. A job that is running may fill the worker stream up to twice
    /// <see cref="RedisAsyncResponseTransportOptions.StreamMaxLength"/>: every job in the stream holds a place
    /// that only its own end gives back. Held to the plain capacity, a job that has to enqueue another one
    /// before it can end (a flow's wake-up, a follow-up) would be refused in a full stream, fail, and in the
    /// end be dead-lettered with nothing wrong with it. Once more the capacity is room for one such job from
    /// every place.
    /// </summary>
    private static long? CapacityOfThisPublish(long? capacity)
        => WorkerJobScope.Current is null || capacity is not { } entries
            ? capacity
            : entries > long.MaxValue / 2 ? long.MaxValue : entries * 2;

    internal static NameValueEntry[] CreateMessageFields(
        string payloadJson,
        string? correlationId,
        RedisAsyncResponseTransportOptions options)
    {
        var payloadField = RedisTransportOptionsValidator.Required(options.PayloadField, nameof(options.PayloadField));
        var correlationField = RedisTransportOptionsValidator.Required(options.CorrelationIdField, nameof(options.CorrelationIdField));

        return string.IsNullOrWhiteSpace(correlationId)
            ? [new NameValueEntry(payloadField, payloadJson)]
            :
            [
                new NameValueEntry(payloadField, payloadJson),
                new NameValueEntry(correlationField, correlationId)
            ];
    }
}
