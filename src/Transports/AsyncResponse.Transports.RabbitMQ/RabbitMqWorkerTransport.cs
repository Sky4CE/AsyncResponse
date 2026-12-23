using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a RabbitMQ exchange.
/// </summary>
/// <remarks>
/// The publish connection and its channel are created lazily and re-created on demand: a transient broker
/// outage when the first job is published no longer permanently breaks the transport (a faulted connect
/// attempt is not cached). The channel is opened with publisher confirmations so <see cref="PublishAsync"/>
/// only completes once the broker has accepted the message, and fails with a <see cref="TimeoutException"/>
/// when that takes longer than <see cref="RabbitMqAsyncResponseOptions.PublishTimeout"/>. A single channel is
/// shared across concurrent publishers; RabbitMQ.Client v7 tracks each in-flight confirmation independently,
/// so concurrent publishing is safe.
/// </remarks>
public sealed class RabbitMqWorkerTransport : IWorkerTransport, IWorkerTransportInFlightLimit, IAsyncDisposable
{
    private readonly RabbitMqAsyncResponseOptions _options;
    private readonly RabbitMqPublisher _publisher;

    /// <summary>Runs the RabbitMqWorkerTransport operation.</summary>
    public RabbitMqWorkerTransport(IOptions<RabbitMqAsyncResponseOptions> options)
        : this(options, logger: null)
    {
    }

    /// <param name="options">The transport's options.</param>
    /// <param name="logger">Told when the broker blocks the publishing connection, and when it unblocks it.</param>
    internal RabbitMqWorkerTransport(IOptions<RabbitMqAsyncResponseOptions> options, ILogger? logger)
        : this(options, new RabbitMqConnectionFactoryAdapter(options.Value, logger))
    {
    }

    internal RabbitMqWorkerTransport(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IRabbitMqConnectionFactory connectionFactory,
        TimeSpan? discardedChannelDisposeDelay = null)
    {
        _options = options.Value;
        ValidatePublishOptions(_options);
        _publisher = new RabbitMqPublisher(
            _options,
            connectionFactory,
            "worker job",
            typeof(RabbitMqWorkerTransport),
            (channel, cancellationToken) => RabbitMqTopology.EnsureWorkerAsync(channel, _options, cancellationToken),
            discardedChannelDisposeDelay);
    }

    private static void ValidatePublishOptions(RabbitMqAsyncResponseOptions options)
    {
        _ = RabbitMqOptionsValidator.Required(options.WorkerExchange, nameof(options.WorkerExchange));
        _ = RabbitMqOptionsValidator.Required(options.WorkerQueue, nameof(options.WorkerQueue));
        _ = RabbitMqOptionsValidator.Required(options.WorkerRoutingKey, nameof(options.WorkerRoutingKey));
        RabbitMqOptionsValidator.ValidateConnection(options);
        RabbitMqOptionsValidator.ValidateConsumerTimeout(options);
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishTimeout, nameof(RabbitMqAsyncResponseOptions), nameof(options.PublishTimeout));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.ShutdownTimeout, nameof(RabbitMqAsyncResponseOptions), nameof(options.ShutdownTimeout));
    }

    /// <summary>
    /// The least <see cref="MaxInFlightDuration"/> ever advertises however many prefetched deliveries
    /// share the consumer timeout — or the whole timeout, when that is shorter. The flow engine hops
    /// an in-process timer at half the advertised ceiling, so an unfloored share turned a large
    /// <see cref="RabbitMqSubscriberOptions.PrefetchCount"/> into a republish storm (1,000 → a 0.9 s
    /// hop; a few thousand → a zero hop, handed over on every delivery until the timer was due). One
    /// minute keeps every hop at 30 s or more (at most two hand-overs a minute per sleeping flow) and
    /// leaves the default share (30 min / 16 ≈ 112 s) alone; the worker subscriber warns at startup
    /// when the share falls below it, since the last buffered delivery can then outlive the timeout.
    /// </summary>
    internal static readonly TimeSpan MinInFlightDuration = TimeSpan.FromMinutes(1);

    /// <summary>
    /// The broker's <c>consumer_timeout</c> as mirrored by
    /// <see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/>, divided by the worker
    /// subscriber's <see cref="RabbitMqSubscriberOptions.PrefetchCount"/>: past the timeout RabbitMQ
    /// ends the consumer and requeues the delivery for another one, under the running handler. The broker
    /// starts that clock when it SENDS a delivery, not when its handler starts, and the subscriber
    /// runs its prefetched deliveries one at a time — so up to <c>PrefetchCount</c> handlers age
    /// against one timeout, and a per-handler ceiling of timeout / prefetch is what keeps the last
    /// buffered one inside it. Never less than one minute (<see cref="MinInFlightDuration"/>), nor
    /// more than the undivided timeout; a <c>PrefetchCount</c> of 0 (AMQP's "unlimited", which the
    /// worker subscriber rejects at startup) advertises that floor. Lower <c>PrefetchCount</c> (1
    /// gives the full timeout) for workers whose durable-flow timers should wait in process for longer.
    /// <c>null</c> when that option is <c>null</c>, and when the worker subscriber uses
    /// <see cref="RabbitMqAckMode.AckAfterEnqueue"/> — the delivery is acknowledged before its handler
    /// starts, so no handler run is ever in flight at the broker.
    /// </summary>
    public TimeSpan? MaxInFlightDuration => ResolveMaxInFlightDuration(_options);

    /// <summary>The value <see cref="MaxInFlightDuration"/> advertises for <paramref name="options"/>.</summary>
    internal static TimeSpan? ResolveMaxInFlightDuration(RabbitMqAsyncResponseOptions options)
    {
        if (options.WorkerSubscriber.AckMode == RabbitMqAckMode.AckAfterEnqueue || options.BrokerConsumerTimeout is not { } consumerTimeout)
            return null;

        var floor = consumerTimeout < MinInFlightDuration ? consumerTimeout : MinInFlightDuration;
        var prefetch = options.WorkerSubscriber.PrefetchCount;
        if (prefetch == 0)
            return floor;

        var share = consumerTimeout / prefetch;
        return share < floor ? floor : share;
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
        activity?.SetTag("asyncresponse.transport", "rabbitmq");
        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.destination.name", _options.WorkerExchange);
        activity?.SetTag("messaging.rabbitmq.routing_key", _options.WorkerRoutingKey);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        try
        {
            var payload = Encoding.UTF8.GetBytes(AsyncResponseJson.Serialize(job));
            var properties = RabbitMqTopology.CreatePersistentJsonProperties(job.CorrelationId, _options.CorrelationIdHeader);
            await _publisher.PublishAsync(
                _options.WorkerExchange,
                _options.WorkerRoutingKey,
                properties,
                payload,
                RabbitMqPublishKind.Job,
                cancellationToken).ConfigureAwait(false);
            activity?.SetTag("messaging.message.id", properties.MessageId);
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync() => _publisher.DisposeAsync();
}
