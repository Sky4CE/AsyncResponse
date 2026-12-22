using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text;
using System.Text.Json;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a RabbitMQ exchange.
/// </summary>
/// <remarks>
/// The publish channel is created lazily and re-created on demand: a transient broker outage when the
/// first job is published no longer permanently breaks the transport (a faulted connect attempt is not
/// cached). The channel is opened with publisher confirmations so <see cref="PublishAsync"/> only completes
/// once the broker has accepted the message. A single channel is shared across concurrent publishers;
/// RabbitMQ.Client v7 tracks each in-flight confirmation independently, so concurrent publishing is safe.
/// </remarks>
public sealed class RabbitMqWorkerTransport : IWorkerTransport, IWorkerTransportInFlightLimit, IAsyncDisposable
{
    private readonly RabbitMqAsyncResponseOptions _options;
    private readonly IRabbitMqConnectionFactory _connectionFactory;
    private readonly TimeSpan _discardedChannelDisposeDelay;
    private readonly SemaphoreSlim _connectionGate = new(1, 1);

    /// <summary>Cancelled when disposal starts: ends a connection or channel build still in progress.</summary>
    private readonly CancellationTokenSource _stopping = new();
    private readonly CancellationToken _stoppingToken;
    private IRabbitMqConnection? _connection;
    private IRabbitMqChannel? _channel;
    private int _disposeGate;

    /// <summary>Runs the RabbitMqWorkerTransport operation.</summary>
    public RabbitMqWorkerTransport(IOptions<RabbitMqAsyncResponseOptions> options)
        : this(options, new RabbitMqConnectionFactoryAdapter(options.Value))
    {
    }

    internal RabbitMqWorkerTransport(
        IOptions<RabbitMqAsyncResponseOptions> options,
        IRabbitMqConnectionFactory connectionFactory,
        TimeSpan? discardedChannelDisposeDelay = null)
    {
        _options = options.Value;
        ValidatePublishOptions(_options);
        _connectionFactory = connectionFactory;
        _stoppingToken = _stopping.Token;
        // Long enough for a publisher that took the lock-free fast path with the discarded
        // channel to have failed its BasicPublish on it and moved on; tests shorten it.
        _discardedChannelDisposeDelay = discardedChannelDisposeDelay ?? TimeSpan.FromSeconds(30);
    }

    private static void ValidatePublishOptions(RabbitMqAsyncResponseOptions options)
    {
        _ = RabbitMqOptionsValidator.Required(options.WorkerExchange, nameof(options.WorkerExchange));
        _ = RabbitMqOptionsValidator.Required(options.WorkerQueue, nameof(options.WorkerQueue));
        _ = RabbitMqOptionsValidator.Required(options.WorkerRoutingKey, nameof(options.WorkerRoutingKey));
        RabbitMqOptionsValidator.ValidateConnection(options);
        RabbitMqOptionsValidator.ValidateConsumerTimeout(options);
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

    private async Task<IRabbitMqChannel> GetChannelAsync(CancellationToken cancellationToken)
    {
        var channel = Volatile.Read(ref _channel);
        if (channel is not null && channel.IsOpen)
            return channel;

        await _connectionGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // The latch, which DisposeAsync raises before it queues for this gate: a publisher queued
            // ahead of it ends here, instead of making the dispose wait for a connect attempt of its
            // own — 30 s each while the broker's address is unreachable.
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeGate) != 0, this);
            if (_channel is not null && _channel.IsOpen)
                return _channel;

            using var connecting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stoppingToken);

            // A cached-but-closed channel is treated as absent: a protocol error (404/406 after an
            // exchange delete/redeclare) closes the channel without failing the publish that comes
            // next, so keeping it would cache a dead channel forever. Deliberately dereferenced
            // WITHOUT disposing: a concurrent publisher that took the lock-free fast path above may
            // still hold this object, and disposing it under that publisher turns its retryable
            // AlreadyClosedException into a use-after-dispose. A closed channel holds no broker
            // resources — but the client only forgets it when it is disposed, and this connection
            // lives as long as the process, so every protocol-error replacement accumulated one
            // more recorded channel on it. Dispose the discarded one best-effort, later, off this
            // path: by then any fast-path publisher holding it has long failed on it.
            if (_channel is { } discarded)
                _ = DisposeDiscardedChannelLaterAsync(discarded, _discardedChannelDisposeDelay);
            _channel = null;

            // The connection is replaced when it is closed at this moment, which includes one the
            // client is still recovering: this publish gets a fresh connection now instead of failing
            // until the recovery succeeds, and the dispose ends that recovery.
            if (_connection is not null && !_connection.IsOpen)
            {
                await RabbitMqBoundedClose.DisposeWithinAsync(_connection, _options.ShutdownTimeout).ConfigureAwait(false);
                _connection = null;
            }

            // ??= only assigns when the await succeeds, so a failed connect leaves _connection null and
            // the next publish retries. A successful connection is reused even if channel/topology setup fails.
            // Every step ends with the token, whether the broker has answered or not: the client ignores
            // it once a request is sent, and the dispose waits for the gate this publisher holds.
            _connection ??= await RabbitMqBoundedClose.UntilCancelledAsync(
                _connectionFactory.CreateConnectionAsync(connecting.Token),
                _options.ShutdownTimeout,
                connecting.Token).ConfigureAwait(false);
            var created = await RabbitMqBoundedClose.UntilCancelledAsync(
                _connection.CreateChannelAsync(publisherConfirmations: true, connecting.Token),
                _options.ShutdownTimeout,
                connecting.Token).ConfigureAwait(false);
            try
            {
                await RabbitMqBoundedClose.UntilCancelledAsync(
                    RabbitMqTopology.EnsureWorkerAsync(created, _options, connecting.Token),
                    connecting.Token).ConfigureAwait(false);
            }
            catch
            {
                // Not cached yet, so nothing else ever disposes it: release the channel here or leak it.
                await RabbitMqBoundedClose.DisposeWithinAsync(created, _options.ShutdownTimeout).ConfigureAwait(false);
                throw;
            }

            // Publish the channel only once it is fully initialized; if anything above threw, _channel stays
            // null so a later publish recreates it instead of awaiting a permanently faulted task.
            _channel = created;
            return created;
        }
        catch (OperationCanceledException) when (_stoppingToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // Ended by the dispose, not by the caller.
            throw new ObjectDisposedException(GetType().FullName);
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    private static async Task DisposeDiscardedChannelLaterAsync(IRabbitMqChannel discarded, TimeSpan delay)
    {
        await Task.Delay(delay).ConfigureAwait(false);
        await DisposeQuietlyAsync(discarded).ConfigureAwait(false);
    }

    private static async ValueTask DisposeQuietlyAsync(IAsyncDisposable resource)
    {
        try
        {
            await resource.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Best effort: the broker side of a dead channel/connection is already gone.
        }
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
            var channel = await GetChannelAsync(cancellationToken).ConfigureAwait(false);
            await channel.BasicPublishAsync(
                _options.WorkerExchange,
                _options.WorkerRoutingKey,
                properties,
                payload,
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
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeGate, 1) != 0)
            return;

        // The gate may be held by a publisher still building its channel; nothing needs that now.
        // Publishers read the token captured at construction, never the source.
        try
        {
            _stopping.Cancel();
        }
        catch (AggregateException)
        {
            // Cancel rethrows what a callback registered by that build threw, once all of them have
            // run: the build is cancelled, and the connection must still be closed.
        }

        _stopping.Dispose();
        await _connectionGate.WaitAsync().ConfigureAwait(false);
        try
        {
            // Each step is bounded app-side by ShutdownTimeout (RabbitMqBoundedClose): against a broker
            // that stopped answering the client's own channel close waits 20 s. A lapsed close is
            // abandoned, and the connection is aborted and then disposed in the background.
            var lapsed = false;
            if (_channel is not null)
            {
                using var cts = new CancellationTokenSource(_options.ShutdownTimeout);
                try
                {
                    lapsed = !await RabbitMqBoundedClose.WithinAsync(_channel.CloseAsync(cts.Token), _options.ShutdownTimeout).ConfigureAwait(false);
                }
                catch
                {
                    // Best effort: the channel may already be closed by broker-side shutdown.
                }

                if (!lapsed)
                    await RabbitMqBoundedClose.DisposeWithinAsync(_channel, _options.ShutdownTimeout).ConfigureAwait(false);
            }

            if (_connection is not null)
            {
                if (!lapsed)
                {
                    using var cts = new CancellationTokenSource(_options.ShutdownTimeout);
                    try
                    {
                        lapsed = !await RabbitMqBoundedClose.WithinAsync(
                            _connection.CloseAsync(_options.ShutdownTimeout, cts.Token),
                            _options.ShutdownTimeout).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Best effort.
                    }
                }

                // The abort closes the connection's channels with it, a lapsed channel included.
                if (lapsed)
                    RabbitMqBoundedClose.AbortInBackground(_connection);
                else
                    await RabbitMqBoundedClose.DisposeWithinAsync(_connection, _options.ShutdownTimeout).ConfigureAwait(false);
            }
        }
        finally
        {
            // Release, never Dispose: SemaphoreSlim.Dispose does not complete pending WaitAsync
            // waiters, so disposing here would strand publishers parked on the gate forever (and
            // the first woken waiter's finally would throw trying to Release a disposed
            // semaphore, never handing the permit on). Released, each parked waiter wakes in
            // turn and observes the dispose latch; the gate holds no unmanaged resources, so leaving
            // it undisposed leaks nothing.
            _connectionGate.Release();
        }
    }
}
