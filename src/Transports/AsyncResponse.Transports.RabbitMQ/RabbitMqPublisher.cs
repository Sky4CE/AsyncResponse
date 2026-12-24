using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using System.Threading.Channels;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>What a message is to the job in it, which decides how much is done to get it to the broker.</summary>
internal enum RabbitMqPublishKind
{
    /// <summary>
    /// The job itself, for a caller who learns what became of it. While the broker blocks the connection it is held
    /// back: written, it would be taken when the alarm ends, also after the caller has given up and sent it again.
    /// </summary>
    Job,

    /// <summary>
    /// A copy of a delivery the broker still holds. It fails as soon as the connection is blocked, so that the
    /// delivery waits for the end of the alarm and not the consumer.
    /// </summary>
    CopyOfADelivery,

    /// <summary>
    /// The only copy left of a job. It is tried again while the broker cannot be reached, and it goes into a blocked
    /// connection too: the broker takes it when the alarm ends, and it is sent only once. Nobody waits for that.
    /// </summary>
    OnlyCopy,

    /// <summary>The same at a stop, which has the time for one try.</summary>
    OnlyCopyAtStop
}

/// <summary>Where a dispatcher writes its parks and its dead-letter copies.</summary>
internal interface IRabbitMqCopyPublisher
{
    /// <summary>Publishes one message and returns once the broker has confirmed it; throws when it did not.</summary>
    Task PublishAsync(
        string exchange,
        string routingKey,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        RabbitMqPublishKind kind,
        CancellationToken cancellationToken);

    /// <summary>Starts connecting, for a publish that may follow soon and will not have the time. Never throws.</summary>
    void Prepare()
    {
    }
}

/// <summary>
/// Publishes with confirms over a connection of its own. The worker transport sends its jobs through one, and
/// each subscriber its parks and dead-letter copies through another: never through the consumer's channel,
/// because RabbitMQ answers a publish it refuses by closing the channel, and blocks a connection that
/// publishes during a memory or disk alarm (<see cref="RabbitMqBlock"/>), acknowledgements included.
/// </summary>
/// <remarks>
/// The connection and its one channel are opened when a publish first needs them, and again once they have
/// closed. That is the publisher's own work and not part of the publish: a connect that takes longer than
/// <see cref="RabbitMqAsyncResponseOptions.PublishTimeout"/> goes on for the next publish instead of being
/// started anew by each, and what it fails with is told to everybody who waited for it. A failure is not
/// cached: a broker outage during the first publish breaks nothing for good. Concurrent publishers share the
/// channel; RabbitMQ.Client v7 tracks each in-flight confirm by itself.
/// </remarks>
/// <param name="options">The transport's options.</param>
/// <param name="connectionFactory">Opens the connection.</param>
/// <param name="message">What is published, for the message of a <see cref="TimeoutException"/>.</param>
/// <param name="owner">Named by the <see cref="ObjectDisposedException"/> of a publish after the dispose.</param>
/// <param name="declareTopology">
/// Runs on every new channel before the first publish on it. A job that finds its queue or its exchange deleted is
/// published once more on such a channel.
/// </param>
/// <param name="discardedChannelDisposeDelay">
/// By default long enough for a publisher that took the lock-free fast path with a discarded channel to have
/// failed on it and moved on; tests shorten it.
/// </param>
internal sealed class RabbitMqPublisher(
    RabbitMqAsyncResponseOptions options,
    IRabbitMqConnectionFactory connectionFactory,
    string message,
    Type owner,
    Func<IRabbitMqChannel, CancellationToken, Task>? declareTopology = null,
    TimeSpan? discardedChannelDisposeDelay = null) : IRabbitMqCopyPublisher, IAsyncDisposable
{
    /// <summary>
    /// How often one message is offered to a broker that answers by closing the channel. More than once,
    /// because the channel may have been closed for another message that was in flight on it.
    /// </summary>
    private const int MaxRefusals = 3;

    private readonly TimeSpan _discardedChannelDisposeDelay = discardedChannelDisposeDelay ?? TimeSpan.FromSeconds(30);

    /// <summary>Cancelled when disposal starts: ends a connection or channel build still in progress.</summary>
    private readonly CancellationTokenSource _stopping = new();

    /// <summary>Guards the two fields after it.</summary>
    private readonly object _gate = new();
    private Task<IRabbitMqChannel>? _building;
    private bool _disposed;

    // Written by the one build in progress, and by the dispose once there is none and will be none. The channel also by
    // Discard, which only ever empties it.
    private IRabbitMqConnection? _connection;
    private IRabbitMqChannel? _channel;

    private RabbitMqBlock Block => Volatile.Read(ref _connection)?.Block ?? RabbitMqBlock.Never;

    /// <summary>
    /// Publishes one message and returns once the broker has confirmed it. Everything together, opening the
    /// connection, any further try and the wait for the end of an alarm included, takes no longer than
    /// <see cref="RabbitMqAsyncResponseOptions.PublishTimeout"/>; then it ends with a <see cref="TimeoutException"/>.
    /// </summary>
    public async Task PublishAsync(
        string exchange,
        string routingKey,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        RabbitMqPublishKind kind,
        CancellationToken cancellationToken)
    {
        var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(options.PublishTimeout);

        Task? leftBehind = null;
        Task? heldUntil = null;
        var sent = false;
        var declaredAgain = false;
        var refusals = 0;
        Exception? lastFailure = null;
        try
        {
            limit.Token.ThrowIfCancellationRequested(); // no connect for a caller that has already given up
            for (var tries = 1; ; tries++)
            {
                var sending = false;
                IRabbitMqChannel? channel = null;
                try
                {
                    while (Block.Ended is { } ended)
                    {
                        if (kind is not RabbitMqPublishKind.Job)
                        {
                            // A channel to open would wait for the broker as well.
                            if (kind is RabbitMqPublishKind.CopyOfADelivery || Volatile.Read(ref _channel) is not { IsOpen: true })
                                throw Blocked(ended, sent);
                            break;
                        }

                        heldUntil = ended;
                        await ended.WaitAsync(limit.Token).ConfigureAwait(false);
                        heldUntil = null;
                    }

                    channel = Volatile.Read(ref _channel) is { IsOpen: true } open
                        ? open
                        : await GetOrBuildChannelAsync().WaitAsync(limit.Token).ConfigureAwait(false);
                    var block = Block;
                    sending = sent = true;
                    var publishing = RabbitMqBoundedClose.UntilCancelledAsync(
                        channel.BasicPublishAsync(exchange, routingKey, properties, body, limit.Token).AsTask(),
                        limit.Token);
                    if (kind is not RabbitMqPublishKind.Job
                        && await Task.WhenAny(publishing, block.Began).ConfigureAwait(false) != publishing)
                    {
                        // Its confirm comes after the alarm. The delivery of a copy waits for that, however long it
                        // takes. For the only copy of a job nobody does; its limit still withdraws it if the client
                        // has found no room for it in the connection by then.
                        leftBehind = publishing;
                        if (kind is RabbitMqPublishKind.CopyOfADelivery)
                            limit.CancelAfter(Timeout.InfiniteTimeSpan);
                        throw Blocked(block.Ended ?? Task.CompletedTask, sent, publishing);
                    }

                    await publishing.ConfigureAwait(false);
                    return;
                }
                catch (Exception ex) when (sending
                    && !declaredAgain
                    && declareTopology is not null
                    && options.DeclareTopology
                    && HadNowhereToGo(ex))
                {
                    // Somebody has deleted what this package declares, and nobody declares it for the next one: a subscriber
                    // does so only when its last job from the deleted queue has ended, which may be the one that publishes
                    // here. The next channel begins with the declarations. Once: what is still missing then is not ours.
                    declaredAgain = true;
                    lastFailure = ex;
                    sent = ex is not PublishReturnException; // a returned message was not accepted
                    Discard(channel!);
                    continue;
                }
                catch (Exception ex) when (kind is RabbitMqPublishKind.OnlyCopy
                    && ex is not RabbitMqBlockedException
                    && !(ex is OperationCanceledException && limit.IsCancellationRequested))
                {
                    if (IsRefusal(ex))
                        refusals++;
                    if (_stopping.IsCancellationRequested
                        || refusals >= MaxRefusals
                        || (sending && !IsLostChannel(ex)))
                    {
                        throw;
                    }

                    lastFailure = ex;
                }

                await Task.Delay(
                    AsyncResponseRetry.Backoff(tries, options.SubscriberRetryBaseDelay, options.SubscriberRetryMaxDelay),
                    limit.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (limit.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var text = sent
                    ? $"RabbitMQ did not confirm the {message} within {options.PublishTimeout} ({nameof(options.PublishTimeout)}). It may have been accepted all the same."
                : heldUntil is not null
                    ? $"RabbitMQ has blocked the connection because of a memory or disk alarm, and the {message} was held back here for {options.PublishTimeout} ({nameof(options.PublishTimeout)}). It was not sent."
                    : $"No connection to RabbitMQ within {options.PublishTimeout} ({nameof(options.PublishTimeout)}). The {message} was not sent.";
            throw (heldUntil ?? Block.Ended) is { } ended
                ? new RabbitMqBlockedException(text, ended, innerException: lastFailure)
                : new TimeoutException(text, lastFailure);
        }
        finally
        {
            if (leftBehind is null)
                limit.Dispose();
            else
                _ = DisposeAfterAsync(leftBehind, limit);
        }
    }

    private RabbitMqBlockedException Blocked(Task ended, bool sent, Task? publishing = null)
        => new(
            sent
                ? $"RabbitMQ has blocked the connection because of a memory or disk alarm. The {message} was sent but not confirmed, and may have been accepted: the broker takes what was sent when the alarm ends."
                : $"RabbitMQ has blocked the connection because of a memory or disk alarm. The {message} was not sent.",
            ended,
            publishing);

    private static async Task DisposeAfterAsync(Task publishing, CancellationTokenSource limit)
    {
        await publishing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        limit.Dispose();
    }

    /// <summary>
    /// The broker found no queue for the message and returned it, or no exchange and closed the channel over it.
    /// </summary>
    private static bool HadNowhereToGo(Exception failure)
        => failure is PublishReturnException or OperationInterruptedException { ShutdownReason.ReplyCode: 404 };

    /// <summary>
    /// The channel or the connection went away under the publish, which says nothing about the message. A
    /// nack, an unroutable return or an error of the client's own does.
    /// </summary>
    private static bool IsLostChannel(Exception failure)
        => failure is OperationInterruptedException or IOException or ChannelClosedException or ObjectDisposedException;

    /// <summary>
    /// The broker closed only the channel, with one of the reply codes AMQP 0-9-1 has for that: no permission,
    /// no such exchange, a body over its limit. The connection is fine and asking again will not help.
    /// </summary>
    private static bool IsRefusal(Exception failure)
        => failure is OperationInterruptedException { ShutdownReason.ReplyCode: 311 or 313 or 403 or 404 or 405 or 406 };

    /// <inheritdoc/>
    public void Prepare()
    {
        try
        {
            _ = GetOrBuildChannelAsync();
        }
        catch (ObjectDisposedException)
        {
            // Nothing will be published any more.
        }
    }

    /// <summary>
    /// Leaves <paramref name="channel"/> to the publishes that are still on it, for as long as any of them can take: the next
    /// one opens another.
    /// </summary>
    private void Discard(IRabbitMqChannel channel)
    {
        if (Interlocked.CompareExchange(ref _channel, null, channel) == channel)
        {
            _ = DisposeDiscardedChannelLaterAsync(
                channel,
                options.PublishTimeout > _discardedChannelDisposeDelay ? options.PublishTimeout : _discardedChannelDisposeDelay);
        }
    }

    /// <summary>The open channel, or the attempt to open one that is in progress; starts it when there is neither.</summary>
    private Task<IRabbitMqChannel> GetOrBuildChannelAsync()
    {
        TaskCompletionSource<IRabbitMqChannel> attempt;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, owner);
            if (_channel is { IsOpen: true } open)
                return Task.FromResult(open);
            if (_building is not null)
                return _building;

            attempt = new TaskCompletionSource<IRabbitMqChannel>(TaskCreationOptions.RunContinuationsAsynchronously);
            _building = attempt.Task;
        }

        // It can fail after everybody who waited for it has given up.
        RabbitMqBoundedClose.Observe(attempt.Task);
        _ = RunBuildAsync(attempt);
        return attempt.Task;
    }

    /// <summary>Never throws: <paramref name="attempt"/> carries the outcome.</summary>
    private async Task RunBuildAsync(TaskCompletionSource<IRabbitMqChannel> attempt)
    {
        try
        {
            var built = await BuildChannelAsync(_stopping.Token).ConfigureAwait(false);
            End();
            attempt.SetResult(built);
        }
        catch (Exception ex)
        {
            End();
            attempt.SetException(ex);
        }

        // Before anybody learns the outcome, so that a publish after a failure makes a new attempt.
        void End()
        {
            lock (_gate)
                _building = null;
        }
    }

    /// <summary>Opens what is missing. Only one runs at a time.</summary>
    private async Task<IRabbitMqChannel> BuildChannelAsync(CancellationToken stopping)
    {
        // A cached channel that has closed counts as absent: a protocol error (404/406 after an
        // exchange delete/redeclare) closes the channel without failing the publish that comes
        // next, and nothing else would replace the dead one. It is not disposed here, because a
        // concurrent publisher that took the lock-free fast path may still hold it, and its
        // retryable AlreadyClosedException would become a use-after-dispose. The dispose comes
        // later, off this path, and has to come: the client forgets a channel only when it is
        // disposed, and this connection lives as long as the process, so each replacement would
        // leave one more recorded channel on it.
        if (_channel is { } discarded)
            _ = DisposeDiscardedChannelLaterAsync(discarded, _discardedChannelDisposeDelay);
        Volatile.Write(ref _channel, null);

        // The connection is replaced when it is closed at this moment, which includes one the
        // client is still recovering: this publish gets a fresh connection now instead of failing
        // until the recovery succeeds, and the dispose ends that recovery.
        if (_connection is not null && !_connection.IsOpen)
        {
            await RabbitMqBoundedClose.DisposeWithinAsync(_connection, options.ShutdownTimeout).ConfigureAwait(false);
            Volatile.Write(ref _connection, null);
        }

        try
        {
            // Assigned only when the await succeeds, so a failed connect leaves _connection null and
            // the next publish retries. A successful connection is reused even if channel/topology setup fails.
            // Every step ends with the token, whether the broker has answered or not: the client ignores
            // it once a request is sent, and the dispose waits for this build. While nothing is stopping,
            // the client's own timeouts end a step the broker does not answer.
            if (_connection is null)
            {
                var connected = await RabbitMqBoundedClose.UntilCancelledAsync(
                    connectionFactory.CreateConnectionAsync(stopping),
                    options.ShutdownTimeout,
                    stopping).ConfigureAwait(false);
                Volatile.Write(ref _connection, connected);
            }

            var created = await RabbitMqBoundedClose.UntilCancelledAsync(
                _connection.CreateChannelAsync(publisherConfirmations: true, stopping),
                options.ShutdownTimeout,
                stopping).ConfigureAwait(false);
            if (declareTopology is not null)
            {
                try
                {
                    await RabbitMqBoundedClose.UntilCancelledAsync(declareTopology(created, stopping), stopping).ConfigureAwait(false);
                }
                catch
                {
                    // Not cached yet, so nothing else ever disposes it: release the channel here or leak it.
                    await RabbitMqBoundedClose.DisposeWithinAsync(created, options.ShutdownTimeout).ConfigureAwait(false);
                    throw;
                }
            }

            // Publish the channel only once it is fully initialized; if anything above threw, _channel stays
            // null so a later publish recreates it instead of awaiting a permanently faulted task.
            Volatile.Write(ref _channel, created);
            return created;
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            throw new ObjectDisposedException(owner.FullName);
        }
        catch (OperationCanceledException ex)
        {
            // The client gives a request up by itself when the broker does not answer, and ends it as cancelled. A caller
            // would take that for a cancellation of its own.
            throw new TimeoutException($"RabbitMQ did not answer while the channel was being opened. The {message} was not sent.", ex);
        }
    }

    private static async Task DisposeDiscardedChannelLaterAsync(IRabbitMqChannel discarded, TimeSpan delay)
    {
        await Task.Delay(delay).ConfigureAwait(false);
        try
        {
            await discarded.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Best effort: the broker side of a dead channel is already gone.
        }
    }

    /// <summary>Releases resources held by this instance.</summary>
    public async ValueTask DisposeAsync()
    {
        Task? building;
        lock (_gate)
        {
            if (_disposed)
                return;

            _disposed = true; // no build starts from here on
            building = _building;
        }

        // The source is never disposed: without a timer it holds nothing, and a publisher may still ask it.
        try
        {
            _stopping.Cancel();
        }
        catch (AggregateException)
        {
            // Cancel rethrows what a callback registered by that build threw, once all of them have
            // run: the build is cancelled, and the connection must still be closed.
        }

        if (building is not null)
            await building.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        // Each step is bounded app-side by ShutdownTimeout (RabbitMqBoundedClose): against a broker
        // that stopped answering the client's own channel close waits 20 s. A lapsed close is
        // abandoned, and the connection is aborted and then disposed in the background.
        var lapsed = false;
        if (_channel is not null)
        {
            using var cts = new CancellationTokenSource(options.ShutdownTimeout);
            try
            {
                lapsed = !await RabbitMqBoundedClose.WithinAsync(_channel.CloseAsync(cts.Token), options.ShutdownTimeout).ConfigureAwait(false);
            }
            catch
            {
                // Best effort: the channel may already be closed by broker-side shutdown.
            }

            if (!lapsed)
                await RabbitMqBoundedClose.DisposeWithinAsync(_channel, options.ShutdownTimeout).ConfigureAwait(false);
        }

        if (_connection is not null)
        {
            if (!lapsed)
            {
                using var cts = new CancellationTokenSource(options.ShutdownTimeout);
                try
                {
                    lapsed = !await RabbitMqBoundedClose.WithinAsync(
                        _connection.CloseAsync(options.ShutdownTimeout, cts.Token),
                        options.ShutdownTimeout).ConfigureAwait(false);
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
                await RabbitMqBoundedClose.DisposeWithinAsync(_connection, options.ShutdownTimeout).ConfigureAwait(false);
        }
    }
}
