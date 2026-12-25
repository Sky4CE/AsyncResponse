using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;

namespace AsyncResponse.Transports.RabbitMQ;

internal interface IRabbitMqConnectionFactory
{
    Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default);
}

internal sealed class RabbitMqConnectionFactoryAdapter(
    RabbitMqAsyncResponseOptions options,
    ILogger? logger = null) : IRabbitMqConnectionFactory
{
    /// <summary>Creates the requested resource.</summary>
    public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        var factory = CreateFactory(options);
        var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        return new RabbitMqConnectionAdapter(connection, options.BrokerConsumerTimeout, logger);
    }

    private static ConnectionFactory CreateFactory(RabbitMqAsyncResponseOptions options)
    {
        var factory = new ConnectionFactory
        {
            AutomaticRecoveryEnabled = options.AutomaticRecoveryEnabled,
            TopologyRecoveryEnabled = options.TopologyRecoveryEnabled,
            NetworkRecoveryInterval = options.NetworkRecoveryInterval,
            RequestedHeartbeat = options.RequestedHeartbeat,
            ClientProvidedName = options.ClientProvidedName,
            ConsumerDispatchConcurrency = 1
        };

        if (!string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            factory.Uri = new Uri(options.ConnectionString);
            return factory;
        }

        factory.HostName = RabbitMqOptionsValidator.Required(options.HostName, nameof(options.HostName));
        factory.Port = options.Port;
        factory.VirtualHost = RabbitMqOptionsValidator.Required(options.VirtualHost, nameof(options.VirtualHost));
        factory.UserName = RabbitMqOptionsValidator.Required(options.UserName, nameof(options.UserName));
        factory.Password = options.Password;
        return factory;
    }
}

internal interface IRabbitMqConnection : IAsyncDisposable
{
    /// <summary>False while the connection is down — with automatic recovery enabled, also for as long as the client is still reconnecting it.</summary>
    bool IsOpen { get; }

    /// <summary>Whether the broker blocks the connection because of an alarm. It does that to publishing connections only.</summary>
    RabbitMqBlock Block => RabbitMqBlock.Never;

    Task<IRabbitMqChannel> CreateChannelAsync(bool publisherConfirmations = false, CancellationToken cancellationToken = default);
    Task CloseAsync(TimeSpan timeout, CancellationToken cancellationToken = default);

    /// <summary>
    /// Aborts the connection: the broker need not answer, and the client closes the socket itself,
    /// normally at once and otherwise when its own 5 s bound lapses. It adds nothing to a graceful
    /// connection close that has already begun: that one closes the socket at the end of its own
    /// timeout. The fallback once a graceful close outlived its budget
    /// (<see cref="RabbitMqBoundedClose"/>).
    /// </summary>
    Task AbortAsync();
}

internal sealed class RabbitMqConnectionAdapter : IRabbitMqConnection
{
    private readonly IConnection _inner;
    private readonly TimeSpan? _brokerConsumerTimeout;

    /// <param name="inner">The client's connection.</param>
    /// <param name="brokerConsumerTimeout"><see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/>.</param>
    /// <param name="logger">
    /// Told when the broker blocks the connection and when it unblocks it. Nothing else would say why nothing is
    /// published meanwhile: the connection stays open.
    /// </param>
    public RabbitMqConnectionAdapter(IConnection inner, TimeSpan? brokerConsumerTimeout = null, ILogger? logger = null)
    {
        _inner = inner;
        _brokerConsumerTimeout = brokerConsumerTimeout;

        inner.ConnectionBlockedAsync += (_, args) =>
        {
            Block.Begin();
            if (logger is not null)
            {
                SafeLog.Try(() => logger.LogWarning(
                    "RabbitMQ blocked a connection this process publishes on, because of a resource alarm ({Reason}). Until the alarm ends, jobs are held back here, each publish for at most PublishTimeout. Free memory or disk space on the broker.",
                    args.Reason));
            }

            return Task.CompletedTask;
        };
        inner.ConnectionUnblockedAsync += (_, _) =>
        {
            Block.End();
            if (logger is not null)
                SafeLog.Try(() => logger.LogInformation("RabbitMQ unblocked the connection: it takes publishes again."));
            return Task.CompletedTask;
        };

        // Nobody says "unblocked" for a connection that is gone, and the client may bring this one back.
        inner.ConnectionShutdownAsync += (_, _) =>
        {
            Block.End();
            return Task.CompletedTask;
        };
    }

    public bool IsOpen => _inner.IsOpen;

    /// <inheritdoc/>
    public RabbitMqBlock Block { get; } = new();

    /// <summary>Creates the requested resource.</summary>
    public async Task<IRabbitMqChannel> CreateChannelAsync(bool publisherConfirmations = false, CancellationToken cancellationToken = default)
    {
        // Enabling publisher confirmations with tracking makes BasicPublishAsync await the broker
        // acknowledgement and throw on a nack or an unroutable (mandatory) return, so a worker job is
        // never silently lost. Consumer channels publish nothing: they pass false and keep the lighter default.
        var options = publisherConfirmations
            ? new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true)
            : null;
        var channel = await _inner.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
        return new RabbitMqChannelAdapter(channel, MayCancelForConsumerTimeout(_inner.ServerProperties) ? _brokerConsumerTimeout : null);
    }

    /// <summary>
    /// Whether this broker may cancel a consumer for <c>consumer_timeout</c>. RabbitMQ does from 4.3 on;
    /// before that it closes the channel, and a cancel can only mean that the queue is gone. A broker
    /// that does not say what it is, or is not RabbitMQ, may.
    /// </summary>
    internal static bool MayCancelForConsumerTimeout(IDictionary<string, object?>? serverProperties)
    {
        return Text("product") != "RabbitMQ"
            || Text("version")?.Split('.') is not [var major, var minor, ..]
            || !int.TryParse(major, NumberStyles.None, CultureInfo.InvariantCulture, out var majorNumber)
            || !int.TryParse(minor, NumberStyles.None, CultureInfo.InvariantCulture, out var minorNumber)
            || (majorNumber, minorNumber).CompareTo((4, 3)) >= 0;

        // An AMQP long string: the client hands it over as it came.
        string? Text(string name)
            => serverProperties?.TryGetValue(name, out var value) == true && value is byte[] bytes ? Encoding.UTF8.GetString(bytes) : null;
    }

    /// <summary>Runs the CloseAsync operation.</summary>
    public Task CloseAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
        => _inner.CloseAsync(200, "AsyncResponse shutdown", timeout, abort: false, cancellationToken);

    /// <summary>Runs the AbortAsync operation.</summary>
    public Task AbortAsync()
        => _inner.CloseAsync(200, "AsyncResponse shutdown", TimeSpan.Zero, abort: true, CancellationToken.None);

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync() => _inner.DisposeAsync();
}

/// <summary>
/// Bounds app-side what RabbitMQ.Client bounds only loosely against a broker that stopped answering
/// (or a black-holed network). A cancellation token no longer ends a request once it is sent, and a
/// channel close ignores it for as long as the channel is open: the consumer cancel, the channel
/// close, the dispose of an open channel and every request that builds one each wait up to
/// <c>ContinuationTimeout</c> (20 s by default), and each step of the connection's handshake up to
/// 10 s. A connection close keeps to the timeout it is given, but starts it only once the client's
/// recovery loop has stopped. The startup budget counts one
/// <see cref="RabbitMqAsyncResponseOptions.ShutdownTimeout"/> for the cancel and one for both closes,
/// and nothing for a build a stop interrupts.
/// </summary>
internal static class RabbitMqBoundedClose
{
    /// <summary>
    /// Awaits <paramref name="close"/> (a close, or the consumer cancel or dispose around it) for at
    /// most <paramref name="budget"/>; <c>false</c> when the budget lapsed first. The abandoned close
    /// keeps running and its eventual fault is observed. A close that fails within the budget throws
    /// what it failed with.
    /// </summary>
    public static async Task<bool> WithinAsync(Task close, TimeSpan budget)
    {
        try
        {
            await close.WaitAsync(budget > TimeSpan.Zero ? budget : TimeSpan.Zero).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            // Not a filter on IsCompleted: a close can finish between the timer firing and the
            // filter running. The filter would then be false, and the TimeoutException would escape
            // as a fault.
            if (close.IsCompleted)
            {
                await close.ConfigureAwait(false);
                return true;
            }

            Observe(close);
            return false;
        }
    }

    /// <summary>
    /// Awaits <paramref name="step"/>, a request that builds a connection or channel, but no longer
    /// than until <paramref name="cancellationToken"/> fires. The abandoned step keeps running and its
    /// eventual fault is observed.
    /// </summary>
    public static async Task UntilCancelledAsync(Task step, CancellationToken cancellationToken)
    {
        try
        {
            await step.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Observe(step);
            throw;
        }
    }

    /// <summary>
    /// The same for a step that creates the connection or channel. Should the abandoned step still
    /// succeed, nobody else holds what it created, so it is disposed here, in the background and
    /// within <paramref name="disposeBudget"/>.
    /// </summary>
    public static async Task<T> UntilCancelledAsync<T>(Task<T> step, TimeSpan disposeBudget, CancellationToken cancellationToken)
        where T : IAsyncDisposable
    {
        try
        {
            return await step.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Observe(DisposeOnceCreatedAsync(step, disposeBudget));
            throw;
        }
    }

    private static async Task DisposeOnceCreatedAsync<T>(Task<T> step, TimeSpan budget)
        where T : IAsyncDisposable
    {
        var created = await step.ConfigureAwait(false);
        await DisposeWithinAsync(created, budget).ConfigureAwait(false);
    }

    /// <summary>
    /// Disposes <paramref name="resource"/>, waiting for at most <paramref name="budget"/>; past it the
    /// dispose is abandoned like a lapsed close. Never throws: whatever ended the owner's work is what
    /// it reports, not a failure to clean up after it.
    /// </summary>
    public static async Task DisposeWithinAsync(IAsyncDisposable resource, TimeSpan budget)
    {
        try
        {
            await WithinAsync(resource.DisposeAsync().AsTask(), budget).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Best effort: the broker side of a dead channel or connection is already gone.
        }
    }

    /// <summary>
    /// The fallback once a close lapsed: aborts <paramref name="connection"/> and disposes it once the
    /// abort ends, without waiting for either (an abort may take 5 s of its own before it closes the
    /// socket, so awaiting it could overrun the budget it exists to keep). Never throws.
    /// </summary>
    public static void AbortInBackground(IRabbitMqConnection connection)
    {
        Task abort;
        try
        {
            abort = connection.AbortAsync();
        }
        catch (Exception ex)
        {
            // Best effort: the process is stopping, and its exit closes the socket anyway.
            abort = Task.FromException(ex);
        }

        Observe(AbortThenDisposeAsync(abort, connection));
    }

    private static async Task AbortThenDisposeAsync(Task abort, IRabbitMqConnection connection)
    {
        try
        {
            await abort.ConfigureAwait(false);
        }
        finally
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Keeps the fault of a task nobody waits for any more from being reported as unobserved.</summary>
    internal static void Observe(Task task)
        => _ = task.ContinueWith(
            static abandoned => _ = abandoned.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
}

internal interface IRabbitMqChannel : IAsyncDisposable
{
    /// <summary>False once the channel is closed (a 404/406 protocol error closes it without any callback failing).</summary>
    bool IsOpen { get; }
    Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default);
    Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default);
    Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default);
    Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default);
    ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default);

    /// <summary>
    /// Starts consuming. <paramref name="handler"/> is given one delivery after the other, in arrival order, the next when its
    /// task has completed (<see cref="RabbitMqDeliveryPump"/>).
    /// </summary>
    Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default);

    /// <summary>
    /// Has the broker send the consumer of this channel up to <paramref name="prefetchCount"/> deliveries more, beside those
    /// it holds: these stay its own to settle, and count no more. Returns <c>false</c> when there is no consumer to do that
    /// for. When it fails the consumer is over (<see cref="RabbitMqConsumer.Terminated"/>).
    /// </summary>
    /// <param name="prefetchCount">How many deliveries the new window holds.</param>
    /// <param name="cancellationToken">Ends the attempt.</param>
    Task<bool> RenewWindowAsync(ushort prefetchCount, CancellationToken cancellationToken = default) => Task.FromResult(false);

    /// <summary>
    /// Cancels the consumer that <see cref="BasicConsumeAsync"/> has returned under <paramref name="consumerTag"/>.
    /// </summary>
    Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default);
    ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default);
    ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default);
    Task CloseAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// The client's channel. <paramref name="brokerConsumerTimeout"/> is
/// <see cref="RabbitMqAsyncResponseOptions.BrokerConsumerTimeout"/>, by which <see cref="BasicConsumeAsync"/>
/// tells why the broker cancelled a consumer; <c>null</c> when it cannot have been for that.
/// </summary>
internal sealed class RabbitMqChannelAdapter(IChannel inner, TimeSpan? brokerConsumerTimeout = null) : IRabbitMqChannel
{
    /// <summary>This process asked for the consumer cancel, so the end of the consumer revokes nothing.</summary>
    private volatile bool _cancelRequested;

    /// <summary>
    /// The consumer of this channel. Once it is there, it is read and replaced only by who holds <see cref="_registering"/>.
    /// </summary>
    private volatile Registration? _registration;

    /// <summary>
    /// Held while the consumer is registered anew or cancelled, so that a cancel meets the registration that is there.
    /// </summary>
    private readonly SemaphoreSlim _registering = new(1, 1);

    /// <param name="Queue">What it consumes.</param>
    /// <param name="Tag">What the broker calls it now.</param>
    /// <param name="Consumer">The client's consumer. It keeps its deliveries, whatever tag they came under.</param>
    /// <param name="Pump">Hands them on.</param>
    /// <param name="Terminated">Completes when nothing will be delivered any more.</param>
    private sealed record Registration(string Queue, string Tag, AsyncEventingBasicConsumer Consumer, RabbitMqDeliveryPump Pump, TaskCompletionSource<string> Terminated);

    /// <summary>
    /// The tags of registrations that <see cref="RenewWindowAsync"/> has ended. Their end says nothing about the consumer.
    /// </summary>
    private readonly ConcurrentDictionary<string, bool> _replacedTags = new(StringComparer.Ordinal);

    public bool IsOpen => inner.IsOpen;

    /// <summary>Runs the ExchangeDeclareAsync operation.</summary>
    public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default)
        => inner.ExchangeDeclareAsync(exchange, type, durable, autoDelete, cancellationToken: cancellationToken);

    /// <summary>Runs the QueueDeclareAsync operation.</summary>
    public async Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default)
        => await inner.QueueDeclareAsync(queue, durable, exclusive, autoDelete, arguments, cancellationToken: cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the QueueBindAsync operation.</summary>
    public Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default)
        => inner.QueueBindAsync(queue, exchange, routingKey, cancellationToken: cancellationToken);

    /// <summary>Runs the BasicQosAsync operation.</summary>
    public Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default)
        => inner.BasicQosAsync(0, prefetchCount, global: false, cancellationToken);

    /// <summary>Runs the BasicPublishAsync operation.</summary>
    public ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        => inner.BasicPublishAsync(exchange, routingKey, mandatory: true, properties, body, cancellationToken);

    /// <summary>Runs the BasicConsumeAsync operation.</summary>
    public async Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default)
    {
        var pump = new RabbitMqDeliveryPump(handler);
        var consumer = new AsyncEventingBasicConsumer(inner);
        consumer.ReceivedAsync += (_, args) =>
        {
            pump.Enqueue(new RabbitMqDelivery(
                args.ConsumerTag,
                args.DeliveryTag,
                args.Redelivered,
                args.Exchange,
                args.RoutingKey,
                args.BasicProperties,
                // A copy: the client takes the body's memory back when this callback returns, which
                // is before the handler has read it.
                args.Body.ToArray(),
                pump.Revoked)
            {
                Source = pump
            });
            return Task.CompletedTask;
        };

        // Deliveries can stop without any exception reaching the subscriber: a broker-side
        // basic.cancel only raises UnregisteredAsync and a channel-level protocol close only raises
        // ChannelShutdownAsync. Fold both into one termination task the subscriber can await. When the
        // broker has taken the deliveries back, those received but not started are revoked: it hands
        // them to another consumer. A client-initiated BasicCancelAsync completes the task too
        // (cancel-ok also raises UnregisteredAsync; the subscriber filters that out with its stopping
        // token) but revokes nothing: the running handler's delivery is still this consumer's to settle.
        var terminated = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        consumer.UnregisteredAsync += (_, args) =>
        {
            if (args.ConsumerTags is [var tag] && _replacedTags.TryRemove(tag, out bool _))
                return Task.CompletedTask;

            if (_cancelRequested)
            {
                pump.Complete();
                terminated.TrySetResult("this process canceled the consumer");
            }
            else if (!inner.IsOpen)
            {
                // No cancel: a channel that shuts down unregisters its consumers too, and this event
                // may come before the channel's own.
                pump.Revoke();
                terminated.TrySetResult(DescribeShutdown(inner.CloseReason));
            }
            else if (HeldPastConsumerTimeout(pump.HeldFor))
            {
                pump.Revoke();
                terminated.TrySetResult("the broker canceled the consumer (basic.cancel) for holding a delivery past consumer_timeout");
            }
            else
            {
                // The queue was deleted, or its node went down. The broker redelivers nothing from a
                // deleted queue: what was received exists only here, and dropped here it is lost. All
                // of it is started first, and only then may the subscriber give the channel up and
                // consume again. What still waits then, or runs because the channel died before that,
                // goes on beside the next consumer.
                pump.CompleteWithOnlyCopies();
                _ = pump.Completion.ContinueWith(
                    static (_, ended) => ((TaskCompletionSource<string>)ended!).TrySetResult("the broker canceled the consumer (basic.cancel): its queue was deleted, or the queue's node went down"),
                    terminated,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }

            return Task.CompletedTask;
        };
        inner.ChannelShutdownAsync += (_, args) =>
        {
            pump.Revoke();
            terminated.TrySetResult(DescribeShutdown(args));
            return Task.CompletedTask;
        };

        static string DescribeShutdown(ShutdownEventArgs? reason)
            => reason is null ? "the channel shut down" : $"the channel shut down ({reason.ReplyCode} {reason.ReplyText})";

        try
        {
            var consumerTag = await RegisterAsync(queue, consumer, cancellationToken).ConfigureAwait(false);
            _registration = new Registration(queue, consumerTag, consumer, pump, terminated);
            return new RabbitMqConsumer(consumerTag, terminated.Task) { HandlersDone = pump.Completion };
        }
        catch
        {
            // No consumer, so nothing else ends the pump.
            pump.Revoke();
            throw;
        }
    }

    private Task<string> RegisterAsync(string queue, AsyncEventingBasicConsumer consumer, CancellationToken cancellationToken)
        => inner.BasicConsumeAsync(
            queue,
            autoAck: false,
            consumerTag: string.Empty,
            noLocal: false,
            exclusive: false,
            arguments: null,
            consumer,
            cancellationToken);

    /// <summary>
    /// A prefetch count holds for one registration, and cannot be raised for it. So the consumer is registered once more,
    /// and its old registration is cancelled. That one keeps what it was sent: a cancel takes nothing back, and all of it
    /// can still be settled on this channel.
    /// </summary>
    public async Task<bool> RenewWindowAsync(ushort prefetchCount, CancellationToken cancellationToken = default)
    {
        await _registering.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_cancelRequested
                || !inner.IsOpen
                || _registration is not { Terminated.Task.IsCompleted: false, Pump.HoldsOnlyCopies: false } old)
            {
                return false;
            }

            try
            {
                // It holds for every registration that follows, and for none that is there. The new one first: a queue declared
                // elsewhere as auto-delete goes with its last consumer.
                await BasicQosAsync(prefetchCount, cancellationToken).ConfigureAwait(false);
                var tag = await RegisterAsync(old.Queue, old.Consumer, cancellationToken).ConfigureAwait(false);
                _replacedTags[old.Tag] = true;
                old.Pump.Window = new RabbitMqWindow(tag, prefetchCount);
                _registration = old with { Tag = tag };
                await inner.BasicCancelAsync(old.Tag, cancellationToken: cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                // A registration that the broker makes after the client has stopped waiting for it belongs to nobody, and
                // what it is sent would be held for ever. Only a new channel is sure to have none.
                old.Terminated.TrySetResult($"its prefetch window could not be renewed ({ex.GetType().Name}: {ex.Message})");
                throw;
            }
        }
        finally
        {
            _registering.Release();
        }
    }

    /// <summary>
    /// Whether a broker's cancel means <c>consumer_timeout</c> (quorum queues on RabbitMQ 4.3 and later):
    /// basic.cancel gives no reason, but a consumer cannot have timed out before it held a delivery for
    /// that long. A little less counts too, because the broker's clock starts with the send and
    /// <paramref name="held"/> with the arrival.
    /// </summary>
    private bool HeldPastConsumerTimeout(TimeSpan held)
        => brokerConsumerTimeout is { } timeout && held >= 0.9 * timeout;

    /// <summary>Runs the BasicCancelAsync operation.</summary>
    public async Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
    {
        _cancelRequested = true;
        await _registering.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await inner.BasicCancelAsync(_registration?.Tag ?? consumerTag, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _registering.Release();
        }
    }

    /// <summary>Runs the BasicAckAsync operation.</summary>
    public ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default)
        => inner.BasicAckAsync(deliveryTag, multiple: false, cancellationToken);

    /// <summary>Runs the BasicNackAsync operation.</summary>
    public ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
        => inner.BasicNackAsync(deliveryTag, multiple: false, requeue, cancellationToken);

    /// <summary>Runs the CloseAsync operation.</summary>
    public Task CloseAsync(CancellationToken cancellationToken = default)
        => inner.CloseAsync(200, "AsyncResponse shutdown", abort: false, cancellationToken);

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync() => inner.DisposeAsync();
}

/// <summary>
/// An active consumer subscription. <see cref="Terminated"/> completes (with a reason) when the
/// broker cancels the consumer or the channel shuts down — cases that stop deliveries forever
/// without failing any pending call. After a cancel because the queue is gone it waits until the handler
/// has been given all deliveries received: the broker has no other copy of them.
/// </summary>
internal sealed record RabbitMqConsumer(string ConsumerTag, Task<string> Terminated)
{
    /// <summary>
    /// Completes once the consumer is over and its handler's last task has completed (<see cref="RabbitMqDeliveryPump.Completion"/>);
    /// never faults. Later than <see cref="Terminated"/> by whatever the handler still running needs.
    /// </summary>
    public Task HandlersDone { get; init; } = Task.CompletedTask;
}

/// <summary>
/// One delivery. <see cref="RabbitMqDelivery.Body"/> is the delivery's own memory, safe to keep after
/// its handler returned. <see cref="RabbitMqDelivery.CancellationToken"/> is cancelled once the broker
/// has taken the consumer's unacknowledged deliveries back: its channel died, or the consumer was
/// cancelled for holding one past the broker's <c>consumer_timeout</c>. Never for one whose queue has been
/// deleted (<see cref="IsOnlyCopy"/>).
/// </summary>
internal sealed record RabbitMqDelivery(
    string ConsumerTag,
    ulong DeliveryTag,
    bool Redelivered,
    string Exchange,
    string RoutingKey,
    IReadOnlyBasicProperties BasicProperties,
    ReadOnlyMemory<byte> Body,
    CancellationToken CancellationToken)
{
    private int _settled;

    /// <summary>The consumer that received it.</summary>
    public RabbitMqDeliveryPump? Source { get; init; }

    /// <summary>When it arrived, as a <see cref="System.Diagnostics.Stopwatch"/> timestamp.</summary>
    public long ArrivedAt { get; set; }

    /// <summary>The context it arrived under.</summary>
    public ExecutionContext? Context { get; set; }

    /// <summary>It is still held when its handler's task has completed (<see cref="RabbitMqDeliveryPump.Keep"/>).</summary>
    public bool IsKept { get; set; }

    /// <summary>Somebody has settled it, or is about to.</summary>
    public bool IsSettled => Volatile.Read(ref _settled) != 0;

    /// <summary>
    /// <c>true</c> for the one who may settle it. RabbitMQ closes the channel over a second settlement of the same delivery,
    /// and with it goes every other delivery on it.
    /// </summary>
    public bool TrySettle() => Interlocked.Exchange(ref _settled, 1) == 0;

    /// <summary>
    /// When it was first tried too early: the channel could not say who is to get the response
    /// (<see cref="RabbitMqChannelRefusals"/>), or the flow it wakes up was still running.
    /// </summary>
    public long? RefusedAt { get; set; }

    /// <summary>The channel could not be reached when it was refused last.</summary>
    public bool RefusedByOutage { get; set; }

    /// <summary><see cref="RefusedAt"/> has been set anew, because the channel was back.</summary>
    public bool RefusedAnew { get; set; }

    /// <summary>The response in it, once it has been read: its text, and the correlation id if it has one.</summary>
    public (string Json, string? CorrelationId)? Response { get; set; }

    /// <summary>
    /// The line about its failure is an Error. Without one the line about the end of the job has to be: an alert goes by the level.
    /// </summary>
    public bool HasErrorLine { get; set; }

    /// <summary>
    /// Set while only an alarm keeps the delivery from the park queue: the failure it is parked for. When its turn
    /// comes again it is parked and not run.
    /// </summary>
    public Exception? ToBeParkedFor { get; set; }

    /// <summary>
    /// The copy for the park queue that went out before the broker blocked the connection, if one did. It is not confirmed yet.
    /// </summary>
    public Task? SentCopy { get; set; }

    /// <summary>
    /// Set while only an alarm keeps a failed delivery from going back as a copy: what it has failed with, and how many attempts are
    /// behind it then. When its turn comes again it goes back and is not run.
    /// </summary>
    public (Exception Failure, long Attempts)? ToGoBackAfter { get; set; }

    /// <summary>
    /// The same as <see cref="SentCopy"/> of the copy that is to take its place in the queue. The broker takes it when the alarm is
    /// over, and with a second one the message would be in the queue twice.
    /// </summary>
    public Task? SentReplacement { get; set; }

    /// <summary>
    /// Its queue has been deleted under the consumer, so the broker has no copy left to deliver again: dropped
    /// or requeued, the message is lost. Can turn true at any time while the delivery is here.
    /// </summary>
    public bool IsOnlyCopy => Source?.HoldsOnlyCopies == true;
}
