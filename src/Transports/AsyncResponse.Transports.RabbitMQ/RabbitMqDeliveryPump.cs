using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Runs one consumer's deliveries one at a time, in arrival order, outside the client's dispatch
/// loop. RabbitMQ.Client tells a consumer everything on that one loop, in order: a handler running
/// on it holds back the broker's cancel of the consumer until every delivery buffered ahead of the
/// notice has run, also when the broker has already given those jobs to another consumer (a quorum
/// queue's <c>consumer_timeout</c> on RabbitMQ 4.3 and later). The client's own close and dispose
/// wait for that loop too.
/// <para>
/// The queue needs no bound of its own: every delivery in it is still unacknowledged, so it never
/// holds more than the consumer's prefetch count.
/// </para>
/// </summary>
internal sealed class RabbitMqDeliveryPump
{
    private readonly Channel<QueuedDelivery> _queue =
        Channel.CreateUnbounded<QueuedDelivery>(new UnboundedChannelOptions { SingleReader = true });
    private readonly Func<RabbitMqDelivery, Task> _handler;

    /// <summary>Never disposed: deliveries keep its token, and without a timer it holds nothing to release.</summary>
    private readonly CancellationTokenSource _revoked = new();

    /// <summary>When the delivery now being handled arrived, as a <see cref="Stopwatch"/> timestamp; 0 while none is.</summary>
    private long _handledArrivedAt;

    /// <summary>Starts the pump for <paramref name="handler"/>.</summary>
    public RabbitMqDeliveryPump(Func<RabbitMqDelivery, Task> handler)
    {
        _handler = handler;
        Completion = Task.Run(RunAsync);
    }

    /// <summary>Completes once the consumer is over and none of its handlers runs any more. Never faults.</summary>
    public Task Completion { get; }

    /// <summary>Cancelled once the broker has taken the consumer's unacknowledged deliveries back.</summary>
    public CancellationToken Revoked => _revoked.Token;

    /// <summary>
    /// How long the delivery being handled has been here: none of this consumer's unacknowledged ones
    /// is older. Zero while none is being handled.
    /// </summary>
    public TimeSpan HeldFor
        => Volatile.Read(ref _handledArrivedAt) is var arrivedAt and not 0 ? Stopwatch.GetElapsedTime(arrivedAt) : TimeSpan.Zero;

    /// <summary>
    /// Queues <paramref name="delivery"/> with the context it arrived under, so the handler's spans
    /// stay children of the client's own delivery span. One that arrives after the consumer ended is
    /// dropped: it stays unacknowledged, and the channel close requeues it.
    /// </summary>
    public void Enqueue(RabbitMqDelivery delivery)
        => _queue.Writer.TryWrite(new QueuedDelivery(delivery, ExecutionContext.Capture(), Stopwatch.GetTimestamp()));

    /// <summary>
    /// The consumer is over, but what it received is still this process's to handle, so
    /// <see cref="Revoked"/> stays uncancelled: this process cancelled the consumer, or the queue is
    /// gone and the broker has no copy to hand to anyone else.
    /// </summary>
    public void Complete() => _queue.Writer.TryComplete();

    /// <summary>
    /// The consumer is over and the broker has taken its deliveries back: its channel died, or it held
    /// one of them past the broker's <c>consumer_timeout</c>. Never throws: the client's event handlers
    /// call it, and the subscriber learns of the loss right after it.
    /// </summary>
    public void Revoke()
    {
        try
        {
            // Before the queue completes: the pump must not take the next delivery for a live one.
            _revoked.Cancel();
        }
        catch (AggregateException)
        {
            // Cancel rethrows what a callback registered on a delivery's token threw, once all of
            // them have run: the deliveries are revoked all the same.
        }
        finally
        {
            _queue.Writer.TryComplete();
        }
    }

    private async Task RunAsync()
    {
        await foreach (var queued in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            Volatile.Write(ref _handledArrivedAt, queued.ArrivedAt);
            try
            {
                await InvokeAsync(queued).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Settling and logging a failed delivery is the handler's own job. Whatever still
                // escapes it must not end the pump: every delivery behind this one would stay
                // unacknowledged, unhandled, for as long as the channel lives.
            }

            Volatile.Write(ref _handledArrivedAt, 0);
        }
    }

    private Task InvokeAsync(QueuedDelivery queued)
    {
        if (queued.Context is null)
            return _handler(queued.Delivery);

        Task? running = null;
        ExecutionContext.Run(queued.Context, _ => running = _handler(queued.Delivery), null);
        return running!;
    }

    private readonly record struct QueuedDelivery(RabbitMqDelivery Delivery, ExecutionContext? Context, long ArrivedAt);
}
