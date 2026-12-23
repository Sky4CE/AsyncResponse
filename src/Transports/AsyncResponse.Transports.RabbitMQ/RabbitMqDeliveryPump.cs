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
    /// <summary>Not single-reader: a stop takes what still waits behind a handler it cannot wait for (<see cref="TakeWaiting"/>).</summary>
    private readonly Channel<QueuedDelivery> _queue = Channel.CreateUnbounded<QueuedDelivery>();
    private readonly Func<RabbitMqDelivery, Task> _handler;

    /// <summary>Never disposed: deliveries keep its token, and without a timer it holds nothing to release.</summary>
    private readonly CancellationTokenSource _revoked = new();

    private volatile bool _holdsOnlyCopies;

    /// <summary>When the delivery now being handled arrived, as a <see cref="Stopwatch"/> timestamp; 0 while none is.</summary>
    private long _handledArrivedAt;

    /// <summary>The deliveries set aside (<see cref="TrySetAside"/>). Locked for every access.</summary>
    private readonly List<QueuedDelivery> _setAside = [];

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
    /// How long the oldest of this consumer's unacknowledged deliveries has been here: the one being handled, or one
    /// set aside before it. Zero while there is none.
    /// </summary>
    public TimeSpan HeldFor
    {
        get
        {
            var oldest = Volatile.Read(ref _handledArrivedAt);
            lock (_setAside)
            {
                foreach (var waiting in _setAside)
                {
                    if (oldest == 0 || waiting.ArrivedAt < oldest)
                        oldest = waiting.ArrivedAt;
                }
            }

            return oldest == 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(oldest);
        }
    }

    /// <summary>
    /// Queues <paramref name="delivery"/> with the context it arrived under, so the handler's spans
    /// stay children of the client's own delivery span. One that arrives after the consumer ended is
    /// dropped: it stays unacknowledged, and the channel close requeues it.
    /// </summary>
    public void Enqueue(RabbitMqDelivery delivery)
        => _queue.Writer.TryWrite(new QueuedDelivery(delivery, ExecutionContext.Capture(), Stopwatch.GetTimestamp()));

    /// <summary>
    /// This process cancelled the consumer. What it received is still this process's to handle, so
    /// <see cref="Revoked"/> stays uncancelled.
    /// </summary>
    public void Complete() => _queue.Writer.TryComplete();

    /// <summary>
    /// The consumer is over because its queue is gone. The broker has no copy of the deliveries to hand to
    /// anyone else, so nothing takes them back from now on: not even the loss of the channel, after which they
    /// can still run and only no longer be settled.
    /// </summary>
    public void CompleteWithOnlyCopies()
    {
        lock (_setAside)
        {
            _holdsOnlyCopies = true;

            // Those set aside come up now, while there is still something that hands them on.
            foreach (var waiting in _setAside)
                _queue.Writer.TryWrite(waiting);
            _setAside.Clear();
            _queue.Writer.TryComplete();
        }
    }

    /// <summary>The queue of these deliveries is gone (<see cref="CompleteWithOnlyCopies"/>).</summary>
    public bool HoldsOnlyCopies => _holdsOnlyCopies;

    /// <summary>
    /// Sets the delivery being handled aside: it stays unacknowledged, the consumer goes on with the others, and it is
    /// handled once more, behind those that have arrived meanwhile, when <paramref name="until"/> has ended. It is not
    /// if the consumer has ended before: then the broker hands it to somebody else. Returns <c>false</c>, and does
    /// nothing, when the broker has no copy of it to do that with.
    /// </summary>
    public bool TrySetAside(RabbitMqDelivery delivery, Task until)
    {
        var arrivedAt = Volatile.Read(ref _handledArrivedAt);
        var waiting = new QueuedDelivery(delivery, ExecutionContext.Capture(), arrivedAt == 0 ? Stopwatch.GetTimestamp() : arrivedAt);
        lock (_setAside)
        {
            if (_holdsOnlyCopies)
                return false;

            _setAside.Add(waiting);
        }

        _ = TakeUpAgainAsync(waiting, until);
        return true;
    }

    private async Task TakeUpAgainAsync(QueuedDelivery waiting, Task until)
    {
        await until.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        lock (_setAside)
        {
            if (_setAside.Remove(waiting))
                _queue.Writer.TryWrite(waiting);
        }
    }

    /// <summary>Takes away the deliveries still waiting for the one being handled: this process will not get to them.</summary>
    public List<RabbitMqDelivery> TakeWaiting()
    {
        var waiting = new List<RabbitMqDelivery>();
        while (_queue.Reader.TryRead(out var queued))
            waiting.Add(queued.Delivery);
        return waiting;
    }

    /// <summary>
    /// The consumer is over and the broker has taken its deliveries back: its channel died, or it held
    /// one of them past the broker's <c>consumer_timeout</c>. Never throws: the client's event handlers
    /// call it, and the subscriber learns of the loss right after it.
    /// </summary>
    public void Revoke()
    {
        lock (_setAside)
        {
            if (_holdsOnlyCopies)
                return;

            _setAside.Clear();
        }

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
