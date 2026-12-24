using System.Diagnostics;
using System.Threading.Channels;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Hands one consumer's deliveries to its handler, in arrival order, outside the client's dispatch loop: the next one when
/// the handler's task has completed. RabbitMQ.Client tells a consumer everything on that one loop, in order: a handler
/// running on it holds back the broker's cancel of the consumer until every delivery buffered ahead of the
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
    private readonly Channel<RabbitMqDelivery> _queue = Channel.CreateUnbounded<RabbitMqDelivery>();
    private readonly Func<RabbitMqDelivery, Task> _handler;

    /// <summary>Never disposed: deliveries keep its token, and without a timer it holds nothing to release.</summary>
    private readonly CancellationTokenSource _revoked = new();

    private volatile bool _holdsOnlyCopies;

    /// <summary>The deliveries the handler has been given and nobody has settled. Locked for every access, to <see cref="_setAside"/> as well.</summary>
    private readonly HashSet<RabbitMqDelivery> _unsettled = new(ReferenceEqualityComparer.Instance);

    /// <summary>Those of them that are set aside (<see cref="TrySetAside"/>).</summary>
    private readonly HashSet<RabbitMqDelivery> _setAside = new(ReferenceEqualityComparer.Instance);

    /// <summary>Starts the pump for <paramref name="handler"/>.</summary>
    public RabbitMqDeliveryPump(Func<RabbitMqDelivery, Task> handler)
    {
        _handler = handler;
        Completion = Task.Run(RunAsync);
    }

    /// <summary>
    /// Completes once the consumer is over and the handler has been given everything it had received. Of a handler that
    /// settles after its task has completed (<see cref="Keep"/>) some deliveries may go on. Never faults.
    /// </summary>
    public Task Completion { get; }

    /// <summary>Cancelled once the broker has taken the consumer's unacknowledged deliveries back.</summary>
    public CancellationToken Revoked => _revoked.Token;

    /// <summary>
    /// How long the oldest of this consumer's unacknowledged deliveries has been here, whether its handler runs, waits, or
    /// has set it aside. Zero while there is none.
    /// </summary>
    public TimeSpan HeldFor
    {
        get
        {
            long oldest = 0;
            lock (_unsettled)
            {
                foreach (var delivery in _unsettled)
                {
                    if (oldest == 0 || delivery.ArrivedAt < oldest)
                        oldest = delivery.ArrivedAt;
                }
            }

            return oldest == 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(oldest);
        }
    }

    /// <summary>How many deliveries the handler has been given and nobody has settled: each holds one of the consumer's prefetch count.</summary>
    public int Unsettled
    {
        get
        {
            lock (_unsettled)
                return _unsettled.Count;
        }
    }

    /// <summary>
    /// Queues <paramref name="delivery"/> with the context it arrived under, so the handler's spans
    /// stay children of the client's own delivery span. One that arrives after the consumer ended is
    /// dropped: it stays unacknowledged, and the channel close requeues it.
    /// </summary>
    public void Enqueue(RabbitMqDelivery delivery)
    {
        delivery.ArrivedAt = Stopwatch.GetTimestamp();
        delivery.Context = ExecutionContext.Capture();
        _queue.Writer.TryWrite(delivery);
    }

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
        lock (_unsettled)
        {
            _holdsOnlyCopies = true;

            // Those set aside come up now, while there is still something that hands them on.
            foreach (var delivery in _setAside)
                _queue.Writer.TryWrite(delivery);
            _setAside.Clear();
            _queue.Writer.TryComplete();
        }
    }

    /// <summary>The queue of these deliveries is gone (<see cref="CompleteWithOnlyCopies"/>).</summary>
    public bool HoldsOnlyCopies => _holdsOnlyCopies;

    /// <summary>
    /// For a handler whose task completes before it has settled <paramref name="delivery"/>, because the next one may run
    /// beside it: the delivery counts as held until <see cref="Release"/>. Called before the handler first awaits.
    /// </summary>
    public void Keep(RabbitMqDelivery delivery) => delivery.IsKept = true;

    /// <summary>The delivery has been settled, or left to the broker.</summary>
    public void Release(RabbitMqDelivery delivery)
    {
        lock (_unsettled)
            _unsettled.Remove(delivery);
    }

    /// <summary>
    /// Sets the delivery being handled aside: it stays unacknowledged, the consumer goes on with the others, and it is
    /// handled once more, behind those that have arrived meanwhile, when <paramref name="until"/> has ended. It is not
    /// if the consumer has ended before: then the broker hands it to somebody else. Returns <c>false</c>, and does
    /// nothing, when the broker has no copy of it to do that with.
    /// </summary>
    public bool TrySetAside(RabbitMqDelivery delivery, Task until)
    {
        lock (_unsettled)
        {
            if (_holdsOnlyCopies)
                return false;

            _setAside.Add(delivery);
        }

        delivery.IsKept = true;
        _ = TakeUpAgainAsync(delivery, until);
        return true;
    }

    private async Task TakeUpAgainAsync(RabbitMqDelivery delivery, Task until)
    {
        await until.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        lock (_unsettled)
        {
            if (_setAside.Remove(delivery))
                _queue.Writer.TryWrite(delivery);
        }
    }

    /// <summary>Takes away the deliveries still waiting for the one being handled: this process will not get to them.</summary>
    public List<RabbitMqDelivery> TakeWaiting()
    {
        var waiting = new List<RabbitMqDelivery>();
        while (_queue.Reader.TryRead(out var delivery))
            waiting.Add(delivery);
        return waiting;
    }

    /// <summary>
    /// The consumer is over and the broker has taken its deliveries back: its channel died, or it held
    /// one of them past the broker's <c>consumer_timeout</c>. Never throws: the client's event handlers
    /// call it, and the subscriber learns of the loss right after it.
    /// </summary>
    public void Revoke()
    {
        lock (_unsettled)
        {
            if (_holdsOnlyCopies)
                return;

            foreach (var delivery in _setAside)
                _unsettled.Remove(delivery);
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
        await foreach (var delivery in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            delivery.IsKept = false;
            lock (_unsettled)
                _unsettled.Add(delivery);

            try
            {
                await InvokeAsync(delivery).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Settling and logging a failed delivery is the handler's own job. Whatever still
                // escapes it must not end the pump: every delivery behind this one would stay
                // unacknowledged, unhandled, for as long as the channel lives.
            }

            if (!delivery.IsKept)
                Release(delivery);
        }
    }

    private Task InvokeAsync(RabbitMqDelivery delivery)
    {
        if (delivery.Context is null)
            return _handler(delivery);

        Task? running = null;
        ExecutionContext.Run(delivery.Context, _ => running = _handler(delivery), null);
        return running!;
    }
}
