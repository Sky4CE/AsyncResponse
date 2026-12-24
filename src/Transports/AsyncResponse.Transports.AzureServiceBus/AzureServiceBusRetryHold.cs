using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports.AzureServiceBus;

/// <summary>
/// Keeps the messages of failed handlers locked until their
/// <see cref="AzureServiceBusSubscriberOptions.RedeliveryDelay"/> is over, and abandons them then.
/// Service Bus has no delayed abandon: an abandoned message is available again at once, and without a
/// pause a dependency that is down for a second takes it through all its attempts within milliseconds.
/// Should the process die meanwhile, the lock lapses, which hands the message back and counts one
/// delivery as well.
/// <para>
/// One per receiver: an abandon goes through the receiver that took the message, so all of them are sent
/// before that receiver closes (<see cref="AbandonAllAsync"/>).
/// </para>
/// </summary>
internal sealed class AzureServiceBusRetryHold(
    TimeSpan redeliveryDelay,
    int prefetchCount,
    TimeProvider clock,
    ILogger logger,
    string queue,
    Func<int> waitingFlows)
{
    /// <summary>
    /// Once this many messages wait, nothing more is received: each holds a lock at the broker and its
    /// body in memory, and an outage fails a whole backlog as fast as it is received. Kept small on
    /// purpose. What is not received keeps its attempts, so a longer outage dead-letters fewer jobs.
    /// </summary>
    internal const int Capacity = 250;

    /// <summary>What is kept of the lock for the abandon itself, and for a host clock slightly behind the broker's.</summary>
    private static readonly TimeSpan LockReserve = TimeSpan.FromSeconds(1);

    private readonly object _gate = new();
    private readonly int _mostWaiting = MostWaiting(prefetchCount);

    /// <summary>Ends every wait at once. Never disposed: an abandon given up at the stop may still hold its token.</summary>
    private readonly CancellationTokenSource _ended = new();

    /// <summary>Set once the stop no longer waits for the abandons; its one Warning speaks for all of them.</summary>
    private volatile bool _givenUp;

    private int _held;
    private bool _fullReported;
    private TaskCompletionSource? _room;
    private TaskCompletionSource? _empty;

    /// <summary>
    /// The most messages that may wait next to a prefetch window, those of waiting durable flows included: a
    /// third of it, rounded up, and none with a window of one. A waiting message keeps its place in the
    /// window, and the client library tells Service Bus of free places only once two thirds of the window
    /// have been settled. With more messages waiting that never comes about, and nothing at all is received
    /// until a delay is over or a flow goes on.
    /// </summary>
    internal static int MostWaiting(int prefetchCount)
        => prefetchCount switch
        {
            0 => int.MaxValue,
            1 => 0,
            _ => (int)((prefetchCount + 2L) / 3)
        };

    /// <summary>
    /// Takes a failed message over. <c>false</c> when it is not to wait (no <c>RedeliveryDelay</c>, a
    /// lock about to end, or too many waiting for the prefetch window): the caller abandons it now.
    /// </summary>
    public bool TryHold(AzureServiceBusTransportDelivery delivery)
    {
        // A lock that has ended by this host's clock says nothing: either that clock runs ahead of
        // Service Bus's, or the lock is gone and no abandon matters any more.
        var wait = redeliveryDelay;
        if (delivery.LockLeft(clock) is { } left && left > TimeSpan.Zero && left - LockReserve < wait)
            wait = left - LockReserve;
        if (wait <= TimeSpan.Zero)
            return false;

        lock (_gate)
        {
            // Without a window, which is the default, there is nothing to add up.
            if (_mostWaiting != int.MaxValue && _held + waitingFlows() >= _mostWaiting)
                return false;

            _held++;
        }

        _ = AbandonAfterAsync(wait, delivery.LogId, delivery.AbandonAsync);
        return true;
    }

    /// <summary>Completes once another message may wait. The receive loop asks before every receive.</summary>
    public async ValueTask WaitForRoomAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            Task room;
            int held;
            bool report;
            lock (_gate)
            {
                held = _held;
                if (held < Capacity)
                    return;

                room = (_room ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                report = !_fullReported;
                _fullReported = true;
            }

            if (report)
            {
                SafeLog.Try(
                    (logger, held, queue, redeliveryDelay),
                    static state => state.logger.LogWarning(
                        "{Count} failed Azure Service Bus messages on {Queue} are waiting for their retry (RedeliveryDelay {RedeliveryDelay}); the subscriber receives nothing until one of them is due. The handler failures logged before this say why.",
                        state.held,
                        state.queue,
                        state.redeliveryDelay));
            }

            await room.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Abandons everything that still waits, now, and waits for those abandons for at most
    /// <paramref name="budget"/>. Called once, when the receiver is about to close and nothing more is
    /// received from it.
    /// </summary>
    public async Task AbandonAllAsync(TimeSpan budget)
    {
        TaskCompletionSource empty;
        lock (_gate)
        {
            if (_held == 0)
                return;

            _empty = empty = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        try
        {
            await Task.WhenAll(_ended.CancelAsync(), empty.Task).WaitAsync(budget, clock).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _givenUp = true;
            int left;
            lock (_gate)
                left = _held;
            SafeLog.Try(
                (logger, left, queue, budget),
                static state => state.logger.LogWarning(
                    "{Count} failed Azure Service Bus message(s) on {Queue} could not be abandoned within the shutdown budget ({ShutdownTimeout}); they are redelivered when their locks lapse.",
                    state.left,
                    state.queue,
                    state.budget));
        }
    }

    private async Task AbandonAfterAsync(TimeSpan wait, string messageId, Func<ValueTask> abandonAsync)
    {
        try
        {
            await Task.Delay(wait, clock, _ended.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await abandonAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (logger, Level: _givenUp ? LogLevel.Debug : LogLevel.Warning, ex, messageId),
                static state => state.logger.Log(
                    state.Level,
                    state.ex,
                    "Failed to abandon Azure Service Bus message {MessageId} after a failed handler; the lock will lapse and the message will be redelivered.",
                    state.messageId));
        }
        finally
        {
            Release();
        }
    }

    private void Release()
    {
        TaskCompletionSource? room;
        TaskCompletionSource? empty = null;
        lock (_gate)
        {
            _held--;
            (room, _room) = (_room, null);
            if (_held == 0)
            {
                empty = _empty;
                _fullReported = false;
            }
        }

        room?.TrySetResult();
        empty?.TrySetResult();
    }
}
