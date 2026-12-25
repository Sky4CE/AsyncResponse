using Google.Cloud.PubSub.V1;
using System.Runtime.CompilerServices;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Keeps responses with the same correlation id in the order in which they were received. The client library starts all
/// messages of a pull at once. So they are lined up here before it sees them, and the handler of each waits for its
/// <see cref="Turn"/>.
/// <para>
/// By an ordering key the library runs messages one after the other itself. But nobody can let the next one go ahead there,
/// and a recovery callback that waits for the next response to its own id would wait in vain. That is left to messages with
/// an ordering key of their own, on a subscription with message ordering: Pub/Sub itself delivers by that key.
/// </para>
/// <para>
/// A message that comes once more while this process still works on it has no place in the line. It is not handled, and gets
/// the reply of its first delivery: to a callback that waits it would look like the next response.
/// </para>
/// <para>
/// The order holds for one process, and until a message fails: that one comes back later.
/// </para>
/// </summary>
/// <param name="correlationIdOf">Reads a message's correlation id.</param>
/// <param name="clock">Clocks the wait for a response that has not been started.</param>
internal sealed class ResponseOrder(Func<PubsubMessage, string?> correlationIdOf, TimeProvider clock)
{
    /// <summary>
    /// How long a response waits for an earlier one whose handler has not been started. The library starts them in their
    /// order, so that takes a moment. But it may have dropped the earlier one, and tells nobody: Pub/Sub has refused its
    /// receipt (exactly-once delivery), or its pull had been given up. Or that one lacks the place that this one has.
    /// </summary>
    private static readonly TimeSpan StartLimit = TimeSpan.FromSeconds(10);

    /// <summary>With so many ids it is time to look for those whose last response has been dropped.</summary>
    private const int FirstSweepAt = 1024;

    /// <summary>What a message was like on its arrival. Goes with the message, which the library may drop.</summary>
    private readonly ConditionalWeakTable<PubsubMessage, Arrival> _arrivals = new();

    private readonly object _gate = new();

    /// <summary>The last response of every correlation id that has one in this process.</summary>
    private readonly Dictionary<string, Turn> _last = new(StringComparer.Ordinal);

    /// <summary>The responses that are being worked on or wait for their turn, by the id of their message.</summary>
    private readonly Dictionary<string, Turn> _inHand = new(StringComparer.Ordinal);

    private int _sweepAt = FirstSweepAt;

    private sealed record Arrival(bool IsRead, string? CorrelationId, Turn? Turn);

    /// <summary>How much is kept: nothing, once every response has had its reply.</summary>
    internal int Count
    {
        get
        {
            lock (_gate)
                return _last.Count + _inHand.Count;
        }
    }

    private TimeProvider Clock => clock;

    /// <summary>Lines the messages of <paramref name="response"/> up behind the earlier ones. Never throws.</summary>
    public void Arrange(StreamingPullResponse response)
    {
        var goesByOrderingKey = response.SubscriptionProperties?.MessageOrderingEnabled ?? false;
        foreach (var received in response.ReceivedMessages)
        {
            if (received.Message is not { } message)
                continue;

            // One that cannot be read has no order; its handler runs into the same, where a failure is dealt with.
            string? correlationId = null;
            var isRead = false;
            try
            {
                correlationId = correlationIdOf(message);
                isRead = true;
            }
            catch (Exception)
            {
            }

            var hasNoOrder = string.IsNullOrEmpty(correlationId) || (goesByOrderingKey && message.OrderingKey.Length > 0);
            _arrivals.AddOrUpdate(message, new Arrival(isRead, correlationId, hasNoOrder ? null : LineUp(message.MessageId, correlationId!)));
        }
    }

    /// <summary>
    /// The library has started the handler of <paramref name="message"/>. Returns the turn that the handler has to wait for,
    /// and to end; <c>null</c> for a message that has no order.
    /// </summary>
    public Turn? Begin(PubsubMessage message)
    {
        if (!_arrivals.TryGetValue(message, out var arrival) || arrival.Turn is not { } turn)
            return null;

        turn.Begin();
        return turn;
    }

    /// <summary>The correlation id that was read on the arrival of <paramref name="message"/>, so that it is read only once.</summary>
    public bool TryGetCorrelationId(PubsubMessage message, out string? correlationId)
    {
        var isRead = _arrivals.TryGetValue(message, out var arrival) && arrival.IsRead;
        correlationId = isRead ? arrival!.CorrelationId : null;
        return isRead;
    }

    private Turn LineUp(string messageId, string correlationId)
    {
        lock (_gate)
        {
            if (_inHand.TryGetValue(messageId, out var first))
                return new Turn(this, messageId, correlationId, previous: null, first);

            if (_last.Count >= _sweepAt)
                Sweep();

            return _last[correlationId] = new Turn(this, messageId, correlationId, _last.GetValueOrDefault(correlationId), first: null);
        }
    }

    /// <summary>
    /// Forgets the ids whose last response has been dropped, which nothing else does. One that the library has merely no
    /// place for yet comes in again when it is started.
    /// </summary>
    private void Sweep()
    {
        foreach (var (correlationId, turn) in _last)
        {
            if (!turn.HasBegun && clock.GetElapsedTime(turn.ArrivedAt) >= StartLimit)
                _last.Remove(correlationId);
        }

        _sweepAt = Math.Max(FirstSweepAt, 2 * _last.Count);
    }

    /// <summary>The place of one response in the line of its correlation id.</summary>
    /// <param name="order">The order it belongs to.</param>
    /// <param name="messageId">The id of its message.</param>
    /// <param name="correlationId">Its correlation id.</param>
    /// <param name="previous">The response before it.</param>
    /// <param name="first">The first delivery of the same message, when this process still works on that.</param>
    internal sealed class Turn(ResponseOrder order, string messageId, string correlationId, Turn? previous, Turn? first)
    {
        // All that changes does so under the lock of the order.
        private Turn? _previous = previous; // null once this one's turn has come
        private bool _letsNextRun;
        private SubscriberClient.Reply? _reply;
        private TaskCompletionSource? _news; // about this one, for those that wait for it

        internal long ArrivedAt { get; } = order.Clock.GetTimestamp();

        internal bool HasBegun { get; private set; }

        /// <summary>Whether there is nothing to wait for.</summary>
        public bool HasCome
        {
            get
            {
                lock (order._gate)
                    return FindObstacle(StartLimit) is null;
            }
        }

        /// <summary>The reply of the first delivery, when this is the same message once more. Then there is nothing to be handled.</summary>
        public SubscriberClient.Reply? ReplyOfFirst
        {
            get
            {
                lock (order._gate)
                    return first?._reply;
            }
        }

        /// <summary>
        /// Waits until the response before this one has ended, or lets this one run. <c>false</c> when
        /// <paramref name="giveUp"/> has tripped first.
        /// </summary>
        public async Task<bool> WaitAsync(CancellationToken giveUp)
        {
            var clock = order.Clock;
            var since = clock.GetTimestamp();
            while (true)
            {
                var left = StartLimit - clock.GetElapsedTime(since);
                Task news;
                lock (order._gate)
                {
                    if (FindObstacle(left) is not { } obstacle)
                        return true;

                    if (obstacle.HasBegun)
                        left = Timeout.InfiniteTimeSpan;
                    news = (obstacle._news ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                }

                await news.WaitAsync(left, clock, giveUp).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (giveUp.IsCancellationRequested)
                    return false;
            }
        }

        /// <summary>
        /// The next response need not wait for this one any longer: its handler has ended, or waits for that very response.
        /// Only the first call counts.
        /// </summary>
        public void LetNextRun()
        {
            lock (order._gate)
            {
                if (_letsNextRun)
                    return;

                _letsNextRun = true;
                Tell();
                if (order._last.GetValueOrDefault(correlationId) != this)
                    return;

                // One that has given up waiting leaves the next one what it waited for itself.
                if (FindObstacle(StartLimit) is { } obstacle)
                    order._last[correlationId] = obstacle;
                else
                    order._last.Remove(correlationId);
            }
        }

        /// <summary>The delivery is over, with <paramref name="reply"/>.</summary>
        public void End(SubscriberClient.Reply reply)
        {
            LetNextRun();
            lock (order._gate)
            {
                _reply = reply;
                if (order._inHand.GetValueOrDefault(messageId) == this)
                    order._inHand.Remove(messageId);
                Tell();
            }
        }

        internal void Begin()
        {
            if (first is not null)
                return;

            lock (order._gate)
            {
                HasBegun = true;
                Tell();
                if (messageId.Length > 0)
                    order._inHand.TryAdd(messageId, this);
                order._last.TryAdd(correlationId, this); // it may have been forgotten while it had to wait for a place
            }
        }

        /// <summary>Whom this one waits for still. One that has not begun is waited for only while time is <paramref name="left"/>.</summary>
        private Turn? FindObstacle(TimeSpan left)
        {
            if (first is not null)
                return first._reply is null ? first : null;

            while (_previous is { } earlier && (earlier._letsNextRun || (!earlier.HasBegun && left <= TimeSpan.Zero)))
                _previous = earlier._previous;
            return _previous;
        }

        private void Tell()
        {
            _news?.TrySetResult();
            _news = null;
        }
    }
}
