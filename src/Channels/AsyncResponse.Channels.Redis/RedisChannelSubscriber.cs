using StackExchange.Redis;

namespace AsyncResponse.Channels.Redis;

/// <summary>
/// A live pub/sub subscription. Disposing it unsubscribes, and a message that Redis hands over at that moment is
/// dropped, although its publisher was told that somebody received it. That is right for a wait that is over;
/// one that somebody else goes on with ends with <see cref="LeaveAsync"/>.
/// </summary>
internal interface IRedisChannelSubscription : IAsyncDisposable
{
    /// <summary>
    /// Whether somebody has ended the subscription on the client that the application shares with the library:
    /// with <c>UnsubscribeAll</c>, or with <c>Unsubscribe</c> for the channel. The client never subscribes to it
    /// again, whereas it restores by itself what a lost connection has interrupted. Carries a default so
    /// out-of-package fakes keep compiling.
    /// </summary>
    bool HasEnded => false;

    /// <summary>
    /// Unsubscribes without losing a message: whatever Redis counted this subscription for is received. Once it
    /// has completed, a publish finds nobody. The last messages may still be on their way to the handler then
    /// (<see cref="AllPassedOn"/>). Only for the last subscription this process has to the channel, and none may
    /// be made to it meanwhile: the client would take the new one for subscribed already. Carries a default so
    /// out-of-package fakes keep compiling.
    /// </summary>
    Task LeaveAsync() => DisposeAsync().AsTask();

    /// <summary>
    /// Completes when the subscription has ended and its handler has returned from every message received.
    /// Never faults. Carries a default so out-of-package fakes keep compiling.
    /// </summary>
    Task AllPassedOn => Task.CompletedTask;
}

/// <summary>
/// Async-capable subscribe seam over StackExchange.Redis pub/sub. The channel consumes this instead
/// of <see cref="ISubscriber.Subscribe(RedisChannel, Action{RedisChannel, RedisValue}, CommandFlags)"/>'s
/// synchronous callback — whose handlers the SDK runs on pool threads with no ordering — so
/// messages reach the channel one at a time, in order, off any Redis reader thread. Also the
/// unit-test seam: <see cref="ChannelMessageQueue"/> is sealed with no public constructor, so
/// tests fake this interface rather than the queue.
/// <para>
/// The handler must not wait for downstream capacity: the SDK queue behind this seam is
/// unbounded, so a handler parked on admission does not backpressure the publisher (Redis
/// pub/sub has none), it only lets that queue grow. The channel admits non-blockingly and faults
/// the wait as indeterminate when its bounded buffer is full.
/// </para>
/// </summary>
internal interface IRedisChannelSubscriber
{
    /// <summary>
    /// Subscribes to <paramref name="channel"/>, invoking <paramref name="onMessage"/> for each
    /// message sequentially (a message's task is awaited before the next is delivered).
    /// </summary>
    Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage);

    /// <summary>
    /// Removes EVERY local registration for <paramref name="channel"/> and unsubscribes on the server —
    /// including the queue a failed <see cref="SubscribeAsync"/> leaves behind: StackExchange.Redis
    /// registers the queue before it sends SUBSCRIBE and does not undo that when the command fails.
    /// Nobody is handed that queue, so unless it is removed here it stays registered unread, and is
    /// re-subscribed on every reconnect until process exit. Only for a channel no live waiter in this
    /// process holds any more. The local removal has run by the time this returns; the task covers the
    /// server round trip. Carries a remove-nothing default so out-of-package fakes keep compiling.
    /// </summary>
    Task UnsubscribeAllAsync(RedisChannel channel) => Task.CompletedTask;
}

/// <summary>
/// Production <see cref="IRedisChannelSubscriber"/> over <see cref="ISubscriber"/>: a
/// <see cref="ChannelMessageQueue"/> per subscription and a loop that awaits the handler for each message,
/// which preserves per-channel ordering off the reader thread. The loop is our own and not the queue's
/// <c>OnMessage</c>, because nobody can tell when that one has passed on its last message. The queue
/// itself is unbounded (an SDK detail), which is why the channel's handler never waits in it.
/// </summary>
internal sealed class RedisChannelMessageQueueSubscriber(ISubscriber _subscriber) : IRedisChannelSubscriber
{
    /// <summary>Runs the SubscribeAsync operation.</summary>
    public async Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
    {
        // Deliberately without CommandFlags.DemandMaster. With a primary and replicas,
        // StackExchange.Redis moves a subscription to a connected replica when the primary's
        // pub/sub connection is gone for longer than a reconnect takes. That keeps the waiter
        // reachable through a failover, on a node that may be the one promoted; bound to a primary
        // it would hear nothing until the client learned of the new one, which outside a cluster
        // can take a whole ConfigCheckSeconds (60 s by default). If the old primary comes back
        // instead, the subscription stays on the replica, and the publisher's second attempt
        // reaches it there.
        var queue = await _subscriber.SubscribeAsync(channel).ConfigureAwait(false);
        return new Subscription(_subscriber, channel, queue, Task.Run(() => PassOnAsync(queue, onMessage)));
    }

    /// <summary>The handler-less unsubscribe: drops every handler and queue registered for the channel.</summary>
    public Task UnsubscribeAllAsync(RedisChannel channel) => _subscriber.UnsubscribeAsync(channel);

    private static async Task PassOnAsync(ChannelMessageQueue queue, Func<RedisChannel, RedisValue, Task> onMessage)
    {
        await foreach (var message in queue.ConfigureAwait(false))
        {
            try
            {
                await onMessage(message.Channel, message.Message).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The handler reports its own failures. The messages behind this one must still get through.
            }
        }
    }

    private sealed class Subscription(
        ISubscriber _subscriber,
        RedisChannel _channel,
        ChannelMessageQueue _queue,
        Task _allPassedOn) : IRedisChannelSubscription
    {
        /// <summary>The client completes the queue when the subscription is ended, never when a connection is lost.</summary>
        public bool HasEnded => _queue.Completion.IsCompleted;

        /// <inheritdoc/>
        public Task AllPassedOn => _allPassedOn;

        /// <summary>Releases resources held by this instance.</summary>
        public ValueTask DisposeAsync() => new(_queue.UnsubscribeAsync());

        /// <inheritdoc/>
        /// <remarks>
        /// StackExchange.Redis forgets the queue first and sends UNSUBSCRIBE then, so it drops what Redis hands
        /// over until the command gets there. Here the command goes out by itself, while the queue is still
        /// known. The client sends it, by its name, over the connection that the messages come on
        /// (<c>ServerEndPoint.GetBridge</c>), and everything on that connection keeps its order: with the reply,
        /// the queue holds every message that Redis has counted this client for.
        /// </remarks>
        public async Task LeaveAsync()
        {
            try
            {
                if (_subscriber.SubscribedEndpoint(_channel) is { } node)
                    await _subscriber.Multiplexer.GetServer(node).ExecuteAsync("UNSUBSCRIBE", _channel).ConfigureAwait(false);
            }
            finally
            {
                // Redis need not be waited for again. If it could not be told above, this is one more try.
                EndQueue();

                // The client still lists the channel: somebody else in this process listens to it through the same
                // connection, and Redis has just been told to stop. Their subscription has to be made again.
                if (_subscriber.SubscribedEndpoint(_channel) is { } shared)
                    _ = _subscriber.Multiplexer.GetServer(shared).ExecuteAsync("SUBSCRIBE", [_channel], CommandFlags.FireAndForget);
            }
        }

        /// <summary>
        /// Takes the queue from the client and completes it, without waiting for Redis. A client that has been
        /// disposed throws, but only after it has let go of the queue: the second call completes it.
        /// </summary>
        private void EndQueue()
        {
            try
            {
                _queue.Unsubscribe(CommandFlags.FireAndForget);
            }
            catch (Exception)
            {
                _queue.Unsubscribe(CommandFlags.FireAndForget);
            }
        }
    }
}
