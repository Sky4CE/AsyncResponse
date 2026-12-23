using StackExchange.Redis;

namespace AsyncResponse.Channels.Redis;

/// <summary>A live pub/sub subscription; disposing it unsubscribes.</summary>
internal interface IRedisChannelSubscription : IAsyncDisposable
{
    /// <summary>
    /// Whether somebody has ended the subscription on the client that the application shares with the library:
    /// with <c>UnsubscribeAll</c>, or with <c>Unsubscribe</c> for the channel. The client never subscribes to it
    /// again, whereas it restores by itself what a lost connection has interrupted. Carries a default so
    /// out-of-package fakes keep compiling.
    /// </summary>
    bool HasEnded => false;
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
    /// Removes EVERY local registration for <paramref name="channel"/> and unsubscribes on the
    /// server — including the queue a failed <see cref="SubscribeAsync"/> leaves behind:
    /// StackExchange.Redis registers the queue before it sends SUBSCRIBE and does not undo that
    /// when the command fails, so that queue was never handed back to remove, stayed registered
    /// unread, and was re-subscribed on every reconnect until process exit. Only for a channel no
    /// live waiter in this process holds any more. The local removal has run by the time this
    /// returns; the task covers the server round trip. Carries a remove-nothing default so
    /// out-of-package fakes keep compiling.
    /// </summary>
    Task UnsubscribeAllAsync(RedisChannel channel) => Task.CompletedTask;
}

/// <summary>
/// Production <see cref="IRedisChannelSubscriber"/> over <see cref="ISubscriber"/>: a
/// <see cref="ChannelMessageQueue"/> per subscription, whose <c>OnMessage(Func&lt;…, Task&gt;)</c>
/// loop awaits the handler — preserving per-channel ordering off the reader thread. The queue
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
        queue.OnMessage(message => onMessage(message.Channel, message.Message));
        return new Subscription(queue);
    }

    /// <summary>The handler-less unsubscribe: drops every handler and queue registered for the channel.</summary>
    public Task UnsubscribeAllAsync(RedisChannel channel) => _subscriber.UnsubscribeAsync(channel);

    private sealed class Subscription(ChannelMessageQueue _queue) : IRedisChannelSubscription
    {
        /// <summary>The client completes the queue when the subscription is ended, never when a connection is lost.</summary>
        public bool HasEnded => _queue.Completion.IsCompleted;

        /// <summary>Releases resources held by this instance.</summary>
        public ValueTask DisposeAsync() => new(_queue.UnsubscribeAsync());
    }
}
