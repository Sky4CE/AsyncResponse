using AsyncResponse.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace AsyncResponse.Channels.Redis;

/// <summary>
/// Redis-backed response channel:
/// <list type="bullet">
/// <item><description>Publishes responses to Redis pub/sub channels keyed by correlation id.</description></item>
/// <item><description>Subscribes waiters to those channels; each of them handles its messages one after the other.</description></item>
/// <item><description>Persists <see cref="RecoveryState"/> so responses arriving after the waiter
/// died (e.g. a redeploy) are routed through the lost-subscriber dispatcher, which asks the payload's
/// OnRecovery and invokes the resume or failure callback with the materialized payload
/// (or keeps the registration armed for a checkpoint).</description></item>
/// </list>
/// </summary>
internal sealed class RedisAsyncResponseChannel : IAsyncResponsePublisher, IRawAsyncResponsePublisher, IRecoverableAsyncResponseSubscriber, IActiveSubscriberProbe, IAsyncDisposable
{

    private readonly ISubscriber _subscriber;
    private readonly IRedisChannelSubscriber _channelSubscriber;
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly IRecoveryStateStore _recoveryStateStore;
    private readonly AsyncResponseContextPropagation _propagation;
    private readonly LostSubscriberCallbackDispatcher _lostSubscriberDispatcher;
    private readonly RedisKeySchema _keys;
    private readonly RedisAsyncResponseOptions _options;
    private readonly ILogger<RedisAsyncResponseChannel> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly RedisEndPointOutages _endPointOutages;
    private readonly byte[]? _channelPrefix;
    private readonly bool _sharesPubSubConnection;

    // Trips when the host begins to stop, long before this channel is disposed. Never, without a host.
    private readonly CancellationToken _hostStopping;

    // Of PUBSUB NUMSUB, which goes out with every publish.
    private readonly RedisRefusal _countRefusal;

    // One executor per wait (RedisSubscription.ExecutorKey).
    private readonly SerialExecutorRegistry _executors;

    /// <summary>Creates a Redis-backed async-response channel.</summary>
    public RedisAsyncResponseChannel(
        IServiceScopeFactory scopeFactory,
        IConnectionMultiplexer multiplexer,
        IRecoveryStateStore recoveryStateStore,
        IOptions<RedisAsyncResponseOptions> options,
        AsyncResponseContextPropagation propagation,
        ILogger<RedisAsyncResponseChannel> logger,
        IRedisChannelSubscriber? channelSubscriber = null,
        TimeProvider? timeProvider = null,
        IHostApplicationLifetime? hostLifetime = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _hostStopping = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
        _subscriber = multiplexer.GetSubscriber();
        _channelSubscriber = channelSubscriber ?? new RedisChannelMessageQueueSubscriber(_subscriber);
        _multiplexer = multiplexer;
        _recoveryStateStore = recoveryStateStore;
        _propagation = propagation;
        _options = options.Value;
        _options.Validate();
        _keys = new RedisKeySchema(_options.KeyPrefix);
        if (ConfigurationOf(multiplexer) is { } configuration)
        {
            _channelPrefix = configuration.ChannelPrefix;
            _sharesPubSubConnection = configuration.SharedSubscriptionConnection;
        }

        _countRefusal = new RedisRefusal(_timeProvider);
        _logger = logger;
        _owedDeletes = new OwedDeletes(logger, "Redis", _timeProvider);
        _lostSubscriberDispatcher = new LostSubscriberCallbackDispatcher(scopeFactory, propagation, logger, _timeProvider);
        _executors = new SerialExecutorRegistry(logger, timeProvider: _timeProvider);

        // The liveness probe's grace follows what this process sees of each endpoint's connection.
        // Hooked before the first look, so an endpoint that connects in between is still recorded
        // (StackExchange.Redis raises ConnectionRestored on every established connection, the first
        // included). Null-safe: a stand-in multiplexer (the JIT probe's no-op proxy) answers null
        // for the endpoint list and for each server.
        _endPointOutages = new RedisEndPointOutages(_timeProvider);
        multiplexer.ConnectionFailed += OnConnectionFailed;
        multiplexer.ConnectionRestored += OnConnectionRestored;
        foreach (var endPoint in multiplexer.GetEndPoints() ?? [])
        {
            if (endPoint is not null)
                _endPointOutages.Observe(endPoint, FindServer(endPoint), _timeProvider.GetTimestamp(), channelBegins: true);
        }
    }

    // Executor retirements scheduled off the cleanup path (see CleanupCoreAsync). TRACKED, as
    // DbChannelShared does: untracked, a retirement could still be inside its drain budget — a user
    // completion predicate mid-flight — when the host tears down the logger and Main returns, and the
    // pool thread running it would be killed with the predicate's side effects half-applied. Keyed by
    // the task itself and self-evicting.
    private readonly ConcurrentDictionary<Task, byte> _pendingRetirements = new();

    private void TrackRetirement(Task retirement)
    {
        _pendingRetirements[retirement] = 0;
        _ = retirement.ContinueWith(
            static (completed, state) => ((ConcurrentDictionary<Task, byte>)state!).TryRemove(completed, out _),
            _pendingRetirements,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    // Per channel name: what this process holds of its pub/sub subscription. Locked, because the last
    // holder's channel-wide unsubscribe must not interleave with a sibling's subscribe.
    private readonly Dictionary<string, PubSubHold> _pubSubHolds = new(StringComparer.Ordinal);

    /// <summary>A waiter, as far as its pub/sub subscription is concerned.</summary>
    private interface IPubSubHolder
    {
        /// <summary>Its subscription, or <c>null</c> until SubscribeAsync has returned one.</summary>
        IRedisChannelSubscription? Subscription { get; }
    }

    /// <summary>A channel that waiters of this process are subscribed to. Written under the lock on <see cref="_pubSubHolds"/>.</summary>
    private sealed class PubSubHold
    {
        /// <summary>The waiters, each from just before its SubscribeAsync to its cleanup.</summary>
        public List<IPubSubHolder> Holders { get; } = new(1);

        /// <summary>Whether a failed subscribe may have left an unread queue registered in the multiplexer.</summary>
        public bool Orphaned { get; set; }

        /// <summary>
        /// When a probe first found nobody subscribed, on the channel's clock. <c>null</c> again as soon as one
        /// sees a subscriber, a waiter gets a message, or the pub/sub connection is back.
        /// </summary>
        public long? MissingSince { get; set; }

        /// <summary>
        /// Whether the return of the connection has taken <see cref="MissingSince"/> back since something was last
        /// seen of a waiter. It does so only once: a client that is refused whenever it subscribes again would
        /// otherwise be waited for as long as its connection keeps breaking.
        /// </summary>
        public bool ReconnectCounted { get; set; }

        /// <summary>
        /// Set while the last waiter hands its wait over (<see cref="LeavePubSubAsync"/>), and completes when it has
        /// gone. Meanwhile Redis has forgotten the subscription and the client has not, so a waiter that comes now
        /// has to wait: the client would take it for subscribed, and it would never hear anything.
        /// </summary>
        public Task? Leaving { get; set; }
    }

    private PubSubHold AcquirePubSub(string channelName, IPubSubHolder holder, out Task? leaving)
    {
        lock (_pubSubHolds)
        {
            ref var hold = ref CollectionsMarshal.GetValueRefOrAddDefault(_pubSubHolds, channelName, out _);
            hold ??= new PubSubHold();
            hold.Holders.Add(holder);
            leaving = hold.Leaving;
            return hold;
        }
    }

    /// <summary>
    /// Whether the channel has a waiter in this process that is there and will be reachable again, although
    /// Redis reports nobody. Pub/sub has a connection of its own, which Redis closes alone when its output
    /// buffer is full; the zero came over the command connection, which noticed nothing. The client
    /// subscribes again by itself, and until then the waiter is not lost.
    /// <para>
    /// It is, once the application has ended the subscription on the client it shares with the library. And it
    /// is when it has been missing for <see cref="RestoredEndPointGrace"/> (<see cref="PubSubHold.MissingSince"/>):
    /// a client that is refused when it subscribes again (an ACL has changed) does not repeat it, and nothing
    /// tells. Otherwise its responses would be held up until the wait's own timeout, which can be days.
    /// </para>
    /// </summary>
    private bool OwnWaiterWillBeBack(string channelName)
    {
        lock (_pubSubHolds)
        {
            if (!_pubSubHolds.TryGetValue(channelName, out var hold)
                || hold.Holders.TrueForAll(static holder => holder.Subscription is { HasEnded: true }))
            {
                return false;
            }

            var now = _timeProvider.GetTimestamp();
            return _timeProvider.GetElapsedTime(hold.MissingSince ??= now, now) < RestoredEndPointGrace;
        }
    }

    /// <summary>Notes that the channel has a subscriber after all.</summary>
    private void SubscriberSeen(string channelName)
    {
        lock (_pubSubHolds)
        {
            if (_pubSubHolds.TryGetValue(channelName, out var hold))
            {
                hold.MissingSince = null;
                hold.ReconnectCounted = false;
            }
        }
    }

    /// <summary>
    /// The pub/sub connection is back, and the client has just asked for every subscription again. A waiter that
    /// was missing before has its whole grace if it is missing another time.
    /// </summary>
    private void PubSubRestored()
    {
        lock (_pubSubHolds)
        {
            foreach (var hold in _pubSubHolds.Values)
            {
                if (hold.MissingSince is null || hold.ReconnectCounted)
                    continue;

                hold.MissingSince = null;
                hold.ReconnectCounted = true;
            }
        }
    }

    /// <summary>
    /// Releases one waiter's hold on <paramref name="channelName"/>. A waiter whose SubscribeAsync
    /// failed has no subscription to hand back — StackExchange.Redis nevertheless left its queue
    /// registered — so the last holder out removes every local registration for the channel with
    /// the channel-wide unsubscribe, whose local part runs under the lock: a sibling that
    /// subscribes after it starts from a clean slate, and one that subscribed before it keeps the
    /// channel held, so the queue it is adding is never swept away. Until then an orphan is
    /// remembered for that last holder. Every other release ends the waiter's own subscription.
    /// <para>
    /// With <paramref name="handsOver"/> the wait goes on elsewhere, so the messages that Redis hands over until
    /// the end must not be lost. That matters to the last holder only: while others listen here, the publisher has
    /// reached them.
    /// </para>
    /// </summary>
    private Task ReleasePubSubAsync(RedisChannel channel, string channelName, IPubSubHolder holder, bool handsOver)
    {
        var own = holder.Subscription;
        TaskCompletionSource? left = null;
        lock (_pubSubHolds)
        {
            if (_pubSubHolds.TryGetValue(channelName, out var hold))
            {
                if (handsOver && own is not null && !hold.Orphaned && hold.Holders.Count == 1 && ReferenceEquals(hold.Holders[0], holder))
                {
                    left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    hold.Leaving = left.Task;
                }
                else if (hold.Holders.Remove(holder))
                {
                    hold.Orphaned |= own is null;
                    if (hold.Holders.Count == 0)
                    {
                        _pubSubHolds.Remove(channelName);
                        if (hold.Orphaned)
                            return _channelSubscriber.UnsubscribeAllAsync(channel);
                    }
                }
            }
        }

        if (left is not null)
            return LeavePubSubAsync(channelName, holder, own!, left);

        return own is null ? Task.CompletedTask : own.DisposeAsync().AsTask();
    }

    /// <summary>
    /// Ends the last subscription to the channel without losing a message. The hold stays until then: to a
    /// publish of this process that finds nobody, the waiter is still there.
    /// </summary>
    private async Task LeavePubSubAsync(string channelName, IPubSubHolder holder, IRedisChannelSubscription own, TaskCompletionSource left)
    {
        try
        {
            await own.LeaveAsync().ConfigureAwait(false);
        }
        finally
        {
            lock (_pubSubHolds)
            {
                if (_pubSubHolds.TryGetValue(channelName, out var hold))
                {
                    hold.Leaving = null;
                    hold.Holders.Remove(holder);
                    if (hold.Holders.Count == 0)
                        _pubSubHolds.Remove(channelName);
                }
            }

            left.SetResult();
        }
    }

    /// <summary>
    /// Joins every executor retirement still in flight, so container disposal at host shutdown
    /// means "every executor is retired" rather than "every retirement was started". The bodies
    /// swallow, so this cannot throw; the drain budgets inside RemoveAsync bound how long it takes.
    /// Also unhooks the channel's connection events from the (application-owned) multiplexer, and tries
    /// the deletes that are still owed once more.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _multiplexer.ConnectionFailed -= OnConnectionFailed;
        _multiplexer.ConnectionRestored -= OnConnectionRestored;

        await EndRepeatedDeletesAsync().ConfigureAwait(false);

        var retirements = _pendingRetirements.Keys.ToArray();
        if (retirements.Length > 0)
            await Task.WhenAll(retirements).ConfigureAwait(false);
    }

    // ---------------------------------------------------------------------------------------
    // Registrations that a wait has left behind

    private readonly OwedDeletes _owedDeletes;

    // The loop that repeats the deletes, while there are any, and whether the channel is disposed.
    private readonly object _repeatGate = new();
    private Task? _repeating;
    private bool _isDisposed;
    private readonly CancellationTokenSource _disposing = new();
    private readonly Throttle _failedDeletes = new(TimeSpan.FromMinutes(1));

    // Completes when the client reports a connection as restored, and is replaced then.
    private TaskCompletionSource _redisIsBack = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // How many the round under way has taken out of the list and not deleted yet.
    private int _beingRepeated;

    /// <summary>How many deletes of a round are on their way at the same time, each a command or two.</summary>
    private const int DeletesSideBySide = 32;

    /// <summary>What a dispose gives the last try: as long as the client by default waits for an answer.</summary>
    private static readonly TimeSpan LongestLastTry = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Deletes the registration of a wait that is over. Never throws: a delete that fails is repeated
    /// (<see cref="RepeatDeletesAsync"/>). That the wait is over only this process knows. To a publisher the
    /// registration looks like one whose waiter has died, and a late response would run its callback.
    /// </summary>
    private async Task DeleteRegistrationAsync(string correlationId, Guid registrationId, TimeSpan lastsFor)
    {
        try
        {
            await DeleteOnceAsync(correlationId, registrationId).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var isRepeated = DeleteLater(correlationId, registrationId, lastsFor);

            // Thousands of waits can end during one outage.
            var level = _failedDeletes.TryPass() ? LogLevel.Warning : LogLevel.Debug;
            SafeLog.Try(
                (_logger, ex, correlationId, isRepeated, level),
                static s => s._logger.Log(
                    s.level,
                    s.ex,
                    "Failed to delete recovery state for correlationId {CorrelationId}, whose wait is over. {WhatFollows} One such warning a minute, for all waits.",
                    s.correlationId,
                    s.isRepeated
                        ? "The delete is repeated until it gets through. Until then a late response still runs the wait's recovery callback."
                        : "This process is stopping, so the registration stays until it expires, and a late response still runs the wait's recovery callback."));
        }
    }

    /// <summary>Throws when the registration may still be there.</summary>
    private async Task DeleteOnceAsync(string correlationId, Guid registrationId)
    {
        if (_recoveryStateStore is RedisRecoveryStateStore store)
            await store.DeleteAsync(correlationId, registrationId).ConfigureAwait(false);
        else
            await _recoveryStateStore.TryDeleteAsync(correlationId, registrationId).ConfigureAwait(false);
    }

    /// <summary>
    /// Puts a registration on the list of those that are to be deleted once Redis is back. Returns <c>false</c> when
    /// nobody will do it any more, because the channel is disposed.
    /// </summary>
    private bool DeleteLater(string correlationId, Guid registrationId, TimeSpan lastsFor, bool mayNotExist = false)
    {
        // Added first: the loop ends only when it finds the list empty under the gate.
        _owedDeletes.Add(correlationId, registrationId, lastsFor, mayNotExist);
        lock (_repeatGate)
        {
            if (_isDisposed)
                return false;

            _repeating ??= StartToRepeatDeletes(Volatile.Read(ref _redisIsBack).Task);
            return true;
        }
    }

    /// <summary>The loop serves every wait whose delete fails, so it does not run in the context of the one that starts it.</summary>
    private Task StartToRepeatDeletes(Task isBack)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(() => RepeatDeletesAsync(isBack));

        using (ExecutionContext.SuppressFlow())
            return Task.Run(() => RepeatDeletesAsync(isBack));
    }

    /// <summary>
    /// Repeats the failed deletes: at once when the client reports a connection as restored, otherwise after a
    /// pause that grows. Ends when there are none left, and the next one that fails starts it again. A dispose
    /// ends it as well, after one last try.
    /// </summary>
    /// <param name="isBack">Completes with the next connection that is restored after the delete has failed.</param>
    private async Task RepeatDeletesAsync(Task isBack)
    {
        var deleted = 0;
        while (true)
        {
            TimeSpan pause;
            lock (_repeatGate)
            {
                if (_owedDeletes.UntilDue is not { } untilDue)
                {
                    _repeating = null;
                    break;
                }

                pause = untilDue;
            }

            await isBack.WaitAsync(pause, _timeProvider, _disposing.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            var isLast = _disposing.IsCancellationRequested;
            var round = isLast || isBack.IsCompleted ? _owedDeletes.TakeAll() : _owedDeletes.TakeDue();

            // A connection that is restored from here on is news for the next round.
            isBack = Volatile.Read(ref _redisIsBack).Task;
            if (round.Count > 0)
                deleted += await RepeatAsync(round).ConfigureAwait(false);
            if (isLast)
                return;
        }

        // None, when all of them have expired meanwhile.
        if (deleted > 0)
        {
            SafeLog.Try(
                (_logger, deleted),
                static s => s._logger.LogInformation("The recovery registrations of {Count} ended waits, which could not be deleted at first, are gone.", s.deleted));
        }
    }

    /// <summary>One round: tries the deletes and puts back what is still there. Returns how many got through.</summary>
    private async Task<int> RepeatAsync(IReadOnlyList<OwedDelete> round)
    {
        var failed = new List<OwedDelete>();
        var tried = 0;
        Volatile.Write(ref _beingRepeated, round.Count(static owed => !owed.MayNotExist));
        try
        {
            // When Redis is still away, or none of a batch gets through for another reason, the rest would do no better.
            for (var goesOn = true; goesOn && tried < round.Count;)
            {
                var deletes = new Task[Math.Min(DeletesSideBySide, round.Count - tried)];
                for (var i = 0; i < deletes.Length; i++)
                    deletes[i] = DeleteOnceAsync(round[tried + i].CorrelationId, round[tried + i].RegistrationId);

                await Task.WhenAll(deletes).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                var isAway = false;
                var failedBefore = failed.Count;
                foreach (var delete in deletes)
                {
                    var owed = round[tried++];
                    if (delete.IsCompletedSuccessfully)
                    {
                        if (!owed.MayNotExist)
                            Interlocked.Decrement(ref _beingRepeated);
                        continue;
                    }

                    failed.Add(owed);
                    isAway |= delete.Exception?.InnerException is { } failure && IsOutage(failure);
                }

                goesOn = !isAway && failed.Count - failedBefore < deletes.Length;
            }
        }
        finally
        {
            // Those that were not tried come first in the next round: one that fails for a reason of its own must
            // not keep them from their turn.
            _owedDeletes.PutBack([.. round.Skip(tried), .. failed]);
            Volatile.Write(ref _beingRepeated, 0);
        }

        return tried - failed.Count;
    }

    /// <summary>Lets the loop make its last try, and says how many registrations stay behind.</summary>
    private async Task EndRepeatedDeletesAsync()
    {
        Task? repeating;
        lock (_repeatGate)
        {
            _isDisposed = true;
            repeating = _repeating;
        }

        await _disposing.CancelAsync().ConfigureAwait(false);
        if (repeating is null)
            return;

        await repeating.WaitAsync(LongestLastTry, _timeProvider).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var left = _owedDeletes.CountOfStored + Volatile.Read(ref _beingRepeated);
        if (left > 0)
        {
            SafeLog.Try(
                (_logger, left),
                static s => s._logger.LogWarning(
                    "The recovery registrations of {Count} ended waits could not be deleted before this process stops. They stay until they expire, and a late response still runs their recovery callbacks.",
                    s.left));
        }
    }

    // ---------------------------------------------------------------------------------------
    // IAsyncResponseSubscriber / IRecoverableAsyncResponseSubscriber

    /// <inheritdoc/>
    public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(
        string correlationId,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(
            correlationId,
            resumeCallback: null,
            failureCallback: null,
            completionPredicate,
            timeout);

    /// <inheritdoc/>
    public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback = null,
        ReflectionCallDto? failureCallback = null,
        Func<T, ValueTask<bool>>? completionPredicate = null,
        TimeSpan? timeout = null) where T : IAsyncResponsePayload
        => CreateResponseWaiterCore(
            correlationId,
            resumeCallback,
            failureCallback,
            completionPredicate,
            timeout);

    private async Task<IAsyncResponseWaiter<T>> CreateResponseWaiterCore<T>(
        string correlationId,
        ReflectionCallDto? resumeCallback,
        ReflectionCallDto? failureCallback,
        Func<T, ValueTask<bool>>? completionPredicate,
        TimeSpan? timeout) where T : IAsyncResponsePayload
    {
        CorrelationIdGuard.ThrowIfUnusable(correlationId);

        // Recovery callbacks only make sense if the payload can say whether a late response should
        // resume or fail the flow. On this durable channel that decision is real (it survives a
        // redeploy), so require the override rather than letting the conservative default silently
        // route every recovered response to the failure callback. The in-memory channel, which
        // cannot recover across a process restart, is deliberately not subject to this check.
        if ((resumeCallback is not null || failureCallback is not null)
            && !AsyncResponsePayloadReflection.OverridesOnRecovery(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Payload type '{typeof(T)}' registers lost-subscriber recovery callbacks on the Redis channel " +
                $"but does not override {nameof(IAsyncResponsePayload)}.{nameof(IAsyncResponsePayload.OnRecovery)}(). " +
                "Override it to declare what each response does to the flow — RecoveryAction.Resume, " +
                "RecoveryAction.Fail, or RecoveryAction.KeepWaiting for non-terminal checkpoints; the durable " +
                "channel needs this to route a response that arrives after the waiter was lost.");
        }

        // default: first envelope completes the wait
        completionPredicate ??= _ => new ValueTask<bool>(true);

        // Default timeout aligned with the recovery-state expiry: an infinite wait is never
        // meaningful, because once the recovery state expires the correlation id has no recovery
        // anyway. Timing out routes the flow through its normal failure handling instead of
        // leaving it stuck forever.
        timeout ??= _options.DefaultTimeout ?? _options.RecoveryStateExpiry;
        // BEFORE any side effect: an unsupported resolved timeout (non-positive, or past the ~49.7-day
        // BCL timer ceiling) would otherwise surface only when the timer is armed, after the
        // subscription and the recovery state exist, and leak both. A zero would time out a fully
        // registered waiter at once.
        AsyncResponseChannelOptions.EnsureWaiterTimeoutSupported(timeout.Value);

        // Capture the subscribe-time ExecutionContext so app AsyncLocals (trace, principal, logging
        // scope) flow into the message handler, which runs on a foreign Redis subscriber thread.
        var capturedContext = ExecutionContext.Capture();
        var channel = _keys.Channel(correlationId);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.wait", correlationId: correlationId);
        activity?.SetTag("asyncresponse.channel", "redis");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));
        activity?.SetTag("asyncresponse.timeout_seconds", timeout.Value.TotalSeconds);

        SafeLog.Try(
            (_logger, correlationId, timeout: timeout.Value),
            static s =>
            {
                if (s._logger.IsEnabled(LogLevel.Debug))
                    s._logger.LogDebug("Waiting for response on correlationId {CorrelationId} with timeout {Timeout}.", s.correlationId, s.timeout);
            });

        var subscription = new RedisSubscription<T>(
            this,
            correlationId,
            channel,
            registrationId: Guid.NewGuid(),
            completionPredicate,
            capturedContext,
            activity);
        var channelName = subscription.ChannelName;

        // Single-use cancellation token implementing the timeout. The timer is armed only
        // after subscribe + recovery-state save succeeds, but the callback is registered before
        // subscribing so a very fast terminal message can still clean up safely.
        subscription.RegisterTimeoutCallback();

        try
        {
            // Before the server-side SUBSCRIBE completes: the subscriber attaches its message pump
            // inside SubscribeAsync, so deliveries can start before it returns. The
            // subscribe-failure path below retires the executor again.
            _executors.OnSubscriptionRegistered(subscription.ExecutorKey);
            subscription.ExecutorRegistered = true;
            // Held from BEFORE the subscribe: a failed SubscribeAsync still leaves its queue
            // registered in the multiplexer, and only the release in cleanup can remove it.
            subscription.PubSubHold = AcquirePubSub(channelName, subscription, out var leaving);
            if (leaving is not null)
                await leaving.ConfigureAwait(false);
            try
            {
                subscription.Subscription = await _channelSubscriber.SubscribeAsync(channel, subscription.HandleMessageAsync).ConfigureAwait(false);
            }
            catch (Exception ex) when (MarkOutageOfAWait(ex))
            {
                throw;
            }

            if (subscription.CleanupStarted)
            {
                // A message pumped inside SubscribeAsync completed the waiter and ran cleanup to
                // the end before this assignment existed — its unsubscribe saw a null
                // subscription and the latched cleanup never re-runs. Compensate here, or the
                // server-side subscription outlives the waiter: NUMSUB and publish keep counting
                // a live waiter, and lost-subscriber recovery is suppressed for this correlation
                // id until process exit. Best-effort: the waiter already holds its response, so a
                // teardown fault must not fail the create.
                try
                {
                    await subscription.UnsubscribeQuietlyAsync(subscription.Subscription).WaitAsync(_options.DisposalDrainTimeout).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    SafeLog.Try(
                        (_logger, ex, channelName),
                        static s => s._logger.LogError(s.ex, "Post-registration unsubscribe for channel {Channel} failed; the subscription may linger until process exit.", s.channelName));
                }
            }

            var recoveryState = new RecoveryState
            {
                RegistrationId = subscription.Id,
                ResumeCallback = resumeCallback,
                FailureCallback = failureCallback,
                CorrelationId = correlationId,
                PayloadTypeFullName = typeof(T).FullName,
                // The engine's clock, not the ambient one. The watchdog judges staleness as
                // "utcNow - RegisteredAtUtc" from whichever host scans, so a skewed host's
                // registrations either never age (skew ahead: a genuinely stuck flow stays invisible
                // and the health check stays green) or age instantly (skew behind: healthy waits page
                // the operator every scan). The DB channels stamp the SERVER clock for exactly this
                // reason; this at least puts the stamp and the watchdog's "now" on one substitutable
                // clock, and matches the ExpiresAtUtc the recovery store writes for the same
                // registration.
                RegisteredAtUtc = _timeProvider.GetUtcNow().UtcDateTime,
                Context = _propagation.Capture()
            };
            // A wait a pumped-in delivery already settled and cleaned up needs no registration:
            // writing one would only leave it to the compensating delete below.
            var lastsFor = RegistrationExpiry(timeout.Value);
            if (!subscription.CleanupStarted)
            {
                subscription.RegistrationIsIssued(lastsFor);
                try
                {
                    await _recoveryStateStore.SaveAsync(correlationId, recoveryState, lastsFor).ConfigureAwait(false);
                }
                catch (Exception ex) when (MarkOutageOfAWait(ex))
                {
                    throw;
                }

                // A terminal delivery may have started cleanup while this registration was still being
                // written: cleanup's delete, if it made one, ran before the save committed, so the save
                // just orphaned a callback-armed registration that would resurrect recovery for a wait
                // that already reached a terminal state. Compensate with a second delete
                // (mirrors the in-memory channel's post-save check).
                if (subscription.CleanupStarted)
                    await DeleteRegistrationAsync(correlationId, subscription.Id, lastsFor).ConfigureAwait(false);
            }

            SafeLog.Try(
                (_logger, channelName, correlationId),
                static s =>
                {
                    if (s._logger.IsEnabled(LogLevel.Debug))
                        s._logger.LogDebug("Subscribed to channel {Channel} for correlationId {CorrelationId}.", s.channelName, s.correlationId);
                });
        }
        catch (Exception ex) when (subscription.ResponseTask.IsCompletedSuccessfully || subscription.ResponseTask.IsFaulted)
        {
            // The wait already settled: a delivery completed the waiter while this registration
            // step was still in flight (cleanup marks cleanupStarted just after setting the task,
            // so the task is the race-free signal), and the step — the recovery-state save — then
            // failed. The response in hand outranks the builder's "throw so the trigger never
            // fires" contract: rethrowing would discard a delivered response, the exact loss this
            // library exists to prevent, and the success path for this same interleaving already
            // returns the completed waiter. Cleanup runs on the delivery path, so nothing is
            // leaked. The filter demands an actual settlement (result or fault): a canceled task
            // means NO response was delivered — e.g. a future channel-wide teardown canceling
            // in-flight registrations — and takes the rethrow path below. The log is guarded for
            // the same reason: a throwing logging provider must not turn the delivered response
            // into a create failure after all.
            subscription.DeleteLaterWhatMayBeSaved(ex);
            SafeLog.Try(
                (_logger, ex, correlationId),
                static s => s._logger.LogWarning(
                    s.ex,
                    "Registration step failed after a delivery settled correlationId {CorrelationId}; returning the completed waiter.",
                    s.correlationId));
        }
        catch (Exception ex)
        {
            // Clean up first, report second (in-memory parity): the log call is the part that can
            // throw. Logged first, a throwing logger would leave a zombie behind: the SUBSCRIBE and the
            // executor registration survive with no timer, so publish and NUMSUB keep counting a live
            // waiter, and the next response for the id is read as delivered.
            SafeLog.Try(() => AsyncResponseDiagnostics.SetError(activity, "subscribe_failure", ex.Message));
            subscription.DeleteLaterWhatMayBeSaved(ex);
            await subscription.DrainThenCleanupAsync().ConfigureAwait(false);

            // The drain waits for a delivery that was still inside the executor — mid Until
            // predicate — when the step failed, and that delivery may have settled the wait just
            // now: the filter above ran before it could. Rethrowing would discard a response the
            // publisher was told was delivered, so the first catch's rule applies here too. The
            // drain's own lapse faults the wait as indeterminate, which proves no delivery and
            // takes the rethrow.
            if (SettledByADelivery(subscription.ResponseTask))
            {
                SafeLog.Try(
                    (_logger, ex, correlationId),
                    static s => s._logger.LogWarning(
                        s.ex,
                        "Registration step failed while a delivery was settling correlationId {CorrelationId}; returning the completed waiter.",
                        s.correlationId));
                return new RedisAsyncResponseWaiter<T>(subscription.ResponseTask, () => subscription.DrainThenCleanupAsync(), () => subscription.DrainThenCleanupKeepingRecoveryAsync());
            }

            SafeLog.Try(
                (_logger, ex, channelName, correlationId, Level: ChannelOutage.LevelOfFailedWait(ex, _failedWaits)),
                static s => s._logger.Log(
                    s.Level,
                    s.ex,
                    "Failed to subscribe to channel {Channel} for correlationId {CorrelationId}. An outage is reported as an error once a minute, for all waits.",
                    s.channelName,
                    s.correlationId));

            // Rethrow instead of returning a pre-faulted waiter: the builder's contract is that
            // the trigger runs only once the subscription AND recovery state exist. A returned
            // waiter would still let the trigger fire the remote operation with no registration
            // left to receive (or recover) its response. Cleanup leaves nothing behind and cancels
            // the response task rather than faulting it, so no unobserved fault lingers.
            throw;
        }

        subscription.ArmTimeout(timeout.Value);

        return new RedisAsyncResponseWaiter<T>(subscription.ResponseTask, () => subscription.DrainThenCleanupAsync(), () => subscription.DrainThenCleanupKeepingRecoveryAsync());
    }

    private readonly Throttle _failedWaits = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// How long a waiter's registration is kept:
    /// <see cref="AsyncResponseChannelOptions.RecoveryStateExpiry"/>, or the wait's own timeout when
    /// that is longer. The registration is saved once and never refreshed, so with a timeout (explicit,
    /// or DefaultTimeout) past the expiry it would lapse while the waiter is still live: a response
    /// landing in the tail of the wait after the waiter's process died would find no registration, and
    /// be acknowledged and dropped. A Redis key's TTL can be anything, so the registration can always
    /// last for the whole wait.
    /// </summary>
    internal TimeSpan RegistrationExpiry(TimeSpan timeout)
        => timeout > _options.RecoveryStateExpiry ? timeout : _options.RecoveryStateExpiry;

    /// <summary>
    /// Whether a delivery settled the wait: a result, or a fault other than the indeterminate one a
    /// lapsed disposal drain applies (which proves nothing was delivered in time). A cancellation is
    /// cleanup's "nothing delivered".
    /// </summary>
    private static bool SettledByADelivery(Task task)
        => task.IsCompletedSuccessfully
            || (task.IsFaulted && task.Exception!.InnerException is not AsyncResponseIndeterminateDeliveryException);

    /// <summary>
    /// How much of a remote failure's message (UTF-16 code units, before escaping) the wait's
    /// activity status quotes.
    /// </summary>
    private const int RemoteFailureStatusLength = 256;

    /// <summary>
    /// Per-waiter subscription state and lifecycle. A concrete class rather than closures over the
    /// creating method: the message handler and timeout callback live for the whole wait — days
    /// for a durable-flow await — and must retain only these fields, not a display class holding
    /// every local of the registration scope. The channel-name string is rendered once here,
    /// instead of re-rendering the <see cref="RedisChannel"/> per message.
    /// </summary>
    private sealed class RedisSubscription<T> : IPubSubHolder where T : IAsyncResponsePayload
    {
        private readonly RedisAsyncResponseChannel _owner;
        private readonly string _correlationId;
        private readonly RedisChannel _channel;
        private readonly Func<T, ValueTask<bool>> _completionPredicate;
        private readonly ExecutionContext? _capturedContext;
        private readonly Activity? _activity;
        private readonly TaskCompletionSource<T> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Single-use cancellation token implementing the waiter timeout. Clock-injected
        // (DbChannelShared parity): CancelAfter on a default CTS is bound to the system clock,
        // so a virtual clock could never fire a production-sized waiter timeout on this channel.
        private readonly CancellationTokenSource _cancellationTokenSource;
        private CancellationTokenRegistration _timeoutRegistration;

        // Ensures unsubscribe, recovery-state delete, timeout disposal, and executor cleanup
        // happen once no matter whether completion, timeout, or waiter disposal got there first.
        private int _cleanupStarted;

        // Set by the overload fault: every message still queued behind it is skipped unprocessed.
        private int _overloaded;

        // Set by a dispose that leaves the recovery registration behind; never taken back.
        private int _recoveryKept;

        // How long the registration lasts (ticks). Zero until its save is issued: before that there is nothing to
        // delete.
        private long _registrationLastsFor;

        // Set when the delete of the registration has been left to the channel's loop.
        private int _deleteIsOwed;
        private readonly object _cleanupGate = new();
        private Task? _cleanupTask;
        private Task? _pubSubRelease;

        public RedisSubscription(
            RedisAsyncResponseChannel owner,
            string correlationId,
            RedisChannel channel,
            Guid registrationId,
            Func<T, ValueTask<bool>> completionPredicate,
            ExecutionContext? capturedContext,
            Activity? activity)
        {
            _owner = owner;
            _cancellationTokenSource = new CancellationTokenSource(Timeout.InfiniteTimeSpan, owner._timeProvider);
            _correlationId = correlationId;
            _channel = channel;
            ChannelName = channel.ToString()!;
            ExecutorKey = $"{ChannelName}#{registrationId:N}";
            Id = registrationId;
            _completionPredicate = completionPredicate;
            _capturedContext = capturedContext;
            _activity = activity;
        }

        /// <summary>Per-waiter registration id used for recovery-state cleanup.</summary>
        public Guid Id { get; }
        public string ChannelName { get; }

        /// <summary>
        /// What the wait's serial executor goes by in the registry. Every wait has one of its own, also beside others
        /// on the same correlation id. The client gives each its own copy of a message, so with a shared one they
        /// would fill up one buffer together, and wait for each other's predicates and clean-ups.
        /// </summary>
        public string ExecutorKey { get; }
        public Task<T> ResponseTask => _tcs.Task;
        public bool CleanupStarted => Volatile.Read(ref _cleanupStarted) != 0;
        public IRedisChannelSubscription? Subscription { get; set; }
        public bool ExecutorRegistered { get; set; }

        /// <summary>The hold on the channel's pub/sub subscription that this waiter has a part in (see <see cref="ReleasePubSubAsync"/>).</summary>
        public PubSubHold? PubSubHold { get; set; }

        /// <summary>Notes that the save of the registration goes out now. Until then a cleanup has nothing to delete.</summary>
        public void RegistrationIsIssued(TimeSpan lastsFor) => Interlocked.Exchange(ref _registrationLastsFor, lastsFor.Ticks);

        /// <summary>
        /// For a creation that <paramref name="failure"/> has ended. A save that Redis did not answer may have been made
        /// all the same, so the registration has to go. That is left to the channel's loop: sent right behind the
        /// save, the delete would keep the caller waiting for the client's timeout once more.
        /// </summary>
        public void DeleteLaterWhatMayBeSaved(Exception failure)
        {
            var lastsFor = Interlocked.Read(ref _registrationLastsFor);
            if (lastsFor == 0 || !IsOutage(failure))
                return;

            Volatile.Write(ref _deleteIsOwed, 1);
            _owner.DeleteLater(_correlationId, Id, TimeSpan.FromTicks(lastsFor), mayNotExist: true);
        }

        /// <summary>
        /// Registers the timeout callback on the (not yet armed) token; the creator registers it
        /// before subscribing so a very fast terminal message can still clean up safely.
        /// </summary>
        public void RegisterTimeoutCallback()
            => _timeoutRegistration = _cancellationTokenSource.Token.Register(
                static state => ((RedisSubscription<T>)state!).OnTimeout(), this);

        /// <summary>Arms the timeout once registration has succeeded; a no-op after cleanup started.</summary>
        public void ArmTimeout(TimeSpan timeout)
        {
            try
            {
                if (Volatile.Read(ref _cleanupStarted) == 0)
                    _cancellationTokenSource.CancelAfter(timeout);
            }
            catch (ObjectDisposedException)
            {
                // A response completed and cleaned up between the check and CancelAfter.
            }
        }

        private void OnTimeout()
            => _ = Task.Run(HandleTimeoutAsync);

        /// <summary>
        /// The timeout body, run fire-and-forget by <see cref="OnTimeout"/>: nothing awaits it, so it
        /// must never fault.
        /// </summary>
        private async Task HandleTimeoutAsync()
        {
            try
            {
                // Logged/tagged through SafeLog, and only once the drain confirms the timeout
                // actually won: an in-flight delivery mid Until-predicate on a terminal message
                // can still win the race inside the drain below, in which case TrySetException
                // is a no-op and reporting "timeout" here would be a false diagnostic for a wait
                // that in fact carries a delivered result (mirrors OnOverloadedAsync and the
                // drain-lapse branch of DrainThenCleanupAsync, which log only when their fault
                // wins). A throwing logger or metrics listener must still not skip
                // DrainThenCleanupAsync below — the in-memory channel settles first for the same
                // reason, and a throw here would otherwise leave ResponseTask pending with the
                // SUBSCRIBE, executor and recovery registration leaked until disposal.
                await DrainThenCleanupAsync(
                    new TimeoutException($"Timed out waiting for response for correlationId {_correlationId}."),
                    onTerminalSettled: () =>
                    {
                        SafeLog.Try(() => _owner._logger.LogWarning("Timed out waiting for response for correlationId {CorrelationId}.", _correlationId));
                        SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "timeout", $"Timed out waiting for response for correlationId {_correlationId}."));
                        SafeLog.Try(() => AsyncResponseDiagnostics.RecordWaiterTimeout("redis"));
                    })
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Fire-and-forget: nothing awaits this task, so an escaped fault would vanish.
                SafeLog.Try(
                    (_owner._logger, ex, _correlationId),
                    static s => s._logger.LogError(s.ex, "Error handling waiter timeout for correlationId {CorrelationId}.", s._correlationId));
            }
        }

        /// <summary>
        /// Receives pub/sub messages from the async subscription and admits them to the wait's
        /// serial executor WITHOUT waiting for capacity. Redis pub/sub is fire-and-forget: the
        /// publisher is never backpressured, and the SDK's <c>ChannelMessageQueue</c> behind this
        /// callback is unbounded. Waiting for executor admission here would not slow anything down,
        /// only move the backlog from the bounded executor into that unbounded SDK queue, where a
        /// progress-message burst behind a slow <c>Until</c> predicate can grow process memory until
        /// failure. So the executor's capacity (<see cref="ChannelSerialExecutor.DefaultCapacity"/>
        /// messages per wait) is the whole buffer: a message that finds it full faults the
        /// wait as indeterminate (<see cref="OnOverloadedAsync"/>) instead of being buffered without
        /// bound — and is never silently dropped, since a terminal response may be among the queued
        /// ones.
        /// </summary>
        public Task HandleMessageAsync(RedisChannel messageChannel, RedisValue messageValue)
        {
            // The subscription works, whatever a probe has made of it. Rarely anything to take back, so the
            // lock is only taken then.
            if (PubSubHold is { MissingSince: not null } or { ReconnectCounted: true })
                _owner.SubscriberSeen(ChannelName);

            // The registry coordinates create/enqueue/retire under one lock, so the message is never
            // enqueued onto an executor that is concurrently being torn down (no lost messages).
            return _owner._executors.TryEnqueue(ExecutorKey, () => ProcessUnderCapturedContextAsync(messageValue)) switch
            {
                // Suppressed = the executor has been retired: the wait is gone and the message would
                // run against nobody (EnqueueAsync drops these the same way).
                SerialExecutorRegistry.TryEnqueueOutcome.Accepted or SerialExecutorRegistry.TryEnqueueOutcome.Suppressed
                    => Task.CompletedTask,
                _ => OnOverloadedAsync()
            };
        }

        /// <summary>
        /// The overload outcome: the wait's bounded buffer is full and the next response
        /// cannot be admitted. Faults the wait with the explicit indeterminate contract (a terminal
        /// response may be queued or may be the one refused) and tears the subscription down so the
        /// flood stops here. Deliberately <see cref="CleanupOnceAsync"/> rather than the drain: the
        /// executor is full, and parking on a drain marker would block the subscriber's message
        /// loop — exactly the unbounded buffering this refuses. A full executor that is merely
        /// mid-retirement means cleanup already settled the task, and the message is a straggler.
        /// </summary>
        private async Task OnOverloadedAsync()
        {
            var overload = new AsyncResponseIndeterminateDeliveryException(_correlationId, ChannelSerialExecutor.DefaultCapacity);
            Interlocked.Exchange(ref _overloaded, 1);
            if (!_tcs.TrySetException(overload))
            {
                if (_owner._logger.IsEnabled(LogLevel.Debug))
                    _owner._logger.LogDebug("Dropped a late message on channel {Channel}: the wait for correlationId {CorrelationId} is already settled and its executor retiring.", ChannelName, _correlationId);
                return;
            }

            // Logged/tagged through SafeLog: a throwing logger or metrics listener must not skip
            // CleanupOnceAsync below — that teardown is what stops the flood; a throw here would
            // otherwise leave the subscription, executor registration and recovery row until the
            // caller disposes, and that dispose would then park on the still-full executor for a
            // whole DisposalDrainTimeout.
            SafeLog.Try(() => _owner._logger.LogError(
                "Wait for correlationId {CorrelationId} is overloaded: {Buffered} responses are queued behind its serial processing and the next could not be admitted. Faulting it as indeterminate and unsubscribing; the queued responses are discarded with it.",
                _correlationId,
                ChannelSerialExecutor.DefaultCapacity));
            SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "overloaded", "The wait's bounded response buffer overflowed."));
            SafeLog.Try(() => AsyncResponseDiagnostics.RecordWaiterOverload("redis"));
            await CleanupOnceAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// Restores the waiter's subscribe-time ExecutionContext (app AsyncLocals: trace, principal,
        /// logging scope) plus the correlation id before processing — the Redis subscriber callback
        /// runs on a foreign thread-pool thread that never had them.
        /// </summary>
        private Task ProcessUnderCapturedContextAsync(RedisValue messageValue)
        {
            async Task ProcessAsync()
            {
                using var correlationScope = AsyncResponseContext.PushCorrelationId(_correlationId);
                await ProcessMessageAsync(messageValue).ConfigureAwait(false);
            }

            if (_capturedContext is null)
                return ProcessAsync();

            Task? task = null;
            ExecutionContext.Run(_capturedContext, _ => task = ProcessAsync(), null);
            return task!;
        }

        /// <summary>Deserializes and handles a single incoming envelope, completes the TCS when terminal.</summary>
        private async Task ProcessMessageAsync(RedisValue messageValue)
        {
            if (Volatile.Read(ref _overloaded) != 0)
            {
                // Queued behind the overload fault: the wait is settled as indeterminate and the
                // subscription torn down, so running the predicate would spend user code — up to a
                // full executor's worth of it — on an outcome that cannot change. Only the overload
                // skips: a message admitted ahead of an ordinary terminal settlement still runs, as
                // the retirement drain expects.
                if (_owner._logger.IsEnabled(LogLevel.Debug))
                    _owner._logger.LogDebug("Dropped a queued message on channel {Channel}: the wait for correlationId {CorrelationId} was faulted as overloaded.", ChannelName, _correlationId);
                return;
            }

            SafeLog.Try(
                this,
                static s =>
                {
                    if (s._owner._logger.IsEnabled(LogLevel.Debug))
                        s._owner._logger.LogDebug("Received message on channel {Channel}.", s.ChannelName);
                });

            bool finished = false;
            try
            {
                // The delivered value is UTF-8 bytes; deserializing them directly avoids the ToString()
                // detour, a payload-sized UTF-16 allocation plus a transcode both ways on every
                // message. Through JsonSafety, not the raw reader: a parse failure lands in the catch
                // below, which logs it AND hands it to the waiter, and the reader's own message quotes
                // the inbound body — property names and dictionary keys straight off the wire
                // (docs/security.md, "never logs a message body"). Only the size and position survive.
                var envelope = JsonSafety.SafeDeserialize((ReadOnlySpan<byte>)(byte[]?)messageValue, AsyncResponseEnvelopeJson.TypeInfo<T>());

                if (envelope == null)
                {
                    finished = true;
                    var deserializationError = new JsonException($"Failed to deserialize envelope for correlationId {_correlationId}.");
                    // Settle BEFORE logging: every log below is through SafeLog, but the settle itself
                    // must not depend on a logging provider that may throw.
                    var deserializeSettled = _tcs.TrySetException(deserializationError);
                    SafeLog.Try(() => _owner._logger.LogError("Failed to deserialize envelope for correlationId {CorrelationId}.", _correlationId));
                    SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "deserialize_failure", deserializationError.Message));
                    if (!deserializeSettled)
                        SafeLog.Try(() => _owner._logger.LogWarning(deserializationError, "TaskCompletionSource already completed for correlationId {CorrelationId}.", _correlationId));
                }
                else if (!AsyncResponseEnvelopeSchema.IsReadable(envelope.SchemaVersion))
                {
                    finished = true;
                    var schemaError = new InvalidOperationException(
                        $"Response envelope for correlationId {_correlationId} has schema version {envelope.SchemaVersion}, " +
                        $"which this build does not support (current: {AsyncResponseEnvelopeSchema.Current}).");
                    var schemaSettled = _tcs.TrySetException(schemaError);
                    SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "schema_mismatch", schemaError.Message));
                    if (!schemaSettled)
                        SafeLog.Try(() => _owner._logger.LogWarning(schemaError, "TaskCompletionSource already completed for correlationId {CorrelationId}.", _correlationId));
                }
                else if (!envelope.Success)
                {
                    finished = true;
                    var remoteFailure = OversizedResponse.ReadFailure(envelope);
                    if (!string.IsNullOrEmpty(envelope.ExceptionStackTrace))
                    {
                        // Cap on receive too: the publish-side cap only bounds traces we emit, not what
                        // a remote we do not control can push at us.
                        remoteFailure.Data["RemoteStackTrace"] = RemoteStackTrace.Cap(envelope.ExceptionStackTrace, _owner._options.MaxRemoteStackTraceLength);
                    }

                    var remoteSettled = _tcs.TrySetException(remoteFailure);

                    // The remote's message stays out of the log (DB-channel parity) and goes into the
                    // activity status only as a capped, escaped excerpt: whoever produced the envelope
                    // chose it, possibly megabytes of it, with CR/LF that forges log lines. The waiter
                    // still receives it whole, on the exception.
                    SafeLog.Try(() => _owner._logger.LogWarning("Received error response for correlationId {CorrelationId}.", _correlationId));
                    SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "remote_failure", DiagnosticText.EscapedExcerpt(remoteFailure.Message, RemoteFailureStatusLength)));
                    if (!remoteSettled)
                        SafeLog.Try(() => _owner._logger.LogWarning("TaskCompletionSource already completed for correlationId {CorrelationId}; the error response was dropped.", _correlationId));
                }
                else
                {
                    SafeLog.Try(
                        this,
                        static s =>
                        {
                            if (s._owner._logger.IsEnabled(LogLevel.Debug))
                                s._owner._logger.LogDebug("Received response for correlationId {CorrelationId}.", s._correlationId);
                        });

                    finished = await _completionPredicate(envelope.Payload!).ConfigureAwait(false);

                    if (finished && !_tcs.TrySetResult(envelope.Payload!))
                        SafeLog.Try(() => _owner._logger.LogWarning("TaskCompletionSource already completed for correlationId {CorrelationId}.", _correlationId));
                }
            }
            catch (Exception ex)
            {
                // Settle BEFORE logging: a throwing logger provider must not skip the settle (which
                // frees the waiter) or the `finished = true` that makes the finally block below run
                // cleanup.
                finished = true;
                var settled = _tcs.TrySetException(ex);
                SafeLog.Try(() => _owner._logger.LogError(ex, "Error processing message on channel {Channel} for correlationId {CorrelationId}.", ChannelName, _correlationId));
                SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, ex));
                if (!settled)
                    SafeLog.Try(() => _owner._logger.LogWarning(ex, "TaskCompletionSource already completed for correlationId {CorrelationId}.", _correlationId));
            }
            finally
            {
                // Unsubscription also happens on dispose, but doing it immediately after the
                // terminal message releases resources sooner.
                if (finished)
                    await CleanupOnceAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Task-latched so EVERY caller completes only when the one real cleanup has finished —
        /// a fire-once flag alone would let a second caller (a disposing waiter racing the
        /// timeout) return before the task was settled.
        /// </summary>
        public ValueTask CleanupOnceAsync()
        {
            Task task;
            lock (_cleanupGate)
            {
                task = _cleanupTask ??= CleanupCoreAsync();
            }

            return task.IsCompletedSuccessfully ? ValueTask.CompletedTask : new ValueTask(task);
        }

        /// <summary>
        /// Dispose-path cleanup: DRAINS the wait's serial executor before settling. A delivery may
        /// be mid <c>Until</c>-predicate holding a terminal message whose publisher was told that
        /// somebody received it; the marker work item completes only after that in-flight item
        /// finished, so by the time cleanup cancels, the task is either settled by the delivery or
        /// genuinely undelivered — never a cancellation stealing a consumed response. Must NOT be
        /// called from dispatch code (which runs ON the executor): the dispatch-triggered cleanup uses
        /// <see cref="CleanupOnceAsync"/> directly, its task already settled.
        /// <para>
        /// The drain is bounded by <c>DisposalDrainTimeout</c> — one budget covering marker ADMISSION
        /// too (a full bounded queue behind a wedged item blocks the enqueue itself). A lapsed budget
        /// must not fall back to the cleanup's cancel: the wedged delivery holds a message that Redis
        /// does not have any more, and "canceled" would tell a re-attaching caller nothing was
        /// delivered. It faults the task with the explicit indeterminate contract instead, routing
        /// durable flows to a fresh idempotent restart. A tombstone-suppressed enqueue is the opposite
        /// case — the retired executor finished everything it ever admitted, so nothing is in flight
        /// and the plain cancel is truthful.
        /// </para>
        /// </summary>
        public async ValueTask DrainThenCleanupAsync(Exception? terminalIfUndelivered = null, Action? onTerminalSettled = null)
        {
            if (Volatile.Read(ref _cleanupStarted) == 0 && ExecutorRegistered)
            {
                var drainTimeout = _owner._options.DisposalDrainTimeout;
                var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                try
                {
                    using var budget = new CancellationTokenSource(drainTimeout);
                    var accepted = await _owner._executors.EnqueueAsync(ExecutorKey, () =>
                    {
                        drained.TrySetResult();
                        return Task.CompletedTask;
                    }, budget.Token).ConfigureAwait(false);
                    if (accepted)
                        await drained.Task.WaitAsync(budget.Token).ConfigureAwait(false);
                }
                catch (Exception drainEx)
                {
                    // Budget lapse — or an unforeseen drain failure: either way the marker never
                    // ran, so an in-flight delivery cannot be ruled out (only accepted=false
                    // proves the executor finished everything). Settlement unproven means the
                    // cleanup's cancel below would be a false "nothing was delivered" — fault
                    // with the explicit indeterminate contract instead. A TrySetResult from the
                    // late-finishing dispatch loses against this and is dropped; its cleanup
                    // call is a no-op behind the latch.
                    //
                    // Faulted BEFORE the logs, and logged/tagged only when the fault actually won
                    // (mirrors OnOverloadedAsync above): a delivery that already settled the wait
                    // through some other path makes this TrySetException a no-op, and reporting an
                    // "indeterminate" warning/tag for a wait that in fact carries a real result
                    // would be a false diagnostic — exactly the outcome the cleanup's plain cancel
                    // below already avoids for the truthful case.
                    if (_tcs.TrySetException(new AsyncResponseIndeterminateDeliveryException(_correlationId, drainTimeout)))
                    {
                        // Logged through SafeLog: a throwing logger must not skip CleanupOnceAsync
                        // below — a throw here would otherwise leave the subscription/registration
                        // until the caller's DisposeAsync/timeout.
                        SafeLog.Try(() => _owner._logger.LogWarning(
                            "Disposal drain for correlationId {CorrelationId} did not prove settlement within {DrainTimeout}; faulting the waiter as indeterminate.",
                            _correlationId, drainTimeout));
                        SafeLog.Try(() => AsyncResponseDiagnostics.SetError(_activity, "indeterminate_delivery", "Disposal drain did not prove settlement."));
                        if (drainEx is not OperationCanceledException)
                            SafeLog.Try(() => _owner._logger.LogDebug(drainEx, "Dispatch drain failed for channel {Channel}.", ChannelName));
                    }
                }
            }

            // Settle AFTER the drain, never before it. A delivery already inside the wait's
            // executor may hold the response — the publisher was told that somebody received it, so it
            // exists nowhere else. Faulted first, a timeout could beat that in-flight delivery and
            // report a consumed response as a timeout; here TrySet loses if the delivery won. (A lapsed
            // drain budget has already faulted the task as indeterminate above, and TrySet is a no-op
            // behind it.)
            if (terminalIfUndelivered is not null && _tcs.TrySetException(terminalIfUndelivered))
                onTerminalSettled?.Invoke();

            await CleanupOnceAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// <see cref="IRecoveryRetainingWaiter"/>: the dispose that leaves the recovery registration
        /// for a response still to come. An ordinary dispose that overlaps or follows it deletes
        /// nothing either.
        /// <para>
        /// A response is meant either for this wait or for the registration, and the publisher tells which: a
        /// response that somebody received is acknowledged and never comes again. So the subscription ends
        /// first, without losing a message (<see cref="IRedisChannelSubscription.LeaveAsync"/>): from then on
        /// publishers find nobody and turn to the registration. Then everything that did come is judged, and
        /// only then is the wait given up. An ordinary dispose keeps the opposite order (see
        /// <see cref="CleanupCoreAsync"/>).
        /// </para>
        /// </summary>
        public async ValueTask DrainThenCleanupKeepingRecoveryAsync()
        {
            Volatile.Write(ref _recoveryKept, 1);
            if (Volatile.Read(ref _cleanupStarted) == 0)
            {
                var started = Stopwatch.GetTimestamp();
                await ReleasePubSubOnceAsync(handsOver: true).ConfigureAwait(false);

                // The marker of the drain below must not overtake a message that is still on its way to the
                // executor. That takes no time, unless the release has been given up: then nothing is left to wait.
                var left = _owner._options.DisposalDrainTimeout - Stopwatch.GetElapsedTime(started);
                if (Subscription is { } subscription && left > TimeSpan.Zero)
                    await subscription.AllPassedOn.WaitAsync(left).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            await DrainThenCleanupAsync().ConfigureAwait(false);
        }

        private async Task CleanupCoreAsync()
        {
            Interlocked.Exchange(ref _cleanupStarted, 1);

            // A waiter disposed before any terminal signal must not leave ResponseTask pending
            // forever for callers that hold it directly — the timeout dies with this cleanup, so
            // nothing else could ever complete the task. Cancellation is a no-op after a normal
            // completion, timeout, or fault (and after a delivery drained by DrainThenCleanupAsync).
            _tcs.TrySetCanceled();

            try
            {
                // Delete the recovery state BEFORE unsubscribing. In the reverse order a publish
                // landing in the window sees "no subscriber, state present" and fires a spurious
                // recovery callback for a wait that already reached a terminal state. In this
                // order the window shows a subscriber that drops the message — a late or duplicate
                // terminal message is droppable; a resurrected recovery callback is not.
                //
                // Only where a save was issued: a wait that could not even subscribe has none, and to look
                // for it would keep the caller waiting for a Redis that is away. The creator makes up for a
                // save that goes out behind this look.
                //
                // A dispose that keeps recovery leaves the delete out, unless the wait was settled
                // after all: by a delivery, or by its own timeout. Judged after the cancel above,
                // which makes that final.
                var lastsFor = Interlocked.Read(ref _registrationLastsFor);
                if (lastsFor > 0
                    && Volatile.Read(ref _deleteIsOwed) == 0
                    && (Volatile.Read(ref _recoveryKept) == 0 || SettledByADelivery(_tcs.Task)))
                {
                    await _owner.DeleteRegistrationAsync(_correlationId, Id, TimeSpan.FromTicks(lastsFor)).ConfigureAwait(false);
                }

                await ReleasePubSubOnceAsync().ConfigureAwait(false);
            }
            finally
            {
                // Purely local teardown runs no matter which network call above failed — the
                // cleanup latch is already set, so anything skipped here would leak until process
                // exit.
                if (ExecutorRegistered)
                    _owner._executors.OnSubscriptionRetired(ExecutorKey);

                // Schedule the disposal on the thread pool; do not await directly to prevent
                // deadlocks with work currently running on the executor. Tracked so the channel's
                // DisposeAsync can join it at host shutdown.
                _owner.TrackRetirement(Task.Run(async () =>
                {
                    try
                    {
                        await _owner._executors.RemoveAsync(ExecutorKey).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        // SafeLog: DisposeAsync joins this task and relies on it never faulting.
                        SafeLog.Try(
                            (Logger: _owner._logger, Error: ex, Channel: ChannelName),
                            static state => state.Logger.LogError(state.Error, "Failed to retire the executor for channel {Channel}.", state.Channel));
                    }
                }));

                await _timeoutRegistration.DisposeAsync().ConfigureAwait(false);
                _cancellationTokenSource.Dispose();
                AsyncResponseDiagnostics.StopActivity(_activity);
            }
        }

        /// <summary>
        /// Ends the pub/sub subscription, once: the cleanup joins the release that a dispose keeping
        /// recovery already made.
        /// </summary>
        private Task ReleasePubSubOnceAsync(bool handsOver = false)
        {
            lock (_cleanupGate)
                return _pubSubRelease ??= ReleasePubSubBoundedAsync(handsOver);
        }

        private async Task ReleasePubSubBoundedAsync(bool handsOver)
        {
            try
            {
                // Bounded like the drain: the latched cleanup core is what a disposing waiter awaits
                // when terminal delivery started cleanup first, so an unbudgeted unsubscribe would let
                // a wedged client library hold DisposeAsync hostage past DisposalDrainTimeout. The
                // quiet wrapper logs its own failure, also one that comes AFTER this wait was
                // abandoned: nobody else would observe that one. Keyed on the hold, not on a
                // subscription in hand: a failed SubscribeAsync hands none back yet leaves its queue
                // registered, and the release is what removes it.
                if (PubSubHold is not null)
                    await ReleasePubSubQuietlyAsync(handsOver).WaitAsync(_owner._options.DisposalDrainTimeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                SafeLog.Try(() => _owner._logger.LogError(
                    "Unsubscribe for channel {Channel} did not finish within {DisposalDrainTimeout}; abandoning the wait (its outcome is logged when it completes).",
                    ChannelName, _owner._options.DisposalDrainTimeout));
            }
        }

        /// <summary>
        /// Releases this waiter's hold on the channel's pub/sub subscription (its own queue, or —
        /// for the last holder after a failed subscribe — every local registration for the
        /// channel; see <see cref="ReleasePubSubAsync"/>). Never faults, like
        /// <see cref="UnsubscribeQuietlyAsync"/>.
        /// </summary>
        private async Task ReleasePubSubQuietlyAsync(bool handsOver)
        {
            try
            {
                await _owner.ReleasePubSubAsync(_channel, ChannelName, this, handsOver).ConfigureAwait(false);
                SafeLog.Try(
                    (_owner._logger, ChannelName),
                    static s => s._logger.LogDebug("Released the pub/sub subscription for channel {Channel}.", s.ChannelName));
            }
            catch (Exception ex)
            {
                SafeLog.Try(
                    (_owner._logger, ex, ChannelName),
                    static s => s._logger.LogError(s.ex, "Error during unsubscribe-once for channel {Channel}.", s.ChannelName));
            }
        }

        /// <summary>
        /// Never faults: the unsubscribe outcome is logged HERE, so a teardown outliving the
        /// bounded wait above still records its failure instead of surfacing as an unobserved
        /// task exception.
        /// </summary>
        public async Task UnsubscribeQuietlyAsync(IRedisChannelSubscription liveSubscription)
        {
            try
            {
                await liveSubscription.DisposeAsync().ConfigureAwait(false);
                SafeLog.Try(() => _owner._logger.LogDebug("Unsubscribed from channel {Channel}.", ChannelName));
            }
            catch (Exception ex)
            {
                SafeLog.Try(() => _owner._logger.LogError(ex, "Error during unsubscribe-once for channel {Channel}.", ChannelName));
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // IAsyncResponsePublisher

    /// <inheritdoc/>
    public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
        => SetResponseCore(response, correlationId, cancellationToken);

    Task IRawAsyncResponsePublisher.SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken)
        => SetRawResponseJsonCore(responseJson, correlationId, cancellationToken);

    /// <summary>
    /// Sends the envelope, the ordinary way or straight to one node, and returns how many waiters it reached.
    /// <para>
    /// PUBLISH counts whoever gets the message, clients that listen by pattern included: a Redis GUI, a
    /// traffic bridge, somebody's <c>PSUBSCRIBE *</c>. Taken for a waiter, one of them would switch
    /// recovery off for every response whose waiter is gone. So the clients subscribed to the channel
    /// itself are counted too (PUBSUB NUMSUB). The question goes out just ahead of the message, on the
    /// same connection: it costs no round trip, and it has to be first, because a waiter that the
    /// message completes may have unsubscribed by the time the reply is here.
    /// </para>
    /// <para>
    /// If nobody was subscribed and somebody was reached all the same, the nodes say whether clients listen
    /// by pattern. If none do, the count has just missed a waiter that subscribed in between. If some may, the
    /// answer is 0, and the response goes the way of any other that reached nobody, with the same second look
    /// at the waiter.
    /// </para>
    /// <para>
    /// If the count did not get through, a waiter may have been reached or not. That is so above all when the
    /// connection is down: there is nobody to ask, but the client takes the PUBLISH and sends it once it is
    /// back. Unless nobody listens by pattern, this throws <see cref="RecoveryStateUnconfirmedException"/>, and
    /// the next delivery counts again. Where Redis refuses to count at all, PUBLISH has the last word.
    /// </para>
    /// </summary>
    private async Task<long> PublishAsync(string correlationId, RedisChannel channel, string json, IServer? straightTo = null)
    {
        var primary = straightTo is null ? PrimaryInsteadOfOwnReplica(channel) : null;
        var counted = CountWaitersAsync(channel, straightTo ?? primary);

        long reached;
        try
        {
            // Straight to a node, the channel goes in as a RedisChannel, so a configured ChannelPrefix is
            // applied as SUBSCRIBE and PUBLISH apply it.
            reached = straightTo is null
                ? await _subscriber.PublishAsync(channel, json, primary is null ? CommandFlags.None : CommandFlags.DemandMaster).ConfigureAwait(false)
                : (long?)await straightTo.ExecuteAsync("PUBLISH", channel, json).ConfigureAwait(false) ?? 0L;
        }
        catch (Exception ex) when (MarkOutage(ex))
        {
            throw;
        }

        if (reached == 0 || counted is null)
            return reached;

        var waiters = await counted.ConfigureAwait(false);
        if (waiters > 0 || (waiters is null && _countRefusal.Holds) || await NobodyListensByPatternAsync().ConfigureAwait(false))
            return reached;

        if (waiters is null)
        {
            throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                $"The waiters for correlationId '{correlationId}' could not be counted while the response was published: Redis was out of " +
                "reach, or did not answer PUBSUB NUMSUB. Somebody received the message, but it may only have been a client that listens by " +
                "pattern (PSUBSCRIBE). Recovery registrations were left intact; retry the publish."));
        }

        SafeLog.Try(
            (_logger, channel),
            static s =>
            {
                if (s._logger.IsEnabled(LogLevel.Debug))
                    s._logger.LogDebug("A message on channel {Channel} reached only clients that listen by pattern (PSUBSCRIBE); they do not count as waiters.", s.channel.ToString()!);
            });
        return 0L;
    }

    /// <summary>
    /// Asks the node that the PUBLISH goes to how many clients are subscribed to the channel by its name. The
    /// result is <c>null</c> when the question does not get through; the task is, when it is no use asking.
    /// </summary>
    private Task<long?>? CountWaitersAsync(RedisChannel channel, IServer? publishedOn)
    {
        if (_countRefusal.Holds)
            return null;

        try
        {
            var node = publishedOn ?? FindPublishNode(channel);
            return node is null ? null : ReadSubscriberCountAsync(node.EndPoint, node, channel);
        }
        catch (InvalidOperationException)
        {
            // What the client says when it has no connected server for the channel.
            return _noAnswer;
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static readonly Task<long?> _noAnswer = Task.FromResult<long?>(null);

    /// <summary>
    /// The node an ordinary PUBLISH goes to, by the client's own choice: the one this process is subscribed
    /// to the channel on, otherwise the owner of the channel's slot (outside a cluster, the primary).
    /// </summary>
    private IServer? FindPublishNode(RedisChannel channel)
        => _subscriber.SubscribedEndpoint(channel) is { } subscribedOn && FindServer(subscribedOn) is { } server
            ? server
            : _multiplexer.GetServer(RoutedBy(channel));

    /// <summary>
    /// The primary, where the client would publish on a replica: it publishes where this process is subscribed
    /// to the channel itself, and after a long interruption that can be a replica. Outside a cluster a replica
    /// hands a message to its own clients only. The waiters on the primary would miss it, while the publish counts
    /// as received; from the primary it reaches both. <c>null</c> as well while no primary is connected: then the
    /// replica's own clients are all that can be reached.
    /// </summary>
    private IServer? PrimaryInsteadOfOwnReplica(RedisChannel channel)
    {
        if (_subscriber.SubscribedEndpoint(channel) is not { } subscribedOn
            || FindServer(subscribedOn) is not { IsReplica: true, ServerType: not ServerType.Cluster })
        {
            return null;
        }

        try
        {
            return _multiplexer.GetServer(RoutedBy(channel), flags: CommandFlags.DemandMaster);
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>The channel's name as the key that the client computes its slot from.</summary>
    private RedisKey RoutedBy(RedisChannel channel)
    {
        RedisKey name = (byte[]?)channel;
        return _channelPrefix is null ? name : name.Prepend(_channelPrefix);
    }

    /// <summary>
    /// What the client is configured with. Two things matter here. The ChannelPrefix: the client puts it in front
    /// of every channel it sends, and computes the slot from the whole name. And whether pub/sub shares the
    /// connection of the commands.
    /// </summary>
    private static ConfigurationOptions? ConfigurationOf(IConnectionMultiplexer multiplexer)
    {
        try
        {
            return multiplexer.Configuration is { Length: > 0 } configuration
                ? ConfigurationOptions.Parse(configuration, ignoreUnknown: true)
                : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// Whether every connected node says that nobody listens by pattern there. All of them, because the PUBLISH
    /// need not have run where the waiters were counted: while the owner of a slot is out of reach, the client
    /// picks a node anew for each command. One that does not answer may have such clients.
    /// </summary>
    private async Task<bool> NobodyListensByPatternAsync()
    {
        var answers = new List<Task<bool>>();
        try
        {
            foreach (var endPoint in _multiplexer.GetEndPoints())
            {
                var node = _multiplexer.GetServer(endPoint);
                if (node.IsConnected)
                    answers.Add(NobodyListensByPatternAsync(node));
            }
        }
        catch (Exception)
        {
            return false;
        }

        return answers.Count > 0 && Array.TrueForAll(await Task.WhenAll(answers).ConfigureAwait(false), static nobody => nobody);
    }

    private async Task<bool> NobodyListensByPatternAsync(IServer node)
    {
        try
        {
            return await node.SubscriptionPatternCountAsync().ConfigureAwait(false) == 0;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (_logger, ex, node),
                static s => s._logger.LogDebug(s.ex, "Failed to read the number of pattern subscriptions from {EndPoint}.", s.node.EndPoint));
            return false;
        }
    }

    // Intentionally duplicated with SetRawResponseJsonCore: this publish method is a latency hot path,
    // and in benchmarks a shared helper or delegate lowers its throughput. Keep the typed Redis path
    // inline unless a benchmark run proves a refactor is free.
    private async Task SetResponseCore<T>(T response, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "redis");
        AsyncResponseDiagnostics.SetPayloadType(activity, typeof(T));

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the response"))
            return;

        var channel = _keys.Channel(correlationId);
        try
        {
            var envelope = new AsyncResponseEnvelope<T>
            {
                Success = true,
                Payload = response
            };
            var json = AsyncResponseEnvelopeJson.Serialize(envelope);
            var numSubscribers = await PublishAsync(correlationId, channel, json).ConfigureAwait(false);
            activity?.SetTag("asyncresponse.subscribers", numSubscribers);

            if (numSubscribers == 0)
            {
                // Nobody was listening (the waiter died, e.g. with a redeploy): hand the response
                // over to the lost-subscriber dispatcher, which asks the payload whether to resume
                // the flow or fail it, and invokes the matching callback.
                var recheck = new LivenessRecheck(this, correlationId, LongestDoubt, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response,
                        channel.ToString()!,
                        cancellationToken,
                        hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the publish and the recovery-state read, or
                    // sits on a replica the publish did not count — re-publish live instead of
                    // consuming its registration; only a second miss consumes it.
                    numSubscribers = await recheck.RepublishAsync(channel, json).ConfigureAwait(false);
                    activity?.SetTag("asyncresponse.subscribers", numSubscribers);
                    if (numSubscribers > 0)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostResponses(
                            _recoveryStateStore,
                            correlationId,
                            response,
                            channel.ToString()!,
                            cancellationToken,
                            hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps counting no subscribers while the probe
                        // keeps reporting a live one (its subscription not yet visible to the endpoint
                        // the publish went to). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts once
                        // the subscription is visible (or, once the waiter is gone, the probe counts
                        // nobody either and normal recovery takes over). Returning here instead would
                        // silently drop the payload.
                        SafeLog.Try(
                            (_logger, correlationId),
                            static s => s._logger.LogWarning(
                                "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                                s.correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"Redis delivery for correlationId '{correlationId}' found no subscribers twice while the liveness probe kept " +
                            "reporting one; the payload was not delivered and recovery registrations were left intact. Retry the publish " +
                            "once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
                AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
            }
            else
            {
                SafeLog.Try(
                    (_logger, correlationId, channel, numSubscribers),
                    static s =>
                    {
                        if (s._logger.IsEnabled(LogLevel.Debug))
                            s._logger.LogDebug("Published response for correlationId {CorrelationId} on channel {Channel}. PayloadType: {PayloadType}. Subscribers: {SubscriberCount}.", s.correlationId, s.channel.ToString()!, typeof(T), s.numSubscribers);
                    });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: the caller's own token fired while this awaited the
            // publish or a lost-subscriber probe. Rethrow without the Error log/failed-activity
            // that a real publish failure gets.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (_logger, ex: JsonSafety.ForLog(ex), correlationId, channel),
                static s => s._logger.LogError(s.ex, "Failed to publish response for correlationId {CorrelationId} on channel {Channel}.", s.correlationId, s.channel.ToString()!));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    // Intentionally duplicated with SetResponseCore: raw ingress uses pre-serialized payload JSON
    // and a different lost-subscriber materialization path, so avoiding shared indirection matters.
    private async Task SetRawResponseJsonCore(string responseJson, string correlationId, CancellationToken cancellationToken)
    {
        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.ingress.raw_response", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "redis");

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the raw response", dropContractViolations: true))
            return;

        var channel = _keys.Channel(correlationId);
        try
        {
            var json = AsyncResponseEnvelopeJson.SerializeRawSuccess(responseJson);
            var numSubscribers = await PublishAsync(correlationId, channel, json).ConfigureAwait(false);
            activity?.SetTag("asyncresponse.subscribers", numSubscribers);

            if (numSubscribers == 0)
            {
                var response = new RawJsonResponse(responseJson).DeserializeUntyped();

                var recheck = new LivenessRecheck(this, correlationId, LongestDoubtPerIngressTry, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostResponses(
                        _recoveryStateStore,
                        correlationId,
                        response,
                        channel.ToString()!,
                        cancellationToken,
                        hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the publish and the recovery-state read, or
                    // sits on a replica the publish did not count — re-publish live instead of
                    // consuming its registration; only a second miss consumes it.
                    numSubscribers = await recheck.RepublishAsync(channel, json).ConfigureAwait(false);
                    activity?.SetTag("asyncresponse.subscribers", numSubscribers);
                    if (numSubscribers > 0)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostResponses(
                            _recoveryStateStore,
                            correlationId,
                            response,
                            channel.ToString()!,
                            cancellationToken,
                            hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps counting no subscribers while the probe
                        // keeps reporting a live one (its subscription not yet visible to the endpoint
                        // the publish went to). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts once
                        // the subscription is visible (or, once the waiter is gone, the probe counts
                        // nobody either and normal recovery takes over). Returning here instead would
                        // silently drop the payload.
                        SafeLog.Try(
                            (_logger, correlationId),
                            static s => s._logger.LogWarning(
                                "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                                s.correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"Redis delivery for correlationId '{correlationId}' found no subscribers twice while the liveness probe kept " +
                            "reporting one; the payload was not delivered and recovery registrations were left intact. Retry the publish " +
                            "once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                AsyncResponseDiagnostics.SetLostSubscriberRoute(activity, dispatchResult.Action, dispatchResult.RouteMixed);
                AsyncResponseDiagnostics.RecordLostSubscriber("response", dispatchResult.Action, dispatchResult.CallbackInvoked, dispatchResult.RouteMixed);
                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
            }
            else
            {
                SafeLog.Try(
                    (_logger, correlationId, channel, numSubscribers),
                    static s =>
                    {
                        if (s._logger.IsEnabled(LogLevel.Debug))
                            s._logger.LogDebug("Published raw response for correlationId {CorrelationId} on channel {Channel}. Subscribers: {SubscriberCount}.", s.correlationId, s.channel.ToString()!, s.numSubscribers);
                    });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: see SetResponseCore's twin catch.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (_logger, ex, correlationId, channel),
                static s => s._logger.LogError(s.ex, "Failed to publish raw response for correlationId {CorrelationId} on channel {Channel}.", s.correlationId, s.channel.ToString()!));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc/>
    public async Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var activity = AsyncResponseDiagnostics.StartActivity("asyncresponse.set_exception", ActivityKind.Producer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.channel", "redis");
        activity?.SetTag("asyncresponse.exception_type", exception.GetType().FullName ?? exception.GetType().Name);

        AsyncResponseDiagnostics.SetCorrelationId(activity, correlationId);

        if (CorrelationIdGuard.IsUnpublishable(correlationId, _logger, activity, "the exception", exception))
            return;

        UndeliveredResponse.ThrowIfReported(exception, correlationId, activity);

        var channel = _keys.Channel(correlationId);
        try
        {
            var envelope = new AsyncResponseEnvelope<object>
            {
                Success = false,
                // An application exception's getters may throw or return null, and the failure
                // itself must still reach the waiter.
                ExceptionMessage = AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name),
                ExceptionStackTrace = RemoteStackTrace.ForWire(AsyncResponseDiagnostics.SafeStackTrace(exception), _options.IncludeRemoteStackTrace, _options.MaxRemoteStackTraceLength),
                Payload = null,
                IsOversized = OversizedResponse.IsMarked(exception)
            };
            var json = AsyncResponseEnvelopeJson.Serialize(envelope);
            var numSubscribers = await PublishAsync(correlationId, channel, json).ConfigureAwait(false);
            activity?.SetTag("asyncresponse.subscribers", numSubscribers);

            if (numSubscribers == 0)
            {
                // Nobody was listening: exception envelopes always go to the failure callback.
                var recheck = new LivenessRecheck(this, correlationId, LongestDoubt, cancellationToken);
                var dispatchResult = await _lostSubscriberDispatcher
                    .DispatchLostExceptions(
                        _recoveryStateStore,
                        correlationId,
                        exception,
                        channel.ToString()!,
                        cancellationToken,
                        hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                    .ConfigureAwait(false);
                if (dispatchResult.RetryLive)
                {
                    // A waiter subscribed between the publish and the recovery-state read, or
                    // sits on a replica the publish did not count — re-publish live instead of
                    // consuming its registration; only a second miss consumes it.
                    numSubscribers = await recheck.RepublishAsync(channel, json).ConfigureAwait(false);
                    activity?.SetTag("asyncresponse.subscribers", numSubscribers);
                    if (numSubscribers > 0)
                        return;

                    dispatchResult = await _lostSubscriberDispatcher
                        .DispatchLostExceptions(
                            _recoveryStateStore,
                            correlationId,
                            exception,
                            channel.ToString()!,
                            cancellationToken,
                            hasLiveSubscriber: recheck.HasLiveSubscriberAsync)
                        .ConfigureAwait(false);
                    if (dispatchResult.RetryLive)
                    {
                        // Second contradiction: delivery keeps counting no subscribers while the probe
                        // keeps reporting a live one (its subscription not yet visible to the endpoint
                        // the publish went to). Consuming registrations on this evidence would strip a
                        // live waiter of its recovery arm — leave all state intact and surface the
                        // non-delivery to the caller, whose retry/redelivery machinery re-attempts once
                        // the subscription is visible (or, once the waiter is gone, the probe counts
                        // nobody either and normal recovery takes over). Returning here instead would
                        // silently drop the payload.
                        SafeLog.Try(
                            (_logger, correlationId),
                            static s => s._logger.LogWarning(
                                "Delivery for correlationId {CorrelationId} found no subscribers twice while the liveness probe kept reporting one; recovery registrations are left intact.",
                                s.correlationId));
                        activity?.SetTag("asyncresponse.recovery.liveness_contradiction", true);
                        throw new RecoveryStateUnconfirmedException(correlationId, new InvalidOperationException(
                            $"Redis delivery for correlationId '{correlationId}' found no subscribers twice while the liveness probe kept " +
                            "reporting one; the payload was not delivered and recovery registrations were left intact. Retry the publish " +
                            "once the waiter's subscription is visible to the publishing endpoint."));
                    }
                }

                activity?.SetTag("asyncresponse.recovery.callback_invoked", dispatchResult.CallbackInvoked);
                AsyncResponseDiagnostics.RecordLostSubscriber("exception", action: RecoveryAction.Fail, dispatchResult.CallbackInvoked);
            }
            else
            {
                SafeLog.Try(
                    (_logger, correlationId, channel, numSubscribers),
                    static s =>
                    {
                        if (s._logger.IsEnabled(LogLevel.Debug))
                            s._logger.LogDebug("Published exception response for correlationId {CorrelationId} on channel {Channel}. Subscribers: {SubscriberCount}.", s.correlationId, s.channel.ToString()!, s.numSubscribers);
                    });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is not a failure: see SetResponseCore's twin catch.
            throw;
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (_logger, ex, correlationId, channel),
                static s => s._logger.LogError(s.ex, "Failed to publish exception response for correlationId {CorrelationId} on channel {Channel}.", s.correlationId, s.channel.ToString()!));
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    // ---------------------------------------------------------------------------------------
    // IActiveSubscriberProbe

    /// <summary>
    /// How long an endpoint this process saw go from connected to disconnected must stay down before
    /// the liveness probe excuses it — outside a cluster as the old primary of a failover, in a cluster
    /// through the node table. A just-disconnected node IS the failover window: this process already
    /// routes to the promoted node while the waiter's multiplexer, in another process, has not moved
    /// its subscription there yet, so the promoted node's zero says nothing about the waiter. Excused
    /// at once, the old node would let a live waiter's recovery registration be consumed (a double
    /// resume once the waiter re-subscribes a moment later).
    /// StackExchange.Redis re-issues a subscription on the new owner only once it learns the new
    /// topology: on a reconnect attempt after the failover has completed, or at the latest on its
    /// periodic configuration check (<c>ConfigCheckSeconds</c>, 60 s by default) — and the failover
    /// itself completes only after the node has been unreachable for the cluster node timeout (15 s
    /// by default; Sentinel's <c>down-after-milliseconds</c>, 30 s). 90 s covers both, counted from
    /// when this process noticed the outage: at the multiplexer's <c>ConnectionFailed</c>, or, when no
    /// event announced it, at the first probe that finds the endpoint down. The outage of any node
    /// that may have been carrying subscriptions counts (<see cref="RedisEndPointOutages"/> has the
    /// rule), and its grace runs its course after the new topology has made that node a replica or
    /// stopped listing it. An endpoint this process was never connected to — a replica that never
    /// connected, a node already down when the process started — is no failover in progress here
    /// and gets no grace. Inside the grace a zero is unknown: the lost-subscriber publish asks again
    /// for a while (<see cref="LongestDoubt"/>) and then throws, and the watchdog leaves the
    /// registration alone. A late duplicate of a response that was already received is held up the
    /// same way, since nothing tells it apart from a lost one.
    /// </summary>
    internal static readonly TimeSpan DisconnectedEndPointGrace = TimeSpan.FromSeconds(90);

    /// <summary>
    /// How long a zero stays unknown after a primary this process saw disconnect is back. The restart
    /// (or failover behind one DNS name) that dropped this process's connection dropped EVERY client's,
    /// the waiters' subscriptions included, and each client comes back on its own reconnect schedule:
    /// StackExchange.Redis retries with a backoff of up to 10 s by default
    /// (<c>ReconnectRetryPolicy</c>), a client whose connection died silently needs about a minute to
    /// notice when that connection only listens, and the subscription is re-issued only after that. A
    /// process that reconnects first — this one — publishes into that gap and reads PUBLISH 0 and
    /// NUMSUB 0 from a connected endpoint. Read as conclusive, that zero would consume a live waiter's
    /// recovery registration: the recovery callback runs, and the waiter, re-subscribed a moment later,
    /// times out as well — or, with no callbacks, the response is dropped. This process cannot observe
    /// the other clients' reconnects, so the window is the failover grace's own 90 s, counted from when
    /// it saw the endpoint back, and with the same cost for a lost-subscriber publish. Only a reconnect
    /// starts it, whether an event or the endpoint's socket count gave it away, or a first connection that
    /// took more than one attempt — never one that stands since the first. When the channel is created after the
    /// reconnect, the window counts from its creation, because the client does not say how long ago it was. A node
    /// that is back as a replica keeps the time of its outage instead: the waiters' clients had another primary to go to,
    /// and need no more time because of this node's return.
    /// </summary>
    internal static readonly TimeSpan RestoredEndPointGrace = DisconnectedEndPointGrace;

    /// <summary>
    /// For how long one publish goes on asking who is live while a zero proves nothing, but will within a
    /// known time: one of the two graces above runs, or a waiter of this process is on its way back. Refused
    /// at once, a job that publishes its own response would be run again, with all its side effects, and five
    /// runs five seconds apart are over long before the grace is. Five of this length outlast it, also where a
    /// broker delivers again without a pause. It is shorter than the 30 s after which Amazon SQS by default
    /// delivers a message again, although its handler still runs.
    /// </summary>
    internal static readonly TimeSpan LongestDoubt = TimeSpan.FromSeconds(20);

    /// <summary>
    /// The same for a response from the ingress, which publishes one delivery up to four times: together they
    /// take as long as one publish by a job.
    /// </summary>
    internal static readonly TimeSpan LongestDoubtPerIngressTry = LongestDoubt / 4;

    /// <summary>The pause between two questions: a waiter that is back is noticed within that time.</summary>
    private static readonly TimeSpan AskAgainAfter = TimeSpan.FromSeconds(1);

    private void OnConnectionFailed(object? sender, ConnectionFailedEventArgs e) => OnConnectionEvent(e, failed: true);

    private void OnConnectionRestored(object? sender, ConnectionFailedEventArgs e) => OnConnectionEvent(e, failed: false);

    private void OnConnectionEvent(ConnectionFailedEventArgs e, bool failed)
    {
        // The probe goes by IServer.IsConnected, which reports the interactive connection. Pub/sub
        // has a connection of its own unless sharedSubscriptionConnection=true (RESP3) joins the
        // two, and losing only that one says nothing about the node.
        if (e.ConnectionType == ConnectionType.Interactive && e.EndPoint is { } endPoint)
            _endPointOutages.Observe(endPoint, FindServer(endPoint), _timeProvider.GetTimestamp(), failed);

        // The one that carries pub/sub does say something about the waiters of this process.
        if (CarriesPubSub(e))
        {
            if (failed)
                PubSubLost(e);
            else
                PubSubRestored();
        }

        // Commands get through again: what could not be deleted can go now.
        if (e.ConnectionType == ConnectionType.Interactive && !failed)
            Interlocked.Exchange(ref _redisIsBack, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
    }

    private bool CarriesPubSub(ConnectionFailedEventArgs e)
        => e.ConnectionType == ConnectionType.Subscription
            || (_sharesPubSubConnection
                && e is { ConnectionType: ConnectionType.Interactive, EndPoint: { } endPoint }
                && FindServer(endPoint) is { Protocol: >= RedisProtocol.Resp3 });

    // An outage breaks one connection per node, and a buffer that keeps overflowing breaks the same one again and again.
    private readonly Throttle _pubSubLosses = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// Says that responses may be lost. Redis counts a message as received when it puts it into the
    /// connection's output buffer, and what is still in there goes with the connection. Its publisher does not
    /// look for the registration, and nobody else notices: the wait stays open until its timeout.
    /// </summary>
    private void PubSubLost(ConnectionFailedEventArgs e)
    {
        var openWaits = 0;
        lock (_pubSubHolds)
        {
            foreach (var hold in _pubSubHolds.Values)
                openWaits += hold.Holders.Count;
        }

        if (openWaits == 0 || !_pubSubLosses.TryPass())
            return;

        SafeLog.Try(
            (_logger, e, openWaits),
            static s => s._logger.LogWarning(
                s.e.Exception,
                "The pub/sub connection to Redis at {EndPoint} was lost ({FailureType}) while {OpenWaits} waits of this process were open. The client subscribes again by itself, but responses that were on their way on this connection are lost, and their waits end with their timeout. If Redis itself was not away, it has probably closed the connection because more was waiting in it than client-output-buffer-limit pubsub allows: raise that limit, or keep large results out of the responses.",
                s.e.EndPoint,
                s.e.FailureType,
                s.openWaits));
    }

    /// <summary>The endpoint's server, or <c>null</c> when the multiplexer does not define it (any more). Never throws.</summary>
    private IServer? FindServer(EndPoint endPoint)
    {
        try
        {
            return _multiplexer.GetServer(endPoint);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Returns the live subscriber count, or a negative value when liveness could not be
    /// established. A node that may be carrying subscriptions, a primary above all, keeps a zero
    /// unknown when it was asked and did not answer, and when this process saw it go down: for
    /// <see cref="DisconnectedEndPointGrace"/> from then, and for <see cref="RestoredEndPointGrace"/>
    /// from its return if it is a primary again (<see cref="RedisEndPointOutages"/> has the rule).
    /// Past the grace, or for an endpoint this process never saw connected, the recovery scan's
    /// completeness rules decide: outside a cluster one answering primary is the whole answer (a
    /// failed-over deployment lists the old primary, disconnected, until it rejoins); in a
    /// cluster — where the channels are key-routed and a subscription is made on the channel's slot
    /// owner — the node table is read, and the disconnected primary-flagged endpoints are excused
    /// only when every slot owner it lists answered. The table is consulted only for disconnected
    /// endpoints flagged as primaries: a disconnected endpoint still flagged as a replica (a promotion
    /// this process has not seen yet), or a failing one that this process never saw as a primary or
    /// with a subscriber, is not treated as a possible owner.
    /// </remarks>
    public async ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        try
        {
            return (await ProbeSubscribersAsync(correlationId, cancellationToken).ConfigureAwait(false)).Subscribers;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SafeLog.Try(
                (_logger, ex),
                static s => s._logger.LogDebug(s.ex, "Redis subscriber liveness probe failed; whether a waiter is live stays unknown."));
            return -1L;
        }
    }

    /// <summary>What one look at all nodes has found.</summary>
    /// <param name="Subscribers">How many waiters are live; negative when the look does not tell.</param>
    /// <param name="RepublishTo">
    /// With a count above zero the nodes a second publish has to be sent to in order to be counted, or
    /// <c>null</c> when an ordinary publish will do (see <see cref="LivenessRecheck.RepublishAsync"/>).
    /// </param>
    /// <param name="WillTell">
    /// With a negative count, whether a later look will tell, because what stands in the way passes within a known
    /// time (see <see cref="LongestDoubt"/>). It will not when a node has been out of reach for longer, or hangs.
    /// </param>
    private readonly record struct SubscriberProbe(long Subscribers, List<IServer>? RepublishTo = null, bool WillTell = false);

    /// <summary>The probe behind <see cref="CountActiveSubscribersAsync"/>.</summary>
    private async ValueTask<SubscriberProbe> ProbeSubscribersAsync(string correlationId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(correlationId))
            return new SubscriberProbe(0L);

        cancellationToken.ThrowIfCancellationRequested();
        var channel = _keys.Channel(correlationId);

        // Subscriptions live on whichever node the client subscribed through, so the live count is the
        // maximum reported across the endpoints. They are asked CONCURRENTLY: one after another, every
        // hung-but-connected node would add its whole command timeout to every probe — twice per
        // lost-subscriber publish, and again on every ingress retry. The async server call keeps large
        // watchdog probe sweeps off blocking thread-pool waits.
        var endPoints = _multiplexer.GetEndPoints();
        var servers = new IServer[endPoints.Length];
        var counts = new Task<long?>?[endPoints.Length];
        // One look decides whether to ask an endpoint, whether an outage of it still counts, and
        // whether its silence would: a reconnect landing during the awaits below must not erase the
        // grace of an endpoint this probe did not ask.
        var looks = new RedisEndPointOutages.Observation[endPoints.Length];
        var now = _timeProvider.GetTimestamp();
        for (var i = 0; i < endPoints.Length; i++)
        {
            servers[i] = _multiplexer.GetServer(endPoints[i]);
            looks[i] = _endPointOutages.Observe(endPoints[i], servers[i], now);
            if (looks[i].IsConnected)
                counts[i] = ReadSubscriberCountAsync(endPoints[i], servers[i], channel);
        }

        var withinGrace = _endPointOutages.SettleUnlisted(endPoints, FindServer, now);

        await Task.WhenAll(counts.OfType<Task<long?>>()).WaitAsync(cancellationToken).ConfigureAwait(false);

        long subscribers = 0;
        var primaryAnswered = false;
        var holderFailed = false;
        var primaryReported = false;
        var clusterAnswered = false;
        EndPoint? withinRestoredGrace = null;
        List<IServer>? answered = null;
        List<IServer>? reporting = null;
        List<IServer>? disconnectedPrimaries = null;
        for (var i = 0; i < servers.Length; i++)
        {
            var server = servers[i];

            // A node that has never connected reports the default — not a replica — so it counts
            // as a primary here: the conservative direction, since the unknown node may be the very
            // owner. Replicas are asked too (a positive answer is proof wherever it comes from) but
            // never decide a zero.
            var isPrimary = !server.IsReplica;

            if (looks[i].InGrace)
            {
                if (looks[i].IsConnected)
                    withinRestoredGrace ??= endPoints[i];
                else
                    withinGrace ??= endPoints[i];
            }

            if (counts[i] is null)
            {
                if (isPrimary)
                    (disconnectedPrimaries ??= []).Add(server);
            }
            else if (counts[i]!.Result is { } count)
            {
                subscribers = Math.Max(subscribers, count);
                (answered ??= []).Add(server);
                primaryAnswered |= isPrimary;
                clusterAnswered |= server.ServerType == ServerType.Cluster;
                if (count > 0)
                {
                    primaryReported |= isPrimary;
                    (reporting ??= []).Add(server);
                }
            }
            else
            {
                // A live node that was asked and failed to answer is never excused when it may hold the
                // subscription: a primary may be the slot owner (the scan fails on it the same way), and
                // a node with the mark may be a replica by now. The mark as the look found it: if the
                // connection has dropped since, that outage has already taken it away.
                holderFailed |= isPrimary || looks[i].MayCarrySubscriptions;
            }
        }

        // A count above zero is proof of a live waiter wherever it was read. A zero is only the absence
        // of one on the nodes that ANSWERED: with the slot owner skipped, the siblings' node-local
        // zeros would assert "definitively no live waiter" for a waiter that is subscribed all along —
        // consuming its recovery registration (a double resume) or dropping its response. Negative =
        // "could not be probed", the watchdog's and the snapshot-race re-check's unknown-liveness
        // contract.
        if (reporting is not null)
        {
            SubscriberSeen(channel.ToString()!);

            // One node is enough in a cluster, where the bus carries the message to all the others.
            if (clusterAnswered)
                return new SubscriberProbe(subscribers, reporting.GetRange(0, 1));

            return new SubscriberProbe(subscribers, primaryReported ? null : reporting);
        }

        if (!primaryAnswered || holderFailed)
            return new SubscriberProbe(-1L, WillTell: withinGrace is not null || withinRestoredGrace is not null);

        if (OwnWaiterWillBeBack(channel.ToString()!))
            return new SubscriberProbe(-1L, WillTell: true);

        // A node this process saw go down moments ago may have been carrying the waiter's
        // subscription, which its client has not moved yet (see DisconnectedEndPointGrace): nothing
        // below may excuse it until the grace is over.
        if (withinGrace is not null)
        {
            SafeLog.Try(() => _logger.LogDebug(
                "Redis subscriber liveness probe for channel {Channel}: {EndPoint} has been disconnected for less than {Grace}; a waiter may still be moving its subscription, so the zero stays unknown.",
                channel.ToString()!,
                withinGrace,
                DisconnectedEndPointGrace));
            return new SubscriberProbe(-1L, WillTell: true);
        }

        // A node that is back answers for itself only: the other clients the same outage
        // disconnected — the waiters among them — may not have re-subscribed yet.
        if (withinRestoredGrace is not null)
        {
            SafeLog.Try(() => _logger.LogDebug(
                "Redis subscriber liveness probe for channel {Channel}: {EndPoint} reconnected less than {Grace} ago; a waiter may still be re-subscribing, so the zero stays unknown.",
                channel.ToString()!,
                withinRestoredGrace,
                RestoredEndPointGrace));
            return new SubscriberProbe(-1L, WillTell: true);
        }

        // Every "primary" answered, or — outside a cluster — the unanswered ones are the disconnected
        // leftovers of a failover, which the multiplexer keeps listing (as it does for the scan): one
        // answering primary is the whole answer. Treated as possible owners, they would make every
        // lost-subscriber publish throw, and the watchdog report every registration as unknown, until
        // the old primary rejoins or the process restarts.
        if (disconnectedPrimaries is null || !clusterAnswered)
            return new SubscriberProbe(0L);

        // In a cluster the node table decides, with the scan's rule: once every slot owner it
        // lists has answered, a disconnected endpoint is a replica that never connected (still
        // flagged as a primary), a node without slots, or one the cluster no longer lists, and
        // cannot hold the subscription. A table that cannot be read keeps the zero unknown.
        var nodes = await RedisClusterNodeTable.TryReadFromAnyAsync(answered!, _logger).ConfigureAwait(false);
        if (nodes is null)
            return new SubscriberProbe(-1L);

        var uncovered = RedisClusterNodeTable.UncoveredSlotOwners(
            nodes,
            answered!.ConvertAll(static server => server.EndPoint),
            disconnectedPrimaries.ConvertAll(static server => server.EndPoint),
            _logger,
            "Redis subscriber liveness probe");
        return new SubscriberProbe(uncovered.Count == 0 ? 0L : -1L);
    }

    /// <summary>
    /// One node's PUBSUB NUMSUB answer, or <c>null</c> when it did not give one. Never faults, so
    /// the concurrent probe can be abandoned on cancellation without leaving an unobserved task.
    /// </summary>
    private async Task<long?> ReadSubscriberCountAsync(EndPoint endPoint, IServer server, RedisChannel channel)
    {
        try
        {
            var count = await server.SubscriptionSubscriberCountAsync(channel).ConfigureAwait(false);

            // Noted as soon as this node has answered, not once all have: it may be the next to go.
            if (count > 0)
                _endPointOutages.SubscriberSeen(endPoint);

            return count;
        }
        catch (Exception ex)
        {
            if (RedisReplies.IsRefusal(ex))
                _countRefusal.Note();

            SafeLog.Try(() => _logger.LogDebug(ex, "Failed to read subscriber count for channel {Channel} from {EndPoint}.", channel.ToString()!, server.EndPoint));
            return null;
        }
    }

    // Many publishes can be in doubt at the same time.
    private readonly Throttle _publishesInDoubt = new(TimeSpan.FromMinutes(1));

    /// <summary>
    /// One lost-subscriber publish's second look at the waiter: the liveness answer the dispatcher
    /// asks for before it consumes a registration, and the second publish that a live waiter gets.
    /// </summary>
    private sealed class LivenessRecheck(RedisAsyncResponseChannel _owner, string _correlationId, TimeSpan _longestDoubt, CancellationToken _cancellationToken)
    {
        // From the last probe: the nodes the second publish is sent to, or null for an ordinary one.
        private List<IServer>? _republishTo;

        // When this publish asked for the first time. The dispatcher may ask more than once, and a node that hangs
        // takes the client's whole timeout to give no answer: all of that counts.
        private long? _askingSince;

        /// <summary>
        /// Re-probes waiter liveness for the lost-subscriber dispatcher's snapshot-race re-check,
        /// using the same PUBSUB NUMSUB-based probe the watchdog uses. While a later look will tell more,
        /// it asks again (<see cref="LongestDoubt"/>), so a waiter that is on its way back is served by the
        /// same publish. An unprobeable result THROWS instead of reading as "no live waiter", so the
        /// failure propagates to the publisher's catch and the publish retries rather than consuming a
        /// live waiter's recovery registration (parity with the DB channels, whose re-check calls the
        /// store directly). It throws <see cref="RecoveryStateUnconfirmedException"/>, which the ingress
        /// never answers with a failure envelope: this state outlasts its retries
        /// (<see cref="DisconnectedEndPointGrace"/>), and the waiter it is unsure about would receive that
        /// envelope in place of the response.
        /// </summary>
        public async ValueTask<bool> HasLiveSubscriberAsync()
        {
            _askingSince ??= _owner._timeProvider.GetTimestamp();
            var place = new PlaceDuringDoubt();
            await using var placeBack = place.ConfigureAwait(false);
            while (true)
            {
                SubscriberProbe probe;
                try
                {
                    probe = await _owner.ProbeSubscribersAsync(_correlationId, _cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !_cancellationToken.IsCancellationRequested)
                {
                    // The probe's own failure says nothing about the response either.
                    throw new RecoveryStateUnconfirmedException(_correlationId, ex);
                }

                if (probe.Subscribers >= 0)
                {
                    // Nobody, but a waiter may come back while this delivery waits for its place.
                    if (probe.Subscribers == 0 && await place.TakeBackAsync().ConfigureAwait(false))
                        continue;

                    _republishTo = probe.RepublishTo;
                    return probe.Subscribers > 0;
                }

                if (!probe.WillTell || !await WaitToAskAgainAsync(place).ConfigureAwait(false))
                {
                    throw new RecoveryStateUnconfirmedException(_correlationId, new InvalidOperationException(
                        $"Redis subscriber liveness for correlationId '{_correlationId}' could not be probed: a node that may hold the waiter's " +
                        "subscription is unreachable, did not answer PUBSUB NUMSUB, or was unreachable moments ago (each client re-subscribes " +
                        "on its own schedule), or this process has a waiter whose subscription Redis does not know at the moment. So the zero " +
                        "from the nodes that did answer is not proof that no waiter is live. Recovery registrations were left intact; retry the publish."));
                }
            }
        }

        /// <summary>Returns <c>false</c> once the publish has been in doubt for long enough, or the host stops.</summary>
        private async ValueTask<bool> WaitToAskAgainAsync(PlaceDuringDoubt place)
        {
            var clock = _owner._timeProvider;
            var left = _longestDoubt - clock.GetElapsedTime(_askingSince!.Value);
            if (left <= TimeSpan.Zero || _owner._hostStopping.IsCancellationRequested)
                return false;

            if (_owner._publishesInDoubt.TryPass())
            {
                SafeLog.Try(
                    (_owner._logger, _correlationId, _longestDoubt),
                    static s => s._logger.LogWarning(
                        "A connection to Redis was lost or restored moments ago, so live waiters may not have subscribed again yet. A response that finds no waiter waits for that, for up to {LongestDoubt}, before a recovery callback is run or the publish is refused. One such warning a minute; this one is for correlationId {CorrelationId}.",
                        s._longestDoubt,
                        s._correlationId));
            }

            place.GiveAway();
            using (var ended = CancellationTokenSource.CreateLinkedTokenSource(_cancellationToken, _owner._hostStopping))
                await Task.Delay(left < AskAgainAfter ? left : AskAgainAfter, clock, ended.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

            _cancellationToken.ThrowIfCancellationRequested();
            return !_owner._hostStopping.IsCancellationRequested;
        }

        /// <summary>
        /// The second publish, for the waiter the last probe found after the first publish counted
        /// nobody; returns how many subscribers it reached.
        /// <para>
        /// PUBLISH counts only the subscribers of the node it runs on, and the waiter need not be on
        /// the node a publish is routed to. With a primary and replicas, StackExchange.Redis moves the
        /// subscription to a connected replica when the primary's pub/sub connection is gone for
        /// longer than a reconnect takes, and leaves it there once the primary is back. In a cluster
        /// the subscription stays on a slot owner that is demoted in place. Either way the message
        /// does reach the waiter, by replication or over the cluster bus, while every ordinary publish
        /// counts nobody: it would be refused as undeliverable, and the message repeated with every
        /// redelivery. Sent straight to the node that reported the waiter, the same PUBLISH is counted,
        /// and that is a delivery. A cluster lets any node run it, whatever slots or role it has.
        /// </para>
        /// <para>
        /// Outside a cluster, a waiter that the primary reports subscribed in between, and the message
        /// goes out the ordinary way again.
        /// </para>
        /// </summary>
        public async ValueTask<long> RepublishAsync(RedisChannel channel, string json)
        {
            if (_republishTo is null)
                return await _owner.PublishAsync(_correlationId, channel, json).ConfigureAwait(false);

            var reached = 0L;
            foreach (var node in _republishTo)
                reached += await _owner.PublishAsync(_correlationId, channel, json, node).ConfigureAwait(false);

            return reached;
        }
    }

    /// <summary>
    /// Marks an exception which says that Redis itself is out of reach, or answers that it cannot serve
    /// anybody for the moment, so that the ingress hands the response back to the transport instead of
    /// failing its waiter (see <see cref="ChannelOutage"/>). Always <c>false</c>, for a filter that catches
    /// nothing. It goes around the channel's own commands only, never around a whole publish: a recovery
    /// callback that runs inside one can fail with the same types for reasons of its own.
    /// </summary>
    internal static bool MarkOutage(Exception exception) => IsOutage(exception) && ChannelOutage.Mark(exception);

    /// <summary>
    /// The same for the two commands with which a wait begins, SUBSCRIBE and the save of its registration: a durable flow
    /// that reaches its wait while Redis is away then waits for Redis as well, instead of losing an attempt. A login that
    /// Redis refuses is no outage. Only the operator can end that.
    /// </summary>
    private static bool MarkOutageOfAWait(Exception exception) => !IsRefusedLogin(exception) && MarkOutage(exception);

    /// <summary>
    /// Whether Redis does not let the client in, for its password, user or certificate. A command that finds no connection
    /// says why in the exception inside its own.
    /// </summary>
    private static bool IsRefusedLogin(Exception exception) => exception switch
    {
        RedisConnectionException { FailureType: ConnectionFailureType.AuthenticationFailure } => true,
        AggregateException several => several.InnerExceptions.Any(IsRefusedLogin),
        { InnerException: { } inner } => IsRefusedLogin(inner),
        _ => false
    };

    /// <summary>Whether <paramref name="exception"/> says that Redis is out of reach, or cannot serve anybody for the moment.</summary>
    internal static bool IsOutage(Exception exception)
        => exception is RedisConnectionException or RedisTimeoutException || RedisReplies.IsTransient(exception);
}
