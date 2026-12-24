using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using System.Runtime.CompilerServices;
using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A response or an exception that nobody waits for any more: how often its callback is tried within one
/// delivery, which registrations may still get it once the last waiter has turned out to be gone, and what
/// is counted.
/// </summary>
public sealed class Round70CoreRecoveryTests
{
    private const string CorrelationId = "round70-recovery";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // Three payload types that read the same body and decide differently.

    public sealed class Resumes : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class Declines : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Fail;
    }

    public sealed class GoesOn : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.KeepWaiting;
    }

    public interface ICallbacks
    {
        Task ResumeAsync(string registration);

        Task FailAsync(string registration, Exception exception);
    }

    /// <summary>Records each call as "name:resume" or "name:fail", and fails the calls it is told to.</summary>
    private sealed class Callbacks : ICallbacks
    {
        private readonly ConcurrentDictionary<string, int> _failuresLeft = new();

        public ConcurrentQueue<string> Calls { get; } = new();

        public Func<Exception> Failure { get; set; } = static () => new TimeoutException("the order database is failing over");

        public Callbacks Failing(string call, int times = int.MaxValue)
        {
            _failuresLeft[call] = times;
            return this;
        }

        public Task ResumeAsync(string registration) => RunAsync($"{registration}:resume");

        public Task FailAsync(string registration, Exception exception) => RunAsync($"{registration}:fail");

        private Task RunAsync(string call)
        {
            Calls.Enqueue(call);
            if (_failuresLeft.GetValueOrDefault(call) is var left and > 0)
            {
                _failuresLeft[call] = left - 1;
                throw Failure();
            }

            return Task.CompletedTask;
        }
    }

    private static ReflectionCallDto Call(string method, params CallbackParam[] parameters)
        => new() { ServiceInterfaceFullName = typeof(ICallbacks).FullName!, MethodName = method, Params = parameters };

    private static ReflectionCallDto ResumeCallback(string name) => Call(nameof(ICallbacks.ResumeAsync), CallbackParam.ForValue(name));

    private static ReflectionCallDto FailureCallback(string name)
        => Call(nameof(ICallbacks.FailAsync), CallbackParam.ForValue(name), CallbackParam.ForPlaceholder(PlaceholderType.Exception));

    private static RecoveryState Registration<TPayload>(string name) where TPayload : IAsyncResponsePayload => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = CorrelationId,
        PayloadTypeFullName = typeof(TPayload).FullName,
        RegisteredAtUtc = DateTime.UtcNow,
        ResumeCallback = ResumeCallback(name),
        FailureCallback = FailureCallback(name)
    };

    private static ServiceProvider Build(
        Callbacks callbacks,
        TimeProvider? clock = null,
        Func<InMemoryRecoveryStateStore, IRecoveryStateStore>? store = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<ICallbacks>(callbacks);
        if (clock is not null)
            services.AddSingleton(clock);
        services.AddAsyncResponse().WithInMemoryChannel();
        if (store is not null)
            services.AddSingleton(provider => store(provider.GetRequiredService<InMemoryRecoveryStateStore>()));
        return services.BuildServiceProvider();
    }

    private static async Task RegisterAsync(IServiceProvider provider, params RecoveryState[] registrations)
    {
        foreach (var registration in registrations)
            await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(CorrelationId, registration, TimeSpan.FromHours(1));
    }

    private static async Task<Guid[]> RegisteredAsync(IServiceProvider provider)
        => [.. (await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(CorrelationId)).Select(state => state.RegistrationId)];

    /// <summary>Lets each pause run out on the virtual clock. The poll only waits for the next one to be armed.</summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Task work)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!work.IsCompleted && DateTime.UtcNow < giveUp)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }
    }

    // ----- a callback that fails for a moment -----

    /// <summary>A callback that ends in a cancellation has failed too: that is how an HTTP client reports its timeout.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(3, false)]
    [InlineData(1, true)]
    public async Task AResumeCallbackThatFailsForAMoment_IsRepeatedWithinTheDelivery(int failures, bool asCancellation)
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks().Failing("a:resume", failures);
        if (asCancellation)
            callbacks.Failure = static () => new TaskCanceledException("the request was canceled due to the configured timeout");
        await using var provider = Build(callbacks, clock);
        await RegisterAsync(provider, Registration<Resumes>("a"));

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", CorrelationId);
        await DriveAsync(clock, delivery);
        await delivery.WaitAsync(HangGuard);

        Assert.Equal(Enumerable.Repeat("a:resume", failures + 1), callbacks.Calls);
        Assert.Empty(await RegisteredAsync(provider));
    }

    [Fact]
    public async Task AResumeCallbackThatKeepsFailing_GoesBackToTheTransport_AfterThePausesAndNeverAsAFailure()
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks().Failing("a:resume");
        await using var provider = Build(callbacks, clock);
        var registration = Registration<Resumes>("a");
        await RegisterAsync(provider, registration);
        var start = clock.GetUtcNow();

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", CorrelationId);
        await DriveAsync(clock, delivery);

        var handedBack = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => delivery.WaitAsync(HangGuard));
        Assert.Equal(1, handedBack.Attempts);
        Assert.Equal(Enumerable.Repeat("a:resume", 4), callbacks.Calls);
        Assert.Equal([registration.RegistrationId], await RegisteredAsync(provider));

        // Three pauses of 250, 500 and 1,000 ms, each cut by a random amount of up to a half. They are what
        // keeps a broker that redelivers at once from spending all its attempts within milliseconds.
        Assert.InRange(clock.GetUtcNow() - start, TimeSpan.FromMilliseconds(870), TimeSpan.FromMilliseconds(1750));
    }

    // ----- the same in the testing kit, where nobody but the test moves the clock -----

    /// <summary>A webhook as an application has it: the container gives it the ingress.</summary>
    private sealed class Webhook(IAsyncResponseIngress ingress)
    {
        public Task PostAsync(string body) => ingress.HandleResponseMessageAsync(body, CorrelationId);
    }

    private static Task<AsyncResponseTestHarness> StartHarnessAsync(Callbacks callbacks)
        => AsyncResponseTestHarness.StartAsync(options => options.ConfigureServices = services =>
            services.AddSingleton<ICallbacks>(callbacks).AddSingleton<Webhook>().AddSingleton<IRelay, Relay>());

    /// <summary>The test awaits the webhook, so it cannot advance the clock over the pauses between the tries.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(int.MaxValue)]
    public async Task AWebhookUnderTest_EndsByItself_WhenAResumeCallbackFails(int failures)
    {
        var callbacks = new Callbacks().Failing("a:resume", failures);
        await using var harness = await StartHarnessAsync(callbacks);
        await RegisterAsync(harness.Services, Registration<Resumes>("a"));
        var start = harness.Clock.GetUtcNow();

        var posted = harness.Services.GetRequiredService<Webhook>().PostAsync("{}").WaitAsync(HangGuard);

        if (failures == 1)
        {
            await posted;
            Assert.Equal(2, callbacks.Calls.Count);
            Assert.Empty(await RegisteredAsync(harness.Services));
        }
        else
        {
            Assert.Equal(1, (await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => posted)).Attempts);
            Assert.Equal(4, callbacks.Calls.Count);
            Assert.Single(await RegisteredAsync(harness.Services));
        }

        Assert.InRange(harness.Clock.GetUtcNow() - start, TimeSpan.FromMilliseconds(125), TimeSpan.FromMilliseconds(1750));
    }

    public interface IRelay
    {
        Task RelayAsync(string body);
    }

    /// <summary>A job that hands a response on, as the consumer of a queue of the application's own.</summary>
    private sealed class Relay(Webhook webhook) : IRelay
    {
        public Task RelayAsync(string body) => webhook.PostAsync(body);
    }

    /// <summary>The test does not wait for what a job does, and it counts on the clock standing still until it moves it.</summary>
    [Fact]
    public async Task AJobThatFeedsTheIngress_LeavesTheClockToTheTest()
    {
        var callbacks = new Callbacks().Failing("a:resume", 1);
        await using var harness = await StartHarnessAsync(callbacks);
        await RegisterAsync(harness.Services, Registration<Resumes>("a"));
        var start = harness.Clock.GetUtcNow();

        await harness.Builder.EnqueueWorkerAsync<IRelay>(relay => relay.RelayAsync("{}"));
        var giveUp = DateTime.UtcNow + HangGuard;
        while (callbacks.Calls.IsEmpty && DateTime.UtcNow < giveUp)
            await Task.Delay(1);
        await harness.AdvanceAsync(TimeSpan.FromSeconds(1));
        await harness.WaitForWorkerIdleAsync();

        Assert.Equal(2, callbacks.Calls.Count);
        Assert.Equal(start + TimeSpan.FromSeconds(1), harness.Clock.GetUtcNow());
    }

    [Fact]
    public async Task AFailureCallbackThatHasHadItsAttempts_GetsNoMoreFromTheIngress()
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks().Failing("a:fail");
        await using var provider = Build(callbacks, clock);
        await RegisterAsync(provider, Registration<Declines>("a"));

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", CorrelationId);
        await DriveAsync(clock, delivery);

        var handedBack = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => delivery.WaitAsync(HangGuard));
        Assert.Equal(LostSubscriberCallbackDispatcher.FailureCallbackAttempts, handedBack.Attempts);
        Assert.Equal(LostSubscriberCallbackDispatcher.FailureCallbackAttempts, callbacks.Calls.Count);
    }

    /// <summary>
    /// The registrations that were served are gone from the store before the failure is reported, so the next
    /// attempt finds only the others. For a store that deletes them one by one, and for one that deletes them
    /// together (Redis, NATS).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARepeatedDispatch_ReachesOnlyTheRegistrationsThatFailed(bool deletesTogether)
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks().Failing("blips:resume", 2);
        await using var provider = Build(callbacks, clock, store => deletesTogether ? new BatchDeletingStore(store) : store);
        var open = Registration<GoesOn>("open");
        await RegisterAsync(provider, Registration<Resumes>("fine"), Registration<Resumes>("blips"), Registration<Declines>("declined"), open);

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", CorrelationId);
        await DriveAsync(clock, delivery);
        await delivery.WaitAsync(HangGuard);

        Assert.Equal(["blips:resume", "blips:resume", "blips:resume", "declined:fail", "fine:resume"], callbacks.Calls.Order(StringComparer.Ordinal));
        Assert.Equal([open.RegistrationId], await RegisteredAsync(provider));
    }

    /// <summary>Removes what one fan-out has served in a single call, as the Redis and NATS stores do.</summary>
    private sealed class BatchDeletingStore(IRecoveryStateStore inner) : IRecoveryStateStore, IRecoveryStateBatchDeletion
    {
        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => inner.SaveAsync(correlationId, state, ttl, cancellationToken);

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
            => inner.GetAllAsync(correlationId, cancellationToken);

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("A fan-out's registrations are removed together.");

        public async Task<int> TryDeleteManyAsync(string correlationId, IReadOnlyCollection<Guid> registrationIds, CancellationToken cancellationToken = default)
        {
            var removed = 0;
            foreach (var registrationId in registrationIds)
                removed += await inner.TryDeleteAsync(correlationId, registrationId, cancellationToken) ? 1 : 0;
            return removed;
        }
    }

    // ----- who still gets it once nobody waits any more -----

    /// <summary>Answers each lookup with what the store holds at that moment, by the test's script. At <c>null</c> it is out of reach.</summary>
    private sealed class ScriptedStore(params RecoveryState[]?[] lookups) : IRecoveryStateStore
    {
        public int Lookups { get; private set; }

        public List<Guid> Deleted { get; } = [];

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
            => lookups[Math.Min(Lookups++, lookups.Length - 1)] is { } found
                ? Task.FromResult<IReadOnlyList<RecoveryState>>(found)
                : Task.FromException<IReadOnlyList<RecoveryState>>(new IOException("the recovery store is out of reach"));

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            Deleted.Add(registrationId);
            return Task.FromResult(true);
        }
    }

    /// <summary>Dispatches a lost response or a lost exception, after which nobody turns out to be waiting.</summary>
    private static async Task<LostSubscriberDispatchResult> DispatchAsync(Callbacks callbacks, ScriptedStore store, bool exception, bool asksWhoIsLive = true)
    {
        await using var services = new ServiceCollection().AddSingleton<ICallbacks>(callbacks).BuildServiceProvider();
        var dispatcher = new LostSubscriberCallbackDispatcher(
            services.GetRequiredService<IServiceScopeFactory>(), new AsyncResponseContextPropagation([]), NullLogger.Instance);
        Func<ValueTask<bool>>? nobody = asksWhoIsLive ? static () => new ValueTask<bool>(false) : null;
        return exception
            ? await dispatcher.DispatchLostExceptions(store, CorrelationId, new InvalidOperationException("remote failure"), "channel", CancellationToken.None, nobody)
            : await dispatcher.DispatchLostResponses(store, CorrelationId, new Resumes(), "channel", CancellationToken.None, nobody);
    }

    private static string Called(bool exception, string name) => $"{name}:{(exception ? "fail" : "resume")}";

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARegistrationWhoseWaitHasEndedMeanwhile_IsNotCalled(bool exception)
    {
        var callbacks = new Callbacks();
        var ended = Registration<Resumes>("ended");
        var lost = Registration<Resumes>("lost");

        var result = await DispatchAsync(callbacks, new ScriptedStore([ended, lost], [lost]), exception);
        Assert.Equal([Called(exception, "lost")], callbacks.Calls);
        Assert.True(result.CallbackInvoked);

        callbacks.Calls.Clear();
        result = await DispatchAsync(callbacks, new ScriptedStore([ended], []), exception);
        Assert.Empty(callbacks.Calls);
        Assert.False(result.CallbackInvoked);
        Assert.False(result.RetryLive);
    }

    /// <summary>
    /// A durable flow's step that is taken up again registers anew and then removes the registration of the
    /// execution before it. Between the two looks, that is a wait which is live by now and has not had the
    /// response: it must be published again, or nobody gets it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARegistrationThatANewWaitHasReplaced_SendsTheResponseToThatWait(bool exception)
    {
        var callbacks = new Callbacks();
        var earlier = Registration<Resumes>("earlier");
        var other = Registration<Resumes>("other");
        var replacement = Registration<Resumes>("replacement");

        foreach (var store in new[] { new ScriptedStore([earlier], [replacement]), new ScriptedStore([earlier, other], [other, replacement]) })
        {
            var result = await DispatchAsync(callbacks, store, exception);

            Assert.True(result.RetryLive);
            Assert.False(result.CallbackInvoked);
            Assert.Empty(callbacks.Calls);
            Assert.Empty(store.Deleted);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ANewWaitBesideALostOne_DoesNotCostTheLostOneItsCallback(bool exception)
    {
        var callbacks = new Callbacks();
        var lost = Registration<Resumes>("lost");
        var store = new ScriptedStore([lost], [Registration<Resumes>("new"), lost]);

        var result = await DispatchAsync(callbacks, store, exception);

        Assert.Equal([Called(exception, "lost")], callbacks.Calls);
        Assert.Equal([lost.RegistrationId], store.Deleted);
        Assert.True(result.CallbackInvoked);
    }

    /// <summary>Whoever publishes hears of it and repeats the message, which finds every registration still there.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ASecondLookThatFails_CallsAndConsumesNothing(bool exception)
    {
        var callbacks = new Callbacks();
        var store = new ScriptedStore([Registration<Resumes>("lost")], null);

        await Assert.ThrowsAsync<IOException>(() => DispatchAsync(callbacks, store, exception));

        Assert.Empty(callbacks.Calls);
        Assert.Empty(store.Deleted);
    }

    /// <summary>
    /// The second look costs a round trip, so it is taken only where its answer can matter: not without a
    /// registration, and not where the message is no longer up for grabs (the database channels have claimed
    /// it for recovery, and ask nothing).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ASecondLook_IsTakenOnlyWhereItCanMatter(bool exception)
    {
        var callbacks = new Callbacks();
        var registration = Registration<Resumes>("a");

        var nothingRegistered = new ScriptedStore([[]]);
        await DispatchAsync(callbacks, nothingRegistered, exception);
        Assert.Equal(1, nothingRegistered.Lookups);

        var alreadyClaimed = new ScriptedStore([[registration]]);
        await DispatchAsync(callbacks, alreadyClaimed, exception, asksWhoIsLive: false);
        Assert.Equal(1, alreadyClaimed.Lookups);

        var lost = new ScriptedStore([[registration]]);
        await DispatchAsync(callbacks, lost, exception);
        Assert.Equal(2, lost.Lookups);
    }

    /// <summary>
    /// In memory the gap is that of a wait which registers after the publisher has counted, and which another
    /// response completes before the publisher looks for waiters again.
    /// </summary>
    [Fact]
    public async Task InMemory_AWaitThatEndsBetweenTheTwoLooks_DoesNotRunItsCallbackAsWell()
    {
        var callbacks = new Callbacks();
        AfterTheFirstLookup? store = null;
        await using var provider = Build(callbacks, store: inner => store = new AfterTheFirstLookup(inner));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var subscriber = provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>();
        _ = provider.GetRequiredService<IRecoveryStateStore>();

        IAsyncResponseWaiter<Resumes>? waiter = null;
        store!.Before = async () => waiter = await subscriber.CreateRecoverableResponseWaiter<Resumes>(
            CorrelationId, ResumeCallback("a"), FailureCallback("a"), timeout: TimeSpan.FromMinutes(5));
        store.After = () => publisher.SetResponse(new Resumes(), CorrelationId);

        await publisher.SetResponse(new Resumes(), CorrelationId).WaitAsync(HangGuard);

        Assert.NotNull(waiter);
        Assert.NotNull(await waiter.ResponseTask.WaitAsync(HangGuard));
        Assert.Empty(callbacks.Calls);
    }

    /// <summary>Lets a test act right before and right after the first lookup, whose result stays what it was.</summary>
    private sealed class AfterTheFirstLookup(IRecoveryStateStore inner) : IRecoveryStateStore
    {
        public Func<Task>? Before { get; set; }

        public Func<Task>? After { get; set; }

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => inner.SaveAsync(correlationId, state, ttl, cancellationToken);

        public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
        {
            var (before, after) = (Before, After);
            (Before, After) = (null, null);
            if (before is not null)
                await before();
            var found = await inner.GetAllAsync(correlationId, cancellationToken);
            if (after is not null)
                await after();
            return found;
        }

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
            => inner.TryDeleteAsync(correlationId, registrationId, cancellationToken);
    }

    /// <summary>
    /// On Redis a wait whose subscription sits on a replica gets the message although PUBLISH, on the primary,
    /// has counted nobody. It then completes, removes its registration and unsubscribes while the publisher is
    /// still between its lookup and its question who is subscribed.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Redis_AWaitThatItsMessageCompletes_DoesNotRunItsCallbackAsWell(bool exception)
    {
        var callbacks = new Callbacks();
        await using var services = new ServiceCollection().AddSingleton<ICallbacks>(callbacks).BuildServiceProvider();
        var registrationWasRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var store = new DeleteAfterTheRead(new InMemoryRecoveryStateStore(), registrationWasRead);
        var subscription = new WaitersSubscription();
        var primary = RedisNode("10.0.0.1", isReplica: false, () => Task.FromResult(0L));
        var replica = RedisNode("10.0.0.2", isReplica: true, async () =>
        {
            // Asked after the registration was read, and the wait has unsubscribed by then.
            await subscription.Ended.Task.WaitAsync(HangGuard);
            return 0L;
        });

        var waiting = RedisChannelOver(services, store, subscription, new Mock<ISubscriber>(), primary, replica);
        var publishes = new Mock<ISubscriber>();
        publishes.Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .Returns<RedisChannel, RedisValue, CommandFlags>(async (channel, message, _) =>
            {
                await subscription.OnMessage!(channel, message);
                return 0L;
            });
        var publishing = RedisChannelOver(services, store, new WaitersSubscription(), publishes, primary, replica);

        await using var waiter = await waiting.CreateRecoverableResponseWaiter<Resumes>(
            CorrelationId, ResumeCallback("a"), FailureCallback("a"), timeout: TimeSpan.FromMinutes(5));

        if (exception)
        {
            await publishing.SetException(new InvalidOperationException("remote failure"), CorrelationId).WaitAsync(HangGuard);
            await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        }
        else
        {
            await publishing.SetResponse(new Resumes(), CorrelationId).WaitAsync(HangGuard);
            Assert.NotNull(await waiter.ResponseTask.WaitAsync(HangGuard));
        }

        Assert.Empty(callbacks.Calls);
    }

    /// <summary>On NATS nobody has had the message, and the wait is one that another message has ended meanwhile.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Nats_AWaitThatEndsBetweenTheTwoLooks_DoesNotRunItsCallbackAsWell(bool exception)
    {
        var callbacks = new Callbacks();
        await using var services = new ServiceCollection().AddSingleton<ICallbacks>(callbacks).BuildServiceProvider();
        var store = new ScriptedStore([Registration<Resumes>("ended")], []);
        var channel = new NatsAsyncResponseChannel(
            services.GetRequiredService<IServiceScopeFactory>(),
            new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders },
            store,
            Options.Create(new NatsAsyncResponseChannelOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<NatsAsyncResponseChannel>.Instance);

        await (exception
            ? channel.SetException(new InvalidOperationException("remote failure"), CorrelationId)
            : channel.SetResponse(new Resumes(), CorrelationId)).WaitAsync(HangGuard);

        Assert.Empty(callbacks.Calls);
        Assert.Equal(2, store.Lookups);
    }

    private static RedisAsyncResponseChannel RedisChannelOver(
        IServiceProvider services,
        IRecoveryStateStore store,
        IRedisChannelSubscriber subscriber,
        Mock<ISubscriber> pubSub,
        params Mock<IServer>[] nodes)
    {
        var client = new Mock<IConnectionMultiplexer>();
        client.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(pubSub.Object);
        client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns(nodes.Select(static node => node.Object.EndPoint).ToArray());
        foreach (var node in nodes)
        {
            var endPoint = node.Object.EndPoint;
            client.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(node.Object);
        }

        client.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>())).Returns(nodes[0].Object);
        return new RedisAsyncResponseChannel(
            services.GetRequiredService<IServiceScopeFactory>(),
            client.Object,
            store,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance,
            subscriber);
    }

    private static Mock<IServer> RedisNode(string address, bool isReplica, Func<Task<long>> subscribers)
    {
        var node = new Mock<IServer>();
        node.SetupGet(s => s.EndPoint).Returns(new IPEndPoint(IPAddress.Parse(address), 6379));
        node.SetupGet(s => s.ServerType).Returns(ServerType.Standalone);
        node.SetupGet(s => s.IsConnected).Returns(true);
        node.SetupGet(s => s.IsReplica).Returns(isReplica);
        node.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>())).Returns(subscribers);
        node.Setup(s => s.SubscriptionPatternCountAsync(It.IsAny<CommandFlags>())).ReturnsAsync(0L);
        return node;
    }

    private sealed class WaitersSubscription : IRedisChannelSubscriber
    {
        public Func<RedisChannel, RedisValue, Task>? OnMessage { get; private set; }

        public TaskCompletionSource Ended { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            OnMessage = onMessage;
            return Task.FromResult<IRedisChannelSubscription>(new Subscription(this));
        }

        private sealed class Subscription(WaitersSubscription owner) : IRedisChannelSubscription
        {
            public ValueTask DisposeAsync()
            {
                owner.Ended.TrySetResult();
                return ValueTask.CompletedTask;
            }
        }
    }

    /// <summary>The wait's delete lands right after the publisher's lookup.</summary>
    private sealed class DeleteAfterTheRead(IRecoveryStateStore inner, TaskCompletionSource read) : IRecoveryStateStore
    {
        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => inner.SaveAsync(correlationId, state, ttl, cancellationToken);

        public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
        {
            var found = await inner.GetAllAsync(correlationId, cancellationToken);
            read.TrySetResult();
            return found;
        }

        public async Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            await read.Task.WaitAsync(HangGuard, cancellationToken);
            return await inner.TryDeleteAsync(correlationId, registrationId, cancellationToken);
        }
    }

    // ----- what is counted -----

    /// <summary>The dispatches counted on this test's own flow, each as "kind/route/invoked/failed".</summary>
    private sealed class CountedDispatches : IDisposable
    {
        private readonly AsyncLocal<bool> _thisFlow = new() { Value = true };
        private readonly ConcurrentQueue<string> _seen = new();
        private readonly MeterListener _listener;

        public CountedDispatches()
        {
            _listener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.lost_subscriber.dispatches")
                        listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (!_thisFlow.Value)
                    return;

                var byName = tags.ToArray().ToDictionary(tag => tag.Key, tag => tag.Value);
                _seen.Enqueue($"{value} {byName["kind"]}/{byName["route"]}/{byName["invoked"]}/{byName.GetValueOrDefault("failed")}");
            });
            _listener.Start();
        }

        public IReadOnlyCollection<string> Seen => _seen;

        public void Dispose() => _listener.Dispose();
    }

    public enum Lost
    {
        ResponseToResume,
        ResponseToFail,
        ResponseToSeveral,
        Exception
    }

    /// <summary>With the callback's dependency down, recovery is what an operator has to hear about.</summary>
    [Theory]
    [InlineData(Lost.ResponseToResume, "1 response/resume/True/True")]
    [InlineData(Lost.ResponseToFail, "1 response/failure/True/True")]
    [InlineData(Lost.ResponseToSeveral, "1 response/mixed/True/True")]
    [InlineData(Lost.Exception, "1 exception/failure/True/True")]
    public async Task ADispatchWhoseCallbackFails_IsCountedOnce_AsFailed(Lost lost, string expected)
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks().Failing("a:resume").Failing("a:fail");
        await using var provider = Build(callbacks, clock);
        await RegisterAsync(provider, lost is Lost.ResponseToFail ? Registration<Declines>("a") : Registration<Resumes>("a"));
        if (lost is Lost.ResponseToSeveral)
            await RegisterAsync(provider, Registration<Declines>("b"), Registration<GoesOn>("c"));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        using var counted = new CountedDispatches();

        var publish = lost is Lost.Exception
            ? publisher.SetException(new InvalidOperationException("remote failure"), CorrelationId)
            : publisher.SetResponse(new Resumes(), CorrelationId);
        await DriveAsync(clock, publish);

        await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => publish.WaitAsync(HangGuard));
        Assert.Equal([expected], counted.Seen);
    }

    [Theory]
    [InlineData(Lost.ResponseToResume, "1 response/resume/True/False")]
    [InlineData(Lost.ResponseToFail, "1 response/failure/True/False")]
    [InlineData(Lost.ResponseToSeveral, "1 response/mixed/True/False")]
    [InlineData(Lost.Exception, "1 exception/failure/True/False")]
    public async Task ADispatchWhoseCallbackRuns_IsCountedOnce_AsNotFailed(Lost lost, string expected)
    {
        await using var provider = Build(new Callbacks());
        await RegisterAsync(provider, lost is Lost.ResponseToFail ? Registration<Declines>("a") : Registration<Resumes>("a"));
        if (lost is Lost.ResponseToSeveral)
            await RegisterAsync(provider, Registration<Declines>("b"), Registration<GoesOn>("c"));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        using var counted = new CountedDispatches();

        await (lost is Lost.Exception
            ? publisher.SetException(new InvalidOperationException("remote failure"), CorrelationId)
            : publisher.SetResponse(new Resumes(), CorrelationId));

        Assert.Equal([expected], counted.Seen);
    }
}

/// <summary>
/// The recovery gauges say what the last scan that worked has found, and beside it whether the scans work at
/// all. A zero always comes from a scan. Serialized, because the gauges read one state for the whole process.
/// </summary>
[Collection(nameof(WatchdogGaugeLifecycleTests))]
public sealed class Round70CoreGaugeTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private sealed class Store : IRecoveryStateScanner, IActiveSubscriberProbe
    {
        public volatile bool Down;
        public volatile RecoveryState[] States = [];

        public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            if (Down)
                throw new IOException("the recovery store is not reachable");

            foreach (var state in States)
                yield return state;
        }

        public ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default)
            => new(correlationId == "live" ? 1L : 0L);
    }

    private static RecoveryState Registered(string correlationId, DateTimeOffset at)
        => new() { RegistrationId = Guid.NewGuid(), CorrelationId = correlationId, RegisteredAtUtc = at.UtcDateTime };

    private static AsyncResponseWatchdog Watch(Store store, AsyncResponseWatchdogState state, TimeProvider clock, TimeSpan startupDelay)
        => new(
            [store],
            [store],
            state,
            Options.Create(new AsyncResponseOptions
            {
                Watchdog = new AsyncResponseWatchdogOptions
                {
                    StartupDelay = startupDelay,
                    Interval = TimeSpan.FromHours(6),
                    IntervalJitter = TimeSpan.Zero,
                    StaleAfter = TimeSpan.FromHours(24)
                }
            }),
            NullLogger<AsyncResponseWatchdog>.Instance,
            clock);

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < giveUp, $"Timed out waiting for {what}.");
            await Task.Delay(1);
        }
    }

    /// <summary>Lets the watchdog's next pause run out, and waits for what it publishes then.</summary>
    private static async Task NextScanAsync(AsyncResponseWatchdogState state, VirtualTimeProvider clock)
    {
        var before = state.Latest;
        await UntilAsync(() => clock.NextTimerDueAt is not null, "the watchdog's next pause");
        clock.AdvanceTo(clock.NextTimerDueAt!.Value);
        await UntilAsync(() => !ReferenceEquals(state.Latest, before), "the next scan");
    }

    /// <summary>What the recovery gauges report right now: "name=value", without their common prefix.</summary>
    private static string[] Gauges()
    {
        const string Prefix = "asyncresponse.recovery.";
        var values = new List<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name.StartsWith(Prefix, StringComparison.Ordinal))
                    l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => values.Add($"{instrument.Name[Prefix.Length..]}={value}"));
        listener.Start();
        listener.RecordObservableInstruments();
        return Sorted([.. values]);
    }

    [Fact]
    public async Task AScanThatFails_LeavesTheLastValuesStanding_AndSaysThatItFailed()
    {
        var clock = new VirtualTimeProvider();
        var state = new AsyncResponseWatchdogState();
        var store = new Store { States = [Registered("stuck", clock.GetUtcNow().AddDays(-2)), Registered("live", clock.GetUtcNow())] };
        using var watchdog = Watch(store, state, clock, startupDelay: TimeSpan.Zero);
        await watchdog.StartAsync(CancellationToken.None);
        await UntilAsync(() => state.Latest is not null, "the first scan");

        string[] found = ["active_waiters=1", "outstanding=2", "scan_truncated=0", "stale=1", "unprobeable=0", "unreadable=0"];
        Assert.Equal(found, Gauges().Except(["scan_failed=0"]));

        store.Down = true;
        await NextScanAsync(state, clock);
        Assert.NotNull(state.Latest?.Error);
        Assert.Contains("stale=1", Gauges());
        Assert.Equal(Sorted([.. found, "scan_failed=1"]), Gauges());

        store.States = [Registered("live", clock.GetUtcNow())];
        store.Down = false;
        await NextScanAsync(state, clock);
        Assert.Equal(
            Sorted(["active_waiters=1", "outstanding=1", "scan_failed=0", "scan_truncated=0", "stale=0", "unprobeable=0", "unreadable=0"]),
            Gauges());

        await watchdog.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WithoutAScan_TheGaugesReportNothing()
    {
        var clock = new VirtualTimeProvider();
        var state = new AsyncResponseWatchdogState();
        var store = new Store { Down = true, States = [Registered("stuck", clock.GetUtcNow().AddDays(-2))] };
        using var watchdog = Watch(store, state, clock, startupDelay: TimeSpan.FromMinutes(5));
        await watchdog.StartAsync(CancellationToken.None);
        await UntilAsync(() => clock.NextTimerDueAt is not null, "the watchdog's first pause");

        // Every deploy begins like this, for as long as the first pause takes.
        Assert.Empty(Gauges());

        // There is no last value yet either when the first scan is the one that fails.
        await NextScanAsync(state, clock);
        Assert.Equal(["scan_failed=1"], Gauges());

        store.Down = false;
        await NextScanAsync(state, clock);
        Assert.Contains("stale=1", Gauges());

        await watchdog.StopAsync(CancellationToken.None);
        Assert.Empty(Gauges());
    }

    private static string[] Sorted(string[] values) => [.. values.Order(StringComparer.Ordinal)];
}
