using AsyncResponse.Channels.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Net;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis channel: a wait that is handed over loses no response, a publish by a process whose own subscription
/// sits on a replica reaches the waiters on the primary, and what others have written into the store cannot
/// forge a log line.
/// </summary>
public sealed class Round70RedisTests : IAsyncDisposable
{
    private const string CorrelationId = "corr";
    private const string ChannelName = "asyncresponse:response:corr";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly Mock<IRecoveryStateStore> _store = new();
    private readonly RecoverySpy _spy = new();
    private readonly ServiceProvider _services;

    public Round70RedisTests()
    {
        _services = new ServiceCollection().AddSingleton<IRecoverySpy>(_spy).BuildServiceProvider();
        _store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync([ArmedRegistration()]);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    // ---------------------------------------------------------------- a wait that is handed over

    /// <summary>
    /// The client library forgets a subscription before it tells Redis. A response that Redis hands over in
    /// between counts as received, so its publisher does not look for the registration.
    /// </summary>
    [Theory]
    [InlineData(RedisProtocol.Resp2)]
    [InlineData(RedisProtocol.Resp3)]
    public async Task AResponseThatComesWhileAWaitIsHandedOver_CompletesTheWait(RedisProtocol protocol)
    {
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(protocol);
        var waiter = await CreateWaiterAsync(ChannelOver(client));
        var reached = 0;
        server.Before = OnTheFirst("UNSUBSCRIBE", () => reached = server.Publish(ChannelName, Envelope("just in time")));

        await HandOverAsync(waiter).WaitAsync(HangGuard);

        Assert.Equal(1, reached); // what its publisher is told: somebody has it
        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully, $"The response is lost, the wait ended as {waiter.ResponseTask.Status}.");
        Assert.Equal("just in time", (await waiter.ResponseTask).Message);
        VerifyDeletes(Times.Once()); // the wait is over, and nothing is left to recover
    }

    [Theory]
    [InlineData(RedisProtocol.Resp2)]
    [InlineData(RedisProtocol.Resp3)]
    public async Task OnceAWaitIsHandedOver_APublisherFindsNobody_AndTheRegistrationIsStillThere(RedisProtocol protocol)
    {
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(protocol);
        var waiter = await CreateWaiterAsync(ChannelOver(client));
        Assert.Equal(1, server.CountSubscribers(ChannelName));

        await HandOverAsync(waiter).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        Assert.Equal(0, server.Publish(ChannelName, Envelope("too late for this wait")));
        VerifyDeletes(Times.Never());

        // Both went over the connection that the messages come on. A client that sends them elsewhere fails here.
        Assert.Single(server.Commands.Where(static command => command.Is("SUBSCRIBE", ChannelName) || command.Is("UNSUBSCRIBE", ChannelName))
            .Select(static command => command.Connection).Distinct());
    }

    [Fact]
    public async Task AWaiterThatComesWhileTheLastOneLeaves_HearsItsResponse()
    {
        // The run is taken up again by the very process that is giving its wait up.
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(RedisProtocol.Resp2);
        var channel = ChannelOver(client);
        var leaving = await CreateWaiterAsync(channel);
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Before = OnTheFirst("UNSUBSCRIBE", asked.SetResult, answer.Task);

        var handOver = HandOverAsync(leaving);
        await asked.Task.WaitAsync(HangGuard);
        var creating = CreateWaiterAsync(channel);
        answer.SetResult();
        await handOver.WaitAsync(HangGuard);
        await using var next = await creating.WaitAsync(HangGuard);

        Assert.Equal(1, server.Publish(ChannelName, Envelope("for the next one")));
        Assert.Equal("for the next one", (await next.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.True(leaving.ResponseTask.IsCanceled);
    }

    [Fact]
    public async Task WhoeverElseListensThroughTheSameClient_GoesOnHearing()
    {
        // The application's own handler, or a second host in this process. Redis sees one subscription only.
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(RedisProtocol.Resp2);
        var waiter = await CreateWaiterAsync(ChannelOver(client));
        var heard = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await client.GetSubscriber().SubscribeAsync(RedisChannel.Literal(ChannelName), (_, message) => heard.TrySetResult(message.ToString()));

        await HandOverAsync(waiter).WaitAsync(HangGuard);

        await EventuallyAsync(() => server.CountSubscribers(ChannelName) == 1);
        Assert.Equal(1, server.Publish(ChannelName, "still here"));
        Assert.Equal("still here", await heard.Task.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task AHandOverThatRedisDoesNotAnswer_EndsAllTheSame()
    {
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(RedisProtocol.Resp2);
        var waiter = await CreateWaiterAsync(ChannelOver(client, options => options.DisposalDrainTimeout = TimeSpan.FromSeconds(1)));
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Before = OnTheFirst("UNSUBSCRIBE", static () => { }, never.Task);

        await HandOverAsync(waiter).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCompleted);
        Assert.False(waiter.ResponseTask.IsCompletedSuccessfully);
        VerifyDeletes(Times.Never());
        never.SetResult();
    }

    [Fact]
    public async Task AHandOverOnAClientThatIsDisposed_WaitsForNothing()
    {
        await using var server = new FakeRedisWireServer();
        await using var client = await server.ConnectAsync(RedisProtocol.Resp2);
        var waiter = await CreateWaiterAsync(ChannelOver(client, options => options.DisposalDrainTimeout = TimeSpan.FromHours(1)));
        await client.DisposeAsync();

        await HandOverAsync(waiter).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        VerifyDeletes(Times.Never());
    }

    /// <summary>What Redis handed over last can still sit in the client's queue when the subscription has ended.</summary>
    [Fact]
    public async Task AResponseThatNobodyHasLookedAtYet_IsJudgedBeforeTheWaitIsGivenUp()
    {
        var subscriber = new HandOverSubscriber();
        subscriber.Left.SetResult();
        var waiter = await CreateWaiterAsync(ChannelOver(NobodySubscribed(), subscriber: subscriber));

        var handOver = HandOverAsync(waiter);
        await subscriber.AskedToLeave.Task.WaitAsync(HangGuard);
        Assert.False(handOver.IsCompleted);
        await subscriber.DeliverAsync(Envelope("in the queue"));
        subscriber.AllPassedOn.SetResult();
        await handOver.WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully, $"The response is lost, the wait ended as {waiter.ResponseTask.Status}.");
        Assert.Equal("in the queue", (await waiter.ResponseTask).Message);
    }

    [Fact]
    public async Task APublishByThisProcessThatFindsNobody_WaitsForTheHandOver()
    {
        // Redis has let go of the subscription, and the wait may still have received an answer. Too early for its
        // registration: the publish asks again until the hand-over is through.
        var subscriber = new HandOverSubscriber();
        var channel = ChannelOver(NobodySubscribed(), subscriber: subscriber);
        var waiter = await CreateWaiterAsync(channel);
        var handOver = HandOverAsync(waiter);
        await subscriber.AskedToLeave.Task.WaitAsync(HangGuard);

        var publish = PublishAsync(channel, PublishKind.Response);
        Assert.False(publish.IsCompleted);
        Assert.Empty(_spy.ResumedPayloads);

        subscriber.Left.SetResult();
        subscriber.AllPassedOn.SetResult();
        await handOver.WaitAsync(HangGuard);
        await publish.WaitAsync(HangGuard);
        Assert.Single(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task AFloodThatOverflowsAWaitWhileItIsHandedOver_DoesNotLockItUp()
    {
        // The overflow ends the wait from inside the loop that passes the messages on, and the end of that loop
        // is what the hand-over waits for.
        var subscriber = new HandOverSubscriber();
        var channel = ChannelOver(NobodySubscribed(), options => options.DisposalDrainTimeout = TimeSpan.FromHours(1), subscriber);
        var busy = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, _ => new ValueTask<bool>(busy.Task), TimeSpan.FromMinutes(5));
        var handOver = HandOverAsync(waiter);
        await subscriber.AskedToLeave.Task.WaitAsync(HangGuard);

        var flood = Task.Run(async () =>
        {
            for (var i = 0; i < 1_100; i++)
                await subscriber.DeliverAsync(Envelope("progress"));
            subscriber.AllPassedOn.SetResult();
        });
        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        subscriber.Left.SetResult();

        await Task.WhenAll(flood, handOver).WaitAsync(HangGuard);
        busy.SetResult(false);
    }

    // ---------------------------------------------------------------- a subscription that sits on a replica

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishByAProcessWhoseSubscriptionSitsOnAReplica_ReachesTheWaitersOnThePrimaryToo(PublishKind kind)
    {
        // The client publishes where it is subscribed. A replica hands the message to its own clients only.
        var redis = new PrimaryAndReplica { OnPrimary = 1, OnReplica = 1, OwnSubscription = Place.Replica };

        await PublishAsync(ChannelOver(redis.Client.Object), kind);

        Assert.Equal(1, redis.HeardOnPrimary);
        Assert.Equal(1, redis.HeardOnReplica);
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Empty(_spy.Failures);
    }

    [Fact]
    public async Task AProcessThatIsTheOnlyOneToWait_OnAReplica_StillHearsItsOwnPublish()
    {
        var redis = new PrimaryAndReplica { OnReplica = 1, OwnSubscription = Place.Replica };

        await PublishAsync(ChannelOver(redis.Client.Object), PublishKind.Response);

        Assert.InRange(redis.HeardOnReplica, 1, 2);
        Assert.Empty(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task WhileNoPrimaryIsConnected_APublishReachesTheReplicasOwnClients()
    {
        // The interruption that moved the subscription is not over yet.
        var redis = new PrimaryAndReplica { OnReplica = 1, OwnSubscription = Place.Replica, PrimaryIsConnected = false };

        await PublishAsync(ChannelOver(redis.Client.Object), PublishKind.Response);

        Assert.Equal(1, redis.HeardOnReplica);
        Assert.Empty(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task InACluster_APublishStaysWhereTheProcessIsSubscribed()
    {
        // The bus carries it to every node, from a replica too.
        var redis = new PrimaryAndReplica { OnPrimary = 1, OnReplica = 1, OwnSubscription = Place.Replica, IsCluster = true };

        await PublishAsync(ChannelOver(redis.Client.Object), PublishKind.Response);

        Assert.Equal((0, 1), (redis.PublishesOnPrimary, redis.PublishesOnReplica));
        Assert.Equal((1, 1), (redis.HeardOnPrimary, redis.HeardOnReplica));
    }

    // ---------------------------------------------------------------- what others wrote into the store

    [Fact]
    public async Task WhatOthersWroteIntoTheStore_CannotForgeOrFloodALogLine()
    {
        const string Forged = "x\r\n2026-12-24 [Error] forged entry";
        var endless = new string('a', 1_000_000);
        var state = (string id, string correlationId, int schema) =>
            $$"""{"SchemaVersion":{{schema}},"RegistrationId":"{{id}}","CorrelationId":{{JsonSerializer.Serialize(correlationId)}}}""";
        var later = JsonSerializer.Serialize(DateTimeOffset.UtcNow.AddDays(1));
        var ours = Guid.NewGuid().ToString();
        var rows = new Dictionary<string, string>
        {
            [$"{Forged}-1"] = "no json",
            [$"{Forged}-2"] = "{}",
            [$"{Forged}-3"] = $$"""{"Registrations":[{"State":{{state(ours, "x", 1)}}}]}""",
            [$"{Forged}-4"] = $$"""{"Registrations":[{"State":{{state(Guid.Empty.ToString(), "x", 1)}},"ExpiresAtUtc":{{later}}}]}""",
            [$"{Forged}-5"] = $$"""{"Registrations":[{"State":{{state(ours, "x", 99)}},"ExpiresAtUtc":{{later}}}]}""",
            ["key-of-its-own"] = $$"""{"Registrations":[{"State":{{state(ours, Forged, 1)}},"ExpiresAtUtc":{{later}}}]}""",
            ["another-key"] = $$"""{"Registrations":[{"State":{{state(ours, endless, 1)}},"ExpiresAtUtc":{{later}}}]}""",
            [endless] = "no json"
        };

        // Each on its own, since a scan makes one line of all that it refuses, and then all at once.
        foreach (var stored in rows.Select(static row => new Dictionary<string, string> { [row.Key] = row.Value }).Append(rows))
        {
            var logs = new CollectingLogger();

            await Assert.ThrowsAsync<RecoveryStateScanUnreadableException>(async () =>
            {
                await foreach (var _ in StoreOver(stored, logs).ScanAsync())
                {
                }
            });

            var message = Assert.Single(logs.Messages);
            Assert.Contains("ecovery state at", message, StringComparison.Ordinal);
            Assert.DoesNotContain('\n', message);
            Assert.DoesNotContain('\r', message);
            Assert.InRange(message.Length, 1, 10_000);
        }
    }

    // ---------------------------------------------------------------- helpers

    public enum PublishKind
    {
        Response,
        RawJson,
        Exception
    }

    private RedisAsyncResponseChannel ChannelOver(
        IConnectionMultiplexer client,
        Action<RedisAsyncResponseOptions>? configure = null,
        IRedisChannelSubscriber? subscriber = null)
    {
        var options = new RedisAsyncResponseOptions();
        configure?.Invoke(options);
        return new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            client,
            _store.Object,
            Options.Create(options),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance,
            subscriber);
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(RedisAsyncResponseChannel channel)
        => channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromMinutes(5));

    private static Task HandOverAsync(IAsyncResponseWaiter<OperationResult> waiter)
        => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();

    private static Task PublishAsync(RedisAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, CorrelationId),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", CorrelationId),
        _ => channel.SetException(new InvalidOperationException("boom"), CorrelationId)
    };

    private static string Envelope(string message) => JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
    {
        Success = true,
        Payload = new OperationResult { Status = OperationStatus.Completed, Message = message }
    }, AsyncResponseEnvelopeOptions<OperationResult>.Instance);

    /// <summary>Acts when the first such command for the channel arrives, and holds its answer back until <paramref name="until"/>.</summary>
    private static Func<FakeRedisWireServer.Command, Task> OnTheFirst(string name, Action act, Task? until = null)
    {
        var acted = 0;
        return command =>
        {
            if (!command.Is(name, ChannelName) || Interlocked.Exchange(ref acted, 1) != 0)
                return Task.CompletedTask;

            act();
            return until ?? Task.CompletedTask;
        };
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
            await Task.Delay(10, guard.Token);
    }

    private void VerifyDeletes(Times times)
        => _store.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    private static RecoveryState ArmedRegistration()
    {
        return new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = CorrelationId,
            PayloadTypeFullName = typeof(OperationResult).FullName,
            ResumeCallback = Callback(nameof(IRecoverySpy.OnResume), PlaceholderType.Payload),
            FailureCallback = Callback(nameof(IRecoverySpy.OnFailure), PlaceholderType.Exception)
        };

        static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = method,
            Params = [CallbackParam.ForPlaceholder(argument)]
        };
    }

    /// <summary>A store whose Redis holds these values, by what follows the prefix in their keys.</summary>
    private static RedisRecoveryStateStore StoreOver(Dictionary<string, string> rows, CollectingLogger logs)
    {
        const string Prefix = "asyncresponse:recovery:";
        var endPoint = new IPEndPoint(IPAddress.Loopback, 6379);
        var server = new Mock<IServer>();
        server.SetupGet(s => s.EndPoint).Returns(endPoint);
        server.SetupGet(s => s.IsConnected).Returns(true);
        server.Setup(s => s.KeysAsync(It.IsAny<int>(), It.IsAny<RedisValue>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<int>(), It.IsAny<CommandFlags>()))
            .Returns(() => EnumerateAsync(rows.Keys.Select(static key => (RedisKey)(Prefix + key))));
        var database = new Mock<IDatabase>();
        database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey key, CommandFlags _) => (RedisValue)rows[key.ToString()[Prefix.Length..]]);
        var client = new Mock<IConnectionMultiplexer>();
        client.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(database.Object);
        client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endPoint]);
        client.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(server.Object);
        return new RedisRecoveryStateStore(client.Object, Options.Create(new RedisAsyncResponseOptions()), logs.For<RedisRecoveryStateStore>());

        static async IAsyncEnumerable<RedisKey> EnumerateAsync(IEnumerable<RedisKey> keys)
        {
            foreach (var key in keys)
            {
                await Task.Yield();
                yield return key;
            }
        }
    }

    /// <summary>A Redis on which nobody is subscribed to anything.</summary>
    private static IConnectionMultiplexer NobodySubscribed() => new PrimaryAndReplica { OwnSubscription = Place.Primary }.Client.Object;

    /// <summary>A subscription whose end the test takes step by step.</summary>
    private sealed class HandOverSubscriber : IRedisChannelSubscriber
    {
        private RedisChannel _channel;
        private Func<RedisChannel, RedisValue, Task>? _onMessage;

        /// <summary>Set once the channel has asked for the end.</summary>
        public TaskCompletionSource AskedToLeave { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>To be set when Redis has let go of the subscription.</summary>
        public TaskCompletionSource Left { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>To be set when the last message has been passed on.</summary>
        public TaskCompletionSource AllPassedOn { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task DeliverAsync(string message) => _onMessage!(_channel, message);

        public Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            (_channel, _onMessage) = (channel, onMessage);
            return Task.FromResult<IRedisChannelSubscription>(new Subscription(this));
        }

        private sealed class Subscription(HandOverSubscriber owner) : IRedisChannelSubscription
        {
            public Task AllPassedOn => owner.AllPassedOn.Task;

            public Task LeaveAsync()
            {
                owner.AskedToLeave.SetResult();
                return owner.Left.Task;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private enum Place
    {
        Primary,
        Replica
    }

    /// <summary>
    /// A primary with one replica, and the client of a process that is subscribed on one of them. A message
    /// published on the primary gets to both, one published on the replica stays there, except in a cluster.
    /// </summary>
    private sealed class PrimaryAndReplica
    {
        private readonly EndPoint _primaryAt = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
        private readonly EndPoint _replicaAt = new IPEndPoint(IPAddress.Parse("10.0.0.2"), 6379);

        public PrimaryAndReplica()
        {
            var primary = NodeAt(_primaryAt, Place.Primary);
            var replica = NodeAt(_replicaAt, Place.Replica);
            var subscriber = new Mock<ISubscriber>();
            subscriber.Setup(s => s.SubscribedEndpoint(It.IsAny<RedisChannel>())).Returns(() => OwnSubscription is Place.Replica ? _replicaAt : _primaryAt);
            subscriber.Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((RedisChannel _, RedisValue _, CommandFlags flags) =>
                    // The client's rule: where this process is subscribed, unless that is not a primary and one is demanded.
                    Publish((flags & CommandFlags.DemandReplica) == CommandFlags.DemandMaster ? Place.Primary : OwnSubscription));

            Client.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(subscriber.Object);
            Client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([_primaryAt, _replicaAt]);
            Client.Setup(m => m.GetServer(_primaryAt, It.IsAny<object?>())).Returns(primary.Object);
            Client.Setup(m => m.GetServer(_replicaAt, It.IsAny<object?>())).Returns(replica.Object);
            Client.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>())).Returns(() =>
                PrimaryIsConnected ? primary.Object : throw new InvalidOperationException("It was not possible to resolve a connection to the server owning the specified key"));
        }

        public Mock<IConnectionMultiplexer> Client { get; } = new();
        public required Place OwnSubscription { get; init; }
        public bool PrimaryIsConnected { get; init; } = true;
        public bool IsCluster { get; init; }

        /// <summary>How many clients are subscribed there.</summary>
        public long OnPrimary { get; init; }
        public long OnReplica { get; init; }

        public int PublishesOnPrimary { get; private set; }
        public int PublishesOnReplica { get; private set; }

        /// <summary>How often the clients subscribed there have received the message.</summary>
        public int HeardOnPrimary { get; private set; }
        public int HeardOnReplica { get; private set; }

        private long Publish(Place on)
        {
            if (on is Place.Primary)
                PublishesOnPrimary++;
            else
                PublishesOnReplica++;
            if ((on is Place.Primary || IsCluster) && OnPrimary > 0)
                HeardOnPrimary++;
            if (OnReplica > 0)
                HeardOnReplica++;
            return on is Place.Primary ? OnPrimary : OnReplica;
        }

        private Mock<IServer> NodeAt(EndPoint endPoint, Place place)
        {
            var node = new Mock<IServer>();
            node.SetupGet(s => s.EndPoint).Returns(endPoint);
            node.SetupGet(s => s.ServerType).Returns(() => IsCluster ? ServerType.Cluster : ServerType.Standalone);
            node.SetupGet(s => s.IsConnected).Returns(() => place is Place.Replica || PrimaryIsConnected);
            node.SetupGet(s => s.IsReplica).Returns(place is Place.Replica);
            node.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync(() => place is Place.Primary ? OnPrimary : OnReplica);
            node.Setup(s => s.SubscriptionPatternCountAsync(It.IsAny<CommandFlags>())).ReturnsAsync(0L);
            node.Setup(s => s.ExecuteAsync("PUBLISH", It.IsAny<object[]>())).ReturnsAsync(() => RedisResult.Create((RedisValue)Publish(place)));
            return node;
        }
    }
}
