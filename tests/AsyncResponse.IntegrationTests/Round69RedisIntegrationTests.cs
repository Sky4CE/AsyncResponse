using AsyncResponse.Channels.Redis;
using AsyncResponse.Sample;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using System.Collections.Concurrent;
using System.Globalization;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>What the recovery callbacks of these tests call.</summary>
public interface IRound69RedisFlow
{
    Task ResumeAsync(OperationResult payload, string correlationId);
    Task FailAsync(Exception failure, string correlationId);
}

/// <summary>What the worker jobs of these tests call.</summary>
public interface IRound69RedisJobs
{
    Task RunAsync(int job, bool enqueuesAnother);
}

/// <summary>
/// The Redis channel and transport against a real server where a scripted client proves nothing: what
/// PUBLISH and PUBSUB count while somebody listens by pattern, a pub/sub connection that is gone while the
/// command connection is up, the commands a registration costs, a one-node cluster behind an ordinary
/// connection string, the script that writes a dead-letter copy, and a full worker stream.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69RedisIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly RecordingFlow _flow = new();

    // ---------------------------------------------------------------- clients that listen by pattern

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)] // the control
    public async Task ALostResponse_IsRecovered_WhoeverWatchesTheTraffic(bool observed, bool failure)
    {
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var observer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var heard = new ConcurrentQueue<string>();
        if (observed)
            await observer.GetSubscriber().SubscribeAsync(RedisChannel.Pattern("*"), (_, message) => heard.Enqueue(message.ToString()));
        await using var provider = BuildProvider(multiplexer);
        await ArmAsync(provider, "lost");
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();

        if (failure)
            await publisher.SetException(new InvalidOperationException("remote failure"), "lost");
        else
            await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "lost");

        Assert.Equal(failure ? "failed lost" : "resumed lost", Assert.Single(_flow.Calls));
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync("lost"));
        if (observed)
            await PollUntilAsync(() => Task.FromResult(!heard.IsEmpty), "the observer never heard the response, so it proves nothing");
    }

    [Fact]
    public async Task AWaiterBesideAPatternSubscriber_SeesEveryResponseOnce_AndNoCallbackRuns()
    {
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var observer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await observer.GetSubscriber().SubscribeAsync(RedisChannel.Pattern("*"), static (_, _) => { });
        await using var provider = BuildProvider(multiplexer);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();

        for (var i = 0; i < 50; i++)
        {
            var correlationId = $"live-{i}";
            var seen = new ConcurrentQueue<OperationStatus>();
            await using var waiter = await provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<OperationResult>(
                correlationId,
                Callback(nameof(IRound69RedisFlow.ResumeAsync), PlaceholderType.Payload),
                Callback(nameof(IRound69RedisFlow.FailAsync), PlaceholderType.Exception),
                payload =>
                {
                    seen.Enqueue(payload.Status);
                    return new ValueTask<bool>(payload.Status is OperationStatus.Completed);
                },
                TimeSpan.FromMinutes(1));

            await publisher.SetResponse(new OperationResult { Status = OperationStatus.Running }, correlationId);
            await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId);

            await waiter.ResponseTask.WaitAsync(HangGuard);
            Assert.Equal([OperationStatus.Running, OperationStatus.Completed], seen);
        }

        Assert.Empty(_flow.Calls);
    }

    // ---------------------------------------------------------------- only the pub/sub connection is gone

    [Fact]
    public async Task AWaiterOfThisProcess_KeepsItsResponse_WhileOnlyItsPubSubConnectionIsGone()
    {
        // The user may not subscribe any more, so the client cannot restore the subscription that the kill
        // takes away, and the command connection never notices anything.
        await using var user = await RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var provider = BuildProvider(multiplexer);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        await using var waiter = await CreateWaiterAsync(provider, "own");
        await TakeTheSubscriptionAwayAsync(user, provider, "own");

        await AssertHeldUpAsync(publisher, "own");
        Assert.False(waiter.ResponseTask.IsCompleted);
        Assert.Empty(_flow.Calls);

        // Redis is itself again, and the transport delivers the response once more.
        await user.SetAsync("+subscribe");
        await user.KillAsync();
        await PollUntilAsync(
            async () =>
            {
                try
                {
                    await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "delivered" }, "own");
                    return true;
                }
                catch (Exception ex) when (ex is RecoveryStateUnconfirmedException or RedisException or TimeoutException)
                {
                    return false;
                }
            },
            "the response never got through again");

        Assert.Equal("delivered", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.Empty(_flow.Calls);
    }

    [Fact]
    public async Task AWaiterThatMayNeverSubscribeAgain_IsRecoveredOnceTheGraceIsOver()
    {
        // As above, and nobody gives the right back. The client does not ask again, the wait has an hour to
        // go, and the response must not be refused for that long.
        var clock = new SettableClock();
        await using var user = await RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var provider = BuildProvider(multiplexer, out _, clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        await using var waiter = await CreateWaiterAsync(provider, "own");
        await TakeTheSubscriptionAwayAsync(user, provider, "own");
        await AssertHeldUpAsync(publisher, "own");

        clock.SetAhead(TimeSpan.FromSeconds(90));
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "own");

        Assert.Equal("resumed own", Assert.Single(_flow.Calls));
    }

    [Fact]
    public async Task AWaiterWhosePubSubConnectionBreaksTwice_HasTheWholeGraceBothTimes()
    {
        // In between it gets no message and nobody asks for it. What tells that the first outage is over is the
        // client, which reports its pub/sub connection as restored.
        var clock = new SettableClock();
        await using var user = await RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var provider = BuildProvider(multiplexer, out var prefix, clock);
        await using var waiter = await CreateWaiterAsync(provider, "own");
        await TakeTheSubscriptionAwayAsync(user, provider, "own");

        var restored = new ConcurrentDictionary<ConnectionType, bool>();
        multiplexer.ConnectionRestored += (_, e) => restored[e.ConnectionType] = true;
        await user.SetAsync("+subscribe");
        await user.KillAsync();
        await PollUntilAsync(
            async () => restored.Count == 2 && await user.CountSubscribersAsync($"{prefix}:response:own") == 1,
            "the client did not come back");

        clock.SetAhead(TimeSpan.FromMinutes(10));
        await user.SetAsync("-subscribe");
        await user.KillAsync("TYPE", "pubsub");
        await PollUntilAsync(async () => await user.CountSubscribersAsync($"{prefix}:response:own") == 0, "the subscription survived the kill");

        await AssertHeldUpAsync(provider.GetRequiredService<IAsyncResponsePublisher>(), "own");
        Assert.Empty(_flow.Calls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWaiterWhoseSubscriptionTheApplicationEnds_IsRecoveredAtOnce(bool withAllOthers)
    {
        // The way the sample application simulates a crash. Waiter and publisher are one process, and the
        // client never subscribes again.
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var provider = BuildProvider(multiplexer, out var prefix);
        await using var waiter = await CreateWaiterAsync(provider, "ended");

        if (withAllOthers)
            await multiplexer.GetSubscriber().UnsubscribeAllAsync();
        else
            await multiplexer.GetSubscriber().UnsubscribeAsync(RedisChannel.Literal($"{prefix}:response:ended"));
        await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, "ended");

        Assert.Equal("resumed ended", Assert.Single(_flow.Calls));
    }

    // ---------------------------------------------------------------- the publisher's own connection is gone

    [Fact]
    public async Task AResponseThatWaitedForTheConnection_IsNotTakenForDelivered_WhileSomebodyListensByPattern()
    {
        // The publisher's user is switched off for a moment, so its client cannot come back. It keeps the
        // PUBLISH and sends it once it may sign in again, and the observer is the only one to hear it.
        var clock = new SettableClock();
        await using var observer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await observer.GetSubscriber().SubscribeAsync(RedisChannel.Pattern("*"), static (_, _) => { });
        await using var user = await RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all");
        user.Options.AsyncTimeout = user.Options.SyncTimeout = 20_000;
        user.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(200);
        user.Options.ReconnectRetryPolicy = new LinearRetry(200);
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var provider = BuildProvider(multiplexer, out _, clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        await ArmAsync(provider, "lost");

        await user.SetAsync("off");
        await user.KillAsync();
        await PollUntilAsync(() => Task.FromResult(!multiplexer.IsConnected), "the publisher kept its connection");
        var publish = publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "lost");
        await user.SetAsync("on");

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
        Assert.Empty(_flow.Calls);

        // The transport delivers it again. After an outage a missing waiter is believed only when the grace
        // is over, and it starts when the client reports that it is back.
        await PollUntilAsync(
            async () =>
            {
                clock.SetAhead(TimeSpan.FromSeconds(90));
                try
                {
                    await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "lost");
                    return true;
                }
                catch (RecoveryStateUnconfirmedException)
                {
                    return false;
                }
            },
            "the response was never recovered");
        Assert.Equal("resumed lost", Assert.Single(_flow.Calls));
    }

    // ---------------------------------------------------------------- what a registration costs

    [Fact]
    public async Task AWaitWithAnIdOfItsOwn_NeverSendsATransaction()
    {
        // The client holds its only writer until the server has answered a transaction's condition, and every
        // other command of the application waits behind it.
        var profile = new ProfilingSession();
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var provider = BuildProvider(multiplexer, out var prefix);
        var store = provider.GetRequiredService<IRecoveryStateStore>();
        var registration = Registration("alone");
        multiplexer.RegisterProfiler(() => profile);

        await store.SaveAsync("alone", registration, TimeSpan.FromMinutes(2));
        var timeToLive = await multiplexer.GetDatabase().KeyTimeToLiveAsync($"{prefix}:recovery:alone");
        Assert.Equal(registration.RegistrationId, Assert.Single(await store.GetAllAsync("alone")).RegistrationId);
        Assert.True(await store.TryDeleteAsync("alone", registration.RegistrationId));

        var commands = profile.FinishProfiling().Select(static command => command.Command).ToList();
        Assert.DoesNotContain(commands, static command => command is "WATCH" or "MULTI" or "EXEC");
        Assert.NotNull(timeToLive);
        Assert.InRange(timeToLive.Value, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(2));
        Assert.False(await multiplexer.GetDatabase().KeyExistsAsync($"{prefix}:recovery:alone"));
    }

    [Fact]
    public async Task AUserWithoutScripts_StillRemovesItsRegistrations()
    {
        // A server without scripting, or an ACL that forbids it.
        await using var user = await RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all", "-@scripting");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var provider = BuildProvider(multiplexer, out var prefix);
        var store = provider.GetRequiredService<IRecoveryStateStore>();

        for (var i = 0; i < 3; i++)
        {
            var registration = Registration("no-scripts");
            await store.SaveAsync("no-scripts", registration, TimeSpan.FromMinutes(2));
            Assert.True(await store.TryDeleteAsync("no-scripts", registration.RegistrationId));
            Assert.False(await multiplexer.GetDatabase().KeyExistsAsync($"{prefix}:recovery:no-scripts"));
        }
    }

    // ---------------------------------------------------------------- a cluster

    [Fact]
    public async Task ACluster_BehindAnOrdinaryConnectionString_IsScanned()
    {
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(await PrepareClusterAsync(fixture));
        await using var provider = BuildProvider(multiplexer);
        var registration = Registration("sharded");
        await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync("sharded", registration, TimeSpan.FromMinutes(2));

        var scanned = new List<Guid>();
        await foreach (var state in provider.GetRequiredService<IRecoveryStateScanner>().ScanAsync())
            scanned.Add(state.RegistrationId);

        Assert.Equal(registration.RegistrationId, Assert.Single(scanned));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the way a transport delivers it
    public async Task ALostResponse_ReachesItsCallback_WhileTheClusterClientListsADeadNode(bool throughTheIngress)
    {
        // Nothing listens on port 1. The client lists it for good, not connected and taken for a primary,
        // like the old primary that a failover leaves behind.
        var options = ConfigurationOptions.Parse(await PrepareClusterAsync(fixture));
        options.EndPoints.Add("127.0.0.1", 1);
        options.AbortOnConnectFail = false;
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(options);
        Assert.Contains(multiplexer.GetEndPoints(), endPoint => multiplexer.GetServer(endPoint) is { IsConnected: false, IsReplica: false });
        await using var provider = BuildProvider(multiplexer);
        await ArmAsync(provider, "lost");

        if (throughTheIngress)
            await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("""{"Status":2}""", "lost");
        else
            await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, "lost");

        Assert.Equal("resumed lost", Assert.Single(_flow.Calls));
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync("lost"));
    }

    [Fact]
    public async Task InACluster_AWaiterBesideAPatternSubscriber_IsStillTheOneThatCounts()
    {
        var connectionString = await PrepareClusterAsync(fixture) + ",channelPrefix=tenant-1:";
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(connectionString);
        await using var observer = await ConnectionMultiplexer.ConnectAsync(connectionString);
        await observer.GetSubscriber().SubscribeAsync(RedisChannel.Pattern("*"), static (_, _) => { });
        await using var provider = BuildProvider(multiplexer);
        await ArmAsync(provider, "lost");
        var seen = 0;
        await using var waiter = await provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter<OperationResult>(
            "live",
            _ =>
            {
                Interlocked.Increment(ref seen);
                return new ValueTask<bool>(true);
            },
            TimeSpan.FromMinutes(1));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();

        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "live");
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "lost");

        await waiter.ResponseTask.WaitAsync(HangGuard);
        Assert.Equal(1, Volatile.Read(ref seen));
        Assert.Equal("resumed lost", Assert.Single(_flow.Calls));
    }

    // ---------------------------------------------------------------- the transport

    [Fact]
    public async Task ACopyThatIsWrittenAgain_IsThereOnce_AndTheDeadLetterStreamStaysBounded()
    {
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = multiplexer.GetDatabase();
        var stream = "r69-" + Guid.NewGuid().ToString("N");
        var markers = Enumerable.Range(0, 4).Select(i => (RedisKey)$"{{{stream}}}:publish:{i}").ToArray();
        var adapter = new RedisStreamDatabaseAdapter(redis, HangGuard);
        try
        {
            for (var i = 0; i < markers.Length; i++)
            {
                NameValueEntry[] copy = [new("messageId", i), new("payload", $"\"{i}\" ~ é")];
                Assert.False((await AddAsync(markers[i], copy)).IsNull);
                Assert.True((await AddAsync(markers[i], copy)).IsNull);
            }

            var entries = await redis.StreamRangeAsync(stream);
            Assert.Equal(["2", "3"], entries.Select(static entry => entry["messageId"].ToString()));
            Assert.Equal("\"3\" ~ é", entries[1]["payload"].ToString());
            Assert.InRange((await redis.KeyTimeToLiveAsync(markers[0]))!.Value, TimeSpan.Zero, TimeSpan.FromMinutes(1));
        }
        finally
        {
            await redis.KeyDeleteAsync([stream, .. markers]);
        }

        Task<RedisValue> AddAsync(RedisKey marker, NameValueEntry[] copy)
            => adapter.StreamAddTrimmedOnceAsync(stream, marker, TimeSpan.FromMinutes(1), copy, maxLength: 2, useApproximateMaxLength: false, CancellationToken.None);
    }

    [Fact]
    public async Task AFullWorkerStream_IsWorkedOff_WhenEachOfItsJobsEnqueuesAnother()
    {
        // Three jobs fill the stream, and none gives up its place before the next one is enqueued.
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = multiplexer.GetDatabase();
        var prefix = "r69-" + Guid.NewGuid().ToString("N");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IConnectionMultiplexer>(multiplexer);
        services.AddSingleton<FollowUpJobs>();
        services.AddSingleton<IRound69RedisJobs>(static provider => provider.GetRequiredService<FollowUpJobs>());
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithRedisTransport(options =>
            {
                options.KeyPrefix = prefix;
                options.StreamMaxLength = 3;
                options.PublishMaxAttempts = 1;
            });
        await using var provider = services.BuildServiceProvider();
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        for (var i = 0; i < 3; i++)
        {
            var job = i;
            await builder.EnqueueWorkerAsync<IRound69RedisJobs>(jobs => jobs.RunAsync(job, true));
        }

        await Assert.ThrowsAsync<RedisServerException>(() => builder.EnqueueWorkerAsync<IRound69RedisJobs>(jobs => jobs.RunAsync(3, false)));

        var hosted = provider.GetServices<IHostedService>().ToList();
        try
        {
            foreach (var service in hosted)
                await service.StartAsync(CancellationToken.None);

            await provider.GetRequiredService<FollowUpJobs>().AllSixEnded.WaitAsync(HangGuard);
            await PollUntilAsync(async () => await redis.StreamLengthAsync($"{prefix}:transport:worker") == 0, "a job was not settled");
            Assert.False(await redis.KeyExistsAsync($"{prefix}:transport:deadletter"));
        }
        finally
        {
            hosted.Reverse();
            foreach (var service in hosted)
                await service.StopAsync(CancellationToken.None);
            await redis.KeyDeleteAsync([$"{prefix}:transport:worker", $"{prefix}:transport:response", $"{prefix}:transport:deadletter"]);
        }
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>
    /// Gives the batch's cluster node every slot, and the address it can be reached at from here: the
    /// container cannot know the port it is mapped to, and the client goes by what the node announces.
    /// </summary>
    internal static async Task<string> PrepareClusterAsync(IntegrationFixture fixture)
    {
        var endPoint = fixture.RedisClusterEndPoint;
        var port = int.Parse(endPoint[(endPoint.LastIndexOf(':') + 1)..], CultureInfo.InvariantCulture);
        await PollUntilAsync(
            async () =>
            {
                try
                {
                    await using var admin = await ConnectionMultiplexer.ConnectAsync($"{endPoint},allowAdmin=true,connectTimeout=5000");
                    var node = admin.GetServer(endPoint);
                    await node.ExecuteAsync("CONFIG", "SET", "cluster-announce-ip", "127.0.0.1");
                    await node.ExecuteAsync("CONFIG", "SET", "cluster-announce-port", port);
                    if (((string?)await node.ExecuteAsync("CLUSTER", "INFO"))!.Contains("cluster_slots_assigned:0", StringComparison.Ordinal))
                        await node.ExecuteAsync("CLUSTER", "ADDSLOTSRANGE", 0, 16383);
                    return ((string?)await node.ExecuteAsync("CLUSTER", "INFO"))!.Contains("cluster_state:ok", StringComparison.Ordinal);
                }
                catch (RedisException)
                {
                    return false; // the container is still starting
                }
            },
            "the one-node cluster never got ready");
        return endPoint;
    }

    private ServiceProvider BuildProvider(IConnectionMultiplexer multiplexer) => BuildProvider(multiplexer, out _);

    private ServiceProvider BuildProvider(IConnectionMultiplexer multiplexer, out string keyPrefix, TimeProvider? clock = null)
    {
        var prefix = keyPrefix = "r69-" + Guid.NewGuid().ToString("N");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(multiplexer);
        services.AddSingleton(clock ?? TimeProvider.System);
        services.AddSingleton<IRound69RedisFlow>(_flow);
        services.AddAsyncResponse().WithRedisChannel(options => options.KeyPrefix = prefix);
        return services.BuildServiceProvider();
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(IServiceProvider provider, string correlationId)
        => provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<OperationResult>(
            correlationId,
            Callback(nameof(IRound69RedisFlow.ResumeAsync), PlaceholderType.Payload),
            Callback(nameof(IRound69RedisFlow.FailAsync), PlaceholderType.Exception),
            timeout: TimeSpan.FromHours(1));

    /// <summary>
    /// A publish now asks again and again who is live, instead of running a callback. After two seconds the caller gives it up.
    /// </summary>
    private static async Task AssertHeldUpAsync(IAsyncResponsePublisher publisher, string correlationId)
    {
        using var enough = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId, enough.Token));
    }

    /// <summary>
    /// Closes the pub/sub connection of the user's client, which may not subscribe any more, and waits until that is back:
    /// it gives a missing waiter its whole grace again, and must not do so after the test has moved the clock.
    /// </summary>
    private static async Task TakeTheSubscriptionAwayAsync(RedisUser user, IServiceProvider provider, string correlationId)
    {
        var probe = provider.GetRequiredService<IActiveSubscriberProbe>();
        Assert.Equal(1, await probe.CountActiveSubscribersAsync(correlationId));
        var isBack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        provider.GetRequiredService<IConnectionMultiplexer>().ConnectionRestored += (_, e) =>
        {
            if (e.ConnectionType == ConnectionType.Subscription)
                isBack.TrySetResult();
        };

        await user.SetAsync("-subscribe");
        await user.KillAsync("TYPE", "pubsub");
        await isBack.Task.WaitAsync(HangGuard);
        await PollUntilAsync(async () => await probe.CountActiveSubscribersAsync(correlationId) <= 0, "the subscription survived the kill");
    }

    /// <summary>Leaves the registration of a waiter that has died.</summary>
    private static async Task ArmAsync(IServiceProvider provider, string correlationId)
    {
        var registration = Registration(correlationId);
        registration.ResumeCallback = Callback(nameof(IRound69RedisFlow.ResumeAsync), PlaceholderType.Payload);
        registration.FailureCallback = Callback(nameof(IRound69RedisFlow.FailAsync), PlaceholderType.Exception);
        await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(correlationId, registration, TimeSpan.FromDays(1));
    }

    private static RecoveryState Registration(string correlationId) => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = correlationId,
        PayloadTypeFullName = typeof(OperationResult).FullName,
        RegisteredAtUtc = DateTime.UtcNow
    };

    private static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IRound69RedisFlow).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
    };

    internal static async Task PollUntilAsync(Func<Task<bool>> condition, string failure)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail(failure);
            await Task.Delay(100);
        }
    }

    /// <summary>A Redis user of the test's own, whose rights it can change while a client is signed in.</summary>
    internal sealed class RedisUser : IAsyncDisposable
    {
        private readonly ConnectionMultiplexer _admin;
        private readonly string _name = "r69-" + Guid.NewGuid().ToString("N");

        private RedisUser(ConnectionMultiplexer admin, ConfigurationOptions options)
        {
            _admin = admin;
            Options = options;
            Options.User = _name;
            Options.Password = Guid.NewGuid().ToString("N");
        }

        /// <summary>Signs a client in as this user.</summary>
        public ConfigurationOptions Options { get; }

        private IServer Server => _admin.GetServer(_admin.GetEndPoints()[0]);

        public static async Task<RedisUser> CreateAsync(string connectionString, params object[] rights)
        {
            var options = ConfigurationOptions.Parse(connectionString);
            options.AllowAdmin = true;
            var user = new RedisUser(await ConnectionMultiplexer.ConnectAsync(options), ConfigurationOptions.Parse(connectionString));
            await user.SetAsync(["on", ">" + user.Options.Password, "~*", "&*", .. rights]);
            return user;
        }

        /// <summary>Applies the rules on top of those the user has.</summary>
        public Task SetAsync(params object[] rules) => Server.ExecuteAsync("ACL", ["SETUSER", _name, .. rules]);

        /// <summary>How many clients are subscribed to the channel, asked past the channel under test.</summary>
        public Task<long> CountSubscribersAsync(string channel) => Server.SubscriptionSubscriberCountAsync(RedisChannel.Literal(channel));

        /// <summary>Closes the user's connections, or those that match the filter.</summary>
        public Task KillAsync(params object[] filter) => Server.ExecuteAsync("CLIENT", ["KILL", "USER", _name, .. filter]);

        public async ValueTask DisposeAsync()
        {
            await Server.ExecuteAsync("ACL", "DELUSER", _name);
            await _admin.DisposeAsync();
        }
    }

    /// <summary>The system clock, which can be set ahead. Timers keep running in real time.</summary>
    private sealed class SettableClock : TimeProvider
    {
        private long _ticksAhead;

        public void SetAhead(TimeSpan by) => Interlocked.Add(ref _ticksAhead, by.Ticks);

        public override DateTimeOffset GetUtcNow() => base.GetUtcNow() + Ahead;

        public override long GetTimestamp() => base.GetTimestamp() + (long)(Ahead.TotalSeconds * TimestampFrequency);

        private TimeSpan Ahead => TimeSpan.FromTicks(Interlocked.Read(ref _ticksAhead));
    }

    /// <summary>Jobs of which the first three each enqueue another one before they end.</summary>
    private sealed class FollowUpJobs(IServiceProvider _services) : IRound69RedisJobs
    {
        private readonly TaskCompletionSource _allSixEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _ended;

        /// <summary>Fails as soon as a job cannot enqueue its follow-up.</summary>
        public Task AllSixEnded => _allSixEnded.Task;

        public async Task RunAsync(int job, bool enqueuesAnother)
        {
            if (enqueuesAnother)
            {
                var next = job + 10;
                try
                {
                    await _services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound69RedisJobs>(jobs => jobs.RunAsync(next, false));
                }
                catch (Exception ex)
                {
                    _allSixEnded.TrySetException(ex);
                    throw;
                }
            }

            if (Interlocked.Increment(ref _ended) == 6)
                _allSixEnded.TrySetResult();
        }
    }

    private sealed class RecordingFlow : IRound69RedisFlow
    {
        public ConcurrentQueue<string> Calls { get; } = new();

        public Task ResumeAsync(OperationResult payload, string correlationId)
        {
            Calls.Enqueue($"resumed {correlationId}");
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception failure, string correlationId)
        {
            Calls.Enqueue($"failed {correlationId}");
            return Task.CompletedTask;
        }
    }
}
