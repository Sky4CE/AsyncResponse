using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Net;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Xunit;
using PublishKind = AsyncResponse.Tests.RedisChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis channel: who counts as a live waiter (a client that listens by pattern does not, a waiter of this
/// very process does), a cluster whose node table the client refuses to read, the replies of a Redis that is
/// failing over, and what a recovery registration costs on the wire and keeps when it is rewritten.
/// </summary>
public sealed class Round69RedisTests : IAsyncDisposable
{
    private const string CorrelationId = "corr";
    private const string ChannelName = "asyncresponse:response:corr";
    private const string RecoveryKey = "asyncresponse:recovery:corr";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly VirtualTimeProvider _clock = new();
    private readonly Mock<IConnectionMultiplexer> _multiplexer = new();
    private readonly Mock<ISubscriber> _subscriber = new();
    private readonly Mock<IRecoveryStateStore> _store = new();
    private IRedisChannelSubscriber _channelSubscriber = new SilentChannelSubscriber();
    private readonly RecoverySpy _spy = new();
    private readonly SemaphoreSlim _progressSeen = new(0);
    private readonly ServiceProvider _services;

    public Round69RedisTests()
    {
        _services = new ServiceCollection().AddSingleton<IRecoverySpy>(_spy).BuildServiceProvider();
        _multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(_subscriber.Object);
        _store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([ArmedRegistration()]);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    // ---------------------------------------------------------------- clients that listen by pattern

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AResponseOnlyAPatternSubscriberHears_GoesToRecovery(PublishKind kind)
    {
        // The waiter is gone and somebody has a Redis GUI open: PUBLISH counts the GUI.
        var channel = CreateChannel(new Node("10.0.0.1") { Patterns = 1 });
        CapturePublishes(reached: 1);

        await PublishAsync(channel, kind);

        Assert.Equal(1, kind is PublishKind.Exception ? _spy.Failures.Count : _spy.ResumedPayloads.Count);
        VerifyDeletes(Times.Once());
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterBesideAPatternSubscriber_GetsTheResponse_AndNobodyAsksForItsRegistration(PublishKind kind)
    {
        var channel = CreateChannel(new Node("10.0.0.1") { Subscribers = 1, Patterns = 1 });
        var published = CapturePublishes(reached: 2);

        await PublishAsync(channel, kind);

        Assert.Single(published);
        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task AWaitThatThisVeryPublishCompletes_IsNotCalledLost()
    {
        // The waiter takes the message, deletes its registration and unsubscribes before the publisher
        // has the reply. Counted only then, it would be missing.
        var node = new Node("10.0.0.1") { Subscribers = 1, Patterns = 1 };
        var channel = CreateChannel(node);
        var published = CapturePublishes(_ =>
        {
            node.Subscribers = 0;
            return Task.FromResult(2L);
        });

        await PublishAsync(channel, PublishKind.Response);

        Assert.Single(published);
        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task AWaiterThatSubscribedJustAhead_IsBelieved_WhenNobodyListensByPattern()
    {
        // Between the count and the publish. Only a waiter can have received the message.
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 1);

        await PublishAsync(channel, PublishKind.Response);

        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task ACountRedisRefuses_LeavesThePublishsOwnAnswer()
    {
        // An ACL without PUBSUB. Refusing every response would break what works today.
        var node = new Node("10.0.0.1") { Patterns = 1 };
        node.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM this user has no permissions to run the 'pubsub|numsub' command"));
        var channel = CreateChannel(node);
        CapturePublishes(reached: 1);

        await PublishAsync(channel, PublishKind.Response);

        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task ACountRedisRefuses_IsNotAskedForWithEveryPublish()
    {
        // Each refusal is an exception, an event on the application's multiplexer and an entry in the ACL log.
        var asked = 0;
        var node = new Node("10.0.0.1");
        node.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns(() =>
            {
                asked++;
                return Task.FromException<long>(new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM this user has no permissions to run the 'pubsub|numsub' command"));
            });
        var channel = CreateChannel(node);
        CapturePublishes(reached: 1);

        for (var i = 0; i < 3; i++)
            await PublishAsync(channel, PublishKind.Response);
        Assert.Equal(1, asked);

        // The operator may have changed the ACL since.
        _clock.Advance(TimeSpan.FromMinutes(5));
        await PublishAsync(channel, PublishKind.Response);
        Assert.Equal(2, asked);
        VerifyLookups(Times.Never());
    }

    // ---------------------------------------------------------------- a publish whose waiters could not be counted

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishThatWaitedForTheConnection_IsNotTakenForDelivered_WhileSomebodyListensByPattern(PublishKind kind)
    {
        // Nobody is connected, so there is nobody to ask for the waiters. The client keeps the PUBLISH and
        // sends it once it is back, and then the GUI is the one that hears it.
        var node = new Node("10.0.0.1") { Patterns = 1 };
        var channel = CreateChannel(node);
        var connected = false;
        _multiplexer.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>()))
            .Returns(() => connected ? node.Server.Object : throw NothingConnected());
        CapturePublishes(reached: 1);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, kind));

        VerifyLookups(Times.Never());

        // The transport delivers the response again.
        connected = true;
        await PublishAsync(channel, kind);
        Assert.Equal(1, kind is PublishKind.Exception ? _spy.Failures.Count : _spy.ResumedPayloads.Count);
    }

    [Fact]
    public async Task APublishThatWaitedForTheConnection_IsBelieved_WhenNobodyListensByPattern()
    {
        // Whoever it reached is subscribed by name.
        var channel = CreateChannel(new Node("10.0.0.1"), new Node("10.0.0.9") { IsConnected = false });
        _multiplexer.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>())).Throws(NothingConnected());
        CapturePublishes(reached: 1);

        await PublishAsync(channel, PublishKind.Response);

        VerifyLookups(Times.Never());
    }

    public static TheoryData<Exception> FaultsThatPass => new()
    {
        new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "gone", null, CommandStatus.Sent),
        new RedisTimeoutException(CommandFlags.None, "no answer in time", CommandStatus.Sent),
        new RedisServerException(RedisErrorKind.Loading, CommandFlags.None, "LOADING Redis is loading the dataset in memory")
    };

    [Theory]
    [MemberData(nameof(FaultsThatPass), DisableDiscoveryEnumeration = true)]
    public async Task ACountThatDidNotGetThrough_IsNoSignOfAWaiter(Exception fault)
    {
        var node = new Node("10.0.0.1") { Patterns = 1 };
        node.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>())).ThrowsAsync(fault);
        var channel = CreateChannel(node);
        CapturePublishes(reached: 1);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response));

        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task APatternSubscriberOnAnotherNodeThanTheCount_DoesNotPassForAWaiter()
    {
        // The slot's owner is out of reach. For each command the client then picks a node of its own
        // choosing: it asked 10.0.0.1 for the waiters and published on 10.0.0.2.
        var table =
            "07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 3 connected 0-5460\n" +
            "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 10.0.0.2:6379@16379 master - 0 1426238316232 2 connected 5461-10922\n" +
            "292f8b365bb7edb5e285caf0b7e6ddc7265d2f4f 10.0.0.9:6379@16379 master,fail? - 1426238316232 1426238316232 1 disconnected 10923-16383\n";
        var counted = new Node("10.0.0.1", ServerType.Cluster);
        counted.RefuseClusterNodes(TableSource.Script, table);
        var channel = CreateChannel(
            counted,
            new Node("10.0.0.2", ServerType.Cluster) { Patterns = 1 },
            new Node("10.0.0.9", ServerType.Cluster) { IsConnected = false });
        CapturePublishes(reached: 1);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response));

        VerifyDeletes(Times.Never());
    }

    /// <summary>What the two tests above take for granted about the client. A version that behaves otherwise fails here.</summary>
    [Fact]
    public async Task AClientWithoutAConnection_NamesNoServer_AndKeepsWhatIsPublished()
    {
        await using var client = await OfflineClientAsync();

        Assert.IsType<InvalidOperationException>(Record.Exception(() => client.GetServer((RedisKey)ChannelName)));

        // It fails when its time in the client's backlog is up, not at once for want of a connection.
        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => client.GetSubscriber().PublishAsync(RedisChannel.Literal(ChannelName), "{}").WaitAsync(HangGuard));
        Assert.Equal(CommandStatus.WaitingInBacklog, failure switch
        {
            RedisConnectionException connection => connection.CommandStatus,
            RedisTimeoutException timeout => timeout.Commandstatus,
            _ => throw failure
        });
    }

    [Fact]
    public async Task AResponseOnlyAPatternSubscriberHears_InsideTheGrace_IsRefused()
    {
        // The same safeguards as after a publish that reached nobody: the waiter's client may still be
        // on its way back after the outage that dropped this process's connection too.
        var node = new Node("10.0.0.1") { Patterns = 1 };
        var channel = CreateChannel(node);
        node.Sockets++;
        CapturePublishes(reached: 1);

        await AssertRefusedInTheEndAsync(channel, PublishKind.Response);

        Assert.Empty(_spy.ResumedPayloads);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task ASecondPublishOnlyAPatternSubscriberHears_StillGoesToRecovery()
    {
        // The waiter sat on a replica when the probe asked, and is gone when the second publish gets there.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true, Patterns = 1, Reached = 1 };
        replica.SubscriberAnswers.Enqueue(1);
        var channel = CreateChannel(primary, replica);
        CapturePublishes(reached: 0);

        await PublishAsync(channel, PublishKind.Response);

        Assert.Single(replica.Published);
        Assert.Single(_spy.ResumedPayloads);
        VerifyDeletes(Times.Once());
    }

    [Fact]
    public async Task APublishByAProcessThatIsSubscribedOnAReplica_IsCountedOnThePrimary()
    {
        // It is sent to the primary, whatever node this process is subscribed to the channel on: a replica
        // would hand the message to its own clients only.
        var primary = new Node("10.0.0.1") { Subscribers = 1, Patterns = 1 };
        var replica = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(primary, replica);
        _subscriber.Setup(s => s.SubscribedEndpoint(It.IsAny<RedisChannel>())).Returns(replica.EndPoint);
        CapturePublishes(reached: 2);

        await PublishAsync(channel, PublishKind.Response);

        VerifyLookups(Times.Never());
    }

    [Fact]
    public async Task TheClientsChannelPrefix_BelongsToTheNameThatIsRouted()
    {
        // In a cluster the client hashes prefix and channel together. Without the prefix the count would be
        // taken on another node, where nobody ever subscribes.
        RedisKey? routedBy = null;
        var node = new Node("10.0.0.1", ServerType.Cluster) { Subscribers = 1 };
        _multiplexer.SetupGet(m => m.Configuration).Returns("10.0.0.1:6379,password=a:b=c,channelPrefix=tenant-1:");
        var channel = CreateChannel(node);
        _multiplexer.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>()))
            .Callback<RedisKey, object?, CommandFlags>((key, _, _) => routedBy = key)
            .Returns(node.Server.Object);
        CapturePublishes(reached: 1);

        await PublishAsync(channel, PublishKind.Response);

        Assert.Equal("tenant-1:" + ChannelName, routedBy?.ToString());
    }

    // ---------------------------------------------------------------- a waiter of this very process

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterOfThisProcess_IsNotTakenForLost_WhileRedisReportsNobody(PublishKind kind)
    {
        // Redis has closed this process's pub/sub connection (its output buffer was full). The command
        // connection never moved, so there is no outage to see: PUBLISH and NUMSUB both say 0.
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromMinutes(5));

        await AssertRefusedInTheEndAsync(channel, kind);

        Assert.False(waiter.ResponseTask.IsCompleted);
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Empty(_spy.Failures);
        VerifyDeletes(Times.Never());
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync(CorrelationId)); // the watchdog leaves it alone as well
    }

    [Fact]
    public async Task OnceTheWaitHasEnded_AZeroIsConclusiveAgain()
    {
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromMinutes(5));

        await waiter.DisposeAsync();

        Assert.Equal(0, await channel.CountActiveSubscribersAsync(CorrelationId));
        await PublishAsync(channel, PublishKind.Response);
        Assert.Single(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task AWaitThatKeepsItsRegistration_StopsCountingAsAWaiter()
    {
        // Its host is stopping, and later responses are meant for the registration it leaves behind.
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromMinutes(5));

        await ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync();
        await PublishAsync(channel, PublishKind.Response);

        Assert.Single(_spy.ResumedPayloads);
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterWhoseSubscriptionTheApplicationEnds_IsLost(PublishKind kind)
    {
        // The real client, without a server. It would subscribe again by itself as soon as it gets there,
        // until somebody ends the subscription on the multiplexer that the application shares with us.
        await using var client = await OfflineClientAsync();
        var channel = CreateChannelOver(client, new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromDays(7));

        await AssertHeldUpAsync(channel, kind);

        client.GetSubscriber().UnsubscribeAll(CommandFlags.FireAndForget);
        await PublishAsync(channel, kind);

        Assert.Equal(1, kind is PublishKind.Exception ? _spy.Failures.Count : _spy.ResumedPayloads.Count);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync(CorrelationId));
    }

    [Fact]
    public async Task AnEndedSubscription_DoesNotSpeakForAWaiterThatCameAfterIt()
    {
        await using var client = await OfflineClientAsync();
        var channel = CreateChannelOver(client, new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        await using var ended = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromDays(7));
        await client.GetSubscriber().UnsubscribeAsync(RedisChannel.Literal(ChannelName), flags: CommandFlags.FireAndForget);
        var later = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromDays(7));

        await AssertHeldUpAsync(channel);

        await later.DisposeAsync();
        await PublishAsync(channel, PublishKind.Response);
        Assert.Single(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task AWaiterThatRedisNeverKnowsAgain_IsLostOnceTheGraceIsOver()
    {
        // This process may no longer subscribe, say: the client is refused once and does not ask again,
        // and the subscription does not end either. The wait could go on for days.
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>(CorrelationId, timeout: TimeSpan.FromDays(7));
        await AssertHeldUpAsync(channel);

        _clock.Advance(TimeSpan.FromSeconds(89));
        await AssertHeldUpAsync(channel);

        _clock.Advance(TimeSpan.FromSeconds(1));
        await PublishAsync(channel, PublishKind.Response);
        Assert.Single(_spy.ResumedPayloads);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync(CorrelationId));
    }

    /// <summary>What tells between two outages of the pub/sub connection that the first one is over.</summary>
    public enum Sign
    {
        /// <summary>The waiter gets a progress message.</summary>
        Message,

        /// <summary>A probe finds it subscribed.</summary>
        Probe,

        /// <summary>The client reports the connection as restored. It subscribes again at that moment.</summary>
        Reconnect
    }

    [Theory]
    [InlineData(Sign.Message)]
    [InlineData(Sign.Probe)]
    [InlineData(Sign.Reconnect)]
    public async Task AWaiterThatWasThereInBetween_HasTheWholeGraceAgain(Sign sign)
    {
        // Two short outages, two minutes apart.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        CapturePublishes(reached: 0);
        await using var waiter = await WaitForCompletionAsync(channel);
        await AssertHeldUpAsync(channel);

        _clock.Advance(TimeSpan.FromMinutes(1));
        await GiveAsync(sign, channel, node);

        _clock.Advance(TimeSpan.FromMinutes(1));
        await AssertHeldUpAsync(channel);
    }

    [Fact]
    public async Task AfterASignOfTheWaiter_TheNextReconnectCountsAgain()
    {
        // Three short outages of a long wait, each at a bad moment.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        CapturePublishes(reached: 0);
        await using var waiter = await WaitForCompletionAsync(channel);
        await AssertHeldUpAsync(channel);
        await GiveAsync(Sign.Reconnect, channel, node);
        await GiveAsync(Sign.Message, channel, node);

        _clock.Advance(TimeSpan.FromMinutes(10));
        await AssertHeldUpAsync(channel);
        await GiveAsync(Sign.Reconnect, channel, node);

        _clock.Advance(TimeSpan.FromMinutes(10));
        await AssertHeldUpAsync(channel);
    }

    [Fact]
    public async Task AClientThatIsRefusedWhenItReconnects_LosesItsWaiterOnceTheGraceIsOver()
    {
        // The connection is back, but the ACL no longer allows the subscription.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        CapturePublishes(reached: 0);
        await using var waiter = await WaitForCompletionAsync(channel);
        await AssertHeldUpAsync(channel);
        await GiveAsync(Sign.Reconnect, channel, node);
        _clock.Advance(TimeSpan.FromSeconds(10));
        await AssertHeldUpAsync(channel);

        _clock.Advance(TimeSpan.FromSeconds(89));
        await AssertHeldUpAsync(channel);

        _clock.Advance(TimeSpan.FromSeconds(1));
        await PublishAsync(channel, PublishKind.Response);
        Assert.Single(_spy.ResumedPayloads);
    }

    [Fact]
    public async Task AClientThatIsRefusedAtEveryReconnect_DoesNotHoldItsResponsesUpForEver()
    {
        // Without a subscription the connection is idle, and a Redis with a short 'timeout' closes it again
        // and again. Each time the client reports it as restored.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        CapturePublishes(reached: 0);
        await using var waiter = await WaitForCompletionAsync(channel);

        for (var i = 0; i < 3; i++)
        {
            await AssertHeldUpAsync(channel);
            _clock.Advance(TimeSpan.FromSeconds(45));
            await GiveAsync(Sign.Reconnect, channel, node);
        }

        await PublishAsync(channel, PublishKind.Response);
        Assert.Single(_spy.ResumedPayloads);
    }

    /// <summary>A long wait that progress messages do not end. It counts those it has looked at.</summary>
    private Task<IAsyncResponseWaiter<OperationResult>> WaitForCompletionAsync(RedisAsyncResponseChannel channel)
        => channel.CreateResponseWaiter<OperationResult>(
            CorrelationId,
            payload =>
            {
                if (payload.Status is OperationStatus.Completed)
                    return new ValueTask<bool>(true);

                _progressSeen.Release();
                return new ValueTask<bool>(false);
            },
            TimeSpan.FromDays(7));

    /// <summary>A publish now goes on asking who is live, and runs no callback. The caller gives it up, so no time passes on the clock.</summary>
    private async Task AssertHeldUpAsync(RedisAsyncResponseChannel channel, PublishKind kind = PublishKind.Response)
    {
        using var caller = new CancellationTokenSource();
        var publish = PublishAsync(channel, kind, caller.Token);
        await RedisClock.WaitForAPauseAsync(_clock, publish);
        Assert.False(publish.IsCompleted, "The publish did not wait.");
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish.WaitAsync(HangGuard));
        Assert.Empty(_spy.ResumedPayloads);
        Assert.Empty(_spy.Failures);
    }

    /// <summary>A publish asks for as long as it may, and is refused then.</summary>
    private async Task AssertRefusedInTheEndAsync(RedisAsyncResponseChannel channel, PublishKind kind)
    {
        var publish = PublishAsync(channel, kind);
        await RedisClock.RunToTheEndAsync(_clock, publish);
        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);
    }

    private async Task GiveAsync(Sign sign, RedisAsyncResponseChannel channel, Node node)
    {
        switch (sign)
        {
            case Sign.Message:
                await ((SilentChannelSubscriber)_channelSubscriber).OnMessage!(
                    RedisChannel.Literal(ChannelName),
                    AsyncResponseEnvelopeJson.Serialize(new AsyncResponseEnvelope<OperationResult> { Success = true, Payload = new OperationResult { Status = OperationStatus.Running } }));
                Assert.True(await _progressSeen.WaitAsync(HangGuard), "the waiter did not take the message for progress");
                break;
            case Sign.Probe:
                node.Subscribers = 1;
                Assert.Equal(1, await channel.CountActiveSubscribersAsync(CorrelationId));
                node.Subscribers = 0;
                break;
            default:
                _multiplexer.Raise(
                    m => m.ConnectionRestored += null,
                    new ConnectionFailedEventArgs(_multiplexer.Object, node.EndPoint, ConnectionType.Subscription, ConnectionFailureType.None, null!, "pub/sub"));
                break;
        }
    }

    // ---------------------------------------------------------------- the node table of a cluster

    // 10.0.0.9 is what a failover leaves behind for as long as the cluster lists it: a dead node without slots.
    private const string TableWithADeadNode =
        "07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 3 connected 0-8191\n" +
        "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 10.0.0.2:6379@16379 master - 0 1426238316232 2 connected 8192-16383\n" +
        "292f8b365bb7edb5e285caf0b7e6ddc7265d2f4f 10.0.0.9:6379@16379 master,fail - 1426238316232 1426238316232 1 disconnected\n";

    /// <summary>How a node table can still be had when the client refuses to send CLUSTER NODES.</summary>
    public enum TableSource
    {
        /// <summary>A script asks for it on the server.</summary>
        Script,

        /// <summary>The server runs no scripts; the client knows the topology it routes by.</summary>
        ClientsTopology
    }

    [Fact]
    public async Task TheNodeTable_ThatARealClientRefusesToRead_IsUnknown_NotAnException()
    {
        // Nothing listens there, and nothing has to: the client refuses the command before it looks for a
        // connection. The script it lets through, which then fails for want of one.
        await using var multiplexer = await OfflineClientAsync();
        var server = multiplexer.GetServer(multiplexer.GetEndPoints()[0]);
        await Assert.ThrowsAsync<RedisCommandException>(() => server.ClusterNodesRawAsync());
        Assert.IsNotType<RedisCommandException>(await Assert.ThrowsAnyAsync<Exception>(() => server.ExecuteAsync("EVAL", RedisClusterNodeTable.NodesScript, 0)));

        Assert.Null(await RedisClusterNodeTable.TryReadAsync(server, NullLogger.Instance).WaitAsync(HangGuard));
    }

    [Theory]
    [InlineData(TableSource.Script)]
    [InlineData(TableSource.ClientsTopology)]
    public async Task AScan_FindsEveryShard_WhenTheClientRefusesClusterNodes(TableSource source)
    {
        // A promoted node that the client still takes for a replica: only the table says that it is a shard.
        var shardA = new Node("10.0.0.1", ServerType.Cluster) { RecoveryKeys = ["asyncresponse:recovery:a"] };
        var shardB = new Node("10.0.0.2", ServerType.Cluster) { IsReplica = true, RecoveryKeys = ["asyncresponse:recovery:b"] };
        shardA.RefuseClusterNodes(source, TableWithADeadNode);
        var dead = new Node("10.0.0.9", ServerType.Cluster) { IsConnected = false };

        Assert.Equal(["a", "b"], await ScanAsync(shardA, shardB, dead));
    }

    [Fact]
    public async Task AScanOfAHealthyCluster_NeedsNoNodeTable()
    {
        // Nothing tells the table: the client refuses the command, the server the script.
        var node = new Node("10.0.0.1", ServerType.Cluster) { RecoveryKeys = ["asyncresponse:recovery:a"] };
        node.RefuseClusterNodes();

        Assert.Equal(["a"], await ScanAsync(node));
    }

    [Theory]
    [InlineData(TableSource.Script, PublishKind.Response)]
    [InlineData(TableSource.Script, PublishKind.RawJson)]
    [InlineData(TableSource.Script, PublishKind.Exception)]
    [InlineData(TableSource.ClientsTopology, PublishKind.Response)]
    public async Task ALostResponse_ReachesItsCallback_WhileTheClusterListsADeadNode(TableSource source, PublishKind kind)
    {
        var shardA = new Node("10.0.0.1", ServerType.Cluster);
        shardA.RefuseClusterNodes(source, TableWithADeadNode);
        var channel = CreateChannel(shardA, new Node("10.0.0.2", ServerType.Cluster), new Node("10.0.0.9", ServerType.Cluster) { IsConnected = false });
        CapturePublishes(reached: 0);

        await PublishAsync(channel, kind);

        Assert.Equal(1, kind is PublishKind.Exception ? _spy.Failures.Count : _spy.ResumedPayloads.Count);
        VerifyDeletes(Times.Once());
    }

    [Fact]
    public async Task ATopologyThatLacksASlotOwner_ExcusesNobody()
    {
        // The client leaves failed nodes out of what it keeps, so a dead shard shows only as slots that
        // nobody has. A waiter can still be subscribed there.
        var shardA = new Node("10.0.0.1", ServerType.Cluster);
        shardA.RefuseClusterNodes(
            TableSource.ClientsTopology,
            "07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 3 connected 0-8191\n" +
            "292f8b365bb7edb5e285caf0b7e6ddc7265d2f4f 10.0.0.9:6379@16379 master,fail - 1426238316232 1426238316232 1 disconnected 8192-16383\n");
        var channel = CreateChannel(shardA, new Node("10.0.0.9", ServerType.Cluster) { IsConnected = false });
        CapturePublishes(reached: 0);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response));

        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task WhateverTheProbeRunsInto_LeavesTheZeroUnknown()
    {
        // Escalated as the response's failure, it would reach a waiter that has re-attached meanwhile.
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(reached: 0);
        var fault = new InvalidCastException("not a Redis exception");
        _multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Throws(fault);

        var refusal = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response));

        Assert.Same(fault, refusal.InnerException);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync(CorrelationId));
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData("10.0.0.2:6379@16379,node-2.internal")]
    [InlineData("10.0.0.2:6379@16379,node-2.internal,shard-id=69bc080733d1355567173199cff4a6a039a2f024")]
    public void ANodesHostName_EndsWhereTheNextFieldBegins(string address)
    {
        var node = Assert.Single(RedisClusterNodeTable.Parse($"67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 {address} master - 0 0 2 connected 0-16383"));

        Assert.True(RedisClusterNodeTable.IsSameNode(node, new DnsEndPoint("node-2.internal", 6379)));
        Assert.True(RedisClusterNodeTable.IsSameNode(node, new IPEndPoint(IPAddress.Parse("10.0.0.2"), 6379)));
    }

    // ---------------------------------------------------------------- replies of a Redis that is failing over

    public static TheoryData<RedisErrorKind, string> OutageReplies => new()
    {
        { RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory" },
        { RedisErrorKind.ClusterDown, "CLUSTERDOWN The cluster is down" },
        { RedisErrorKind.MasterDown, "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'." },
        { RedisErrorKind.TryAgain, "TRYAGAIN Multiple keys request during rehashing of slot" },
        { RedisErrorKind.Busy, "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE." },
        { RedisErrorKind.ReadOnly, "READONLY You can't write against a read only replica." }
    };

    [Theory]
    [MemberData(nameof(OutageReplies))]
    public async Task AResponseWhoseRegistrationsAFailingOverRedisWillNotRead_GoesBackToTheTransport(RedisErrorKind kind, string reply)
    {
        // The publish gets through and counts nobody; the read is refused for all four attempts, and the
        // waiter is back right after them. The ingress must not tell it that the response has failed.
        var refusal = new RedisServerException(kind, CommandFlags.None, reply);
        var database = new Mock<IDatabase>();
        database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).ThrowsAsync(refusal);
        var channel = CreateChannel(StoreOver(database), new Node("10.0.0.1"));
        var published = CapturePublishes(attempt => Task.FromResult(attempt <= 4 ? 0L : 1L));

        Assert.Same(refusal, await Assert.ThrowsAnyAsync<Exception>(() => DeliverThroughTheIngressAsync(channel)));

        Assert.Equal(4, published.Count);
        Assert.All(published, static envelope => Assert.True(Success(envelope)));
    }

    [Theory]
    [MemberData(nameof(OutageReplies))]
    public async Task APublishAFailingOverRedisRefuses_IsMarkedAsAnOutage(RedisErrorKind kind, string reply)
    {
        var refusal = new RedisServerException(kind, CommandFlags.None, reply);
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(_ => Task.FromException<long>(refusal));

        foreach (var publish in Enum.GetValues<PublishKind>())
        {
            refusal.Data.Clear();
            Assert.Same(refusal, await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(channel, publish)));
            Assert.True(ChannelOutage.IsMarked(refusal));
        }
    }

    [Fact]
    public async Task AReplyThatIsNoOutage_KeepsItsOldEnding()
    {
        var refusal = new RedisServerException(RedisErrorKind.WrongType, CommandFlags.None, "WRONGTYPE Operation against a key holding the wrong kind of value");
        var channel = CreateChannel(new Node("10.0.0.1"));
        CapturePublishes(_ => Task.FromException<long>(refusal));

        await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(channel, PublishKind.Response));

        Assert.False(ChannelOutage.IsMarked(refusal));
    }

    // ---------------------------------------------------------------- what a registration costs

    [Fact]
    public async Task TheFirstRegistrationOfAnId_IsOneCommand()
    {
        // A conditional transaction blocks the application's shared connection for a whole round trip.
        var redis = new OneKeyRedis();
        var store = StoreOver(redis);
        var registration = Registration();

        await store.SaveAsync(CorrelationId, registration, TimeSpan.FromMinutes(3));

        Assert.Equal(["SET EX 180 NX"], redis.Commands);
        Assert.Equal(Wire((registration, _clock.GetUtcNow() + TimeSpan.FromMinutes(3))), redis.Value.ToString());
    }

    [Fact]
    public async Task ASecondRegistrationOfTheId_IsAddedToTheFirst()
    {
        var redis = new OneKeyRedis();
        var store = StoreOver(redis);
        var first = Registration();
        var second = Registration();
        await store.SaveAsync(CorrelationId, first, TimeSpan.FromMinutes(5));
        redis.Commands.Clear();

        await store.SaveAsync(CorrelationId, second, TimeSpan.FromMinutes(3));

        Assert.Equal(["SET EX 180 NX", "GET", "EXEC SET EX 300"], redis.Commands);
        Assert.Equal(
            Wire((first, _clock.GetUtcNow() + TimeSpan.FromMinutes(5)), (second, _clock.GetUtcNow() + TimeSpan.FromMinutes(3))),
            redis.Value.ToString());
    }

    [Fact]
    public async Task TheOnlyRegistrationOfAnId_IsRemovedWithoutATransaction()
    {
        var redis = new OneKeyRedis();
        var store = StoreOver(redis);
        var registration = Registration();
        await store.SaveAsync(CorrelationId, registration, TimeSpan.FromMinutes(3));
        redis.Commands.Clear();

        Assert.True(await store.TryDeleteAsync(CorrelationId, registration.RegistrationId));

        Assert.Equal(["GET", "EVAL"], redis.Commands);
        Assert.True(redis.Value.IsNull);
    }

    [Fact]
    public async Task ARegistrationAddedMeanwhile_SurvivesTheRemovalOfTheFirst()
    {
        // Between the read that finds one registration and the delete of the whole key.
        var redis = new OneKeyRedis();
        var store = StoreOver(redis);
        var first = Registration();
        var second = Registration();
        await store.SaveAsync(CorrelationId, first, TimeSpan.FromMinutes(3));
        redis.BeforeNextRemoval = () => store.SaveAsync(CorrelationId, second, TimeSpan.FromMinutes(3)).GetAwaiter().GetResult();

        Assert.True(await store.TryDeleteAsync(CorrelationId, first.RegistrationId));

        Assert.Equal(second.RegistrationId, Assert.Single(await store.GetAllAsync(CorrelationId)).RegistrationId);
    }

    [Theory]
    [InlineData(RedisErrorKind.NoPermission, "NOPERM User itest has no permissions to run the 'evalsha' command")]
    [InlineData(RedisErrorKind.NoScript, "NOSCRIPT No matching script. Please use EVAL.")] // EVALSHA is allowed, SCRIPT LOAD is not
    [InlineData(RedisErrorKind.UnknownCommand, "ERR unknown command")] // Garnet, unless it is started with Lua
    [InlineData(null, "This operation has been disabled in the command-map and cannot be used: EVAL")]
    public async Task AServerThatRunsNoScripts_IsAskedOnce_AndATransactionRemoves(RedisErrorKind? kind, string refusal)
    {
        var redis = new OneKeyRedis
        {
            ScriptFault = kind is null ? new RedisCommandException(refusal) : new RedisServerException(kind.Value, CommandFlags.None, refusal)
        };
        var store = StoreOver(redis);

        for (var i = 0; i < 2; i++)
        {
            var registration = Registration();
            await store.SaveAsync(CorrelationId, registration, TimeSpan.FromMinutes(3));
            Assert.True(await store.TryDeleteAsync(CorrelationId, registration.RegistrationId));
            Assert.True(redis.Value.IsNull);
        }

        Assert.Equal(["SET EX 180 NX", "GET", "EVAL", "EXEC DEL", "SET EX 180 NX", "GET", "EXEC DEL"], redis.Commands);
    }

    [Fact]
    public async Task AScriptThatWasRefusedOnce_IsTriedAgainAfterAWhile()
    {
        // The operator gives the user its rights one after the other.
        var redis = new OneKeyRedis
        {
            ScriptFault = new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM User itest has no permissions to run the 'evalsha' command")
        };
        var store = StoreOver(redis);
        await RegisterAndRemoveAsync();
        redis.ScriptFault = null;
        await RegisterAndRemoveAsync();
        Assert.Equal("EXEC DEL", redis.Commands[^1]);

        _clock.Advance(TimeSpan.FromMinutes(5));
        await RegisterAndRemoveAsync();
        Assert.Equal("EVAL", redis.Commands[^1]);

        async Task RegisterAndRemoveAsync()
        {
            var registration = Registration();
            await store.SaveAsync(CorrelationId, registration, TimeSpan.FromMinutes(3));
            Assert.True(await store.TryDeleteAsync(CorrelationId, registration.RegistrationId));
        }
    }

    [Fact]
    public async Task AnOutageDuringTheRemoval_IsNotTakenForAServerWithoutScripts()
    {
        var redis = new OneKeyRedis();
        var store = StoreOver(redis);
        var registration = Registration();
        await store.SaveAsync(CorrelationId, registration, TimeSpan.FromMinutes(3));
        redis.ScriptFault = new RedisServerException(RedisErrorKind.Loading, CommandFlags.None, "LOADING Redis is loading the dataset in memory");

        Assert.Same(redis.ScriptFault, await Assert.ThrowsAsync<RedisServerException>(() => store.TryDeleteAsync(CorrelationId, registration.RegistrationId)));

        redis.ScriptFault = null;
        redis.Commands.Clear();
        Assert.True(await store.TryDeleteAsync(CorrelationId, registration.RegistrationId));
        Assert.Equal(["GET", "EVAL"], redis.Commands);
    }

    [Theory]
    [InlineData("no JSON")]
    [InlineData("{}")]
    [InlineData("""{"Registrations":[{"State":null}]}""")]
    [InlineData("""{"Registrations":[{"State":null,"ExpiresAtUtc":"9999-01-01T00:00:00Z"}]}""")]
    [InlineData("""{"Registrations":[{"State":{"SchemaVersion":99,"RegistrationId":"0b5f0c2e-8f43-4a39-8a37-0d5f3c1b2a10","CorrelationId":"corr"},"ExpiresAtUtc":"9999-01-01T00:00:00Z"}]}""")]
    [InlineData("""{"Registrations":[{"State":{"SchemaVersion":1,"RegistrationId":"0b5f0c2e-8f43-4a39-8a37-0d5f3c1b2a10","CorrelationId":"another"},"ExpiresAtUtc":"9999-01-01T00:00:00Z"}]}""")]
    public async Task ALoggerThatThrows_DoesNotReplaceTheRefusalOfWhatCannotBeRead(string stored)
    {
        // The ingress hands the response back for this refusal, and fails the waiter for anything else.
        var store = StoreOver(new OneKeyRedis { Value = stored }.Database, new ThrowingLogger<RedisRecoveryStateStore>());

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => store.GetAllAsync(CorrelationId));
    }

    // ---------------------------------------------------------------- members a newer version has added

    [Fact]
    public async Task WhatANewerHostWrote_SurvivesTheRewritesOfAnOlderOne()
    {
        // The registrations of an id share one value: whoever adds or removes one writes all of them back.
        var newer = JsonNode.Parse($$"""
            {
              "State": {
                "SchemaVersion": 1,
                "RegistrationId": "{{Guid.NewGuid()}}",
                "ResumeCallback": {
                  "ServiceInterfaceFullName": "Acme.IOrders",
                  "MethodName": "ResumeAsync",
                  "Params": [ { "Placeholder": 0, "Value": null, "Culture": "de-DE" } ],
                  "TargetKey": "eu-1"
                },
                "FailureCallback": null,
                "CorrelationId": "{{CorrelationId}}",
                "PayloadTypeFullName": "Acme.Paid",
                "RegisteredAtUtc": null,
                "Context": { "tenant": "acme" },
                "Deadline": { "At": "2027-01-01T00:00:00Z", "Hard": true }
              },
              "ExpiresAtUtc": "{{(_clock.GetUtcNow() + TimeSpan.FromHours(1)).ToString("O")}}",
              "Priority": 7
            }
            """)!;
        var redis = new OneKeyRedis
        {
            Value = new JsonObject { ["Registrations"] = new JsonArray(newer.DeepClone()), ["WrittenBy"] = "9.0.0" }.ToJsonString()
        };
        var store = StoreOver(redis);
        var older = Registration();

        await store.SaveAsync(CorrelationId, older, TimeSpan.FromMinutes(3));
        AssertUntouched(registrations: 2);
        Assert.True(await store.TryDeleteAsync(CorrelationId, older.RegistrationId));
        AssertUntouched(registrations: 1);

        void AssertUntouched(int registrations)
        {
            var stored = JsonNode.Parse(redis.Value.ToString())!;
            var entries = stored["Registrations"]!.AsArray();
            Assert.Equal(registrations, entries.Count);
            var kept = entries[0]!;

            // The instant may be spelled differently, everything else has to be there member by member.
            Assert.Equal(newer["ExpiresAtUtc"]!.GetValue<DateTimeOffset>(), kept["ExpiresAtUtc"]!.GetValue<DateTimeOffset>());
            Assert.True(JsonNode.DeepEquals(newer["State"], kept["State"]), kept.ToJsonString());
            Assert.Equal(7, kept["Priority"]?.GetValue<int>());
            Assert.Equal("9.0.0", stored["WrittenBy"]?.GetValue<string>());
        }
    }

    /// <summary>
    /// A recovery store of an application's own may serialize the registration with source-generated
    /// metadata (Native AOT needs it). An internal member marked with [JsonInclude] would break every such
    /// context: a warning when it is compiled and an exception when it is used.
    /// </summary>
    [Fact]
    public void AnApplicationsOwnJsonContext_StillCoversARegistration()
    {
        var registration = Registration();

        var json = JsonSerializer.Serialize(registration, CustomStoreJsonContext.Default.RecoveryState);

        Assert.Equal(JsonSerializer.Serialize(registration), json);
        Assert.Equal(registration.RegistrationId, JsonSerializer.Deserialize(json, CustomStoreJsonContext.Default.RecoveryState)!.RegistrationId);
    }

    // ---------------------------------------------------------------- helpers

    private RedisAsyncResponseChannel CreateChannel(params Node[] nodes) => CreateChannel(_store.Object, nodes);

    private RedisAsyncResponseChannel CreateChannel(IRecoveryStateStore store, params Node[] nodes)
    {
        List(nodes);
        return new RedisAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            _multiplexer.Object,
            store,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance,
            _channelSubscriber,
            _clock);
    }

    /// <summary>A channel whose waiters subscribe through the real client, while the scripted nodes answer everything else.</summary>
    private RedisAsyncResponseChannel CreateChannelOver(IConnectionMultiplexer client, params Node[] nodes)
    {
        // Fire-and-forget, because there is no server that could confirm the subscription.
        _subscriber.Setup(s => s.SubscribeAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns<RedisChannel, CommandFlags>((channel, _) => client.GetSubscriber().SubscribeAsync(channel, CommandFlags.FireAndForget));
        _channelSubscriber = new RedisChannelMessageQueueSubscriber(_subscriber.Object);
        return CreateChannel(nodes);
    }

    /// <summary>The real client, for an address where nothing listens. It keeps trying to connect.</summary>
    private static Task<ConnectionMultiplexer> OfflineClientAsync()
    {
        var options = ConfigurationOptions.Parse("127.0.0.1:1");
        options.AbortOnConnectFail = false;
        options.ConnectTimeout = 300;
        options.ConnectRetry = 1;
        options.AsyncTimeout = options.SyncTimeout = 200;
        options.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
        return ConnectionMultiplexer.ConnectAsync(options);
    }

    /// <summary>What the client says when it has no server to send a key's command to.</summary>
    private static InvalidOperationException NothingConnected()
        => new("It was not possible to resolve a connection to the server owning the specified key");

    /// <summary>The nodes the client lists. It sends what belongs to a channel to the first one.</summary>
    private void List(params Node[] nodes)
    {
        _multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns(nodes.Select(static node => node.EndPoint).ToArray());
        foreach (var node in nodes)
            _multiplexer.Setup(m => m.GetServer(node.EndPoint, It.IsAny<object?>())).Returns(node.Server.Object);
        _multiplexer.Setup(m => m.GetServer(It.IsAny<RedisKey>(), It.IsAny<object?>(), It.IsAny<CommandFlags>())).Returns(nodes[0].Server.Object);
    }

    private RedisRecoveryStateStore StoreOver(OneKeyRedis redis) => StoreOver(redis.Database);

    private RedisRecoveryStateStore StoreOver(Mock<IDatabase> database, ILogger<RedisRecoveryStateStore>? logger = null)
    {
        _multiplexer.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(database.Object);
        return new RedisRecoveryStateStore(
            _multiplexer.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            logger ?? NullLogger<RedisRecoveryStateStore>.Instance,
            _clock);
    }

    private async Task<List<string?>> ScanAsync(params Node[] nodes)
    {
        List(nodes);
        var database = new Mock<IDatabase>();
        database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey key, CommandFlags _) => Wire((
                new RecoveryState { RegistrationId = Guid.NewGuid(), CorrelationId = key.ToString()["asyncresponse:recovery:".Length..] },
                _clock.GetUtcNow() + TimeSpan.FromHours(1))));
        var scanned = new List<string?>();
        await foreach (var state in StoreOver(database).ScanAsync())
            scanned.Add(state.CorrelationId);
        return scanned;
    }

    private static RecoveryState Registration() => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = CorrelationId,
        PayloadTypeFullName = typeof(OperationResult).FullName,
        RegisteredAtUtc = new DateTime(2026, 12, 23, 10, 0, 0, DateTimeKind.Utc),
        Context = new Dictionary<string, string> { ["tenant"] = "acme" }
    };

    private static RecoveryState ArmedRegistration()
    {
        var registration = Registration();
        registration.ResumeCallback = Callback(nameof(IRecoverySpy.OnResume), PlaceholderType.Payload);
        registration.FailureCallback = Callback(nameof(IRecoverySpy.OnFailure), PlaceholderType.Exception);
        return registration;

        static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = method,
            Params = [CallbackParam.ForPlaceholder(argument)]
        };
    }

    /// <summary>The stored value as the released versions write it, spelled out here so that a change of it fails.</summary>
    private static string Wire(params (RecoveryState State, DateTimeOffset ExpiresAtUtc)[] registrations)
        => "{\"Registrations\":["
           + string.Join(",", registrations.Select(static registration =>
               $"{{\"State\":{JsonSerializer.Serialize(registration.State)},\"ExpiresAtUtc\":{JsonSerializer.Serialize(registration.ExpiresAtUtc)}}}"))
           + "]}";

    private List<string> CapturePublishes(long reached) => CapturePublishes(_ => Task.FromResult(reached));

    /// <summary>Collects what goes out through the client's ordinary PUBLISH. The reply is given per attempt, counted from 1.</summary>
    private List<string> CapturePublishes(Func<int, Task<long>> reply)
    {
        var published = new List<string>();
        _subscriber.Setup(s => s.PublishAsync(It.IsAny<RedisChannel>(), It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .Returns<RedisChannel, RedisValue, CommandFlags>((_, message, _) =>
            {
                published.Add(message.ToString());
                return reply(published.Count);
            });
        return published;
    }

    private static Task PublishAsync(RedisAsyncResponseChannel channel, PublishKind kind, CancellationToken cancellationToken = default) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, CorrelationId, cancellationToken),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", CorrelationId, cancellationToken),
        _ => channel.SetException(new InvalidOperationException("boom"), CorrelationId, cancellationToken)
    };

    /// <summary>Delivers a worker's response through an ingress over the channel; its retries run on the virtual clock.</summary>
    private async Task DeliverThroughTheIngressAsync(RedisAsyncResponseChannel channel)
    {
        var ingress = new AsyncResponseIngress(
            channel,
            channel,
            new WorkerJobExecutor(_services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance,
            _timeProvider: _clock);

        var delivery = ingress.HandleResponseMessageAsync("""{"Status":2}""", CorrelationId);
        var deadline = DateTime.UtcNow + HangGuard;
        while (!delivery.IsCompleted && DateTime.UtcNow < deadline)
        {
            if (_clock.NextTimerDueAt is not null)
                _clock.Advance(TimeSpan.FromSeconds(2));
            else
                await Task.Delay(5);
        }

        await delivery.WaitAsync(HangGuard);
    }

    private void VerifyLookups(Times times)
        => _store.Verify(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), times);

    private void VerifyDeletes(Times times)
        => _store.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    private static bool Success(string envelope)
    {
        using var document = JsonDocument.Parse(envelope);
        return document.RootElement.GetProperty("Success").GetBoolean();
    }

    /// <summary>One Redis node as the client sees it.</summary>
    private sealed class Node
    {
        public Node(string address, ServerType type = ServerType.Standalone)
        {
            EndPoint = new IPEndPoint(IPAddress.Parse(address), 6379);
            Server.SetupGet(s => s.EndPoint).Returns(EndPoint);
            Server.SetupGet(s => s.ServerType).Returns(type);
            Server.SetupGet(s => s.IsConnected).Returns(() => IsConnected);
            Server.SetupGet(s => s.IsReplica).Returns(() => IsReplica);
            Server.Setup(s => s.GetCounters()).Returns(() => Counters(EndPoint, Sockets));
            Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync(() => SubscriberAnswers.Count > 0 ? SubscriberAnswers.Dequeue() : Subscribers);
            Server.Setup(s => s.SubscriptionPatternCountAsync(It.IsAny<CommandFlags>())).ReturnsAsync(() => Patterns);
            Server.Setup(s => s.ExecuteAsync("PUBLISH", It.IsAny<object[]>()))
                .Callback<string, object[]>((_, args) => Published.Add(args))
                .ReturnsAsync(() => RedisResult.Create((RedisValue)Reached));
            Server.Setup(s => s.KeysAsync(It.IsAny<int>(), It.IsAny<RedisValue>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<int>(), It.IsAny<CommandFlags>()))
                .Returns(() => EnumerateAsync(RecoveryKeys));
        }

        public EndPoint EndPoint { get; }
        public Mock<IServer> Server { get; } = new();
        public bool IsConnected { get; set; } = true;
        public bool IsReplica { get; set; }

        /// <summary>How many sockets the client has opened to the node: one per connection attempt.</summary>
        public long Sockets { get; set; } = 1;

        /// <summary>What PUBSUB NUMSUB reports here: clients subscribed to the channel by its name.</summary>
        public long Subscribers { get; set; }

        /// <summary>What NUMSUB reports first, one answer per question, before it settles at <see cref="Subscribers"/>.</summary>
        public Queue<long> SubscriberAnswers { get; } = new();

        /// <summary>What PUBSUB NUMPAT reports here: the patterns clients listen by.</summary>
        public long Patterns { get; set; }

        /// <summary>What a PUBLISH sent straight to this node reports.</summary>
        public long Reached { get; set; }

        /// <summary>The arguments of every PUBLISH sent straight to this node.</summary>
        public List<object[]> Published { get; } = [];

        /// <summary>The recovery keys a SCAN finds here.</summary>
        public RedisKey[] RecoveryKeys { get; set; } = [];

        /// <summary>
        /// The client refuses CLUSTER NODES, as it does without allowAdmin=true in the connection string,
        /// and the server refuses scripts. <paramref name="source"/> is where the table can be had all the same.
        /// </summary>
        public void RefuseClusterNodes(TableSource? source = null, string? table = null)
        {
            Server.Setup(s => s.ClusterNodesRawAsync(It.IsAny<CommandFlags>()))
                .Throws(new RedisCommandException("This operation is not available unless admin mode is enabled: CLUSTER"));
            Server.Setup(s => s.ExecuteAsync("EVAL", It.IsAny<object[]>()))
                .Returns<string, object[]>((_, args) => source is TableSource.Script
                    && ((string)args[0]).Contains("'CLUSTER'", StringComparison.Ordinal)
                    && ((string)args[0]).Contains("'NODES'", StringComparison.Ordinal)
                        ? Task.FromResult(RedisResult.Create((RedisValue)table))
                        : Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval' command")));
            if (source is TableSource.ClientsTopology)
                Server.SetupGet(s => s.ClusterConfiguration).Returns(Topology(table!, EndPoint));
        }

        /// <summary>The client's own reading of a node table. Only the client can create one.</summary>
        private static ClusterConfiguration Topology(string table, EndPoint origin)
            => (ClusterConfiguration)Activator.CreateInstance(
                typeof(ClusterConfiguration),
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic,
                binder: null,
                args: [null, table, origin],
                culture: null)!;

        private static ServerCounters Counters(EndPoint endPoint, long sockets)
        {
            var counters = new ServerCounters(endPoint);

            // The client alone can write the count, so the setter is not public.
            typeof(ConnectionCounters).GetProperty(nameof(ConnectionCounters.SocketCount))!.SetValue(counters.Interactive, sockets);
            return counters;
        }

        private static async IAsyncEnumerable<RedisKey> EnumerateAsync(RedisKey[] keys)
        {
            foreach (var key in keys)
            {
                await Task.Yield();
                yield return key;
            }
        }
    }

    /// <summary>
    /// One key of a Redis server, for every command the recovery store may send: GET, SET, a script that
    /// removes the value it is given, and a transaction conditioned on what the store has just read.
    /// </summary>
    private sealed class OneKeyRedis
    {
        public OneKeyRedis()
        {
            Database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).ReturnsAsync(() =>
            {
                Commands.Add("GET");
                return Value;
            });
            Database.Setup(d => d.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((RedisKey _, RedisValue value, Expiration expiry, ValueCondition condition, CommandFlags _) =>
                {
                    Commands.Add($"SET {expiry} {condition}".TrimEnd());
                    if (condition.Equals(ValueCondition.NotExists) && !Value.IsNull)
                        return false;

                    Value = value;
                    return true;
                });
            Database.Setup(d => d.ScriptEvaluateAsync(It.IsAny<string>(), It.IsAny<RedisKey[]?>(), It.IsAny<RedisValue[]?>(), It.IsAny<CommandFlags>()))
                .Returns<string, RedisKey[]?, RedisValue[]?, CommandFlags>((_, keys, values, _) =>
                {
                    Assert.Equal(RecoveryKey, Assert.Single(keys!).ToString());
                    Commands.Add("EVAL");
                    if (ScriptFault is not null)
                        return Task.FromException<RedisResult>(ScriptFault);

                    return Task.FromResult(RedisResult.Create((RedisValue)(RemoveIfStill(Assert.Single(values!)) ? 1 : 0)));
                });
            Database.Setup(d => d.CreateTransaction(It.IsAny<object?>())).Returns(CreateTransaction);
        }

        public Mock<IDatabase> Database { get; } = new();
        public RedisValue Value { get; set; } = RedisValue.Null;

        /// <summary>What was sent, in order. A transaction shows as EXEC and the command it carried.</summary>
        public List<string> Commands { get; } = [];

        /// <summary>What every script ends with, when set.</summary>
        public Exception? ScriptFault { get; set; }

        /// <summary>Another writer that gets in between the read and the removal, once.</summary>
        public Action? BeforeNextRemoval { get; set; }

        private bool RemoveIfStill(RedisValue expected)
        {
            BeforeRemoval();
            if (Value != expected)
                return false;

            Value = RedisValue.Null;
            return true;
        }

        private void BeforeRemoval()
        {
            if (BeforeNextRemoval is not { } other)
                return;

            BeforeNextRemoval = null;
            other();
        }

        private ITransaction CreateTransaction()
        {
            var read = Value;
            var command = string.Empty;
            Action? write = null;
            var transaction = new Mock<ITransaction>();
            transaction.Setup(t => t.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
                .ReturnsAsync((RedisKey _, RedisValue value, Expiration expiry, ValueCondition condition, CommandFlags _) =>
                {
                    command = $"SET {expiry} {condition}".TrimEnd();
                    write = () => Value = value;
                    return true;
                });
            transaction.Setup(t => t.KeyDeleteAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).ReturnsAsync(() =>
            {
                command = "DEL";
                write = () => Value = RedisValue.Null;
                return true;
            });
            transaction.Setup(t => t.ExecuteAsync(It.IsAny<CommandFlags>())).ReturnsAsync(() =>
            {
                BeforeRemoval();
                Commands.Add($"EXEC {command}");
                if (Value != read)
                    return false;

                write!();
                return true;
            });
            return transaction.Object;
        }
    }

    private sealed class ThrowingLogger<T> : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => throw new InvalidOperationException("log sink boom");
    }

    /// <summary>A subscription that never hears anything: the server has dropped the connection it was made on.</summary>
    private sealed class SilentChannelSubscriber : IRedisChannelSubscriber
    {
        /// <summary>Hands a message to the last waiter all the same.</summary>
        public Func<RedisChannel, RedisValue, Task>? OnMessage { get; private set; }

        public Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            OnMessage = onMessage;
            return Task.FromResult<IRedisChannelSubscription>(new Subscription());
        }

        private sealed class Subscription : IRedisChannelSubscription
        {
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}

/// <summary>What an application with a recovery store of its own declares for Native AOT.</summary>
[JsonSerializable(typeof(RecoveryState))]
internal sealed partial class CustomStoreJsonContext : JsonSerializerContext;
