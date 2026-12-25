using AsyncResponse.Channels.Redis;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;
using System.Net;
using System.Text.Json;
using Xunit;
using PublishKind = AsyncResponse.Tests.RedisChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// Redis channel: which outages keep a zero from the liveness probe unknown, how unknown liveness and
/// a Redis that is out of reach get to the ingress, a waiter whose subscription sits on another node
/// than the one a publish is routed to, failures whose exception cannot be read, and a wait that ends
/// with its recovery registration kept.
/// </summary>
public sealed class Round68RedisTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan OneSecond = TimeSpan.FromSeconds(1);

    private readonly VirtualTimeProvider _clock = new();
    private readonly Mock<IConnectionMultiplexer> _multiplexer = new();
    private readonly Mock<ISubscriber> _subscriber = new();
    private readonly Mock<IRecoveryStateStore> _store = new();
    private readonly FakeChannelSubscriber _channelSubscriber = new();
    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();

    public Round68RedisTests()
    {
        _multiplexer.Setup(m => m.GetSubscriber(It.IsAny<object?>())).Returns(_subscriber.Object);
        _store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }]);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    // ---------------------------------------------------------------- outages the probe must respect

    [Fact]
    public async Task APrimaryThatWentDownWithoutAnEvent_KeepsAZeroUnknownForTheGrace()
    {
        // A frozen host accepts connections and never replies, so the client raises nothing for it.
        // Before: no event, no grace, and the promoted node's zero was conclusive at once.
        var oldPrimary = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2");
        var channel = CreateChannel(oldPrimary, promoted);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        oldPrimary.IsConnected = false;

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AConnectionReplacedUnnoticed_KeepsAZeroUnknownForTheGrace(bool restoredEventHandled)
    {
        // The connection dies silently and the node answers again at the same address: the client
        // raises ConnectionRestored alone. Before: a restore without a failure started no grace, so
        // the zero was conclusive while the waiters' clients were still finding out.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        node.Sockets++;
        if (restoredEventHandled)
            RaiseRestored(node);

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // before: the late failure started a grace
    public async Task TheFirstConnectionsLateEvents_StartNoGrace(bool anEarlierAttemptFailed)
    {
        // Both events can arrive after the channel was created, and tell nothing new. With an earlier attempt that
        // failed the node was out of reach, so the channel begins with a grace; the events must not start another.
        var node = new Node("10.0.0.1") { Sockets = anEarlierAttemptFailed ? 2 : 1 };
        var channel = CreateChannel(node);
        _clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace);

        if (anEarlierAttemptFailed)
            RaiseFailed(node, ConnectionFailureType.UnableToConnect);
        RaiseRestored(node);

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AnOldPrimaryThatIsAReplicaNow_KeepsAZeroUnknownForTheGrace()
    {
        // Before: only a node flagged as a primary had a grace, so it ended when the client read the
        // new topology.
        var oldPrimary = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(oldPrimary, promoted);

        TakeDown(oldPrimary);
        promoted.IsReplica = false;
        oldPrimary.IsReplica = true; // the new topology, while the node is still down
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));

        // Back, as a replica of the promoted node: the grace still counts from the outage.
        _clock.Advance(TimeSpan.FromSeconds(60));
        BringBack(oldPrimary);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace - TimeSpan.FromSeconds(61));
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(OneSecond);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task ADemotedNodeThatKeepsRestarting_DoesNotHoldTheGraceOpen()
    {
        // A crash loop during its full sync, for example. Were every drop and every return to start the
        // grace over, no zero would be conclusive for as long as the node keeps crashing.
        var oldPrimary = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(oldPrimary, promoted);
        var failedOverAt = _clock.GetUtcNow();

        TakeDown(oldPrimary);
        promoted.IsReplica = false;
        oldPrimary.IsReplica = true;
        for (var restart = 0; restart < 4; restart++)
        {
            _clock.Advance(TimeSpan.FromSeconds(20));
            BringBack(oldPrimary);
            await AssertUnknownOnlyInTheFirstGraceAsync();

            _clock.Advance(TimeSpan.FromSeconds(40));
            TakeDown(oldPrimary);
            await AssertUnknownOnlyInTheFirstGraceAsync();
        }

        async Task AssertUnknownOnlyInTheFirstGraceAsync()
        {
            var inTheFirstGrace = _clock.GetUtcNow() - failedOverAt < RedisAsyncResponseChannel.DisconnectedEndPointGrace;
            Assert.Equal(inTheFirstGrace ? -1L : 0L, await channel.CountActiveSubscribersAsync("corr"));
        }
    }

    [Fact]
    public async Task APrimaryDemotedInPlace_StillStartsAGraceWhenItGoesDown()
    {
        // A planned failover drops no connection, so the waits stay on the demoted node until they end.
        // Before: once the client knew it as a replica, its outage did not count.
        var demoted = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(demoted, promoted);

        demoted.IsReplica = true;
        promoted.IsReplica = false;
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
        TakeDown(demoted);

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(1, false)] // nobody looked at the node until it went down
    [InlineData(2, true)] // a flapping firewall
    public async Task ABreakOfThisProcessesOwnConnection_DoesNotUseUpTheMarkForGood(int breaks, bool probedBeforeTheOutage)
    {
        // Only this process lost its connection to the demoted node, so the waits are still on it.
        // Before: a replica's outage did not count at all.
        var demoted = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(demoted, promoted);
        demoted.IsReplica = true;
        promoted.IsReplica = false;

        for (var i = 0; i < breaks; i++)
        {
            demoted.Sockets++;
            Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr")); // the break's own grace
            _clock.Advance(TimeSpan.FromSeconds(10));
        }

        _clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace - TimeSpan.FromSeconds(10)); // up for a full grace
        if (probedBeforeTheOutage)
            Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
        TakeDown(demoted);

        await AssertUnknownForOneGraceAsync(channel);
    }

    [Theory]
    [InlineData(false)] // frozen: the client still calls it connected, and the answer times out
    [InlineData(true)] // the connection drops while the answer is outstanding
    public async Task ADemotedNodeThatDoesNotAnswer_KeepsAZeroUnknown(bool connectionDrops)
    {
        // Demoted in place, so the waits stay on it. Before: only a primary's silence counted, and the
        // promoted node's zero was conclusive.
        var demoted = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(demoted, promoted);
        demoted.IsReplica = true;
        promoted.IsReplica = false;
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        var answer = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        demoted.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns(answer.Task);
        var probe = channel.CountActiveSubscribersAsync("corr").AsTask();
        if (connectionDrops)
            TakeDown(demoted);
        answer.SetException(Outage(timedOut: !connectionDrops));

        Assert.Equal(-1, await probe.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task AReplicaNobodyWasSeenOn_NeedNotAnswer()
    {
        // A replica that hangs for good must not keep every zero unknown.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(primary, replica);
        replica.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .ThrowsAsync(Outage(timedOut: true));

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AReplicaThatCarriedAWaiter_StartsAGraceWhenItGoesDown_ButOnlyOnce()
    {
        // Before: a replica's outage never counted, although a waiter can sit on one.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true, Subscribers = 1 };
        var channel = CreateChannel(primary, replica);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr"));

        replica.Subscribers = 0;
        TakeDown(replica);
        await AssertUnknownForOneGraceAsync(channel);

        // Back only a moment ago, and nobody was seen on it since: its next outage took nobody along.
        BringBack(replica);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
        TakeDown(replica);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AReplicaThatGoesDownWhileItsAnswerIsOnTheWay_StillStartsAGrace()
    {
        // The outage is recorded before anybody knows that the node carried a waiter.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(primary, replica);
        var answer = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        replica.Server.Setup(s => s.SubscriptionSubscriberCountAsync(It.IsAny<RedisChannel>(), It.IsAny<CommandFlags>()))
            .Returns(answer.Task);

        var probe = channel.CountActiveSubscribersAsync("corr").AsTask();
        TakeDown(replica);
        answer.SetResult(1);

        Assert.Equal(1, await probe.WaitAsync(HangGuard));
        await AssertUnknownForOneGraceAsync(channel);
    }

    [Fact]
    public async Task AReplicasOutage_StartsNoGrace()
    {
        // No probe has seen a subscriber on it, and it was no primary: nobody has to come back.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true };
        var channel = CreateChannel(primary, replica);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        TakeDown(replica);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        BringBack(replica);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnOldPrimaryNoLongerListed_KeepsAZeroUnknownForTheGrace_AndIsThenForgotten(bool failureReported)
    {
        // The client stops listing a dead primary as soon as the topology no longer names it, within
        // a second in a cluster. Before: its grace went with it.
        var oldPrimary = new Node("10.0.0.1");
        var promoted = new Node("10.0.0.2");
        var channel = CreateChannel(oldPrimary, promoted);

        if (failureReported)
            TakeDown(oldPrimary);
        else
            oldPrimary.IsConnected = false;
        SetListed(promoted);
        _multiplexer.Setup(m => m.GetServer(oldPrimary.EndPoint, It.IsAny<object?>()))
            .Throws(new ArgumentException("The specified endpoint is not defined"));

        await AssertUnknownForOneGraceAsync(channel);

        // Listed again later, it is a node this process connects to for the first time, and the client counts anew.
        oldPrimary.IsConnected = true;
        oldPrimary.Sockets = 1;
        SetListed(oldPrimary, promoted);
        SetServer(oldPrimary.EndPoint, oldPrimary);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task ANodeListedUnderAnotherAddressNow_StartsNoGrace()
    {
        // The client merges two addresses of one node: the first is no longer listed, and asking for
        // its server returns the one that stayed.
        var byAddress = new Node("10.0.0.1");
        var byName = new Node("10.0.0.2") { Sockets = 3 };
        var channel = CreateChannel(byAddress, byName);
        _clock.Advance(RedisAsyncResponseChannel.RestoredEndPointGrace); // the one that the replaced connection has left

        SetListed(byName);
        SetServer(byAddress.EndPoint, byName);

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    // ---------------------------------------------------------------- what the ingress does with it

    [Fact]
    public async Task AResponseInsideTheGrace_GoesBackToTheTransport_AndIsNeverPublishedAsAFailure()
    {
        // The grace outlasts the ingress's retries. Before: it then published the liveness error as
        // the response's failure, which the waiter received if it had re-subscribed meanwhile.
        var node = new Node("10.0.0.1");
        var channel = CreateChannel(node);
        node.Sockets++; // replaced: the waiter's own connection may still be on its way back
        var published = CapturePublishes(reached: 0);

        var refusal = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => DeliverThroughTheIngressAsync(channel));

        Assert.Equal("corr", refusal.CorrelationId);
        Assert.Contains("could not be probed", refusal.InnerException!.Message, StringComparison.Ordinal);
        Assert.Equal(4, published.Count);
        Assert.All(published, static envelope => Assert.True(Success(envelope)));
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AResponseThatRedisCannotTake_GoesBackToTheTransport_AndIsNeverPublishedAsAFailure(bool timedOut)
    {
        // Redis is out of reach for all four attempts, and back right after them. Before: the ingress
        // then published the connection error as the response's failure, the waiter that had just
        // re-subscribed received it, and the worker's response was acknowledged.
        var channel = CreateChannel(new Node("10.0.0.1"));
        var outage = Outage(timedOut);
        var published = CapturePublishes(attempt => attempt <= 4 ? Task.FromException<long>(outage) : Task.FromResult(1L));

        Assert.Same(outage, await Assert.ThrowsAnyAsync<Exception>(() => DeliverThroughTheIngressAsync(channel)));

        Assert.Equal(4, published.Count);
        Assert.All(published, static envelope => Assert.True(Success(envelope)));
    }

    [Fact]
    public async Task AResponseWhoseRegistrationsRedisCannotRead_GoesBackToTheTransport_AndIsNeverPublishedAsAFailure()
    {
        // The publish gets through and counts nobody, and the connection goes before the registrations
        // are read. Before: the same ending as above.
        var outage = Outage(timedOut: true);
        var database = new Mock<IDatabase>();
        database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>())).ThrowsAsync(outage);
        _multiplexer.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(database.Object);
        var store = new RedisRecoveryStateStore(
            _multiplexer.Object,
            Options.Create(new RedisAsyncResponseOptions()),
            NullLogger<RedisRecoveryStateStore>.Instance,
            _clock);
        var channel = CreateChannel(_services, store, new Node("10.0.0.1"));
        var published = CapturePublishes(attempt => Task.FromResult(attempt <= 4 ? 0L : 1L));

        Assert.Same(outage, await Assert.ThrowsAnyAsync<Exception>(() => DeliverThroughTheIngressAsync(channel)));

        Assert.Equal(4, published.Count);
        Assert.All(published, static envelope => Assert.True(Success(envelope)));
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishThatRedisCannotTake_KeepsItsExceptionForADirectCaller_AndIsMarked(PublishKind kind)
    {
        var channel = CreateChannel(new Node("10.0.0.1"));
        var outage = Outage(timedOut: true);
        CapturePublishes(_ => Task.FromException<long>(outage));

        Assert.Same(outage, await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(channel, kind)));

        Assert.True(ChannelOutage.IsMarked(outage)); // before: nothing told the ingress what it was
    }

    [Theory]
    [InlineData(false)] // sent the ordinary way
    [InlineData(true)] // sent straight to the node that reported the waiter
    public async Task ASecondPublishThatRedisCannotTake_IsMarkedToo(bool direct)
    {
        var primary = new Node("10.0.0.1") { Subscribers = direct ? 0 : 1 };
        var replica = new Node("10.0.0.2") { IsReplica = true, Subscribers = 1 };
        var channel = CreateChannel(primary, replica);
        var outage = Outage(timedOut: false);
        CapturePublishes(attempt => attempt == 1 ? Task.FromResult(0L) : Task.FromException<long>(outage));
        replica.Server.Setup(s => s.ExecuteAsync("PUBLISH", It.IsAny<object[]>())).ThrowsAsync(outage);

        Assert.Same(outage, await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(channel, PublishKind.Response)));

        Assert.True(ChannelOutage.IsMarked(outage));
    }

    [Fact]
    public async Task ARecoveryCallbacksOwnRedisFailure_IsNotMarkedAsAnOutageOfTheChannel()
    {
        // The callback runs inside the publish and may use a Redis of its own.
        var spy = new RecoverySpy { ResumeCallbackError = Outage(timedOut: true) };
        await using var services = new ServiceCollection().AddSingleton<IRecoverySpy>(spy).BuildServiceProvider();
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(
        [
            new RecoveryState
            {
                CorrelationId = "corr",
                RegistrationId = Guid.NewGuid(),
                PayloadTypeFullName = typeof(OperationResult).FullName,
                ResumeCallback = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
                    MethodName = nameof(IRecoverySpy.OnResume),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
                }
            }
        ]);
        var channel = CreateChannel(services, _store.Object, new Node("10.0.0.1"));
        CapturePublishes(reached: 0);

        var failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => PublishAsync(channel, PublishKind.Response));

        Assert.Single(spy.ResumedPayloads);
        Assert.False(ChannelOutage.IsMarked(failure));
        Assert.False(ChannelOutage.IsMarked(spy.ResumeCallbackError!));
    }

    // ---------------------------------------------------------------- a waiter on another node

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterOnlyAReplicaReports_GetsTheSecondPublishThere(PublishKind kind)
    {
        // The client moved the subscription to the replica while the primary's pub/sub connection was
        // gone, and left it there. Before: the second publish went to the primary again, counted
        // nobody again, and the publish was refused although the waiter had the message twice.
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true, Subscribers = 1, Reached = 1 };
        var channel = CreateChannel(primary, replica);
        var published = CapturePublishes(reached: 0);

        await PublishAsync(channel, kind);

        var first = Assert.Single(published);
        var second = Assert.Single(replica.Published);
        Assert.Equal("asyncresponse:response:corr", Assert.IsType<RedisChannel>(second[0]).ToString());
        Assert.Equal(first, Assert.IsType<string>(second[1]));
        Assert.Empty(primary.Published);
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task ASecondPublishThatReachesNobodyOnTheReplica_IsRefusedAsBefore(PublishKind kind)
    {
        var primary = new Node("10.0.0.1");
        var replica = new Node("10.0.0.2") { IsReplica = true, Subscribers = 1, Reached = 0 };
        var channel = CreateChannel(primary, replica);
        CapturePublishes(reached: 0);

        var refusal = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, kind));

        Assert.Contains("found no subscribers twice", refusal.InnerException!.Message, StringComparison.Ordinal);
        Assert.Single(replica.Published);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task AWaiterThePrimaryReportsToo_GetsTheSecondPublishTheOrdinaryWay()
    {
        // It subscribed in between. Replication carries the message on to the replica.
        var primary = new Node("10.0.0.1") { Subscribers = 1 };
        var replica = new Node("10.0.0.2") { IsReplica = true, Subscribers = 1 };
        var channel = CreateChannel(primary, replica);
        var published = CapturePublishes(attempt => Task.FromResult(attempt == 1 ? 0L : 1L));

        await PublishAsync(channel, PublishKind.Response);

        Assert.Equal(2, published.Count);
        Assert.Empty(primary.Published);
        Assert.Empty(replica.Published);
    }

    [Theory]
    [InlineData(PublishKind.Response, true)] // demoted in place: the subscription stays where it was made
    [InlineData(PublishKind.RawJson, true)]
    [InlineData(PublishKind.Exception, true)]
    [InlineData(PublishKind.Response, false)] // its slot has moved to another primary
    public async Task AWaiterOnAClusterNodeThatIsNotTheSlotOwner_GetsTheSecondPublishThere(PublishKind kind, bool isReplica)
    {
        // The bus carries every publish to the waiter, but the slot owner counts only its own
        // subscribers. Before: the second publish went to the slot owner again and counted nobody
        // again, so the publish was refused although the waiter had the message twice.
        var slotOwner = new Node("10.0.0.1", ServerType.Cluster);
        var holder = new Node("10.0.0.2", ServerType.Cluster) { IsReplica = isReplica, Subscribers = 1, Reached = 1 };
        var channel = CreateChannel(slotOwner, holder);
        var published = CapturePublishes(reached: 0);

        await PublishAsync(channel, kind);

        Assert.Single(published);
        Assert.Single(holder.Published);
        Assert.Empty(slotOwner.Published);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task WaitersOnSeveralClusterNodes_GetOneSecondPublishBetweenThem()
    {
        // The bus carries it from the node it is sent to on to all the others.
        var slotOwner = new Node("10.0.0.1", ServerType.Cluster);
        var holder = new Node("10.0.0.2", ServerType.Cluster) { IsReplica = true, Subscribers = 1, Reached = 1 };
        var otherHolder = new Node("10.0.0.3", ServerType.Cluster) { Subscribers = 1, Reached = 1 };
        var channel = CreateChannel(slotOwner, holder, otherHolder);
        CapturePublishes(reached: 0);

        await PublishAsync(channel, PublishKind.Response);

        Assert.Equal(1, holder.Published.Count + otherHolder.Published.Count);
    }

    // ---------------------------------------------------------------- failures that cannot be read

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AFailureWhoseGettersThrowOrReturnNull_StillReachesTheWaiter(bool throws)
    {
        // Before: a throwing getter failed the publish, so the waiter was never told; a null message
        // reached it as an unknown error.
        var channel = CreateChannel(new Node("10.0.0.1"));
        var published = CapturePublishes(reached: 1);

        await channel.SetException(new UnreadableException(throws), "corr");

        using var envelope = JsonDocument.Parse(Assert.Single(published));
        Assert.False(envelope.RootElement.GetProperty("Success").GetBoolean());
        Assert.Equal(nameof(UnreadableException), envelope.RootElement.GetProperty("ExceptionMessage").GetString());
        Assert.Equal(JsonValueKind.Null, envelope.RootElement.GetProperty("ExceptionStackTrace").ValueKind);
    }

    // ---------------------------------------------------------------- a wait that keeps its registration

    [Fact]
    public async Task ADisposeThatKeepsRecovery_LeavesTheRegistration_AndSoDoesEveryLaterDispose()
    {
        // Before: every dispose deleted the registration, so a response published before the next
        // execution re-attached was dropped.
        var waiter = await CreateWaiterAsync();

        await EndKeepingRecoveryAsync(waiter).WaitAsync(HangGuard);
        Assert.True(waiter.ResponseTask.IsCanceled);
        Assert.Equal(1, _channelSubscriber.Unsubscribed);

        await waiter.DisposeAsync().AsTask().WaitAsync(HangGuard);
        await EndKeepingRecoveryAsync(waiter).WaitAsync(HangGuard);
        Assert.Equal(1, _channelSubscriber.Unsubscribed);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task ADisposeThatKeepsRecovery_UnsubscribesBeforeItsDrain_AndAnOverlappingDisposeDeletesNothing()
    {
        // A response published while the predicate still runs must find no subscriber, so that it goes
        // to the registration instead of queueing behind a wait that is over.
        var predicate = new GatedPredicate();
        var waiter = await CreateWaiterAsync(predicate);
        await _channelSubscriber.DeliverAsync(SuccessEnvelope("checkpoint"));
        await predicate.Entered.WaitAsync(HangGuard);

        var ending = EndKeepingRecoveryAsync(waiter);
        Assert.Equal(1, _channelSubscriber.Unsubscribed);
        Assert.False(ending.IsCompleted);

        var disposal = waiter.DisposeAsync().AsTask();
        predicate.Release(completesTheWait: false);
        await Task.WhenAll(ending, disposal).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        Assert.Equal(1, _channelSubscriber.Unsubscribed);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task AResponseTheDrainStillDelivers_DeletesTheRegistrationAsUsual()
    {
        var predicate = new GatedPredicate();
        var waiter = await CreateWaiterAsync(predicate);
        await _channelSubscriber.DeliverAsync(SuccessEnvelope("delivered"));
        await predicate.Entered.WaitAsync(HangGuard);

        var ending = EndKeepingRecoveryAsync(waiter);
        predicate.Release(completesTheWait: true);
        await ending.WaitAsync(HangGuard);

        // Terminal the moment the dispose returns: a durable-flow step reads the outcome right then.
        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
        Assert.Equal("delivered", (await waiter.ResponseTask).Message);
        VerifyDeletes(Times.Once());
    }

    // ---------------------------------------------------------------- helpers

    private RedisAsyncResponseChannel CreateChannel(params Node[] nodes) => CreateChannel(_services, _store.Object, nodes);

    private RedisAsyncResponseChannel CreateChannel(IServiceProvider services, IRecoveryStateStore store, params Node[] nodes)
    {
        SetListed(nodes);
        foreach (var node in nodes)
            SetServer(node.EndPoint, node);

        return new RedisAsyncResponseChannel(
            services.GetRequiredService<IServiceScopeFactory>(),
            _multiplexer.Object,
            store,
            Options.Create(new RedisAsyncResponseOptions()),
            new AsyncResponseContextPropagation([]),
            NullLogger<RedisAsyncResponseChannel>.Instance,
            _channelSubscriber,
            _clock);
    }

    /// <summary>The endpoints the client lists from now on.</summary>
    private void SetListed(params Node[] nodes)
        => _multiplexer.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns(nodes.Select(static node => node.EndPoint).ToArray());

    /// <summary>The node the client answers with when asked for the endpoint's server.</summary>
    private void SetServer(EndPoint endPoint, Node node)
        => _multiplexer.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(node.Server.Object);

    /// <summary>The node goes down, and the client reports it.</summary>
    private void TakeDown(Node node)
    {
        node.IsConnected = false;
        RaiseFailed(node);
    }

    /// <summary>The client connects to the node again, and reports it.</summary>
    private void BringBack(Node node)
    {
        node.IsConnected = true;
        node.Sockets++;
        RaiseRestored(node);
    }

    private void RaiseFailed(Node node, ConnectionFailureType failure = ConnectionFailureType.SocketClosed)
        => _multiplexer.Raise(
            m => m.ConnectionFailed += null,
            new ConnectionFailedEventArgs(_multiplexer.Object, node.EndPoint, ConnectionType.Interactive, failure, new InvalidOperationException("connection lost"), "test"));

    private void RaiseRestored(Node node)
        => _multiplexer.Raise(
            m => m.ConnectionRestored += null,
            new ConnectionFailedEventArgs(_multiplexer.Object, node.EndPoint, ConnectionType.Interactive, ConnectionFailureType.None, null!, "test"));

    /// <summary>A zero is unknown now, stays unknown until a full grace from now has passed, and is conclusive then.</summary>
    private async Task AssertUnknownForOneGraceAsync(RedisAsyncResponseChannel channel)
    {
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(RedisAsyncResponseChannel.DisconnectedEndPointGrace - OneSecond);
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        _clock.Advance(OneSecond);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    /// <summary>What the client throws while Redis is out of reach.</summary>
    private static Exception Outage(bool timedOut) => timedOut
        ? new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.WaitingInBacklog)
        : new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "no connection", null, CommandStatus.Unknown);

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

        var delivery = ingress.HandleResponseMessageAsync("""{"Status":2}""", "corr");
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

    private void VerifyDeletes(Times times)
        => _store.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    private static Task PublishAsync(RedisAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    private Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(GatedPredicate? predicate = null)
        => CreateChannel(new Node("10.0.0.1")).CreateResponseWaiter<OperationResult>(
            "corr",
            predicate is null ? null : payload => predicate.JudgeAsync(payload),
            timeout: TimeSpan.FromMinutes(5));

    private static Task EndKeepingRecoveryAsync(IAsyncResponseWaiter<OperationResult> waiter)
        => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();

    private static string SuccessEnvelope(string message) => JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
    {
        Success = true,
        Payload = new OperationResult { Status = OperationStatus.Completed, Message = message }
    }, AsyncResponseEnvelopeOptions<OperationResult>.Instance);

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
                .ReturnsAsync(() => Subscribers);
            Server.Setup(s => s.ExecuteAsync("PUBLISH", It.IsAny<object[]>()))
                .Callback<string, object[]>((_, args) => Published.Add(args))
                .ReturnsAsync(() => RedisResult.Create((RedisValue)Reached));
        }

        public EndPoint EndPoint { get; }
        public Mock<IServer> Server { get; } = new();
        public bool IsConnected { get; set; } = true;
        public bool IsReplica { get; set; }

        /// <summary>How many sockets the client has opened to the node: one per connection attempt.</summary>
        public long Sockets { get; set; } = 1;

        /// <summary>What PUBSUB NUMSUB reports here.</summary>
        public long Subscribers { get; set; }

        /// <summary>What a PUBLISH sent straight to this node reports.</summary>
        public long Reached { get; set; }

        /// <summary>The arguments of every PUBLISH sent straight to this node.</summary>
        public List<object[]> Published { get; } = [];

        private static ServerCounters Counters(EndPoint endPoint, long sockets)
        {
            var counters = new ServerCounters(endPoint);

            // The client alone can write the count, so the setter is not public.
            typeof(ConnectionCounters).GetProperty(nameof(ConnectionCounters.SocketCount))!.SetValue(counters.Interactive, sockets);
            return counters;
        }
    }

    /// <summary>An application exception whose message and stack trace cannot be read, or are null.</summary>
    private sealed class UnreadableException(bool _throws) : Exception
    {
        public override string Message => Read("message getter")!;
        public override string? StackTrace => Read("stack trace getter");

        private string? Read(string getter) => _throws ? throw new InvalidOperationException(getter) : (string?)null;
    }

    /// <summary>A completion predicate that holds the delivery until the test decides.</summary>
    private sealed class GatedPredicate
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<bool> _verdict = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;

        public void Release(bool completesTheWait) => _verdict.SetResult(completesTheWait);

        public async ValueTask<bool> JudgeAsync(OperationResult payload)
        {
            _entered.TrySetResult();
            return await _verdict.Task;
        }
    }

    private sealed class FakeChannelSubscriber : IRedisChannelSubscriber
    {
        private RedisChannel _channel;
        private Func<RedisChannel, RedisValue, Task>? _handler;
        private int _unsubscribed;

        public int Unsubscribed => Volatile.Read(ref _unsubscribed);

        public Task<IRedisChannelSubscription> SubscribeAsync(RedisChannel channel, Func<RedisChannel, RedisValue, Task> onMessage)
        {
            _channel = channel;
            _handler = onMessage;
            return Task.FromResult<IRedisChannelSubscription>(new Subscription(this));
        }

        public Task DeliverAsync(string envelope) => _handler!(_channel, envelope);

        private sealed class Subscription(FakeChannelSubscriber _owner) : IRedisChannelSubscription
        {
            public ValueTask DisposeAsync()
            {
                Interlocked.Increment(ref _owner._unsubscribed);
                return ValueTask.CompletedTask;
            }
        }
    }
}
