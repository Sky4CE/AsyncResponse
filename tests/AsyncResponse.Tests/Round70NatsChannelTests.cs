using AsyncResponse.Channels.NATS;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using Xunit;
using PublishKind = AsyncResponse.Tests.NatsChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS channel: a response on its way while one host hands its wait over to another, publishes and
/// subscriptions the server refuses, a waiter that stays silent, and what the sender of a message can make a
/// waiter publish or log.
/// </summary>
public sealed class Round70NatsChannelTests : IAsyncDisposable
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly string Subject = new NatsSubjectSchema("asyncresponse").ResponseSubject("corr");
    private static readonly string Here = AsyncResponseEnvelopeJson.SerializeRawSuccess("""{"Status":2,"Message":"here"}""");

    private readonly NatsServerDouble _server = new();
    private readonly List<NatsConnection> _connections = [];
    private readonly Mock<IRecoveryStateStore> _registrations = new();
    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();

    public Round70NatsChannelTests()
    {
        _registrations.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _registrations.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([]);
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var connection in _connections)
            await connection.DisposeAsync();
        await _server.DisposeAsync();
        await _services.DisposeAsync();
    }

    // ---------------------------------------------------------------- a wait that is handed over

    [Fact]
    public async Task AResponseOnItsWay_WhenTheWaitIsHandedOver_CompletesTheWait()
    {
        // The server sends the response on before it reads that the subscription has ended. A client that has
        // forgotten the subscription by then drops the response, and nobody tells the publisher.
        var waiter = await CreateChannel(Connect()).CreateResponseWaiter<OperationResult>("corr");
        _server.Holds = static (subject, probe) => subject == Subject && !probe;
        var publish = PublishAsync(CreateChannel(Connect()), PublishKind.RawJson);
        await _server.Holding.Task.WaitAsync(HangGuard);
        _server.BeforeUnsubscribe = subject =>
        {
            if (subject == Subject)
                _server.Release();
        };

        await ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask().WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully, $"the wait ended as {waiter.ResponseTask.Status}");
        Assert.Equal("here", (await waiter.ResponseTask).Message);
        Assert.Null(await EndOf(publish));
        // It has its response, so the registration goes with the wait.
        _registrations.Verify(s => s.TryDeleteAsync("corr", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task AWaitThatIsHandedOver_WhileTheServerIsAway_DoesNotWaitForIt()
    {
        // The server has dropped the subscription with the connection, so nothing is on its way.
        var connection = Connect();
        var waiter = await CreateChannel(connection).CreateResponseWaiter<OperationResult>("corr");
        await _server.DisposeAsync();
        await EventuallyAsync(() => connection.ConnectionState != NatsConnectionState.Open);

        await ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask().WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        _registrations.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task AWaitThatIsHandedOver_WhileTheConnectionIsDown_AsksTheServerNothing()
    {
        var subscription = new Mock<INatsSub<string>>();
        subscription.Setup(s => s.DrainAsync(It.IsAny<CancellationToken>())).Returns(new ValueTask(new TaskCompletionSource().Task));
        var raw = new Mock<INatsRawRequester>();
        raw.SetupGet(r => r.IsDisconnected).Returns(true);
        raw.Setup(r => r.SubscribeAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(subscription.Object);
        var subscribed = await new NatsResponseChannelClient(raw.Object, new VirtualTimeProvider()).SubscribeAsync("subj", _ => { }, CancellationToken.None);

        await subscribed.DrainAsync(TimeSpan.FromSeconds(2)).AsTask().WaitAsync(HangGuard);

        subscription.Verify(s => s.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task AWaitThatIsHandedOver_OnAConnectionThatNoLongerAnswers_WaitsTwoSeconds()
    {
        var clock = new VirtualTimeProvider();
        var subscription = new Mock<INatsSub<string>>();
        subscription.Setup(s => s.DrainAsync(It.IsAny<CancellationToken>()))
            .Returns<CancellationToken>(async token => await Task.Delay(Timeout.Infinite, token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing));
        var raw = new Mock<INatsRawRequester>();
        raw.Setup(r => r.SubscribeAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(subscription.Object);
        var subscribed = await new NatsResponseChannelClient(raw.Object, clock).SubscribeAsync("subj", _ => { }, CancellationToken.None);

        var draining = subscribed.DrainAsync(TimeSpan.FromSeconds(2)).AsTask();
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(2), clock.NextTimerDueAt);
        subscription.Verify(s => s.DisposeAsync(), Times.Never);
        clock.Advance(TimeSpan.FromSeconds(2));
        await draining.WaitAsync(HangGuard);

        subscription.Verify(s => s.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task AResponseThatWentToAWaiterThatIsGone_IsPublishedAgain_ForTheOneThatIsThereNow()
    {
        // The first host has vanished: the server still has its subscription, and nobody acknowledges.
        var vanished = Connect();
        await using var silent = await vanished.SubscribeCoreAsync<string>(Subject);
        await vanished.PingAsync();
        var publisher = CreateChannel(Connect(), options => options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(200), patient: true);
        _server.Holds = static (subject, probe) => subject == Subject && probe;
        var publish = PublishAsync(publisher, PublishKind.RawJson);
        await _server.Holding.Task.WaitAsync(HangGuard); // the question whether anybody is there

        // The step waits on another host now, and answers it.
        await silent.DisposeAsync();
        await vanished.PingAsync();
        await using var waiter = await CreateChannel(Connect()).CreateResponseWaiter<OperationResult>("corr");
        _server.Release();

        Assert.Null(await EndOf(publish));
        Assert.Equal(2, _server.Published.Count(message => message.Subject == Subject && !message.Probe));
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterThatOnlySaysThatItIsThere_GetsTheMessageOnceMore(PublishKind kind)
    {
        var client = new FakeNatsResponseChannelClient();
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.Present);
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.Replied);

        await PublishAsync(CreateChannel(client), kind);

        Assert.Equal(2, client.Requests.Count);
        Assert.Equal(client.Requests[0], client.Requests[1]);
    }

    [Fact]
    public async Task AWaiterThatIsThere_ButNeverInTime_GetsTheMessageTwice_AndNotForEver()
    {
        // The second copy was sent after it had said that it is there, so it has got that one.
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.Present };

        await PublishAsync(CreateChannel(client), PublishKind.Response);

        Assert.Equal(2, client.Requests.Count);
    }

    [Fact]
    public async Task ASecondCopyThatNobodyIsThereFor_GoesTheWayOfALostResponse_WhileTheWaitIsRegistered()
    {
        // The wait has been handed over once more, or its host has vanished in between.
        var client = new FakeNatsResponseChannelClient { OutcomeForProbe = static _ => NatsDeliveryOutcome.NoReply };
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.Present);
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.NoResponders);
        _registrations.Setup(s => s.GetAllAsync("corr", It.IsAny<CancellationToken>()))
            .ReturnsAsync([new RecoveryState { RegistrationId = Guid.NewGuid(), CorrelationId = "corr", RegisteredAtUtc = DateTime.UtcNow }]);

        // The question whether anybody is there cannot be answered now, so the response is handed back.
        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(CreateChannel(client), PublishKind.Response));
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task ASecondCopyThatNobodyIsThereFor_MeansThatTheFirstHasEndedTheWait_WhenNoneIsRegistered(PublishKind kind)
    {
        // The waiter took the first copy, was done with it and then said that it is there. Shortly after a reconnect
        // nobody can tell whether a waiter is left, and a job that had published this would run again.
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel>();
        var client = new FakeNatsResponseChannelClient { OutcomeForProbe = static _ => NatsDeliveryOutcome.NoReply };
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.Present);
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.NoResponders);

        await PublishAsync(CreateChannel(client, logger: logger), kind);

        Assert.Equal(0, logger.CountEntries(LogLevel.Warning, "No subscribers"));
    }

    // ---------------------------------------------------------------- what the server refuses

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishTheServerRefuses_IsAnOutageOfTheChannel_NotADelivery(PublishKind kind)
    {
        // nats-server says so on the connection and not to the call, which hears nothing: like a busy waiter.
        _server.ForbidsPublish = static subject => subject == Subject;
        var channel = CreateChannel(Connect());

        var refusal = await Assert.ThrowsAsync<NatsPublishForbiddenException>(() => PublishAsync(channel, kind).WaitAsync(HangGuard));

        Assert.Contains($"'{Subject}'", refusal.Message, StringComparison.Ordinal);
        Assert.True(ChannelOutage.IsMarked(refusal)); // the ingress hands the response back
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task ManyPublishes_LeaveNothingBehind_InTheWatchOverThePermissions()
    {
        // Each response has a subject of its own, so an entry per subject would stay for good.
        var connection = Connect();
        var channel = CreateChannel(connection);
        for (var i = 0; i < 20; i++)
            Assert.Null(await EndOf(channel.SetResponse(new OperationResult(), $"corr-{i}")));

        Assert.Empty(UnderWay(_requesters.Single()));
    }

    [Fact]
    public async Task AWaitWhoseSubscriptionTheServerRefuses_IsNotCreated()
    {
        // Created all the same, it would never hear its response, and the recovery callback would run beside it.
        _server.ForbidsSubscribe = static subject => subject == Subject;
        var connection = Connect();
        var channel = CreateChannel(connection);
        SavesEndOnceTheServerHasRefused(connection);

        var failure = await Assert.ThrowsAnyAsync<Exception>(() => channel.CreateResponseWaiter<OperationResult>("corr").WaitAsync(HangGuard));

        Assert.IsNotType<TimeoutException>(failure);
        Assert.Contains($"may not subscribe to '{Subject}'", failure.ToString(), StringComparison.Ordinal);
        _registrations.Verify(s => s.TryDeleteAsync("corr", It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.AtLeastOnce);
    }

    [Fact]
    public async Task AWaitPastTheServersLimitOfSubscriptions_IsNotCreated_AndTheOthersGoOn()
    {
        // This error names no subject, and the client does not recognise it: nats-server writes it in lower case.
        _server.MaxSubscriptions = 2; // one is the client's own, for the replies to its requests
        var connection = Connect();
        var channel = CreateChannel(connection);
        await using var first = await channel.CreateResponseWaiter<OperationResult>("corr");
        SavesEndOnceTheServerHasRefused(connection);

        var failure = await Assert.ThrowsAnyAsync<Exception>(() => channel.CreateResponseWaiter<OperationResult>("one too many").WaitAsync(HangGuard));

        Assert.IsNotType<TimeoutException>(failure);
        Assert.Contains("max_subscriptions", failure.ToString(), StringComparison.Ordinal);
        await PublishAsync(CreateChannel(Connect()), PublishKind.RawJson);
        Assert.Equal("here", (await first.ResponseTask.WaitAsync(HangGuard)).Message);
    }

    [Theory]
    [InlineData("Permissions Violation for Subscription to \"{0}\"")] // after a reconnect
    [InlineData("Permissions Violation for Subscription to \"{0}\" (sid \"4\")")] // the permission was withdrawn
    public async Task ASubscriptionTheServerEndsLater_EndsItsWait_AndNoOther(string error)
    {
        var connection = new SubscribingConnection();
        var channel = CreateChannel(connection.CreateClient());
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");
        await using var other = await channel.CreateResponseWaiter<OperationResult>("other");

        connection.RaiseServerError(string.Format(System.Globalization.CultureInfo.InvariantCulture, error, Subject));

        Assert.Contains($"may not subscribe to '{Subject}'", Assert.IsAssignableFrom<NatsException>(await EndOf(waiter.ResponseTask)).Message, StringComparison.Ordinal);
        Assert.False(other.ResponseTask.IsCompleted);
    }

    [Fact]
    public async Task AWaitWithCallbacks_GoesOn_WhenTheServerEndsItsSubscription()
    {
        // Its request has been sent. Failed now, a flow would undo the step or send the request again, and the response
        // would find no registration. Left alone it is recovered, and the connection may get the permission back.
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel>();
        var connection = new SubscribingConnection();
        var channel = CreateChannel(connection.CreateClient(), logger: logger);
        await using var waiter = await RecoverablyAsync(channel, "corr");
        await using var other = await RecoverablyAsync(channel, "other");

        for (var i = 0; i < 2; i++)
        {
            connection.RaiseServerError($"Permissions Violation for Subscription to \"{Subject}\" (sid \"4\")");
            connection.RaiseServerError($"Permissions Violation for Subscription to \"{new NatsSubjectSchema("asyncresponse").ResponseSubject("other")}\" (sid \"5\")");
        }

        _registrations.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), Times.Never);
        await connection.DeliverAsync(Subject, Here);
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.False(other.ResponseTask.IsCompleted);
        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "may not subscribe to")); // one line for all of them
    }

    [Fact]
    public async Task ARefusalThatIsThereBeforeTheClientHasReturned_StopsTheWaitToo()
    {
        SubscribingConnection connection = null!;
        connection = new SubscribingConnection { OnSubscribing = subject => connection.RaiseServerError($"Permissions Violation for Subscription to \"{subject}\"") };

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => CreateChannel(connection.CreateClient()).CreateResponseWaiter<OperationResult>("corr"));

        Assert.IsType<NatsSubscriptionForbiddenException>(failure.InnerException);
    }

    [Fact]
    public void ARefusal_IsToldToThoseItIsAbout_WhileTheyAreThere()
    {
        var connection = new SubscribingConnection();
        var unclaimed = 0;
        using var refusals = new NatsSubscriptionRefusals(connection.Object, _ => unclaimed++);
        var told = new List<string>();
        var registered = refusals.Begin("a", _ => told.Add("registered"));
        registered.Registered();
        using var registering = refusals.Begin("a", _ => told.Add("registering"));
        refusals.Begin("a", _ => told.Add("ended")).Dispose();
        using var other = refusals.Begin("b", _ => told.Add("other"));

        connection.RaiseServerError("Permissions Violation for Subscription to \"a\"");
        Assert.Equal(["registered", "registering"], told);

        // Nothing says whose subscription it was, so it is everybody's who has not triggered anything yet.
        told.Clear();
        connection.RaiseServerError("maximum subscriptions exceeded");
        Assert.Equal(["other", "registering"], told.Order());
        Assert.Equal(0, unclaimed);

        told.Clear();
        connection.RaiseServerError("Permissions Violation for Publish to \"a\"");
        connection.RaiseServerError("Permissions Violation for Subscription to \"a.b\"");
        Assert.Empty(told);
    }

    [Fact]
    public async Task ALimitThatIsReachedLater_IsReported_AndEndsNoWaitThatIsRegistered()
    {
        // The refused subscription can be anybody's on this connection.
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new SubscribingConnection();
        var channel = CreateChannel(connection.CreateClient(logger));
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");

        connection.RaiseServerError("maximum subscriptions exceeded");
        connection.RaiseServerError("maximum subscriptions exceeded");

        // A fetch of the transport needs a subscription as well, and one that is refused looks like an empty queue.
        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "maximum subscriptions exceeded"));
        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "worker or response subscriber"));
        await connection.DeliverAsync(Subject, Here);
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
    }

    [Fact]
    public void ADisposedClient_LetsGoOfTheApplicationsConnection()
    {
        // The connection is the application's, and can outlive the host.
        var connection = new Mock<INatsConnection>();

        new NatsResponseChannelClient(new NatsRawRequester(connection.Object)).Dispose();

        connection.VerifyAdd(c => c.ServerError += It.IsAny<AsyncEventHandler<NatsServerErrorEventArgs>>(), Times.Exactly(2));
        connection.VerifyRemove(c => c.ServerError -= It.IsAny<AsyncEventHandler<NatsServerErrorEventArgs>>(), Times.Exactly(2));
    }

    [Fact]
    public async Task AConnectionTheClientHasGivenUp_IsReportedOnce_WithTheRequestToRestart()
    {
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new SubscribingConnection { State = NatsConnectionState.Failed, Failure = new NatsConnectionFailedException("Connection is in failed state") };
        var channel = CreateChannel(connection.CreateClient(logger));

        for (var i = 0; i < 2; i++)
        {
            await Assert.ThrowsAsync<NatsConnectionFailedException>(() => PublishAsync(channel, PublishKind.Response));
            await Assert.ThrowsAsync<NatsConnectionFailedException>(() => channel.CreateResponseWaiter<OperationResult>("corr"));
        }

        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "Restart it"));
    }

    [Fact]
    public async Task TheHostDoesNotStart_OnAConnectionThatDoesNotEcho()
    {
        // The server then keeps a process's own responses from its own waiters.
        await using var connection = new NatsConnection(new NatsOpts { Url = _server.Url, Echo = false });
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<INatsConnection>(connection);
        services.AddAsyncResponse().WithNatsChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
        await using var provider = services.BuildServiceProvider();

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(
            () => provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard));

        Assert.Contains("NatsOpts.Echo", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("worker.inbox", 1)]
    [InlineData("_INBOX_worker", 0)]
    [InlineData("_INBOX", 0)]
    public async Task AHostWhoseInboxOthersDoNotKnowForOne_IsToldAtItsStart(string prefix, int warnings)
    {
        // Hosts with another prefix acknowledge nothing to it, so each of its responses takes seven seconds.
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel>();
        var connection = new SubscribingConnection { Opts = NatsOpts.Default with { InboxPrefix = prefix } };
        IResponseChannelStartupProbe channel = CreateChannel(connection.CreateClient(), logger: logger);

        await channel.VerifyConfigurationAsync(CancellationToken.None);

        Assert.Equal(warnings, logger.CountEntries(LogLevel.Warning, "InboxPrefix"));
        Assert.Equal(warnings, logger.CountEntries(LogLevel.Warning, "_INBOX_"));
    }

    // ---------------------------------------------------------------- a waiter that stays silent

    [Fact]
    public async Task AfterOneUnansweredMessage_TheNextOnesForThatWaiterTakeHalfASecond()
    {
        // The outcome is the same after half a second as after seven: something listens, and says nothing.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);

        Assert.Equal(NatsDeliveryOutcome.NoReply, await PublishAsync(clock, client, "busy", seconds: 7));
        for (var i = 0; i < 3; i++)
            Assert.Equal(NatsDeliveryOutcome.NoReply, await PublishAsync(clock, client, "busy", seconds: 0.5));

        // Another waiter's messages wait as long as ever.
        Assert.Equal(NatsDeliveryOutcome.NoReply, await PublishAsync(clock, client, "another", seconds: 7));
    }

    [Fact]
    public async Task AWaiterThatAcknowledgesAgain_GetsItsWholeTimeBack()
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.Answers = static (_, _) => (TimeSpan.FromMilliseconds(100), null);
        Assert.Equal(NatsDeliveryOutcome.Replied, await PublishAsync(clock, client, "busy", seconds: 0.1));

        server.Answers = static (_, probe) => probe ? null : (TimeSpan.FromSeconds(4), null);
        Assert.Equal(NatsDeliveryOutcome.Replied, await PublishAsync(clock, client, "busy", seconds: 4));
    }

    [Fact]
    public async Task ASilentWaiterThatHasGoneSince_IsNoticed_HoweverSlowTheConnection()
    {
        // The server answers in the order it was asked, so its "nobody is there" comes before its PONG. The
        // half second alone would end before either, and the response would count as delivered.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.Answers = static (_, _) => (TimeSpan.FromMilliseconds(900), new NatsNoRespondersException());
        server.Ping = TimeSpan.FromMilliseconds(900);

        Assert.Equal(NatsDeliveryOutcome.NoResponders, await PublishAsync(clock, client, "busy", seconds: 0.9));
    }

    [Fact]
    public async Task ASilentWaiterWhoseServerDroppedTheMessage_IsNoticed()
    {
        // In a cluster the message can be on its way to the server of a waiter that has just unsubscribed. That one drops
        // it, and nobody says so. Asked a moment later, the servers know.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.Answers = static (_, probe) => probe ? (TimeSpan.Zero, new NatsNoRespondersException()) : null;
        Assert.Equal(NatsDeliveryOutcome.NoResponders, await PublishAsync(clock, client, "busy", seconds: 0.4));
    }

    [Fact]
    public async Task ASilentWaiterThatOnlySaysThatItIsThere_HasNotGotTheMessage()
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        // It would have acknowledged the message before it answers the question, so that is waited for a moment.
        server.Answers = static (_, probe) => probe ? (TimeSpan.Zero, null) : null;
        Assert.Equal(NatsDeliveryOutcome.Present, await PublishAsync(clock, client, "busy", seconds: 0.5));

        await PublishAsync(clock, client, "busy", seconds: 5); // it answers the question at once, but no message
        server.Answers = static (_, probe) => probe ? null : (TimeSpan.FromSeconds(3), null);
        Assert.Equal(NatsDeliveryOutcome.Replied, await PublishAsync(clock, client, "busy", seconds: 3));
    }

    [Fact]
    public async Task ASilentWaiterThatIsFreeAgain_HasGotTheMessage()
    {
        // Both answers arrive together, the one to the message first.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.Answers = static (_, probe) => (probe ? TimeSpan.Zero : TimeSpan.FromSeconds(0.45), null);

        Assert.Equal(NatsDeliveryOutcome.Replied, await PublishAsync(clock, client, "busy", seconds: 0.45));
    }

    [Fact]
    public async Task AMessageToASilentWaiter_OnAConnectionThatNoLongerAnswers_IsHandedBack()
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.Ping = TimeSpan.FromHours(1);

        Assert.Equal(NatsDeliveryOutcome.Unconfirmed, await PublishAsync(clock, client, "busy", seconds: 2.4)); // the PING gets 2 s
    }

    [Fact]
    public async Task AMessageToASilentWaiter_WhileTheConnectionIsDown_WaitsForItAsEver()
    {
        // The client waits for the server to come back, and the message goes out then.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.IsDisconnected = true;
        server.Answers = static (_, _) => (TimeSpan.FromSeconds(4), null);

        Assert.Equal(NatsDeliveryOutcome.Replied, await PublishAsync(clock, client, "busy", seconds: 4));
    }

    [Fact]
    public async Task TheCallersCancellation_WhileASilentWaiterIsWaitedFor_StaysACancellation()
    {
        var clock = new VirtualTimeProvider();
        var client = new NatsResponseChannelClient(new ScriptedRequester(clock), clock);
        await PublishAsync(clock, client, "busy", seconds: 7);
        using var caller = new CancellationTokenSource();

        var publish = client.RequestAsync("busy", "payload", probe: false, TimeSpan.FromSeconds(5), caller.Token);
        await caller.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish.WaitAsync(HangGuard));
    }

    [Fact]
    public async Task ASilentWaiterBehindAStreamThatAnswers_IsNotCutShort()
    {
        // Only the request itself knows who has answered it, and says so when its time is up.
        var clock = new VirtualTimeProvider();
        var server = new ScriptedRequester(clock);
        var client = new NatsResponseChannelClient(server, clock);
        await PublishAsync(clock, client, "busy", seconds: 7);

        server.OthersAnswer = true;
        server.Answers = static (_, _) => (TimeSpan.FromSeconds(5), new NatsForeignAnswerException("ORDERS"));

        Assert.Equal(NatsDeliveryOutcome.AnsweredByOthers, await PublishAsync(clock, client, "busy", seconds: 5));
    }

    // ---------------------------------------------------------------- what a sender can make a waiter do

    [Theory]
    [InlineData("_INBOX.abc.1", true)]
    [InlineData("_INBOX_orders.abc.1", true)] // a private inbox, named as NATS suggests
    [InlineData("svc.replies.abc.1", true)] // this connection's own prefix
    [InlineData("_R_.abc.def", true)] // made by the server, for a request from another account
    [InlineData("$JS.API.STREAM.PURGE.KV_asyncresponse-recovery", false)]
    [InlineData("orders.cancel-all", false)]
    [InlineData("svc.replies", false)]
    [InlineData("_INBOX", false)]
    public async Task OnlyAnInbox_IsSentAnAcknowledgement(string replyTo, bool acknowledged)
    {
        // The sender names the subject, and the waiter publishes there with the application's rights. An empty
        // message is a complete request to JetStream.
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new SubscribingConnection { Opts = NatsOpts.Default with { InboxPrefix = "svc.replies" } };
        var channel = CreateChannel(connection.CreateClient(logger));
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");

        // The message itself is a response like any other.
        await connection.DeliverAsync(Subject, Here, replyTo);
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);

        Assert.Equal(acknowledged ? new[] { replyTo } : [], connection.Published);
        Assert.Equal(acknowledged ? 0 : 1, logger.CountEntries(LogLevel.Warning, "is no inbox"));
    }

    [Fact]
    public async Task RefusedReplySubjects_AreReportedOnce_AndCannotForgeALogLine()
    {
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new SubscribingConnection();
        using var requester = new NatsRawRequester(connection.Object, logger: logger);

        await requester.PublishReplyAsync("orders.x\u2028forged", CancellationToken.None);
        await requester.PublishReplyAsync("orders.y", CancellationToken.None);

        Assert.Empty(connection.Published);
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, "is no inbox"));
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, @"orders.x\u2028forged"));
    }

    [Theory]
    [InlineData("x\r\nerror: forged line")]
    [InlineData("long")]
    public void AStreamNameInAnAnswer_IsQuotedShortAndOnOneLine(string name)
    {
        if (name == "long")
            name = new string('x', 1_000_000);

        Assert.True(NatsForeignAnswerException.Is(JsonSerializer.Serialize(new { stream = name }), out var quoted));

        var message = new NatsForeignAnswerException(quoted).Message;
        Assert.DoesNotContain('\n', message);
        Assert.InRange(message.Length, 1, 1_000);
    }

    [Theory]
    [InlineData(false)] // the look-up of a publish
    [InlineData(true)] // the watchdog's scan, where the key is another writer's as well
    public async Task TextInARecoveryEntry_CannotForgeALogLine(bool scan)
    {
        const string forged = "x\r\nerror: forged line";
        var logger = new CollectingLogger();
        var kv = new FakeNatsKvStore();
        var store = new NatsRecoveryStateStore(kv, Options.Create(new NatsAsyncResponseChannelOptions()), logger.For<NatsRecoveryStateStore>());
        var expires = DateTimeOffset.UtcNow.AddHours(1).ToString("O");
        var key = scan ? NatsSubjectSchema.Encode("y\r\nerror: forged key") : NatsSubjectSchema.RecoveryKey("corr");
        kv.Entries[key] = JsonSerializer.Serialize(new
        {
            States = new[] { new { SchemaVersion = RecoveryStateSchema.Current, RegistrationId = Guid.NewGuid(), CorrelationId = forged + new string('x', 10_000) } },
            ExpiresAtUtc = expires
        });

        if (scan)
        {
            await foreach (var _ in store.ScanAsync())
            {
            }
        }
        else
        {
            Assert.Empty(await store.GetAllAsync("corr"));
        }

        var line = Assert.Single(logger.Messages, message => message.Contains("rejecting it", StringComparison.Ordinal));
        Assert.DoesNotContain('\n', line);
        Assert.InRange(line.Length, 1, 4_000);
    }

    // ---------------------------------------------------------------- helpers

    private readonly List<NatsRawRequester> _requesters = [];

    private NatsConnection Connect()
    {
        var connection = new NatsConnection(new NatsOpts { Url = _server.Url });
        _connections.Add(connection);
        return connection;
    }

    /// <param name="connection">What the channel talks through.</param>
    /// <param name="configure">Changes to the options.</param>
    /// <param name="patient">
    /// Whether the ping and the presence question behind a message nobody acknowledged may take as long as a slow machine
    /// needs. A third of the guard, so that a question that is lost ends the publish and not the test.
    /// </param>
    private NatsAsyncResponseChannel CreateChannel(INatsConnection connection, Action<NatsAsyncResponseChannelOptions>? configure = null, bool patient = false)
    {
        var requester = new NatsRawRequester(connection);
        _requesters.Add(requester);
        var client = patient ? new NatsResponseChannelClient(requester) { ConnectionCheckTimeout = HangGuard / 3 } : new NatsResponseChannelClient(requester);
        return CreateChannel(client, configure);
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> RecoverablyAsync(NatsAsyncResponseChannel channel, string correlationId)
        => channel.CreateRecoverableResponseWaiter<OperationResult>(
            correlationId,
            new ReflectionCallDto { ServiceInterfaceFullName = typeof(INatsRecoverySpy).FullName!, MethodName = nameof(INatsRecoverySpy.ResumeAsync), Params = [] });

    private NatsAsyncResponseChannel CreateChannel(INatsResponseChannelClient client, Action<NatsAsyncResponseChannelOptions>? configure = null, ILogger<NatsAsyncResponseChannel>? logger = null)
    {
        var options = new NatsAsyncResponseChannelOptions();
        configure?.Invoke(options);
        return new NatsAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            client,
            _registrations.Object,
            Options.Create(options),
            new AsyncResponseContextPropagation([]),
            logger ?? NullLogger<NatsAsyncResponseChannel>.Instance);
    }

    /// <summary>
    /// Holds each registration's save until the client has told its listeners that the server refused
    /// something. On a real server the save is two round trips, and the event is there long before.
    /// </summary>
    private void SavesEndOnceTheServerHasRefused(NatsConnection connection)
    {
        var refused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.ServerError += (_, _) => // called after the channel, which has listened for longer
        {
            refused.TrySetResult();
            return ValueTask.CompletedTask;
        };
        _registrations.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(() => refused.Task);
    }

    private static System.Collections.ICollection UnderWay(NatsRawRequester requester)
    {
        var permissions = typeof(NatsRawRequester).GetField("_permissions", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(requester)!;
        return (System.Collections.ICollection)permissions.GetType().GetField("_calls", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(permissions)!;
    }

    private static Task PublishAsync(NatsAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "here" }, "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2,"Message":"here"}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    /// <summary>How <paramref name="call"/> ends: its exception, or <c>null</c>. Fails the test when it does not end.</summary>
    private static async Task<Exception?> EndOf(Task call)
    {
        if (await Task.WhenAny(call, Task.Delay(HangGuard)) != call)
            Assert.Fail($"The call was still waiting after {HangGuard}.");

        return call.IsCanceled ? new TaskCanceledException(call) : call.Exception?.InnerException;
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}.");
            await Task.Delay(5);
        }
    }

    /// <summary>
    /// Publishes one message for <paramref name="waiter"/> and expects it to end after so many
    /// <paramref name="seconds"/> of the clock, no sooner and no later. The clock never moves past them: the code
    /// under test may only be on its way from one timer to the next.
    /// </summary>
    private static async Task<NatsDeliveryOutcome> PublishAsync(VirtualTimeProvider clock, NatsResponseChannelClient client, string waiter, double seconds)
    {
        var end = clock.GetUtcNow() + TimeSpan.FromSeconds(seconds);
        var request = client.RequestAsync(waiter, "payload", probe: false, TimeSpan.FromSeconds(5), CancellationToken.None);
        using var guard = new CancellationTokenSource(HangGuard);
        while (!request.IsCompleted)
        {
            Assert.False(guard.IsCancellationRequested, $"The publish was still under way after {seconds} s.");
            if (clock.NextTimerDueAt is { } due && due <= end)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        Assert.Equal(end, clock.GetUtcNow());
        return await request;
    }

    /// <summary>The server's end of a request, on a virtual clock. By default something listens on every subject and never answers.</summary>
    private sealed class ScriptedRequester(VirtualTimeProvider clock) : INatsRawRequester
    {
        /// <summary>When a message (or a probe) is answered, and with which error, if any; <c>null</c> for never.</summary>
        public Func<string, bool, (TimeSpan After, Exception? Error)?> Answers { get; set; } = static (_, _) => null;

        /// <summary>How long a ping takes.</summary>
        public TimeSpan Ping { get; set; } = TimeSpan.Zero;

        public bool OthersAnswer { get; set; }

        public bool IsDisconnected { get; set; }

        public async Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (Answers(subject, payload is null) is { } answer && answer.After <= timeout)
            {
                await Task.Delay(answer.After, clock, cancellationToken);
                if (answer.Error is { } error)
                    throw error;
                return;
            }

            await Task.Delay(timeout, clock, cancellationToken);
            throw new NatsNoReplyException();
        }

        public Task FlushAsync(CancellationToken cancellationToken) => Task.Delay(Ping, clock, cancellationToken);

        public Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken) => throw new NotSupportedException();
        public IDisposable WatchDrops(INatsSub<string> subscription, Action<int> onDropped) => throw new NotSupportedException();
        public ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    /// <summary>A client connection whose subscriptions the test fills, and whose events it raises.</summary>
    private sealed class SubscribingConnection
    {
        private readonly Mock<INatsConnection> _connection = new();
        private readonly ConcurrentDictionary<string, Channel<NatsMsg<string>>> _subscriptions = new(StringComparer.Ordinal);

        public SubscribingConnection()
        {
            _connection.SetupGet(c => c.Opts).Returns(() => Opts);
            _connection.SetupGet(c => c.ConnectionState).Returns(() => State);
            _connection.Setup(c => c.PingAsync(It.IsAny<CancellationToken>())).ReturnsAsync(TimeSpan.Zero);
            _connection
                .Setup(c => c.SubscribeCoreAsync<string>(It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string?, INatsDeserialize<string>?, NatsSubOpts?, CancellationToken>((subject, _, _, _, _) =>
                {
                    if (Failure is { } failure)
                        return ValueTask.FromException<INatsSub<string>>(failure);

                    OnSubscribing?.Invoke(subject);

                    var messages = _subscriptions[subject] = Channel.CreateUnbounded<NatsMsg<string>>();
                    var subscription = new Mock<INatsSub<string>>();
                    subscription.SetupGet(s => s.Msgs).Returns(messages.Reader);
                    subscription.Setup(s => s.DisposeAsync()).Returns(() =>
                    {
                        messages.Writer.TryComplete();
                        return ValueTask.CompletedTask;
                    });
                    return new ValueTask<INatsSub<string>>(subscription.Object);
                });
            _connection
                .Setup(c => c.RequestAsync<string?, string>(
                    It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<NatsHeaders?>(), It.IsAny<INatsSerialize<string?>?>(), It.IsAny<INatsDeserialize<string>?>(),
                    It.IsAny<NatsPubOpts?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns(() => ValueTask.FromException<NatsMsg<string>>(Failure ?? new NatsNoRespondersException()));
            _connection
                .Setup(c => c.PublishAsync<string>(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<NatsHeaders?>(), It.IsAny<string?>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<NatsPubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string, NatsHeaders?, string?, INatsSerialize<string>?, NatsPubOpts?, CancellationToken>((subject, _, _, _, _, _, _) =>
                {
                    Published.Enqueue(subject);
                    return ValueTask.CompletedTask;
                });
        }

        public INatsConnection Object => _connection.Object;

        public NatsOpts Opts { get; init; } = NatsOpts.Default;

        public NatsConnectionState State { get; init; } = NatsConnectionState.Open;

        /// <summary>What every call ends with; <c>null</c> for a connection that works.</summary>
        public Exception? Failure { get; init; }

        /// <summary>Runs while the client asks for a subscription.</summary>
        public Action<string>? OnSubscribing { get; init; }

        /// <summary>The subjects something was published to.</summary>
        public ConcurrentQueue<string> Published { get; } = new();

        public NatsResponseChannelClient CreateClient(ILogger? logger = null) => new(new NatsRawRequester(Object, logger: logger));

        public void RaiseServerError(string error)
            => _connection.Raise(c => c.ServerError += null, _connection.Object, new NatsServerErrorEventArgs(error));

        public async Task DeliverAsync(string subject, string body, string? replyTo = null)
            => await _subscriptions[subject].Writer.WriteAsync(new NatsMsg<string>(subject, replyTo, 0, headers: null, body, connection: null));
    }
}
