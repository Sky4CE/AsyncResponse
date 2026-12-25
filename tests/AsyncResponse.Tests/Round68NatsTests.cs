using AsyncResponse.Channels.NATS;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using System.Text.Json;
using Xunit;
using PublishKind = AsyncResponse.Tests.NatsChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS channel: what an answer is worth when the publisher's own connection was replaced or died,
/// how unknown liveness and an unreachable channel reach the ingress, a registration whose flush or
/// save fails, failures whose exception cannot be read, and a wait that ends with its recovery
/// registration kept.
/// </summary>
public sealed class Round68NatsTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly FakeNatsResponseChannelClient _client = new();
    private readonly Mock<IRecoveryStateStore> _store = new();
    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();

    public Round68NatsTests()
    {
        _store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() }]);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    // ---------------------------------------------------------------- reconnects

    [Fact]
    public async Task AnAnswerOnAReplacedConnection_StartsTheReconnectGrace_BeforeTheClientReportsTheReconnect()
    {
        // Before: only the client's event started the grace, so this probe answered a definitive 0.
        var clock = new VirtualTimeProvider();
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7) };
        var channel = CreateChannel(connection.CreateClient(), clock);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));

        // Reconnected, while an application handler still holds the client's event loop.
        connection.ServerInfo = Named("server-2", 3);

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
        clock.Advance(NatsAsyncResponseChannel.ReconnectGrace);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task ALostSubscriberPublishOnAReplacedConnection_LeavesTheRegistration()
    {
        // Before: the registration of a waiter that was still re-subscribing was consumed.
        var clock = new VirtualTimeProvider();
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7) };
        var channel = CreateChannel(connection.CreateClient(), clock);
        connection.ServerInfo = Named("server-2", 3);

        // It asks again for 20 seconds before it gives up.
        var publish = PublishAsync(channel, PublishKind.Response);
        using var guard = new CancellationTokenSource(HangGuard);
        while (!publish.IsCompleted)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1, guard.Token);
        }

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => publish);

        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task TheFirstConnection_StartsNoGrace()
    {
        var connection = new ScriptedConnection();
        connection.Failure = () =>
        {
            connection.ServerInfo ??= Named("server-1", 7); // opened by this very request
            return new NatsNoRespondersException();
        };
        var channel = CreateChannel(connection.CreateClient());

        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
        connection.RaiseOpened();
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task EachReconnect_IsReportedOnce_WhicheverSourceSeesItFirst()
    {
        // Before: the answer reported nothing, so the count stayed 0 until the event.
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7) };
        using var requester = new NatsRawRequester(connection.Object);
        var reconnects = 0;
        using var watch = requester.WatchReconnects(() => reconnects++);

        connection.RaiseDisconnected();
        connection.ServerInfo = Named("server-2", 3);
        await RequestAsync();
        Assert.Equal(1, reconnects);
        connection.RaiseOpened();
        Assert.Equal(1, reconnects);

        // The same server again: only the client id tells the connections apart.
        connection.RaiseDisconnected();
        connection.ServerInfo = Named("server-2", 4);
        connection.RaiseOpened();
        Assert.Equal(2, reconnects);
        await RequestAsync();
        Assert.Equal(2, reconnects);

        Task RequestAsync()
            => Assert.ThrowsAsync<NatsNoRespondersException>(
                () => requester.RequestAsync("subj", "payload", headers: null, TimeSpan.FromSeconds(1), CancellationToken.None));
    }

    [Theory]
    [InlineData("a flush")]
    [InlineData("an answered request")]
    [InlineData("nothing")]
    public async Task AReplacementWhileTheFirstOpenEventIsHeldUp_IsReportedOnce(string answeredOnTheFirst)
    {
        // Before: the first event put the replacement on record as the first connection, the second
        // one found it known, and nobody was ever told.
        var connection = new ScriptedConnection { Failure = static () => null };
        using var requester = new NatsRawRequester(connection.Object); // built before the first connect
        var reconnects = 0;
        using var watch = requester.WatchReconnects(() => reconnects++);

        connection.ServerInfo = Named("server-1", 7);
        if (answeredOnTheFirst == "a flush")
            await requester.FlushAsync(CancellationToken.None);
        else if (answeredOnTheFirst == "an answered request")
            await requester.RequestAsync("subj", "payload", headers: null, TimeSpan.FromSeconds(1), CancellationToken.None);
        Assert.Equal(0, reconnects);

        // An application handler lets go of the client's events only now.
        connection.ServerInfo = Named("server-2", 3);
        connection.RaiseOpened();
        connection.RaiseDisconnected();
        connection.RaiseOpened();

        Assert.Equal(1, reconnects);
    }

    [Fact]
    public async Task AFirstConnectionThatAWaiterFlushedOn_IsKnownWhenItIsReplaced()
    {
        // Before: a PONG put nothing on record, so this answer passed for the first connection's.
        var connection = new ScriptedConnection();
        var client = connection.CreateClient();
        var channel = CreateChannel(client);
        connection.ServerInfo = Named("server-1", 7);
        await client.FlushAsync(CancellationToken.None);

        connection.ServerInfo = Named("server-2", 3);

        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public void AServerThatNamesNoConnection_IsJudgedByTheClientsEvents()
    {
        var connection = new ScriptedConnection();
        using var requester = new NatsRawRequester(connection.Object);
        var reconnects = 0;
        using var watch = requester.WatchReconnects(() => reconnects++);

        connection.RaiseOpened(); // the first connection
        Assert.Equal(0, reconnects);

        connection.RaiseDisconnected();
        connection.RaiseOpened();
        Assert.Equal(1, reconnects);
    }

    // ---------------------------------------------------------------- unacknowledged publishes

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishWhoseConnectionWasReplaced_IsNotReportedAsDelivered(PublishKind kind)
    {
        // Before: any unacknowledged publish counted as delivered, and this call returned normally.
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7) };
        connection.Failure = () =>
        {
            connection.ServerInfo = Named("server-2", 3);
            return new NatsNoReplyException();
        };
        var channel = CreateChannel(connection.CreateClient());

        var thrown = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, kind));

        Assert.Equal("corr", thrown.CorrelationId);
        Assert.Contains("may never have reached the server", thrown.InnerException!.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishWhoseConnectionNoLongerAnswers_IsNotReportedAsDelivered(PublishKind kind)
    {
        // Before: as above. The client cancels a ping whose connection drops, with no token of anyone's.
        var connection = new ScriptedConnection
        {
            ServerInfo = Named("server-1", 7),
            Failure = static () => new NatsNoReplyException(),
            OnPing = static _ => throw new OperationCanceledException()
        };
        var channel = CreateChannel(connection.CreateClient());

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, kind));
    }

    [Fact]
    public async Task AnUnansweredPing_LeavesThePublishUnconfirmed_AfterItsOwnBound()
    {
        // Before: no ping was sent and the outcome was NoReply. The publish's own timeout is far longer.
        var connection = new ScriptedConnection
        {
            ServerInfo = Named("server-1", 7),
            Failure = static () => new NatsNoReplyException(),
            OnPing = static async token =>
            {
                await Task.Delay(Timeout.Infinite, token);
                return TimeSpan.Zero;
            }
        };
        var client = new NatsResponseChannelClient(new NatsRawRequester(connection.Object)) { ConnectionCheckTimeout = TimeSpan.FromMilliseconds(50) };

        var outcome = await client.RequestAsync("subj", "payload", probe: false, TimeSpan.FromHours(1), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(NatsDeliveryOutcome.Unconfirmed, outcome);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the publish opened the client's first connection
    public async Task APongFromAReplacementConnection_VouchesForNothing(bool firstConnection)
    {
        var connection = new ScriptedConnection { ServerInfo = firstConnection ? null : Named("server-1", 7) };
        connection.Failure = () =>
        {
            connection.ServerInfo ??= Named("server-1", 7);
            return new NatsNoReplyException();
        };
        connection.OnPing = _ =>
        {
            connection.ServerInfo = Named("server-2", 3);
            return ValueTask.FromResult(TimeSpan.FromMilliseconds(1));
        };

        Assert.Equal(NatsDeliveryOutcome.Unconfirmed, await PublishAsync(connection.CreateClient()));
    }

    [Fact]
    public async Task AFirstConnectionReplacedWhileThePublishWaited_IsNotTakenForItsReplacement()
    {
        // Before: whichever connection was up at the end passed for the one that carried the message.
        var connection = new ScriptedConnection();
        connection.Failure = () =>
        {
            connection.ServerInfo = Named("server-1", 7); // opened by this very publish
            connection.RaiseOpened();
            connection.RaiseDisconnected();
            connection.ServerInfo = Named("server-2", 3);
            connection.RaiseOpened();
            return new NatsNoReplyException();
        };

        Assert.Equal(NatsDeliveryOutcome.Unconfirmed, await PublishAsync(connection.CreateClient()));
    }

    [Fact]
    public async Task ANoRespondersThatCameTooLate_IsAskedForAgain()
    {
        // Before: the PONG alone made the publish "delivered", although nobody was subscribed.
        var connection = new ScriptedConnection
        {
            ServerInfo = Named("server-1", 7),
            Failure = static () => new NatsNoReplyException(),
            OnProbe = static _ => ValueTask.FromException<NatsMsg<string>>(new NatsNoRespondersException())
        };

        Assert.Equal(NatsDeliveryOutcome.NoResponders, await PublishAsync(connection.CreateClient()));
        Assert.Equal(1, connection.Pings);
    }

    [Fact]
    public async Task AConnectionLostWhileTheProbeIsOut_LeavesThePublishUnconfirmed()
    {
        // Before: the PONG alone made the publish "delivered".
        var connection = new ScriptedConnection
        {
            ServerInfo = Named("server-1", 7),
            Failure = static () => new NatsNoReplyException(),
            OnProbe = static _ => ValueTask.FromException<NatsMsg<string>>(new NatsException("connection closed"))
        };

        Assert.Equal(NatsDeliveryOutcome.Unconfirmed, await PublishAsync(connection.CreateClient()));
    }

    [Fact]
    public async Task ASubscriberTooBusyToAnswerTheProbe_StillCountsAsDelivered_WithinTheSameBound()
    {
        var connection = new ScriptedConnection
        {
            ServerInfo = Named("server-1", 7),
            Failure = static () => new NatsNoReplyException(),
            OnProbe = static async token =>
            {
                await Task.Delay(Timeout.Infinite, token);
                throw new InvalidOperationException("not reached: the wait above ends in a cancellation");
            }
        };
        var client = new NatsResponseChannelClient(new NatsRawRequester(connection.Object)) { ConnectionCheckTimeout = TimeSpan.FromMilliseconds(50) };

        Assert.Equal(NatsDeliveryOutcome.NoReply, await PublishAsync(client).WaitAsync(HangGuard));
    }

    [Fact]
    public async Task AHealthyConnection_KeepsAnUnacknowledgedPublishDelivered_AtTheCostOfOnePingAndOneProbe()
    {
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7), Failure = static () => new NatsNoReplyException() };
        var client = connection.CreateClient();

        await PublishAsync(CreateChannel(client), PublishKind.Response);
        Assert.Equal((1, 1), (connection.Pings, connection.Probes));

        // A probe's own silence means "unknown" either way, so it is not worth another round trip.
        Assert.Equal(NatsDeliveryOutcome.NoReply, await client.RequestAsync("subj", null, probe: true, TimeSpan.FromSeconds(1), CancellationToken.None));
        Assert.Equal((1, 2), (connection.Pings, connection.Probes));
    }

    [Fact]
    public async Task ThePublishThatOpensTheFirstConnection_CanStillCountAsDelivered()
    {
        var connection = new ScriptedConnection();
        connection.Failure = () =>
        {
            connection.ServerInfo = Named("server-1", 7);
            return new NatsNoReplyException();
        };

        Assert.Equal(NatsDeliveryOutcome.NoReply, await PublishAsync(connection.CreateClient()));
    }

    [Theory]
    [InlineData(false)] // while the ping is out
    [InlineData(true)] // while the probe is out
    public async Task TheCallersCancellation_DuringTheCheck_StaysACancellation(bool duringTheProbe)
    {
        // Before: nothing was checked, so the call returned instead of observing the cancellation.
        using var caller = new CancellationTokenSource();
        var connection = new ScriptedConnection { ServerInfo = Named("server-1", 7), Failure = static () => new NatsNoReplyException() };
        if (duringTheProbe)
            connection.OnProbe = CancelAndWaitAsync<NatsMsg<string>>;
        else
            connection.OnPing = CancelAndWaitAsync<TimeSpan>;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => PublishAsync(connection.CreateClient(), caller.Token).WaitAsync(HangGuard));

        async ValueTask<T> CancelAndWaitAsync<T>(CancellationToken token)
        {
            caller.Cancel();
            await Task.Delay(Timeout.Infinite, token);
            throw new InvalidOperationException("not reached: the wait above ends in a cancellation");
        }
    }

    // ---------------------------------------------------------------- unknown liveness at the ingress

    [Theory]
    [InlineData(false)] // the probe goes unanswered, as it always does inside the reconnect grace
    [InlineData(true)] // the probe contradicts the delivery
    public async Task Ingress_HandsAResponseWithUnknownLivenessBack_AndNeverFailsItsWaiter(bool contradiction)
    {
        // Before: once its four attempts were spent the ingress published the channel's error
        // instead, and the waiter, reachable again by then, failed on a response that succeeded.
        var publishes = contradiction ? 8 : 4; // the contradiction publishes twice per attempt
        for (var i = 0; i < publishes; i++)
            _client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.NoResponders);
        _client.NextOutcome = NatsDeliveryOutcome.Replied;
        _client.OutcomeForProbe = _ => contradiction ? NatsDeliveryOutcome.Replied : NatsDeliveryOutcome.NoReply;
        var clock = new VirtualTimeProvider();
        var channel = CreateChannel(_client, clock);

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => DeliverThroughTheIngressAsync(channel, clock));

        var sent = _client.Requests.Where(request => !request.Probe).ToList();
        Assert.Equal(publishes, sent.Count);
        Assert.All(sent, request => Assert.Contains("\"Success\":true", request.Payload!, StringComparison.Ordinal));
        VerifyDeletes(Times.Never());
    }

    // ---------------------------------------------------------------- an unreachable channel

    [Theory]
    [InlineData(false)] // the publish itself fails
    [InlineData(true)] // nobody is listening, and the look-up of the registrations fails
    public async Task Ingress_HandsAResponseBack_WhenTheChannelCannotBeReached(bool duringTheLookup)
    {
        // Before: the ingress published the client's error as the waiter's failure, and it was the
        // first thing to get through when the channel came back, instead of the response.
        var outage = new NatsException("can not connect uris: nats://localhost:4222");
        var failures = 4; // as many as the ingress has attempts
        Exception? NextFailure() => failures-- > 0 ? outage : null;
        var sent = new List<string>();
        var client = ChannelClient(sent, () => !duringTheLookup && NextFailure() is { } failure
            ? Task.FromException<NatsDeliveryOutcome>(failure)
            : Task.FromResult(duringTheLookup ? NatsDeliveryOutcome.NoResponders : NatsDeliveryOutcome.Replied));
        var clock = new VirtualTimeProvider();
        var store = new NatsRecoveryStateStore(
            new FakeNatsKvStore { GetFailure = _ => duringTheLookup ? NextFailure() : null },
            Options.Create(new NatsAsyncResponseChannelOptions()),
            NullLogger<NatsRecoveryStateStore>.Instance,
            clock);
        var channel = CreateChannel(client, clock, store);

        var thrown = await Assert.ThrowsAsync<NatsException>(() => DeliverThroughTheIngressAsync(channel, clock));

        Assert.Same(outage, thrown); // what a direct caller of the publisher catches stays the client's own
        Assert.Equal(4, sent.Count);
        Assert.All(sent, payload => Assert.Contains("\"Success\":true", payload, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Ingress_StillFailsTheWaiter_OfAResponseThatCanNeverGetThrough()
    {
        // The other side of the rule above: a refusal of the message itself is no outage.
        var refusals = 1;
        var sent = new List<string>();
        var client = ChannelClient(sent, () => refusals-- > 0
            ? Task.FromException<NatsDeliveryOutcome>(new InvalidDataException("exceeds the NATS server's max_payload"))
            : Task.FromResult(NatsDeliveryOutcome.Replied));
        var clock = new VirtualTimeProvider();

        await DeliverThroughTheIngressAsync(CreateChannel(client, clock), clock);

        Assert.Equal(2, sent.Count);
        Assert.Contains("\"Success\":false", sent[1], StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARecoveryCallbacksOwnFailure_IsNotMarkedAsAnOutageOfTheChannel()
    {
        // The callback runs inside the publish and may use a NATS connection of its own.
        _client.NextOutcome = NatsDeliveryOutcome.NoResponders;
        _store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([new RecoveryState
            {
                CorrelationId = "corr",
                RegistrationId = Guid.NewGuid(),
                PayloadTypeFullName = typeof(OperationResult).FullName,
                ResumeCallback = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(INatsRecoverySpy).FullName!,
                    MethodName = nameof(INatsRecoverySpy.ResumeAsync),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
                }
            }]);
        await using var services = new ServiceCollection().AddSingleton<INatsRecoverySpy, FailingRecovery>().BuildServiceProvider();
        var channel = CreateChannel(_client, services: services);

        Exception? failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => PublishAsync(channel, PublishKind.Response));

        for (; failure is not null; failure = failure.InnerException)
            Assert.False(ChannelOutage.IsMarked(failure), failure.GetType().Name);
    }

    // ---------------------------------------------------------------- a flush or save that fails

    [Fact]
    public async Task AFlushWhoseConnectionDropped_IsAConnectionError_NotACancellation()
    {
        // Before: the client's token-less cancellation came through, and read as the caller's own.
        var connection = new ScriptedConnection { OnPing = static _ => throw new OperationCanceledException() };
        using var requester = new NatsRawRequester(connection.Object);

        var thrown = await Assert.ThrowsAsync<NatsException>(() => requester.FlushAsync(CancellationToken.None));
        Assert.IsAssignableFrom<OperationCanceledException>(thrown.InnerException);

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => requester.FlushAsync(cancelled.Token));
    }

    [Fact]
    public async Task ARegistrationWhoseFlushFailed_IssuesNoDelete_ForTheReconnectToHoldUp()
    {
        // Before: a delete of the registration that was never saved held the caller for two drain budgets.
        var failure = new NatsException("connection lost");
        _client.FlushBehavior = _ => Task.FromException(failure);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .Returns(new TaskCompletionSource<bool>().Task);
        var channel = CreateChannel(_client);

        var thrown = await Assert.ThrowsAsync<NatsException>(
            () => channel.CreateResponseWaiter<OperationResult>("corr").WaitAsync(HangGuard));

        Assert.Same(failure, thrown);
        Assert.Equal(1, _client.SubscriptionDisposeCount);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task ARegistrationWhoseSaveFailed_DoesNotHoldItsCallerForTheDelete()
    {
        // Before: the caller waited two drain budgets for a delete that waits for the reconnect.
        var failure = new NatsException("connection lost");
        var reconnected = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(failure);
        _store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .Returns(reconnected.Task);
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel>();
        var channel = CreateChannel(_client, logger: logger);

        var thrown = await Assert.ThrowsAsync<NatsException>(
            () => channel.CreateResponseWaiter<OperationResult>("corr").WaitAsync(HangGuard));

        Assert.Same(failure, thrown);
        Assert.Equal(1, _client.SubscriptionDisposeCount); // nothing left that could swallow a response
        VerifyDeletes(Times.Once()); // the save may have committed

        // The delete outlives the call, and its own failure is still accounted for.
        reconnected.SetException(new NatsException("the client gave up reconnecting"));
        using var guard = new CancellationTokenSource(HangGuard);
        while (!logger.HasEntry(LogLevel.Error, "Failed to delete recovery state for correlationId corr"))
            await Task.Delay(5, guard.Token);
    }

    // ---------------------------------------------------------------- failures that cannot be read

    [Theory]
    [InlineData("throwing message", nameof(ThrowingMessageFailure))]
    [InlineData("null message", nameof(NullMessageFailure))]
    [InlineData("throwing stack trace", "the job failed")]
    public async Task SetException_WithAnExceptionThatCannotBeRead_StillFailsTheWaiter(string unreadable, string expected)
    {
        // Before: a throwing getter escaped SetException, and a null message lost the type name.
        Exception failure = unreadable switch
        {
            "throwing message" => new ThrowingMessageFailure(),
            "null message" => new NullMessageFailure(),
            _ => new ThrowingStackTraceFailure("the job failed")
        };
        var channel = CreateChannel(_client);
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");

        await channel.SetException(failure, "corr");

        var received = await Assert.ThrowsAsync<Exception>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        Assert.Equal(expected, received.Message);
    }

    // ---------------------------------------------------------------- ending a wait, recovery kept

    [Fact]
    public async Task EndingAWaitWithRecoveryKept_LeavesTheRegistration_AndNoLaterDisposeDeletesIt()
    {
        var channel = CreateChannel(_client);
        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");

        await EndKeepingRecoveryAsync(waiter).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        Assert.Equal(1, _client.SubscriptionDisposeCount);

        await EndKeepingRecoveryAsync(waiter).WaitAsync(HangGuard);
        await waiter.DisposeAsync();
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task EndingAWaitWithRecoveryKept_DeletesTheRegistration_WhenTheDrainStillDeliversTheResponse()
    {
        var predicate = new GatedPredicate(terminal: true);
        var channel = CreateChannel(_client);
        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr", predicate.EvaluateAsync);
        _client.Push(SuccessEnvelope("won"));
        await predicate.Entered.WaitAsync(HangGuard);

        var ending = EndKeepingRecoveryAsync(waiter);
        VerifyDeletes(Times.Never());
        predicate.Release();
        await ending.WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
        Assert.Equal("won", (await waiter.ResponseTask).Message);
        await waiter.DisposeAsync();
        VerifyDeletes(Times.Once());
    }

    [Fact]
    public async Task EndingAWaitWithRecoveryKept_IsNotUndoneByAPlainDisposeDuringItsDrain()
    {
        var predicate = new GatedPredicate(terminal: false); // a progress message: it ends nothing
        var channel = CreateChannel(_client);
        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr", predicate.EvaluateAsync);
        _client.Push(SuccessEnvelope("progress"));
        await predicate.Entered.WaitAsync(HangGuard);

        var ending = EndKeepingRecoveryAsync(waiter);
        var disposal = waiter.DisposeAsync().AsTask(); // would issue its delete before it first waits
        predicate.Release();
        await Task.WhenAll(ending, disposal).WaitAsync(HangGuard);

        Assert.True(waiter.ResponseTask.IsCanceled);
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADispose_ReturnsOnlyOnceTheResponseTaskIsTerminal(bool keepingRecovery)
    {
        // Before: it returned with the cleanup. ResponseTask completes a moment behind that, so a
        // flow step that looked at it next could take a delivered response for none.
        var response = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = new NatsAsyncResponseWaiter<OperationResult>(response.Task, () => ValueTask.CompletedTask, () => ValueTask.CompletedTask);

        var ending = keepingRecovery ? EndKeepingRecoveryAsync(waiter) : waiter.DisposeAsync().AsTask();
        Assert.False(ending.IsCompleted);

        response.SetException(new InvalidOperationException("the remote job failed"));
        await ending.WaitAsync(HangGuard); // the wait's failure is its caller's to observe, not the dispose's
    }

    // ---------------------------------------------------------------- helpers

    private NatsAsyncResponseChannel CreateChannel(
        INatsResponseChannelClient client,
        TimeProvider? clock = null,
        IRecoveryStateStore? store = null,
        ServiceProvider? services = null,
        ILogger<NatsAsyncResponseChannel>? logger = null) => new(
        (services ?? _services).GetRequiredService<IServiceScopeFactory>(),
        client,
        store ?? _store.Object,
        Options.Create(new NatsAsyncResponseChannelOptions()),
        new AsyncResponseContextPropagation([]),
        logger ?? NullLogger<NatsAsyncResponseChannel>.Instance,
        clock ?? new VirtualTimeProvider());

    /// <summary>A channel client that records what is published and answers it as scripted; probes find nobody.</summary>
    private static INatsResponseChannelClient ChannelClient(List<string> sent, Func<Task<NatsDeliveryOutcome>> answer)
    {
        var client = new Mock<INatsResponseChannelClient>();
        client
            .Setup(c => c.RequestAsync(It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<bool>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns<string, string?, bool, TimeSpan, CancellationToken>((_, payload, probe, _, _) =>
            {
                if (probe)
                    return Task.FromResult(NatsDeliveryOutcome.NoResponders);

                sent.Add(payload!);
                return answer();
            });
        return client.Object;
    }

    /// <summary>One broker delivery through the ingress, its retry pauses crossed on the virtual clock.</summary>
    private async Task DeliverThroughTheIngressAsync(NatsAsyncResponseChannel channel, VirtualTimeProvider clock)
    {
        var ingress = new AsyncResponseIngress(
            channel,
            channel,
            new WorkerJobExecutor(_services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance,
            _timeProvider: clock);

        var delivery = ingress.HandleResponseMessageAsync("""{"Status":2}""", "corr");
        using var guard = new CancellationTokenSource(HangGuard);
        while (!delivery.IsCompleted)
        {
            guard.Token.ThrowIfCancellationRequested();
            if (clock.NextTimerDueAt is not null)
                clock.Advance(TimeSpan.FromSeconds(2));
            else
                await Task.Delay(5, guard.Token);
        }

        await delivery;
    }

    private void VerifyDeletes(Times times)
        => _store.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    private static Task PublishAsync(NatsAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    private static Task<NatsDeliveryOutcome> PublishAsync(NatsResponseChannelClient client, CancellationToken cancellationToken = default)
        => client.RequestAsync("subj", "payload", probe: false, TimeSpan.FromSeconds(1), cancellationToken);

    private static Task EndKeepingRecoveryAsync(IAsyncResponseWaiter<OperationResult> waiter)
        => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();

    private static string SuccessEnvelope(string message) => JsonSerializer.Serialize(new AsyncResponseEnvelope<OperationResult>
    {
        Success = true,
        Payload = new OperationResult { Status = OperationStatus.Completed, Message = message }
    }, AsyncResponseEnvelopeOptions<OperationResult>.Instance);

    /// <summary>What a server says of one client connection.</summary>
    private static INatsServerInfo Named(string serverId, ulong clientId)
        => Mock.Of<INatsServerInfo>(info => info.Id == serverId && info.ClientId == clientId);

    /// <summary>A recovery target whose own NATS connection is down.</summary>
    private sealed class FailingRecovery : INatsRecoverySpy
    {
        public Task ResumeAsync(OperationResult payload, string correlationId) => throw new NatsException("the callback's connection is down");

        public Task FailAsync(Exception exception, string correlationId) => throw new NotSupportedException("not used by these tests");
    }

    private sealed class ThrowingMessageFailure : Exception
    {
        public override string Message => throw new InvalidOperationException("message getter");
    }

    private sealed class NullMessageFailure : Exception
    {
        public override string Message => null!;
    }

    private sealed class ThrowingStackTraceFailure(string message) : Exception(message)
    {
        public override string? StackTrace => throw new InvalidOperationException("stack trace getter");
    }

    /// <summary>An <c>Until</c> predicate that holds the delivery it was given until it is released.</summary>
    private sealed class GatedPredicate(bool terminal)
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;

        public void Release() => _released.TrySetResult();

        public async ValueTask<bool> EvaluateAsync(OperationResult response)
        {
            _entered.TrySetResult();
            await _released.Task;
            return terminal;
        }
    }

    /// <summary>
    /// A mocked client connection whose requests are answered or fail as scripted, with its pings,
    /// its connection events and the server's description of it under the test's control.
    /// </summary>
    private sealed class ScriptedConnection
    {
        private readonly Mock<INatsConnection> _connection = new();
        private int _pings;
        private int _probes;

        public ScriptedConnection()
        {
            _connection.SetupGet(c => c.ServerInfo).Returns(() => ServerInfo);
            _connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Open);
            _connection
                .Setup(c => c.RequestAsync<string?, string>(
                    It.IsAny<string>(),
                    It.IsAny<string?>(),
                    It.IsAny<NatsHeaders?>(),
                    It.IsAny<INatsSerialize<string?>?>(),
                    It.IsAny<INatsDeserialize<string>?>(),
                    It.IsAny<NatsPubOpts?>(),
                    It.IsAny<NatsSubOpts?>(),
                    It.IsAny<CancellationToken>()))
                .Returns<string, string?, NatsHeaders?, INatsSerialize<string?>?, INatsDeserialize<string>?, NatsPubOpts?, NatsSubOpts?, CancellationToken>(
                    (subject, _, headers, _, _, _, _, token) => subject.Contains(".nobody-", StringComparison.Ordinal) || subject.StartsWith("nobody-", StringComparison.Ordinal)
                        ? ValueTask.FromException<NatsMsg<string>>(new NatsNoRespondersException()) // the subject beside the waiters', on which nobody listens
                        : RespondAsync(isProbe: headers is not null && headers.ContainsKey(NatsChannelHeaders.Probe), token));
            _connection
                .Setup(c => c.PingAsync(It.IsAny<CancellationToken>()))
                .Returns<CancellationToken>(token =>
                {
                    Interlocked.Increment(ref _pings);
                    return OnPing(token);
                });
        }

        public INatsConnection Object => _connection.Object;

        public INatsServerInfo? ServerInfo { get; set; }

        /// <summary>How a request fails; <c>null</c> answers it.</summary>
        public Func<Exception?> Failure { get; set; } = static () => new NatsNoRespondersException();

        /// <summary>How a presence probe ends, where that differs from <see cref="Failure"/>.</summary>
        public Func<CancellationToken, ValueTask<NatsMsg<string>>>? OnProbe { get; set; }

        public Func<CancellationToken, ValueTask<TimeSpan>> OnPing { get; set; } = static _ => ValueTask.FromResult(TimeSpan.FromMilliseconds(1));

        public int Pings => Volatile.Read(ref _pings);

        public int Probes => Volatile.Read(ref _probes);

        public NatsResponseChannelClient CreateClient() => new(new NatsRawRequester(Object));

        public void RaiseDisconnected()
            => _connection.Raise(c => c.ConnectionDisconnected += null, _connection.Object, new NatsEventArgs("disconnected"));

        public void RaiseOpened()
            => _connection.Raise(c => c.ConnectionOpened += null, _connection.Object, new NatsEventArgs("opened"));

        private ValueTask<NatsMsg<string>> RespondAsync(bool isProbe, CancellationToken token)
        {
            if (isProbe)
            {
                Interlocked.Increment(ref _probes);
                if (OnProbe is { } probe)
                    return probe(token);
            }

            return Failure() is { } failure
                ? ValueTask.FromException<NatsMsg<string>>(failure)
                : ValueTask.FromResult(new NatsMsg<string>("reply", replyTo: null, 0, headers: null, data: "ack", connection: null));
        }
    }
}
