using AsyncResponse.Channels.NATS;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using System.Collections.Concurrent;
using Xunit;
using PublishKind = AsyncResponse.Tests.NatsChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS channel: a lost response that NATS cannot tell from a delivered one, a slow waiter that has taken its response,
/// waits and publishes around an outage, registrations whose delete has failed, and how much the recovery bucket is asked.
/// </summary>
public sealed class Round71NatsChannelTests : IAsyncDisposable
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromHours(1);
    private static readonly string Subject = new NatsSubjectSchema("asyncresponse").ResponseSubject("corr");

    private readonly NatsServerDouble _server = new();
    private readonly List<NatsConnection> _connections = [];
    private readonly List<INatsSub<string>> _listeners = []; // the client drops a subscription that nobody refers to
    private readonly Mock<IRecoveryStateStore> _registrations = new();
    private readonly Recovery _recovery = new();
    private readonly RecordingThrowingLogger<NatsAsyncResponseChannel> _log = new();
    private readonly ServiceProvider _services;

    public Round71NatsChannelTests()
    {
        _services = new ServiceCollection().AddSingleton<INatsRecoverySpy>(_recovery).BuildServiceProvider();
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

    // ---------------------------------------------------------------- silence that proves nothing

    [Theory]
    [InlineData("nobody else")]
    [InlineData("a wildcard subscription")] // nats sub ">"
    [InlineData("no inbox")] // the server does not let this user subscribe to it, so it hears no answer at all
    public async Task AResponseWhoseWaiterIsGone_IsRecovered_OrHandedBackWhereNatsCannotSaySo(string listener)
    {
        RegisterCallbacks();
        await LetListenAsync(listener);

        var failure = await EndOf(PublishAsync(CreateChannel(Connect()), PublishKind.RawJson));

        if (listener == "nobody else")
        {
            Assert.Null(failure);
            Assert.Equal(1, _recovery.Resumed);
            return;
        }

        // Counted as delivered, it would be lost: nobody has it.
        var reason = Assert.IsType<RecoveryStateUnconfirmedException>(failure).InnerException!.Message;
        Assert.Contains("inbox", reason, StringComparison.Ordinal);
        Assert.Contains("asyncresponse.response.>", reason, StringComparison.Ordinal);
        Assert.Equal(0, _recovery.Resumed);
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData("nobody else", 0)]
    [InlineData("a wildcard subscription", 1)]
    [InlineData("no inbox", 1)]
    public async Task AHostThatWouldNotHearThatNobodyListens_SaysSoAtItsStart(string listener, int warnings)
    {
        await LetListenAsync(listener);
        IResponseChannelStartupProbe channel = CreateChannel(new NatsResponseChannelClient(new NatsRawRequester(Connect(), jetStream: NoStreams())));

        await channel.VerifyConfigurationAsync(CancellationToken.None);

        Assert.Equal(warnings, _log.CountEntries(LogLevel.Warning, "does not tell this host when nobody listens"));
        Assert.Equal(warnings, _log.CountEntries(LogLevel.Warning, "inbox"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the client does not tell a waiting request that its connection is gone
    public async Task AConnectionLostWhileTheChannelAsksWhetherAnybodyIsThere_LeavesThePublishUnconfirmed(bool lost)
    {
        RegisterCallbacks();
        await ListenAsync(Subject); // a waiter whose host has vanished acknowledges nothing
        var channel = CreateChannel(Connect());
        _server.Holds = static (subject, probe) => subject == Subject && probe;

        var publish = PublishAsync(channel, PublishKind.RawJson);
        await _server.Holding.Task.WaitAsync(HangGuard); // the server has the message, and the question is out
        if (lost)
            await _server.DisposeAsync();
        var failure = await EndOf(publish);

        if (lost)
            Assert.Contains("may never have reached the server", Assert.IsType<RecoveryStateUnconfirmedException>(failure).InnerException!.Message, StringComparison.Ordinal);
        else
            Assert.Null(failure);
    }

    [Theory]
    [InlineData(false, false, nameof(NatsDeliveryOutcome.NoReply))]
    [InlineData(true, false, nameof(NatsDeliveryOutcome.AnsweredByOthers))]
    [InlineData(false, true, nameof(NatsDeliveryOutcome.NoReply))]
    [InlineData(true, true, nameof(NatsDeliveryOutcome.AnsweredByOthers))]
    public async Task Silence_IsADelivery_OnlyWhereNobodyCouldHaveBeenHeard(bool deaf, bool silentBefore, string outcome)
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedServer(clock);
        var client = new NatsResponseChannelClient(server, clock);
        if (silentBefore) // the next messages for such a waiter take half a second
            await PublishAsync(clock, client, seconds: 7);
        server.OthersListen = () => Task.FromResult(deaf);

        Assert.Equal(outcome, await PublishAsync(clock, client, seconds: silentBefore ? 0.5 : 7));
    }

    [Theory]
    [InlineData("lost while the waiter was asked")]
    [InlineData("lost while the server was asked")]
    [InlineData("replaced while the waiter was asked")]
    [InlineData("replaced while the server was asked")]
    [InlineData("the server does not answer")]
    public async Task SilenceOnAConnectionThatHasFailed_IsNoDelivery(string what)
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedServer(clock) { CurrentConnection = Named("one") };
        void Fail()
        {
            if (what.StartsWith("lost", StringComparison.Ordinal))
                server.IsDisconnected = true;
            else
                server.CurrentConnection = Named("two");
        }

        if (what.EndsWith("the waiter was asked", StringComparison.Ordinal))
            server.OnQuestion = Fail;
        else if (what.EndsWith("the server was asked", StringComparison.Ordinal))
            server.OthersListen = () =>
            {
                Fail();
                return Task.FromResult(false);
            };
        else
            server.OthersListen = static () => Task.FromException<bool>(new TimeoutException("did not finish within 7s"));

        Assert.Equal(nameof(NatsDeliveryOutcome.Unconfirmed), await PublishAsync(clock, new NatsResponseChannelClient(server, clock), seconds: 7));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BesideAWildcardSubscription_OnlyAResponseThatSomebodyMayStillWaitFor_IsHandedBack(bool registered)
    {
        // A late duplicate has no registration left. Handed back, it would return for ever on a broker without a limit.
        if (registered)
            RegisterCallbacks();
        else
            _registrations.Setup(s => s.GetAllAsync("corr", It.IsAny<CancellationToken>())).ReturnsAsync([]);
        var clock = new VirtualTimeProvider();
        var server = new ScriptedServer(clock) { OthersListen = static () => Task.FromResult(true) };

        var failure = await EndOf(clock, PublishAsync(CreateChannel(new NatsResponseChannelClient(server, clock), clock), PublishKind.RawJson));

        Assert.Equal(registered ? typeof(RecoveryStateUnconfirmedException) : null, failure?.GetType());
        Assert.Equal(0, _recovery.Resumed + _recovery.Failed);
    }

    [Fact]
    public async Task AProcessWithoutItsInbox_SaysWhatIsWrong_AlthoughItCannotLookUpTheRegistrationsEither()
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedServer(clock) { OthersListen = static () => Task.FromResult(true) };
        var kv = new FakeNatsKvStore { GetFailure = static _ => new NatsNoReplyException() };
        var channel = CreateChannel(new NatsResponseChannelClient(server, clock), clock, CreateStore(kv, clock));

        var failure = Assert.IsType<RecoveryStateUnconfirmedException>(await EndOf(clock, PublishAsync(channel, PublishKind.RawJson)));

        Assert.Contains("inbox", failure.InnerException!.Message, StringComparison.Ordinal);
        Assert.IsType<NatsNoReplyException>(failure.InnerException.InnerException);
    }

    [Fact]
    public void ARefusedInbox_IsReportedByName_Once_AndNoOtherSubject()
    {
        // The server says so on the connection only. Every request then looks like one that nobody has answered.
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new Mock<INatsConnection>();
        connection.SetupGet(c => c.Opts).Returns(NatsOpts.Default);
        using var requester = new NatsRawRequester(connection.Object, logger: logger);

        Refuse("orders.>"); // the application's own
        Assert.Equal(0, logger.CountEntries(LogLevel.Error, "may not subscribe"));
        Refuse("_INBOX.abc.*");
        Refuse("_INBOX.abc.*"); // after a reconnect

        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "may not subscribe to '_INBOX.abc.*'"));

        void Refuse(string subject)
            => connection.Raise(c => c.ServerError += null, connection.Object, new NatsServerErrorEventArgs($"Permissions Violation for Subscription to \"{subject}\""));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)] // the connection has just been lost
    public async Task AServerThatCannotBeAskedAtTheStart_IsNoReasonForTheWarning(bool answersNothing)
    {
        var client = new Mock<INatsResponseChannelClient>();
        client.Setup(c => c.FindCapturingStreamAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync((NatsSubjectCapture?)null);
        client.Setup(c => c.MissesNoRespondersAsync("asyncresponse.response.*", It.IsAny<CancellationToken>()))
            .ThrowsAsync(answersNothing ? new TimeoutException("did not finish within 7s") : new NatsException("can not connect uris: nats://localhost:4222"));

        await ((IResponseChannelStartupProbe)CreateChannel(client.Object)).VerifyConfigurationAsync(CancellationToken.None);

        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "NATS"));
        client.Verify(c => c.MissesNoRespondersAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Theory]
    [InlineData(false, 1)] // the user may not list streams, or the server has no JetStream: that says nothing about the subjects
    [InlineData(true, 0)]  // the server is away, and each question would hold up the start
    public async Task TheStartGoesOn_WithoutTheSecondQuestion_OnlyWhileTheServerIsAway(bool away, int asked)
    {
        var client = new Mock<INatsResponseChannelClient>();
        client.Setup(c => c.FindCapturingStreamAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ThrowsAsync(new TimeoutException("did not finish within 10s"));
        client.SetupGet(c => c.IsDisconnected).Returns(away);
        client.Setup(c => c.MissesNoRespondersAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);

        await ((IResponseChannelStartupProbe)CreateChannel(client.Object)).VerifyConfigurationAsync(CancellationToken.None);

        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "Could not ask NATS at startup whether a JetStream stream captures"));
        Assert.Equal(asked, _log.CountEntries(LogLevel.Warning, "does not tell this host when nobody listens"));
    }

    // ---------------------------------------------------------------- a slow waiter that has its response

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheNextWaitOnAnId_NeverGetsTheResponseThatTheOneBeforeHasTaken(bool busy)
    {
        var connection = Connect();
        var waiting = CreateChannel(connection);
        var publishing = CreateUnhurriedChannel();
        var free = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!busy)
            free.SetResult();
        await using var first = await waiting.CreateResponseWaiter<OperationResult>("corr", UntilCompleted(free.Task));
        await publishing.SetResponse(new OperationResult { Status = OperationStatus.Running }, "corr");

        var publish = (busy ? CreateChannel(Connect(), patient: true) : publishing).SetResponse(Done("first"), "corr");
        if (busy)
        {
            // Nobody has acknowledged it in time, and the waiter has the question whether anybody is there behind it. The
            // server lists the question before it sends it on, and answers the ping after that. A question that is still on
            // its way when the wait ends is lost with the subscription.
            await EventuallyAsync(() => _server.Published.Any(message => message.Subject == Subject && message.Probe));
            await connection.PingAsync();
            _server.Holds = static (subject, probe) => subject == Subject && !probe; // a second copy would arrive late
            free.SetResult();
        }

        Assert.Equal("first", (await first.ResponseTask.WaitAsync(HangGuard)).Message);
        await first.DisposeAsync();
        await using var second = await waiting.CreateResponseWaiter<OperationResult>("corr");
        await Task.WhenAny(publish, _server.Holding.Task).WaitAsync(HangGuard);
        _server.Release();
        Assert.Null(await EndOf(publish));
        await publishing.SetResponse(Done("second"), "corr");

        Assert.Equal("second", (await second.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.Single(_server.Published, message => message.Body.Contains("\"first\"", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TheNextWaitOnAnId_KnowsWhatTheOneBeforeHasTaken()
    {
        // The question arrives when the first wait has ended, and only the next one is there to answer it.
        var waiting = CreateChannel(Connect());
        var publishing = CreateUnhurriedChannel();
        var free = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = await waiting.CreateResponseWaiter<OperationResult>("corr", UntilCompleted(free.Task));
        await publishing.SetResponse(new OperationResult { Status = OperationStatus.Running }, "corr");
        _server.Holds = static (subject, probe) => subject == Subject && probe;

        var publish = CreateChannel(Connect(), patient: true).SetResponse(Done("first"), "corr");
        await _server.Holding.Task.WaitAsync(HangGuard);
        free.SetResult();
        Assert.Equal("first", (await first.ResponseTask.WaitAsync(HangGuard)).Message);
        await first.DisposeAsync();
        await using var second = await waiting.CreateResponseWaiter<OperationResult>("corr");
        _server.Release();
        Assert.Null(await EndOf(publish));
        await publishing.SetResponse(Done("second"), "corr");

        Assert.Equal("second", (await second.ResponseTask.WaitAsync(HangGuard)).Message);
    }

    [Theory]
    [InlineData(true, nameof(NatsDeliveryOutcome.Replied))]
    [InlineData(false, nameof(NatsDeliveryOutcome.Present))] // it came after the message, or its host is of an older version
    public async Task AWaiterThatAnswersOnlyTheQuestion_HasTheMessage_WhenItSaysSo(bool read, string outcome)
    {
        var clock = new VirtualTimeProvider();
        var server = new ScriptedServer(clock) { Read = read };
        var client = new NatsResponseChannelClient(server, clock);

        Assert.Equal(outcome, await PublishAsync(clock, client, seconds: 5));

        var (id, asked) = (Assert.Single(server.Messages), Assert.Single(server.Questions));
        Assert.Equal(id, asked);
        Assert.InRange(id.Length, 1, NatsChannelHeaders.MaxMessageIdLength);
    }

    [Fact]
    public async Task AWaiter_SaysOfEachMessage_WhetherItHasReadIt()
    {
        await using var waiter = await CreateChannel(Connect()).CreateResponseWaiter<OperationResult>("corr", static _ => new ValueTask<bool>(false));
        var publisher = Connect();
        var progress = AsyncResponseEnvelopeJson.SerializeRawSuccess("""{"Status":1}""");

        Assert.Null(await AskAsync("one")); // a message, acknowledged without a word more
        Assert.Equal("1", await AskAsync("one", probe: true));
        Assert.Equal("0", await AskAsync("two", probe: true));
        Assert.Null(await AskAsync(null, probe: true)); // the watchdog's question

        // The sender chooses the name. A waiter remembers no long ones, and not very many.
        var longName = new string('x', NatsChannelHeaders.MaxMessageIdLength + 1);
        await AskAsync(longName);
        Assert.Null(await AskAsync(longName, probe: true));
        for (var i = 0; i < 100; i++)
            await AskAsync($"later-{i}");
        Assert.Equal("1", await AskAsync("later-0", probe: true));
        Assert.Equal("0", await AskAsync("one", probe: true));

        async Task<string?> AskAsync(string? id, bool probe = false)
        {
            var headers = new NatsHeaders();
            if (probe)
                headers[NatsChannelHeaders.Probe] = "1";
            if (id is not null)
                headers[NatsChannelHeaders.MessageId] = id;
            var answer = await publisher.RequestAsync<string, string>(Subject, probe ? "" : progress, headers, replyOpts: new NatsSubOpts { Timeout = HangGuard });
            return answer.Headers is { } said && said.TryGetValue(NatsChannelHeaders.Read, out var read) ? read.ToString() : null;
        }
    }

    [Fact]
    public async Task AWaiterOnAHostOfAnOlderVersion_GetsTheMessageOnceMore()
    {
        // It answers the question without saying what it has read, which can as well mean that it came later.
        var older = Connect();
        await using var subscription = await older.SubscribeCoreAsync<string>(Subject);
        await older.PingAsync(); // the server has it
        var received = new ConcurrentQueue<bool>();
        var answering = Task.Run(async () =>
        {
            await foreach (var message in subscription.Msgs.ReadAllAsync())
            {
                var isProbe = message.Headers is { } headers && headers.ContainsKey(NatsChannelHeaders.Probe);
                received.Enqueue(isProbe);
                if (isProbe || received.Count > 1)
                    await older.PublishAsync(message.ReplyTo!, "");
            }
        });

        Assert.Null(await EndOf(PublishAsync(CreateChannel(Connect(), patient: true), PublishKind.RawJson)));

        Assert.Equal([false, true, false], received.Take(3)); // on a slow machine a question about the second copy follows
        await subscription.DisposeAsync();
        await answering.WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- a wait that begins during an outage

    [Theory]
    [InlineData(null, 30)]
    [InlineData(12, 12)]
    [InlineData(3_600, 30)]
    public async Task AWaitThatBeginsWhileNatsIsAway_FailsWithinThirtySeconds_AsAnOutageOfTheChannel(int? timeoutSeconds, int failsAfterSeconds)
    {
        var clock = new VirtualTimeProvider();
        var subscribing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var client = new FakeNatsResponseChannelClient
        {
            SubscribeBehavior = async token => // the client waits for the connection, for as long as that takes
            {
                subscribing.TrySetResult();
                await Task.Delay(Timeout.Infinite, token);
            }
        };

        var wait = CreateChannel(client, clock).CreateResponseWaiter<OperationResult>("corr", timeout: timeoutSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null);
        await subscribing.Task.WaitAsync(HangGuard);
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(failsAfterSeconds), clock.NextTimerDueAt);
        clock.Advance(TimeSpan.FromSeconds(failsAfterSeconds));

        var failure = Assert.IsType<TimeoutException>(await EndOf(wait));
        Assert.True(ChannelOutage.IsMarked(failure)); // a flow does not take it for its step's failure
        Assert.Contains("No remote operation was triggered", failure.Message, StringComparison.Ordinal);
        _registrations.Verify(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Theory]
    [InlineData("no connection yet", true)]
    [InlineData("lost during the flush", true)]
    [InlineData("JetStream has no leader", true)]
    [InlineData("JetStream does not answer", true)]
    [InlineData("given up", false)] // for good: only a restart helps, and another host can take the job
    [InlineData("forbidden", false)]
    [InlineData("too many subscriptions", false)]
    [InlineData("too many registrations", false)]
    public async Task AWaitThatCannotBeRegistered_SaysWhetherTheChannelIsAway(string reason, bool outage)
    {
        var client = new FakeNatsResponseChannelClient();
        Exception failure = reason switch
        {
            "no connection yet" => new NatsException("can not connect uris: nats://localhost:4222"),
            "lost during the flush" => new NatsException("The NATS connection was lost before the server answered a PING."),
            "JetStream has no leader" => new NatsJSApiException(new ApiError { Code = 503, ErrCode = 10008, Description = "JetStream system temporarily unavailable" }),
            "JetStream does not answer" => new NatsJSPublishNoResponseException(),
            "given up" => new NatsConnectionFailedException("Maximum connection retry attempts exceeded"),
            "forbidden" => new NatsSubscriptionForbiddenException(Subject),
            "too many subscriptions" => new NatsSubscriptionLimitException(),
            _ => RecoveryRegistrationLimit.Exceeded("corr", 64, nameof(NatsAsyncResponseChannelOptions))
        };
        if (reason is "no connection yet" or "given up")
            client.SubscribeBehavior = _ => Task.FromException(failure);
        else if (reason is "lost during the flush" or "forbidden" or "too many subscriptions")
            client.FlushBehavior = _ => Task.FromException(failure);
        else
            _registrations.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>())).ThrowsAsync(failure);

        Assert.Same(failure, await EndOf(CreateChannel(client).CreateResponseWaiter<OperationResult>("corr")));

        Assert.Equal(outage, ChannelOutage.IsMarked(failure));
    }

    [Theory]
    [InlineData("the connection is lost", 1)]
    [InlineData("the client waits for the connection", 1)]
    [InlineData("the subject is forbidden", 3)]
    public async Task WaitsThatCannotBegin_AreReportedOnceAMinute_WhileNatsIsAway(string why, int errors)
    {
        // Every flow that waits for NATS tries again after a few seconds, and hundreds of them may wait.
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient();
        if (why == "the client waits for the connection")
            client.SubscribeBehavior = static token => Task.Delay(Timeout.Infinite, token);
        else
            client.FlushBehavior = _ => Task.FromException(why == "the connection is lost" ? new NatsException("connection lost") : new NatsSubscriptionForbiddenException(Subject));
        var channel = CreateChannel(client, clock);

        for (var i = 0; i < 3; i++)
            Assert.NotNull(await EndOf(clock, channel.CreateResponseWaiter<OperationResult>($"wait-{i}")));

        Assert.Equal(errors, _log.CountEntries(LogLevel.Error, string.Empty) + _log.CountEntries(LogLevel.Warning, string.Empty));
    }

    [Fact]
    public async Task WaitsThatCouldNotBegin_DoNotPushTheRegistrationOfAnEndedWaitOffTheList()
    {
        // Nobody knows whether their registrations were stored, and hardly any was. That of the ended wait is there.
        var store = new RegistrationsOutOfReach();
        var client = new FakeNatsResponseChannelClient();
        var channel = CreateChannel(client, new VirtualTimeProvider(), store);
        var ended = await channel.CreateResponseWaiter<OperationResult>("ended");
        store.IsAway = true;
        await ended.DisposeAsync();
        for (var i = 0; i <= OwedDeletes.Capacity; i++)
            Assert.NotNull(await EndOf(channel.CreateResponseWaiter<OperationResult>($"wait-{i}")));
        await EventuallyAsync(() => store.Refused.Count == OwedDeletes.Capacity + 2); // each of them owes its delete now

        store.IsAway = false;
        client.ReportReconnect();

        await EventuallyAsync(() => store.Deleted.Contains("ended"));
    }

    [Fact]
    public async Task AnOutageIsNoted_OnTheChannelsOwnException_NotOnTheOneTheClientSharesWithTheApplication()
    {
        // The client hands one instance to every JetStream publish without an answer. An application that publishes to a
        // subject without a stream gets it too, and that is no outage of the channel.
        var (adapter, store, _) = Adapter();
        store.Setup(s => s.TryUpdateAsync(It.IsAny<string>(), It.IsAny<string>(), 0UL, It.IsAny<INatsSerialize<string>?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new NatsResult<ulong>(NatsJSPublishNoResponseException.Default));

        var failure = await EndOf(CreateChannel(new FakeNatsResponseChannelClient(), store: CreateStore(adapter)).CreateResponseWaiter<OperationResult>("corr"));

        Assert.True(ChannelOutage.IsMarked(Assert.IsType<NatsJSPublishNoResponseException>(failure)));
        Assert.False(ChannelOutage.IsMarked(NatsJSPublishNoResponseException.Default));
    }

    [Fact]
    public async Task AWaitThatWasNeverRegistered_LeavesNoDeleteBehind_ForTheReconnect()
    {
        var clock = new VirtualTimeProvider();
        var subscribing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var client = new FakeNatsResponseChannelClient
        {
            SubscribeBehavior = _ =>
            {
                subscribing.TrySetResult();
                return subscribed.Task;
            }
        };

        var wait = CreateChannel(client, clock).CreateResponseWaiter<OperationResult>("corr");
        await subscribing.Task.WaitAsync(HangGuard);
        clock.Advance(TimeSpan.FromSeconds(30));
        Assert.IsType<TimeoutException>(await EndOf(wait));

        subscribed.SetResult(); // the connection is back, and the client subscribes after all
        await EventuallyAsync(() => client.SubscriptionDisposeCount == 1);
        VerifyDeletes(Times.Never());
    }

    // ---------------------------------------------------------------- a publish shortly after a reconnect

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishShortlyAfterAReconnect_WaitsUntilNobodyIsThereForCertain(PublishKind kind)
    {
        // The connection came back 86 seconds ago, so for four more a waiter may be on its way back.
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        clock.Advance(TimeSpan.FromSeconds(86));
        var began = clock.GetUtcNow();

        Assert.Null(await EndOf(clock, PublishAsync(channel, kind)));

        Assert.Equal(TimeSpan.FromSeconds(4), clock.GetUtcNow() - began);
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "may not have subscribed again yet"));
        Assert.Equal(1, _recovery.Resumed + _recovery.Failed);
        Assert.Single(client.Requests, request => !request.Probe);
    }

    [Fact]
    public async Task AJobThatAnswersEveryExceptionWithSetException_IsNotReportedAsFailed()
    {
        // Its first run begins ten seconds after the reconnect. In the second the time in doubt would end while
        // SetException asks who is there.
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        clock.Advance(TimeSpan.FromSeconds(10));

        Exception? refusal = null;
        for (var run = 1; run <= 5; run++)
        {
            refusal = await EndOf(clock, RunAsync());
            if (refusal is null)
                break;

            clock.Advance(TimeSpan.FromSeconds(5)); // until the transport runs the job again
        }

        Assert.Equal(0, _recovery.Failed);
        Assert.Null(refusal);
        Assert.Equal(1, _recovery.Resumed);

        async Task RunAsync()
        {
            try
            {
                await PublishAsync(channel, PublishKind.Response);
            }
            catch (Exception ex)
            {
                await channel.SetException(ex, "corr");
                throw;
            }
        }
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AWaiterThatIsBackMeanwhile_GetsTheResponse_FromTheSamePublish(PublishKind kind)
    {
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient();
        client.DeliveryOutcomes.Enqueue(NatsDeliveryOutcome.NoResponders);
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        var began = clock.GetUtcNow();
        client.OutcomeForProbe = _ => clock.GetUtcNow() - began < TimeSpan.FromSeconds(3) ? NatsDeliveryOutcome.NoResponders : NatsDeliveryOutcome.Replied;

        Assert.Null(await EndOf(clock, PublishAsync(channel, kind)));

        Assert.Equal(TimeSpan.FromSeconds(3), clock.GetUtcNow() - began);
        Assert.Equal(2, client.Requests.Count(request => !request.Probe));
        Assert.Equal(0, _recovery.Resumed + _recovery.Failed);
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData(PublishKind.Response, 20)]
    [InlineData(PublishKind.Exception, 20)]
    [InlineData(PublishKind.RawJson, 5)] // the ingress publishes one delivery up to four times
    public async Task AWaiterThatStaysAway_IsWaitedForForALimitedTime(PublishKind kind, int seconds)
    {
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        var began = clock.GetUtcNow();

        var failure = await EndOf(clock, PublishAsync(channel, kind));

        Assert.IsType<RecoveryStateUnconfirmedException>(failure);
        Assert.Equal(TimeSpan.FromSeconds(seconds), clock.GetUtcNow() - began);
        Assert.Equal(0, _recovery.Resumed + _recovery.Failed);
        VerifyDeletes(Times.Never());
    }

    [Fact]
    public async Task AJobThatPublishesItsOwnResponse_OutlastsTheGraceWithinFiveAttempts()
    {
        // The process of the wait has died. A job that fails runs again, and has done its work already.
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();

        Exception? refusal = null;
        for (var run = 1; run <= 5; run++)
        {
            refusal = await EndOf(clock, PublishAsync(channel, PublishKind.Response));
            if (refusal is null)
                break;

            Assert.IsType<RecoveryStateUnconfirmedException>(refusal);
            clock.Advance(TimeSpan.FromSeconds(5)); // until the transport runs the job again
        }

        Assert.True(refusal is null, "The job has been run five times and is dead-lettered.");
        Assert.Equal(1, _recovery.Resumed);
    }

    [Fact]
    public async Task AResponseWithoutAWaiter_OutlastsTheGraceWithinFiveDeliveries_AndNoneTakesLong()
    {
        // A broker that hands a message back at once.
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        var ingress = new AsyncResponseIngress(
            channel,
            channel,
            new WorkerJobExecutor(_services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance,
            _timeProvider: clock);

        Exception? refusal = null;
        for (var delivery = 1; delivery <= 5; delivery++)
        {
            var began = clock.GetUtcNow();
            refusal = await EndOf(clock, ingress.HandleResponseMessageAsync("""{"Status":2,"Message":"here"}""", "corr"));

            // Amazon SQS delivers a message again after 30 seconds unless it is told otherwise.
            Assert.InRange(clock.GetUtcNow() - began, TimeSpan.Zero, TimeSpan.FromSeconds(25));
            if (refusal is null)
                break;
        }

        Assert.True(refusal is null, "The response has been delivered five times and is dead-lettered.");
        Assert.Equal(1, _recovery.Resumed);
    }

    /// <summary>With such a response in every place, the answers that somebody does wait for would stand behind them.</summary>
    [Fact]
    public async Task AResponseInDoubt_GivesItsPlaceToTheNextOne()
    {
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();
        var ingress = new AsyncResponseIngress(
            channel,
            channel,
            new WorkerJobExecutor(_services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance,
            _timeProvider: clock);
        var places = new DeliverySlots(places: 1, waitingLimit: 16);
        Task? doubtful = null;

        // The next one may be taken, on a clock that nobody moves.
        await places.RunAsync(() => doubtful = HandleAsync(), "corr").WaitAsync(HangGuard);
        Assert.Equal(1, places.Waiting);

        Assert.IsType<RecoveryStateUnconfirmedException>(await EndOf(clock, doubtful!));
        Assert.Equal(0, places.Waiting);

        async Task HandleAsync()
        {
            await DeliverySlot.TakeTurnAsync();
            await ingress.HandleResponseMessageAsync("""{"Status":2,"Message":"here"}""", "corr");
        }
    }

    [Theory]
    [InlineData("the caller cancels")]
    [InlineData("the host stops")]
    public async Task ThePublishThatWaits_IsLetGo(string when)
    {
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders };
        using var stopping = new CancellationTokenSource();
        using var caller = new CancellationTokenSource();
        var channel = CreateChannel(client, clock, lifetime: Mock.Of<IHostApplicationLifetime>(lifetime => lifetime.ApplicationStopping == stopping.Token));
        client.ReportReconnect();

        var publish = channel.SetResponse(Done("here"), "corr", caller.Token);
        await EventuallyAsync(() => clock.NextTimerDueAt is not null); // it waits
        await (when == "the host stops" ? stopping : caller).CancelAsync();

        var failure = await EndOf(publish);
        if (when == "the host stops")
            Assert.IsType<RecoveryStateUnconfirmedException>(failure); // the transport delivers the response again
        else
            Assert.IsAssignableFrom<OperationCanceledException>(failure);
        Assert.Equal(0, _recovery.Resumed + _recovery.Failed);
    }

    [Fact]
    public async Task AWaiterThatIsOnlySilent_IsNotWaitedFor()
    {
        // It is there and busy. No time settles that.
        RegisterCallbacks();
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient { NextOutcome = NatsDeliveryOutcome.NoResponders, OutcomeForProbe = static _ => NatsDeliveryOutcome.NoReply };
        var channel = CreateChannel(client, clock);
        client.ReportReconnect();

        Assert.IsType<RecoveryStateUnconfirmedException>(await EndOf(PublishAsync(channel, PublishKind.Response)));

        Assert.Single(client.Requests, request => request.Probe);
    }

    // ---------------------------------------------------------------- a registration that could not be deleted

    [Fact]
    public async Task ARegistrationWhoseDeleteFailed_IsDeletedLater_WithoutAnotherCall()
    {
        // While JetStream elects its leaders after a restart, every request is refused.
        var clock = new VirtualTimeProvider();
        var refusals = 5;
        var gone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _registrations.Setup(s => s.TryDeleteAsync("corr", It.IsAny<Guid>(), It.IsAny<CancellationToken>())).Returns(() =>
        {
            if (Interlocked.Decrement(ref refusals) >= 0)
                return Task.FromException<bool>(new NatsException("no response"));

            gone.TrySetResult();
            return Task.FromResult(true);
        });
        var channel = CreateChannel(new FakeNatsResponseChannelClient(), clock);

        await (await channel.CreateResponseWaiter<OperationResult>("corr")).DisposeAsync();

        Assert.Null(await EndOf(clock, gone.Task));
    }

    [Fact]
    public async Task ALateResponse_RunsNoCallback_OfAWaitThatEndedDuringAnOutage()
    {
        var clock = new VirtualTimeProvider();
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv, clock);
        var client = new FakeNatsResponseChannelClient();
        var channel = CreateChannel(client, clock, store);
        var waiter = await RecoverablyAsync(channel);
        Assert.Single(kv.Entries);

        kv.DeleteException = new NatsException("connection lost");
        await waiter.DisposeAsync(); // the caller has given up
        kv.DeleteException = null;
        await EventuallyAsync(clock, () => kv.Entries.Count == 0);

        client.NextOutcome = NatsDeliveryOutcome.NoResponders;
        await PublishAsync(channel, PublishKind.Response);
        Assert.Equal(0, _recovery.Resumed + _recovery.Failed);
    }

    [Fact]
    public async Task TheRepeatedDelete_RunsOutsideTheContextOfTheWait()
    {
        // It serves every wait, and would keep the first one's Activity and log scope for as long as an outage lasts.
        var clock = new VirtualTimeProvider();
        var caller = new AsyncLocal<string?>();
        var seen = new ConcurrentQueue<string?>();
        var away = true;
        _registrations.Setup(s => s.TryDeleteAsync("corr", It.IsAny<Guid>(), It.IsAny<CancellationToken>())).Returns(() =>
        {
            seen.Enqueue(caller.Value);
            return Volatile.Read(ref away) ? Task.FromException<bool>(new NatsException("no response")) : Task.FromResult(true);
        });
        caller.Value = "a request";

        await (await CreateChannel(new FakeNatsResponseChannelClient(), clock).CreateResponseWaiter<OperationResult>("corr")).DisposeAsync();
        Assert.NotEmpty(seen);
        Assert.All(seen, static context => Assert.Equal("a request", context)); // what the wait has tried itself
        seen.Clear();
        Volatile.Write(ref away, false);
        await EventuallyAsync(clock, () => !seen.IsEmpty);

        Assert.Null(Assert.Single(seen));
    }

    [Fact]
    public async Task DeletesThatFailed_AreRepeatedAtOnce_WhenTheConnectionIsBack()
    {
        var clock = new VirtualTimeProvider();
        var client = new FakeNatsResponseChannelClient();
        var (kv, channel) = CreateChannelOverABucket(client, clock);
        await EndDuringAnOutageAsync(kv, channel, "a", "b", "c");
        await EventuallyAsync(() => clock.NextTimerDueAt is not null); // the first pause

        client.ReportReconnect();

        await EventuallyAsync(() => kv.Entries.Count == 0);
        await EventuallyAsync(() => clock.NextTimerDueAt is null);
    }

    [Fact]
    public async Task ADeleteThatLosesEveryRaceForItsKey_IsRepeatedAsWell()
    {
        // The waits of a large fan-out end together, and all of them write the same key.
        using var noPauses = RecoveryStateContention.SuppressPauses();
        var clock = new VirtualTimeProvider();
        var (kv, channel) = CreateChannelOverABucket(new FakeNatsResponseChannelClient(), clock);
        var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");
        kv.ForcedDeleteConflicts = int.MaxValue;
        await waiter.DisposeAsync();
        Assert.Single(kv.Entries);

        kv.ForcedDeleteConflicts = 0;

        await EventuallyAsync(clock, () => kv.Entries.Count == 0);
    }

    [Fact]
    public async Task DeletesThatAlwaysFail_DoNotStandInTheWayOfTheOthers()
    {
        // As many as are tried at once, and in front of all others: a round ends with its first failure.
        var clock = new VirtualTimeProvider();
        var away = true;
        var gone = new ConcurrentDictionary<string, bool>();
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).Returns<string, Guid, CancellationToken>((id, _, _) =>
        {
            if (Volatile.Read(ref away) || id.StartsWith("broken", StringComparison.Ordinal))
                return Task.FromException<bool>(new NatsException("no response"));

            gone[id] = true;
            return Task.FromResult(true);
        });
        var channel = CreateChannel(new FakeNatsResponseChannelClient(), clock);
        foreach (var id in Enumerable.Range(0, 8).Select(i => $"broken-{i}").Concat(Enumerable.Range(0, 40).Select(i => $"id-{i}")))
            await (await channel.CreateResponseWaiter<OperationResult>(id)).DisposeAsync();
        Volatile.Write(ref away, false);
        var began = clock.GetUtcNow();

        await EventuallyAsync(clock, () => gone.Count == 40);

        // Each round puts at least one of the eight behind the others, and no pause is longer than ten seconds.
        Assert.InRange(clock.GetUtcNow() - began, TimeSpan.Zero, TimeSpan.FromMinutes(2));
    }

    [Fact]
    public async Task TheChannelsEnd_IsOneMoreTry()
    {
        var clock = new VirtualTimeProvider();
        var (kv, channel) = CreateChannelOverABucket(new FakeNatsResponseChannelClient(), clock);
        await EndDuringAnOutageAsync(kv, channel, "a", "b", "c");

        await channel.DisposeAsync().AsTask().WaitAsync(HangGuard);
        await channel.DisposeAsync(); // the container disposes it once for each service that it stands for

        Assert.Empty(kv.Entries);
        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "could not be deleted"));
    }

    [Fact]
    public async Task TheChannelsEnd_DoesNotWaitForAServerThatIsAway_AndSaysWhatIsLeft()
    {
        var clock = new VirtualTimeProvider();
        var ending = false;
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).Returns<string, Guid, CancellationToken>(async (_, _, token) =>
        {
            if (Volatile.Read(ref ending))
                await Task.Delay(Timeout.Infinite, token);
            throw new NatsException("no response");
        });
        var channel = CreateChannel(new FakeNatsResponseChannelClient(), clock);
        for (var i = 0; i < 20; i++)
            await (await channel.CreateResponseWaiter<OperationResult>($"id-{i}")).DisposeAsync();
        Volatile.Write(ref ending, true);
        var limit = clock.GetUtcNow() + TimeSpan.FromSeconds(5);

        var end = channel.DisposeAsync().AsTask();
        await EventuallyAsync(() => clock.NextTimerDueAt == limit); // the pause before the next try is given up, and this is the last one
        Assert.False(end.IsCompleted);
        clock.AdvanceTo(limit);

        Assert.Null(await EndOf(end)); // for all of them together
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "of 20 waits that are over could not be deleted"));

        // Nobody repeats what fails from now on.
        Volatile.Write(ref ending, false);
        await (await channel.CreateResponseWaiter<OperationResult>("later")).DisposeAsync();
        Assert.Null(clock.NextTimerDueAt);
        await channel.DisposeAsync(); // the container disposes it once for each service that it stands for
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "could not be deleted"));
    }

    /// <summary>
    /// A flow whose wait cannot begin tries again and again, and each try leaves a registration that may exist. Hardly any does, so
    /// nobody is told to look for them.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task TheChannelsEnd_DoesNotCountWhatTheBucketMayNeverHaveHad(int stored)
    {
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).ThrowsAsync(new NatsException("no response"));
        var channel = CreateChannel(new FakeNatsResponseChannelClient(), new VirtualTimeProvider());
        for (var i = 0; i < stored; i++)
            await (await channel.CreateResponseWaiter<OperationResult>($"id-{i}")).DisposeAsync();
        _registrations.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>())).ThrowsAsync(new NatsException("no response"));
        for (var i = 0; i < 5; i++)
            Assert.NotNull(await Record.ExceptionAsync(() => channel.CreateResponseWaiter<OperationResult>($"try-{i}")));

        await channel.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.Equal(stored > 0 ? 1 : 0, _log.CountEntries(LogLevel.Warning, "waits that are over could not be deleted"));
        Assert.Equal(stored > 0 ? 1 : 0, _log.CountEntries(LogLevel.Warning, $"of {stored} waits that are over could not be deleted"));
    }

    [Fact]
    public async Task ASynchronousEnd_TriesOnceMoreAsWell_AndSaysWhatIsLeft()
    {
        var tries = 0;
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>())).Returns(() =>
        {
            Interlocked.Increment(ref tries);
            return Task.FromException<bool>(new NatsException("no response"));
        });
        var channel = CreateChannel(new FakeNatsResponseChannelClient(), new VirtualTimeProvider());
        await (await channel.CreateResponseWaiter<OperationResult>("corr")).DisposeAsync();
        var before = Volatile.Read(ref tries);

        channel.Dispose();

        await EventuallyAsync(() => _log.CountEntries(LogLevel.Warning, "of 1 waits that are over could not be deleted") == 1);
        Assert.Equal(before + 1, Volatile.Read(ref tries));
    }

    [Fact]
    public async Task AContainerThatIsDisposedSynchronously_StillEnds()
    {
        await using var connection = new NatsConnection(new NatsOpts { Url = _server.Url });
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<INatsConnection>(connection);
        services.AddAsyncResponse().WithNatsChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
        var provider = services.BuildServiceProvider();
        _ = provider.GetRequiredService<IAsyncResponseSubscriber>();
        _ = provider.GetRequiredService<IAsyncResponsePublisher>();

        provider.Dispose();
    }

    // ---------------------------------------------------------------- what the recovery bucket is asked

    [Fact]
    public async Task ARegistrationUnderAFreshId_IsOneWrite_AndNoRead()
    {
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv);

        await store.SaveAsync("corr", Registration("corr"), Ttl);

        Assert.Equal((0, 1), (kv.GetCount, kv.PutCount));
        Assert.Single(await store.GetAllAsync("corr"));
    }

    [Fact]
    public async Task RegistrationsUnderOneId_AreAllKept()
    {
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv);
        var registrations = Enumerable.Range(0, 5).Select(_ => Registration("corr")).ToArray();

        await store.SaveAsync("corr", registrations[0], Ttl);
        await Task.WhenAll(registrations.Skip(1).Select(registration => Task.Run(() => store.SaveAsync("corr", registration, Ttl)))).WaitAsync(HangGuard);

        Assert.Equal(
            registrations.Select(registration => registration.RegistrationId).Order(),
            (await store.GetAllAsync("corr")).Select(registration => registration.RegistrationId).Order());
    }

    [Fact]
    public async Task TheScan_ReadsTheListingToItsEnd_BeforeItReadsTheFirstValue()
    {
        // The client keeps 16,384 keys of a listing. More than that overrun it while the scan waits for values, and with
        // SubPendingChannelFullMode.Wait the connection then stands still, with the values the scan waits for on it.
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv);
        const int ids = 3 * NatsRecoveryStateStore.ScanReadBatchSize + 7;
        for (var i = 0; i < ids; i++)
            await store.SaveAsync($"corr-{i}", Registration($"corr-{i}"), Ttl);

        Assert.Equal(ids, (await ScanAsync(store)).Distinct().Count());

        Assert.Equal(0, kv.GetsWhileListing);
    }

    [Fact]
    public async Task TheScan_HoldsNoMoreKeysThanTheWatchdogKeeps()
    {
        // The watchdog stops at the first registration past its limit, and has to come to it.
        const int limit = 300;
        var kv = new FakeNatsKvStore();
        var store = await BucketOfAsync(kv, 1_000, limit);

        var found = 0;
        await foreach (var _ in store.ScanAsync())
        {
            if (++found > limit)
                break;
        }

        Assert.InRange(kv.KeysListed, limit + 1, limit + 2);
        Assert.InRange(kv.GetCount, limit + 1, limit + NatsRecoveryStateStore.ScanReadBatchSize);
    }

    [Fact]
    public async Task TheScan_GoesOnPastItsLimit_WhenRegistrationsHaveGoneMeanwhile()
    {
        // Stopped there, it would pass for a scan of the whole bucket.
        const int limit = 300;
        var kv = new FakeNatsKvStore();
        var store = await BucketOfAsync(kv, 1_000, limit);
        var ended = 0;
        kv.GetFailure = key =>
        {
            if (Interlocked.Increment(ref ended) <= 50)
                kv.Remove(key); // its wait has ended since the listing
            return null;
        };

        var found = await ScanAsync(store);

        Assert.Equal(950, found.Count);
        Assert.Equal(950, found.Distinct().Count());
        Assert.Equal(0, kv.GetsWhileListing);
    }

    [Fact]
    public async Task TheLimitOfTheScan_IsTheWatchdogs()
    {
        var kv = new FakeNatsKvStore();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<INatsKvStore>(kv);
        services.AddAsyncResponse(options => options.Watchdog.MaxScanEntries = 5).WithNatsChannel();
        await using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<NatsRecoveryStateStore>();
        for (var i = 0; i < 50; i++)
            await store.SaveAsync($"corr-{i}", Registration($"corr-{i}"), Ttl);

        await foreach (var _ in store.ScanAsync())
            break;

        Assert.InRange(kv.KeysListed, 6, 7);
    }

    private static async Task<NatsRecoveryStateStore> BucketOfAsync(FakeNatsKvStore kv, int registrations, int maxScanEntries)
    {
        var store = new NatsRecoveryStateStore(
            kv,
            Options.Create(new NatsAsyncResponseChannelOptions()),
            NullLogger<NatsRecoveryStateStore>.Instance,
            engineOptions: Options.Create(new AsyncResponseOptions { Watchdog = new AsyncResponseWatchdogOptions { MaxScanEntries = maxScanEntries } }));
        for (var i = 0; i < registrations; i++)
            await store.SaveAsync($"corr-{i}", Registration($"corr-{i}"), Ttl);
        return store;
    }

    [Fact]
    public async Task ThePurgeOfDeleteMarkers_ReadsTheListingToItsEnd_BeforeItPurgesTheFirst()
    {
        // The same buffer, and the answers to the purges come over the same connection.
        const int markers = 500;
        var listing = false;
        var purgedWhileListing = 0;
        var purged = new ConcurrentBag<string>();
        var (adapter, store, jetStream) = Adapter();
        store.Setup(s => s.WatchAsync<int>(It.IsAny<INatsDeserialize<int>?>(), It.IsAny<NatsKVWatchOpts?>(), It.IsAny<CancellationToken>())).Returns(Markers);
        jetStream.Setup(j => j.PurgeStreamAsync("KV_asyncresponse-recovery", It.IsAny<StreamPurgeRequest>(), It.IsAny<CancellationToken>()))
            .Returns<string, StreamPurgeRequest, CancellationToken>((_, request, _) =>
            {
                if (Volatile.Read(ref listing))
                    Interlocked.Increment(ref purgedWhileListing);
                purged.Add(request.Filter!);
                return new ValueTask<StreamPurgeResponse>(new StreamPurgeResponse { Success = true, Purged = 1 });
            });

        Assert.Equal(markers, await adapter.PurgeDeleteMarkersAsync(TimeSpan.FromMinutes(30), CancellationToken.None));

        Assert.Equal(0, purgedWhileListing);
        Assert.Equal(markers, purged.Distinct().Count());

        async IAsyncEnumerable<NatsKVEntry<int>> Markers()
        {
            Volatile.Write(ref listing, true);
            try
            {
                for (var i = 0; i < markers; i++)
                {
                    await Task.Yield();
                    yield return new NatsKVEntry<int>("asyncresponse-recovery", $"done-{i}")
                    {
                        Revision = (ulong)i + 1,
                        Delta = (ulong)(markers - 1 - i),
                        Created = DateTimeOffset.UtcNow - TimeSpan.FromHours(2),
                        Operation = NatsKVOperation.Del
                    };
                }
            }
            finally
            {
                Volatile.Write(ref listing, false);
            }
        }
    }

    // ---------------------------------------------------------------- helpers

    private NatsConnection Connect()
    {
        var connection = new NatsConnection(new NatsOpts { Url = _server.Url, ConnectTimeout = HangGuard });
        _connections.Add(connection);
        return connection;
    }

    private async Task LetListenAsync(string listener)
    {
        if (listener == "a wildcard subscription")
            await ListenAsync(">");
        else if (listener == "no inbox")
            _server.ForbidsSubscribe = static subject => subject.StartsWith("_INBOX", StringComparison.Ordinal);
    }

    /// <summary>Somebody who listens on <paramref name="subject"/> and never answers.</summary>
    private async Task ListenAsync(string subject)
    {
        var listener = Connect();
        _listeners.Add(await listener.SubscribeCoreAsync<string>(subject));
        await listener.PingAsync();
    }

    /// <summary>For responses that a waiter is free to acknowledge: with the channel's own five seconds for that, however slow the machine.</summary>
    private NatsAsyncResponseChannel CreateUnhurriedChannel() => CreateChannel(new NatsResponseChannelClient(new NatsRawRequester(Connect())));

    /// <summary>For responses that nobody acknowledges: it notices after 300 ms.</summary>
    /// <param name="connection">What the channel talks through.</param>
    /// <param name="patient">
    /// Whether the ping and the question behind such a response may take as long as a slow machine needs. A third of the
    /// guard, so that a question that is lost ends the publish and not the test.
    /// </param>
    private NatsAsyncResponseChannel CreateChannel(INatsConnection connection, bool patient = false)
    {
        var requester = new NatsRawRequester(connection);
        var client = patient ? new NatsResponseChannelClient(requester) { ConnectionCheckTimeout = HangGuard / 3 } : new NatsResponseChannelClient(requester);
        return CreateChannel(client, configure: options => options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(300));
    }

    private NatsAsyncResponseChannel CreateChannel(
        INatsResponseChannelClient client,
        TimeProvider? clock = null,
        IRecoveryStateStore? store = null,
        Action<NatsAsyncResponseChannelOptions>? configure = null,
        IHostApplicationLifetime? lifetime = null)
    {
        var options = new NatsAsyncResponseChannelOptions();
        configure?.Invoke(options);
        return new NatsAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            client,
            store ?? _registrations.Object,
            Options.Create(options),
            new AsyncResponseContextPropagation([]),
            _log,
            clock,
            lifetime);
    }

    private (FakeNatsKvStore Bucket, NatsAsyncResponseChannel Channel) CreateChannelOverABucket(FakeNatsResponseChannelClient client, TimeProvider clock)
    {
        var kv = new FakeNatsKvStore();
        return (kv, CreateChannel(client, clock, CreateStore(kv, clock)));
    }

    /// <summary>Waits on <paramref name="ids"/> that end while nothing can be deleted. After that, everything can.</summary>
    private static async Task EndDuringAnOutageAsync(FakeNatsKvStore kv, NatsAsyncResponseChannel channel, params string[] ids)
    {
        kv.DeleteException = new NatsException("connection lost");
        foreach (var id in ids)
            await (await channel.CreateResponseWaiter<OperationResult>(id)).DisposeAsync();
        Assert.Equal(ids.Length, kv.Entries.Count);
        kv.DeleteException = null;
    }

    private static NatsRecoveryStateStore CreateStore(INatsKvStore kv, TimeProvider? clock = null)
        => new(kv, Options.Create(new NatsAsyncResponseChannelOptions()), NullLogger<NatsRecoveryStateStore>.Instance, clock);

    private static (NatsKvStoreAdapter Adapter, Mock<INatsKVStore> Store, Mock<INatsJSContext> JetStream) Adapter()
    {
        var store = new Mock<INatsKVStore>();
        var jetStream = new Mock<INatsJSContext>();
        var context = new Mock<INatsKVContext>();
        context.Setup(c => c.GetStoreAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(store.Object);
        context.SetupGet(c => c.JetStreamContext).Returns(jetStream.Object);
        return (new NatsKvStoreAdapter(context.Object, new NatsAsyncResponseChannelOptions()), store, jetStream);
    }

    private static INatsJSContext NoStreams()
    {
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.ListStreamsAsync(It.IsAny<string?>(), It.IsAny<CancellationToken>())).Returns(None);
        return jetStream.Object;

        static async IAsyncEnumerable<INatsJSStream> None()
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    private static RecoveryState Registration(string correlationId) => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = correlationId,
        PayloadTypeFullName = typeof(OperationResult).FullName,
        RegisteredAtUtc = new DateTime(2026, 12, 24, 0, 0, 0, DateTimeKind.Utc)
    };

    private static ReflectionCallDto Callback(string method, PlaceholderType first) => new()
    {
        ServiceInterfaceFullName = typeof(INatsRecoverySpy).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(first), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
    };

    /// <summary>A wait whose process is gone has left its registration, with callbacks.</summary>
    private void RegisterCallbacks()
    {
        var registration = Registration("corr");
        registration.ResumeCallback = Callback(nameof(INatsRecoverySpy.ResumeAsync), PlaceholderType.Payload);
        registration.FailureCallback = Callback(nameof(INatsRecoverySpy.FailAsync), PlaceholderType.Exception);
        _registrations.Setup(s => s.GetAllAsync("corr", It.IsAny<CancellationToken>())).ReturnsAsync([registration]);
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> RecoverablyAsync(NatsAsyncResponseChannel channel)
        => channel.CreateRecoverableResponseWaiter<OperationResult>(
            "corr",
            Callback(nameof(INatsRecoverySpy.ResumeAsync), PlaceholderType.Payload),
            Callback(nameof(INatsRecoverySpy.FailAsync), PlaceholderType.Exception));

    private void VerifyDeletes(Times times)
        => _registrations.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    private static INatsServerInfo Named(string server) => Mock.Of<INatsServerInfo>(info => info.Id == server && info.ClientId == 7ul);

    /// <summary>A recovery store that can be out of reach, for reads and writes.</summary>
    private sealed class RegistrationsOutOfReach : IRecoveryStateStore
    {
        public volatile bool IsAway;

        /// <summary>The ids whose registration was to be deleted while the store was there.</summary>
        public ConcurrentQueue<string> Deleted { get; } = new();

        /// <summary>The ids whose registration could not be deleted.</summary>
        public ConcurrentDictionary<string, bool> Refused { get; } = new();

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => IsAway ? Task.FromException(new NatsException("no answer from the bucket")) : Task.CompletedTask;

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
            => Task.FromResult<IReadOnlyList<RecoveryState>>([]);

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            if (IsAway)
            {
                Refused[correlationId] = true;
                return Task.FromException<bool>(new NatsException("no answer from the bucket"));
            }

            Deleted.Enqueue(correlationId);
            return Task.FromResult(true);
        }
    }

    /// <summary>
    /// Publishes one message and expects it to end after so many <paramref name="seconds"/> of the clock, which goes from
    /// one timer to the next but never past them: the code under test may only be on its way to arming the next.
    /// </summary>
    private static async Task<string> PublishAsync(VirtualTimeProvider clock, NatsResponseChannelClient client, double seconds)
    {
        var end = clock.GetUtcNow() + TimeSpan.FromSeconds(seconds);
        var publish = client.RequestAsync(Subject, "payload", probe: false, TimeSpan.FromSeconds(5), CancellationToken.None);
        await EventuallyAsync(() =>
        {
            if (!publish.IsCompleted && clock.NextTimerDueAt is { } due && due <= end)
                clock.AdvanceTo(due);
            return publish.IsCompleted;
        });

        Assert.Equal(end, clock.GetUtcNow());
        return (await publish).ToString();
    }

    private static OperationResult Done(string message) => new() { Status = OperationStatus.Completed, Message = message };

    /// <summary>An <c>Until</c> that works on a progress message until <paramref name="free"/> completes.</summary>
    private static Func<OperationResult, ValueTask<bool>> UntilCompleted(Task free) => async response =>
    {
        if (response.Status != OperationStatus.Running)
            return true;

        await free;
        return false;
    };

    private static Task PublishAsync(NatsAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(Done("here"), "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2,"Message":"here"}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    private static async Task<List<string?>> ScanAsync(NatsRecoveryStateStore store)
    {
        var found = new List<string?>();
        await foreach (var state in store.ScanAsync())
            found.Add(state.CorrelationId);
        return found;
    }

    /// <summary>How <paramref name="call"/> ends: its exception, or <c>null</c>. Fails the test when it does not end.</summary>
    private static async Task<Exception?> EndOf(Task call)
    {
        if (await Task.WhenAny(call, Task.Delay(HangGuard)) != call)
            Assert.Fail($"The call was still waiting after {HangGuard}.");

        return call.IsCanceled ? new TaskCanceledException(call) : call.Exception?.InnerException;
    }

    /// <summary>The same, while the clock goes from one timer to the next.</summary>
    private static async Task<Exception?> EndOf(VirtualTimeProvider clock, Task call)
    {
        await EventuallyAsync(clock, () => call.IsCompleted);
        return await EndOf(call);
    }

    private static async Task EventuallyAsync(VirtualTimeProvider clock, Func<bool> condition)
        => await EventuallyAsync(() =>
        {
            if (condition())
                return true;
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            return false;
        });

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}.");
            await Task.Delay(2);
        }
    }

    /// <summary>The server's end of a client, on a virtual clock: somebody listens and acknowledges nothing.</summary>
    private sealed class ScriptedServer(VirtualTimeProvider clock) : INatsRawRequester
    {
        /// <summary>What a waiter says when it is asked whether it has read the message; <c>null</c> for one that says nothing.</summary>
        public bool? Read { get; init; }

        /// <summary>Whether NATS cannot say "no responders" on a subject that no waiter uses.</summary>
        public Func<Task<bool>> OthersListen { get; set; } = static () => Task.FromResult(false);

        public Action? OnQuestion { get; set; }

        public bool IsDisconnected { get; set; }

        public INatsServerInfo? CurrentConnection { get; set; }

        /// <summary>The ids of the messages, and of those that a question was about.</summary>
        public List<string> Messages { get; } = [];

        public List<string> Questions { get; } = [];

        public async Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
        {
            Messages.Add(headers![NatsChannelHeaders.MessageId].ToString());
            await Task.Delay(timeout, clock, cancellationToken);
            throw new NatsNoReplyException();
        }

        public async Task<bool> AskWhetherReadAsync(string subject, string messageId, TimeSpan timeout, CancellationToken cancellationToken)
        {
            Questions.Add(messageId);
            OnQuestion?.Invoke();
            if (Read is { } read)
                return read;

            await Task.Delay(timeout, clock, cancellationToken);
            throw new NatsNoReplyException();
        }

        public Task<bool> MissesNoRespondersAsync(string subject, CancellationToken cancellationToken) => OthersListen();

        public Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken) => throw new NotSupportedException();
        public IDisposable WatchDrops(INatsSub<string> subscription, Action<int> onDropped) => throw new NotSupportedException();
        public ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    /// <summary>The target of the registered callbacks. Counts how often it is called.</summary>
    private sealed class Recovery : INatsRecoverySpy
    {
        private int _resumed;
        private int _failed;

        public int Resumed => Volatile.Read(ref _resumed);

        public int Failed => Volatile.Read(ref _failed);

        public Task ResumeAsync(OperationResult payload, string correlationId)
        {
            Interlocked.Increment(ref _resumed);
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception exception, string correlationId)
        {
            Interlocked.Increment(ref _failed);
            return Task.CompletedTask;
        }
    }
}
