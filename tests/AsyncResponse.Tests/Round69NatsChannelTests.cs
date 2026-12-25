using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Channels;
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
using NATS.Client.Serializers.Json;
using Xunit;
using PublishKind = AsyncResponse.Tests.NatsChannelCoverageTests.PublishKind;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS channel: other listeners on the response subjects, calls made while the connection is down, a
/// connection with a serializer registry of the application's own, and a recovery bucket that was
/// deleted, is read from a leader that may have been replaced, or holds a newer host's registrations.
/// </summary>
public sealed class Round69NatsChannelTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    private const string StreamAcknowledgement = """{"stream":"ORDERS", "seq":7}""";
    private const string StreamRefusal = """{"error":{"code":503,"err_code":10077,"description":"maximum messages exceeded"},"stream":"ORDERS","seq":0}""";

    private readonly FakeNatsResponseChannelClient _client = new();
    private readonly Mock<IRecoveryStateStore> _registrations = new();
    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();

    public Round69NatsChannelTests()
    {
        _registrations.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _registrations.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([Registration("corr")]);
        _registrations.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
    }

    // ---------------------------------------------------------------- others on the response subjects

    [Theory]
    [InlineData(StreamAcknowledgement, -1)] // before: 1, a live waiter
    [InlineData(StreamRefusal, -1)] // a full stream answers too; before: 1
    [InlineData("""{"status":"ok"}""", -1)] // some service that answers what it hears; before: 1
    [InlineData(null, 1)] // a waiter's acknowledgement is empty
    [InlineData("\"\"", 1)] // the same from an older host whose connection has a JSON registry
    public async Task OnlyAWaitersOwnAnswer_CountsAsALiveWaiter(string? answer, long expected)
    {
        var connection = new StubConnection { Answers = [answer] };

        Assert.Equal(expected, await CreateChannel(connection.CreateClient()).CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AWaiterThatAnswersBehindAStream_IsStillALiveWaiter()
    {
        var connection = new StubConnection { Answers = [StreamAcknowledgement, null] };

        Assert.Equal(1, await CreateChannel(connection.CreateClient()).CountActiveSubscribersAsync("corr"));
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AResponseOnlyAStreamAnswered_IsHandedBack_WhileARegistrationWaitsForIt(PublishKind kind)
    {
        // Before: any answer was a delivery, so the transport acknowledged the response, the stream's
        // copy was the only one left, and the registration's callback never ran.
        var connection = new StubConnection { Answers = [StreamAcknowledgement] };
        var channel = CreateChannel(connection.CreateClient());

        var thrown = await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, kind));

        Assert.Equal("corr", thrown.CorrelationId);
        VerifyDeletes(Times.Never());
    }

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task AResponseOnlyAStreamAnswered_IsDone_WhenNobodyRegisteredForIt(PublishKind kind)
    {
        // A late duplicate: handed back as well, it would be redelivered until it is dead-lettered.
        _registrations.Setup(s => s.GetAllAsync("corr", It.IsAny<CancellationToken>())).ReturnsAsync([]);
        var connection = new StubConnection { Answers = [StreamAcknowledgement] };

        await PublishAsync(CreateChannel(connection.CreateClient()), kind);
    }

    [Fact]
    public async Task AResponseAWaiterAcknowledgedBehindTheStream_IsDelivered()
    {
        var connection = new StubConnection { Answers = [StreamAcknowledgement, null] };
        var channel = CreateChannel(connection.CreateClient());

        await PublishAsync(channel, PublishKind.Response);
        // The first message told the client to listen on. Only the first answer to it had been read, so it was
        // sent once more; a waiter that answers a probe need not have received it. From the second one on, once
        // is enough.
        await PublishAsync(channel, PublishKind.Response);

        Assert.Equal(
            [(Probe: false, All: false), (Probe: false, All: true), (Probe: false, All: true)],
            connection.Sent.Select(sent => (sent.Probe, sent.All)).ToArray());
        _registrations.Verify(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task AStreamThatAnswers_IsReportedOnce_ByName()
    {
        var logger = new RecordingThrowingLogger<NatsResponseChannelClient>();
        var connection = new StubConnection { Answers = [StreamAcknowledgement, null] };
        var channel = CreateChannel(connection.CreateClient(logger: logger));

        for (var i = 0; i < 3; i++)
            await PublishAsync(channel, PublishKind.Response);

        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "'ORDERS'"));
    }

    [Fact]
    public async Task AResponseThatNobodyAcknowledged_IsWarnedAbout_OncePerCorrelationId()
    {
        // It counts as delivered, because the waiter may only be busy. If it is gone, and what listens is
        // `nats sub ">"`, this line is the only trace of the lost response.
        _client.NextOutcome = NatsDeliveryOutcome.NoReply;
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel>();
        var channel = CreateChannel(_client, logger: logger);

        foreach (var kind in Enum.GetValues<PublishKind>())
            await PublishAsync(channel, kind);
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, "Nobody acknowledged"));

        await channel.SetResponse(new OperationResult(), "another");
        Assert.Equal(2, logger.CountEntries(LogLevel.Warning, "Nobody acknowledged"));

        _client.NextOutcome = NatsDeliveryOutcome.Replied;
        await channel.SetResponse(new OperationResult(), "acknowledged");
        Assert.Equal(2, logger.CountEntries(LogLevel.Warning, "Nobody acknowledged"));
    }

    [Fact]
    public async Task AResponseThatNobodyAcknowledged_IsPublished_WhenTheLoggingProviderThrows()
    {
        _client.NextOutcome = NatsDeliveryOutcome.NoReply;
        var channel = CreateChannel(_client, logger: new RecordingThrowingLogger<NatsAsyncResponseChannel> { ThrowOnMessageContaining = "Nobody acknowledged" });

        Assert.Null(await EndOf(PublishAsync(channel, PublishKind.Response)));
    }

    [Fact]
    public async Task ASubscriberThatNeverAnswers_IsToldFromABusyWaiter_ByWhatItHearsBeside()
    {
        // `nats sub "orders.>"` hears the subject that no waiter uses as well, so its silence proves no delivery.
        var connection = new StubConnection { Answers = [] };
        var channel = CreateChannel(connection.CreateClient());

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => PublishAsync(channel, PublishKind.Response));

        VerifyDeletes(Times.Never());
        Assert.Equal(-1, await channel.CountActiveSubscribersAsync("corr"));
    }

    [Fact]
    public async Task AStreamThatCapturesTheResponseSubjects_DoesNotStopAWait()
    {
        // It is refused where the host starts. One that appears later, or that the start could not ask about,
        // must not take the waits down with it: their responses arrive behind the stream's answers.
        _client.CaptureAnswer = Capturing;
        var channel = CreateChannel(_client);

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");
        await PublishAsync(channel, PublishKind.Response);

        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask.WaitAsync(HangGuard)).Status);
        Assert.Empty(_client.CaptureQuestions);
    }

    [Fact]
    public async Task TheHostDoesNotStart_WhileAStreamCapturesTheResponseSubjects()
    {
        _client.CaptureAnswer = Capturing;

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartHostAsync(new RecordingThrowingLogger<NatsAsyncResponseChannel>()));

        Assert.Contains("'ORDERS'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("'orders.>'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("'orders.response.>'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(NatsAsyncResponseChannelOptions.SubjectPrefix), refusal.Message, StringComparison.Ordinal);
        Assert.Equal(["orders.response.*"], _client.CaptureQuestions);
    }

    [Theory]
    [InlineData("silence", false)] // what a user without the permission gets
    [InlineData("refusal", false)] // JetStream has no leader yet
    [InlineData("no server", false)]
    [InlineData("silence", true)] // the logging provider fails
    public async Task AServerThatCannotBeAsked_CostsOneWarning_NotTheStart(string answer, bool loggerThrows)
    {
        _client.CaptureAnswer = _ => Task.FromException<NatsSubjectCapture?>(answer switch
        {
            "silence" => new NatsJSApiNoResponseException(),
            "refusal" => new NatsJSApiException(new ApiError { Code = 503, ErrCode = 10008, Description = "JetStream system temporarily unavailable" }),
            _ => new TimeoutException("did not finish within 5s")
        });
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel> { ThrowOnMessageContaining = loggerThrows ? "$JS.API.STREAM.LIST" : null };

        await StartHostAsync(logger);

        Assert.Single(_client.CaptureQuestions);
        Assert.Equal(loggerThrows ? 0 : 1, logger.CountEntries(LogLevel.Warning, "$JS.API.STREAM.LIST"));
    }

    private static Task<NatsSubjectCapture?> Capturing(CancellationToken cancellationToken)
        => Task.FromResult<NatsSubjectCapture?>(new NatsSubjectCapture("ORDERS", "orders.>"));

    /// <summary>Runs the checks a host runs when it starts, for an application on the NATS channel.</summary>
    private async Task StartHostAsync(ILogger<NatsAsyncResponseChannel> logger)
    {
        await using var connection = new NatsConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(logger);
        services.AddSingleton<INatsConnection>(connection);
        services.AddSingleton<INatsResponseChannelClient>(_client);
        services.AddAsyncResponse()
            .WithNatsChannel(options => options.SubjectPrefix = "orders")
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows();
        await using var provider = services.BuildServiceProvider();

        await provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData("orders.>")]
    [InlineData(">")]
    [InlineData("*.response.*")]
    [InlineData("orders.response.>")]
    public async Task AStreamOverTheResponseSubjects_IsFound(string captured)
        => Assert.Equal(new NatsSubjectCapture("APP", captured), await FindCaptureAsync(["billing.>", captured]));

    [Theory]
    [InlineData("orders.response.inbound")] // the transport's own response subject, configured below the prefix
    [InlineData("orders.transport.>")]
    [InlineData("orders.*")]
    [InlineData("$KV.orders-recovery.>")] // the recovery bucket
    [InlineData(null)] // a mirror captures nothing
    public async Task AStreamThatLeavesTheResponseSubjectsAlone_IsNot(string? captured)
        => Assert.Null(await FindCaptureAsync(captured is null ? null : [captured]));

    [Fact]
    public async Task AskingForTheStreams_HoldsTheStartForFiveSecondsAtMost()
    {
        var clock = new VirtualTimeProvider();
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.ListStreamsAsync(It.IsAny<string?>(), It.IsAny<CancellationToken>()))
            .Returns<string?, CancellationToken>((_, token) => Never(token));
        using var requester = new NatsRawRequester(new StubConnection().Object, clock, jetStream.Object);

        var question = requester.FindCapturingStreamAsync("orders.response.*", CancellationToken.None);
        clock.Advance(TimeSpan.FromSeconds(5));

        Assert.IsType<TimeoutException>(await EndOf(question));

        static async IAsyncEnumerable<INatsJSStream> Never([EnumeratorCancellation] CancellationToken token)
        {
            await Task.Delay(Timeout.Infinite, token);
            yield break;
        }
    }

    [Fact]
    public async Task AListingThatWasCutShort_IsNotTakenForNone()
    {
        // The client ends it without an error when its token trips.
        using var cancellation = new CancellationTokenSource();
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.ListStreamsAsync(It.IsAny<string?>(), It.IsAny<CancellationToken>())).Returns(CutShort());
        using var requester = new NatsRawRequester(new StubConnection().Object, timeProvider: null, jetStream.Object);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => requester.FindCapturingStreamAsync("orders.response.*", cancellation.Token));

        async IAsyncEnumerable<INatsJSStream> CutShort()
        {
            cancellation.Cancel();
            await Task.CompletedTask;
            yield break;
        }
    }

    [Fact]
    public async Task AListedStreamNobodyAnswersFor_IsAnotherAccounts()
    {
        // An account can import the JetStream API of another one. The listing is then the other account's,
        // and so are the subjects: on this account's response subjects nobody listens.
        var connection = new StubConnection { NoResponders = true };

        Assert.Null(await FindCaptureAsync(["orders.>"], connection));

        Assert.StartsWith("orders.response.", Assert.Single(connection.Subjects), StringComparison.Ordinal);
        Assert.Equal((null, true, false), Assert.Single(connection.Sent)); // a probe, which no waiter takes for a response
    }

    private static async Task<NatsSubjectCapture?> FindCaptureAsync(ICollection<string>? subjects, StubConnection? connection = null)
    {
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.ListStreamsAsync("orders.response.*", It.IsAny<CancellationToken>()))
            .Returns(Streams(new StreamInfo { Config = new StreamConfig { Name = "APP", Subjects = subjects } }));
        using var requester = new NatsRawRequester((connection ?? new StubConnection()).Object, timeProvider: null, jetStream.Object);
        return await requester.FindCapturingStreamAsync("orders.response.*", CancellationToken.None);

        static async IAsyncEnumerable<INatsJSStream> Streams(StreamInfo info)
        {
            await Task.Yield();
            yield return Mock.Of<INatsJSStream>(stream => stream.Info == info);
        }
    }

    // ---------------------------------------------------------------- a connection that is down

    [Theory]
    [InlineData(PublishKind.Response)]
    [InlineData(PublishKind.RawJson)]
    [InlineData(PublishKind.Exception)]
    public async Task APublishWhileTheConnectionIsDown_EndsAfterThirtySeconds_AsAnOutageOfTheChannel(PublishKind kind)
    {
        // Before: the client waited for the reconnect, however long that took, and only then started
        // the publish's own 5 s.
        var clock = new VirtualTimeProvider();
        var givenUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connection = new StubConnection { Down = token => WaitForTheReconnectAsync(token, givenUp) };

        var publish = PublishAsync(CreateChannel(connection.CreateClient(clock), clock), kind);
        clock.Advance(TimeSpan.FromSeconds(30));

        var failure = Assert.IsType<TimeoutException>(await EndOf(publish));
        Assert.True(ChannelOutage.IsMarked(failure)); // the ingress hands the response back
        Assert.Contains("did not finish within 30s", failure.Message, StringComparison.Ordinal);
        await givenUp.Task.WaitAsync(HangGuard); // and nothing is sent once the connection is back
    }

    [Fact]
    public async Task AProbeWhileTheConnectionIsDown_AnswersUnknownAfterSevenSeconds()
    {
        var clock = new VirtualTimeProvider();
        var connection = new StubConnection { Down = token => WaitForTheReconnectAsync(token) };

        var probe = CreateChannel(connection.CreateClient(clock), clock).CountActiveSubscribersAsync("corr").AsTask();
        clock.Advance(TimeSpan.FromSeconds(7));

        Assert.Null(await EndOf(probe));
        Assert.Equal(-1, await probe);
    }

    [Fact]
    public async Task AConnectionBackAfterARestart_StillCarriesThePublish()
    {
        // The client looks for the server after 0, 2, 6, 11, 16 and 21 seconds, so one that is back after 7
        // is found at 11. A publish that has given up by then fails a job that has finished, and it runs again.
        var clock = new VirtualTimeProvider();
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connection = new StubConnection { Down = token => reconnected.Task.WaitAsync(token), Answers = [null] };

        var publish = PublishAsync(CreateChannel(connection.CreateClient(clock), clock), PublishKind.Response);
        clock.Advance(TimeSpan.FromSeconds(12));
        reconnected.SetResult();

        Assert.Null(await EndOf(publish));
    }

    [Fact]
    public async Task TheLookupBehindAPublish_EndsAfterThirtySeconds_AsAnOutageOfTheChannel()
    {
        // Before: with the connection gone between the publish and the look-up, it waited for the reconnect.
        var clock = new VirtualTimeProvider();
        var store = CreateStore(new FakeNatsKvStore { GetLatency = TimeSpan.FromDays(1) }, clock);

        var lookup = store.GetAllAsync("corr");
        clock.Advance(TimeSpan.FromSeconds(30));

        Assert.True(ChannelOutage.IsMarked(Assert.IsType<TimeoutException>(await EndOf(lookup))));
    }

    [Fact]
    public async Task RemovingTheRegistrationsAPublishConsumed_EndsAfterThirtySeconds()
    {
        var clock = new VirtualTimeProvider();
        var store = CreateStore(new FakeNatsKvStore { GetLatency = TimeSpan.FromDays(1) }, clock);

        var removal = store.TryDeleteManyAsync("corr", [Guid.NewGuid()]);
        clock.Advance(TimeSpan.FromSeconds(30));

        Assert.IsType<TimeoutException>(await EndOf(removal));
    }

    [Fact]
    public async Task AWaitersOwnDelete_StillWaitsForTheReconnect()
    {
        // Nobody waits for it, and a registration it leaves behind would be recovered by a late
        // duplicate although its wait has ended.
        var clock = new VirtualTimeProvider();
        var store = CreateStore(new FakeNatsKvStore { GetLatency = TimeSpan.FromDays(1) }, clock);
        using var stop = new CancellationTokenSource();

        var deletion = store.TryDeleteAsync("corr", Guid.NewGuid(), stop.Token);

        Assert.Null(clock.NextTimerDueAt); // no limit is running
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => deletion.WaitAsync(HangGuard));
    }

    // ---------------------------------------------------------------- the application's serializer registry

    [Fact]
    public async Task ARegistration_IsReadAsItWasWritten_WhateverTheApplicationsRegistry()
    {
        // Before: with a JSON registry on the shared connection the envelope was written as a quoted
        // string and read back raw, so no registration could be recovered, replaced or removed.
        var server = new BucketServer { Registry = NatsJsonSerializerRegistry.Default };
        var store = server.CreateStore();
        var registration = Registration("corr");

        await store.SaveAsync("corr", registration, Ttl);
        await store.SaveAsync("corr", Registration("corr"), Ttl);

        Assert.Equal(2, (await store.GetAllAsync("corr")).Count);
        Assert.True(await store.TryDeleteAsync("corr", registration.RegistrationId));
        Assert.Single(await store.GetAllAsync("corr"));
    }

    [Fact]
    public async Task Responses_TravelAsPlainText_WhateverTheApplicationsRegistry()
    {
        var connection = new StubConnection { Answers = [null], Registry = NatsJsonSerializerRegistry.Default };
        var client = connection.CreateClient();

        await client.RequestAsync("subj", """{"Success":true}""", probe: false, TimeSpan.FromSeconds(1), CancellationToken.None);
        await client.SubscribeAsync("subj", _ => { }, CancellationToken.None);
        await new NatsRawRequester(connection.Object).PublishReplyAsync("_INBOX.reply", CancellationToken.None);

        Assert.Equal(["""{"Success":true}""", ""], connection.Written);
        Assert.Equal(["""{"stream":"S"}""", """{"Success":true}"""], connection.ReadBack);
    }

    [Theory]
    [InlineData("\"{\\\"Success\\\":true}\"", """{"Success":true}""")] // an older host's envelope, through a JSON registry
    [InlineData("""{"Success":true}""", """{"Success":true}""")]
    [InlineData("\"{not closed", "\"{not closed")]
    [InlineData("\"\\ud800\"", "\"\\ud800\"")] // half a surrogate pair is JSON, but no text
    public async Task AnEnvelopeAnOlderHostWroteAsAJsonString_IsStillRead(string received, string expected)
    {
        // Hosts of both versions share the subjects during a rolling upgrade.
        var response = await ReceiveAsync(new NatsMsg<string>("subj", replyTo: null, 0, headers: null, received, connection: null));

        Assert.Equal(expected, response.Payload);
        Assert.Null(response.Error);
    }

    [Fact]
    public async Task AnEntryAnOlderHostWroteAsAJsonString_IsUnreadable_AndCostsOnlyItsOwnId()
    {
        // Not unwrapped, unlike a response on its way: the older host could not delete what it wrote,
        // so the entry may belong to a wait that ended long ago, whose callback must not run now.
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv);
        await store.SaveAsync("old", Registration("old"), Ttl);
        kv.Entries[NatsSubjectSchema.RecoveryKey("old")] = JsonSerializer.Serialize(kv.Entries[NatsSubjectSchema.RecoveryKey("old")]);

        await store.SaveAsync("new", Registration("new"), Ttl);
        Assert.Single(await store.GetAllAsync("new"));
        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => store.GetAllAsync("old"));

        var scanned = new List<string?>();
        var thrown = await Assert.ThrowsAsync<RecoveryStateScanUnreadableException>(async () =>
        {
            await foreach (var state in store.ScanAsync())
                scanned.Add(state.CorrelationId);
        });
        Assert.Equal(["new"], scanned);
        Assert.Equal(1, thrown.UnreadableCount);
    }

    [Fact]
    public async Task AMessageTheClientCannotDecode_FailsTheWait_InsteadOfPassingForAnEmptyOne()
    {
        // Before: "Received empty response message … ignoring", and the wait ran into its timeout.
        var messages = Channel.CreateUnbounded<NatsMsg<string>>();
        var subscription = new Mock<INatsSub<string>>();
        subscription.SetupGet(s => s.Msgs).Returns(messages.Reader);
        subscription.Setup(s => s.DisposeAsync()).Returns(() =>
        {
            messages.Writer.TryComplete();
            return ValueTask.CompletedTask;
        });
        var raw = new Mock<INatsRawRequester>();
        raw.Setup(r => r.SubscribeAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(subscription.Object);
        raw.Setup(r => r.FlushAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        var logger = new CollectingLogger();
        var channel = CreateChannel(new NatsResponseChannelClient(raw.Object), logger: logger.For<NatsAsyncResponseChannel>());
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("corr");

        messages.Writer.TryWrite(Undecodable());

        Assert.IsType<InvalidDataException>(await EndOf(waiter.ResponseTask));
        // The client's own error quotes the header line.
        Assert.DoesNotContain(logger.Entries, entry => $"{entry.Message} {entry.Exception}".Contains("s3cret", StringComparison.Ordinal));
    }

    private static NatsMsg<string> Undecodable()
        => NatsMsg<string>.Build(
            "subj",
            replyTo: null,
            new ReadOnlySequence<byte>(Encoding.ASCII.GetBytes("NATS/1.0\r\nX-Token : s3cret\r\n\r\n")),
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("""{"Success":true}""")),
            connection: null,
            new NatsHeaderParser(Encoding.ASCII),
            NatsUtf8PrimitivesSerializer<string>.Default);

    /// <summary>What a waiter's subscription makes of <paramref name="message"/>.</summary>
    private static async Task<NatsInboundResponse> ReceiveAsync(NatsMsg<string> message)
    {
        var messages = Channel.CreateUnbounded<NatsMsg<string>>();
        messages.Writer.TryWrite(message);
        messages.Writer.Complete();
        var subscription = new Mock<INatsSub<string>>();
        subscription.SetupGet(s => s.Msgs).Returns(messages.Reader);
        var raw = new Mock<INatsRawRequester>();
        raw.Setup(r => r.SubscribeAsync("subj", It.IsAny<CancellationToken>())).ReturnsAsync(subscription.Object);

        await using var channelSubscription = await new NatsResponseChannelClient(raw.Object).SubscribeAsync("subj", _ => { }, CancellationToken.None);
        await foreach (var response in channelSubscription.ReadAsync(CancellationToken.None))
            return response;

        throw new InvalidOperationException("nothing was received");
    }

    // ---------------------------------------------------------------- a recovery bucket that was deleted

    [Theory]
    [InlineData("save")]
    [InlineData("look-up")]
    [InlineData("scan")]
    [InlineData("remove")]
    public async Task ALostRecoveryBucket_IsCreatedAgain_ByTheNextUse(string use)
    {
        // Before: "stream not found" from every save and look-up until some process restarted.
        var server = new BucketServer();
        var store = server.CreateStore();
        await store.SaveAsync("before", Registration("before"), Ttl);
        server.DeleteBucket();

        switch (use)
        {
            case "save":
                await store.SaveAsync("corr", Registration("corr"), Ttl);
                Assert.Single(await store.GetAllAsync("corr"));
                break;
            case "look-up":
                Assert.Empty(await store.GetAllAsync("before"));
                break;
            case "scan":
                await foreach (var state in store.ScanAsync())
                    Assert.Fail($"found {state.CorrelationId} in an empty bucket");
                break;
            default:
                Assert.False(await store.TryDeleteAsync("before", Guid.NewGuid()));
                break;
        }

        Assert.Equal(2, server.Creations);
    }

    [Theory]
    [InlineData(true)] // the registration joins a sibling's: an update
    [InlineData(false)] // the first of its id: a create
    public async Task ABucketLostBetweenTheReadAndTheWrite_IsCreatedAgain_AndTheRegistrationSaved(bool sibling)
    {
        // A write is told nothing: no stream listens on the key's subject, so nobody answers.
        var logger = new RecordingThrowingLogger<NatsKvStoreAdapter>();
        var server = new BucketServer();
        var store = server.CreateStore(logger);
        await store.SaveAsync(sibling ? "corr" : "other", Registration(sibling ? "corr" : "other"), Ttl);
        server.BeforeNextWrite = server.DeleteBucket;

        var registration = Registration("corr");
        await store.SaveAsync("corr", registration, Ttl);

        Assert.Equal(registration.RegistrationId, Assert.Single(await store.GetAllAsync("corr")).RegistrationId);
        Assert.Equal(2, server.Creations);
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, "created it again"));
    }

    [Fact]
    public async Task ALostBucket_IsCreatedOnce_HoweverManyWaitsMissIt()
    {
        var server = new BucketServer();
        var store = server.CreateStore();
        await store.SaveAsync("before", Registration("before"), Ttl);
        server.DeleteBucket();

        await Task.WhenAll(Enumerable.Range(0, 32).Select(i => Task.Run(() => store.SaveAsync($"corr-{i}", Registration($"corr-{i}"), Ttl)))).WaitAsync(HangGuard);

        Assert.Equal(2, server.Creations);
        for (var i = 0; i < 32; i++)
            Assert.Single(await store.GetAllAsync($"corr-{i}"));
    }

    [Fact]
    public async Task AWriteThatStaysUnanswered_IsMadeTwice_ThenFails()
    {
        // The stream is there, only without a leader: opening the bucket again repairs nothing.
        var server = new BucketServer();
        var store = server.CreateStore();
        await store.SaveAsync("before", Registration("before"), Ttl);
        var written = server.Writes;
        server.Leaderless = true;

        await Assert.ThrowsAsync<NatsJSPublishNoResponseException>(() => store.SaveAsync("corr", Registration("corr"), Ttl));

        Assert.Equal(written + 2, server.Writes);
        Assert.Equal(1, server.Creations);
    }

    [Fact]
    public async Task CallersBehindAFailedOpen_FailWithIt_InsteadOfTryingOneAfterAnother()
    {
        // Before: each of them asked in its turn, so the last of k callers waited k request timeouts.
        var opening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new BucketServer { OnOpen = () => opening.Task };
        var store = server.CreateStore();

        var saves = Enumerable.Range(0, 5).Select(i => store.SaveAsync($"corr-{i}", Registration($"corr-{i}"), Ttl)).ToArray();
        opening.SetException(new NatsJSApiNoResponseException());

        foreach (var save in saves)
            Assert.IsType<NatsJSApiNoResponseException>(await EndOf(save));
        Assert.Equal(1, server.Lookups);
    }

    // ---------------------------------------------------------------- a leader that may have been replaced

    /// <param name="replicas">Seconds since each replica was heard from; <c>x</c> behind the number: offline.</param>
    /// <param name="conclusive">Whether the leader still speaks for a majority of the stream's servers.</param>
    [Theory]
    [InlineData("", true)] // not replicated
    [InlineData("0.4 0.9", true)]
    [InlineData("0.4 71x", true)] // one server of three is gone for good
    [InlineData("0.4 71", true)]
    [InlineData("3.1 3.1", false)] // cut off
    [InlineData("0.4x 0.4x", false)]
    [InlineData("0 0", false)] // never heard from
    [InlineData("0.4 0.4 71x 71x", true)] // three of five
    [InlineData("0.4 71x 71x 71x", false)]
    [InlineData("0.4", true)]
    [InlineData("3.1", false)] // two servers need each other
    public async Task NothingRegistered_CountsOnlyFromALeaderAMajorityAnswered(string replicas, bool conclusive)
    {
        // Before: a leader that had been cut off and replaced went on answering "not found" for
        // seconds, and the response of a registration its successor had taken was acknowledged.
        var server = new BucketServer { Replicas = Replicas(replicas) };

        var lookup = server.CreateStore().GetAllAsync("corr");

        if (conclusive)
        {
            Assert.Null(await EndOf(lookup));
            Assert.Empty(await lookup);
        }
        else
        {
            Assert.Equal("corr", Assert.IsType<RecoveryStateUnconfirmedException>(await EndOf(lookup)).CorrelationId);
        }
    }

    [Fact]
    public async Task ALeaderWithoutAName_ConfirmsNothing()
    {
        var server = new BucketServer { Replicas = Replicas("0.4 0.4 0.4"), Leader = null };

        Assert.IsType<RecoveryStateUnconfirmedException>(await EndOf(server.CreateStore().GetAllAsync("corr")));
    }

    [Fact]
    public async Task ARegistrationTheOldLeaderDidNotHave_IsFoundOnceTheNewOneAnswers()
    {
        // The partition ends between the two requests: "nothing" came from the old leader, the good
        // standing is the new one's.
        var server = new BucketServer { Replicas = Replicas("0.4 0.9") };
        var store = server.CreateStore();
        await store.SaveAsync("corr", Registration("corr"), Ttl);
        server.HideEntriesUntilTheNextStatus();

        Assert.Single(await store.GetAllAsync("corr"));
    }

    [Fact]
    public async Task ARegistrationThatIsFound_CostsNoQuestionToTheLeader()
    {
        var server = new BucketServer { Replicas = Replicas("3.1 3.1") };
        var store = server.CreateStore();
        await store.SaveAsync("corr", Registration("corr"), Ttl);
        await store.GetAllAsync("corr");
        var asked = server.StatusRequests;

        Assert.Single(await store.GetAllAsync("corr"));

        Assert.Equal(asked, server.StatusRequests);
    }

    [Fact]
    public async Task AFailedQuestionToTheLeader_IsAFailedLookup()
    {
        var server = new BucketServer { Replicas = Replicas("0.4 0.9") };
        var store = server.CreateStore();
        await store.SaveAsync("other", Registration("other"), Ttl);
        await store.GetAllAsync("other");
        var failure = new NatsJSApiNoResponseException();
        server.StatusFailure = failure;

        Assert.Same(failure, await EndOf(store.GetAllAsync("corr")));
        Assert.True(ChannelOutage.IsMarked(failure));
    }

    private static List<PeerInfo> Replicas(string replicas)
        => [.. replicas.Split(' ', StringSplitOptions.RemoveEmptyEntries).Select((replica, i) => new PeerInfo
        {
            Name = $"n{i + 2}",
            Offline = replica.EndsWith('x'),
            Active = TimeSpan.FromSeconds(double.Parse(replica.TrimEnd('x'), System.Globalization.CultureInfo.InvariantCulture))
        })];

    // ---------------------------------------------------------------- a newer host's registration

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARegistrationOfANewerBuild_KeepsEveryMember_WhenASiblingIsSavedOrRemoved(bool saved)
    {
        // Before: rewritten from today's types, it lost the members they do not have, but kept its newer
        // version number, so the newer host took what was left for complete.
        var envelope = await RewriteNewerEnvelopeAsync(saved);

        var newer = envelope["States"]![0]!;
        Assert.Equal(RecoveryStateSchema.Current + 1, (int)newer["SchemaVersion"]!);
        Assert.Equal("""{"Name":"added later","Steps":[1,2]}""", newer["ResumeWorkflow"]?.ToJsonString());
        Assert.Equal(7, (int?)newer["ResumeCallback"]!["Priority"]);
        Assert.Equal("de", (string?)newer["ResumeCallback"]!["Params"]![0]!["Culture"]);
        Assert.Equal("""{"Version":"9.0"}""", envelope["WrittenBy"]?.ToJsonString());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AListANewerBuildKeepsBesideTheRegistrations_IsLeftOut_WhenTheyChange(bool saved)
    {
        // It may have one entry per registration, as the expiries have. Written back as it was, it would
        // give one registration's entry to another; without it the newer host reads an older envelope.
        var envelope = await RewriteNewerEnvelopeAsync(saved);

        Assert.Equal(saved ? 3 : 1, envelope["States"]!.AsArray().Count);
        Assert.Null(envelope["StateOwners"]);
    }

    /// <summary>
    /// What the bucket holds after this version has added a registration to a newer version's envelope,
    /// or removed its own from it.
    /// </summary>
    private static async Task<JsonNode> RewriteNewerEnvelopeAsync(bool saved)
    {
        var clock = new TestTimeProvider();
        var kv = new FakeNatsKvStore();
        var store = CreateStore(kv, clock);
        var key = NatsSubjectSchema.RecoveryKey("corr");
        var mine = Guid.NewGuid();
        var expires = clock.Now.AddMinutes(10).ToString("O");
        kv.Entries[key] = $$$"""
            {"States":[
               {"SchemaVersion":{{{RecoveryStateSchema.Current + 1}}},"RegistrationId":"{{{Guid.NewGuid()}}}","CorrelationId":"corr",
                "ResumeCallback":{"ServiceInterfaceFullName":"Tests.IService","MethodName":"Resume","Params":[{"Value":"x","Culture":"de"}],"Priority":7},
                "ResumeWorkflow":{"Name":"added later","Steps":[1,2]}},
               {"SchemaVersion":{{{RecoveryStateSchema.Current}}},"RegistrationId":"{{{mine}}}","CorrelationId":"corr"}],
             "StateExpiries":["{{{expires}}}","{{{expires}}}"],"ExpiresAtUtc":"{{{expires}}}",
             "WrittenBy":{"Version":"9.0"},"StateOwners":["a","b"]}
            """;

        if (saved)
            await store.SaveAsync("corr", Registration("corr"), Ttl);
        else
            Assert.True(await store.TryDeleteAsync("corr", mine));

        return JsonNode.Parse(kv.Entries[key])!;
    }

    [Fact]
    public async Task TodaysRegistration_IsWrittenAsEver()
    {
        // Hosts of the version before share the bucket: not a byte may differ for them.
        var clock = new TestTimeProvider();
        var kv = new FakeNatsKvStore();
        var state = Registration("corr");
        state.ResumeCallback = new ReflectionCallDto
        {
            ServiceInterfaceFullName = "Tests.IService",
            MethodName = "Resume",
            Params = [CallbackParam.ForValue("x"), CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
        };
        await CreateStore(kv, clock).SaveAsync("corr", state, Ttl);

        // The types as the serializer sees them without this store's own settings.
        var expires = clock.Now + Ttl;
        var written = kv.Entries[NatsSubjectSchema.RecoveryKey("corr")];
        Assert.Equal(JsonSerializer.Serialize(new { States = new[] { state }, StateExpiries = new[] { expires }, ExpiresAtUtc = expires }), written);
        Assert.Equal(
            ["SchemaVersion", "RegistrationId", "ResumeCallback", "FailureCallback", "CorrelationId", "PayloadTypeFullName", "RegisteredAtUtc", "Context"],
            JsonNode.Parse(written)!["States"]![0]!.AsObject().Select(member => member.Key).ToArray());
    }

    // ---------------------------------------------------------------- a logging provider that throws

    [Fact]
    public async Task ABucketWhoseSettingsDiffer_StillOpens_WhenTheLoggingProviderThrows()
    {
        // Before: the drift warning ran before the opened bucket was kept, so none was ever kept.
        var server = new BucketServer { StoredReplicas = 3 };
        var store = server.CreateStore(new RecordingThrowingLogger<NatsKvStoreAdapter> { ThrowOnMessageContaining = "already exists with" });

        await store.SaveAsync("corr", Registration("corr"), Ttl);

        Assert.Single(await store.GetAllAsync("corr"));
    }

    [Fact]
    public async Task AnUnreadableRegistration_IsReportedAsSuch_WhenTheLoggingProviderThrows()
    {
        // Before: the provider's exception came out instead, which the ingress answers by failing the waiter.
        var kv = new FakeNatsKvStore();
        kv.Entries[NatsSubjectSchema.RecoveryKey("broken")] = "{not-json";
        var expires = DateTimeOffset.UtcNow.AddHours(1).ToString("O");
        kv.Entries[NatsSubjectSchema.RecoveryKey("newer")] =
            $$"""{"States":[{"SchemaVersion":99,"RegistrationId":"{{Guid.NewGuid()}}","CorrelationId":"newer"}],"ExpiresAtUtc":"{{expires}}"}""";
        var store = CreateStore(kv, logger: new RecordingThrowingLogger<NatsRecoveryStateStore> { ThrowOnMessageContaining = "ecovery state at key" });

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => store.GetAllAsync("broken"));
        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => store.GetAllAsync("newer"));
    }

    [Fact]
    public void AChannelOnTheDefaultBucket_IsStillBuilt_WhenTheLoggingProviderThrows()
    {
        var logger = new RecordingThrowingLogger<NatsAsyncResponseChannel> { ThrowOnMessageContaining = "still the default" };

        Assert.NotNull(CreateChannel(_client, logger: logger, configure: options => options.SubjectPrefix = "orders"));
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>
    /// How <paramref name="call"/> ends: its exception, or <c>null</c>. Fails the test when it does not
    /// end, instead of throwing a TimeoutException that would pass for the call's own.
    /// </summary>
    private static async Task<Exception?> EndOf(Task call)
    {
        if (await Task.WhenAny(call, Task.Delay(HangGuard)) != call)
            Assert.Fail($"The call was still waiting after {HangGuard}.");

        return call.IsCanceled ? new TaskCanceledException(call) : call.Exception?.InnerException;
    }

    private static async Task WaitForTheReconnectAsync(CancellationToken token, TaskCompletionSource? givenUp = null)
    {
        try
        {
            await Task.Delay(Timeout.Infinite, token);
        }
        finally
        {
            givenUp?.TrySetResult();
        }
    }

    private NatsAsyncResponseChannel CreateChannel(
        INatsResponseChannelClient client,
        TimeProvider? clock = null,
        ILogger<NatsAsyncResponseChannel>? logger = null,
        Action<NatsAsyncResponseChannelOptions>? configure = null)
    {
        var options = new NatsAsyncResponseChannelOptions();
        configure?.Invoke(options);
        return new NatsAsyncResponseChannel(
            _services.GetRequiredService<IServiceScopeFactory>(),
            client,
            _registrations.Object,
            Options.Create(options),
            new AsyncResponseContextPropagation([]),
            logger ?? NullLogger<NatsAsyncResponseChannel>.Instance,
            clock ?? new VirtualTimeProvider());
    }

    private static NatsRecoveryStateStore CreateStore(INatsKvStore kv, TimeProvider? clock = null, ILogger<NatsRecoveryStateStore>? logger = null)
        => new(kv, Options.Create(new NatsAsyncResponseChannelOptions()), logger ?? NullLogger<NatsRecoveryStateStore>.Instance, clock);

    private static RecoveryState Registration(string correlationId) => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = correlationId,
        PayloadTypeFullName = typeof(OperationResult).FullName,
        RegisteredAtUtc = new DateTime(2026, 12, 23, 0, 0, 0, DateTimeKind.Utc)
    };

    private static Task PublishAsync(NatsAsyncResponseChannel channel, PublishKind kind) => kind switch
    {
        PublishKind.Response => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr"),
        PublishKind.RawJson => ((IRawAsyncResponsePublisher)channel).SetRawResponseJson("""{"Status":2}""", "corr"),
        _ => channel.SetException(new InvalidOperationException("boom"), "corr")
    };

    private void VerifyDeletes(Times times)
        => _registrations.Verify(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()), times);

    /// <summary>
    /// A client connection whose requests get the scripted answers: an ordinary request only the first
    /// one, a request that listens on all of them.
    /// </summary>
    private sealed class StubConnection
    {
        private readonly Mock<INatsConnection> _connection = new();

        public StubConnection()
        {
            _connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Open);
            _connection
                .Setup(c => c.RequestAsync<string?, string>(
                    It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<NatsHeaders?>(), It.IsAny<INatsSerialize<string?>?>(), It.IsAny<INatsDeserialize<string>?>(),
                    It.IsAny<NatsPubOpts?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string?, NatsHeaders?, INatsSerialize<string?>?, INatsDeserialize<string>?, NatsPubOpts?, NatsSubOpts?, CancellationToken>(
                    (subject, payload, headers, serializer, deserializer, _, _, token) => FirstAnswerAsync(subject, payload, headers, serializer, deserializer, token));
            _connection
                .Setup(c => c.RequestManyAsync<string?, string>(
                    It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<NatsHeaders?>(), It.IsAny<INatsSerialize<string?>?>(), It.IsAny<INatsDeserialize<string>?>(),
                    It.IsAny<NatsPubOpts?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string?, NatsHeaders?, INatsSerialize<string?>?, INatsDeserialize<string>?, NatsPubOpts?, NatsSubOpts?, CancellationToken>(
                    (_, payload, headers, _, _, _, options, token) => AllAnswersAsync(payload, headers, options, token));
            _connection
                .Setup(c => c.SubscribeCoreAsync<string>(It.IsAny<string>(), It.IsAny<string?>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<NatsSubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string?, INatsDeserialize<string>?, NatsSubOpts?, CancellationToken>((_, _, deserializer, _, _) =>
                {
                    Read(deserializer, """{"Success":true}""");
                    return new ValueTask<INatsSub<string>>(Mock.Of<INatsSub<string>>());
                });
            _connection
                .Setup(c => c.PublishAsync<string>(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<NatsHeaders?>(), It.IsAny<string?>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<NatsPubOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string, NatsHeaders?, string?, INatsSerialize<string>?, NatsPubOpts?, CancellationToken>((_, payload, _, _, serializer, _, _) =>
                {
                    Write(serializer, payload);
                    return ValueTask.CompletedTask;
                });
        }

        public INatsConnection Object => _connection.Object;

        /// <summary>The answers to every message, in order; none means that the request times out.</summary>
        public string?[] Answers { get; init; } = [];

        /// <summary>Nobody listens on the subject at all, which the server says at once.</summary>
        public bool NoResponders { get; init; }

        /// <summary>Awaited before anything is sent: the client's wait for the connection.</summary>
        public Func<CancellationToken, Task>? Down { get; init; }

        /// <summary>The registry the client falls back to for a call that names no serializer.</summary>
        public INatsSerializerRegistry Registry { get; init; } = NatsDefaultSerializerRegistry.Default;

        public List<(string? Payload, bool Probe, bool All)> Sent { get; } = [];
        public List<string> Subjects { get; } = [];

        /// <summary>What was put on the wire, and what the client made of what came from there.</summary>
        public List<string> Written { get; } = [];
        public List<string?> ReadBack { get; } = [];

        public NatsResponseChannelClient CreateClient(TimeProvider? clock = null, ILogger? logger = null) => new(new NatsRawRequester(Object, clock, jetStream: null, logger));

        private async ValueTask<NatsMsg<string>> FirstAnswerAsync(string subject, string? payload, NatsHeaders? headers, INatsSerialize<string?>? serializer, INatsDeserialize<string>? deserializer, CancellationToken token)
        {
            if (Down is { } down)
                await down(token);

            Subjects.Add(subject);
            Sent.Add((payload, IsProbe(headers), All: false));
            if (payload is not null)
                Write(serializer, payload);
            if (Registry != NatsDefaultSerializerRegistry.Default)
                Read(deserializer, """{"stream":"S"}""");

            if (NoResponders)
                throw new NatsNoRespondersException();

            return Answers.Length == 0 ? throw new NatsNoReplyException() : Answer(Answers[0]);
        }

        private async IAsyncEnumerable<NatsMsg<string>> AllAnswersAsync(string? payload, NatsHeaders? headers, NatsSubOpts? options, [EnumeratorCancellation] CancellationToken token)
        {
            await Task.Yield();
            token.ThrowIfCancellationRequested();
            Sent.Add((payload, IsProbe(headers), All: true));
            foreach (var answer in Answers)
            {
                // The client's default for such a request: an empty answer ends it unseen.
                if (answer is null && options?.StopOnEmptyMsg != false)
                    yield break;

                yield return Answer(answer);
            }
        }

        private static bool IsProbe(NatsHeaders? headers) => headers is not null && headers.ContainsKey(NatsChannelHeaders.Probe);

        private static NatsMsg<string> Answer(string? body) => new("inbox", replyTo: null, 0, headers: null, body, connection: null);

        private void Write(INatsSerialize<string>? serializer, string text)
        {
            var written = new ArrayBufferWriter<byte>();
            (serializer ?? Registry.GetSerializer<string>()).Serialize(written, text);
            Written.Add(Encoding.UTF8.GetString(written.WrittenSpan));
        }

        private void Read(INatsDeserialize<string>? deserializer, string text)
        {
            try
            {
                ReadBack.Add((deserializer ?? Registry.GetDeserializer<string>()).Deserialize(new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(text))));
            }
            catch (JsonException)
            {
                ReadBack.Add(null); // the client hands over an empty message
            }
        }
    }

    /// <summary>
    /// A server's recovery bucket as the KV adapter meets it through the client: values travel through
    /// the serializer of the call or, without one, of the connection's registry, and are read back raw
    /// from the stream; the bucket can be deleted, lose its leader, and be led by a server that others
    /// have replaced.
    /// </summary>
    private sealed class BucketServer
    {
        private const string Bucket = "asyncresponse-recovery";
        private readonly object _gate = new();
        private readonly Dictionary<string, (byte[] Value, ulong Revision)> _entries = new(StringComparer.Ordinal);
        private readonly Mock<INatsKVContext> _context = new();
        private bool _exists;
        private bool _hidden;
        private ulong _revision;

        public BucketServer()
        {
            var stream = new Mock<INatsJSStream>();
            stream.SetupGet(s => s.Info).Returns(() => new StreamInfo { Cluster = Replicas.Count == 0 ? null : new ClusterInfo { Leader = Leader, Replicas = Replicas } });
            stream.Setup(s => s.GetAsync(It.IsAny<StreamMsgGetRequest>(), It.IsAny<CancellationToken>()))
                .Returns<StreamMsgGetRequest, CancellationToken>((request, _) => Answer(() => Latest(request.LastBySubj!)));

            var jetStream = new Mock<INatsJSContext>();
            jetStream.Setup(j => j.GetStreamAsync("KV_" + Bucket, It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
                .Returns<string, StreamInfoRequest?, CancellationToken>((_, _, _) => Answer(() =>
                {
                    StatusRequests++;
                    if (StatusFailure is not null)
                        throw StatusFailure;

                    if (StatusRequests > 1)
                        _hidden = false;
                    return stream.Object;
                }));

            var store = new Mock<INatsKVStore>();
            store.Setup(s => s.TryUpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<ulong>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<CancellationToken>()))
                .Returns<string, string, ulong, INatsSerialize<string>?, CancellationToken>((key, value, revision, serializer, _) => new ValueTask<NatsResult<ulong>>(Write(key, value, revision, serializer)));
            store.Setup(s => s.DeleteAsync(It.IsAny<string>(), It.IsAny<NatsKVDeleteOpts?>(), It.IsAny<CancellationToken>()))
                .Returns<string, NatsKVDeleteOpts?, CancellationToken>((key, options, _) => Remove(key, options!.Revision));
            store.Setup(s => s.GetKeysAsync(It.IsAny<NatsKVWatchOpts?>(), It.IsAny<CancellationToken>())).Returns(Keys);
            store.Setup(s => s.GetStatusAsync(It.IsAny<CancellationToken>()))
                .Returns(() => new ValueTask<NatsKVStatus>(new NatsKVStatus(Bucket, false, TimeSpan.Zero, new StreamInfo { Config = new StreamConfig("KV_" + Bucket, [$"$KV.{Bucket}.>"]) { NumReplicas = StoredReplicas } })));

            _context.SetupGet(c => c.JetStreamContext).Returns(jetStream.Object);
            _context.Setup(c => c.GetStoreAsync(Bucket, It.IsAny<CancellationToken>())).Returns(async () =>
            {
                Lookups++;
                await (OnOpen?.Invoke() ?? Task.CompletedTask);
                return await Answer(() => store.Object);
            });
            _context.Setup(c => c.CreateStoreAsync(It.IsAny<NatsKVConfig>(), It.IsAny<CancellationToken>())).Returns(() =>
            {
                lock (_gate)
                {
                    Creations++;
                    _exists = true;
                }

                return new ValueTask<INatsKVStore>(store.Object);
            });
        }

        public int Lookups { get; private set; }
        public int Creations { get; private set; }
        public int Writes { get; private set; }
        public int StatusRequests { get; private set; }

        public INatsSerializerRegistry Registry { get; init; } = NatsDefaultSerializerRegistry.Default;
        public List<PeerInfo> Replicas { get; init; } = [];
        public string? Leader { get; init; } = "n1";
        public int StoredReplicas { get; init; } = 1;
        public Func<Task>? OnOpen { get; init; }
        public Exception? StatusFailure { get; set; }
        public bool Leaderless { get; set; }
        public Action? BeforeNextWrite { get; set; }

        public NatsRecoveryStateStore CreateStore(ILogger? logger = null)
            => Round69NatsChannelTests.CreateStore(new NatsKvStoreAdapter(_context.Object, new NatsAsyncResponseChannelOptions(), logger));

        public void DeleteBucket()
        {
            lock (_gate)
            {
                _exists = false;
                _entries.Clear();
            }
        }

        /// <summary>The old leader's view: no entry is there, until the stream is asked for its status again.</summary>
        public void HideEntriesUntilTheNextStatus() => _hidden = true;

        private ValueTask<T> Answer<T>(Func<T> answer)
        {
            lock (_gate)
            {
                try
                {
                    return new ValueTask<T>(_exists ? answer() : throw new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10059, Description = "stream not found" }));
                }
                catch (Exception ex)
                {
                    return ValueTask.FromException<T>(ex);
                }
            }
        }

        private StreamMsgGetResponse Latest(string subject)
            => _entries.TryGetValue(subject[$"$KV.{Bucket}.".Length..], out var entry) && !_hidden
                ? new StreamMsgGetResponse { Message = new StoredMessage { Subject = subject, Seq = entry.Revision, Data = entry.Value, Time = DateTimeOffset.UtcNow } }
                : throw new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10037, Description = "no message found" });

        private NatsResult<ulong> Write(string key, string value, ulong revision, INatsSerialize<string>? serializer)
        {
            var hook = BeforeNextWrite;
            BeforeNextWrite = null;
            hook?.Invoke();

            var bytes = new ArrayBufferWriter<byte>();
            (serializer ?? Registry.GetSerializer<string>()).Serialize(bytes, value);
            lock (_gate)
            {
                Writes++;
                if (!_exists || Leaderless)
                    return new NatsResult<ulong>(NatsJSPublishNoResponseException.Default);
                if (revision != RevisionOf(key))
                    return new NatsResult<ulong>(WrongRevision());

                _entries[key] = (bytes.WrittenSpan.ToArray(), ++_revision);
                return new NatsResult<ulong>(_revision);
            }
        }

        private ValueTask Remove(string key, ulong revision)
        {
            lock (_gate)
            {
                if (!_exists || Leaderless)
                    return ValueTask.FromException(NatsJSPublishNoResponseException.Default);
                if (revision != RevisionOf(key))
                    return ValueTask.FromException(WrongRevision());

                _entries.Remove(key);
                return ValueTask.CompletedTask;
            }
        }

        private async IAsyncEnumerable<string> Keys()
        {
            await Task.Yield();
            foreach (var key in await Answer(() => _entries.Keys.ToArray()))
                yield return key;
        }

        private ulong RevisionOf(string key) => _entries.TryGetValue(key, out var entry) ? entry.Revision : 0;

        private static NatsKVWrongLastRevisionException WrongRevision()
            => new(new ApiError { Code = 400, ErrCode = 10071, Description = "wrong last sequence: 0" });
    }
}
