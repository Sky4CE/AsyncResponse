using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using AsyncResponse.Testing;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.Serializers.Json;
using NATS.Net;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS transport: publishes made while the connection is down or the stream is gone, a connection
/// with a serializer registry of the application's own, messages the client cannot decode, the subject
/// filter of the durable consumers, and the dead-letter copy of a job JetStream has already forgotten.
/// </summary>
public sealed class Round69NatsTransportTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private const string DeadLetterSubject = "asyncresponse.transport.deadletter";
    private const string MessageId = "Nats-Msg-Id";
    private const string Reason = "AR-DeadLetter-Reason";
    private const string SourceSubject = "AR-DeadLetter-Source-Subject";

    private readonly VirtualTimeProvider _clock = new();

    // ---------------------------------------------------------------- a connection that is down

    [Fact]
    public async Task AWorkerPublishWhileTheConnectionIsDown_EndsWithATimeout_AfterItsAttempts()
    {
        // Before: the client waited for the reconnect inside the first attempt, for as long as it took.
        var jetStream = new ScriptedJetStream { OnPublish = (_, token) => Task.Delay(Timeout.Infinite, token) };
        var options = new NatsAsyncResponseTransportOptions { PublishMaxAttempts = 2 };
        var transport = new NatsWorkerTransport(Options.Create(options), jetStream, _clock);

        var publish = transport.PublishAsync(Job());
        var waited = await LetTimePassAsync(publish);

        Assert.IsType<TimeoutException>(publish.Exception?.InnerException);
        Assert.InRange(waited, TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(21)); // 2 × (5 s for the reply + 5 s for the connection)
        // Told that the job may have been accepted, the caller can only repeat it under a new id; the
        // attempts of one publish must not add copies of their own.
        Assert.Equal(2, jetStream.Attempts.Count);
        Assert.Single(jetStream.Attempts.Select(attempt => attempt.Headers[MessageId]).Distinct());
    }

    [Fact]
    public async Task PublishersBehindAFailedStreamCheck_FailWithIt_InsteadOfCheckingOneAfterAnother()
    {
        // Before: each of them ran the whole ladder in its turn.
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var jetStream = new ScriptedJetStream { OnEnsureStream = _ => answer.Task };
        var options = new NatsAsyncResponseTransportOptions { PublishMaxAttempts = 2, PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1) };
        var transport = new NatsWorkerTransport(Options.Create(options), jetStream, _clock);

        var publishes = Enumerable.Range(0, 5).Select(_ => transport.PublishAsync(Job())).ToArray();
        answer.SetException(new NatsJSApiNoResponseException());
        await LetTimePassAsync(Task.WhenAll(publishes));

        Assert.All(publishes, publish => Assert.IsType<NatsJSApiNoResponseException>(publish.Exception?.InnerException));
        Assert.Equal(2, jetStream.StreamChecks);
        Assert.Empty(jetStream.Attempts);
    }

    [Fact]
    public async Task AWorkerStreamThatWasDeleted_IsCreatedAgain_ByThePublishAfterTheFailedOne()
    {
        // Before: the check ran once per process, so a process that only publishes never recovered.
        var exists = false;
        var jetStream = new ScriptedJetStream
        {
            OnEnsureStream = _ =>
            {
                exists = true;
                return Task.CompletedTask;
            },
            OnPublish = (_, _) => exists ? Task.CompletedTask : Task.FromException(new NatsJSPublishNoResponseException())
        };
        var options = new NatsAsyncResponseTransportOptions { PublishMaxAttempts = 1 };
        var transport = new NatsWorkerTransport(Options.Create(options), jetStream);
        await transport.PublishAsync(Job());

        exists = false;
        await Assert.ThrowsAsync<NatsJSPublishNoResponseException>(() => transport.PublishAsync(Job()));
        await transport.PublishAsync(Job());

        Assert.Equal(2, jetStream.Stored.Count);
        Assert.Equal(2, jetStream.StreamChecks);
    }

    [Fact]
    public void AnIdTheStreamIsStillStoring_IsRepeated_NotReportedAsAFailure()
    {
        // What a replicated stream says to our own second attempt while the first is on its way to the
        // replicas; a moment later the same message is a duplicate, which is a success.
        var inProcess = new NatsJSApiException(new ApiError { Code = 409, ErrCode = 10158, Description = "duplicate message id is in process" });

        Assert.True(NatsTransportRetry.IsTransient(inProcess));
        Assert.False(NatsTransportRetry.IsTransient(new NatsJSApiException(new ApiError { Code = 400, ErrCode = 10071, Description = "wrong last sequence" })));
    }

    // ---------------------------------------------------------------- the application's serializer registry

    [Fact]
    public async Task Messages_TravelAsPlainText_WhateverTheApplicationsRegistry()
    {
        // Before: with a JSON registry on the shared connection a remote system's body did not decode,
        // arrived empty and was acknowledged.
        const string body = """{"CorrelationId":"corr","Status":2}""";
        var written = "";
        var jetStream = new Mock<INatsJSContext>();
        jetStream
            .Setup(j => j.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<NatsJSPubOpts?>(), It.IsAny<NatsHeaders?>(), It.IsAny<CancellationToken>()))
            .Returns<string, string, INatsSerialize<string>?, NatsJSPubOpts?, NatsHeaders?, CancellationToken>((_, payload, serializer, _, _, _) =>
            {
                var bytes = new ArrayBufferWriter<byte>();
                (serializer ?? NatsJsonSerializerRegistry.Default.GetSerializer<string>()).Serialize(bytes, payload);
                written = Encoding.UTF8.GetString(bytes.WrittenSpan);
                return new ValueTask<PubAckResponse>(new PubAckResponse { Stream = "stream", Seq = 1 });
            });
        var consumer = new Mock<INatsJSConsumer>();
        consumer.Setup(c => c.FetchAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<CancellationToken>()))
            .Returns<NatsJSFetchOpts, INatsDeserialize<string>?, CancellationToken>((_, deserializer, _) => Received(deserializer));
        consumer.Setup(c => c.FetchNoWaitAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<CancellationToken>()))
            .Returns<NatsJSFetchOpts, INatsDeserialize<string>?, CancellationToken>((_, deserializer, _) => Received(deserializer));
        jetStream.Setup(j => j.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);
        var adapter = new NatsJetStreamTransportAdapter(jetStream.Object);

        await adapter.PublishAsync("subj", body, headers: null, CancellationToken.None);

        Assert.Equal(body, written);
        Assert.Equal(body, (await FirstAsync(adapter.FetchAsync("stream", "durable", 1, TimeSpan.FromSeconds(1), CancellationToken.None))).Payload);
        Assert.Equal(body, (await FirstAsync(adapter.FetchNoWaitAsync("stream", "durable", 1, CancellationToken.None))).Payload);

        static IAsyncEnumerable<INatsJSMsg<string>> Received(INatsDeserialize<string>? deserializer)
            => One(new NatsJSMsg<string>(
                NatsMsg<string>.Build(
                    "subj",
                    replyTo: null,
                    headersBuffer: null,
                    new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(body)),
                    connection: null,
                    new NatsHeaderParser(Encoding.ASCII),
                    deserializer ?? NatsJsonSerializerRegistry.Default.GetDeserializer<string>()),
                Mock.Of<INatsJSContext>()));
    }

    [Theory]
    [InlineData("\"{\\\"Call\\\":{}}\"", """{"Call":{}}""")] // a job an older host queued through a JSON registry
    [InlineData("\"[1,2]\"", "[1,2]")]
    [InlineData("\"done\"", "\"done\"")] // a body that is a JSON string of its own accord
    [InlineData("\"{not closed", "\"{not closed")]
    [InlineData("\"\\ud800\"", "\"\\ud800\"")] // half a surrogate pair is JSON, but no text
    [InlineData("""{"Call":{}}""", """{"Call":{}}""")]
    public async Task AJobAnOlderHostWroteAsAJsonString_IsStillRead(string stored, string expected)
    {
        // It is on the stream already when the new version starts, or comes from a host that still runs the old one.
        var delivery = await FetchAsync(new NatsMsg<string>("subj", "$JS.ACK.stream.durable.1.42.1.1.0", 0, headers: null, stored, connection: null));

        Assert.Equal(expected, delivery.Payload);
        Assert.Null(delivery.DecodeError);
    }

    // ---------------------------------------------------------------- a message the client cannot decode

    [Fact]
    public async Task AMessageTheClientCannotDecode_IsHandedOver_WithWhatTheClientKept_AndItsStoredBodyAtHand()
    {
        // Before: an empty body. One header line with a space before its colon is enough, and the
        // client then drops the body, which was fine.
        const string body = """{"CorrelationId":"corr","Status":2}""";
        var jetStream = new Mock<INatsJSContext>();
        jetStream
            .Setup(j => j.JSRequestResponseAsync<StreamMsgGetRequest, StreamMsgGetResponse>(
                "$JS.API.STREAM.MSG.GET.stream", It.Is<StreamMsgGetRequest>(request => request.Seq == 42), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new StreamMsgGetResponse { Message = new StoredMessage { Subject = "subj", Seq = 42, Data = Encoding.UTF8.GetBytes(body), Time = DateTimeOffset.UtcNow } });

        var delivery = await FetchAsync(Undecodable(body), jetStream);

        Assert.NotNull(delivery.DecodeError);
        // The client's own error quotes the header line, and the reason travels into logs and the dead-letter copy.
        Assert.DoesNotContain("s3cret", delivery.DecodeError.ToString(), StringComparison.Ordinal);
        Assert.Equal("NATS/1.0\r\nX-Token : s3cret\r\n\r\n", delivery.Payload);
        Assert.NotNull(delivery.ReadStoredBodyAsync);
        Assert.Equal(body, Encoding.UTF8.GetString(await delivery.ReadStoredBodyAsync(CancellationToken.None)));
    }

    [Fact]
    public async Task ABodyTheClientKept_NeedsNoReadingBack()
    {
        // Its error has the body when only that could not be deserialized.
        var delivery = await FetchAsync(Undecodable("the body", "NATS/1.0\r\n\r\n", new RefusingDeserializer()));

        Assert.NotNull(delivery.DecodeError);
        Assert.Equal("the body", delivery.Payload);
        Assert.Null(delivery.ReadStoredBodyAsync);
    }

    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 3)]
    [InlineData(false, 0)] // no limit: it would come back for ever
    public async Task AnUndecodableMessage_IsDeadLetteredAtOnce_WithItsBody(bool earlyAck, int maxDeliveryAttempts)
    {
        // Before: the ingress took it for a message without a correlation id, and it was acknowledged away.
        // Trying it again is no use: the client makes the same of the same bytes.
        var jetStream = new ScriptedJetStream();
        var handled = 0;
        var subscriber = new NatsSubscriberOptions { MaxDeliveryAttempts = maxDeliveryAttempts };
        if (earlyAck)
            subscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4);
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        }, subscriber);

        var rec = new RecordingDelivery();
        await dispatcher.HandleAsync(Undecodable(rec, _ => Task.FromResult("the stored body")), CancellationToken.None);

        Assert.Equal((0, 1, 0), (rec.Acks, rec.Terms, rec.Naks.Count));
        var copy = Assert.Single(jetStream.Stored);
        Assert.Equal("the stored body", copy.Payload);
        Assert.Contains("could not decode", copy.Headers[Reason], StringComparison.Ordinal);
        Assert.Equal(0, Volatile.Read(ref handled));
    }

    [Fact]
    public async Task UndecodableMessagesWhoseBodiesCannotBeRead_LeaveTheQueue_AndTheHealthyOnesTheirTurn()
    {
        // A user without the permission to read them back. Before: each came back every 5 s for good, and
        // held the subscriber for the 5 s the client waits for an answer that never comes.
        var jetStream = new ScriptedJetStream();
        var handled = new List<string>();
        var logger = new CollectingLogger();
        var reads = 0;
        await using var dispatcher = CreateDispatcher(jetStream, (delivery, _) =>
        {
            handled.Add(delivery.Payload);
            return Task.CompletedTask;
        }, new NatsSubscriberOptions(), logger);
        var broken = Enumerable.Range(0, 20).Select(_ => new RecordingDelivery()).ToArray();
        var healthy = new RecordingDelivery();

        var waited = await LetTimePassAsync(HandleAllAsync());

        Assert.Equal(["healthy"], handled);
        Assert.Equal(1, healthy.Acks);
        Assert.All(broken, rec => Assert.Equal((0, 1, 0), (rec.Acks, rec.Terms, rec.Naks.Count)));
        Assert.Equal(20, jetStream.Stored.Count);
        Assert.All(jetStream.Stored, copy =>
        {
            Assert.Equal("the header lines", copy.Payload); // what is known
            Assert.Contains("body could not be read back", copy.Headers[Reason], StringComparison.Ordinal);
        });
        // The first one is asked for as often as anything here is tried; the ones after it are not asked for at all.
        Assert.Equal(new NatsAsyncResponseTransportOptions().PublishMaxAttempts, reads);
        Assert.InRange(waited, TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(17));
        Assert.Single(logger.Messages, message => message.Contains("read back", StringComparison.Ordinal) && message.Contains("next minute", StringComparison.Ordinal));

        async Task HandleAllAsync()
        {
            foreach (var rec in broken)
                await dispatcher.HandleAsync(Undecodable(rec, NoAnswerAsync), CancellationToken.None);
            await dispatcher.HandleAsync(healthy.Create("healthy", numDelivered: 1), CancellationToken.None);
        }

        async Task<string> NoAnswerAsync(CancellationToken token)
        {
            reads++;
            await Task.Delay(TimeSpan.FromSeconds(5), _clock, token);
            throw new NatsJSApiNoResponseException();
        }
    }

    [Fact]
    public async Task ReadingABodyBack_IsTriedAgain_AfterAMinute()
    {
        var jetStream = new ScriptedJetStream();
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => Task.CompletedTask, new NatsSubscriberOptions());

        await dispatcher.HandleAsync(Undecodable(new RecordingDelivery(), _ => Task.FromException<string>(new NatsPublishForbiddenException("$JS.API.STREAM.MSG.GET.S"))), CancellationToken.None);
        _clock.Advance(TimeSpan.FromMinutes(1));
        await dispatcher.HandleAsync(Undecodable(new RecordingDelivery(), _ => Task.FromResult("the stored body")), CancellationToken.None);

        Assert.Equal(["the header lines", "the stored body"], jetStream.Stored.Select(copy => copy.Payload).ToArray());
    }

    [Fact]
    public async Task AStopWhileABodyIsReadBack_LeavesTheMessageOnTheStream()
    {
        // Another host can still read it. The stop is no reason to bury it without its body.
        using var stopping = new CancellationTokenSource();
        var jetStream = new ScriptedJetStream();
        var rec = new RecordingDelivery();
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => Task.CompletedTask, new NatsSubscriberOptions());

        var handling = dispatcher.HandleAsync(Undecodable(rec, async token =>
        {
            stopping.Cancel();
            await Task.Delay(Timeout.Infinite, token);
            return "never";
        }), stopping.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => handling.WaitAsync(HangGuard));
        Assert.Empty(jetStream.Attempts);
        Assert.Equal((0, 0, 0), (rec.Acks, rec.Terms, rec.Naks.Count));
    }

    [Fact]
    public async Task AnUndecodableMessage_IsDropped_WithoutAskingForItsBody_WhenDeadLetteringIsOff()
    {
        var jetStream = new ScriptedJetStream();
        var rec = new RecordingDelivery();
        await using var dispatcher = CreateDispatcher(
            jetStream, (_, _) => Task.CompletedTask, new NatsSubscriberOptions(), options: new NatsAsyncResponseTransportOptions { DeadLetterEnabled = false });

        await dispatcher.HandleAsync(Undecodable(rec, _ => throw new InvalidOperationException("nobody needs it")), CancellationToken.None);

        Assert.Empty(jetStream.Attempts);
        Assert.Equal((0, 1, 0), (rec.Acks, rec.Terms, rec.Naks.Count));
    }

    // ---------------------------------------------------------------- the consumer's subject filter

    [Fact]
    public async Task ACreatedConsumer_DeliversOnlyTheTransportsSubject()
    {
        // Before: no filter. On a stream that captures more it took foreign messages too, and a
        // dead-letter copy could come back as a new job.
        var created = await CreatedConsumerAsync("orders.transport.worker", [], streamSubjects: null);

        Assert.Equal("orders.transport.worker", created.FilterSubject);
        Assert.Null(created.FilterSubjects);
    }

    [Theory]
    [InlineData("orders.transport.>", "orders.transport.response orders.transport.response.eu")]
    [InlineData("orders.transport.response", "orders.transport.response")] // the stream does not carry the other one
    public async Task ACreatedResponseConsumer_StillServesNamedReplyTargets_TheStreamCaptures(string captured, string delivered)
    {
        // An operator adds such a subject to the response stream; without a filter the consumer always took it.
        var created = await CreatedConsumerAsync("orders.transport.response", ["orders.transport.response.eu"], [captured]);

        Assert.Equal(delivered.Split(' '), (created.FilterSubjects ?? [created.FilterSubject!]).ToArray());
    }

    [Fact]
    public async Task TheResponseSubscriber_NamesItsReplyTargetsSubjects()
    {
        var jetStream = new ScriptedJetStream();
        var options = new NatsAsyncResponseTransportOptions { SubjectPrefix = "orders" };
        options.AddReplyTarget("same", "orders.transport.response").AddReplyTarget("eu", "orders.transport.response.eu");
        using var subscriber = new NatsResponseIngressSubscriber(Options.Create(options), jetStream, new FakeAsyncResponseIngress(), NullLogger<NatsResponseIngressSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            var consumer = await jetStream.FirstConsumer.Task.WaitAsync(HangGuard);
            Assert.Equal("orders.transport.response", consumer.Subject);
            Assert.Equal(["orders.transport.response.eu"], consumer.Further);
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }
    }

    [Theory]
    [InlineData("orders.>", 1)]
    [InlineData("orders.transport.worker", 0)] // nothing else is on the stream: the filter changes nothing
    [InlineData(null, 0)] // the stream cannot be read: advisory
    public async Task AnExistingConsumerWithoutAFilter_IsUsedAsItIs_AndReportedOnceWhereItMatters(string? captured, int warnings)
    {
        var jetStream = new Mock<INatsJSContext>();
        var consumer = new Mock<INatsJSConsumer>();
        consumer.SetupGet(c => c.Info).Returns(new ConsumerInfo
        {
            StreamName = "ORDERS",
            Name = "workers",
            Config = new ConsumerConfig("workers") { AckPolicy = ConsumerConfigAckPolicy.Explicit, AckWait = TimeSpan.FromSeconds(30), MaxDeliver = -1 }
        });
        jetStream.Setup(j => j.GetConsumerAsync("ORDERS", "workers", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);
        StreamCaptures(jetStream, "ORDERS", captured is null ? null : [captured]);
        var logger = new RecordingThrowingLogger<NatsJetStreamTransportAdapter>();
        var adapter = new NatsJetStreamTransportAdapter(jetStream.Object, logger);

        for (var i = 0; i < 3; i++) // every attempt of the subscriber
            await adapter.EnsureConsumerAsync("ORDERS", "orders.transport.worker", "workers", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        Assert.Equal(warnings, logger.CountEntries(LogLevel.Warning, "has no subject filter"));
        jetStream.Verify(j => j.CreateConsumerAsync(It.IsAny<string>(), It.IsAny<ConsumerConfig>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    // ---------------------------------------------------------------- the only copy of a job

    [Fact]
    public async Task AnAlreadyAckedJobsCopy_SurvivesALeaderElection_UnderOneMessageId()
    {
        // Before: one attempt. A stream without a leader refuses it within a millisecond, and
        // JetStream had forgotten the job at its ACK.
        var electedAt = _clock.GetUtcNow() + TimeSpan.FromSeconds(9);
        var jetStream = new ScriptedJetStream
        {
            OnPublish = (_, _) => _clock.GetUtcNow() < electedAt ? Task.FromException(new NatsJSPublishNoResponseException()) : Task.CompletedTask
        };
        var logger = new CollectingLogger();

        await FailInBackgroundAsync(jetStream, logger);

        Assert.Equal(DeadLetterSubject, Assert.Single(jetStream.Stored).Subject);
        Assert.True(jetStream.Attempts.Count > 1);
        Assert.Single(jetStream.Attempts.Select(attempt => attempt.Headers[MessageId]).Distinct());
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to dead-letter", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ACopyThatStaysRefused_IsGivenUpAfterFifteenSeconds_WithOneLine()
    {
        // Every further failing job would otherwise hold a background worker for good.
        var jetStream = new ScriptedJetStream { OnPublish = (_, _) => Task.FromException(new NatsJSPublishNoResponseException()) };
        var logger = new CollectingLogger();

        var waited = await FailInBackgroundAsync(jetStream, logger);

        Assert.Empty(jetStream.Stored);
        Assert.InRange(waited, TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(16));
        Assert.Single(logger.Messages, message => message.Contains("Failed to dead-letter", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("full")] // an old dead-letter stream with work-queue retention, which nobody empties
    [InlineData("other")] // any other answer: the stream has decided
    [InlineData("missing")] // nobody answers, and nobody ever will
    [InlineData("forbidden")]
    public async Task ACopyTheServerRefusesForGood_IsNotTriedAgain(string refusal)
    {
        // Before: up to 15 s for each, so a few failing jobs kept every background worker from the healthy ones.
        var jetStream = new ScriptedJetStream
        {
            StreamIsMissing = refusal == "missing",
            OnPublish = (_, _) => Task.FromException(refusal switch
            {
                "full" => new NatsJSApiException(new ApiError { Code = 503, ErrCode = 10077, Description = "maximum messages exceeded" }),
                "other" => new NatsJSApiException(new ApiError { Code = 400, ErrCode = 10060, Description = "expected stream does not match" }),
                "missing" => new NatsJSPublishNoResponseException(),
                _ => new NatsPublishForbiddenException(DeadLetterSubject)
            })
        };
        var logger = new CollectingLogger();

        // With CreateStreams a missing stream is created, and the copy goes there.
        var waited = await FailInBackgroundAsync(jetStream, logger, options: new NatsAsyncResponseTransportOptions { CreateStreams = refusal != "missing" });

        Assert.Single(jetStream.Attempts);
        Assert.Equal(TimeSpan.Zero, waited); // the report came at once, too
        var line = Assert.Single(logger.Entries, entry => entry.Message.Contains("Failed to dead-letter", StringComparison.Ordinal));
        if (refusal == "missing")
            Assert.Contains("does not exist", line.Exception!.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACopyOurOwnEarlierAttemptIsStoring_IsWaitedFor()
    {
        // The one answer that passes: the copy is on its way to the replicas, and then it is a duplicate, a success.
        var jetStream = new ScriptedJetStream
        {
            OnPublish = (attempt, _) => attempt < 3
                ? Task.FromException(new NatsJSApiException(new ApiError { Code = 409, ErrCode = 10158, Description = "duplicate message id is in process" }))
                : Task.CompletedTask
        };

        await FailInBackgroundAsync(jetStream, new CollectingLogger());

        Assert.Single(jetStream.Stored);
    }

    [Fact]
    public async Task AfterFifteenSecondsInVain_EachCopyGetsOneAttempt_UntilOneIsWritten()
    {
        // The stream has lost its majority for good: only the first failing job may cost its worker the wait.
        var refusing = true;
        var jetStream = new ScriptedJetStream { OnPublish = (_, _) => refusing ? Task.FromException(new NatsJSPublishNoResponseException()) : Task.CompletedTask };
        var reported = new SemaphoreSlim(0);
        var subscriber = new NatsSubscriberOptions
        {
            OnBackgroundFailure = _ =>
            {
                reported.Release();
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => throw new InvalidOperationException("boom"), subscriber);

        Assert.InRange(await FailOneAsync(), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(16));
        var before = jetStream.Attempts.Count;
        Assert.Equal(TimeSpan.Zero, await FailOneAsync());
        Assert.Equal(before + 1, jetStream.Attempts.Count);

        refusing = false;
        await FailOneAsync();
        Assert.Single(jetStream.Stored);

        refusing = true; // the next outage is worth waiting for again
        Assert.InRange(await FailOneAsync(), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(16));

        async Task<TimeSpan> FailOneAsync()
        {
            await dispatcher.HandleAsync(new RecordingDelivery().Create("payload", numDelivered: 1), CancellationToken.None);
            return await LetTimePassAsync(reported.WaitAsync());
        }
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData(typeof(NatsJSApiNoResponseException), false)] // the server does not say
    [InlineData(typeof(TimeoutException), false)]
    public async Task AStreamIsMissing_OnlyWhenTheServerSaysSo(Type? failure, bool missing)
    {
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.GetStreamAsync("dead", It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(failure is null
                ? new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10059, Description = "stream not found" })
                : (Exception)Activator.CreateInstance(failure)!);
        INatsJetStreamTransport adapter = new NatsJetStreamTransportAdapter(jetStream.Object);

        Assert.Equal(missing, await adapter.IsStreamMissingAsync("dead", CancellationToken.None));
    }

    // ---------------------------------------------------------------- a missing permission

    [Fact]
    public async Task APublishTheServerForbids_EndsWithThatRefusal_InsteadOfASilence()
    {
        // Through the real client: nats-server reports the refusal on the connection, not to the call, which
        // otherwise waits out its timeout and looks like one that a stream without a leader left unanswered.
        await using var server = new ForbiddingServer(DeadLetterSubject);
        await using var connection = new NatsConnection(new NatsOpts { Url = server.Url, RequestTimeout = HangGuard });
        using var adapter = new NatsJetStreamTransportAdapter(connection.CreateJetStreamContext(), null, 1, new NatsPublishPermissions(connection));

        var refusal = await Assert.ThrowsAsync<NatsPublishForbiddenException>(() => adapter.PublishAsync(DeadLetterSubject, "{}", headers: null, CancellationToken.None));

        Assert.Contains($"'{DeadLetterSubject}'", refusal.Message, StringComparison.Ordinal);
        Assert.False(NatsTransportRetry.IsTransient(refusal));
    }

    [Fact]
    public async Task ARefusalOfAnotherSubject_OrOfASubscription_EndsNoCall()
    {
        var connection = new Mock<INatsConnection>();
        using var permissions = new NatsPublishPermissions(connection.Object);
        var answer = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = permissions.CallAsync("orders.dead", token => answer.Task.WaitAsync(token), CancellationToken.None);
        foreach (var error in new[]
                 {
                     "Permissions Violation for Publish to \"orders.dead.letters\"",
                     "Permissions Violation for Subscription to \"orders.dead\"",
                     "Maximum Subscriptions Exceeded"
                 })
            connection.Raise(c => c.ServerError += null, connection.Object, new NatsServerErrorEventArgs(error));
        answer.SetResult("stored");

        Assert.Equal("stored", await call.WaitAsync(HangGuard));
    }

    [Fact]
    public void ASubscribersDisposal_LetsGoOfTheApplicationsConnection()
    {
        // The connection is the application's, and can outlive the host.
        var connection = new Mock<INatsConnection>();
        connection.SetupGet(c => c.Opts).Returns(NatsOpts.Default);
        var subscriber = new NatsResponseIngressSubscriber(
            Options.Create(new NatsAsyncResponseTransportOptions()), connection.Object, new FakeAsyncResponseIngress(), NullLogger<NatsResponseIngressSubscriber>.Instance);
        connection.VerifyAdd(c => c.ServerError += It.IsAny<AsyncEventHandler<NatsServerErrorEventArgs>>(), Times.Once);

        subscriber.Dispose();

        connection.VerifyRemove(c => c.ServerError -= It.IsAny<AsyncEventHandler<NatsServerErrorEventArgs>>(), Times.Once);
    }

    [Fact]
    public async Task AJobJetStreamStillHolds_IsNakedAfterOneAttempt()
    {
        // Its burial is repeated with its next delivery; waiting here would hold the consume loop.
        var jetStream = new ScriptedJetStream { OnPublish = (_, _) => Task.FromException(new NatsJSPublishNoResponseException()) };
        var rec = new RecordingDelivery();
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => throw new InvalidOperationException("boom"), new NatsSubscriberOptions { MaxDeliveryAttempts = 1 });

        await dispatcher.HandleAsync(rec.Create("payload", numDelivered: 1), CancellationToken.None).WaitAsync(HangGuard);

        // Two burials of one message must not be taken for one: the second may follow a TERM that failed.
        Assert.False(Assert.Single(jetStream.Attempts).Headers.ContainsKey(MessageId));
        Assert.Equal(0, rec.Terms);
        Assert.Single(rec.Naks);
    }

    [Fact]
    public async Task AStopDuringALeaderElection_StillWritesTheQueuedJobsCopies()
    {
        // The stop has a quarter of the drain budget for them, 5 s here, and refused copies half of that.
        // Before: one attempt each, all of them over within milliseconds.
        var reserveStarted = DateTimeOffset.MaxValue;
        var jetStream = new ScriptedJetStream
        {
            OnPublish = (_, _) =>
            {
                if (reserveStarted == DateTimeOffset.MaxValue)
                    reserveStarted = _clock.GetUtcNow();
                return _clock.GetUtcNow() < reserveStarted + TimeSpan.FromSeconds(1) ? Task.FromException(new NatsJSPublishNoResponseException()) : Task.CompletedTask;
            }
        };
        var busy = await BusyDispatcherAsync(jetStream, running: 1, queued: 3);

        await StopAsync(busy, routed: () => Volatile.Read(ref busy.Reported) == 3);

        Assert.Equal(["queued-1", "queued-2", "queued-3"], jetStream.Stored.Select(copy => copy.Payload).Order().ToArray());
        busy.Release.TrySetResult();
    }

    [Fact]
    public async Task CopiesThatAreWritten_MayTakeTheWholeReserve()
    {
        // Only refusals are cut short for the reports: a copy that gets written is worth more than a report. The first
        // copy goes ahead, and the others follow side by side.
        var underWay = 0;
        var jetStream = new ScriptedJetStream
        {
            OnPublish = (_, token) =>
            {
                var writing = Task.Delay(TimeSpan.FromSeconds(2), _clock, token);
                Interlocked.Increment(ref underWay);
                return writing;
            }
        };
        var busy = await BusyDispatcherAsync(jetStream, running: 1, queued: 10);

        await StopAsync(busy, routed: () => Volatile.Read(ref busy.Reported) == 10, refusalsLapse: () => Volatile.Read(ref underWay) == 10);

        Assert.Equal(10, jetStream.Stored.Count); // 4 s of 5
        Assert.Equal(10, Volatile.Read(ref busy.Reported));
        busy.Release.TrySetResult();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(250)] // what the client waits after "no responders", before it says so
    [InlineData(5_000)] // no answer at all: its request timeout, as long as the whole reserve
    public async Task AStopWithoutADeadLetterLeader_StillReportsEveryQueuedJob(int refusalMilliseconds)
    {
        // The copies may take half of the reserve, so the reports, then the only record, keep the other half.
        var jetStream = new ScriptedJetStream
        {
            OnPublish = async (_, token) =>
            {
                await Task.Delay(TimeSpan.FromMilliseconds(refusalMilliseconds), _clock, token);
                throw new NatsJSPublishNoResponseException();
            }
        };
        var busy = await BusyDispatcherAsync(jetStream, running: 1, queued: 50);

        var waited = await StopAsync(busy, routed: () => Volatile.Read(ref busy.Reported) == 50, refusalsLapse: () => true);

        Assert.Equal(50, Volatile.Read(ref busy.Reported));
        Assert.True(waited <= TimeSpan.FromSeconds(20), $"the stop took {waited} of its 20 s");
        busy.Release.TrySetResult();
    }

    /// <param name="room">Bytes the server's limit leaves above the job as it was published.</param>
    [Theory]
    [InlineData(700, true, true, false)]
    [InlineData(100, false, true, false)]
    [InlineData(0, false, false, false)]
    [InlineData(700, true, true, true)]
    [InlineData(100, false, true, true)]
    [InlineData(0, false, false, true)]
    public async Task AJobAtTheSizeLimit_IsDeadLettered_WithWhatStillFits(int room, bool reason, bool source, bool earlyAck)
    {
        // Before: with its new headers the copy was larger than the job, the client refused it, and the
        // job came back every 5 s for good (or, already acknowledged, was lost).
        var payload = new string('x', 1000);
        var job = new Dictionary<string, string> { [MessageId] = Guid.NewGuid().ToString("N"), ["AR-Correlation-Id"] = "corr" };
        var jetStream = new ScriptedJetStream { MaxPayload = ScriptedJetStream.SizeOf(payload, job) + room };
        var rec = new RecordingDelivery();
        var failure = new InvalidOperationException(new string('e', 600));
        if (earlyAck)
        {
            await FailInBackgroundAsync(jetStream, new CollectingLogger(), rec.Create(payload, numDelivered: 1, headers: job), failure);
        }
        else
        {
            await using var dispatcher = CreateDispatcher(jetStream, (_, _) => throw failure, new NatsSubscriberOptions { MaxDeliveryAttempts = 1 });
            await dispatcher.HandleAsync(rec.Create(payload, numDelivered: 1, headers: job), CancellationToken.None);
            Assert.Equal((1, 0), (rec.Terms, rec.Naks.Count));
        }

        var copy = Assert.Single(jetStream.Stored);
        Assert.Equal(payload, copy.Payload);
        Assert.Equal("corr", copy.Headers["AR-Correlation-Id"]);
        Assert.Equal((reason, source), (copy.Headers.ContainsKey(Reason), copy.Headers.ContainsKey(SourceSubject)));
    }

    [Fact]
    public async Task AForeignMessageAtTheSizeLimit_LosesEvenTheCopysOwnId_BeforeItLosesTheCopy()
    {
        // It came without a message id, so a copy that carries one is larger than the message was.
        var payload = new string('x', 1000);
        var jetStream = new ScriptedJetStream { MaxPayload = ScriptedJetStream.SizeOf(payload, new Dictionary<string, string>()) };

        await FailInBackgroundAsync(jetStream, new CollectingLogger(), new RecordingDelivery().Create(payload, numDelivered: 1));

        Assert.Empty(Assert.Single(jetStream.Stored).Headers);
    }

    [Fact]
    public async Task AJobLargerThanTheLimitItself_IsDeadLettered_WithoutItsBody()
    {
        // The server's limit has been lowered since the job was published. The refusal stays the same however often the
        // job comes back.
        var jetStream = new ScriptedJetStream { MaxPayload = 500 };
        var rec = new RecordingDelivery();
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => throw new InvalidOperationException("boom"), new NatsSubscriberOptions { MaxDeliveryAttempts = 1 });

        await dispatcher.HandleAsync(rec.Create(new string('x', 1000), numDelivered: 1), CancellationToken.None);

        var copy = Assert.Single(jetStream.Stored);
        Assert.Empty(copy.Payload);
        Assert.Contains("1000 bytes", copy.Headers[Reason], StringComparison.Ordinal);
        Assert.Contains("boom", copy.Headers[Reason], StringComparison.Ordinal);
        Assert.Equal((1, 0), (rec.Terms, rec.Naks.Count));
    }

    // ---------------------------------------------------------------- the end of the drain

    [Fact]
    public async Task AStopThatCutsOffRunningJobs_SaysHowMany()
    {
        // Before: neither line mentioned them. They were ACKed when they were queued, so nothing
        // brings them back, and only the jobs behind them were counted.
        var busy = await BusyDispatcherAsync(new ScriptedJetStream(), running: 2, queued: 1);

        await StopAsync(busy, routed: () => Volatile.Read(ref busy.Reported) == 1);

        var lines = busy.Logger.Messages.Where(message => message.Contains("2 still running", StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, lines.Length);
        Assert.Contains("did not drain within", lines[0], StringComparison.Ordinal); // when the handlers' time is up
        Assert.Contains("JetStream will not redeliver them", lines[1], StringComparison.Ordinal); // when the stop goes on without them
        busy.Release.TrySetResult();
    }

    [Fact]
    public async Task ARunningJobThatEndsWithinTheReserve_IsNotReportedAsLost()
    {
        var busy = await BusyDispatcherAsync(new ScriptedJetStream(), running: 2, queued: 0);
        busy.Logger.OnMessage = message =>
        {
            if (message.Contains("did not drain within", StringComparison.Ordinal))
                busy.Release.TrySetResult();
        };

        await StopAsync(busy, routed: () => false);

        Assert.DoesNotContain(busy.Logger.Messages, message => message.Contains("JetStream will not redeliver them", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- a logging provider that throws

    [Fact]
    public async Task StreamsAndConsumersWhoseSettingsDiffer_AreStillUsed_WhenTheLoggingProviderThrows()
    {
        // Before: each of these lines failed the subscriber's attempt, so nothing was consumed for as
        // long as the provider threw.
        var jetStream = new Mock<INatsJSContext>();
        var stream = new Mock<INatsJSStream>();
        stream.SetupGet(s => s.Info).Returns(new StreamInfo { Config = new StreamConfig("S", ["subj", "other"]) { Retention = StreamConfigRetention.Workqueue, MaxMsgs = 7 } });
        jetStream.Setup(j => j.GetStreamAsync("S", It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>())).ReturnsAsync(stream.Object);
        var consumer = new Mock<INatsJSConsumer>();
        consumer.SetupGet(c => c.Info).Returns(new ConsumerInfo
        {
            StreamName = "S",
            Name = "durable",
            Config = new ConsumerConfig("durable") { AckPolicy = ConsumerConfigAckPolicy.Explicit, AckWait = TimeSpan.FromSeconds(10), MaxDeliver = -1 }
        });
        jetStream.Setup(j => j.GetConsumerAsync("S", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);
        var adapter = new NatsJetStreamTransportAdapter(jetStream.Object, new CollectingLogger { ThrowOnMessageContaining = "NATS" });

        await adapter.EnsureStreamAsync("S", "subj", 100, CancellationToken.None);
        await adapter.EnsureDeadLetterStreamAsync("S", "subj", 100, CancellationToken.None);
        Assert.Equal(TimeSpan.FromSeconds(10), await adapter.EnsureConsumerAsync("S", "subj", "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None));
    }

    // ---------------------------------------------------------------- helpers

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] }
    };

    private NatsMessageDispatcher CreateDispatcher(
        INatsJetStreamTransport jetStream,
        Func<NatsJobDelivery, CancellationToken, Task> handler,
        NatsSubscriberOptions subscriber,
        ILogger? logger = null,
        NatsAsyncResponseTransportOptions? options = null)
    {
        options ??= new NatsAsyncResponseTransportOptions();
        return new NatsMessageDispatcher(
            handler, jetStream, options, subscriber, new NatsTransportSubjectSchema(options), logger ?? NullLogger.Instance, NatsSubscriberRole.Worker, "workers", timeProvider: _clock);
    }

    /// <summary>
    /// Runs one early-ACKed job whose handler fails until its burial is over, one way or the other, and
    /// returns how long that took.
    /// </summary>
    private async Task<TimeSpan> FailInBackgroundAsync(
        ScriptedJetStream jetStream, ILogger logger, NatsJobDelivery? delivery = null, Exception? failure = null, NatsAsyncResponseTransportOptions? options = null)
    {
        var over = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = new NatsSubscriberOptions
        {
            OnBackgroundFailure = _ => // comes after the copy
            {
                over.TrySetResult();
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4);
        await using var dispatcher = CreateDispatcher(jetStream, (_, _) => throw failure ?? new InvalidOperationException("boom"), subscriber, logger, options);

        await dispatcher.HandleAsync(delivery ?? new RecordingDelivery().Create("payload", numDelivered: 1), CancellationToken.None);
        return await LetTimePassAsync(over.Task);
    }

    /// <summary>
    /// An early-ACK dispatcher with <paramref name="running"/> jobs inside a handler that ignores the
    /// cancellation, as the real one does, and <paramref name="queued"/> behind them. Its drain budget is
    /// 20 s: 15 for the handlers, 5 for what is left.
    /// </summary>
    private async Task<BusyDispatcher> BusyDispatcherAsync(ScriptedJetStream jetStream, int running, int queued)
    {
        var busy = new BusyDispatcher();
        var subscriber = new NatsSubscriberOptions
        {
            OnBackgroundFailure = _ =>
            {
                Interlocked.Increment(ref busy.Reported);
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(running, backgroundQueueCapacity: running + queued + 1, TimeSpan.FromSeconds(20));
        busy.Dispatcher = CreateDispatcher(
            jetStream,
            async (_, _) =>
            {
                Interlocked.Increment(ref busy.Started);
                await busy.Release.Task;
            },
            subscriber,
            busy.Logger);
        for (var i = 1; i <= running; i++)
        {
            await busy.Dispatcher.HandleAsync(new RecordingDelivery().Create($"running-{i}", numDelivered: 1), CancellationToken.None);
            using var guard = new CancellationTokenSource(HangGuard);
            while (Volatile.Read(ref busy.Started) < i)
                await Task.Delay(1, guard.Token);
        }

        for (var i = 1; i <= queued; i++)
            await busy.Dispatcher.HandleAsync(new RecordingDelivery().Create($"queued-{i}", numDelivered: 1), CancellationToken.None);
        return busy;
    }

    private sealed class BusyDispatcher
    {
        public NatsMessageDispatcher Dispatcher = null!;
        public int Started;
        public int Reported;

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CollectingLogger Logger { get; } = new();

        /// <summary>Whether the handlers' share of the budget is over; logged before anything is done with the rest of it.</summary>
        public bool DrainLapsed => Logger.Messages.Any(message => message.Contains("did not drain within", StringComparison.Ordinal));
    }

    /// <summary>
    /// Moves the clock from timer to timer until <paramref name="call"/> has ended, and returns how much
    /// time that took on it. Fails the test when the call hangs without a timer of its own.
    /// </summary>
    /// <param name="call">What to wait for.</param>
    /// <param name="mayLapse">
    /// Whether the timer that is due at the given time may fire now. For a budget the answer is no until it
    /// is meant to run out: while the code under it is merely between two timers of its own, moving on to
    /// the budget's end would cut it off.
    /// </param>
    private async Task<TimeSpan> LetTimePassAsync(Task call, Func<DateTimeOffset, bool>? mayLapse = null)
    {
        var started = _clock.GetUtcNow();
        using var guard = new CancellationTokenSource(HangGuard);
        while (!call.IsCompleted)
        {
            Assert.False(guard.IsCancellationRequested, $"The call was still waiting after {HangGuard}.");
            if (_clock.NextTimerDueAt is { } due && mayLapse?.Invoke(due) != false)
                _clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        return _clock.GetUtcNow() - started;
    }

    /// <summary>
    /// Stops <paramref name="busy"/>. Its reserve runs out once <paramref name="routed"/> says that nothing
    /// is left to do in it. So does the half of it that may go by without a copy being written, unless
    /// <paramref name="refusalsLapse"/> says that none is.
    /// </summary>
    private Task<TimeSpan> StopAsync(BusyDispatcher busy, Func<bool> routed, Func<bool>? refusalsLapse = null)
    {
        var refusalsEnd = _clock.GetUtcNow() + TimeSpan.FromSeconds(17.5);
        return LetTimePassAsync(
            busy.Dispatcher.DisposeAsync().AsTask(),
            due => !busy.DrainLapsed || routed() || due < refusalsEnd || refusalsLapse?.Invoke() == true);
    }

    /// <summary>The first delivery of a message whose headers the client could not parse.</summary>
    private static NatsJobDelivery Undecodable(RecordingDelivery recording, Func<CancellationToken, Task<string>> readStoredBody)
        => recording.Create("the header lines", numDelivered: 1) with
        {
            DecodeError = new InvalidDataException("The NATS client could not decode this message."),
            ReadStoredBodyAsync = async token => Encoding.UTF8.GetBytes(await readStoredBody(token))
        };

    private static NatsMsg<string> Undecodable(string body, string headers = "NATS/1.0\r\nX-Token : s3cret\r\n\r\n", INatsDeserialize<string>? deserializer = null)
        => NatsMsg<string>.Build(
            "subj",
            "$JS.ACK.stream.durable.1.42.7.1700000000000000000.0", // delivered once, stream sequence 42
            new ReadOnlySequence<byte>(Encoding.ASCII.GetBytes(headers)),
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(body)),
            connection: null,
            new NatsHeaderParser(Encoding.ASCII),
            deserializer ?? NatsUtf8PrimitivesSerializer<string>.Default);

    private sealed class RefusingDeserializer : INatsDeserialize<string>
    {
        public string Deserialize(in ReadOnlySequence<byte> buffer) => throw new InvalidOperationException("not mine");
    }

    /// <summary>What the transport makes of one message of stream "stream".</summary>
    private static async Task<NatsJobDelivery> FetchAsync(NatsMsg<string> message, Mock<INatsJSContext>? jetStream = null)
    {
        jetStream ??= new Mock<INatsJSContext>();
        var consumer = new Mock<INatsJSConsumer>();
        consumer.Setup(c => c.FetchAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<CancellationToken>()))
            .Returns(One(new NatsJSMsg<string>(message, jetStream.Object)));
        jetStream.Setup(j => j.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);

        return await FirstAsync(new NatsJetStreamTransportAdapter(jetStream.Object).FetchAsync("stream", "durable", 1, TimeSpan.FromSeconds(1), CancellationToken.None));
    }

    /// <summary>The configuration of the consumer that is created where none exists.</summary>
    private static async Task<ConsumerConfig> CreatedConsumerAsync(string subject, string[] further, string[]? streamSubjects)
    {
        ConsumerConfig? created = null;
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(j => j.GetConsumerAsync("ORDERS", "durable", It.IsAny<CancellationToken>()))
            .ThrowsAsync(new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10014, Description = "consumer not found" }));
        jetStream.Setup(j => j.CreateConsumerAsync("ORDERS", It.IsAny<ConsumerConfig>(), It.IsAny<CancellationToken>()))
            .Callback<string, ConsumerConfig, CancellationToken>((_, config, _) => created = config)
            .ReturnsAsync(Mock.Of<INatsJSConsumer>());
        StreamCaptures(jetStream, "ORDERS", streamSubjects);
        INatsJetStreamTransport adapter = new NatsJetStreamTransportAdapter(jetStream.Object);

        if (further.Length == 0)
            await adapter.EnsureConsumerAsync("ORDERS", subject, "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);
        else
            await adapter.EnsureConsumerAsync("ORDERS", subject, further, "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        return created ?? throw new InvalidOperationException("no consumer was created");
    }

    private static void StreamCaptures(Mock<INatsJSContext> jetStream, string name, string[]? subjects)
    {
        var setup = jetStream.Setup(j => j.GetStreamAsync(name, It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()));
        if (subjects is null)
            setup.ThrowsAsync(new NatsJSApiNoResponseException());
        else
        {
            var info = new StreamInfo { Config = new StreamConfig(name, subjects) };
            setup.ReturnsAsync(Mock.Of<INatsJSStream>(stream => stream.Info == info));
        }
    }

    private static async IAsyncEnumerable<INatsJSMsg<string>> One(NatsJSMsg<string> message)
    {
        await Task.Yield();
        yield return message;
    }

    private static async Task<NatsJobDelivery> FirstAsync(IAsyncEnumerable<NatsJobDelivery> deliveries)
    {
        await foreach (var delivery in deliveries)
            return delivery;

        throw new InvalidOperationException("nothing was delivered");
    }

    /// <summary>
    /// A JetStream transport whose stream checks and publishes end as scripted. With a
    /// <see cref="MaxPayload"/> it refuses a larger message before sending it, as the client does.
    /// </summary>
    private sealed class ScriptedJetStream : INatsJetStreamTransport
    {
        private int _attempts;
        private int _streamChecks;

        /// <summary>Runs for each publish, with its one-based number; ends it like the client's own call.</summary>
        public Func<int, CancellationToken, Task>? OnPublish { get; init; }

        public Func<CancellationToken, Task>? OnEnsureStream { get; init; }

        public int? MaxPayload { get; init; }

        /// <summary>What the server says about the dead-letter stream; <c>false</c> as well when it does not say.</summary>
        public bool StreamIsMissing { get; init; }

        public Task<bool> IsStreamMissingAsync(string stream, CancellationToken cancellationToken) => Task.FromResult(StreamIsMissing);

        public ConcurrentQueue<(string Subject, string Payload, IReadOnlyDictionary<string, string> Headers)> Attempts { get; } = new();
        public ConcurrentQueue<(string Subject, string Payload, IReadOnlyDictionary<string, string> Headers)> Stored { get; } = new();
        public TaskCompletionSource<(string Subject, IReadOnlyCollection<string> Further)> FirstConsumer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int StreamChecks => Volatile.Read(ref _streamChecks);

        /// <summary>A message's size as the client counts it: the body, and the header block.</summary>
        public static int SizeOf(string payload, IReadOnlyDictionary<string, string> headers)
            => Encoding.UTF8.GetByteCount(payload)
                + (headers.Count == 0 ? 0 : "NATS/1.0\r\n\r\n".Length + headers.Sum(header => header.Key.Length + header.Value.Length + ": \r\n".Length));

        public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _streamChecks);
            return OnEnsureStream?.Invoke(cancellationToken) ?? Task.CompletedTask;
        }

        public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
            => EnsureConsumerAsync(stream, subject, [], durable, ackWait, maxDeliveryAttempts, cancellationToken);

        public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, IReadOnlyCollection<string> furtherSubjects, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
        {
            FirstConsumer.TrySetResult((subject, furtherSubjects));
            return Task.FromResult(ackWait);
        }

        public async Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        {
            // A copy: the caller may change its headers for the next attempt.
            var message = (subject, payload, Headers: (IReadOnlyDictionary<string, string>)new Dictionary<string, string>(headers ?? new Dictionary<string, string>()));
            if (SizeOf(payload, message.Headers) is var size && size > MaxPayload)
                throw new NatsPayloadTooLargeException($"Payload size {size} exceeds server's maximum payload size {MaxPayload}");

            Attempts.Enqueue(message);
            if (OnPublish is { } publish)
                await publish(Interlocked.Increment(ref _attempts), cancellationToken);

            Stored.Enqueue(message);
            return Stored.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
            yield break;
        }
    }

    /// <summary>
    /// As much of a nats-server as a client needs to connect and publish. It answers what is published on one
    /// subject the way the real one answers a user who may not publish there.
    /// </summary>
    private sealed class ForbiddingServer : IAsyncDisposable
    {
        private readonly string _forbidden;
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _serving;

        public ForbiddingServer(string forbidden)
        {
            _forbidden = forbidden;
            _listener.Start();
            Url = $"nats://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
            _serving = ServeAsync();
        }

        public string Url { get; }

        private async Task ServeAsync()
        {
            try
            {
                using var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                await using var wire = client.GetStream();
                await using var input = new BufferedStream(wire);
                await SendAsync("""INFO {"server_id":"fake","server_name":"fake","version":"2.10.22","proto":1,"headers":true,"max_payload":1048576,"client_id":1}""");
                while (await ReadLineAsync() is { } line)
                {
                    var words = line.Split(' ');
                    if (words[0] == "PING")
                        await SendAsync("PONG");
                    if (words[0] is not ("PUB" or "HPUB"))
                        continue;

                    await input.ReadExactlyAsync(new byte[int.Parse(words[^1], System.Globalization.CultureInfo.InvariantCulture) + 2], _stop.Token);
                    if (words[1] == _forbidden)
                        await SendAsync($"-ERR 'Permissions Violation for Publish to \"{_forbidden}\"'");
                }

                async Task SendAsync(string line) => await wire.WriteAsync(Encoding.ASCII.GetBytes(line + "\r\n"), _stop.Token);

                async Task<string?> ReadLineAsync()
                {
                    var line = new List<byte>();
                    var next = new byte[1];
                    while (await input.ReadAsync(next, _stop.Token) == 1)
                    {
                        if (next[0] == (byte)'\n')
                            return Encoding.ASCII.GetString(line.ToArray()).TrimEnd('\r');
                        line.Add(next[0]);
                    }

                    return null;
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or SocketException)
            {
                // The test is over.
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            await _serving;
        }
    }
}
