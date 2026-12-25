using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.RabbitMQ;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// SQS, Azure Service Bus and Google Pub/Sub when something does not go through: how long a Pub/Sub publish
/// or a call to SQS may take, what a stop reports of the jobs it leaves behind, and what the log says of a
/// subscriber that receives nothing or of a message that is given up.
/// </summary>
public sealed class Round70CloudTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan PublishTimeout = new GooglePubSubAsyncResponseOptions().PublishTimeout;

    // ---------------------------------------------------------------- Google Pub/Sub: a flow that outlasts its delivery

    [Fact]
    public async Task PubSub_TheWakeUpOfAFlowThatIsAlive_IsLookedAtAgain_AndCostsNoDeliveryAttempt()
    {
        // Past MaxTotalAckExtension Pub/Sub delivers the message of a flow that still waits a second time.
        var clock = new VirtualTimeProvider();
        var logger = new CollectingLogger();
        var looks = 0;
        await using var dispatcher = Dispatcher(() => Interlocked.Increment(ref looks) < 3 ? StillAlive() : Task.CompletedTask, logger, clock);
        var reply = dispatcher.HandleAsync(new PubsubMessage { MessageId = "wake-up" }, CancellationToken.None);
        for (var look = 1; look < 3; look++)
        {
            Assert.False(reply.IsCompleted, "handed back, the message comes straight back, one attempt of a DeadLetterPolicy poorer");
            await clock.AdvanceToTimerAsync(clock.GetUtcNow() + TimeSpan.FromMinutes(5), "nobody looks again whether the flow is still alive");
        }

        Assert.Equal(SubscriberClient.Reply.Ack, await reply.WaitAsync(HangGuard));
        Assert.Equal(3, looks);
        Assert.DoesNotContain(logger.Messages, message => message.Contains("handling failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(60, 10)] // the default
    [InlineData(4, 2)]
    [InlineData(1, 2)]
    public async Task PubSub_TheWakeUpOfAFlowThatIsAlive_IsKept_UntilTheClientSoonExtendsItsDeadlineNoMore(int extensionMinutes, int expectedLooks)
    {
        var extension = TimeSpan.FromMinutes(extensionMinutes);
        var clock = new VirtualTimeProvider();
        var began = clock.GetUtcNow();
        var looks = 0;
        await using var dispatcher = Dispatcher(
            () =>
            {
                Interlocked.Increment(ref looks);
                return StillAlive();
            },
            new CollectingLogger(),
            clock,
            extension);
        var reply = dispatcher.HandleAsync(new PubsubMessage { MessageId = "wake-up" }, CancellationToken.None);
        while (!reply.IsCompleted)
        {
            await UntilAsync(() => reply.IsCompleted || clock.NextTimerDueAt is not null, "nobody looks again whether the flow is still alive");
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
        }

        Assert.Equal(SubscriberClient.Reply.Nack, await reply);
        Assert.Equal(expectedLooks, looks);
        Assert.Equal(extension * 0.75, clock.GetUtcNow() - began);
    }

    [Fact]
    public async Task PubSub_AStop_WaitsForNoFurtherLookAtAFlowThatIsAlive()
    {
        var clock = new VirtualTimeProvider();
        await using var dispatcher = Dispatcher(StillAlive, new CollectingLogger(), clock);
        var reply = dispatcher.HandleAsync(new PubsubMessage { MessageId = "wake-up" }, CancellationToken.None);
        await UntilAsync(() => clock.NextTimerDueAt is not null, "nobody means to look again whether the flow is still alive");

        await dispatcher.DrainInFlightAsync(TimeSpan.FromSeconds(10), clock).WaitAsync(HangGuard);
        Assert.False(reply.IsCompleted, "handed back before the client stops, the message comes straight back");
        dispatcher.ReleaseHeldDeliveries();
        Assert.Equal(SubscriberClient.Reply.Nack, await reply.WaitAsync(HangGuard));
    }

    [Theory]
    [InlineData(true, 2, true)]
    [InlineData(true, 1, false)]
    [InlineData(true, null, false)] // no DeadLetterPolicy: nobody counts
    [InlineData(false, 2, false)]
    public async Task PubSub_WhereADeadLetterPolicyCounts_TheEngineIsToldOfARedelivery(bool worker, int? attempt, bool expected)
    {
        // For a flow that has waited in a process that died: it goes on waiting under a fresh message.
        bool? told = null;
        var waited = false;
        await using var dispatcher = Dispatcher(
            async () =>
            {
                var slot = DeliverySlot.Current;
                told = slot?.IsRedelivery ?? false;
                Assert.Equal(told, slot?.EarlierHoldIsGone ?? false);
                Assert.True(slot is null || slot.State is DeliverySlotState.Running, "no place was taken, so the engine cannot tell a wait from a run");

                // What the engine does around a wait: nothing may come of it here, where the client gives the places.
                slot?.Leave();
                await (slot?.ReturnAsync(CancellationToken.None) ?? Task.CompletedTask).WaitAsync(HangGuard);
                slot?.Leave();
                await (slot?.ReturnAsync(CancellationToken.None) ?? Task.CompletedTask).WaitAsync(HangGuard);
                waited = true;
            },
            new CollectingLogger(),
            TimeProvider.System,
            role: worker ? GooglePubSubSubscriberRole.Worker : GooglePubSubSubscriberRole.ResponseIngress);
        var message = new PubsubMessage { MessageId = "wake-up" };
        if (attempt is { } count)
            message.Attributes["googclient_deliveryattempt"] = count.ToString(System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(attempt, message.GetDeliveryAttempt());

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(message, CancellationToken.None));
        Assert.Equal(expected, told);
        Assert.True(waited);
        Assert.Null(DeliverySlot.Current);
    }

    /// <summary>What the engine says of the second delivery of a wake-up whose flow is alive on the first.</summary>
    private static Task StillAlive()
        => Task.FromException(new DurableFlowLeaseContendedException("flow", "the run is alive") { IsHeldByOwnJob = true });

    private static GooglePubSubMessageDispatcher Dispatcher(
        Func<Task> handler,
        CollectingLogger logger,
        TimeProvider clock,
        TimeSpan? extension = null,
        GooglePubSubSubscriberRole role = GooglePubSubSubscriberRole.Worker)
        => GooglePubSubMessageDispatcher.Create(
            (_, _) => handler(),
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions { MaxTotalAckExtension = extension ?? TimeSpan.FromHours(1) },
            logger,
            "workers",
            role,
            clock: clock);

    // ---------------------------------------------------------------- Google Pub/Sub: publishing

    [Fact]
    public async Task PubSub_WhileTheServiceDoesNotAnswer_EveryPublishEndsWithinItsLimit_AndSaysTheJobMayHaveArrived()
    {
        // The real client library over a service that takes the calls and does not answer them.
        var clock = new VirtualTimeProvider();
        var service = new PubSubService { Silent = true };
        await using var transport = PublishingTo(service, clock);

        var publishes = Enumerable.Range(0, 20).Select(i => transport.PublishAsync(Job($"job-{i}"))).ToArray();
        await UntilAsync(() => !service.Calls.IsEmpty, "nothing is sent");
        Assert.DoesNotContain(publishes, publish => publish.IsCompleted);
        clock.Advance(PublishTimeout);
        await UntilAsync(
            () => publishes.All(publish => publish.IsCompleted),
            () => $"{publishes.Count(publish => !publish.IsCompleted)} of 20 publishes still wait for a service that does not answer");

        foreach (var publish in publishes)
        {
            var failure = await Assert.ThrowsAsync<TimeoutException>(() => publish);
            Assert.Contains("'jobs'", failure.Message, StringComparison.Ordinal);
            Assert.Contains("PublishTimeout", failure.Message, StringComparison.Ordinal);
            Assert.Contains("may have been accepted", failure.Message, StringComparison.Ordinal);
        }

        service.Answer();
    }

    [Fact]
    public async Task PubSub_OnlyAFewUnansweredJobsAreLeftWithTheClient_AndTheOthersAreNeverSent()
    {
        // The client library sends whatever it was given once the service is back, also for callers that
        // have given up and enqueued again.
        var clock = new VirtualTimeProvider();
        var service = new PubSubService { Silent = true };
        await using var transport = PublishingTo(service, clock, places: 3);

        var publishes = Enumerable.Range(0, 5).Select(i => transport.PublishAsync(Job($"job-{i}"))).ToArray();
        clock.Advance(PublishTimeout);
        await UntilAsync(() => publishes.All(publish => publish.IsCompleted), "a publish waits for a service that does not answer");
        var late = transport.PublishAsync(Job("late")); // the three still keep their places
        clock.Advance(PublishTimeout);
        await UntilAsync(() => late.IsCompleted, "a publish waits for a service that does not answer");

        var messages = new List<string>();
        foreach (var publish in publishes.Append(late))
            messages.Add((await Assert.ThrowsAsync<TimeoutException>(() => publish)).Message);
        Assert.All(messages[..3], message => Assert.Contains("may have been accepted", message, StringComparison.Ordinal));
        Assert.All(messages[3..], message => Assert.Contains("was not sent", message, StringComparison.Ordinal));

        service.Answer();
        await UntilAsync(() => service.Accepted.Count >= 3, "the client library does not send what it was given");
        await transport.PublishAsync(Job("after")).WaitAsync(HangGuard); // there are places again
        Assert.Equal(["after", "job-0", "job-1", "job-2"], service.Accepted.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task PubSub_ACallerThatGivesUpWhileItWaitsForAPlace_SendsNothing()
    {
        var clock = new VirtualTimeProvider();
        var service = new PubSubService { Silent = true };
        await using var transport = PublishingTo(service, clock, places: 1);
        using var caller = new CancellationTokenSource();

        var first = transport.PublishAsync(Job("first"));
        await UntilAsync(() => !service.Calls.IsEmpty, "nothing is sent");
        var second = transport.PublishAsync(Job("second"), caller.Token);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.WaitAsync(HangGuard));

        service.Answer();
        await first.WaitAsync(HangGuard);
        await transport.PublishAsync(Job("third")).WaitAsync(HangGuard);
        Assert.Equal(["first", "third"], service.Accepted);
    }

    [Fact]
    public async Task PubSub_AClientThatIsNotBuiltInTime_SendsNothing_AndDoesNotHoldUpTheNextPublish()
    {
        // Building it reads credentials, from a metadata service that may not answer. This one ignores its token.
        var clock = new VirtualTimeProvider();
        var service = new PubSubService();
        var firstBuild = new TaskCompletionSource<IGooglePubSubPublisherClient>(TaskCreationOptions.RunContinuationsAsynchronously);
        var unused = new Mock<IGooglePubSubPublisherClient>();
        var builds = 0;
        await using var transport = new GooglePubSubWorkerTransport(
            Options.Create(PubSubOptions()),
            _ => Interlocked.Increment(ref builds) == 1 ? firstBuild.Task : Task.FromResult(service.Client()))
        {
            Clock = clock,
            MaxPublishesInFlight = 100
        };

        var publish = transport.PublishAsync(Job("first"));
        clock.Advance(PublishTimeout);
        await UntilAsync(() => publish.IsCompleted, "a publish waits for a client that is never built");
        var failure = await Assert.ThrowsAsync<TimeoutException>(() => publish);
        Assert.Contains("was not sent", failure.Message, StringComparison.Ordinal);

        await transport.PublishAsync(Job("second")).WaitAsync(HangGuard);
        Assert.Equal(["second"], service.Accepted);

        // The one that is built after all is not left open.
        firstBuild.SetResult(unused.Object);
        await UntilAsync(() => unused.Invocations.Any(call => call.Method.Name == nameof(IGooglePubSubPublisherClient.ShutdownAsync)), "a client that nobody uses is left open");
    }

    [Fact]
    public async Task PubSub_APublishTheServiceRefuses_StillReportsTheServicesOwnError()
    {
        var clock = new VirtualTimeProvider();
        var service = new PubSubService { Refuse = StatusCode.PermissionDenied };
        await using var transport = PublishingTo(service, clock, places: 1);

        for (var i = 0; i < 3; i++) // a refused publish gives its place back
            Assert.Equal(StatusCode.PermissionDenied, (await Assert.ThrowsAsync<RpcException>(() => transport.PublishAsync(Job("job")).WaitAsync(HangGuard))).StatusCode);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(60 * 24 * 60 * 60d)] // no timer lasts that long
    public void PubSub_APublishTimeoutNoTimerCanKeep_IsRefused(double seconds)
    {
        var options = PubSubOptions();
        options.PublishTimeout = TimeSpan.FromSeconds(seconds);

        var refusal = Assert.Throws<InvalidOperationException>(() => new GooglePubSubWorkerTransport(Options.Create(options)));
        Assert.Contains("PublishTimeout", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(30, 31)]
    [InlineData(0.5, 1.5)]
    [InlineData(600, 60)] // the client library's own limit
    public void PubSub_ACallTheServiceDoesNotAnswer_IsNotLeftOpenLongAfterItsPublish(double publishTimeout, double expected)
    {
        // It holds one of the client library's connections, a few per process.
        var options = PubSubOptions();
        options.PublishTimeout = TimeSpan.FromSeconds(publishTimeout);

        var builder = GooglePubSubWorkerTransport.CreatePublisherBuilder(options);

        Assert.Equal(TopicName.FromProjectTopic("project-a", "jobs"), builder.TopicName);
        Assert.Equal(TimeSpan.FromSeconds(expected), builder.ApiSettings.PublishSettings.Expiration.Timeout);
        Assert.NotNull(builder.ApiSettings.PublishSettings.Retry);
    }

    // ---------------------------------------------------------------- SQS: a connection that is dead

    [Theory]
    [InlineData("http://localhost:4566", null)]
    [InlineData(null, "eu-central-1")]
    public void Sqs_TheClientThisPackageBuilds_LimitsEveryCall(string? serviceUrl, string? region)
    {
        // Left to itself the SDK waits 100 seconds for an answer, on each of its three tries. The longest
        // healthy call is a receive: SQS holds it for up to 20 seconds.
        var config = SqsClientFactory.CreateConfig(new SqsAsyncResponseOptions { ServiceUrl = serviceUrl, Region = region });

        Assert.Equal(TimeSpan.FromSeconds(30), config.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(5), config.ConnectTimeout);
    }

    [Fact]
    public async Task Sqs_ACallOnADeadConnection_GoesOnOnAnotherOne()
    {
        // What the limit is good for: the SDK takes a try that ran into it for a passing fault. The first
        // connection takes the request and stays silent, as behind a firewall that has forgotten it.
        await using var service = new SqsServiceWithADeadConnection();
        var config = SqsClientFactory.CreateConfig(new SqsAsyncResponseOptions { ServiceUrl = service.Url });
        config.Timeout = TimeSpan.FromSeconds(1); // in place of the thirty
        using var client = new Amazon.SQS.AmazonSQSClient(new Amazon.Runtime.BasicAWSCredentials("test", "test"), config);

        var url = await new SqsClientAdapter(client, ownsClient: false).GetQueueUrlAsync("workers").WaitAsync(HangGuard);

        Assert.Equal(SqsServiceWithADeadConnection.QueueUrl, url);
        Assert.True(service.Connections >= 2, $"{service.Connections} connection(s)");
    }

    [Fact]
    public void Sqs_AnEndpointThatTakesNoConnectionYet_IsWaitedForAtStartup()
    {
        // How the SDK reports a connection that was not made in time: there is no cancellation inside.
        Assert.True(SqsQueueProvisioningService.IsTransientProvisioningFailure(
            new TimeoutException("A connection could not be established within the configured ConnectTimeout.")));
    }

    // ---------------------------------------------------------------- the jobs a stop leaves behind

    [Theory]
    [InlineData("RabbitMQ")]
    [InlineData("SQS")]
    [InlineData("Azure Service Bus")]
    [InlineData("Google Pub/Sub")]
    [InlineData("Kafka")]
    [InlineData("NATS")]
    public async Task AStop_ReportsEveryEarlyAckedJobItLeavesBehind_HoweverSlowTheReportsAre(string transport)
    {
        // The broker has forgotten these jobs, so the report is all that is left of them. Each one publishes
        // to a queue that does not answer. (Kafka does not hand them out again, but gives each a dead letter.)
        const int queued = 40;
        var never = new TaskCompletionSource();
        var handlerRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerEnds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = new ConcurrentQueue<string>();
        var logger = new CollectingLogger();
        var (dispatcher, enqueue) = EarlyAck(
            transport,
            capacity: queued,
            () =>
            {
                handlerRuns.TrySetResult();
                return handlerEnds.Task;
            },
            id =>
            {
                reported.Enqueue(id);
                return new ValueTask(never.Task);
            },
            logger);

        await enqueue("running");
        await handlerRuns.Task.WaitAsync(HangGuard);
        string[] jobs = [.. Enumerable.Range(0, queued).Select(i => $"job-{i}")];
        foreach (var job in jobs)
            await enqueue(job);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);

        await UntilAsync(() => reported.Count == queued, () => $"{reported.Count} of {queued} jobs were reported");
        Assert.Equal(jobs, reported);
        Assert.Contains(logger.Messages, message =>
            message.Contains("lapsed with 40 already-", StringComparison.Ordinal)
            && message.Contains("0 of the reports had finished", StringComparison.Ordinal));
        handlerEnds.SetResult();
    }

    [Theory]
    [InlineData("RabbitMQ")]
    [InlineData("SQS")]
    [InlineData("Azure Service Bus")]
    [InlineData("Google Pub/Sub")]
    public async Task AStop_WithNobodyToReportTo_SaysThatTheJobsAreLost(string transport)
    {
        var handlerRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerEnds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger();
        var (dispatcher, enqueue) = EarlyAck(
            transport,
            capacity: 2,
            () =>
            {
                handlerRuns.TrySetResult();
                return handlerEnds.Task;
            },
            report: null,
            logger);

        await enqueue("running");
        await handlerRuns.Task.WaitAsync(HangGuard);
        await enqueue("job-0");
        await enqueue("job-1");
        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);
        handlerEnds.SetResult();

        Assert.Contains(logger.Messages, message =>
            message.Contains("lapsed with 2 already-", StringComparison.Ordinal)
            && message.Contains("OnBackgroundFailure is not set, so they are lost", StringComparison.Ordinal));
        Assert.Contains(logger.Messages, message => message.Contains("job-1", StringComparison.Ordinal) && message.Contains("was not started", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- Google Pub/Sub: a subscriber that receives nothing

    [Theory]
    [InlineData(StatusCode.Unavailable)]
    [InlineData(StatusCode.Cancelled)]
    public async Task PubSub_WhenNoPullWorksForAMinute_AWarningSaysSo_ThenAnError_AndOneLineWhenOneWorksAgain(StatusCode refusal)
    {
        // The real client library over a service that refuses every pull with a status it retries by itself,
        // without a word. Each refusal takes a quarter of a minute here.
        var clock = new VirtualTimeProvider();
        var server = new RefusingPubSub(refusal) { OnRefused = () => clock.Advance(TimeSpan.FromSeconds(15)) };
        var logger = new CollectingLogger();
        GooglePubSubWorkerSubscriber? created = null;
        using var subscriber = created = new GooglePubSubWorkerSubscriber(
            Options.Create(PubSubOptions()),
            Mock.Of<IAsyncResponseIngress>(),
            logger.For<GooglePubSubWorkerSubscriber>(),
            async (subscription, options, cancellationToken) =>
            {
                var builder = created!.CreateBuilder(subscription, options);
                builder.CallInvoker = server;
                builder.Settings.Scheduler = new FastScheduler();
                return new GooglePubSubSubscriberClientAdapter(await builder.BuildAsync(cancellationToken));
            })
        {
            Clock = clock
        };

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => server.Refused >= 12, () => $"{server.Refused} pull(s)");
        await logger.WaitForAsync("no streaming pull has worked", occurrences: 2);

        server.Restore();
        await logger.WaitForAsync("streaming pull works again");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        var lines = logger.Levels.Where(entry => entry.Message.Contains("no streaming pull has worked", StringComparison.Ordinal)).ToArray();
        Assert.Equal([LogLevel.Warning, LogLevel.Error], lines.Select(line => line.Level));
        Assert.All(lines, line => Assert.Contains("projects/project-a/subscriptions/workers (Worker)", line.Message, StringComparison.Ordinal));
        Assert.Single(logger.Messages, message => message.Contains("streaming pull works again", StringComparison.Ordinal));
    }

    [Fact]
    public void PubSub_AnInterruptionOfLessThanAMinute_IsNoNews()
    {
        var clock = new VirtualTimeProvider();
        var logger = new CollectingLogger();
        var pulls = new PullWatch(logger, "projects/p/subscriptions/s", "Worker", clock);

        pulls.Open().Answered(keepAlive: true);
        for (var i = 0; i < 59; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            pulls.Open().Ended(new RpcException(new Status(StatusCode.Unavailable, "refused")));
        }

        pulls.Open().Answered(keepAlive: false);
        Assert.Empty(logger.Messages);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PubSub_AnOpenPullWithoutAnAnswer_WorksOnlyWhereNobodyAnswersKeepAlives(bool answersKeepAlives)
    {
        // The client library asks every half minute whether the service is still there, and opens the pull
        // again after three quarters of a minute without a word. The emulator need not answer.
        var clock = new VirtualTimeProvider();
        var logger = new CollectingLogger();
        var pulls = new PullWatch(logger, "projects/p/subscriptions/s", "Worker", clock);
        if (answersKeepAlives)
            pulls.Open().Answered(keepAlive: true);

        for (var i = 0; i < 4; i++)
        {
            var pull = pulls.Open();
            pull.Sent();
            clock.Advance(TimeSpan.FromSeconds(30));
            pull.Sent();
            clock.Advance(TimeSpan.FromSeconds(15));
            pull.Ended(error: null);
            pull.Ended(error: null); // the call is disposed of as well
        }

        // Three minutes of it: a warning after the first, and then an error.
        Assert.Equal(answersKeepAlives ? 2 : 0, logger.Messages.Count(message => message.Contains("no streaming pull has worked", StringComparison.Ordinal)));
        pulls.Open().Answered(keepAlive: true);
        Assert.Equal(answersKeepAlives ? 1 : 0, logger.Messages.Count(message => message.Contains("works again", StringComparison.Ordinal)));
    }

    // ---------------------------------------------------------------- Service Bus: messages given up, and foreign ids

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ServiceBus_AMessageWhoseBodyCannotBeRead_IsNotGivenUpSilently(bool buryingFails)
    {
        // What a JMS client sends: an AMQP Value body, and any id its author likes.
        var unreadable = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "id\r\nforged line");
        unreadable.GetRawAmqpMessage().Body = Azure.Core.Amqp.AmqpMessageBody.FromValue("the payload");
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([unreadable, ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "readable")]);
        receiver
            .Setup(r => r.DeadLetterMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(buryingFails ? Task.FromException(new UnauthorizedAccessException("no right to do that")) : Task.CompletedTask);
        var logger = new CollectingLogger();

        var received = await new AzureServiceBusReceiverAdapter(receiver.Object, "responses") { Logger = logger }.ReceiveMessagesAsync(2, TimeSpan.FromSeconds(1));

        Assert.Equal("readable", Assert.Single(received).MessageId);
        var line = Assert.Single(logger.Messages);
        Assert.Contains("responses", line, StringComparison.Ordinal);
        Assert.Contains("id\\u000d\\u000aforged line", line, StringComparison.Ordinal);
        Assert.Contains(nameof(NotSupportedException), line, StringComparison.Ordinal);
        Assert.Contains(buryingFails ? "could not be moved to the dead-letter queue" : "was moved to the dead-letter queue", line, StringComparison.Ordinal);
        Assert.DoesNotContain("the payload", line, StringComparison.Ordinal);
        Assert.Equal(buryingFails, logger.Entries.Single().Exception is UnauthorizedAccessException);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ServiceBus_TheSendersMessageId_CannotForgeALogLine(bool earlyAck)
    {
        // Whoever may send to the queue chooses the id, and a raw AMQP client may leave it out.
        const string id = "id\r\n2026-12-24 00:00:00 forged line";
        var logger = new CollectingLogger();
        var failure = new InvalidOperationException("refused");
        var options = new AzureServiceBusSubscriberOptions { MaxDeliveryAttempts = 2, OnBackgroundFailure = _ => throw failure };
        if (earlyAck)
            options.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(1));
        foreach (var outcome in new Func<Task>[]
        {
            () => Task.CompletedTask,
            () => Task.FromException(failure),
            () => Task.FromException(new DurableFlowInterruptedException("the host is stopping"))
        })
        {
            foreach (var messageId in new[] { id, null })
            {
                var dispatcher = AzureServiceBusMessageDispatcher.Create((_, _) => outcome(), new AzureServiceBusAsyncResponseOptions(), options, logger, "workers", AzureServiceBusSubscriberRole.Worker);
                for (var attempt = 1; attempt <= 2; attempt++)
                {
                    // Nothing can be settled either, so every line about a settlement is written as well.
                    await dispatcher.HandleAsync(
                        new AzureServiceBusTransportDelivery(
                            "workers", "{}", messageId!, null, 1, attempt, new Dictionary<string, object?>(),
                            () => throw failure, () => throw failure, (_, _) => throw failure, _ => throw failure),
                        CancellationToken.None);
                }

                await dispatcher.DisposeAsync();
            }
        }

        Assert.Contains(logger.Messages, message => message.Contains("id\\u000d\\u000a", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.AsSpan().IndexOfAny('\r', '\n') >= 0);
    }

    // ---------------------------------------------------------------- helpers

    private static WorkerJobEnvelope Job(string correlationId)
        => new()
        {
            CorrelationId = correlationId,
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "Service", MethodName = "Method", Params = [] }
        };

    private static GooglePubSubAsyncResponseOptions PubSubOptions()
        => new()
        {
            ProjectId = "project-a",
            WorkerTopicId = "jobs",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromSeconds(1),
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };

    private static GooglePubSubWorkerTransport PublishingTo(PubSubService service, TimeProvider clock, int places = 100)
        => new(Options.Create(PubSubOptions()), _ => Task.FromResult(service.Client())) { Clock = clock, MaxPublishesInFlight = places };

    /// <summary>An early-ACK dispatcher with one worker, and a way to hand it a message.</summary>
    private static (IAsyncDisposable Dispatcher, Func<string, Task> Enqueue) EarlyAck(
        string transport,
        int capacity,
        Func<Task> handler,
        Func<string, ValueTask>? report,
        ILogger logger)
    {
        var drain = TimeSpan.FromSeconds(1);
        switch (transport)
        {
            case "RabbitMQ":
            {
                var options = new RabbitMqSubscriberOptions().UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.BasicProperties.MessageId!);
                var dispatcher = RabbitMqMessageDispatcher.Create((_, _) => handler(), new RabbitMqAsyncResponseOptions(), options, logger, "workers", RabbitMqSubscriberRole.Worker);
                var channel = Mock.Of<IRabbitMqChannel>(channel => channel.IsOpen);
                var tag = 0UL;
                return (dispatcher, id => dispatcher.HandleAsync(
                    new RabbitMqDelivery("consumer", ++tag, false, "", "workers", new RabbitMQ.Client.BasicProperties { MessageId = id }, default, CancellationToken.None),
                    channel,
                    CancellationToken.None));
            }

            case "SQS":
            {
                var options = new SqsSubscriberOptions().UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.MessageId);
                var dispatcher = SqsMessageDispatcher.Create((_, _) => handler(), new SqsAsyncResponseOptions(), options, logger, "workers", SqsSubscriberRole.Worker);
                return (dispatcher, id => dispatcher.HandleAsync(
                    new SqsTransportDelivery("workers", "{}", id, "receipt", 1, new Dictionary<string, string>(), () => ValueTask.CompletedTask, (_, _) => ValueTask.CompletedTask),
                    CancellationToken.None));
            }

            case "Azure Service Bus":
            {
                var options = new AzureServiceBusSubscriberOptions().UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.MessageId);
                var dispatcher = AzureServiceBusMessageDispatcher.Create((_, _) => handler(), new AzureServiceBusAsyncResponseOptions(), options, logger, "workers", AzureServiceBusSubscriberRole.Worker);
                return (dispatcher, id => dispatcher.HandleAsync(
                    new AzureServiceBusTransportDelivery(
                        "workers", "{}", id, null, 1, 1, new Dictionary<string, object?>(),
                        () => ValueTask.CompletedTask, () => ValueTask.CompletedTask, (_, _) => ValueTask.CompletedTask, _ => ValueTask.CompletedTask),
                    CancellationToken.None));
            }

            case "NATS":
            {
                var transportOptions = new NatsAsyncResponseTransportOptions();
                var options = transportOptions.WorkerSubscriber.UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.CorrelationId!);
                var dispatcher = new NatsMessageDispatcher(
                    (_, _) => handler(), new FakeNatsJetStreamTransport(), transportOptions, options, new NatsTransportSubjectSchema(transportOptions), logger, NatsSubscriberRole.Worker, "workers");
                return (dispatcher, id => dispatcher.HandleAsync(
                    new RecordingDelivery().Create("{}", 1, headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = id }),
                    CancellationToken.None));
            }

            case "Kafka":
            {
                var options = new KafkaSubscriberOptions().UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.CorrelationId!);
                var dispatcher = KafkaMessageDispatcher.Create(
                    (_, _) => handler(), new FakeKafkaConsumerClient(), new FakeKafkaProducerClient(), KafkaTestData.NewOptions(), options, logger, "workers", "workers", KafkaSubscriberRole.Worker);
                var offset = 0L;
                return (dispatcher, id => dispatcher.HandleAsync(KafkaTestData.Delivery("workers", offset++, correlationId: id), CancellationToken.None));
            }

            default:
            {
                var options = new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, capacity, drain);
                if (report is not null)
                    options.OnBackgroundFailure = context => report(context.MessageId);
                var dispatcher = GooglePubSubMessageDispatcher.Create((_, _) => handler(), new GooglePubSubAsyncResponseOptions(), options, logger, "workers", GooglePubSubSubscriberRole.Worker);
                return (dispatcher, id => dispatcher.HandleAsync(new PubsubMessage { MessageId = id }, CancellationToken.None));
            }
        }
    }

    /// <summary>
    /// SQS as far as a queue look-up needs it, over plain HTTP. The first connection is never answered; every
    /// other one is.
    /// </summary>
    private sealed class SqsServiceWithADeadConnection : IAsyncDisposable
    {
        public const string QueueUrl = "http://localhost/000000000000/workers";

        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentQueue<TcpClient> _clients = new();
        private readonly Task _serving;
        private int _connections;

        public SqsServiceWithADeadConnection()
        {
            _listener.Start();
            Url = $"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
            _serving = ServeAsync();
        }

        public string Url { get; }

        public int Connections => Volatile.Read(ref _connections);

        private async Task ServeAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync();
                    _clients.Enqueue(client);
                    if (Interlocked.Increment(ref _connections) > 1)
                        _ = AnswerAsync(client.GetStream());
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                // The test is over.
            }
        }

        private static async Task AnswerAsync(NetworkStream stream)
        {
            var body = $$"""{"QueueUrl":"{{QueueUrl}}"}""";
            using var request = new StreamReader(stream, leaveOpen: true);
            while (await request.ReadLineAsync() is { Length: > 0 })
            {
            }

            await stream.WriteAsync(System.Text.Encoding.ASCII.GetBytes(
                $"HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: {body.Length}\r\nConnection: close\r\n\r\n{body}"));
        }

        public async ValueTask DisposeAsync()
        {
            _listener.Stop();
            await _serving;
            foreach (var client in _clients)
                client.Dispose();
        }
    }

    /// <summary>The Pub/Sub service below the client library's publisher, which keeps its own batches and its own queue.</summary>
    private sealed class PubSubService : PublisherServiceApiClient
    {
        private readonly TaskCompletionSource _answers = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Takes the calls and does not answer them until <see cref="Answer"/>.</summary>
        public bool Silent { get; init; }

        public StatusCode? Refuse { get; init; }

        public ConcurrentQueue<string> Calls { get; } = new();

        /// <summary>The correlation ids of the jobs it has answered.</summary>
        public ConcurrentQueue<string> Accepted { get; } = new();

        public void Answer() => _answers.TrySetResult();

        /// <summary>The library's own client with one connection, as it makes on one core.</summary>
        public IGooglePubSubPublisherClient Client()
            => new GooglePubSubPublisherClientAdapter(new PublisherClientImpl(
                TopicName.FromProjectTopic("project-a", "jobs"),
                [this],
                new PublisherClient.Settings(),
                () => Task.CompletedTask));

        public override async Task<PublishResponse> PublishAsync(TopicName topic, IEnumerable<PubsubMessage> messages, CallSettings? callSettings = null)
        {
            var ids = messages.Select(message => message.Attributes["correlationId"]).ToArray();
            foreach (var id in ids)
                Calls.Enqueue(id);
            if (Refuse is { } status)
                throw new RpcException(new Status(status, "refused"));
            if (Silent)
                await _answers.Task;

            var response = new PublishResponse();
            foreach (var id in ids)
            {
                Accepted.Enqueue(id);
                response.MessageIds.Add(id);
            }

            return response;
        }
    }

    /// <summary>The client library's own pauses, a hundred times shorter.</summary>
    private sealed class FastScheduler : IScheduler
    {
        public Task Delay(TimeSpan delay, CancellationToken cancellationToken) => Task.Delay(delay / 100, cancellationToken);
    }

    /// <summary>The Pub/Sub service at the gRPC call level. It refuses every pull until <see cref="Restore"/>.</summary>
    private sealed class RefusingPubSub(StatusCode refusal) : CallInvoker
    {
        private int _refused;
        private volatile bool _restored;

        public Action OnRefused { get; init; } = () => { };

        public int Refused => Volatile.Read(ref _refused);

        public void Restore() => _restored = true;

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options)
        {
            var works = _restored;
            if (!works)
            {
                OnRefused();
                Interlocked.Increment(ref _refused);
            }

            var call = new AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse>(
                new Requests(works ? null : refusal),
                new Responses(options.CancellationToken),
                Task.FromResult(new Metadata()),
                () => Status.DefaultSuccess,
                () => new Metadata(),
                () => { });
            return (AsyncDuplexStreamingCall<TRequest, TResponse>)(object)call;
        }

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
            => new(Task.FromResult((TResponse)(object)new Google.Protobuf.WellKnownTypes.Empty()), Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => new Metadata(), () => { });

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) => throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) => throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) => throw new NotSupportedException();

        private sealed class Requests(StatusCode? refusal) : IClientStreamWriter<StreamingPullRequest>
        {
            public WriteOptions? WriteOptions { get; set; }

            public Task WriteAsync(StreamingPullRequest message)
                => refusal is { } status ? Task.FromException(new RpcException(new Status(status, "refused"))) : Task.CompletedTask;

            public Task WriteAsync(StreamingPullRequest message, CancellationToken cancellationToken) => WriteAsync(message);

            public Task CompleteAsync() => Task.CompletedTask;
        }

        /// <summary>One empty response, which is how the service says that the pull is alive, and then silence.</summary>
        private sealed class Responses(CancellationToken call) : IAsyncStreamReader<StreamingPullResponse>
        {
            private int _reads;

            public StreamingPullResponse Current { get; } = new();

            public async Task<bool> MoveNext(CancellationToken cancellationToken)
            {
                await Task.Yield();
                if (Interlocked.Increment(ref _reads) == 1)
                    return true;

                await Task.Delay(Timeout.InfiniteTimeSpan, call).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                throw new RpcException(new Status(StatusCode.Cancelled, "the call was cancelled"));
            }
        }
    }
}
