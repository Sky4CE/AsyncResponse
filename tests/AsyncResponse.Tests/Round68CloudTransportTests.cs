using Amazon.SQS;
using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Net;
using System.Net.Sockets;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 regressions for Google Pub/Sub, Azure Service Bus and SQS. The fakes end, fail and stall
/// the way the referenced SDK versions do: the Pub/Sub client reports its own end only after its
/// last handler has returned, a Service Bus receiver whose close was given up closes again when it
/// is disposed, and the AWS SDK hands a refused connection over as the raw network exception.
/// </summary>
public sealed class Round68CloudTransportTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- Google Pub/Sub

    [Fact]
    public async Task PubSub_AClientTheSdkGaveUpOn_IsReplacedWhileItsHandlerStillRuns_AndItsErrorIsLogged()
    {
        // Red-on-old: only the client's run task was awaited, and the SDK completes that after the
        // last handler has returned, so no second client was built while "parked" ran.
        var clock = new VirtualTimeProvider();
        Round65BrokersTests.SdkLikeSubscriberClient[] clients = [new(), new(), new()];
        var built = 0;
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("next")).Returns(Task.CompletedTask);
        ingress.Setup(i => i.HandleWorkerMessageAsync("parked")).Returns(async () =>
        {
            parked.TrySetResult();
            await release.Task;
        });
        var logger = new CollectingLogger();
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            logger.For<GooglePubSubWorkerSubscriber>(),
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(clients[Interlocked.Increment(ref built) - 1]))
        {
            Clock = clock
        };

        await subscriber.StartAsync(CancellationToken.None);
        var firstHandler = await clients[0].WaitForHandlerAsync();
        var parkedReply = firstHandler(PubSubMessage("parked"), CancellationToken.None);
        await parked.Task.WaitAsync(HangGuard);

        var denied = new InvalidOperationException("PERMISSION_DENIED");
        clients[0].Fault(denied);
        await AdvanceUntil(clock, () => Volatile.Read(ref built) == 2);

        // Replaced after about one ShutdownTimeout, with the old client's handler still running.
        Assert.False(parkedReply.IsCompleted);
        Assert.InRange(
            clock.GetUtcNow() - VirtualTimeProvider.DefaultStartTime,
            TimeSpan.Zero,
            options.ShutdownTimeout + TimeSpan.FromSeconds(1));
        Assert.Contains(logger.Entries, entry =>
            entry.Exception is { } reason && reason.Message.Contains("ended while 1 handler(s) are still running", StringComparison.Ordinal));
        var secondHandler = await clients[1].WaitForHandlerAsync();
        Assert.Equal(SubscriberClient.Reply.Ack, await secondHandler(PubSubMessage("next"), CancellationToken.None).WaitAsync(HangGuard));

        // The SDK says why the first client ended only once its last handler has returned.
        Assert.DoesNotContain(logger.Entries, entry => ReferenceEquals(entry.Exception, denied));
        release.TrySetResult();
        await Until(() => logger.Entries.Any(entry => ReferenceEquals(entry.Exception, denied)));

        // With no handler running that reason is there at once, and the retry reports it as it is.
        var gone = new InvalidOperationException("NOT_FOUND");
        clients[1].Fault(gone);
        await Until(() => Volatile.Read(ref built) == 3);
        Assert.Contains(logger.Entries, entry =>
            ReferenceEquals(entry.Exception, gone) && entry.Message.Contains("retrying in", StringComparison.Ordinal));

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(true, 10, "00:00:10")]  // 30 s less its own client stop (5 s) and the worker's client stop and drain (5 s + 10 s)
    [InlineData(true, 20, "00:00:00")]  // the default timeouts leave the response handlers nothing
    [InlineData(false, 20, "00:00:20")] // the worker stops second: what the response subscriber spent is measured, not reserved
    public async Task PubSub_TheResponseSubscriberStoppingFirst_LeavesAnEarlyAckWorkerItsStopPath(
        bool responseStops,
        int earlyAckDrainSeconds,
        string expectedWait)
    {
        // Red-on-old (the response rows): it waited its whole 20 s for the running handler, and the
        // worker behind it was cut off with jobs still queued that Pub/Sub had already forgotten.
        var clock = new VirtualTimeProvider();
        var client = new Round65BrokersTests.SdkLikeSubscriberClient();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task ParkAsync()
        {
            parked.TrySetResult();
            await never.Task;
        }

        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(() => ParkAsync());
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns(() => ParkAsync());
        var logger = new CollectingLogger();
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ResponseSubscriptionId = "responses"
        };
        (responseStops ? options.WorkerSubscriber : options.ResponseSubscriber)
            .UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(earlyAckDrainSeconds));
        GooglePubSubSubscriberService subscriber = responseStops
            ? new GooglePubSubResponseIngressSubscriber(
                Options.Create(options),
                ingress.Object,
                logger.For<GooglePubSubResponseIngressSubscriber>(),
                (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client))
            : new GooglePubSubWorkerSubscriber(
                Options.Create(options),
                ingress.Object,
                logger.For<GooglePubSubWorkerSubscriber>(),
                (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));
        subscriber.Clock = clock;

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await client.WaitForHandlerAsync();
        _ = handler(PubSubMessage("{}"), CancellationToken.None);
        await parked.Task.WaitAsync(HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await AdvanceUntil(clock, () => stopping.IsCompleted);
        await stopping;

        Assert.Contains(logger.Messages, message =>
            message.Contains($"waiting up to {expectedWait} for 1 running handler(s)", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- Azure Service Bus

    [Fact]
    public async Task ServiceBus_DisposeAfterAGivenUpClose_IsStartedButNotAwaited()
    {
        // Red-on-old: the SDK's dispose is one more close, with no token, and it waited for the same
        // unanswered link drain again for the SDK's whole operation timeout.
        var inner = UnansweringReceiver();
        var adapter = new AzureServiceBusReceiverAdapter(inner.Object);
        using var budget = new CancellationTokenSource();

        var closing = adapter.CloseAsync(budget.Token);
        await budget.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => closing);

        Assert.True(adapter.DisposeAsync().IsCompletedSuccessfully, "the dispose waited for a close that had already been given up");
        inner.Verify(receiver => receiver.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task ServiceBus_ANamespaceThatNeverAnswersTheReceiverClose_HoldsNeitherTheRetryNorTheStop()
    {
        // Red-on-old: `await using` disposed the receiver — with no bound at all — after the failed
        // receive, and again after the bounded close at stop, so neither ever got past it here.
        var clock = new VirtualTimeProvider();
        var client = new UnansweringServiceBusClient();
        var options = new AzureServiceBusAsyncResponseOptions
        {
            WorkerQueue = "workers",
            ResponseQueue = "responses",
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };
        var subscriber = new AzureServiceBusWorkerSubscriber(
            Options.Create(options),
            client,
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<AzureServiceBusWorkerSubscriber>.Instance)
        {
            Clock = clock,
            LastReceiveLimit = TimeSpan.Zero
        };

        // The first receive fails; its receiver is closed, for at most ShutdownTimeout, and replaced.
        await subscriber.StartAsync(CancellationToken.None);
        await AdvanceUntil(clock, () => client.Receivers == 2);
        Assert.InRange(clock.GetUtcNow() - VirtualTimeProvider.DefaultStartTime, TimeSpan.Zero, options.ShutdownTimeout);

        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await AdvanceUntil(clock, () => stopping.IsCompleted);
        await stopping;
        Assert.InRange(clock.GetUtcNow() - stopBegan, TimeSpan.Zero, options.ShutdownTimeout);
    }

    [Fact]
    public async Task ServiceBus_AFailureWhoseMessageThrows_IsStillDeadLetteredAtTheCap()
    {
        // Red-on-old: reading the message threw before the dead-letter call was made, so the job was
        // left to run again until the entity's own MaxDeliveryCount.
        var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = "workers", ResponseQueue = "responses" };
        var descriptions = new List<string?>();
        await using var dispatcher = AzureServiceBusMessageDispatcher.Create(
            (_, _) => throw new UnreadableException(),
            options,
            options.WorkerSubscriber,
            NullLogger.Instance,
            "workers",
            AzureServiceBusSubscriberRole.Worker);

        await dispatcher.HandleAsync(
            new AzureServiceBusTransportDelivery(
                "workers",
                "{}",
                "m1",
                CorrelationId: null,
                SequenceNumber: 1,
                DeliveryCount: options.WorkerSubscriber.MaxDeliveryAttempts,
                new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase),
                () => ValueTask.CompletedTask,
                () => ValueTask.CompletedTask,
                (_, description) =>
                {
                    descriptions.Add(description);
                    return ValueTask.CompletedTask;
                },
                _ => ValueTask.CompletedTask),
            CancellationToken.None);

        Assert.Equal(nameof(UnreadableException), Assert.Single(descriptions));
    }

    [Theory]
    [InlineData("complete", 3)]    // the job is done: it must not run again
    [InlineData("dead-letter", 3)] // the job is given up: neither must it run again
    [InlineData("abandon", 0)]     // the job is to run again, which a lapsed lock brings about as well
    public async Task ServiceBus_ASettlementStillOnItsWay_KeepsTheLock_UnlessItIsAnAbandon(string settlement, int expectedRenewals)
    {
        // Red-on-old (complete, dead-letter): renewing stopped when the settlement was sent. The SDK
        // waits 60 s on each try of a hanging one, as long as the default LockDuration, so its next
        // try found the lock lost and the job ran again.
        var clock = new VirtualTimeProvider();
        var settling = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var settled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewals = 0;
        ValueTask Settle(string kind)
        {
            settling.TrySetResult(kind);
            return new ValueTask(settled.Task);
        }

        var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = "workers", ResponseQueue = "responses" };
        options.WorkerSubscriber.LockRenewalInterval = RenewalInterval;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero; // the abandon goes out within the batch, as the other two do
        var client = new OneMessageServiceBusClient(new AzureServiceBusTransportDelivery(
            "workers",
            "{}",
            "m1",
            CorrelationId: null,
            SequenceNumber: 1,
            DeliveryCount: settlement == "dead-letter" ? options.WorkerSubscriber.MaxDeliveryAttempts : 1,
            new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase),
            () => Settle("complete"),
            () => Settle("abandon"),
            (_, _) => Settle("dead-letter"),
            // The second renewal fails for its own reason, which must not end the renewing.
            _ => Interlocked.Increment(ref renewals) == 2
                ? throw new ServiceBusException("the service did not respond", ServiceBusFailureReason.ServiceTimeout)
                : ValueTask.CompletedTask));
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(settlement == "complete" ? Task.CompletedTask : Task.FromException(new InvalidOperationException("handler failed")));
        var logger = new CollectingLogger();
        var subscriber = new AzureServiceBusWorkerSubscriber(
            Options.Create(options),
            client,
            ingress.Object,
            logger.For<AzureServiceBusWorkerSubscriber>())
        {
            Clock = clock,
            LastReceiveLimit = TimeSpan.Zero
        };

        await subscriber.StartAsync(CancellationToken.None);
        Assert.Equal(settlement, await settling.Task.WaitAsync(HangGuard));
        for (var beat = 0; beat < 3; beat++)
        {
            clock.Advance(RenewalInterval);

            // A beat arms the next one once it is done; a message that is being abandoned has no further one.
            await Until(() => (clock.NextTimerDueAt is not null) == (expectedRenewals > 0));
        }

        Assert.Equal(expectedRenewals, Volatile.Read(ref renewals));

        // The settlement has gone through: the batch is over, and its heartbeat with it.
        settled.TrySetResult();
        await Until(() => client.Receives >= 2);
        clock.Advance(3 * RenewalInterval);
        Assert.Equal(expectedRenewals, Volatile.Read(ref renewals));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to renew the lock", StringComparison.Ordinal));

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- SQS

    [Theory]
    [InlineData("connection refused")]
    [InlineData("connection reset")]
    [InlineData("socket failure")]
    [InlineData("KMS throttling")]
    public async Task Sqs_AConnectionFailureOrKmsThrottling_IsRetriedWithinPublishMaxAttempts(string failure)
    {
        // Red-on-old: only an AmazonSQSException with a known code counted as transient, so the raw
        // network exception the SDK hands over after its own tries failed the publish at once.
        var client = new FakeSqsClient
        {
            SendFailuresBeforeSuccess = 2,
            SendFailure = () => failure switch
            {
                "connection refused" => new HttpRequestException("Connection refused", new SocketException((int)SocketError.ConnectionRefused)),
                "connection reset" => new IOException("Connection reset by peer"),
                "socket failure" => new SocketException((int)SocketError.HostNotFound),
                "KMS throttling" => new Amazon.SQS.Model.KmsThrottledException("The request was denied due to request throttling."),
                _ => throw new ArgumentOutOfRangeException(nameof(failure), failure, "unknown failure")
            }
        };
        await using var transport = new SqsWorkerTransport(
            Options.Create(new SqsAsyncResponseOptions
            {
                PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1)
            }),
            client);

        await transport.PublishAsync(new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "Service", MethodName = "Method", Params = [] }
        });

        Assert.Equal(3, client.SendAttempts);
        Assert.Single(client.SentMessages);

        // A client-side timeout stays out: the SDK has then waited its request timeout out on every try.
        Assert.False(SqsWorkerTransport.IsTransient(new TimeoutException("A task was canceled.", new TaskCanceledException())));
    }

    [Fact]
    public void Sqs_TheDefaultPublishRetries_RideOutAnEndpointThatIsGoneForASecond()
    {
        // Red-on-old: 50 ms doubled once came to 0.15 s, on top of an SDK whose own tries are now
        // only milliseconds apart.
        var options = new SqsAsyncResponseOptions();

        var longest = TimeSpan.Zero;
        for (var retry = 0; retry < options.PublishMaxAttempts - 1; retry++)
        {
            longest += TimeSpan.FromMilliseconds(Math.Min(
                options.PublishRetryMaxDelay.TotalMilliseconds,
                options.PublishRetryBaseDelay.TotalMilliseconds * Math.Pow(2, retry)));
        }

        // Each delay is drawn from the upper half of its step; the caller waits 2 s at the very most.
        Assert.InRange(longest, TimeSpan.FromSeconds(1.5), TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task Sqs_ARenewalRacingTheHandlersOwnDelete_IsNotReportedAsAFailure()
    {
        // Red-on-old: the delete did not mark the message as settled, so the beat that found it
        // already deleted warned that it "may redeliver while still being processed".
        var clock = new VirtualTimeProvider();
        var client = new FakeSqsClient();
        var renewing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.Enqueue(SqsDelivery(
            () =>
            {
                deleted.TrySetResult();
                return ValueTask.CompletedTask;
            },
            async (_, _) =>
            {
                renewing.TrySetResult();
                await deleted.Task; // the handler's delete reaches SQS first ...
                throw ReceiptRefusal("message gone"); // ... so the renewal finds no message
            }));
        var logger = new CollectingLogger();
        var subscriber = RenewingSqsSubscriber(client, release.Task, logger, clock);

        await subscriber.StartAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + RenewalInterval, "no renewal is planned"); // and no further: the renewal has a limit of its own
        await renewing.Task.WaitAsync(HangGuard);
        release.TrySetResult();
        await deleted.Task.WaitAsync(HangGuard);

        // The batch joins its heartbeat before the next receive, so the outcome is logged by then.
        await Until(() => client.ReceiveAttempts >= 2);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Contains(logger.Messages, message => message.Contains("failed after its settlement had begun", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to renew visibility", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("refuses to extend", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // a renewal failing for its own reason must not end the renewing, nor warn
    public async Task Sqs_ADeleteStillOnItsWay_KeepsTheMessageInvisible(bool oneRenewalFails)
    {
        // The AWS SDK waits 100 s on each try of a hanging delete. A heartbeat that stops when the
        // delete is sent lets the visibility lapse meanwhile, and a peer runs the finished job again.
        var clock = new VirtualTimeProvider();
        var client = new FakeSqsClient();
        var deleting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewals = 0;
        client.Enqueue(SqsDelivery(
            () =>
            {
                deleting.TrySetResult();
                return new ValueTask(deleted.Task);
            },
            (_, _) => Interlocked.Increment(ref renewals) == 2 && oneRenewalFails
                ? throw new TimeoutException("A task was canceled.", new TaskCanceledException())
                : ValueTask.CompletedTask));
        var logger = new CollectingLogger();
        var subscriber = RenewingSqsSubscriber(client, Task.CompletedTask, logger, clock);

        await subscriber.StartAsync(CancellationToken.None);
        await deleting.Task.WaitAsync(HangGuard);
        for (var beat = 1; beat <= 3; beat++)
        {
            clock.Advance(RenewalInterval);
            await Until(() => clock.NextTimerDueAt is not null); // a beat arms the next one once it is done
            Assert.Equal(beat, Volatile.Read(ref renewals));
        }

        // The delete has gone through: the batch is over, and its heartbeat with it.
        deleted.TrySetResult();
        await Until(() => client.ReceiveAttempts >= 2);
        clock.Advance(3 * RenewalInterval);
        Assert.Equal(3, Volatile.Read(ref renewals));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to renew visibility", StringComparison.Ordinal));

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData("not in flight")]
    [InlineData("receipt invalid")]
    [InlineData("message gone")]
    public async Task Sqs_AReceiptThatIsNoLongerValid_IsReportedOnce_AndNotRenewedAgain(string refusal)
    {
        // Red-on-old: every beat repeated the failing call and its warning while the handler ran.
        var clock = new VirtualTimeProvider();
        var client = new FakeSqsClient();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewals = 0;
        client.Enqueue(SqsDelivery(
            () => ValueTask.CompletedTask,
            (_, _) =>
            {
                Interlocked.Increment(ref renewals);
                throw ReceiptRefusal(refusal);
            }));
        var logger = new CollectingLogger();
        var subscriber = RenewingSqsSubscriber(client, release.Task, logger, clock);

        await subscriber.StartAsync(CancellationToken.None);
        await Until(() => clock.NextTimerDueAt is not null);
        clock.Advance(RenewalInterval);
        await Until(() => logger.Messages.Any(message => message.Contains("SQS refuses to extend", StringComparison.Ordinal)));

        // The heartbeat of this message has ended: nothing is armed any more.
        await Until(() => clock.NextTimerDueAt is null);
        clock.Advance(5 * RenewalInterval);
        Assert.Equal(1, Volatile.Read(ref renewals));
        Assert.Single(logger.Messages, message => message.Contains("SQS refuses to extend the visibility of message m1", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to renew visibility", StringComparison.Ordinal));

        release.TrySetResult();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- helpers and client-faithful fakes

    private static readonly TimeSpan RenewalInterval = TimeSpan.FromSeconds(10);

    private static async Task Until(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
            await Task.Delay(10, guard.Token);
    }

    /// <summary>Walks the virtual clock from one armed timer to the next until the condition holds.</summary>
    private static Task AdvanceUntil(VirtualTimeProvider clock, Func<bool> condition)
        => Until(() =>
        {
            if (condition())
                return true;

            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);

            return condition();
        });

    private static PubsubMessage PubSubMessage(string body)
        => new() { MessageId = body, Data = ByteString.CopyFromUtf8(body) };

    /// <summary>A worker subscriber renewing the visibility of the message its handler runs until <paramref name="handled"/>.</summary>
    private static SqsWorkerSubscriber RenewingSqsSubscriber(FakeSqsClient client, Task handled, CollectingLogger logger, VirtualTimeProvider clock)
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(handled);
        var options = new SqsAsyncResponseOptions { WorkerQueue = "workers", ResponseQueue = "responses" };
        options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(30);
        options.WorkerSubscriber.VisibilityRenewalInterval = RenewalInterval;
        return new SqsWorkerSubscriber(Options.Create(options), client, ingress.Object, logger.For<SqsWorkerSubscriber>())
        {
            Clock = clock,
            LastReceiveLimit = TimeSpan.Zero
        };
    }

    private static SqsTransportDelivery SqsDelivery(Func<ValueTask> delete, Func<TimeSpan, CancellationToken, ValueTask> changeVisibility)
        => new(
            FakeSqsClient.UrlFor("workers"),
            "{}",
            "m1",
            "m1-receipt",
            1,
            new Dictionary<string, string>(StringComparer.Ordinal),
            delete,
            changeVisibility);

    /// <summary>What SQS answers a visibility change with once the receipt is of no use any more.</summary>
    private static Exception ReceiptRefusal(string kind)
        => kind switch
        {
            "not in flight" => new Amazon.SQS.Model.MessageNotInflightException("The message referred to isn't in flight."),
            "receipt invalid" => new Amazon.SQS.Model.ReceiptHandleIsInvalidException("The specified receipt handle isn't valid."),
            "message gone" => new AmazonSQSException(
                "Value for parameter ReceiptHandle is invalid. Reason: Message does not exist or is not available for visibility timeout change.",
                Amazon.Runtime.ErrorType.Sender,
                "InvalidParameterValue",
                "request-id",
                HttpStatusCode.BadRequest),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "unknown refusal")
        };

    /// <summary>
    /// An open receiver whose namespace answers no link drain (Azure.Messaging.ServiceBus 7.21): a
    /// close waits for the answer until its token fires, and a dispose is a close with no token.
    /// </summary>
    private static Mock<ServiceBusReceiver> UnansweringReceiver()
    {
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(r => r.CloseAsync(It.IsAny<CancellationToken>()))
            .Returns<CancellationToken>(token => Task.Delay(Timeout.InfiniteTimeSpan, token));
        receiver
            .Setup(r => r.DisposeAsync())
            .Returns(() => new ValueTask(new TaskCompletionSource().Task));
        return receiver;
    }

    /// <summary>Fails the first receive, then waits for messages; closes nothing in time, through the package's own adapter.</summary>
    private sealed class UnansweringServiceBusClient : IAzureServiceBusClient
    {
        private int _receivers;

        public int Receivers => Volatile.Read(ref _receivers);

        public IAzureServiceBusSender CreateSender(string queue) => throw new NotSupportedException();

        public IAzureServiceBusReceiver CreateReceiver(string queue, AzureServiceBusSubscriberOptions subscriberOptions)
        {
            var failReceive = Interlocked.Increment(ref _receivers) == 1;
            var receiver = UnansweringReceiver();
            receiver
                .Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
                .Returns<int, TimeSpan?, CancellationToken>(async (_, _, token) =>
                {
                    if (failReceive)
                        throw new ServiceBusException("the link was lost", ServiceBusFailureReason.ServiceCommunicationProblem);

                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    return [];
                });
            return new AzureServiceBusReceiverAdapter(receiver.Object, queue);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>Hands one delivery to the first receive; every later one waits until the stop.</summary>
    private sealed class OneMessageServiceBusClient(AzureServiceBusTransportDelivery delivery) : IAzureServiceBusClient, IAzureServiceBusReceiver
    {
        private int _receives;

        public int Receives => Volatile.Read(ref _receives);

        public IAzureServiceBusSender CreateSender(string queue) => throw new NotSupportedException();

        public IAzureServiceBusReceiver CreateReceiver(string queue, AzureServiceBusSubscriberOptions subscriberOptions) => this;

        public async Task<IReadOnlyList<AzureServiceBusTransportDelivery>> ReceiveMessagesAsync(
            int maxMessages,
            TimeSpan maxWaitTime,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _receives) > 1)
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);

            return [delivery];
        }

        public Task CloseAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class UnreadableException : Exception
    {
        public override string Message => throw new InvalidOperationException("the message getter failed");
    }
}
