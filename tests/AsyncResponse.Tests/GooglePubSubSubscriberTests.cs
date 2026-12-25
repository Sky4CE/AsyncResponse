using AsyncResponse.Testing;
using AsyncResponse.Transports.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Api.Gax.ResourceNames;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Diagnostics;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public class GooglePubSubSubscriberTests
{
    // The bound on a wait for something that must happen, never a timing under test: a hosted
    // subscriber's first delivery waits for a thread-pool thread on net10 (see KafkaSubscriberTests).
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task WorkerSubscriberService_DefaultAckMode_WaitsForHandlerBeforeAck()
    {
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async () =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
            });
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        var replyTask = handler(new PubsubMessage
        {
            MessageId = "message-await",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(replyTask.IsCompleted);

        releaseHandler.TrySetResult();
        Assert.Equal(SubscriberClient.Reply.Ack, await replyTask.WaitAsync(TimeSpan.FromSeconds(2)));
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriberService_AThrowingLoggerAtTheLifecycleLogs_StillPullsTheSubscription()
    {
        var client = new FakeSubscriberClient();
        var factoryCalls = 0;
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions { ProjectId = "project-a", WorkerSubscriptionId = "workers" }),
            new Mock<IAsyncResponseIngress>().Object,
            new RecordingThrowingLogger<GooglePubSubWorkerSubscriber> { ThrowOnMessageContaining = "Pub/Sub" },
            (_, _, _) =>
            {
                Interlocked.Increment(ref factoryCalls);
                return Task.FromResult<IGooglePubSubSubscriberClient>(client);
            });

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        Assert.NotNull(handler);
        await subscriber.StopAsync(CancellationToken.None);

        // Built once and pulled: a throwing "started" log used to fault the attempt and rebuild forever.
        Assert.Equal(1, Volatile.Read(ref factoryCalls));
    }

    [Fact]
    public async Task WorkerSubscriberService_AcksHandledMessagesAndStopsSubscriber()
    {
        var client = new FakeSubscriberClient();
        var subscriptionNames = new List<SubscriptionName>();
        var ingress = new Mock<IAsyncResponseIngress>();
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (subscriptionName, _, _) =>
            {
                subscriptionNames.Add(subscriptionName);
                return Task.FromResult<IGooglePubSubSubscriberClient>(client);
            });

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        var message = new PubsubMessage
        {
            MessageId = "message-1",
            Data = ByteString.CopyFromUtf8("""{"Call":{"MethodName":"DoWork"}}""")
        };

        var reply = await handler(message, CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        ingress.Verify(i => i.HandleWorkerMessageAsync(message.Data.ToStringUtf8()), Times.Once);
        Assert.Equal("projects/project-a/subscriptions/workers", Assert.Single(subscriptionNames).ToString());
        Assert.Equal(1, client.StartCalls);
        Assert.Equal(1, client.StopCalls);
        Assert.Equal(options.ShutdownTimeout, client.LastShutdownOptions?.Timeout);
    }

    [Fact]
    public async Task WorkerSubscriberService_StopsAFaultedClient_BeforeTheRetryBuildsAReplacement()
    {
        // Regression (r24): a NON-cancellation streaming-pull failure escaped past the
        // cancellation-only catch (where StopAsync lived), so the retry loop built a replacement
        // client while the failed one — with its gRPC channels, pull connection and ack-extension
        // timers — was never released: one leaked client per rebuild, and the seam has no other
        // disposal member. The failure path now stops the client best-effort before rethrowing.
        var stops = 0;
        var clientsBuilt = 0;
        var secondBuild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
            }),
            new Mock<IAsyncResponseIngress>().Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) =>
            {
                if (Interlocked.Increment(ref clientsBuilt) >= 2)
                {
                    secondBuild.TrySetResult();
                    return Task.FromResult<IGooglePubSubSubscriberClient>(new FakeSubscriberClient());
                }

                return Task.FromResult<IGooglePubSubSubscriberClient>(
                    new CountingFaultingClient(() => Interlocked.Increment(ref stops)));
            });

        await subscriber.StartAsync(CancellationToken.None);
        await secondBuild.Task.WaitAsync(HangGuard);

        // The faulted first client was stopped before its replacement went live.
        Assert.True(Volatile.Read(ref stops) >= 1, "the faulted subscriber client was never stopped");
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriberService_WhenHandlerFails_NacksMessage()
    {
        var client = new FakeSubscriberClient();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .ThrowsAsync(new InvalidOperationException("cannot handle"));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                WorkerSubscriber = { RedeliveryDelay = TimeSpan.Zero }
            }),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);

        var reply = await handler(new PubsubMessage
        {
            MessageId = "message-2",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Nack, reply);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_AcksBeforeHandlerCompletes()
    {
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async () =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
                handlerCompleted.TrySetResult();
            });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);

        var reply = await handler(new PubsubMessage
        {
            MessageId = "message-early-ack",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(handlerCompleted.Task.IsCompleted);

        releaseHandler.TrySetResult();
        await handlerCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_BackgroundFailureKeepsAck()
    {
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failureReported = new TaskCompletionSource<GooglePubSubBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(() =>
            {
                handlerStarted.TrySetResult();
                return Task.FromException(new InvalidOperationException("background-failure"));
            });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers"
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        options.WorkerSubscriber.OnBackgroundFailure = context =>
        {
            failureReported.TrySetResult(context);
            return ValueTask.CompletedTask;
        };
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);

        var reply = await handler(new PubsubMessage
        {
            MessageId = "message-background-failure",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var failure = await failureReported.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("workers", failure.SubscriptionId);
        Assert.Equal("Worker", failure.SubscriberRole);
        Assert.Equal("message-background-failure", failure.MessageId);
        Assert.IsType<InvalidOperationException>(failure.Exception);
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task ResponseSubscriberService_ForwardsExtractedCorrelation()
    {
        var client = new FakeSubscriberClient();
        var ingress = new Mock<IAsyncResponseIngress>();
        var subscriber = new GooglePubSubResponseIngressSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                ResponseSubscriptionId = "responses"
            }),
            ingress.Object,
            NullLogger<GooglePubSubResponseIngressSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));
        var message = new PubsubMessage
        {
            MessageId = "message-3",
            Data = ByteString.CopyFromUtf8("""{"CorrelationId":"from-json","Status":2}""")
        };

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        var reply = await handler(message, CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        ingress.Verify(i => i.HandleResponseMessageAsync(message.Data.ToStringUtf8(), "from-json"), Times.Once);
    }

    [Fact]
    public async Task ResponseSubscriberService_AckAfterEnqueue_AcksBeforeIngressCompletes()
    {
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>()))
            .Returns(async () =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
            });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            ResponseSubscriptionId = "responses"
        };
        options.ResponseSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubResponseIngressSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubResponseIngressSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));
        var message = new PubsubMessage
        {
            MessageId = "message-response-early-ack",
            Data = ByteString.CopyFromUtf8("""{"CorrelationId":"from-json","Status":2}""")
        };

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);

        var reply = await handler(message, CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        ingress.Verify(i => i.HandleResponseMessageAsync(message.Data.ToStringUtf8(), "from-json"), Times.Once);

        releaseHandler.TrySetResult();
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_StopWaitsForQueuedWorkToDrain()
    {
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async () =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
            });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        var reply = await handler(new PubsubMessage
        {
            MessageId = "message-drain",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var stopTask = subscriber.StopAsync(CancellationToken.None);
        await Task.Delay(50);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        Assert.False(stopTask.IsCompleted);

        releaseHandler.TrySetResult();
        await stopTask.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_QueueFullAppliesBackpressureInsteadOfNacking()
    {
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, _) =>
            {
                var call = Interlocked.Increment(ref calls);
                if (call == 1)
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                }
            },
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 1,
                backgroundDrainTimeout: TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-1"), CancellationToken.None));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-2"), CancellationToken.None));

        // Queue full: the callback parks until a worker frees a slot instead of NACKing — a NACK
        // would burn a delivery attempt of a DeadLetterPolicy configured on the subscription.
        var thirdHandle = dispatcher.HandleAsync(Message("message-3"), CancellationToken.None);
        await Task.Delay(100);
        Assert.False(thirdHandle.IsCompleted);
        Assert.Equal(1, Volatile.Read(ref calls));

        releaseFirst.TrySetResult();
        Assert.Equal(SubscriberClient.Reply.Ack, await thirdHandle.WaitAsync(HangGuard));
        await WaitForCallsAsync(() => Volatile.Read(ref calls) == 3);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_QueueFullDuringShutdown_Nacks()
    {
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, _) =>
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            },
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 1,
                backgroundDrainTimeout: TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-1"), CancellationToken.None));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-2"), CancellationToken.None));

        using var stopping = new CancellationTokenSource();
        var thirdHandle = dispatcher.HandleAsync(Message("message-3"), stopping.Token);
        await Task.Delay(50);
        stopping.Cancel();

        // A message caught waiting when the subscriber stops is NACKed so Pub/Sub redelivers it.
        Assert.Equal(SubscriberClient.Reply.Nack, await thirdHandle.WaitAsync(HangGuard));

        releaseFirst.TrySetResult();
    }

    private static async Task WaitForCallsAsync(Func<bool> condition)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition())
        {
            cts.Token.ThrowIfCancellationRequested();
            await Task.Delay(20, cts.Token);
        }
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_ReturnsNackWhenQueueAccessFails()
    {
        var workerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = Assert.IsType<QueuedGooglePubSubMessageDispatcher>(
            GooglePubSubMessageDispatcher.Create(
                (_, _) =>
                {
                    workerStarted.TrySetResult();
                    return Task.CompletedTask;
                },
                new GooglePubSubAsyncResponseOptions(),
                new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(1)),
                NullLogger.Instance,
                "subscription",
                GooglePubSubSubscriberRole.Worker));
        var queueField = typeof(QueuedGooglePubSubMessageDispatcher)
            .GetField("_queue", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var queue = queueField.GetValue(dispatcher);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("prime-worker"), CancellationToken.None));
        await workerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        try
        {
            queueField.SetValue(dispatcher, null);
            var reply = await dispatcher.HandleAsync(Message("queue-failure"), CancellationToken.None);

            Assert.Equal(SubscriberClient.Reply.Nack, reply);
            Assert.Equal(0, dispatcher.PendingCount);
        }
        finally
        {
            queueField.SetValue(dispatcher, queue);
            await dispatcher.DisposeAsync();
        }
    }

    [Theory]
    [MemberData(nameof(InvalidDispatcherOptions))]
    public void DispatcherValidateOptions_RejectsInvalidOptions(
        GooglePubSubAsyncResponseOptions transportOptions,
        GooglePubSubSubscriberOptions subscriberOptions,
        string expectedMessageFragment)
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            GooglePubSubMessageDispatcher.ValidateOptions(
                transportOptions,
                subscriberOptions,
                GooglePubSubSubscriberRole.ResponseIngress));

        Assert.Contains(expectedMessageFragment, ex.Message, StringComparison.Ordinal);
    }

    public static TheoryData<GooglePubSubAsyncResponseOptions, GooglePubSubSubscriberOptions, string> InvalidDispatcherOptions()
        => new()
        {
            {
                new GooglePubSubAsyncResponseOptions(),
                new GooglePubSubSubscriberOptions
                {
                    AckMode = GooglePubSubAckMode.AckAfterEnqueue,
                    BackgroundWorkerCount = 1
                },
                nameof(GooglePubSubSubscriberOptions.BackgroundQueueCapacity)
            },
            {
                new GooglePubSubAsyncResponseOptions(),
                new GooglePubSubSubscriberOptions
                {
                    AckMode = GooglePubSubAckMode.AckAfterEnqueue,
                    BackgroundWorkerCount = 1,
                    BackgroundQueueCapacity = 8,
                    BackgroundDrainTimeout = TimeSpan.Zero
                },
                nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout)
            },
            {
                new GooglePubSubAsyncResponseOptions { ShutdownTimeout = TimeSpan.Zero },
                new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 8),
                nameof(GooglePubSubAsyncResponseOptions.ShutdownTimeout)
            },
            {
                new GooglePubSubAsyncResponseOptions { HostShutdownTimeout = TimeSpan.Zero },
                new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 8),
                nameof(GooglePubSubAsyncResponseOptions.HostShutdownTimeout)
            },
            {
                new GooglePubSubAsyncResponseOptions
                {
                    ShutdownTimeout = TimeSpan.FromSeconds(10),
                    HostShutdownTimeout = TimeSpan.FromSeconds(20)
                },
                new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(15)),
                nameof(GooglePubSubAsyncResponseOptions.HostShutdownTimeout)
            },
            {
                new GooglePubSubAsyncResponseOptions(),
                new GooglePubSubSubscriberOptions { AckMode = (GooglePubSubAckMode)999 },
                nameof(GooglePubSubSubscriberOptions.AckMode)
            }
        };

    [Fact]
    public void DispatcherValidateOptions_SameWorkerAndResponseSubscriptionIds_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions
            {
                WorkerSubscriptionId = "shared-subscription",
                ResponseSubscriptionId = "shared-subscription"
            },
            new GooglePubSubSubscriberOptions(),
            GooglePubSubSubscriberRole.Worker));

        Assert.Contains(nameof(GooglePubSubAsyncResponseOptions.WorkerSubscriptionId), ex.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(GooglePubSubAsyncResponseOptions.ResponseSubscriptionId), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void DispatcherValidateOptions_SameWorkerAndResponseTopicIds_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions
            {
                WorkerTopicId = "shared-topic",
                ResponseTopicId = "shared-topic"
            },
            new GooglePubSubSubscriberOptions(),
            GooglePubSubSubscriberRole.Worker));

        Assert.Contains(nameof(GooglePubSubAsyncResponseOptions.WorkerTopicId), ex.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(GooglePubSubAsyncResponseOptions.ResponseTopicId), ex.Message, StringComparison.Ordinal);

        // Distinct (or unset) destinations pass.
        GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions
            {
                WorkerTopicId = "worker-topic",
                ResponseTopicId = "response-topic",
                WorkerSubscriptionId = "worker-sub",
                ResponseSubscriptionId = "response-sub"
            },
            new GooglePubSubSubscriberOptions(),
            GooglePubSubSubscriberRole.Worker);
        GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions(),
            GooglePubSubSubscriberRole.Worker);
    }

    [Fact]
    public async Task SubscriberService_Startup_WarnsThatRedeliveryIsUnboundedWithoutDeadLetterPolicy()
    {
        var client = new FakeSubscriberClient();
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            Mock.Of<IAsyncResponseIngress>(),
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        await WaitForHandlerAsync(client);
        await subscriber.StopAsync(CancellationToken.None);

        // The transport has no delivery-attempt cap and no library DLQ for Pub/Sub; the operator is
        // told (once, at startup) that only a subscription DeadLetterPolicy bounds redelivery.
        Assert.Contains(logger.Entries, entry =>
            entry.Level == LogLevel.Warning
            && entry.Message.Contains("unbounded", StringComparison.OrdinalIgnoreCase)
            && entry.Message.Contains("DeadLetterPolicy", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SubscriberService_Startup_WarnsThatASubscriptionWithoutARetryPolicyRedeliversImmediately()
    {
        // The package never creates the subscription and cannot read its policies through the
        // consume-only client, so the startup warning is the one place an operator learns that a
        // DeadLetterPolicy alone is not enough: without a RetryPolicy a NACK redelivers at once, and
        // a transient fault spends every delivery attempt — dead-lettering healthy jobs — in seconds.
        var client = new FakeSubscriberClient();
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            Mock.Of<IAsyncResponseIngress>(),
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        await WaitForHandlerAsync(client);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Contains(logger.Entries, entry =>
            entry.Level == LogLevel.Warning
            && entry.Message.Contains("RetryPolicy", StringComparison.Ordinal)
            && entry.Message.Contains("immediately", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_StreamingPullFault_DoesNotDrainOrRefuseAlreadyAckedWork()
    {
        // The early-ACK dispatcher used to live inside one supervised attempt, so a streaming-pull
        // fault on a host that was NOT stopping disposed it: consumption paused for the stop-time
        // drain, then the queued job — already ACKed at the broker, so Pub/Sub never redelivers it —
        // was refused as "drain budget lapsed". The dispatcher now outlives attempts: the queued job
        // runs, the rebuilt client feeds the same queue, and only host stop drains.
        var first = new FakeSubscriberClient();
        var second = new FakeSubscriberClient();
        var clientsBuilt = 0;
        var handled = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thirdHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failureReported = new TaskCompletionSource<GooglePubSubBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress
            .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns<string>(async body =>
            {
                if (body == "first")
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                }

                handled.Enqueue(body);
                if (body == "second")
                    secondHandled.TrySetResult();
                if (body == "third")
                    thirdHandled.TrySetResult();
            });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250),
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromMilliseconds(200));
        options.WorkerSubscriber.OnBackgroundFailure = context =>
        {
            failureReported.TrySetResult(context);
            return ValueTask.CompletedTask;
        };
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(
                Interlocked.Increment(ref clientsBuilt) == 1 ? first : second));

        await subscriber.StartAsync(CancellationToken.None);
        var firstHandler = await WaitForHandlerAsync(first);
        Assert.Equal(SubscriberClient.Reply.Ack, await firstHandler(Body("first"), CancellationToken.None));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        // Queued behind the running handler — and ACKed at the broker already.
        Assert.Equal(SubscriberClient.Reply.Ack, await firstHandler(Body("second"), CancellationToken.None));

        first.Fault(new InvalidOperationException("streaming pull PERMISSION_DENIED"));

        // The supervisor rebuilt the client: the attempt ended, the host did not.
        var secondHandler = await WaitForHandlerAsync(second);

        releaseFirst.TrySetResult();
        var outcome = await Task.WhenAny(secondHandled.Task, failureReported.Task).WaitAsync(HangGuard);
        Assert.True(
            ReferenceEquals(outcome, secondHandled.Task),
            "the already-ACKed queued job was refused after a streaming-pull fault instead of being handled");

        // The rebuilt client feeds the very same queue.
        Assert.Equal(SubscriberClient.Reply.Ack, await secondHandler(Body("third"), CancellationToken.None));
        await thirdHandled.Task.WaitAsync(HangGuard);
        Assert.False(failureReported.Task.IsCompleted);
        Assert.DoesNotContain(logger.Entries, entry => entry.Message.StartsWith("Draining", StringComparison.Ordinal));

        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(["first", "second", "third"], handled);
        // Host stop — and only host stop — drained the dispatcher, once.
        Assert.Single(logger.Entries, entry => entry.Message.StartsWith("Draining", StringComparison.Ordinal));

        static PubsubMessage Body(string body) => new()
        {
            MessageId = body,
            Data = ByteString.CopyFromUtf8(body)
        };
    }

    [Fact]
    public async Task WorkerSubscriberService_Stop_DrainsTheRunningHandlerBeforeStoppingTheClient()
    {
        // Red-on-old (fixpoint r1, S8#7): the stop called the SDK's StopAsync at once, and with
        // any timeout under its 30-second hard-stop window the SDK hands every message still in
        // leasing back immediately — including jobs whose handler is still running — stops their
        // ack-deadline extension and drops their eventual Ack: every in-flight job ran twice on
        // every deploy. The stop now waits for the running handler (new deliveries are held for the
        // client stop meanwhile) before it stops the client, with NackImmediately explicit.
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("running")).Returns(async () =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task.ConfigureAwait(false);
        });
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                ShutdownTimeout = TimeSpan.FromMilliseconds(250)
            }),
            ingress.Object,
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        var running = handler(new PubsubMessage { MessageId = "m1", Data = ByteString.CopyFromUtf8("running") }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await Task.WhenAny(
            client.Stopped.Task,
            Eventually(() => logger.Entries.Any(entry => entry.Message.Contains("waiting up to", StringComparison.Ordinal)))).Unwrap();
        Assert.False(client.Stopped.Task.IsCompleted, "the subscriber client was stopped while a handler was still running");

        // While the running handler drains, the client is NOT stopped, and a new delivery neither
        // runs nor is answered: it is held for the client stop.
        var late = handler(new PubsubMessage { MessageId = "m2", Data = ByteString.CopyFromUtf8("late") }, CancellationToken.None);
        Assert.False(late.IsCompleted, "a delivery arriving during the drain was answered before the client stop");
        ingress.Verify(i => i.HandleWorkerMessageAsync("late"), Times.Never);
        Assert.False(client.Stopped.Task.IsCompleted, "the subscriber client was stopped while a handler was still running");

        releaseHandler.TrySetResult();
        Assert.Equal(SubscriberClient.Reply.Ack, await running.WaitAsync(TimeSpan.FromSeconds(2)));
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));

        // The held delivery never counted as running — the drain ended with the running handler —
        // and it went back with the client stop, never having run.
        Assert.Equal(SubscriberClient.Reply.Nack, await late.WaitAsync(TimeSpan.FromSeconds(2)));
        ingress.Verify(i => i.HandleWorkerMessageAsync("late"), Times.Never);
        Assert.Equal(1, client.StopCalls);
        Assert.Equal(SubscriberClient.ShutdownMode.NackImmediately, client.LastShutdownOptions?.Mode);
        Assert.Equal(TimeSpan.FromMilliseconds(250), client.LastShutdownOptions?.Timeout);
    }

    [Fact]
    public async Task WorkerSubscriberService_Stop_BoundsTheInFlightDrainByTheHostBudgetLeftAfterTheClientStop()
    {
        // Fixpoint r1 (S8#7): the drain must end in time for the client stop to fit the host
        // budget — what HostShutdownTimeout leaves after ShutdownTimeout — however long a handler runs.
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(async () =>
        {
            handlerStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
        });
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                ShutdownTimeout = TimeSpan.FromMilliseconds(250),
                HostShutdownTimeout = TimeSpan.FromMilliseconds(750)
            }),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        _ = handler(new PubsubMessage { MessageId = "stuck", Data = ByteString.CopyFromUtf8("stuck") }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, client.StopCalls);
    }

    [Fact]
    public async Task WorkerSubscriberService_Stop_HoldsLateDeliveriesForTheClientStop_InsteadOfNackingThemIntoTheLivePull()
    {
        // Red-on-old (fixpoint r1 pre-commit, I1): the SDK's streaming pull runs until the client
        // stop, so during the drain every delivery that arrived was Nacked at once — freeing its
        // flow-control slot for Pub/Sub to redeliver the message straight back, often to this same
        // stream: a Nack storm for the whole drain, each Nack a delivery attempt under a
        // DeadLetterPolicy (the flow wake-ups handed over at the stop land exactly here). A late
        // delivery is now held — keeping its slot, so the pull stalls — and answered only when the
        // client is stopped, also when the drain lapses on a handler that never returns.
        var clock = new VirtualTimeProvider();
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("stuck")).Returns(async () =>
        {
            handlerStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
        });
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                WorkerSubscriber = { BackgroundDrainTimeout = TimeSpan.FromSeconds(10) }
            }),
            ingress.Object,
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client))
        {
            Clock = clock
        };

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        _ = handler(new PubsubMessage { MessageId = "m1", Data = ByteString.CopyFromUtf8("stuck") }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await Eventually(() => clock.NextTimerDueAt is not null); // the drain is waiting

        var late = new[] { "late-1", "late-2", "late-3" }
            .Select(id => handler(new PubsubMessage { MessageId = id, Data = ByteString.CopyFromUtf8(id) }, CancellationToken.None))
            .ToArray();
        Assert.All(late, reply => Assert.False(reply.IsCompleted, "a delivery arriving during the drain was answered before the client stop"));
        Assert.False(client.Stopped.Task.IsCompleted);

        // The drain lapses on the stuck handler; only then is the client stopped and the held
        // deliveries handed back, none of them having run.
        clock.Advance(TimeSpan.FromSeconds(10));

        // The stuck handler ignores its token, so the client stop (which, like the real SDK's,
        // completes only once its handlers return) is abandoned at ShutdownTimeout (round 65).
        await Eventually(() => client.StopCalls == 1 && clock.NextTimerDueAt is not null);
        clock.Advance(TimeSpan.FromSeconds(5));
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, client.StopCalls);
        foreach (var reply in late)
            Assert.Equal(SubscriberClient.Reply.Nack, await reply.WaitAsync(TimeSpan.FromSeconds(2)));
        ingress.Verify(i => i.HandleWorkerMessageAsync(It.Is<string>(body => body.StartsWith("late", StringComparison.Ordinal))), Times.Never);
    }

    [Theory]
    [InlineData(30, 5, 20, 0, 20)]   // BackgroundDrainTimeout bounds it, not the 25 s the host budget leaves after the client stop
    [InlineData(30, 5, 20, 12, 13)]  // measured: the host stop began 12 s ago (the other subscriber drained first)
    [InlineData(30, 5, 20, 26, 0)]   // nothing left: the client stop goes ahead at once
    [InlineData(30, 5, 3, 0, 3)]
    [InlineData(null, 5, 20, 10, 15)] // HostShutdownTimeout validated externally: the host's 30 s default is assumed
    public void InFlightDrainBudget_IsTheBackgroundDrainTimeout_ClampedToWhatTheHostStopLeaves(
        int? hostShutdownSeconds,
        int shutdownSeconds,
        int drainSeconds,
        int sinceHostStopSeconds,
        int expectedSeconds)
    {
        // Red-on-old (fixpoint r1 pre-commit, I2): the drain waited HostShutdownTimeout −
        // ShutdownTimeout whatever else had happened — all of it spent on every deploy with a
        // handler parked on an awaited flow response (which returns only after the host stop),
        // and none of it measured, so the second subscriber to stop overran the host budget.
        var options = new GooglePubSubAsyncResponseOptions
        {
            HostShutdownTimeout = hostShutdownSeconds is { } host ? TimeSpan.FromSeconds(host) : null,
            ShutdownTimeout = TimeSpan.FromSeconds(shutdownSeconds)
        };
        var subscriberOptions = new GooglePubSubSubscriberOptions { BackgroundDrainTimeout = TimeSpan.FromSeconds(drainSeconds) };

        Assert.Equal(
            TimeSpan.FromSeconds(expectedSeconds),
            GooglePubSubSubscriberService.ResolveInFlightDrainBudget(
                options,
                subscriberOptions,
                GooglePubSubSubscriberRole.Worker,
                TimeSpan.FromSeconds(sinceHostStopSeconds)));
    }

    [Fact]
    public async Task WorkerSubscriberService_Stop_MeasuresTheDrainFromTheHostStop()
    {
        // Red-on-old (fixpoint r1 pre-commit, I2): hosted services stop one after another, so by
        // the time this subscriber stops, others — the response subscriber among them — may have
        // spent most of the host budget. The drain assumed all of it was still free.
        var clock = new VirtualTimeProvider();
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var client = new FakeSubscriberClient();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(async () =>
        {
            handlerStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
        });
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            ingress.Object,
            logger,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client),
            host)
        {
            Clock = clock
        };

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        _ = handler(new PubsubMessage { MessageId = "m1", Data = ByteString.CopyFromUtf8("parked") }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        host.StopApplication();              // ApplicationStopping: the host's 30 s budget starts
        clock.Advance(TimeSpan.FromSeconds(12)); // the hosted services stopped before this one spent 12 s

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await Eventually(() => clock.NextTimerDueAt is not null);

        // 30 s − 12 s spent − 5 s for the client stop leaves 13 s, under the 20 s BackgroundDrainTimeout.
        Assert.Contains(logger.Entries, entry => entry.Message.Contains("waiting up to 00:00:13", StringComparison.Ordinal));
        clock.Advance(TimeSpan.FromSeconds(13));

        // The parked handler never returns: the client stop is abandoned at ShutdownTimeout (round 65).
        await Eventually(() => client.StopCalls == 1 && clock.NextTimerDueAt is not null);
        clock.Advance(TimeSpan.FromSeconds(5));
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(1, client.StopCalls);
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_FlowHandBack_LogsTheLostWakeUpAtError_AndSurfacesIt()
    {
        // Fixpoint r1 pre-commit (H6): an early-ACK job the flow engine hands back at host stop
        // cannot be redelivered (it was ACKed at enqueue) and Pub/Sub has no dead-letter write, so
        // it is surfaced through OnBackgroundFailure. Red-on-old (fixpoint r2, S8#2): it was logged
        // at Warning, while every sibling transport logs a hand-back no copy records at Error — the
        // wake-up is lost unless the callback records it.
        var failure = new TaskCompletionSource<GooglePubSubBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => throw new DurableFlowInterruptedException("the host is stopping"),
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    failure.TrySetResult(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(new PubsubMessage { MessageId = "wake-up" }, CancellationToken.None));

        var surfaced = await failure.Task.WaitAsync(HangGuard);
        Assert.IsType<DurableFlowInterruptedException>(surfaced.Exception);
        var handBack = Assert.Single(logger.Entries, entry => entry.Message.Contains("handed back by the flow engine", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Error, handBack.Level);
        Assert.Contains("the wake-up is lost unless OnBackgroundFailure records it", handBack.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_HostStopBegun_HoldsNewDeliveriesForTheClientStop_InsteadOfAckingThem()
    {
        // Red-on-old (fixpoint r2, S8#1): the streaming pull keeps delivering from
        // ApplicationStopping until the worker subscriber's own stop — registered first, it stops
        // last — and early ACK acknowledged each delivery at enqueue: a flow wake-up the engine's
        // hand-over had just published for a live replica reached its timer on this stopping host,
        // was handed back and lost. From the host stop on, a delivery is now held unstarted (its
        // flow-control slot pinned, so the pull stalls) and handed back when the client stops.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var client = new FakeSubscriberClient();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client),
            host);

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        Assert.Equal(
            SubscriberClient.Reply.Ack,
            await handler(new PubsubMessage { MessageId = "before", Data = ByteString.CopyFromUtf8("before") }, CancellationToken.None));

        host.StopApplication();
        var late = handler(new PubsubMessage { MessageId = "wake-up", Data = ByteString.CopyFromUtf8("wake-up") }, CancellationToken.None);
        Assert.False(late.IsCompleted, "a delivery taken after the host stop began was acknowledged");

        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Nack, await late.WaitAsync(HangGuard));
        Assert.Equal(1, client.StopCalls);
        ingress.Verify(i => i.HandleWorkerMessageAsync("before"), Times.Once);
        ingress.Verify(i => i.HandleWorkerMessageAsync("wake-up"), Times.Never);
    }

    [Fact]
    public async Task WorkerSubscriberService_AckAfterEnqueue_HostStopBegins_WhileADeliveryWaitsForCapacity_HoldsIt()
    {
        // Red-on-old (fixpoint r2, S8#1): a delivery parked in the queue-full backpressure wait when
        // the host stop begins was enqueued — and acknowledged — as soon as the drain freed a slot.
        // The wait now ends at ApplicationStopping and the delivery is held for the client stop.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var client = new FakeSubscriberClient();
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("running")).Returns(async () =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task.ConfigureAwait(false);
        });
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.Is<string>(body => body != "running"))).Returns(Task.CompletedTask);
        var logger = new CollectingLogger();
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            ingress.Object,
            logger.For<GooglePubSubWorkerSubscriber>(),
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client),
            host);

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        Assert.Equal(SubscriberClient.Reply.Ack, await handler(Message("running", "running"), CancellationToken.None));
        await handlerStarted.Task.WaitAsync(HangGuard);
        Assert.Equal(SubscriberClient.Reply.Ack, await handler(Message("queued", "queued"), CancellationToken.None)); // fills the one slot
        var waiting = handler(Message("waiting", "waiting"), CancellationToken.None);
        Assert.False(waiting.IsCompleted, "the queue-full delivery should wait for capacity");

        host.StopApplication();
        await logger.WaitForAsync("Holding Pub/Sub message waiting");
        releaseHandler.TrySetResult(); // frees the slot the old code then enqueued (and acknowledged) it into

        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Nack, await waiting.WaitAsync(HangGuard));
        ingress.Verify(i => i.HandleWorkerMessageAsync("waiting"), Times.Never);
        ingress.Verify(i => i.HandleWorkerMessageAsync("queued"), Times.Once);
    }

    [Fact]
    public async Task ResponseSubscriberService_AckAfterEnqueue_KeepsAckingAfterTheHostStopBegins()
    {
        // The intake gate is the worker's alone: a response subscriber keeps delivering to the
        // waiters host stop deliberately does not interrupt.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        host.StopApplication();
        var client = new FakeSubscriberClient();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns(() =>
        {
            handled.TrySetResult();
            return Task.CompletedTask;
        });
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ResponseSubscriptionId = "responses",
            ShutdownTimeout = TimeSpan.FromMilliseconds(250)
        };
        options.ResponseSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5));
        var subscriber = new GooglePubSubResponseIngressSubscriber(
            Options.Create(options),
            ingress.Object,
            NullLogger<GooglePubSubResponseIngressSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(client),
            host);

        await subscriber.StartAsync(CancellationToken.None);
        var handler = await WaitForHandlerAsync(client);
        Assert.Equal(SubscriberClient.Reply.Ack, await handler(Message("response", "{}"), CancellationToken.None));
        await handled.Task.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_ThrowingLoggerOnAFailedJob_KeepsTheWorkerRunning()
    {
        // Red-on-old (fixpoint r2, throwing-logger rule): the worker logged a failed job's Error
        // before its OnBackgroundFailure call, and Microsoft.Extensions.Logging rethrows a
        // provider's failure — so a throwing provider skipped the report and ended the worker
        // loop, and every already-ACKed job queued behind it never ran.
        var healthyRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = new TaskCompletionSource<GooglePubSubBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger { ThrowOnMessageContaining = "background handler failed" };
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (message, _) =>
            {
                if (message.MessageId == "poison")
                    return Task.FromException(new InvalidOperationException("boom"));

                healthyRan.TrySetResult();
                return Task.CompletedTask;
            },
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    reported.TrySetResult(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("poison"), CancellationToken.None));
        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("healthy"), CancellationToken.None));

        Assert.Equal("poison", (await reported.Task.WaitAsync(HangGuard)).Message.MessageId);
        await healthyRan.Task.WaitAsync(HangGuard);
    }

    [Fact]
    public async Task SubscriberService_ClientBuild_ObservesTheHostStop()
    {
        // Red-on-old (fixpoint r1, GS5#11): the subscriber-client factory took no token, so a
        // build stalled on a credential or metadata lookup during a supervised rebuild ignored the
        // host stop and held it for the whole host budget (round 32 fixed only the publisher).
        var buildStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            new Mock<IAsyncResponseIngress>().Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            async (_, _, cancellationToken) =>
            {
                buildStarted.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
                return new FakeSubscriberClient();
            });

        await subscriber.StartAsync(CancellationToken.None);
        await buildStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task Dispatcher_HostStopInterruption_WhileTheSubscriberTokenIsLive_IsHeldForTheClientStop_WithoutAFailureLog()
    {
        // Red-on-old (fixpoint r1, GS5#1): the flow engine throws DurableFlowInterruptedException
        // on ApplicationStopping, BEFORE the subscriber's own token fires. Keyed on the token
        // alone the interruption was logged as a handler failure on every rolling deploy.
        // Fixpoint r1 pre-commit (I1): Nacked at once, it went straight back into the still-live
        // pull — redelivered, interrupted again, a Nack loop spending the DeadLetterPolicy's
        // attempts until the subscriber stopped. It is now held and handed back at the client stop.
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => throw new DurableFlowInterruptedException("the host is stopping"),
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions(),
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        var reply = dispatcher.HandleAsync(new PubsubMessage { MessageId = "wake-up" }, CancellationToken.None);
        Assert.False(reply.IsCompleted, "the interrupted delivery was Nacked back into the live pull");

        // Not counted as running: the stop's drain does not wait for it.
        await dispatcher.DrainInFlightAsync(TimeSpan.FromMinutes(1), TimeProvider.System).WaitAsync(HangGuard);
        Assert.False(reply.IsCompleted);

        dispatcher.ReleaseHeldDeliveries(); // immediately before the client stop
        Assert.Equal(SubscriberClient.Reply.Nack, await reply.WaitAsync(HangGuard));
        Assert.DoesNotContain(logger.Entries, entry => entry.Level >= LogLevel.Error);
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_DrainLapse_SurfacesEveryStillQueuedEntryBeforeDisposeReturns()
    {
        // Red-on-old (fixpoint r1, GS5#4): past the drain budget only a worker that freed up
        // surfaced a queued entry — and with every worker still inside a handler that ignores the
        // token, none did before DisposeAsync returned and the process exited, so already-ACKed
        // work vanished with no OnBackgroundFailure call. The dispose now surfaces the rest itself
        // within the last quarter of the budget and logs the loss with its count.
        var failures = new List<string>();
        var logger = new CapturingLogger<GooglePubSubWorkerSubscriber>();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriberOptions = new GooglePubSubSubscriberOptions
        {
            OnBackgroundFailure = context =>
            {
                lock (failures)
                    failures.Add(context.Message.MessageId);
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(2)); // the last quarter of it surfaces what is still queued
        var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, _) =>
            {
                started.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new GooglePubSubAsyncResponseOptions(),
            subscriberOptions,
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        try
        {
            Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(new PubsubMessage { MessageId = "m1" }, CancellationToken.None));
            await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(new PubsubMessage { MessageId = "m2" }, CancellationToken.None));
            Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(new PubsubMessage { MessageId = "m3" }, CancellationToken.None));

            await dispatcher.DisposeAsync(); // the only worker is still blocked in m1's handler

            lock (failures)
                Assert.Equal(["m2", "m3"], failures);
            Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Error
                && entry.Message.Contains("lapsed with 2 already-ACKed message(s)", StringComparison.Ordinal));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_DrainLapse_ACallbackThatBlocksItsThread_DoesNotHoldTheStop()
    {
        // The callback ran on the stop path up to its first await, where nothing bounds it: one that
        // blocks its thread never let the dispose return.
        var never = new ManualResetEventSlim();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, _) =>
            {
                started.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions
            {
                OnBackgroundFailure = _ =>
                {
                    never.Wait();
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(1)),
            new CapturingLogger<GooglePubSubWorkerSubscriber>(),
            "workers",
            GooglePubSubSubscriberRole.Worker);

        try
        {
            await dispatcher.HandleAsync(new PubsubMessage { MessageId = "m1" }, CancellationToken.None);
            await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await dispatcher.HandleAsync(new PubsubMessage { MessageId = "m2" }, CancellationToken.None);

            await Task.Run(async () => await dispatcher.DisposeAsync()).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            never.Set();
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task QueuedDispose_SurvivesAWorkerFaultingOutsideItsHandlerGuard()
    {
        // Regression: the drain join caught only TimeoutException (the shared DB base and NATS
        // also carry a general arm). A worker faulting outside its handler guard — here the log
        // sink throwing from the "handler failed" entry inside the catch arm — rethrew from
        // Task.WhenAll, escaped DisposeAsync into the subscriber's `await using` and leaked the
        // drain token source.
        var logger = new ErrorThrowingLogger();
        var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("handler boom"),
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 8,
                backgroundDrainTimeout: TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-fault"), CancellationToken.None));
        await logger.ErrorThrown.Task.WaitAsync(HangGuard);

        await dispatcher.DisposeAsync();
    }

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        private readonly object _gate = new();
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get
            {
                lock (_gate)
                {
                    return _entries.ToArray();
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_gate)
            {
                _entries.Add((logLevel, formatter(state, exception)));
            }
        }
    }

    [Fact]
    public void DispatcherValidateOptions_AllowsEarlyAckWithinHostShutdownBudget()
    {
        GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions
            {
                ShutdownTimeout = TimeSpan.FromSeconds(10),
                HostShutdownTimeout = TimeSpan.FromSeconds(45)
            },
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(15)),
            GooglePubSubSubscriberRole.Worker);
    }

    [Fact]
    public void DispatcherValidateOptions_DocumentedEarlyAckDefaults_Pass()
    {
        // Regression: the documented two-arg early-ACK opt-in with stock defaults
        // (5s ShutdownTimeout + 20s BackgroundDrainTimeout vs HostShutdownTimeout 30s)
        // must not fail startup.
        GooglePubSubMessageDispatcher.ValidateOptions(
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(4, 256),
            GooglePubSubSubscriberRole.Worker);
    }

    [Fact]
    public async Task DispatcherCreate_ReturnsConfiguredDispatcherTypes()
    {
        await using var awaiting = GooglePubSubMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions(),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);
        await using var queued = GooglePubSubMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.IsType<AwaitingGooglePubSubMessageDispatcher>(awaiting);
        Assert.IsType<QueuedGooglePubSubMessageDispatcher>(queued);
    }

    [Fact]
    public async Task Dispatcher_AwaitingHandlerSucceeds_EmitsReceiveActivityTags()
    {
        using var collector = new AsyncResponseActivityCollector();
        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions(),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);
        var message = Message("message-activity");
        message.Attributes["correlationId"] = "corr-activity";

        var reply = await dispatcher.HandleAsync(message, CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        var activity = collector.Single("asyncresponse.pubsub.receive", "asyncresponse.transport", "google_pubsub");
        Assert.Equal("Worker", AsyncResponseActivityCollector.Tag(activity, "asyncresponse.pubsub.role"));
        Assert.Equal(nameof(GooglePubSubAckMode.AckAfterHandlerCompletes), AsyncResponseActivityCollector.Tag(activity, "asyncresponse.pubsub.ack_mode"));
        Assert.Equal("gcp_pubsub", AsyncResponseActivityCollector.Tag(activity, "messaging.system"));
        Assert.Equal("workers", AsyncResponseActivityCollector.Tag(activity, "messaging.destination.name"));
        Assert.Equal("message-activity", AsyncResponseActivityCollector.Tag(activity, "messaging.message.id"));
        Assert.Equal("corr-activity", AsyncResponseActivityCollector.Tag(activity, "asyncresponse.correlation_id"));
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_CallbackFailureIsSwallowed()
    {
        var logger = new ListLogger();
        var failureObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriberOptions = new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        subscriberOptions.OnBackgroundFailure = _ =>
        {
            failureObserved.TrySetResult();
            throw new InvalidOperationException("callback-failed");
        };

        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => Task.FromException(new InvalidOperationException("handler-failed")),
            new GooglePubSubAsyncResponseOptions(),
            subscriberOptions,
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        var reply = await dispatcher.HandleAsync(Message("message-callback-failure"), CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        await failureObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Eventually(() => logger.Entries.Any(entry =>
            entry.Level == LogLevel.Error &&
            entry.Exception is InvalidOperationException { Message: "callback-failed" }));
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_BackgroundFailureLogsOnceAndInvokesHook()
    {
        var logger = new ListLogger();
        var failureReported = new TaskCompletionSource<GooglePubSubBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriberOptions = new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(5));
        subscriberOptions.OnBackgroundFailure = context =>
        {
            failureReported.TrySetResult(context);
            return ValueTask.CompletedTask;
        };

        await using var dispatcher = GooglePubSubMessageDispatcher.Create(
            (_, _) => Task.FromException(new InvalidOperationException("queued-handler-failure")),
            new GooglePubSubAsyncResponseOptions(),
            subscriberOptions,
            logger,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        var reply = await dispatcher.HandleAsync(Message("message-logged-once"), CancellationToken.None);

        Assert.Equal(SubscriberClient.Reply.Ack, reply);
        await failureReported.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var handlerFailureLogs = logger.Entries
            .Where(entry => entry.Level == LogLevel.Error)
            .Where(entry => entry.Exception is InvalidOperationException)
            .ToList();
        Assert.Single(handlerFailureLogs);
        Assert.Contains("already-ACKed message", handlerFailureLogs[0].Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_AfterTheDrainBudgetLapses_DoesNotStartFreshWork_AndSurfacesIt()
    {
        // Regression (round 29): the drain token cannot stop the REAL handler — it is the ingress,
        // whose target takes no CancellationToken — so the sibling fact's token-honoring handler
        // hid the defect. With a handler that ignores the token the loop kept dequeuing and
        // EXECUTING past the budget, and whatever was still queued at process exit vanished with no
        // record: those messages were ACKed at enqueue, so Pub/Sub never redelivers them.
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerRuns = 0;
        var failures = new List<GooglePubSubBackgroundFailureContext>();

        var subscriberOptions = new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromMilliseconds(100));
        subscriberOptions.OnBackgroundFailure = context =>
        {
            lock (failures)
            {
                failures.Add(context);
            }

            return ValueTask.CompletedTask;
        };

        var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, _) =>
            {
                // Deliberately ignores the token, exactly like the ingress handler in production.
                if (Interlocked.Increment(ref handlerRuns) == 1)
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                }
            },
            new GooglePubSubAsyncResponseOptions(),
            subscriberOptions,
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-running"), CancellationToken.None));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-queued"), CancellationToken.None));

        await dispatcher.DisposeAsync(); // the 100ms drain budget lapses while the first handler blocks
        releaseFirst.TrySetResult();      // ...and only now can the loop reach the queued message

        var deadline = Stopwatch.StartNew();
        while (deadline.Elapsed < TimeSpan.FromSeconds(5))
        {
            lock (failures)
            {
                if (failures.Count == 1)
                    break;
            }

            await Task.Delay(15);
        }

        lock (failures)
        {
            var dropped = Assert.Single(failures);
            Assert.Equal("message-queued", dropped.MessageId);
            Assert.IsAssignableFrom<OperationCanceledException>(dropped.Exception);
        }

        // The queued message was NOT executed after the budget lapsed.
        Assert.Equal(1, Volatile.Read(ref handlerRuns));
    }

    [Fact]
    public async Task Dispatcher_AckAfterEnqueue_CancelsRunningHandlerAfterDrainTimeout()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancellationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = GooglePubSubMessageDispatcher.Create(
            async (_, cancellationToken) =>
            {
                handlerStarted.TrySetResult();
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    cancellationObserved.TrySetResult();
                    throw;
                }
            },
            new GooglePubSubAsyncResponseOptions(),
            new GooglePubSubSubscriberOptions().UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 8,
                backgroundDrainTimeout: TimeSpan.FromMilliseconds(50)),
            NullLogger.Instance,
            "workers",
            GooglePubSubSubscriberRole.Worker);

        try
        {
            Assert.Equal(SubscriberClient.Reply.Ack, await dispatcher.HandleAsync(Message("message-cancelled"), CancellationToken.None));
            await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var elapsed = Stopwatch.StartNew();
            await dispatcher.DisposeAsync();
            elapsed.Stop();

            await cancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));
            // Three quarters of the 50 ms budget wait for the workers before the cancel; the last
            // quarter is reserved for surfacing still-queued entries (fixpoint r1, GS5#4) and
            // ends at once here, with nothing queued.
            Assert.True(elapsed.Elapsed >= TimeSpan.FromMilliseconds(30));
            Assert.True(elapsed.Elapsed < TimeSpan.FromSeconds(2));
        }
        finally
        {
            await dispatcher.DisposeAsync();
        }
    }

    [Fact]
    public async Task SubscriberService_WhenSubscriberFactoryFails_RetriesWithBackoff()
    {
        var client = new FakeSubscriberClient();
        var attempts = 0;
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1)
            }),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Interlocked.Increment(ref attempts) == 1
                ? Task.FromException<IGooglePubSubSubscriberClient>(new InvalidOperationException("pubsub unreachable"))
                : Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        // Reaching a live handler proves the loop retried past the failed factory attempt instead of
        // letting the fault stop the hosted service.
        var handler = await WaitForHandlerAsync(client);
        var reply = await handler(new PubsubMessage
        {
            MessageId = "message-after-retry",
            Data = ByteString.CopyFromUtf8("{}")
        }, CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.True(Volatile.Read(ref attempts) >= 2);
        Assert.Equal(SubscriberClient.Reply.Ack, reply);
    }

    [Fact]
    public async Task SubscriberService_WhenStreamingPullFaults_RestartsSubscriber()
    {
        var client = new FakeSubscriberClient();
        var clients = 0;
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1)
            }),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Interlocked.Increment(ref clients) == 1
                ? Task.FromResult<IGooglePubSubSubscriberClient>(new FaultingSubscriberClient())
                : Task.FromResult<IGooglePubSubSubscriberClient>(client));

        await subscriber.StartAsync(CancellationToken.None);
        // A faulted streaming pull must restart the subscriber, not stop the hosted service.
        var handler = await WaitForHandlerAsync(client);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.NotNull(handler);
        Assert.Equal(2, Volatile.Read(ref clients));
    }

    [Fact]
    public async Task SubscriberClientAdapter_DelegatesStartAndStop()
    {
        Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler =
            (_, _) => Task.FromResult(SubscriberClient.Reply.Ack);
        var shutdownOptions = new SubscriberClient.ShutdownOptions
        {
            Timeout = TimeSpan.FromSeconds(1)
        };
        using var cts = new CancellationTokenSource();
        var subscriber = new Mock<SubscriberClient>();
        subscriber.Setup(s => s.StartAsync(handler)).Returns(Task.CompletedTask);
        subscriber.Setup(s => s.StopAsync(shutdownOptions, cts.Token)).Returns(Task.CompletedTask);
        var adapter = new GooglePubSubSubscriberClientAdapter(subscriber.Object);

        await adapter.StartAsync(handler);
        await adapter.StopAsync(shutdownOptions, cts.Token);

        subscriber.Verify(s => s.StartAsync(handler), Times.Once);
        subscriber.Verify(s => s.StopAsync(shutdownOptions, cts.Token), Times.Once);
    }

    [Fact]
    public async Task SubscriberService_WhenProjectIdMissing_FailsBeforeCreatingClient()
    {
        var factoryCalled = false;
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions { WorkerSubscriptionId = "workers" }),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) =>
            {
                factoryCalled = true;
                return Task.FromResult<IGooglePubSubSubscriberClient>(new FakeSubscriberClient());
            });

        await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.False(factoryCalled);
    }

    [Fact]
    public async Task SubscriberService_AckAfterEnqueueWithoutExplicitBackgroundSettings_FailsBeforeCreatingClient()
    {
        var factoryCalled = false;
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers"
        };
        options.WorkerSubscriber.AckMode = GooglePubSubAckMode.AckAfterEnqueue;
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) =>
            {
                factoryCalled = true;
                return Task.FromResult<IGooglePubSubSubscriberClient>(new FakeSubscriberClient());
            });

        // Red-on-old (Hosting 10.0.0+): validation used to sit at the top of ExecuteAsync, which
        // BackgroundService.StartAsync no longer runs inline — StartAsync returned without
        // throwing and the misconfiguration surfaced late or never. Validation now runs in
        // StartAsync, so it fails host startup synchronously — before the client factory runs.
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(GooglePubSubSubscriberOptions.BackgroundWorkerCount), ex.Message, StringComparison.Ordinal);
        Assert.False(factoryCalled);
    }

    [Fact]
    public async Task SubscriberService_AckAfterEnqueueDrainBudgetExceedsHostShutdownBudget_FailsBeforeCreatingClient()
    {
        var factoryCalled = false;
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = "project-a",
            WorkerSubscriptionId = "workers",
            ShutdownTimeout = TimeSpan.FromSeconds(20),
            HostShutdownTimeout = TimeSpan.FromSeconds(25)
        };
        options.WorkerSubscriber.UseAckAfterEnqueue(
            backgroundWorkerCount: 1,
            backgroundQueueCapacity: 8,
            backgroundDrainTimeout: TimeSpan.FromSeconds(10));
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(options),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) =>
            {
                factoryCalled = true;
                return Task.FromResult<IGooglePubSubSubscriberClient>(new FakeSubscriberClient());
            });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(GooglePubSubAsyncResponseOptions.HostShutdownTimeout), ex.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(GooglePubSubSubscriberOptions.BackgroundDrainTimeout), ex.Message, StringComparison.Ordinal);
        Assert.False(factoryCalled);
    }

    [Fact]
    public void SubscriberOptions_UseAckAfterEnqueue_RequiresExplicitPositiveSettings()
    {
        var options = new GooglePubSubSubscriberOptions();

        Assert.Throws<ArgumentOutOfRangeException>(() => options.UseAckAfterEnqueue(0, 10));
        Assert.Throws<ArgumentOutOfRangeException>(() => options.UseAckAfterEnqueue(1, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => options.UseAckAfterEnqueue(1, 10, TimeSpan.Zero));

        options.UseAckAfterEnqueue(2, 32, TimeSpan.FromSeconds(3));
        Assert.Equal(GooglePubSubAckMode.AckAfterEnqueue, options.AckMode);
        Assert.Equal(2, options.BackgroundWorkerCount);
        Assert.Equal(32, options.BackgroundQueueCapacity);
        Assert.Equal(TimeSpan.FromSeconds(3), options.BackgroundDrainTimeout);
    }

    [Fact]
    public void SubscriberOptions_UseAckAfterEnqueue_LeavesDefaultDrainTimeoutWhenOmitted()
    {
        var options = new GooglePubSubSubscriberOptions();

        options.UseAckAfterEnqueue(2, 32);

        Assert.Equal(TimeSpan.FromSeconds(20), options.BackgroundDrainTimeout);
    }

    [Fact]
    public async Task WorkerSubscriber_ForwardsMessageBodyToWorkerIngress()
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers"
            }),
            ingress.Object,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance);
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("""{"Call":{"MethodName":"DoWork"}}""")
        };

        await InvokeHandleMessageAsync(subscriber, message);

        ingress.Verify(i => i.HandleWorkerMessageAsync(message.Data.ToStringUtf8()), Times.Once);
        Assert.Equal("workers", GetSubscriptionId(subscriber));
    }

    [Fact]
    public async Task ResponseSubscriber_ExtractsCorrelationAndForwardsMessageBody()
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        var subscriber = new GooglePubSubResponseIngressSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                ResponseSubscriptionId = "responses"
            }),
            ingress.Object,
            NullLogger<GooglePubSubResponseIngressSubscriber>.Instance);
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("""{"CorrelationId":"from-json","Status":2}""")
        };
        message.Attributes["correlationId"] = "from-attribute";

        await InvokeHandleMessageAsync(subscriber, message);

        ingress.Verify(i => i.HandleResponseMessageAsync(message.Data.ToStringUtf8(), "from-attribute"), Times.Once);
        Assert.Equal("responses", GetSubscriptionId(subscriber));
    }

    [Fact]
    public void SubscriberSubscriptionId_RequiresConfiguredValue()
    {
        var ingress = Mock.Of<IAsyncResponseIngress>();
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions { ProjectId = "project-a" }),
            ingress,
            NullLogger<GooglePubSubWorkerSubscriber>.Instance);

        var ex = Assert.Throws<TargetInvocationException>(() => GetSubscriptionId(subscriber));
        Assert.IsType<InvalidOperationException>(ex.InnerException);
    }

    private static Task InvokeHandleMessageAsync(object subscriber, PubsubMessage message)
    {
        var method = subscriber.GetType().GetMethod(
            "HandleMessageAsync",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        return (Task)method.Invoke(subscriber, [message, CancellationToken.None])!;
    }

    private static Task InvokeExecuteAsync(object subscriber, CancellationToken cancellationToken)
    {
        var method = typeof(GooglePubSubSubscriberService).GetMethod(
            "ExecuteAsync",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        return (Task)method.Invoke(subscriber, [cancellationToken])!;
    }

    private static string GetSubscriptionId(object subscriber)
    {
        var property = subscriber.GetType().GetProperty(
            "SubscriptionId",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        return (string)property.GetValue(subscriber)!;
    }

    private static PubsubMessage Message(string messageId, string data = "{}")
        => new()
        {
            MessageId = messageId,
            Data = ByteString.CopyFromUtf8(data)
        };

    private static async Task<Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>>> WaitForHandlerAsync(
        FakeSubscriberClient client)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));

        while (client.Handler is null)
            await Task.Delay(10, cts.Token);

        return client.Handler;
    }

    private static async Task Eventually(Func<bool> condition)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        while (!condition())
            await Task.Delay(10, cts.Token);
    }

    /// <summary>
    /// Models the real SDK's stop (Google.Cloud.PubSub.V1 3.x <c>SubscriberClientImpl</c>): StopAsync
    /// cancels the handlers' token, but its task — the same one StartAsync returned — completes only
    /// once every handler the client started has returned. <c>ShutdownOptions.Timeout</c> decides
    /// when the SDK cancels, never when the stop completes; a handler that ignores its token (the
    /// ingress takes none) holds the stop. A fake that completed at once hid that.
    /// </summary>
    private sealed class FakeSubscriberClient : IGooglePubSubSubscriberClient
    {
        private readonly TaskCompletionSource _run = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationTokenSource _handlerCancellation = new();
        private readonly List<Task> _running = [];

        public Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>>? Handler { get; private set; }
        public int StartCalls { get; private set; }
        public int StopCalls { get; private set; }
        public SubscriberClient.ShutdownOptions? LastShutdownOptions { get; private set; }

        public Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler)
        {
            StartCalls++;
            Handler = (message, cancellationToken) =>
            {
                var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _handlerCancellation.Token);
                var reply = handler(message, linked.Token);
                lock (_running)
                    _running.Add(reply);
                _ = reply.ContinueWith(_ => linked.Dispose(), TaskScheduler.Default);
                return reply;
            };
            return _run.Task;
        }

        public Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken)
        {
            StopCalls++;
            LastShutdownOptions = options;
            Stopped.TrySetResult();
            _handlerCancellation.Cancel();
            Task[] running;
            lock (_running)
                running = [.. _running];
            _ = Task.WhenAll(running).ContinueWith(_ => _run.TrySetResult(), TaskScheduler.Default);
            return _run.Task.ContinueWith(static _ => { }, TaskScheduler.Default);
        }

        /// <summary>Completes when the client is stopped.</summary>
        public TaskCompletionSource Stopped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Ends the running streaming pull with an error the real SDK does not retry (a revoked
        /// permission, a deleted subscription; it rides out UNAVAILABLE by itself): the handlers'
        /// token is cancelled at once, the pull's task fails only once every handler has returned.
        /// </summary>
        public void Fault(Exception exception)
        {
            _handlerCancellation.Cancel();
            Task[] running;
            lock (_running)
                running = [.. _running];
            _ = Task.WhenAll(running).ContinueWith(_ => _run.TrySetException(exception), TaskScheduler.Default);
        }
    }

    private sealed class FaultingSubscriberClient : IGooglePubSubSubscriberClient
    {
        public Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler)
            => Task.FromException(new InvalidOperationException("streaming pull faulted"));

        public Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken)
            => Task.CompletedTask;
    }

    private sealed class CountingFaultingClient(Action _onStop) : IGooglePubSubSubscriberClient
    {
        public Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler)
            => Task.FromException(new InvalidOperationException("streaming pull faulted"));

        public Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken)
        {
            _onStop();
            return Task.CompletedTask;
        }
    }

    private sealed class ListLogger : ILogger
    {
        private readonly object _gate = new();
        private readonly List<LogEntry> _entries = [];

        public IReadOnlyList<LogEntry> Entries
        {
            get
            {
                lock (_gate)
                    return _entries.ToList();
            }
        }

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull
            => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (_gate)
                _entries.Add(new LogEntry(logLevel, formatter(state, exception), exception));
        }
    }

    private sealed record LogEntry(LogLevel Level, string Message, Exception? Exception);

    private sealed class NullScope : IDisposable
    {
        public static readonly NullScope Instance = new();

        public void Dispose()
        {
        }
    }

    [Fact]
    public async Task WorkerSubscriber_InvalidOptions_FailHostStartupSynchronously()
    {
        // Red-on-old (Hosting 10.0.0+): validation used to sit at the top of ExecuteAsync, which
        // BackgroundService.StartAsync no longer runs inline — StartAsync returned without
        // throwing and the misconfiguration surfaced late or never. Validation now runs in
        // StartAsync so a misconfigured subscriber fails host startup synchronously.
        var subscriber = new GooglePubSubWorkerSubscriber(
            Options.Create(new GooglePubSubAsyncResponseOptions
            {
                ProjectId = "project-a",
                WorkerSubscriptionId = "workers",
                WorkerSubscriber = { AckMode = GooglePubSubAckMode.AckAfterEnqueue }
            }),
            Mock.Of<IAsyncResponseIngress>(),
            NullLogger<GooglePubSubWorkerSubscriber>.Instance,
            (_, _, _) => Task.FromResult<IGooglePubSubSubscriberClient>(null!));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));
        Assert.Contains("BackgroundWorkerCount", ex.Message, StringComparison.Ordinal);
    }
}
