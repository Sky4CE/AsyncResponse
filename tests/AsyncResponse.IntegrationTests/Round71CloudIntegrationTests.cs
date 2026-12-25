using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The cloud transports at the edges of a delivery, with the real client libraries: what a stop leaves behind when it comes in
/// the middle of a receive, a finished job whose delete is cut off, what SQS says of its queues, when a Service Bus
/// message ends, a short outage under a Pub/Sub <c>DeadLetterPolicy</c>, and a Pub/Sub response whose callback waits for the next.
/// </summary>
[Collection(MatrixCloudLightCollection.Name)]
[Trait(Batches.Trait, Batches.MatrixCloudLight)]
public sealed class Round71CloudIntegrationTests(MatrixCloudLightFixture fixture)
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(40);

    /// <summary>The pair of queues that no matrix cell leases (see <see cref="Round70CloudIntegrationTests"/>).</summary>
    private const string WorkerQueue = "arm-asb-worker-07";

    [Theory]
    [InlineData(MatrixTransport.Sqs)]
    [InlineData(MatrixTransport.AzureServiceBus)]
    public async Task AStopInTheMiddleOfAReceive_LeavesNoMessageHeld(MatrixTransport transport)
    {
        // Each round a job arrives while the subscriber stops, a little earlier or later. If it does not run here, somebody
        // else has to get it at once, and not only when its hold is over: five minutes on SQS here, a minute on Service Bus.
        // All rounds share one queue, because the server goes on with a poll whose caller has gone: one that a round
        // leaves behind takes the job of the next.
        const int rounds = 10;
        await using var queue = transport is MatrixTransport.Sqs ? await SqsQueue.CreateAsync(fixture) : (ITestQueue)await ServiceBusQueue.CreateAsync(fixture);
        for (var round = 0; round < rounds; round++)
        {
            var body = $"job-{round}";
            var handled = new ConcurrentQueue<string>();
            using (var subscriber = queue.CreateWorker(job =>
            {
                handled.Enqueue(job);
                return Task.CompletedTask;
            }))
            {
                await subscriber.StartAsync(CancellationToken.None);
                await Task.Delay(300); // for a receive to be under way
                var sending = queue.SendAsync(body);
                await Task.Delay(3 * round);
                await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
                await sending;
            }

            if (handled.IsEmpty)
                Assert.True(await queue.TakeAsync(TimeSpan.FromSeconds(10)) == body, $"round {round}: the job was handed out as the subscriber stopped, did not run, and nobody else gets it");
        }
    }

    [Fact]
    public async Task Sqs_AFinishedJobWhoseDeleteIsCutOff_DoesNotRunAgain()
    {
        var address = new Uri(fixture.LocalStackServiceUrl);
        await using var proxy = new FaultProxy(address.Host, address.Port);
        await using var queue = await SqsQueue.CreateAsync(fixture);
        using var cutOff = SqsQueue.Client($"http://{proxy.Host}:{proxy.Port}");
        await queue.SendAsync("job");

        var runs = 0;
        var options = new SqsAsyncResponseOptions { WorkerQueue = queue.Url };
        options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(12);
        using var subscriber = new SqsWorkerSubscriber(
            Options.Create(options),
            new SqsClientAdapter(cutOff, ownsClient: false),
            new DelegateIngress(_ =>
            {
                if (Interlocked.Increment(ref runs) == 1)
                    proxy.Cut();
                return Task.CompletedTask;
            }),
            new WarningLog<SqsWorkerSubscriber>());

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => Volatile.Read(ref runs) == 1, "the job does not run");
        await Task.Delay(TimeSpan.FromSeconds(3)); // the SDK's own tries are over within a tenth of a second
        proxy.Restore();
        await UntilAsync(async () => await queue.CountAsync() == 0, "the message is never deleted");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
        Assert.Equal(1, runs);
    }

    [Fact]
    public async Task Sqs_ADeadLetterQueueIsCreatedWithTheLongestRetention_AndAnExistingOneKeepsItsOwn()
    {
        using var sdk = SqsQueue.Client(fixture.LocalStackServiceUrl);
        var name = $"r71-{Guid.NewGuid():N}";
        await sdk.CreateQueueAsync(new CreateQueueRequest { QueueName = $"{name}-responses-dlq", Attributes = new() { [QueueAttributeName.MessageRetentionPeriod] = "86400" } });
        var client = new SqsClientAdapter(sdk, ownsClient: false);
        var provisioning = new SqsQueueProvisioningService(
            Options.Create(new SqsAsyncResponseOptions { WorkerQueue = $"{name}-jobs", ResponseQueue = $"{name}-responses", CreateQueues = true }),
            client,
            new WarningLog<SqsQueueProvisioningService>());
        try
        {
            // The second time every queue exists.
            for (var start = 0; start < 2; start++)
            {
                await provisioning.StartAsync(CancellationToken.None).WaitAsync(Patience);
                Assert.Equal("1209600", await RetentionAsync($"{name}-jobs-dlq"));
                Assert.Equal("86400", await RetentionAsync($"{name}-responses-dlq"));
            }

            Assert.Contains("maxReceiveCount", await client.GetRedrivePolicyAsync(await UrlAsync($"{name}-jobs")), StringComparison.Ordinal);
            Assert.Null(await client.GetRedrivePolicyAsync(await UrlAsync($"{name}-jobs-dlq")));
        }
        finally
        {
            foreach (var suffix in (string[])["jobs", "jobs-dlq", "responses", "responses-dlq"])
                await sdk.DeleteQueueAsync(await UrlAsync($"{name}-{suffix}"));
        }

        async Task<string> UrlAsync(string queue) => (await sdk.GetQueueUrlAsync(queue)).QueueUrl;

        async Task<string> RetentionAsync(string queue)
            => (await sdk.GetQueueAttributesAsync(await UrlAsync(queue), [QueueAttributeName.MessageRetentionPeriod])).Attributes[QueueAttributeName.MessageRetentionPeriod];
    }

    [Theory]
    [InlineData(null, "has no redrive policy")]
    [InlineData(2, "after 2 receive(s)")]
    [InlineData(5, null)]
    public async Task Sqs_ASubscriberSaysHowItsQueueBoundsRedelivery(int? maxReceiveCount, string? expected)
    {
        await using var queue = await SqsQueue.CreateAsync(fixture);
        await using var deadLetters = await SqsQueue.CreateAsync(fixture);
        if (maxReceiveCount is { } most)
            await queue.RedriveToAsync(deadLetters, most);
        var log = new WarningLog<SqsWorkerSubscriber>();
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscriber = new SqsWorkerSubscriber(
            Options.Create(new SqsAsyncResponseOptions { WorkerQueue = queue.Url }),
            queue.Adapter,
            new DelegateIngress(_ =>
            {
                ran.TrySetResult();
                return Task.CompletedTask;
            }),
            log);

        await subscriber.StartAsync(CancellationToken.None);
        await queue.SendAsync("job");
        await ran.Task.WaitAsync(Patience);
        if (expected is not null)
            await UntilAsync(() => log.Warnings.Any(warning => warning.Contains(expected, StringComparison.Ordinal)), () => $"nothing says so: {string.Join(" | ", log.Warnings)}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
        Assert.Equal(expected is null ? 0 : 1, log.Warnings.Count(warning => warning.Contains("redrive policy", StringComparison.Ordinal) || warning.Contains("receive(s)", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task ServiceBus_TheEngineIsToldWhenAMessageEnds()
    {
        await using var queue = await ServiceBusQueue.CreateAsync(fixture);
        var ends = new ConcurrentQueue<DateTime?>();
        var log = new WarningLog<AzureServiceBusWorkerSubscriber>();
        using var subscriber = queue.CreateWorker(
            _ =>
            {
                ends.Enqueue(DeliverySlot.Current!.MessageEndsUtc);
                return Task.CompletedTask;
            },
            log);
        var sent = DateTime.UtcNow;
        await queue.SendAsync("job", TimeSpan.FromMinutes(10));

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => !ends.IsEmpty, "the job does not run");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);

        // By the clock of the emulator, which runs on this machine.
        Assert.InRange(Assert.Single(ends)!.Value - sent, TimeSpan.FromMinutes(9), TimeSpan.FromMinutes(11));
        Assert.Single(log.Warnings, warning => warning.Contains("DefaultMessageTimeToLive", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ServiceBus_AWorkerWhoseHostStops_UsesUpNoDeliveryOfWhatArrives()
    {
        // Its own stop comes last. Until then it asks for nothing more, but the link of its last receive is open and has
        // credit left. Service Bus hands to it what arrives, and the client library releases that at once.
        await using var queue = await ServiceBusQueue.CreateAsync(fixture);
        var lifetime = new MatrixHostLifetime();
        var states = new SubscriberStates();
        using var subscriber = queue.CreateWorker(places: 16, lifetime, states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => states.All is [{ Condition: SubscriberCondition.Receiving }], "the worker receives nothing");
        lifetime.StopApplication();
        await UntilAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], "the worker goes on receiving");
        await queue.SendAsync("job");
        await Task.Delay(TimeSpan.FromSeconds(2)); // for whatever becomes of it there

        Assert.Equal(1, await queue.TakeAndCountDeliveriesAsync(TimeSpan.FromSeconds(10)));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
    }

    [Fact]
    public async Task PubSub_AJobWhoseDependencyIsAwayForThreeSeconds_KeepsItsAttempts()
    {
        // Five deliveries, and no RetryPolicy: Pub/Sub delivers a NACKed message again at once. The application runs jobs
        // only, so it names no subscription for responses.
        var suffix = Guid.NewGuid().ToString("N");
        var topic = TopicName.FromProjectTopic(fixture.PubSubProjectId, $"r71-{suffix}");
        var deadLetterTopic = TopicName.FromProjectTopic(fixture.PubSubProjectId, $"r71-{suffix}-dead");
        var subscription = SubscriptionName.FromProjectSubscription(fixture.PubSubProjectId, $"r71-{suffix}");
        var deadLetters = SubscriptionName.FromProjectSubscription(fixture.PubSubProjectId, $"r71-{suffix}-dead");
        var topics = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
        var subscriptions = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
        await topics.CreateTopicAsync(topic);
        await topics.CreateTopicAsync(deadLetterTopic);
        await subscriptions.CreateSubscriptionAsync(new Subscription { SubscriptionName = deadLetters, TopicAsTopicName = deadLetterTopic, AckDeadlineSeconds = 60 });
        await subscriptions.CreateSubscriptionAsync(new Subscription
        {
            SubscriptionName = subscription,
            TopicAsTopicName = topic,
            AckDeadlineSeconds = 60,
            DeadLetterPolicy = new DeadLetterPolicy { DeadLetterTopic = deadLetterTopic.ToString(), MaxDeliveryAttempts = 5 }
        });
        try
        {
            await topics.PublishAsync(topic, [new PubsubMessage { Data = ByteString.CopyFromUtf8("job") }]);
            var away = new Stopwatch(); // from the first attempt on, however long the host takes to start
            var attempts = 0;
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<IAsyncResponseIngress>(new DelegateIngress(_ =>
            {
                Interlocked.Increment(ref attempts);
                away.Start();
                if (away.Elapsed < TimeSpan.FromSeconds(3))
                    return Task.FromException(new IOException("the dependency is away"));

                done.TrySetResult();
                return Task.CompletedTask;
            }));
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows()
                .WithGooglePubSubTransport(options =>
                {
                    options.ProjectId = topic.ProjectId;
                    options.WorkerTopicId = topic.TopicId;
                    options.WorkerSubscriptionId = subscription.SubscriptionId;
                });
            await using var provider = services.BuildServiceProvider();
            var hosted = provider.GetServices<IHostedService>().ToArray();
            foreach (var service in hosted)
                await service.StartAsync(CancellationToken.None);
            await Task.WhenAny(done.Task, Task.Delay(TimeSpan.FromSeconds(25)));
            foreach (var service in Enumerable.Reverse(hosted))
                await service.StopAsync(CancellationToken.None).WaitAsync(Patience);
            Assert.True(done.Task.IsCompleted, $"{attempts} attempts are used up, and the job has not run");
            Assert.InRange(attempts, 2, 3);
            Assert.False(await HasDeadLetterAsync(), "the job has run, and is in the dead-letter topic as well");
        }
        finally
        {
            await subscriptions.DeleteSubscriptionAsync(subscription);
            await subscriptions.DeleteSubscriptionAsync(deadLetters);
            await topics.DeleteTopicAsync(topic);
            await topics.DeleteTopicAsync(deadLetterTopic);
        }

        async Task<bool> HasDeadLetterAsync()
        {
            try
            {
                using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                return (await subscriptions.PullAsync(deadLetters, maxMessages: 1, limit.Token)).ReceivedMessages.Count > 0;
            }
            catch (RpcException ex) when (ex.StatusCode is StatusCode.Cancelled or StatusCode.DeadlineExceeded)
            {
                return false;
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // it has come along with the first one
    public async Task PubSub_ACallbackThatWaitsForItsOwnId_GetsTheNextResponseToIt(bool isThereAlready)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var topic = TopicName.FromProjectTopic(fixture.PubSubProjectId, $"r71-{suffix}");
        var subscription = SubscriptionName.FromProjectSubscription(fixture.PubSubProjectId, $"r71-{suffix}");
        var topics = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
        var subscriptions = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
        await topics.CreateTopicAsync(topic);
        await subscriptions.CreateSubscriptionAsync(new Subscription { SubscriptionName = subscription, TopicAsTopicName = topic, AckDeadlineSeconds = 60 });
        try
        {
            await using var host = new Round71OrdersHost(services => services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows()
                .WithGooglePubSubTransport(options =>
                {
                    options.ProjectId = topic.ProjectId;
                    options.WorkerTopicId = "unused";
                    options.ResponseSubscriptionId = subscription.SubscriptionId;
                }))
            {
                Send = id => topics.PublishAsync(topic, [new PubsubMessage { Data = ByteString.CopyFromUtf8(Round71OrdersHost.Answer), Attributes = { ["correlationId"] = id } }])
            };
            host.OnGoOn = static (process, id) => process.ReattachAsync(id);
            await host.RegisterAsync("order");

            await host.Send("order");
            if (isThereAlready)
                await host.Send("order");
            await host.StartAsync();
            if (!isThereAlready)
            {
                await host.UntilSomebodyWaitsAsync("order");
                await host.Send("order");
            }

            await UntilAsync(() => !host.Ended.IsEmpty, () => $"{host.Begun.Count} callback(s) called, and the answer waits for the callback that waits for it");
            Assert.Equal(["order"], host.Begun);
        }
        finally
        {
            await subscriptions.DeleteSubscriptionAsync(subscription);
            await topics.DeleteTopicAsync(topic);
        }
    }

    // ---------------------------------------------------------------- helpers

    private static Task UntilAsync(Func<bool> condition, string otherwise) => UntilAsync(() => Task.FromResult(condition()), () => otherwise);

    private static Task UntilAsync(Func<bool> condition, Func<string> otherwise) => UntilAsync(() => Task.FromResult(condition()), otherwise);

    private static Task UntilAsync(Func<Task<bool>> condition, string otherwise) => UntilAsync(condition, () => otherwise);

    private static async Task UntilAsync(Func<Task<bool>> condition, Func<string> otherwise)
    {
        var clock = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(clock.Elapsed < Patience, otherwise());
            await Task.Delay(50);
        }
    }

    /// <summary>A queue with nobody else on it.</summary>
    private interface ITestQueue : IAsyncDisposable
    {
        BackgroundService CreateWorker(Func<string, Task> handle);

        Task SendAsync(string body);

        /// <summary>Takes one message out, as another consumer; <c>null</c> when none comes in time.</summary>
        Task<string?> TakeAsync(TimeSpan within);
    }

    private sealed class SqsQueue(AmazonSQSClient sdk, string url) : ITestQueue
    {
        public string Url => url;

        public SqsClientAdapter Adapter { get; } = new(sdk, ownsClient: false);

        public static AmazonSQSClient Client(string serviceUrl)
            => new(new BasicAWSCredentials("test", "test"), new AmazonSQSConfig { ServiceURL = serviceUrl, AuthenticationRegion = "us-east-1" });

        public static async Task<SqsQueue> CreateAsync(MatrixCloudLightFixture fixture)
        {
            var sdk = Client(fixture.LocalStackServiceUrl);
            return new SqsQueue(sdk, (await sdk.CreateQueueAsync($"r71-{Guid.NewGuid():N}")).QueueUrl);
        }

        public BackgroundService CreateWorker(Func<string, Task> handle)
        {
            var options = new SqsAsyncResponseOptions { WorkerQueue = url };
            options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromMinutes(5);
            return new SqsWorkerSubscriber(Options.Create(options), Adapter, new DelegateIngress(handle), new WarningLog<SqsWorkerSubscriber>());
        }

        public Task SendAsync(string body) => sdk.SendMessageAsync(url, body);

        public async Task<string?> TakeAsync(TimeSpan within)
        {
            var response = await sdk.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = url, MaxNumberOfMessages = 1, WaitTimeSeconds = (int)within.TotalSeconds });
            if (response.Messages is not [var message])
                return null;

            await sdk.DeleteMessageAsync(url, message.ReceiptHandle);
            return message.Body;
        }

        /// <summary>How many messages there are, those that somebody holds included.</summary>
        public async Task<int> CountAsync()
        {
            var attributes = await sdk.GetQueueAttributesAsync(url, [QueueAttributeName.ApproximateNumberOfMessages, QueueAttributeName.ApproximateNumberOfMessagesNotVisible]);
            return attributes.ApproximateNumberOfMessages + attributes.ApproximateNumberOfMessagesNotVisible;
        }

        public async Task RedriveToAsync(SqsQueue deadLetters, int maxReceiveCount)
        {
            var arn = (await sdk.GetQueueAttributesAsync(deadLetters.Url, [QueueAttributeName.QueueArn])).QueueARN;
            await sdk.SetQueueAttributesAsync(url, new Dictionary<string, string>
            {
                [QueueAttributeName.RedrivePolicy] = $$"""{"deadLetterTargetArn":"{{arn}}","maxReceiveCount":"{{maxReceiveCount}}"}"""
            });
        }

        public async ValueTask DisposeAsync()
        {
            await sdk.DeleteQueueAsync(url);
            sdk.Dispose();
        }
    }

    private sealed class ServiceBusQueue(ServiceBusClient client, string connectionString) : ITestQueue
    {
        public static async Task<ServiceBusQueue> CreateAsync(MatrixCloudLightFixture fixture)
        {
            var queue = new ServiceBusQueue(new ServiceBusClient(fixture.AzureServiceBusConnectionString), fixture.AzureServiceBusConnectionString!);
            await queue.DrainAsync();
            return queue;
        }

        public BackgroundService CreateWorker(Func<string, Task> handle) => CreateWorker(handle, new WarningLog<AzureServiceBusWorkerSubscriber>());

        /// <summary>A worker with many places in a host of its own.</summary>
        public BackgroundService CreateWorker(int places, IHostApplicationLifetime lifetime, SubscriberStates states)
        {
            var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = WorkerQueue };
            options.WorkerSubscriber.MaxConcurrency = places;
            return new AzureServiceBusWorkerSubscriber(
                Options.Create(options),
                new AzureServiceBusClientAdapter(client, ownsClient: false),
                new DelegateIngress(static _ => Task.CompletedTask),
                new WarningLog<AzureServiceBusWorkerSubscriber>(),
                lifetime,
                states);
        }

        public BackgroundService CreateWorker(Func<string, Task> handle, WarningLog<AzureServiceBusWorkerSubscriber> log)
            => new AzureServiceBusWorkerSubscriber(
                Options.Create(new AzureServiceBusAsyncResponseOptions { WorkerQueue = WorkerQueue }),
                new AzureServiceBusClientAdapter(client, ownsClient: false),
                new DelegateIngress(handle),
                log);

        public Task SendAsync(string body) => SendAsync(body, timeToLive: null);

        public async Task SendAsync(string body, TimeSpan? timeToLive)
        {
            await using var sender = client.CreateSender(WorkerQueue);
            var message = new ServiceBusMessage(body);
            if (timeToLive is { } limit)
                message.TimeToLive = limit;
            await sender.SendMessageAsync(message);
        }

        public async Task<string?> TakeAsync(TimeSpan within)
        {
            await using var receiver = client.CreateReceiver(WorkerQueue, new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
            return (await receiver.ReceiveMessageAsync(within))?.Body.ToString();
        }

        /// <summary>Takes a message as another replica would, and returns how often it has been delivered, this time included.</summary>
        public async Task<int?> TakeAndCountDeliveriesAsync(TimeSpan within)
        {
            await using var replica = new ServiceBusClient(connectionString);
            await using var receiver = replica.CreateReceiver(WorkerQueue);
            if (await receiver.ReceiveMessageAsync(within) is not { } message)
                return null;

            await receiver.CompleteMessageAsync(message);
            return message.DeliveryCount;
        }

        private async Task DrainAsync()
        {
            foreach (var subQueue in (SubQueue[])[SubQueue.None, SubQueue.DeadLetter])
            {
                await using var receiver = client.CreateReceiver(
                    WorkerQueue,
                    new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete, SubQueue = subQueue });
                while (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1)) is not null)
                {
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await DrainAsync();
            await client.DisposeAsync();
        }
    }

    private sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handle(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>Collects what is logged as a warning.</summary>
    private sealed class WarningLog<T> : ILogger<T>
    {
        private readonly ConcurrentQueue<string> _warnings = new();

        public string[] Warnings => [.. _warnings];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                _warnings.Enqueue(formatter(state, exception));
        }
    }
}
