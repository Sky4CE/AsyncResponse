using Amazon.Runtime;
using Amazon.SQS;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Many deliveries open at once on one SQS or Azure Service Bus subscriber, and a Google Pub/Sub publish
/// that nobody answers, with the real client libraries: only they show that a broker goes on handing out
/// messages while others stay unsettled, that a message taken before a lost connection is still renewed and
/// settled after it, and that a publish the client library keeps does not keep its caller.
/// </summary>
[Collection(MatrixCloudLightCollection.Name)]
[Trait(Batches.Trait, Batches.MatrixCloudLight)]
public sealed class Round70CloudIntegrationTests(MatrixCloudLightFixture fixture)
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(40);

    /// <summary>
    /// The emulator takes its queues from a file, so a test cannot create its own. The matrix cells lease the
    /// pairs from 00 upwards; the last one is left to the classes that need no cell.
    /// </summary>
    private const string WorkerQueue = "arm-asb-worker-07";

    private const string ResponseQueue = "arm-asb-response-07";

    [Theory]
    [InlineData(MatrixTransport.Sqs)]
    [InlineData(MatrixTransport.AzureServiceBus)]
    public async Task AFlowThatWaitsForItsAnswer_LetsTheJobThatHasItRun(MatrixTransport transport)
    {
        // One replica at the default options, which works on one job at a time.
        var asked = new AskedFor();
        await using var harness = await MatrixHarness.CreateAsync(
            new MatrixCell(MatrixChannel.InMemory, transport, MatrixStore.InMemory),
            fixture.Backends,
            services =>
            {
                services.AddSingleton(asked);
                services.AddTransient<IAnswers, Answers>();
            },
            configureRegistration: builder => builder.WithDurableFlow<AskingFlow, string>());

        var flowId = await harness.Flows.StartAsync<AskingFlow, string>("input", $"r70-{Guid.NewGuid():N}");
        var id = await asked.Id.Task.WaitAsync(Patience);
        await harness.Provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IAnswers>(answers => answers.AnswerAsync(id));

        FlowRunStatus? status = null;
        var clock = Stopwatch.StartNew();
        while (status is not FlowRunStatus.Succeeded && clock.Elapsed < Patience)
        {
            await Task.Delay(100);
            status = (await harness.FlowStore.LoadAsync(flowId))?.Status;
        }

        Assert.True(status is FlowRunStatus.Succeeded, $"the flow waits for an answer that the next job of its own replica has, and that job never runs; {harness.Diagnostics.Summary()}");
    }

    [Theory]
    [InlineData(MatrixTransport.Sqs)]
    [InlineData(MatrixTransport.AzureServiceBus)]
    public async Task AMessageThatComesAgain_IsToldApartFromANewOne(MatrixTransport transport)
    {
        // By the broker's own count. On SQS the message comes back because nobody renews its visibility while its
        // flow waits, and to the same subscriber; on Service Bus because its first attempt fails.
        var told = new ConcurrentQueue<bool>();
        var again = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = 0;
        var ingress = new DelegateIngress(async _ =>
        {
            var slot = DeliverySlot.Current!;
            told.Enqueue(slot.IsRedelivery);
            if (told.Count > 1)
            {
                again.TrySetResult();
            }
            else if (transport is MatrixTransport.Sqs)
            {
                // What the flow engine does around an in-process wait.
                slot.Leave();
                await again.Task;
                await slot.ReturnAsync(CancellationToken.None);
            }
            else
            {
                throw new InvalidOperationException("the first attempt fails");
            }

            Interlocked.Increment(ref ended);
        });

        await using var resources = new Resources();
        BackgroundService subscriber;
        if (transport is MatrixTransport.Sqs)
        {
            var sdk = resources.Add(new AmazonSQSClient(
                new BasicAWSCredentials("test", "test"),
                new AmazonSQSConfig { ServiceURL = fixture.LocalStackServiceUrl, AuthenticationRegion = "us-east-1" }));
            var queueUrl = (await sdk.CreateQueueAsync($"r70-{Guid.NewGuid():N}")).QueueUrl;
            resources.OnDispose(() => sdk.DeleteQueueAsync(queueUrl));
            await sdk.SendMessageAsync(queueUrl, "wake-up");
            var options = new SqsAsyncResponseOptions { WorkerQueue = queueUrl };
            options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromSeconds(3);
            subscriber = new SqsWorkerSubscriber(
                Options.Create(options),
                new SqsClientAdapter(sdk, ownsClient: false),
                ingress,
                NullLogger<SqsWorkerSubscriber>.Instance);
        }
        else
        {
            var client = new ServiceBusClient(fixture.AzureServiceBusConnectionString);
            resources.OnDispose(() => client.DisposeAsync().AsTask());
            await DrainAsync(client, WorkerQueue);
            resources.OnDispose(() => DrainAsync(client, WorkerQueue));
            await SendAsync(client, WorkerQueue, "wake-up");
            var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = WorkerQueue };
            options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
            subscriber = new AzureServiceBusWorkerSubscriber(
                Options.Create(options),
                new AzureServiceBusClientAdapter(client, ownsClient: false),
                ingress,
                NullLogger<AzureServiceBusWorkerSubscriber>.Instance);
        }

        using (subscriber)
        {
            await subscriber.StartAsync(CancellationToken.None);
            try
            {
                var expected = transport is MatrixTransport.Sqs ? 2 : 1;
                await UntilAsync(() => Volatile.Read(ref ended) == expected, () => $"the message has been delivered {told.Count} time(s), and does not come back to the subscriber that has it");
            }
            finally
            {
                again.TrySetResult();
                await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
            }
        }

        Assert.Equal([false, true], told);
    }

    [Fact]
    public async Task ServiceBus_AFlowThatWaitsThroughALostConnection_StillSettlesItsMessage()
    {
        // The message was taken on a link that is gone by the time the flow ends.
        var connectionString = fixture.AzureServiceBusConnectionString!;
        await using var direct = new ServiceBusClient(connectionString);
        await DrainAsync(direct, WorkerQueue);
        var endpoint = new Uri(connectionString.Split(';').Single(part => part.StartsWith("Endpoint=", StringComparison.Ordinal))["Endpoint=".Length..]);
        await using var proxy = new FaultProxy(endpoint.Host, endpoint.Port);
        await using var client = new ServiceBusClient(connectionString.Replace($"{endpoint.Host}:{endpoint.Port}", $"{proxy.Host}:{proxy.Port}", StringComparison.Ordinal));

        var steps = new ConcurrentQueue<string>();
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new AzureServiceBusAsyncResponseOptions { WorkerQueue = WorkerQueue };
        options.WorkerSubscriber.LockRenewalInterval = TimeSpan.FromSeconds(2);
        using var subscriber = new AzureServiceBusWorkerSubscriber(
            Options.Create(options),
            new AzureServiceBusClientAdapter(client, ownsClient: false),
            new DelegateIngress(async body =>
            {
                steps.Enqueue($"{body} starts");
                if (body == "flow")
                {
                    // What the flow engine does around an in-process wait.
                    var slot = DeliverySlot.Current;
                    slot?.Leave();
                    await answer.Task;
                    if (slot is not null)
                        await slot.ReturnAsync(CancellationToken.None);
                }

                steps.Enqueue($"{body} ends");
            }),
            NullLogger<AzureServiceBusWorkerSubscriber>.Instance);

        await SendAsync(direct, WorkerQueue, "flow");
        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => steps.Contains("flow starts"), "the first message is not received");
        proxy.Cut();
        await Task.Delay(TimeSpan.FromSeconds(3)); // long enough for a receive and a renewal to fail
        proxy.Restore();
        await SendAsync(direct, WorkerQueue, "job");
        await UntilAsync(() => steps.Contains("job ends"), "nothing is received after the lost connection, or nothing while a flow waits");
        answer.SetResult();
        await UntilAsync(() => steps.Contains("flow ends"), "the flow does not go on");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);

        Assert.Equal(["flow starts", "job starts", "job ends", "flow ends"], steps);

        // A peek also sees a message that is only locked, which one that could not be completed would be.
        await using var receiver = direct.CreateReceiver(WorkerQueue);
        var left = await receiver.PeekMessageAsync();
        Assert.True(left is null, $"the message '{left?.Body}' was not completed (delivery count {left?.DeliveryCount})");
    }

    [Theory]
    [InlineData(MatrixTransport.Sqs)]
    [InlineData(MatrixTransport.AzureServiceBus)]
    public async Task ResponsesToDifferentWaits_AreHandledSideBySide(MatrixTransport transport)
    {
        // Each one waits for all the others, as a response waits for a busy waiter's confirmation.
        const int responses = 12;
        var started = 0;
        var ended = 0;
        var allRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new DelegateIngress(async _ =>
        {
            if (Interlocked.Increment(ref started) == responses)
                allRun.SetResult();
            await allRun.Task;
            Interlocked.Increment(ref ended);
        });
        var bodies = Enumerable.Range(0, responses).Select(i => $$"""{"CorrelationId":"r70-{{i}}"}""").ToArray();

        await using var resources = new Resources();
        BackgroundService subscriber;
        if (transport is MatrixTransport.Sqs)
        {
            var sdk = resources.Add(new AmazonSQSClient(
                new BasicAWSCredentials("test", "test"),
                new AmazonSQSConfig { ServiceURL = fixture.LocalStackServiceUrl, AuthenticationRegion = "us-east-1" }));
            var queueUrl = (await sdk.CreateQueueAsync($"r70-{Guid.NewGuid():N}")).QueueUrl;
            resources.OnDispose(() => sdk.DeleteQueueAsync(queueUrl));
            foreach (var body in bodies)
                await sdk.SendMessageAsync(queueUrl, body);
            subscriber = new SqsResponseIngressSubscriber(
                Options.Create(new SqsAsyncResponseOptions { ResponseQueue = queueUrl }),
                new SqsClientAdapter(sdk, ownsClient: false),
                ingress,
                NullLogger<SqsResponseIngressSubscriber>.Instance);
        }
        else
        {
            var client = new ServiceBusClient(fixture.AzureServiceBusConnectionString);
            resources.OnDispose(() => client.DisposeAsync().AsTask());
            await DrainAsync(client, ResponseQueue);
            resources.OnDispose(() => DrainAsync(client, ResponseQueue));
            await SendAsync(client, ResponseQueue, bodies);
            subscriber = new AzureServiceBusResponseIngressSubscriber(
                Options.Create(new AzureServiceBusAsyncResponseOptions { ResponseQueue = ResponseQueue }),
                new AzureServiceBusClientAdapter(client, ownsClient: false),
                ingress,
                NullLogger<AzureServiceBusResponseIngressSubscriber>.Instance);
        }

        using (subscriber)
        {
            await subscriber.StartAsync(CancellationToken.None);
            try
            {
                await UntilAsync(() => Volatile.Read(ref ended) == responses, () => $"{Volatile.Read(ref started)} of {responses} responses are handled at once");
            }
            finally
            {
                allRun.TrySetResult();
                await subscriber.StopAsync(CancellationToken.None).WaitAsync(Patience);
            }
        }

        Assert.Equal(responses, started);
    }

    [Fact]
    public async Task PubSub_APublishThatGetsNoAnswer_EndsWithinItsLimit_AndTheNextOneGoesThroughOnceTheConnectionIsBack()
    {
        const string variable = "PUBSUB_EMULATOR_HOST";
        var emulator = Environment.GetEnvironmentVariable(variable)!;
        var at = emulator.LastIndexOf(':');
        await using var proxy = new FaultProxy(emulator[..at], int.Parse(emulator[(at + 1)..]));
        var topic = TopicName.FromProjectTopic(fixture.PubSubProjectId, $"r70-{Guid.NewGuid():N}");
        var admin = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync();
        await admin.CreateTopicAsync(topic);
        var options = new GooglePubSubAsyncResponseOptions
        {
            ProjectId = topic.ProjectId,
            WorkerTopicId = topic.TopicId,
            PublishTimeout = TimeSpan.FromSeconds(3)
        };
        try
        {
            await using var transport = new GooglePubSubWorkerTransport(Options.Create(options));

            // The client library knows no other way to an emulator, and reads the variable as it builds the client.
            Environment.SetEnvironmentVariable(variable, $"{proxy.Host}:{proxy.Port}");
            try
            {
                await transport.PublishAsync(Job("before")).WaitAsync(Patience);
            }
            finally
            {
                Environment.SetEnvironmentVariable(variable, emulator);
            }

            proxy.Freeze();
            var clock = Stopwatch.StartNew();
            var publishes = Enumerable.Range(0, 5).Select(i => transport.PublishAsync(Job($"silent-{i}"))).ToArray();
            foreach (var publish in publishes)
            {
                var failure = await Assert.ThrowsAsync<TimeoutException>(() => publish.WaitAsync(Patience));
                Assert.Contains("may have been accepted", failure.Message, StringComparison.Ordinal);
            }

            Assert.True(clock.Elapsed < 4 * options.PublishTimeout, $"the publishes took {clock.Elapsed}");

            proxy.Cut(); // whoever kept the silent connection drops it at last
            proxy.Restore();
            Exception? refused;
            do
            {
                refused = await Record.ExceptionAsync(() => transport.PublishAsync(Job("after")).WaitAsync(Patience));
            }
            while (refused is not null && clock.Elapsed < Patience);

            Assert.Null(refused);
        }
        finally
        {
            await admin.DeleteTopicAsync(topic);
        }
    }

    // ---------------------------------------------------------------- helpers

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Text { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>The correlation id of the one request under test.</summary>
    public sealed class AskedFor
    {
        public TaskCompletionSource<string> Id { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class AskingFlow(AskedFor asked) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
            => await flow.AwaitStepAsync<Answer>("ask", id =>
            {
                asked.Id.TrySetResult(id);
                return Task.CompletedTask;
            });
    }

    public interface IAnswers
    {
        Task AnswerAsync(string correlationId);
    }

    public sealed class Answers(IAsyncResponsePublisher publisher) : IAnswers
    {
        public Task AnswerAsync(string correlationId) => publisher.SetResponse(new Answer { Text = "yes" }, correlationId);
    }

    private static WorkerJobEnvelope Job(string correlationId)
        => new()
        {
            CorrelationId = correlationId,
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "Service", MethodName = "Method", Params = [] }
        };

    private static async Task SendAsync(ServiceBusClient client, string queue, params string[] bodies)
    {
        await using var sender = client.CreateSender(queue);
        foreach (var body in bodies)
            await sender.SendMessageAsync(new ServiceBusMessage(body));
    }

    private static async Task DrainAsync(ServiceBusClient client, string queue)
    {
        foreach (var subQueue in (SubQueue[])[SubQueue.None, SubQueue.DeadLetter])
        {
            await using var receiver = client.CreateReceiver(
                queue,
                new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete, SubQueue = subQueue });
            while (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1)) is not null)
            {
            }
        }
    }

    private static Task UntilAsync(Func<bool> condition, string otherwise) => UntilAsync(condition, () => otherwise);

    private static async Task UntilAsync(Func<bool> condition, Func<string> otherwise)
    {
        var clock = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(clock.Elapsed < Patience, otherwise());
            await Task.Delay(50);
        }
    }

    private sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handle(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>What a test opened, closed in the opposite order.</summary>
    private sealed class Resources : IAsyncDisposable
    {
        private readonly Stack<Func<Task>> _open = new();

        public T Add<T>(T resource)
            where T : IDisposable
        {
            _open.Push(() =>
            {
                resource.Dispose();
                return Task.CompletedTask;
            });
            return resource;
        }

        public void OnDispose(Func<Task> close) => _open.Push(close);

        public async ValueTask DisposeAsync()
        {
            while (_open.TryPop(out var close))
                await close();
        }
    }
}
