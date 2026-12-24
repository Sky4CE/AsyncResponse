using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The Kafka transport against a real broker: responses that wait for their waiter while others are handled, what a
/// change of replicas does to the ones that wait in process, and a job whose dependency is away for some seconds.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round70KafkaIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private const int Partitions = 8;
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task ResponsesOfAllPartitions_AreHandledSideBySide_AndInOrderWithinOne()
    {
        // The first response of every partition is confirmed only once all of them are being handled. With a poll
        // thread that waits for each of them in turn, that is never the case.
        const int perPartition = 6;
        var options = NewOptions(NewId("r70-side"), "one");
        options.ResponseSubscriber.DetachHandlerAfter = TimeSpan.FromMinutes(2);
        var topic = new KafkaTransportTopicSchema(options).ResponseTopic;
        await CreateTopicAsync(options, topic);
        await WriteAsync(topic, perPartition);
        var running = 0;
        var allRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<(int Partition, int Number)>();
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = NewResponseSubscriber(options, producer, async response =>
        {
            if (response.Number == 0)
            {
                if (Interlocked.Increment(ref running) == Partitions)
                    allRun.TrySetResult();
                await allRun.Task;
            }

            handled.Enqueue(response);
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await PollUntilAsync(() => handled.Count == Partitions * perPartition, "not every response was handled");
        }
        finally
        {
            allRun.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        Assert.All(handled.GroupBy(response => response.Partition), partition => Assert.Equal(Enumerable.Range(0, perPartition), partition.Select(response => response.Number)));
        Assert.Equal(Partitions * perPartition, await CommittedAsync(options.ResponseConsumerGroup, topic));
    }

    [Fact]
    public async Task ResponsesThatWaitInAReplica_AreHandledElsewhere_WhenItsPartitionsMoveOrItStops()
    {
        // Slow confirmations: dozens of responses wait in the first replica behind the ones it is handling. Another
        // one joins, and then the first one stops. Whatever was not settled belongs to the partition's next owner.
        const int perPartition = 60;
        var prefix = NewId("r70-move");
        var first = NewOptions(prefix, $"aa-{prefix}");
        var second = NewOptions(prefix, $"zz-{prefix}");
        var topic = new KafkaTransportTopicSchema(first).ResponseTopic;
        await CreateTopicAsync(first, topic);
        await WriteAsync(topic, perPartition);
        var handled = new ConcurrentQueue<(string Replica, int Partition, int Number)>();
        using var producer = new KafkaProducerClientAdapter(first);

        KafkaResponseIngressSubscriber NewReplica(string name, KafkaAsyncResponseTransportOptions options)
            => NewResponseSubscriber(options, producer, async response =>
            {
                await Task.Delay(150);
                handled.Enqueue((name, response.Partition, response.Number));
            });

        using var a = NewReplica("a", first);
        using var b = NewReplica("b", second);
        try
        {
            await a.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => handled.Count >= 2 * Partitions, "the first replica never got its partitions");
            await b.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => handled.Any(response => response.Replica == "b"), "the second replica never got a partition");
            await a.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
            await PollUntilAsync(
                () => handled.Select(response => (response.Partition, response.Number)).Distinct().Count() == Partitions * perPartition,
                "a response was lost");
        }
        finally
        {
            await Task.WhenAll(a.StopAsync(CancellationToken.None), b.StopAsync(CancellationToken.None)).WaitAsync(HangGuard);
        }

        // At least once: a partition that moves may take the response that was being handled with it, once per move.
        Assert.InRange(handled.Count, Partitions * perPartition, (Partitions * perPartition) + (3 * Partitions));
        Assert.All(
            handled.GroupBy(response => (response.Replica, response.Partition), response => response.Number),
            numbers => Assert.Equal(numbers.Distinct().Order(), numbers.Distinct()));
        Assert.Equal(Partitions * perPartition, await CommittedAsync(first.ResponseConsumerGroup, topic));
    }

    [Fact]
    public async Task AJob_SurvivesFiveSecondsWithoutItsDependency_AtTheDefaults()
    {
        var options = NewOptions(NewId("r70-outage"), "one");
        options.DeadLetterEnabled = true;
        var topic = new KafkaTransportTopicSchema(options).WorkerTopic;
        await CreateTopicAsync(options, topic);
        await CreateTopicAsync(options, $"{topic}.deadletter");
        using var producer = new KafkaProducerClientAdapter(options);
        await producer.PublishAsync(topic, key: null, "job"u8.ToArray(), [], CancellationToken.None);
        var failingSince = TimeSpan.Zero;
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var attempts = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscriber = NewWorkerSubscriber(options, producer, _ =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
                failingSince = clock.Elapsed;
            if (clock.Elapsed - failingSince < TimeSpan.FromSeconds(5))
                return Task.FromException(new TimeoutException("the flow store refuses connections"));

            done.TrySetResult();
            return Task.CompletedTask;
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await PollUntilAsync(() => done.Task.IsCompleted, "the job was given up");
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        Assert.Equal(1, await CommittedAsync(options.WorkerConsumerGroup, topic));
        Assert.Equal(0, MessageCount($"{topic}.deadletter"));
    }

    [Fact]
    public async Task AJobThatWaitsForItsNextAttempt_IsRunByALiveReplica_WhileItsFirstOneIsStillStopping()
    {
        // The host of the first replica has begun to stop, and goes on doing so for as long as the test takes: the
        // worker subscriber is stopped last, after the web server's drain.
        var prefix = NewId("r70-stop");
        var stopping = NewOptions(prefix, $"aa-{prefix}");
        var live = NewOptions(prefix, $"zz-{prefix}");
        stopping.WorkerSubscriber.HandlerRetryBaseDelay = TimeSpan.FromMinutes(2);
        stopping.WorkerSubscriber.HandlerRetryMaxDelay = TimeSpan.FromMinutes(2);
        var topic = new KafkaTransportTopicSchema(stopping).WorkerTopic;
        await CreateTopicAsync(stopping, topic, partitions: 1);
        using var producer = new KafkaProducerClientAdapter(stopping);
        await producer.PublishAsync(topic, key: null, "job"u8.ToArray(), [], CancellationToken.None);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var takenOver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var host = new StoppingHost();
        using var first = NewWorkerSubscriber(
            stopping,
            producer,
            _ =>
            {
                failed.TrySetResult();
                return Task.FromException(new TimeoutException("the flow store refuses connections"));
            },
            host);
        using var second = NewWorkerSubscriber(live, producer, _ =>
        {
            takenOver.TrySetResult();
            return Task.CompletedTask;
        });
        try
        {
            await first.StartAsync(CancellationToken.None);
            await failed.Task.WaitAsync(HangGuard);
            await second.StartAsync(CancellationToken.None);

            host.StopApplication();

            await takenOver.Task.WaitAsync(HangGuard);
        }
        finally
        {
            await Task.WhenAll(first.StopAsync(CancellationToken.None), second.StopAsync(CancellationToken.None)).WaitAsync(HangGuard);
        }

        Assert.Equal(1, await CommittedAsync(live.WorkerConsumerGroup, topic));
    }

    // ---------- helpers ----------

    private KafkaAsyncResponseTransportOptions NewOptions(string prefix, string clientId) => new()
    {
        BootstrapServers = Fixture.KafkaBootstrapServers!,
        TopicPrefix = prefix,
        WorkerConsumerGroup = $"{prefix}-workers",
        ResponseConsumerGroup = $"{prefix}-responses",
        ClientId = clientId,
        CreateTopics = false,
        DeadLetterEnabled = false
    };

    private static Task CreateTopicAsync(KafkaAsyncResponseTransportOptions options, string topic, int partitions = Partitions)
        => new KafkaAdminClientAdapter(options).EnsureTopicsAsync([topic], partitions, replicationFactor: -1, CancellationToken.None);

    /// <summary>Writes the numbers from 0 on to every partition of the topic.</summary>
    private async Task WriteAsync(string topic, int perPartition)
    {
        using var raw = new ProducerBuilder<string?, byte[]>(new ProducerConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, EnableIdempotence = true }).Build();
        await Task.WhenAll(
            from number in Enumerable.Range(0, perPartition)
            from partition in Enumerable.Range(0, Partitions)
            select raw.ProduceAsync(
                new TopicPartition(topic, new Partition(partition)),
                new Message<string?, byte[]> { Value = Encoding.UTF8.GetBytes($"{partition}/{number}") }));
    }

    private static KafkaResponseIngressSubscriber NewResponseSubscriber(
        KafkaAsyncResponseTransportOptions options,
        IKafkaProducerClient producer,
        Func<(int Partition, int Number), Task> handle)
        => new(
            Options.Create(options),
            new KafkaConsumerClientFactory(options),
            producer,
            new KafkaAdminClientAdapter(options),
            new DelegateIngress(_ => Task.CompletedTask, response => handle((int.Parse(response.Split('/')[0]), int.Parse(response.Split('/')[1])))),
            NullLogger<KafkaResponseIngressSubscriber>.Instance);

    private static KafkaWorkerSubscriber NewWorkerSubscriber(
        KafkaAsyncResponseTransportOptions options,
        IKafkaProducerClient producer,
        Func<string, Task> handle,
        IHostApplicationLifetime? host = null)
        => new(
            Options.Create(options),
            new KafkaConsumerClientFactory(options),
            producer,
            new KafkaAdminClientAdapter(options),
            new DelegateIngress(handle, _ => Task.CompletedTask),
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);

    private static async Task PollUntilAsync(Func<bool> condition, string failure)
    {
        var reached = await PollAsync(() => Task.FromResult(condition()), done => done, HangGuard);
        Assert.True(reached, failure);
    }

    /// <summary>How many messages of the topic the group has committed, over all partitions.</summary>
    private Task<long> CommittedAsync(string group, string topic)
        => Task.Run(() =>
        {
            using var probe = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
            {
                BootstrapServers = Fixture.KafkaBootstrapServers!,
                GroupId = group,
                EnableAutoCommit = false
            }).Build();
            var partitions = Describe(topic).Partitions.Select(partition => new TopicPartition(topic, new Partition(partition.PartitionId)));
            return probe.Committed(partitions, TimeSpan.FromSeconds(10)).Sum(committed => Math.Max(0, committed.Offset.Value));
        });

    private long MessageCount(string topic)
    {
        using var consumer = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Fixture.KafkaBootstrapServers!,
            GroupId = NewId("count"),
            EnableAutoCommit = false
        }).Build();
        return Describe(topic).Partitions.Sum(partition => consumer.QueryWatermarkOffsets(new TopicPartition(topic, new Partition(partition.PartitionId)), TimeSpan.FromSeconds(10)).High.Value);
    }

    private TopicMetadata Describe(string topic)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, AllowAutoCreateTopics = false }).Build();
        return admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Single();
    }

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string, Task> handleResponse) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>A host that has begun to stop, and whose services have not been stopped yet.</summary>
    private sealed class StoppingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;

        public CancellationToken ApplicationStopping => _stopping.Token;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose() => _stopping.Dispose();
    }
}
