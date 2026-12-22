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
/// Round 68: replicas of one deploy that stop together, against a real broker. A stopping replica
/// pauses its whole assignment on every poll and starts nothing it consumes. What a fake cannot show
/// is that the real client still hands a partition back FETCHING to it after an eager rebalance.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round68KafkaIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture)
{
    [Fact]
    public async Task AckAfterHandler_WhenAnIdleReplicaLeavesFirst_AStoppingReplicaStillCommitsTheJobItFinishes()
    {
        // The idle replica leaves the group at ApplicationStopping, and the eager protocol takes the
        // partition from the busy one and hands it straight back. The first message after that tells
        // that nobody has committed past the running job. Red before the fix: the partition was paused
        // again before that message arrived, the finished job's offset was dropped, and the job would
        // have run again after the deploy (nothing committed).
        var prefix = NewId("r68-leave");
        // The range assignor orders members by member id, client id first: the busy replica holds the
        // topic's one partition and gets it straight back from every rebalance.
        var busyOptions = NewOptions(prefix, clientId: $"aa-{prefix}");
        var idleOptions = NewOptions(prefix, clientId: $"zz-{prefix}");
        var topic = new KafkaTransportTopicSchema(busyOptions).WorkerTopic;
        await new KafkaAdminClientAdapter(busyOptions).EnsureTopicsAsync([topic], numPartitions: 1, replicationFactor: -1, CancellationToken.None);
        using var producer = new KafkaProducerClientAdapter(busyOptions);
        await producer.PublishAsync(topic, key: null, Encoding.UTF8.GetBytes("m0"), [], CancellationToken.None);
        await producer.PublishAsync(topic, key: null, Encoding.UTF8.GetBytes("m1"), [], CancellationToken.None);

        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new ConcurrentQueue<string>();
        var ingress = new DelegateIngress(async job =>
        {
            started.Enqueue(job);
            await finish.Task.ConfigureAwait(false);
        });
        var busyConsumers = new RecordingConsumerFactory(busyOptions);
        using var busyHost = new StoppingHost();
        using var idleHost = new StoppingHost();
        using var busy = NewSubscriber(busyOptions, busyConsumers, producer, ingress, busyHost);
        using var idle = NewSubscriber(idleOptions, new KafkaConsumerClientFactory(idleOptions), producer, ingress, idleHost);
        try
        {
            await busy.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => started.Contains("m0"), "the busy replica never started the job");
            await idle.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => busyConsumers.TimesConsumed(offset: 0) >= 2, "the partition never came back after the idle replica had joined");

            // The deploy stops both at once.
            busyHost.StopApplication();
            idleHost.StopApplication();
            await PollUntilAsync(() => idle.ExecuteTask is { IsCompleted: true }, "the idle replica did not leave its group");
            await PollUntilAsync(() => busyConsumers.TimesConsumed(offset: 0) >= 3, "the partition came back to the stopping replica without fetching");
            Assert.False(busy.ExecuteTask is { IsCompleted: true }, "the busy replica left its group with the job still running");

            finish.SetResult();
            await PollUntilAsync(() => busy.ExecuteTask is { IsCompleted: true }, "the busy replica did not leave once its job had finished");
        }
        finally
        {
            finish.TrySetResult();
            await idle.StopAsync(CancellationToken.None);
            await busy.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["m0"], started.ToArray()); // once, and nothing consumed after the stop began
        Assert.Equal(1, CommittedOffset(busyOptions, topic)); // m0 is done; m1 is the next owner's
    }

    private KafkaAsyncResponseTransportOptions NewOptions(string prefix, string clientId)
    {
        var options = new KafkaAsyncResponseTransportOptions
        {
            BootstrapServers = Fixture.KafkaBootstrapServers!,
            TopicPrefix = prefix,
            WorkerConsumerGroup = $"{prefix}-workers",
            ResponseConsumerGroup = $"{prefix}-responses",
            ClientId = clientId,
            CreateTopics = false,
            DeadLetterEnabled = false,
            OffsetCommitInterval = TimeSpan.FromMilliseconds(200),
            ConfigureConsumer = config =>
            {
                config.SessionTimeoutMs = 6000;
                config.HeartbeatIntervalMs = 2000;
            }
        };
        options.WorkerSubscriber.MaxPollInterval = TimeSpan.FromSeconds(10);
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(100);
        options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.Zero;
        return options;
    }

    private static KafkaWorkerSubscriber NewSubscriber(
        KafkaAsyncResponseTransportOptions options,
        IKafkaConsumerClientFactory consumers,
        IKafkaProducerClient producer,
        IAsyncResponseIngress ingress,
        IHostApplicationLifetime host)
        => new(
            Options.Create(options),
            consumers,
            producer,
            new KafkaAdminClientAdapter(options),
            ingress,
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);

    private static async Task PollUntilAsync(Func<bool> condition, string failure)
    {
        var reached = await PollAsync(() => Task.FromResult(condition()), done => done, TimeSpan.FromSeconds(60));
        Assert.True(reached, failure);
    }

    private static long CommittedOffset(KafkaAsyncResponseTransportOptions options, string topic)
    {
        using var probe = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.WorkerConsumerGroup,
            EnableAutoCommit = false
        }).Build();

        return probe.Committed([new TopicPartition(topic, new Partition(0))], TimeSpan.FromSeconds(10)).Single().Offset.Value;
    }

    private sealed class StoppingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;

        public CancellationToken ApplicationStopping => _stopping.Token;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose() => _stopping.Dispose();
    }

    private sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>The real consumers, with a record of what each poll returned.</summary>
    private sealed class RecordingConsumerFactory(KafkaAsyncResponseTransportOptions options) : IKafkaConsumerClientFactory
    {
        private readonly ConcurrentQueue<long> _consumed = new();

        public int TimesConsumed(long offset) => _consumed.Count(consumed => consumed == offset);

        public IKafkaConsumerClient Create(KafkaSubscriberRole role)
            => new RecordingConsumer(new KafkaConsumerClientFactory(options).Create(role), _consumed);
    }

    private sealed class RecordingConsumer(IKafkaConsumerClient inner, ConcurrentQueue<long> consumed) : IKafkaConsumerClient
    {
        public void Subscribe(string topic) => inner.Subscribe(topic);

        public KafkaIncomingMessage? Consume(TimeSpan maxWait)
        {
            var message = inner.Consume(maxWait);
            if (message is not null)
                consumed.Enqueue(message.Offset);

            return message;
        }

        public void StoreOffset(string topic, int partition, long offset) => inner.StoreOffset(topic, partition, offset);

        public long GetAssignmentGeneration(string topic, int partition) => inner.GetAssignmentGeneration(topic, partition);

        public void PauseAssignment() => inner.PauseAssignment();

        public void ResumeAssignment() => inner.ResumeAssignment();

        public void PausePartition(string topic, int partition) => inner.PausePartition(topic, partition);

        public void ResumePartition(string topic, int partition) => inner.ResumePartition(topic, partition);

        public bool HasMovedAway(string topic, int partition) => inner.HasMovedAway(topic, partition);

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();
    }
}
