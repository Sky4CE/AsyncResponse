using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// What only a real broker and the real client can show about the Kafka transport: a group's rebalance
/// while one of its members is stopping or running a long flow, which partitions a topic gets, and how
/// much a full background queue downloads.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round69KafkaIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStoppingReplicaWithARunningJob_FinishesIt_WithoutHoldingUpTheRestOfItsGroup(bool partitionMoves)
    {
        // Replica a runs a long job on partition 0 and has been stopping for some seconds when another
        // replica joins, as the next pod of a rolling deploy does. The brokers finish that rebalance only
        // once every member has answered: a replica that no longer polled held up partition 2, on the healthy
        // replica b, for as long as its job ran (22 of 25 seconds measured). And one that answered, but then
        // gave the job up, ended its stop, and with it the process, in the middle of the job.
        const int partitions = 3;
        var prefix = NewId("r69-stop");
        var shared = NewOptions(prefix, "admin");
        var topic = new KafkaTransportTopicSchema(shared).WorkerTopic;
        await CreateTopicAsync(shared, topic, partitions);
        using var raw = NewRawProducer();
        using var producer = new KafkaProducerClientAdapter(shared);

        var clock = Stopwatch.StartNew();
        var handled = new ConcurrentQueue<(int Partition, TimeSpan At)>();
        var started = new ConcurrentQueue<string>();
        var finished = new ConcurrentQueue<string>();
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        KafkaWorkerSubscriber NewReplica(string name)
        {
            // The range assignor orders the members by member id, client id first, and partition 0 goes to
            // the first of them: a, until a member joins whose name sorts before that.
            var options = NewOptions(prefix, $"{name}-{prefix}");
            return NewSubscriber(options, new KafkaConsumerClientFactory(options), producer, async job =>
            {
                if (job == "long")
                {
                    started.Enqueue(name);
                    await finish.Task;
                    finished.Enqueue(name);
                    return;
                }

                handled.Enqueue((int.Parse(job), clock.Elapsed));
            });
        }

        void Publish(int partition, string job)
            => raw.Produce(new TopicPartition(topic, new Partition(partition)), new Message<string?, byte[]> { Value = Encoding.UTF8.GetBytes(job) });

        var newcomer = partitionMoves ? "0" : "c";
        using var a = NewReplica("a");
        using var b = NewReplica("b");
        using var joining = NewReplica(newcomer);
        using var stopPublishing = new CancellationTokenSource();
        var publishing = Task.Run(async () =>
        {
            while (!stopPublishing.IsCancellationRequested)
            {
                for (var partition = 0; partition < partitions; partition++)
                    Publish(partition, partition.ToString());
                await Task.Delay(100);
            }
        });
        var stopping = Task.CompletedTask;
        try
        {
            await a.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => !handled.IsEmpty, "replica a never got a partition");
            await b.StartAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromSeconds(6)); // b has joined, and the group has settled
            Publish(0, "long");
            await PollUntilAsync(() => !started.IsEmpty, "the long job never started");
            Assert.Equal(["a"], started);

            stopping = a.StopAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromSeconds(6)); // longer than anything a stop waits for a rebalance
            var joined = clock.Elapsed;
            await joining.StartAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromSeconds(12));
            var until = clock.Elapsed;

            Assert.False(stopping.IsCompleted, "the stop ended with the job still running");
            Assert.Equal(partitionMoves ? ["a", newcomer] : ["a"], started); // the partition's new owner cannot know, and runs it as well
            var at = handled.Where(job => job.Partition == 2 && job.At >= joined).Select(job => job.At).Order().ToList();
            var silences = at.Prepend(joined).Zip(at.Append(until), (from, to) => to - from);
            Assert.InRange(silences.Max(), TimeSpan.Zero, TimeSpan.FromSeconds(8));
        }
        finally
        {
            finish.TrySetResult();
            await stopPublishing.CancelAsync();
            await publishing;
            await stopping.WaitAsync(HangGuard);
            await Task.WhenAll(a.StopAsync(CancellationToken.None), b.StopAsync(CancellationToken.None), joining.StopAsync(CancellationToken.None));
        }

        // Every run that was started went to its end, and where the partition stayed, a committed the job
        // before it left: nobody ran it again.
        Assert.Equal(partitionMoves ? [newcomer, "a"] : ["a"], finished.Order(StringComparer.Ordinal));
        Assert.Equal(partitionMoves ? 2 : 1, started.Count);
    }

    [Fact]
    public async Task AnEarlyAckReplica_GivesItsPartitionsUpAsItsStopBegins_NotAfterItsDrain()
    {
        // Red before the fix: the consumer closed only once the drain was over, 20 s here.
        var prefix = NewId("r69-early");
        var stoppingOptions = NewOptions(prefix, $"aa-{prefix}");
        var liveOptions = NewOptions(prefix, $"zz-{prefix}");
        foreach (var options in new[] { stoppingOptions, liveOptions })
            options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(20));
        var topic = new KafkaTransportTopicSchema(stoppingOptions).WorkerTopic;
        await CreateTopicAsync(stoppingOptions, topic, partitions: 1);
        using var producer = new KafkaProducerClientAdapter(stoppingOptions);
        await producer.PublishAsync(topic, key: null, "long"u8.ToArray(), [], CancellationToken.None);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var takenOver = new ConcurrentQueue<string>();
        using var stoppingReplica = NewSubscriber(stoppingOptions, new KafkaConsumerClientFactory(stoppingOptions), producer, async _ =>
        {
            started.TrySetResult();
            await finish.Task;
        });
        using var liveReplica = NewSubscriber(liveOptions, new KafkaConsumerClientFactory(liveOptions), producer, job =>
        {
            takenOver.Enqueue(job);
            return Task.CompletedTask;
        });
        try
        {
            await stoppingReplica.StartAsync(CancellationToken.None);
            await started.Task.WaitAsync(HangGuard);
            await liveReplica.StartAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromSeconds(4)); // it has joined, without a partition

            var stop = stoppingReplica.StopAsync(CancellationToken.None);
            await producer.PublishAsync(topic, key: null, "next"u8.ToArray(), [], CancellationToken.None);
            await PollUntilAsync(() => stop.IsCompleted || !takenOver.IsEmpty, "nobody ran the next job");

            Assert.False(stop.IsCompleted, "the partition moved on only once the stopping replica had drained its queue");
            Assert.Equal(["next"], takenOver); // the long job was committed when it was enqueued
            finish.SetResult();
            await stop.WaitAsync(HangGuard);
        }
        finally
        {
            finish.TrySetResult();
            await stoppingReplica.StopAsync(CancellationToken.None);
            await liveReplica.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ARebalanceDuringALongFlow_DoesNotDeadLetterTheFlowsWakeUp()
    {
        // The topic's only partition moves to the replica that joins, which consumes the job that the first
        // replica is still executing. Red before the fix: every look at the flow's own live lease counted
        // as a failed attempt, and the job was dead-lettered while the flow was healthy.
        var prefix = NewId("r69-flow");
        var token = NewId("flow");
        GatedFlow.Gates[token] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var store = new InMemoryFlowStateStore(); // shared by both replicas, as a database would be
        var newOwnersLog = new RecordingLoggerProvider();
        await using var first = NewFlowReplica(prefix, $"zz-{prefix}", store, new RecordingLoggerProvider());
        await using var newOwner = NewFlowReplica(prefix, $"aa-{prefix}", store, newOwnersLog); // sorts first, so it gets the partition
        var topic = WorkerTopicOf(prefix);
        var deadLetters = new ConcurrentQueue<string>();
        using var stopWatching = new CancellationTokenSource();
        var watching = Task.CompletedTask;
        try
        {
            await StartAsync(first);
            var flowId = await first.GetRequiredService<IDurableFlows>().StartAsync<GatedFlow, GatedFlowInput>(new GatedFlowInput(token));
            await PollUntilAsync(() => GatedFlow.Runs.GetValueOrDefault(token) == 1, "the flow never started");
            watching = WatchAsync($"{topic}.deadletter", deadLetters, stopWatching.Token);
            await StartAsync(newOwner);

            await PollUntilAsync(
                () => !deadLetters.IsEmpty || newOwnersLog.Count("is still running on another replica, on this same message") >= 1,
                "the new owner of the partition never looked at the running flow");
            Assert.Empty(deadLetters);

            GatedFlow.Gates[token].SetResult();
            await PollUntilAsync(
                () => CommittedOffset(prefix, topic) == 1,
                "the wake-up was never settled once the flow had ended",
                KafkaMessageDispatcher.RunningFlowPause + HangGuard); // it is looked at again after that pause
            Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync(flowId))!.Status);
            Assert.Equal(1, GatedFlow.Runs.GetValueOrDefault(token));
            Assert.Empty(deadLetters);
        }
        finally
        {
            GatedFlow.Gates[token].TrySetResult();
            await stopWatching.CancelAsync();
            await watching;
            await StopAsync(newOwner);
            await StopAsync(first);
        }
    }

    [Fact]
    public async Task AJobPublishedBeforeTheSubscriberHasStarted_GetsATopicAsConfigured()
    {
        // Red before the fix: the broker created the topic for that publish, with its own one partition.
        var prefix = NewId("r69-topic");
        var probe = new TopicProbe();
        await using var app = NewApp(prefix, services => services.AddSingleton<ITopicProbe>(probe));

        await app.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<ITopicProbe>(target => target.RunAsync("early"));
        Assert.Equal(6, Describe(WorkerTopicOf(prefix)).Partitions.Count);

        try
        {
            await StartAsync(app);
            await PollUntilAsync(() => probe.Runs.Contains("early"), "the job published before the start was never run");
        }
        finally
        {
            await StopAsync(app);
        }
    }

    [Fact]
    public async Task ADeadLetterTopicDeletedWhileTheAppRuns_IsCreatedAgainForTheNextDeadLetter()
    {
        // The producer does not let the broker create topics, so without this an operator who empties the
        // dead-letter topic by deleting it would stall the partition of the next failing job.
        var prefix = NewId("r69-dlq");
        var probe = new TopicProbe();
        await using var app = NewApp(prefix, services => services.AddSingleton<ITopicProbe>(probe));
        var builder = app.GetRequiredService<IAsyncResponseBuilder>();
        var deadLetterTopic = $"{WorkerTopicOf(prefix)}.deadletter";
        try
        {
            await StartAsync(app);
            await builder.EnqueueWorkerAsync<ITopicProbe>(target => target.FailAsync("first"));
            await PollUntilAsync(() => MessageCount(deadLetterTopic) == 1, "the first failing job was never dead-lettered");

            using (var admin = NewAdmin())
                await admin.DeleteTopicsAsync([deadLetterTopic]);
            await PollUntilAsync(() => Describe(deadLetterTopic).Error.IsError, "the dead-letter topic was never deleted");

            await builder.EnqueueWorkerAsync<ITopicProbe>(target => target.FailAsync("second"));
            await PollUntilAsync(() => MessageCount(deadLetterTopic) == 1, "the second failing job was never dead-lettered");
            Assert.Equal(6, Describe(deadLetterTopic).Partitions.Count);
        }
        finally
        {
            await StopAsync(app);
        }
    }

    [Fact]
    public async Task ASaturatedEarlyAckQueue_DoesNotDownloadItsBacklogAgainAndAgain()
    {
        // Four workers with 20 ms jobs behind a queue of sixteen, and a backlog of 16 MB. Red before the fix:
        // every full queue paused the assignment, for which the client threw its fetched messages away,
        // and about 9 MB were received for every twenty jobs.
        const int partitions = 8;
        const int perPartition = 2_000;
        const int messageBytes = 1_024;
        const long backlogBytes = (long)partitions * perPartition * messageBytes;
        var prefix = NewId("r69-refetch");
        var options = NewOptions(prefix, prefix);
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 4, backgroundQueueCapacity: 16, TimeSpan.FromSeconds(4));
        options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromSeconds(10); // a slot frees every 5 ms; leave a slow machine room
        var topic = new KafkaTransportTopicSchema(options).WorkerTopic;
        await CreateTopicAsync(options, topic, partitions);
        using (var raw = NewRawProducer())
        {
            var payload = new byte[messageBytes];
            Array.Fill(payload, (byte)'x');
            for (var message = 0; message < partitions * perPartition; message++)
                raw.Produce(new TopicPartition(topic, new Partition(message % partitions)), new Message<string?, byte[]> { Value = payload });
            raw.Flush(HangGuard);
        }

        var handled = 0;
        var consumers = new MeasuredConsumerFactory(options);
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = NewSubscriber(options, consumers, producer, async _ =>
        {
            await Task.Delay(20);
            Interlocked.Increment(ref handled);
        });
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await PollUntilAsync(() => Volatile.Read(ref handled) >= 400, "the backlog was not worked off");
            await Task.Delay(TimeSpan.FromSeconds(1)); // the client's next statistics

            Assert.InRange(consumers.ReceivedBytes, 1, 2 * backlogBytes);
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ARefusedResponse_LetsTheOnesBehindItPass_AndIsNotMultipliedByASecondGroup()
    {
        // Two deployments read one response topic, each in a group of its own, and the channels of both cannot
        // tell for 25 seconds who is to get one of the responses. Red before the fix: every response behind it
        // waited as long. The copies must stay in its partition, and a group must leave the other one's alone:
        // two groups that put back each other's copies double their number every time.
        const int partition = 1;
        var prefix = NewId("r69-refused");
        var options = new[] { NewOptions(prefix, $"one-{prefix}"), NewOptions(prefix, $"two-{prefix}") };
        options[1].ResponseConsumerGroup += "-2";
        var topic = new KafkaTransportTopicSchema(options[0]).ResponseTopic;
        await CreateTopicAsync(options[0], topic, partitions: 2);
        using var raw = NewRawProducer();
        using var producer = new KafkaProducerClientAdapter(options[0]);

        var clock = Stopwatch.StartNew();
        var written = new ConcurrentDictionary<string, TimeSpan>();
        var refusedUntil = TimeSpan.MaxValue;
        var handled = options.Select(_ => new ConcurrentQueue<(string Id, TimeSpan At)>()).ToArray();

        async Task WriteAsync(string id)
        {
            written[id] = clock.Elapsed;
            await raw.ProduceAsync(new TopicPartition(topic, new Partition(partition)), new Message<string?, byte[]>
            {
                Key = $"key-{id}",
                Value = "{}"u8.ToArray(),
                Headers = new Headers { { options[0].CorrelationIdHeader, Encoding.UTF8.GetBytes(id) } }
            });
        }

        var deployments = options.Select((deployment, index) => new KafkaResponseIngressSubscriber(
            Options.Create(deployment),
            new KafkaConsumerClientFactory(deployment),
            producer,
            new KafkaAdminClientAdapter(deployment),
            new DelegateIngress(_ => Task.CompletedTask, id =>
            {
                if (id == "refused" && clock.Elapsed < refusedUntil)
                    throw new RecoveryStateUnconfirmedException(id, new InvalidOperationException("the connection was away until moments ago"));

                handled[index].Enqueue((id!, clock.Elapsed));
                return Task.CompletedTask;
            }),
            NullLogger<KafkaResponseIngressSubscriber>.Instance)).ToArray();
        try
        {
            foreach (var deployment in deployments)
                await deployment.StartAsync(CancellationToken.None);
            await WriteAsync("first");
            await PollUntilAsync(() => handled.All(responses => !responses.IsEmpty), "the deployments never got their partitions");

            await WriteAsync("refused");
            refusedUntil = written["refused"] + TimeSpan.FromSeconds(25);
            for (var live = 0; clock.Elapsed < refusedUntil; live++)
            {
                await WriteAsync($"live-{live}");
                await Task.Delay(500);
            }

            await PollUntilAsync(
                () => handled.All(responses => responses.Select(response => response.Id).Distinct().Count() == written.Count),
                "not every response was handled");
        }
        finally
        {
            await Task.WhenAll(deployments.Select(deployment => deployment.StopAsync(CancellationToken.None)));
            foreach (var deployment in deployments)
                deployment.Dispose();
        }

        foreach (var responses in handled)
        {
            Assert.Equal(written.Count, responses.Count); // every one of them once
            var longestWait = responses.Where(response => response.Id != "refused").Max(response => response.At - written[response.Id]);
            Assert.InRange(longestWait, TimeSpan.Zero, TimeSpan.FromSeconds(18));
        }

        var copies = ReadPartition(topic, partition).Where(record => record.Message.Headers.TryGetLastBytes("asyncResponsePutBack", out _)).ToList();
        var copiesPerGroup = copies
            .GroupBy(copy => Encoding.UTF8.GetString(copy.Message.Headers.GetLastBytes("asyncResponsePutBack")).Split(';')[^1])
            .ToDictionary(group => group.Key, group => group.Count());
        Assert.Equal(options.Select(deployment => deployment.ResponseConsumerGroup).Order(), copiesPerGroup.Keys.Order());
        Assert.All(copiesPerGroup.Values, count => Assert.InRange(count, 1, 2)); // every ten seconds at most, in 25
        Assert.All(copies, copy =>
        {
            Assert.Equal("key-refused", copy.Message.Key);
            Assert.Equal("refused", Encoding.UTF8.GetString(copy.Message.Headers.GetLastBytes(options[0].CorrelationIdHeader)));
        });
        Assert.Empty(ReadPartition(topic, 0));
    }

    // ---------- helpers ----------

    /// <summary>Everything a partition holds.</summary>
    private List<ConsumeResult<string?, byte[]>> ReadPartition(string topic, int partition)
    {
        using var consumer = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Fixture.KafkaBootstrapServers!,
            GroupId = NewId("read"),
            EnableAutoCommit = false
        }).Build();
        var source = new TopicPartition(topic, new Partition(partition));
        var end = consumer.QueryWatermarkOffsets(source, TimeSpan.FromSeconds(10)).High.Value;
        consumer.Assign(new TopicPartitionOffset(source, Offset.Beginning));
        var records = new List<ConsumeResult<string?, byte[]>>();
        while (records.Count == 0 ? end > 0 : records[^1].Offset.Value < end - 1)
            records.Add(consumer.Consume(TimeSpan.FromSeconds(10)) ?? throw new TimeoutException($"{topic}[{partition}] did not deliver all of its {end} records"));
        return records;
    }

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

    private static Task CreateTopicAsync(KafkaAsyncResponseTransportOptions options, string topic, int partitions)
        => new KafkaAdminClientAdapter(options).EnsureTopicsAsync([topic], partitions, replicationFactor: -1, CancellationToken.None);

    private static KafkaWorkerSubscriber NewSubscriber(
        KafkaAsyncResponseTransportOptions options,
        IKafkaConsumerClientFactory consumers,
        IKafkaProducerClient producer,
        Func<string, Task> handle)
        => new(
            Options.Create(options),
            consumers,
            producer,
            new KafkaAdminClientAdapter(options),
            new DelegateIngress(handle),
            NullLogger<KafkaWorkerSubscriber>.Instance);

    /// <summary>A whole app on the transport's own registration, with six partitions per topic.</summary>
    private ServiceProvider NewApp(string prefix, Action<IServiceCollection> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        configure(services);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithKafkaTransport(options => Configure(options, prefix, prefix, partitions: 6));
        return services.BuildServiceProvider();
    }

    private ServiceProvider NewFlowReplica(string prefix, string clientId, InMemoryFlowStateStore store, RecordingLoggerProvider log)
    {
        var services = new ServiceCollection();
        // Debug: what a replica has reported about a running flow once, it repeats there only.
        services.AddLogging(logging => logging.AddProvider(log).SetMinimumLevel(LogLevel.Debug));
        services.AddSingleton(store);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options =>
            {
                // One look at a held lease takes twice its duration: seconds here instead of minutes.
                options.ExecutionLeaseDuration = TimeSpan.FromSeconds(4);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(1);
            })
            .WithDurableFlow<GatedFlow, GatedFlowInput>()
            .WithKafkaTransport(options => Configure(options, prefix, clientId, partitions: 1));
        return services.BuildServiceProvider();
    }

    private void Configure(KafkaAsyncResponseTransportOptions options, string prefix, string clientId, int partitions)
    {
        options.BootstrapServers = Fixture.KafkaBootstrapServers!;
        options.TopicPrefix = prefix;
        options.TopicNumPartitions = partitions;
        options.WorkerConsumerGroup = $"{prefix}-workers";
        options.ResponseConsumerGroup = $"{prefix}-responses";
        options.ClientId = clientId;
        options.OffsetCommitInterval = TimeSpan.FromMilliseconds(200);
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
    }

    private static string WorkerTopicOf(string prefix) => $"{prefix}.transport.worker";

    private static async Task StartAsync(ServiceProvider app)
    {
        foreach (var service in app.GetServices<IHostedService>())
            await service.StartAsync(CancellationToken.None);
    }

    private static async Task StopAsync(ServiceProvider app)
    {
        foreach (var service in app.GetServices<IHostedService>().Reverse())
            await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    private static async Task PollUntilAsync(Func<bool> condition, string failure, TimeSpan? timeout = null)
    {
        var reached = await PollAsync(() => Task.FromResult(condition()), done => done, timeout ?? HangGuard);
        Assert.True(reached, failure);
    }

    private IProducer<string?, byte[]> NewRawProducer()
        => new ProducerBuilder<string?, byte[]>(new ProducerConfig { BootstrapServers = Fixture.KafkaBootstrapServers! }).Build();

    private IAdminClient NewAdmin()
        => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, AllowAutoCreateTopics = false }).Build();

    /// <summary>What the broker knows about the topic, asked without creating it.</summary>
    private TopicMetadata Describe(string topic)
    {
        using var admin = NewAdmin();
        return admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Single();
    }

    private long MessageCount(string topic)
    {
        var partitions = Describe(topic).Partitions;
        using var consumer = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Fixture.KafkaBootstrapServers!,
            GroupId = NewId("count"),
            EnableAutoCommit = false
        }).Build();
        try
        {
            return partitions.Sum(partition => consumer.QueryWatermarkOffsets(new TopicPartition(topic, partition.PartitionId), TimeSpan.FromSeconds(10)).High.Value);
        }
        catch (KafkaException)
        {
            return 0; // a topic that is only just being created or deleted has no leader to ask
        }
    }

    private long CommittedOffset(string prefix, string topic)
    {
        using var probe = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Fixture.KafkaBootstrapServers!,
            GroupId = $"{prefix}-workers",
            EnableAutoCommit = false
        }).Build();
        return probe.Committed([new TopicPartition(topic, new Partition(0))], TimeSpan.FromSeconds(10)).Single().Offset.Value;
    }

    /// <summary>Records the reason header of everything written to a topic until it is told to stop.</summary>
    private Task WatchAsync(string topic, ConcurrentQueue<string> seen, CancellationToken stop)
        => Task.Factory.StartNew(
            () =>
            {
                using var consumer = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
                {
                    BootstrapServers = Fixture.KafkaBootstrapServers!,
                    GroupId = NewId("watch"),
                    AutoOffsetReset = AutoOffsetReset.Earliest,
                    EnableAutoCommit = false
                }).Build();
                consumer.Subscribe(topic);
                while (!stop.IsCancellationRequested)
                {
                    if (consumer.Consume(TimeSpan.FromMilliseconds(200)) is { } buried)
                        seen.Enqueue(buried.Message.Headers.TryGetLastBytes("reason", out var reason) ? Encoding.UTF8.GetString(reason) : "unknown");
                }
            },
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string?, Task>? handleResponse = null) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse?.Invoke(correlationId) ?? Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    public interface ITopicProbe
    {
        Task RunAsync(string token);

        Task FailAsync(string token);
    }

    private sealed class TopicProbe : ITopicProbe
    {
        public ConcurrentQueue<string> Runs { get; } = new();

        public Task RunAsync(string token)
        {
            Runs.Enqueue(token);
            return Task.CompletedTask;
        }

        public Task FailAsync(string token) => throw new InvalidOperationException($"{token} fails");
    }

    public sealed record GatedFlowInput(string Token);

    /// <summary>A flow that runs until the test opens its gate.</summary>
    public sealed class GatedFlow : IDurableFlow<GatedFlowInput>
    {
        public static readonly ConcurrentDictionary<string, TaskCompletionSource> Gates = new(StringComparer.Ordinal);
        public static readonly ConcurrentDictionary<string, int> Runs = new(StringComparer.Ordinal);

        public async Task ExecuteAsync(IDurableFlowContext flow, GatedFlowInput input)
        {
            Runs.AddOrUpdate(input.Token, 1, (_, runs) => runs + 1);
            await Gates[input.Token].Task;
        }
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<string> _messages = new();

        public int Count(string fragment) => _messages.Count(message => message.Contains(fragment, StringComparison.Ordinal));

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _messages.Enqueue(formatter(state, exception));

        public void Dispose()
        {
        }
    }

    /// <summary>The package's own consumer configuration and adapter, with the client's statistics switched on.</summary>
    private sealed class MeasuredConsumerFactory(KafkaAsyncResponseTransportOptions options) : IKafkaConsumerClientFactory
    {
        private long _receivedBytes;

        public long ReceivedBytes => Volatile.Read(ref _receivedBytes);

        public IKafkaConsumerClient Create(KafkaSubscriberRole role)
        {
            var config = KafkaConsumerClientFactory.BuildConfig(options, role);
            config.StatisticsIntervalMs = 250;
            KafkaConsumerClientAdapter? adapter = null;
            var consumer = new ConsumerBuilder<string?, byte[]>(config)
                .SetStatisticsHandler((_, json) =>
                {
                    using var statistics = JsonDocument.Parse(json);
                    Volatile.Write(ref _receivedBytes, statistics.RootElement.GetProperty("rx_bytes").GetInt64());
                })
                .SetPartitionsAssignedHandler((_, assigned) => adapter!.OnPartitionsAssigned(assigned))
                .SetPartitionsRevokedHandler((_, revoked) => adapter!.OnPartitionsRemoved(revoked))
                .SetPartitionsLostHandler((_, lost) => adapter!.OnPartitionsRemoved(lost))
                .Build();
            adapter = new KafkaConsumerClientAdapter(consumer);
            return adapter;
        }
    }
}
