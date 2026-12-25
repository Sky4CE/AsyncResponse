using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The Kafka transport against a real broker, where messages would be lost or hold their partition without a word: a topic's
/// retention, messages that are gone, a response that no dead letter has room for, a stop with thousands of committed jobs, and a
/// flow that has few attempts and waits.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round71KafkaIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task AWorkerTopic_SaysItselfHowLongItKeepsItsJobs_AndTheSubscriberReadsIt()
    {
        // The broker accepts and returns the setting under its own rules, which no fake knows.
        var options = NewOptions(NewId("r71-keep"));
        options.WorkerTopicRetention = TimeSpan.FromHours(36);
        var admin = new KafkaAdminClientAdapter(options);
        var (jobs, letters) = (new KafkaTransportTopicSchema(options).WorkerTopic, new KafkaTransportTopicSchema(options).DeadLetterTopicFor(new KafkaTransportTopicSchema(options).WorkerTopic));
        await admin.EnsureTopicsAsync([jobs, letters], numPartitions: 1, replicationFactor: -1, CancellationToken.None);

        Assert.Equal(new KafkaTopicRetention(TimeSpan.FromHours(36), null), await UntilKnownAsync(jobs));
        Assert.Equal(TimeSpan.FromDays(7), (await UntilKnownAsync(letters))?.Time); // the broker's own

        // Somebody shortens it. A host that still goes by the option says so when it starts.
        using (var raw = NewAdminClient())
        {
            await raw.IncrementalAlterConfigsAsync(new()
            {
                [new ConfigResource { Type = ResourceType.Topic, Name = jobs }] =
                [
                    new ConfigEntry { Name = "retention.ms", Value = "3600000", IncrementalOperation = AlterConfigOpType.Set },
                    new ConfigEntry { Name = "retention.bytes", Value = "5000000", IncrementalOperation = AlterConfigOpType.Set }
                ]
            });
        }

        await PollUntilAsync(async () => await UntilKnownAsync(jobs) == new KafkaTopicRetention(TimeSpan.FromHours(1), 5_000_000), "the broker did not take the new settings");
        var log = new Lines();
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = NewWorkerSubscriber(options, producer, _ => Task.CompletedTask, log);
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await PollUntilAsync(() => Task.FromResult(log.Any(LogLevel.Warning, "deletes a message after 01:00:00 (retention.ms)")), "no word about the shorter retention");
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        async Task<KafkaTopicRetention?> UntilKnownAsync(string topic)
        {
            // Right after its creation a broker may not know the topic yet.
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    return await admin.GetRetentionAsync(topic, CancellationToken.None);
                }
                catch (DescribeConfigsException) when (attempt < 20)
                {
                    await Task.Delay(250);
                }
            }
        }
    }

    [Fact]
    public async Task JobsThatKafkaHasDeletedUnhandled_AreNamedInTheLog()
    {
        // Deleting the records on request moves the beginning of the partition, as the broker's cleaner does by age.
        var options = NewOptions(NewId("r71-gone"));
        var topic = new KafkaTransportTopicSchema(options).WorkerTopic;
        await CreateTopicAsync(options, topic);
        using var producer = new KafkaProducerClientAdapter(options);
        var log = new Lines();
        var handled = new ConcurrentQueue<string>();
        await PublishAsync(producer, topic, "job-0", "job-1");
        await RunUntilHandledAsync(2);

        await PublishAsync(producer, topic, "job-2", "job-3", "job-4"); // the application is away
        using (var raw = NewAdminClient())
            await raw.DeleteRecordsAsync([new TopicPartitionOffset(topic, new Partition(0), new Offset(4))]);
        await RunUntilHandledAsync(3);

        Assert.Equal(["job-0", "job-1", "job-4"], handled);
        Assert.Single(log.All, line => line is (LogLevel.Error, var message) && message.Contains("had not handled: offsets 2 to 3", StringComparison.Ordinal));

        async Task RunUntilHandledAsync(int count)
        {
            using var subscriber = NewWorkerSubscriber(
                options,
                producer,
                job =>
                {
                    handled.Enqueue(job);
                    return Task.CompletedTask;
                },
                log);
            await subscriber.StartAsync(CancellationToken.None);
            await PollUntilAsync(() => Task.FromResult(handled.Count >= count), $"only {handled.Count} of {count} jobs were handled");
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }
    }

    [Theory]
    [InlineData(1_040_000, 1_040_000)] // a broker takes it by default, and so its dead letter
    [InlineData(1_048_400, 0)] // it takes this as well, but not with the headers of a dead letter
    public async Task AResponseTooLargeForADeadLetter_DoesNotHoldUpTheOneBehindIt(int bytes, int copied)
    {
        var options = NewOptions(NewId("r71-large"));
        options.DeadLetterEnabled = true;
        var topic = new KafkaTransportTopicSchema(options).ResponseTopic;
        var letters = new KafkaTransportTopicSchema(options).DeadLetterTopicFor(topic);
        await CreateTopicAsync(options, topic);
        await CreateTopicAsync(options, letters);
        using (var partner = new ProducerBuilder<string?, byte[]>(new ProducerConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, MessageMaxBytes = 10_000_000 }).Build())
        {
            await partner.ProduceAsync(topic, new Message<string?, byte[]> { Value = Encoding.UTF8.GetBytes(new string(' ', bytes)) });
            await partner.ProduceAsync(topic, new Message<string?, byte[]> { Value = "answer"u8.ToArray() });
        }

        var handled = new ConcurrentQueue<string>();
        using var producer = new KafkaProducerClientAdapter(options);
        using var subscriber = new KafkaResponseIngressSubscriber(
            Options.Create(options),
            new KafkaConsumerClientFactory(options),
            producer,
            new KafkaAdminClientAdapter(options),
            new DelegateIngress(_ => Task.CompletedTask, response =>
            {
                handled.Enqueue(response);
                return Task.CompletedTask;
            }),
            new Lines().For<KafkaResponseIngressSubscriber>());
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await PollUntilAsync(() => Task.FromResult(!handled.IsEmpty), "the response behind the large one was not handled");
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        Assert.Equal(["answer"], handled);
        var letter = Assert.Single(await ReadAsync(letters, count: 1));
        Assert.Equal(copied, letter.Message.Value?.Length ?? 0);
        Assert.Equal("0", Header(letter, "sourceOffset"));
        Assert.Equal(copied == 0 ? bytes.ToString() : null, Header(letter, "omittedPayloadBytes"));
    }

    [Fact]
    public async Task AStop_LeavesADeadLetterOfEveryCommittedJob_HoweverManyThereAre()
    {
        const int jobs = 3_000;
        var options = NewOptions(NewId("r71-stop"));
        options.DeadLetterEnabled = true;
        options.HostShutdownTimeout = null;
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: jobs, TimeSpan.FromSeconds(12));
        var reported = new ConcurrentQueue<long>();
        options.WorkerSubscriber.OnBackgroundFailure = failure =>
        {
            reported.Enqueue(failure.Offset);
            return ValueTask.CompletedTask;
        };
        var topic = new KafkaTransportTopicSchema(options).WorkerTopic;
        var letters = new KafkaTransportTopicSchema(options).DeadLetterTopicFor(topic);
        await CreateTopicAsync(options, topic);
        await CreateTopicAsync(options, letters);
        using var producer = new KafkaProducerClientAdapter(options);
        await PublishAsync(producer, topic, [.. Enumerable.Range(0, jobs).Select(number => $"job-{number}")]);
        var runs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ends = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new Lines();
        using var subscriber = NewWorkerSubscriber(
            options,
            producer,
            _ =>
            {
                runs.TrySetResult();
                return ends.Task;
            },
            log);
        await subscriber.StartAsync(CancellationToken.None);
        await runs.Task.WaitAsync(HangGuard);
        await PollUntilAsync(async () => await CommittedAsync(options.WorkerConsumerGroup, topic) == jobs, "not every job was taken over");

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        ends.SetResult();

        var unhandled = Enumerable.Range(1, jobs - 1).Select(offset => (long)offset).ToArray(); // all but the one that runs
        Assert.Equal(unhandled, reported.Order());
        Assert.Equal(unhandled, (await ReadAsync(letters, unhandled.Length)).Select(letter => long.Parse(Header(letter, "sourceOffset")!)).Order());
        Assert.Single(log.All, line => line is (LogLevel.Warning, var message) && message.Contains($"with {jobs - 1} already-committed message(s) that were not handled (partition 0: 1-{jobs - 1})", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(2, 1)] // its first attempt has failed, so this is its last one
    public async Task AFlowThatWaitsInItsFirstStep_RunsToItsEnd_HoweverFewAttemptsItHas(int maxDeliveryAttempts, int failures)
    {
        // It goes on under one fresh message after the other, or is woken up by its child, and each time the ledger counts a start.
        var prefix = NewId("r71-patient");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options => options.MaxInProcessParkDuration = TimeSpan.FromSeconds(1))
            .WithDurableFlow<PatientFlow, PatientInput>()
            .WithKafkaTransport(options =>
            {
                options.BootstrapServers = Fixture.KafkaBootstrapServers!;
                options.TopicPrefix = prefix;
                options.TopicNumPartitions = 1;
                options.WorkerConsumerGroup = $"{prefix}-workers";
                options.ResponseConsumerGroup = $"{prefix}-responses";
                options.WorkerSubscriber.MaxDeliveryAttempts = maxDeliveryAttempts;
                options.WorkerSubscriber.HandlerRetryBaseDelay = options.WorkerSubscriber.HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(100);
            });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToList();
        foreach (var service in hosted)
            await service.StartAsync(CancellationToken.None);

        try
        {
            var flows = provider.GetRequiredService<IDurableFlows>();
            var (sleeper, parent) = (NewId("sleeper"), NewId("parent"));
            await flows.StartAsync<PatientFlow, PatientInput>(new PatientInput(HasChild: false, failures), sleeper);
            await flows.StartAsync<PatientFlow, PatientInput>(new PatientInput(HasChild: true, failures), parent);

            foreach (var id in new[] { sleeper, parent })
                await PollUntilAsync(async () => (await flows.GetStateAsync(id))?.Status is FlowRunStatus.Succeeded, $"flow {id} has not ended after {PatientFlow.Runs.GetValueOrDefault(id)} start(s)");
            Assert.InRange(PatientFlow.Runs[sleeper], failures + 3, int.MaxValue); // it did go on under fresh messages
        }
        finally
        {
            hosted.Reverse();
            foreach (var service in hosted)
                await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }
    }

    public sealed record PatientInput(bool HasChild, int Failures);

    /// <summary>Its first step is a nap of a few seconds, or a child that takes one.</summary>
    public sealed class PatientFlow : IDurableFlow<PatientInput>
    {
        public static readonly ConcurrentDictionary<string, int> Runs = new(StringComparer.Ordinal);

        public async Task ExecuteAsync(IDurableFlowContext flow, PatientInput input)
        {
            if (Runs.AddOrUpdate(flow.FlowId, 1, static (_, runs) => runs + 1) <= input.Failures)
                throw new InvalidOperationException("what it calls is away");

            if (input.HasChild)
                await flow.AwaitChildFlowAsync<PatientFlow, PatientInput>("child", new PatientInput(HasChild: false, Failures: 0));
            else
                await flow.DelayAsync("nap", TimeSpan.FromSeconds(4));
        }
    }

    // ---------- helpers ----------

    private KafkaAsyncResponseTransportOptions NewOptions(string prefix) => new()
    {
        BootstrapServers = Fixture.KafkaBootstrapServers!,
        TopicPrefix = prefix,
        WorkerConsumerGroup = $"{prefix}-workers",
        ResponseConsumerGroup = $"{prefix}-responses",
        CreateTopics = false,
        DeadLetterEnabled = false
    };

    private IAdminClient NewAdminClient() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Fixture.KafkaBootstrapServers! }).Build();

    private static Task CreateTopicAsync(KafkaAsyncResponseTransportOptions options, string topic)
        => new KafkaAdminClientAdapter(options).EnsureTopicsAsync([topic], numPartitions: 1, replicationFactor: -1, CancellationToken.None);

    private static Task PublishAsync(IKafkaProducerClient producer, string topic, params string[] jobs)
        => Task.WhenAll(jobs.Select(job => producer.PublishAsync(topic, null, Encoding.UTF8.GetBytes(job), [], CancellationToken.None)));

    private static KafkaWorkerSubscriber NewWorkerSubscriber(
        KafkaAsyncResponseTransportOptions options,
        IKafkaProducerClient producer,
        Func<string, Task> handle,
        Lines log)
        => new(
            Options.Create(options),
            new KafkaConsumerClientFactory(options, log.For<KafkaConsumerClientFactory>()),
            producer,
            new KafkaAdminClientAdapter(options),
            new DelegateIngress(handle, _ => Task.CompletedTask),
            log.For<KafkaWorkerSubscriber>());

    private static async Task PollUntilAsync(Func<Task<bool>> condition, string failure)
        => Assert.True(await PollAsync(condition, done => done, HangGuard), failure);

    private Task<long> CommittedAsync(string group, string topic) => Task.Run(() =>
    {
        using var probe = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, GroupId = group, EnableAutoCommit = false }).Build();
        return Math.Max(0, probe.Committed([new TopicPartition(topic, new Partition(0))], TimeSpan.FromSeconds(10)).Single().Offset.Value);
    });

    /// <summary>The first messages of the topic's only partition.</summary>
    private Task<List<ConsumeResult<string?, byte[]?>>> ReadAsync(string topic, int count) => Task.Run(() =>
    {
        using var reader = new ConsumerBuilder<string?, byte[]?>(new ConsumerConfig { BootstrapServers = Fixture.KafkaBootstrapServers!, GroupId = NewId("reader"), EnableAutoCommit = false }).Build();
        reader.Assign(new TopicPartitionOffset(topic, new Partition(0), Offset.Beginning));
        var read = new List<ConsumeResult<string?, byte[]?>>();
        using var guard = new CancellationTokenSource(HangGuard);
        while (read.Count < count)
            read.Add(reader.Consume(guard.Token));
        return read;
    });

    private static string? Header(ConsumeResult<string?, byte[]?> message, string name)
        => message.Message.Headers.TryGetLastBytes(name, out var value) ? Encoding.UTF8.GetString(value) : null;

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string, Task> handleResponse) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>What was logged, whoever has logged it.</summary>
    private sealed class Lines
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _all = new();

        public (LogLevel Level, string Message)[] All => [.. _all];

        public bool Any(LogLevel level, string part) => _all.Any(line => line.Level == level && line.Message.Contains(part, StringComparison.Ordinal));

        public ILogger<T> For<T>() => new Logger<T>(_all);

        private sealed class Logger<T>(ConcurrentQueue<(LogLevel, string)> all) : ILogger<T>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
                => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => all.Enqueue((logLevel, formatter(state, exception)));
        }
    }
}
