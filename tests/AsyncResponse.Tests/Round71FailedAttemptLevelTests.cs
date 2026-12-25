using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.RegularExpressions;
using Xunit;
using Log = AsyncResponse.Tests.Round71JobTrailTests.Log;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;

namespace AsyncResponse.Tests;

/// <summary>
/// The level at which a transport reports a failed attempt. Alerts go by it: a Warning when the message comes again and its
/// last attempt will be an Error, and else an Error.
/// </summary>
public sealed class Round71FailedAttemptLevelTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>The transports that count the attempts themselves. RabbitMQ and the cloud brokers have tests of their own.</summary>
    public enum Transport
    {
        InMemory,
        Redis,
        Nats,
        Kafka,
        PostgreSql,
        SqlServer,
        MongoDb
    }

    [Theory]
    [InlineData(Transport.InMemory)]
    [InlineData(Transport.Redis)]
    [InlineData(Transport.Nats)]
    [InlineData(Transport.Kafka)]
    [InlineData(Transport.PostgreSql)]
    [InlineData(Transport.SqlServer)]
    [InlineData(Transport.MongoDb)]
    public async Task WithALimit_OnlyTheLastAttemptIsAnError(Transport transport)
        => Assert.Equal([LogLevel.Warning, LogLevel.Warning, LogLevel.Error], await LevelsOfThreeFailuresAsync(transport, limit: 3));

    /// <summary>There is no last attempt then. A job that fails every time would go round for good, and no alert would hear of it.</summary>
    [Theory]
    [InlineData(Transport.InMemory)]
    [InlineData(Transport.Redis)]
    [InlineData(Transport.Nats)]
    [InlineData(Transport.Kafka)]
    [InlineData(Transport.PostgreSql)]
    [InlineData(Transport.SqlServer)]
    [InlineData(Transport.MongoDb)]
    public async Task WithoutALimit_EachFailedAttemptIsAnError(Transport transport)
        => Assert.Equal([LogLevel.Error, LogLevel.Error, LogLevel.Error], await LevelsOfThreeFailuresAsync(transport, limit: 0));

    public interface IJob
    {
        Task RunAsync();
    }

    /// <summary>A job that fails three times, and would then get through.</summary>
    private sealed class Job : IJob
    {
        private int _attempts;

        public Task RunAsync()
            => Interlocked.Increment(ref _attempts) <= 3 ? Task.FromException(new InvalidOperationException("the job fails")) : Task.CompletedTask;
    }

    private static async Task<LogLevel[]> LevelsOfThreeFailuresAsync(Transport transport, int limit)
    {
        var job = new Job();
        var log = new Log();
        var loggers = new LoggerFactory([log]);
        switch (transport)
        {
            case Transport.InMemory:
                var services = new ServiceCollection();
                services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Trace).AddProvider(log));
                services.AddSingleton<IJob>(job);
                services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithInMemoryTransport(options =>
                {
                    options.MaxDeliveryAttempts = limit;
                    options.RetryBaseDelay = options.RetryMaxDelay = TimeSpan.FromMilliseconds(1);
                });
                await using (var provider = services.BuildServiceProvider())
                {
                    var hosted = provider.GetServices<IHostedService>().ToArray();
                    foreach (var service in hosted)
                        await service.StartAsync(CancellationToken.None);
                    await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IJob>(job => job.RunAsync());
                    await UntilThereAreThreeAsync(() => Failures(log), static () => { });
                    foreach (var service in Enumerable.Reverse(hosted))
                        await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
                }

                return Failures(log);

            case Transport.Redis:
                var clock = new VirtualTimeProvider();
                var stream = new RedisStreamModel(clock);
                stream.Append("job");
                await using (await RedisTransportRig.RunningAsync(RedisTransportRig.Worker(
                    stream, clock, new ScriptedIngress(_ => job.RunAsync()), options => options.MaxDeliveryAttempts = limit, loggers.CreateLogger<RedisWorkerSubscriber>())))
                    await UntilThereAreThreeAsync(() => Failures(log), () => clock.Advance(TimeSpan.FromSeconds(5)));

                return Failures(log);

            case Transport.Nats:
                var nats = new NatsAsyncResponseTransportOptions();
                nats.WorkerSubscriber.MaxDeliveryAttempts = limit;
                await using (var dispatcher = new NatsMessageDispatcher(
                    (_, _) => job.RunAsync(), new FakeNatsJetStreamTransport(), nats, nats.WorkerSubscriber, new NatsTransportSubjectSchema(nats),
                    loggers.CreateLogger("nats"), NatsSubscriberRole.Worker, "consumer", timeProvider: TimeProvider.System))
                {
                    for (var attempt = 1; attempt <= 3; attempt++)
                    {
                        await dispatcher.HandleAsync(
                            new NatsJobDelivery(
                                "subj", "job", new Dictionary<string, string>(), attempt, static () => ValueTask.CompletedTask, static _ => ValueTask.CompletedTask, static () => ValueTask.CompletedTask),
                            CancellationToken.None).WaitAsync(HangGuard);
                    }
                }

                return Failures(log);

            case Transport.Kafka:
                var kafka = new KafkaSubscriberOptions
                {
                    MaxDeliveryAttempts = limit,
                    HandlerRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                    HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(2)
                };
                await using (var dispatcher = KafkaMessageDispatcher.Create(
                    (_, _) => job.RunAsync(), new FakeKafkaConsumerClient(), new FakeKafkaProducerClient(), KafkaTestData.NewOptions(), kafka,
                    loggers.CreateLogger("kafka"), "jobs", "group", KafkaSubscriberRole.Worker))
                    await dispatcher.HandleAsync(KafkaTestData.Delivery("jobs", offset: 1), CancellationToken.None).WaitAsync(HangGuard);

                return Failures(log);

            default:
                await using (var table = new DbQueueTable(transport switch
                {
                    Transport.PostgreSql => Provider.PostgreSql,
                    Transport.SqlServer => Provider.SqlServer,
                    _ => Provider.MongoDb
                }))
                {
                    table.Publish("job");
                    var host = await table.StartHostAsync((_, _) => job.RunAsync(), new() { MaxDeliveryAttempts = limit, Application = static _ => { } });
                    await table.PassUntilAsync(() => Levels(host.Lines.All.Select(static line => (line.Level, line.Message))).Length >= 3, "three attempts have failed");
                    return Levels(host.Lines.All.Select(static line => (line.Level, line.Message)));
                }
        }
    }

    private static LogLevel[] Failures(Log log) => Levels(log.Lines.Select(static line => (line.Level, line.Message)));

    /// <summary>The levels of the lines that report a failed attempt, in the words of each transport.</summary>
    private static LogLevel[] Levels(IEnumerable<(LogLevel Level, string Message)> lines)
        => [.. lines.Where(static line => Regex.IsMatch(line.Message, "failed on attempt [0-9]|failed after [0-9]+ attempts|^Kafka message handling failed")).Select(static line => line.Level).Take(3)];

    private static async Task UntilThereAreThreeAsync(Func<LogLevel[]> failures, Action meanwhile)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (failures().Length < 3)
        {
            Assert.True(DateTime.UtcNow < deadline, $"only {failures().Length} failed attempts are reported");
            meanwhile();
            await Task.Delay(5);
        }
    }
}
