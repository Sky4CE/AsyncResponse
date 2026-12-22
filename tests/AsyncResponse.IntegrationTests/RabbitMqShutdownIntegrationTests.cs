using System.Collections.Concurrent;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 1 (G10) real-broker pins for RabbitMQ behaviour the unit fakes cannot vouch for: the client's
/// own ordering on a graceful stop (S7#8) and its AMQP shortstr encoding of the native
/// correlation-id (GS5#3); and from round 68, what the broker does with a deleted queue.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class RabbitMqShutdownIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture)
{
    public interface ISlowJob
    {
        Task RunAsync(string token);
    }

    public sealed class SlowJob : ISlowJob
    {
        public static readonly ConcurrentDictionary<string, int> Runs = new(StringComparer.Ordinal);
        public static readonly ConcurrentDictionary<string, TaskCompletionSource> Started = new(StringComparer.Ordinal);
        public static readonly TimeSpan Duration = TimeSpan.FromSeconds(3);

        public async Task RunAsync(string token)
        {
            Runs.AddOrUpdate(token, 1, (_, count) => count + 1);
            Started.GetOrAdd(token, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
            await Task.Delay(Duration);
        }
    }

    [Fact]
    public async Task AckAfterHandler_AGracefulStopDuringARunningJob_AcksItInsteadOfHandingItToTheNextConsumer()
    {
        // S7#8: the stop used to cancel the consumer and close the channel under the running
        // handler; the broker requeued the delivery and the next consumer ran the job again, while
        // the first handler's ACK failed on the closed channel. The stop now waits (bounded by
        // BackgroundDrainTimeout) for the handler, so the ACK lands first and nothing is redelivered.
        var prefix = NewId("r1-rabbit-stop");
        var token = NewId("slow");

        await using (var first = await StartHostAsync(prefix))
        {
            await first.Provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<ISlowJob>(job => job.RunAsync(token));
            await SlowJob.Started.GetOrAdd(token, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task
                .WaitAsync(TimeSpan.FromSeconds(30));
        } // graceful stop while the 3-second job is still running

        // A second consumer on the same queue: a requeued delivery would reach it within moments.
        await using (await StartHostAsync(prefix))
        {
            await Task.Delay(SlowJob.Duration + TimeSpan.FromSeconds(5));
            Assert.Equal(1, SlowJob.Runs.GetValueOrDefault(token));
        }
    }

    public interface IQueuedJob
    {
        Task RunAsync(string test, int number);
    }

    /// <summary>The jobs of one test. The first is held until the test lets it go.</summary>
    public sealed class QueuedJob : IQueuedJob
    {
        public static readonly ConcurrentDictionary<string, (ConcurrentQueue<int> Started, TaskCompletionSource ReleaseFirst)> Tests = new(StringComparer.Ordinal);

        public Task RunAsync(string test, int number)
        {
            var (started, releaseFirst) = Tests[test];
            started.Enqueue(number);
            return number == 1 ? releaseFirst.Task : Task.CompletedTask;
        }
    }

    [Fact]
    public async Task AQueueDeletedUnderItsSubscriber_RunsEveryJobItHadDelivered_AndIsConsumedAgain()
    {
        // The broker cancels the consumer and redelivers nothing, so the jobs waiting behind the
        // running one exist only in the subscriber. It once dropped them, as after a consumer_timeout,
        // for which the broker sends the very same cancel.
        var prefix = NewId("r68-rabbit-deleted");
        var queue = $"{prefix}.worker";
        var (started, releaseFirst) = QueuedJob.Tests[prefix] = (new(), new(TaskCreationOptions.RunContinuationsAsynchronously));
        await using var host = await StartHostAsync(prefix);
        try
        {
            var builder = host.Provider.GetRequiredService<IAsyncResponseBuilder>();
            for (var number = 1; number <= 4; number++)
                await EnqueueAsync(number);

            await using var connection = await new ConnectionFactory { Uri = new Uri(Fixture.RabbitMqConnectionString!) }.CreateConnectionAsync();
            await using var admin = await connection.CreateChannelAsync();
            // What the transport tells the broker's version by, which decides what a cancel can mean.
            Assert.Equal("RabbitMQ", Encoding.UTF8.GetString(Assert.IsType<byte[]>(connection.ServerProperties!["product"])));
            Assert.Matches(@"^\d+\.\d+\.", Encoding.UTF8.GetString(Assert.IsType<byte[]>(connection.ServerProperties["version"])));

            await PollUntilAsync(async () => !started.IsEmpty && await admin.MessageCountAsync(queue) == 0, "the subscriber did not take all four jobs");
            await admin.QueueDeleteAsync(queue);
            await Task.Delay(TimeSpan.FromSeconds(1)); // the cancel reaches the subscriber while job 1 runs
            Assert.Equal([1], started);

            releaseFirst.SetResult();
            await PollUntilAsync(() => Task.FromResult(started.Count >= 4), "jobs the subscriber had received were not run");

            // It has declared the queue again: until then a publish is unroutable and throws.
            await PollUntilAsync(
                async () =>
                {
                    try
                    {
                        await EnqueueAsync(5);
                        return true;
                    }
                    catch (Exception)
                    {
                        return false;
                    }
                },
                "the subscriber did not declare its queue again");
            await PollUntilAsync(() => Task.FromResult(started.Contains(5)), "the subscriber does not consume the new queue");
            Assert.Equal([1, 2, 3, 4, 5], started);

            Task EnqueueAsync(int number) => builder.EnqueueWorkerAsync<IQueuedJob>(job => job.RunAsync(prefix, number));
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Fact]
    public async Task WorkerPublish_ACorrelationIdLongerThanAnAmqpShortString_Succeeds()
    {
        // GS5#3: the native correlation-id is an AMQP shortstr (at most 255 UTF-8 bytes) and the
        // client throws while serializing a longer one, so every publish of a 300-character id —
        // within the library's portable 400-unit bound — failed.
        var prefix = NewId("r1-rabbit-cid");
        var options = new RabbitMqAsyncResponseOptions
        {
            ConnectionString = Fixture.RabbitMqConnectionString!,
            WorkerExchange = $"{prefix}.worker",
            WorkerQueue = $"{prefix}.worker",
            WorkerRoutingKey = $"{prefix}.worker",
            ResponseExchange = $"{prefix}.response",
            ResponseQueue = $"{prefix}.response",
            ResponseRoutingKey = $"{prefix}.response"
        };

        await using var transport = new RabbitMqWorkerTransport(Options.Create(options));
        await transport.PublishAsync(new WorkerJobEnvelope
        {
            CorrelationId = new string('c', 300),
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(ISlowJob).FullName!,
                MethodName = nameof(ISlowJob.RunAsync),
                Params = [CallbackParam.ForValue("unused")]
            }
        });
    }

    private async Task<HostRun> StartHostAsync(string prefix)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<ISlowJob, SlowJob>();
        services.AddSingleton<IQueuedJob, QueuedJob>();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithRabbitMqTransport(options =>
            {
                options.ConnectionString = Fixture.RabbitMqConnectionString!;
                options.WorkerExchange = $"{prefix}.worker";
                options.WorkerQueue = $"{prefix}.worker";
                options.WorkerRoutingKey = $"{prefix}.worker";
                options.ResponseExchange = $"{prefix}.response";
                options.ResponseQueue = $"{prefix}.response";
                options.ResponseRoutingKey = $"{prefix}.response";
            });

        var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToList();
        foreach (var service in hosted)
            await service.StartAsync(CancellationToken.None);

        return new HostRun(provider, hosted);
    }

    private static async Task PollUntilAsync(Func<Task<bool>> condition, string failure)
    {
        for (var waited = 0; !await condition(); waited++)
        {
            Assert.True(waited < 240, failure);
            await Task.Delay(TimeSpan.FromMilliseconds(250));
        }
    }

    private sealed class HostRun(ServiceProvider provider, List<IHostedService> hosted) : IAsyncDisposable
    {
        public ServiceProvider Provider { get; } = provider;

        public async ValueTask DisposeAsync()
        {
            for (var i = hosted.Count - 1; i >= 0; i--)
                await hosted[i].StopAsync(CancellationToken.None);

            await Provider.DisposeAsync();
        }
    }
}
