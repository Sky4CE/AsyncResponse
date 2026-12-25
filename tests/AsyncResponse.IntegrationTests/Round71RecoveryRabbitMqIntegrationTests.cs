using System.Text;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The waits of <see cref="Round71RecoveryIntegrationTests"/> over RabbitMQ, which counts every delivery that a callback keeps open
/// against the prefetch count.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round71RecoveryRabbitMqIntegrationTests(BrokersBatchFixture fixture)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallbackThatWaits_LetsTheQueueGoOnThatHasItsAnswer(bool forItsOwnId)
    {
        var name = "r71-recovery-" + Guid.NewGuid().ToString("N");
        var queue = $"{name}.response";
        await using var connection = await new ConnectionFactory { Uri = new Uri(fixture.RabbitMqConnectionString!) }.CreateConnectionAsync();
        await using var remote = await connection.CreateChannelAsync();
        using var oneAtATime = new SemaphoreSlim(1); // the callbacks send side by side, and a channel is for one publisher
        try
        {
            await using var host = new Round71OrdersHost(services => services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows()
                .WithRabbitMqTransport(options =>
                {
                    options.ConnectionString = fixture.RabbitMqConnectionString!;
                    options.WorkerExchange = options.WorkerRoutingKey = options.WorkerQueue = $"{name}.worker";
                    options.ResponseExchange = options.ResponseRoutingKey = options.ResponseQueue = queue;
                    options.ResponseSubscriber.MaxConcurrency = 2;
                    options.ResponseSubscriber.PrefetchCount = 16;
                }))
            {
                Send = async id =>
                {
                    await oneAtATime.WaitAsync();
                    try
                    {
                        await remote.BasicPublishAsync(
                            exchange: queue,
                            routingKey: queue,
                            mandatory: false,
                            new BasicProperties { Headers = new Dictionary<string, object?> { ["correlationId"] = id } },
                            Encoding.UTF8.GetBytes(Round71OrdersHost.Answer));
                    }
                    finally
                    {
                        oneAtATime.Release();
                    }
                }
            };
            host.OnGoOn = (process, id) => forItsOwnId ? process.ReattachAsync(id) : process.AskAsync();
            var ids = Enumerable.Range(0, 8).Select(static i => $"order-{i}").ToArray();
            foreach (var id in ids)
                await host.RegisterAsync(id);
            await host.StartAsync();
            await Round71OrdersHost.UntilAsync(async () => await QueueExistsAsync(connection, queue), () => "the subscriber has declared no queue");

            foreach (var id in ids)
                await host.Send(id);
            if (forItsOwnId)
            {
                foreach (var id in ids)
                {
                    await host.UntilSomebodyWaitsAsync(id);
                    await host.Send(id);
                }
            }

            await Round71OrdersHost.UntilAsync(
                () => Task.FromResult(host.Ended.Count >= ids.Length),
                () => $"{host.Begun.Count} of {ids.Length} callbacks have begun and {host.Ended.Count} have ended");
            Assert.Equal(ids, host.Begun.Order());
        }
        finally
        {
            foreach (var declared in new[] { queue, $"{name}.worker" })
            {
                await remote.QueueDeleteAsync(declared);
                await remote.ExchangeDeleteAsync(declared);
            }
        }
    }

    /// <summary>
    /// More late answers to a step that only the next version has than the subscriber may hold. The one behind them is for a wait that is
    /// alive and well. When the runs have ended, nobody needs the others any more either.
    /// </summary>
    [Fact]
    public async Task AnswersThatThisBuildCannotRead_LetTheOthersThrough_AndAreGoneWithTheirRuns()
    {
        const int late = 6;
        var name = "r71-recovery-" + Guid.NewGuid().ToString("N");
        var queue = $"{name}.response";
        await using var connection = await new ConnectionFactory { Uri = new Uri(fixture.RabbitMqConnectionString!) }.CreateConnectionAsync();
        await using var remote = await connection.CreateChannelAsync();
        try
        {
            await using var host = new Round71OrdersHost(services => services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows()
                .WithRabbitMqTransport(options =>
                {
                    options.ConnectionString = fixture.RabbitMqConnectionString!;
                    options.WorkerExchange = options.WorkerRoutingKey = options.WorkerQueue = $"{name}.worker";
                    options.ResponseExchange = options.ResponseRoutingKey = options.ResponseQueue = queue;
                    options.ResponseSubscriber.PrefetchCount = 4;
                }))
            {
                Send = async id => await remote.BasicPublishAsync(
                    exchange: queue,
                    routingKey: queue,
                    mandatory: false,
                    new BasicProperties { Headers = new Dictionary<string, object?> { ["correlationId"] = id } },
                    Encoding.UTF8.GetBytes(Round71OrdersHost.Answer))
            };
            var ids = Enumerable.Range(0, late).Select(static i => $"late-{i}").ToArray();
            foreach (var id in ids)
                await host.LeaveARunOfTheNextVersionAsync($"run of {id}", id);
            await host.StartAsync();
            await Round71OrdersHost.UntilAsync(async () => await QueueExistsAsync(connection, queue), () => "the subscriber has declared no queue");

            foreach (var id in ids)
                await host.Send(id);
            for (var answers = 0; answers < 3; answers++) // while the others go round
                await host.AskAsync().WaitAsync(Round71OrdersHost.HangGuard);

            var registrations = host.Services.GetRequiredService<IRecoveryStateStore>();
            foreach (var id in ids)
                Assert.Single(await registrations.GetAllAsync(id));

            foreach (var id in ids)
                Assert.True(await host.Services.GetRequiredService<IFlowStateStore>().TryDeleteAsync($"run of {id}"));
            await Round71OrdersHost.UntilAsync(
                async () => (await Task.WhenAll(ids.Select(id => registrations.GetAllAsync(id)))).All(static left => left.Count == 0),
                () => "a response that nobody waits for is still handed back");
            await Round71OrdersHost.UntilAsync(async () => (await remote.QueueDeclarePassiveAsync(queue)).MessageCount == 0, () => "the queue is not empty");
        }
        finally
        {
            foreach (var declared in new[] { queue, $"{name}.worker" })
            {
                await remote.QueueDeleteAsync(declared);
                await remote.ExchangeDeleteAsync(declared);
            }
        }
    }

    private static async Task<bool> QueueExistsAsync(IConnection connection, string queue)
    {
        try
        {
            await using var channel = await connection.CreateChannelAsync();
            await channel.QueueDeclarePassiveAsync(queue);
            return true;
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
        {
            return false;
        }
    }
}
