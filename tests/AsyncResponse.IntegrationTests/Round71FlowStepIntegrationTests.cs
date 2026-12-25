using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.Redis;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.Transports.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NATS.Client.Core;
using NATS.Net;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The steps of a durable flow against real channels: a remote system does its work within the call that asks for it and
/// publishes the answer, and then the reply to that call is lost.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71FlowStepIntegrationTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    private const int Orders = 25;

    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(40);

    /// <summary>
    /// The trigger fails at the very moment at which the publish of the answer has returned to the remote system. On Redis
    /// the message is only on its way to the waiting process then. Each step takes its answer all the same, and no request
    /// goes out twice.
    /// </summary>
    [Theory]
    [InlineData("postgresql")]
    [InlineData("redis")]
    [InlineData("nats")]
    public async Task AnAnswerPublishedRightBeforeItsTriggerFails_CompletesTheStep(string channel)
    {
        var name = $"r71_lost_{channel}_{Guid.NewGuid():N}"[..36];
        try
        {
            // A process of its own, with connections of its own.
            await using var remote = BuildRemoteSystem(channel, name);
            var shop = new LosingShop(remote.GetRequiredService<IAsyncResponsePublisher>());
            using var host = BuildHost(channel, name, shop);
            await host.StartAsync();
            try
            {
                var flows = host.Services.GetRequiredService<IDurableFlows>();
                await flows.StartAsync<OrderingFlow, OrderingInput>(new OrderingInput(Orders), name);

                var finished = await FinishedAsync(flows, name);
                output.WriteLine($"{channel}: {finished?.Status.ToString() ?? "still running"}, {shop.Requests} requests for {Orders} orders");

                Assert.Equal(FlowRunStatus.Succeeded, finished?.Status);
                Assert.Equal(Orders, shop.Requests);
                Assert.Equal(1, finished!.Attempts);
            }
            finally
            {
                using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await host.StopAsync(budget.Token);
            }
        }
        finally
        {
            await CleanUpAsync(channel, name);
        }
    }

    private ServiceProvider BuildRemoteSystem(string channel, string name)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        AddChannel(services, services.AddAsyncResponse(), channel, name);
        return services.BuildServiceProvider();
    }

    private IHost BuildHost(string channel, string name, LosingShop shop)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(shop);
        var asyncResponse = builder.Services.AddAsyncResponse();
        AddChannel(builder.Services, asyncResponse, channel, name);
        asyncResponse.WithPostgreSqlTransport(options =>
        {
            options.SchemaName = name;
            options.NotificationChannel = $"{name}_jobs";
            options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(100);
        });
        asyncResponse.WithPostgreSqlDurableFlows(options => options.SchemaName = name);
        asyncResponse.WithDurableFlow<OrderingFlow, OrderingInput>();
        return builder.Build();
    }

    private void AddChannel(IServiceCollection services, AsyncResponseRegistrationBuilder asyncResponse, string channel, string name)
    {
        services.AddSingleton(_ => NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString));
        switch (channel)
        {
            case "redis":
                services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(fixture.RedisConnectionString));
                asyncResponse.WithRedisChannel(options => options.KeyPrefix = name);
                break;
            case "nats":
                services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString }));
                asyncResponse.WithNatsChannel(options =>
                {
                    options.SubjectPrefix = name;
                    options.RecoveryBucket = name;
                });
                break;
            default:
                asyncResponse.WithPostgreSqlChannel(options =>
                {
                    options.SchemaName = name;
                    options.NotificationChannel = $"{name}_channel";
                });
                break;
        }
    }

    private static async Task<FlowState?> FinishedAsync(IDurableFlows flows, string flowId)
    {
        var guard = Task.Delay(Guard);
        while (!guard.IsCompleted)
        {
            if (await flows.GetStateAsync(flowId) is { Status: not FlowRunStatus.Running } finished)
                return finished;
            await Task.Delay(100);
        }

        return null;
    }

    private async Task CleanUpAsync(string channel, string name)
    {
        await using (var postgreSql = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString))
        await using (var drop = postgreSql.CreateCommand($"DROP SCHEMA IF EXISTS \"{name}\" CASCADE;"))
            await drop.ExecuteNonQueryAsync();

        if (channel == "redis")
        {
            await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
            foreach (var server in redis.GetServers())
            {
                await foreach (var key in server.KeysAsync(pattern: $"{name}*"))
                    await redis.GetDatabase().KeyDeleteAsync(key);
            }
        }
        else if (channel == "nats")
        {
            await using var nats = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
            await nats.CreateKeyValueStoreContext().DeleteStoreAsync(name);
        }
    }

    public sealed record OrderingInput(int Orders);

    public sealed class Ordered : IAsyncResponsePayload
    {
        public int Order { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Asks for one order after the other.</summary>
    internal sealed class OrderingFlow(LosingShop shop) : IDurableFlow<OrderingInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, OrderingInput input)
        {
            for (var order = 1; order <= input.Orders; order++)
            {
                var number = order;
                var ordered = await flow.AwaitStepAsync<Ordered>($"order-{number}", id => shop.OrderAsync(number, id), timeout: TimeSpan.FromMinutes(5));
                if (ordered.Order != number)
                    throw new DurableFlowFailedException($"Order {number} was answered with {ordered.Order}.");
            }
        }
    }

    /// <summary>The remote system: takes the order, says so on the channel, and its reply to the call never arrives.</summary>
    internal sealed class LosingShop(IAsyncResponsePublisher publisher)
    {
        private int _requests;

        public int Requests => Volatile.Read(ref _requests);

        public async Task OrderAsync(int order, string correlationId)
        {
            Interlocked.Increment(ref _requests);
            await publisher.SetResponse(new Ordered { Order = order }, correlationId);
            throw new HttpRequestException("An error occurred while sending the request: the response ended prematurely.");
        }
    }
}
