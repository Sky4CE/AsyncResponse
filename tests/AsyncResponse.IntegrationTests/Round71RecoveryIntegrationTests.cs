using System.Collections.Concurrent;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using AsyncResponse.Transports.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>What the recovery callbacks of these tests call.</summary>
public interface IRound71Orders
{
    Task GoOnAsync(string correlationId);
}

/// <summary>What the remote system of these tests answers.</summary>
public sealed class Round71Answer : IAsyncResponsePayload
{
    public int N { get; set; }

    public RecoveryAction OnRecovery() => RecoveryAction.Resume;
}

/// <summary>Asks for a report, once for each execution that gets that far.</summary>
public sealed class Round71ReportFlow : IDurableFlow<string>
{
    public static readonly ConcurrentQueue<(string FlowId, string CorrelationId)> Requests = new();

    public Task ExecuteAsync(IDurableFlowContext flow, string input) => flow.AwaitStepAsync<Round71Answer>(
        "report",
        id =>
        {
            Requests.Enqueue((flow.FlowId, id));
            return Task.CompletedTask;
        },
        timeout: TimeSpan.FromMinutes(10));
}

/// <summary>
/// One process with a response queue on a real broker, the waits that another process has lost, and their callbacks. The remote
/// system answers through that queue, with <see cref="Send"/>.
/// </summary>
internal sealed class Round71OrdersHost : IRound71Orders, IAsyncDisposable
{
    public const string Answer = """{"N":1}""";

    public static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // Longer than any of these tests: a callback whose answer never comes is still waiting when the test gives up.
    private static readonly TimeSpan LongWait = TimeSpan.FromMinutes(10);

    private readonly ServiceProvider _services;
    private readonly IHostedService[] _hosted;

    public Round71OrdersHost(Action<IServiceCollection> configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IRound71Orders>(this);
        configure(services);
        _services = services.BuildServiceProvider();
        _hosted = [.. _services.GetServices<IHostedService>()];
    }

    public required Func<string, Task> Send { get; init; }

    public Func<Round71OrdersHost, string, Task> OnGoOn { get; set; } = static (_, _) => Task.CompletedTask;

    public ConcurrentQueue<string> Begun { get; } = new();

    public ConcurrentQueue<string> Ended { get; } = new();

    public IServiceProvider Services => _services;

    public async Task GoOnAsync(string correlationId)
    {
        Begun.Enqueue(correlationId);
        await OnGoOn(this, correlationId);
        Ended.Enqueue(correlationId);
    }

    /// <summary>Sends the next request, which the remote system answers at once, and waits for the answer.</summary>
    public Task AskAsync() => Services.GetRequiredService<IAsyncResponseBuilder>()
        .For<Round71Answer>()
        .WithTimeout(LongWait)
        .WaitAsync(context => Send(context.CorrelationId));

    /// <summary>Waits for the next response to <paramref name="correlationId"/>.</summary>
    public Task<Round71Answer> ReattachAsync(string correlationId) => Services.GetRequiredService<IAsyncResponseBuilder>()
        .For<Round71Answer>(correlationId)
        .WithTimeout(LongWait)
        .WaitAsync();

    public async Task StartAsync()
    {
        foreach (var service in _hosted)
            await service.StartAsync(CancellationToken.None);
    }

    public Task RegisterAsync(string correlationId) => Services.GetRequiredService<IRecoveryStateStore>().SaveAsync(
        correlationId,
        new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = correlationId,
            PayloadTypeFullName = typeof(Round71Answer).FullName,
            RegisteredAtUtc = DateTime.UtcNow,
            ResumeCallback = CallbackExpressionConverter.ToReflectionCall<IRound71Orders>(orders => orders.GoOnAsync(Placeholder.CorrelationId()))
        },
        TimeSpan.FromMinutes(30));

    /// <summary>
    /// A durable run of the next version, whose process has died while a step waited for <paramref name="correlationId"/>. No assembly
    /// here has the payload type of that step.
    /// </summary>
    public async Task LeaveARunOfTheNextVersionAsync(string flowId, string correlationId)
    {
        Assert.True(await Services.GetRequiredService<IFlowStateStore>().TryCreateAsync(
            flowId,
            new FlowState
            {
                FlowId = flowId,
                FlowTypeName = "Shop.ShippingFlow",
                Status = FlowRunStatus.Running,
                CreatedAtUtc = DateTime.UtcNow,
                Steps = new Dictionary<string, FlowStepState> { ["ship"] = new() { PendingCorrelationId = correlationId } }
            },
            TimeSpan.FromMinutes(30)));
        await Services.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            correlationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = correlationId,
                PayloadTypeFullName = "Shop.Contracts.V2.Shipment",
                RegisteredAtUtc = DateTime.UtcNow,
                ResumeCallback = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(
                    executor => executor.RecoverAsync(flowId, Placeholder.Payload<Round71Answer>()!, Placeholder.CorrelationId())),
                FailureCallback = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(
                    executor => executor.FailAsync(flowId, Placeholder.Exception(), Placeholder.CorrelationId()))
            },
            TimeSpan.FromMinutes(30));
    }

    public async Task UntilSomebodyWaitsAsync(string correlationId)
    {
        var waits = Services.GetRequiredService<IActiveSubscriberProbe>();
        await UntilAsync(async () => await waits.CountActiveSubscribersAsync(correlationId) > 0, () => $"nobody waits for '{correlationId}'");
    }

    public static async Task UntilAsync(Func<Task<bool>> condition, Func<string> otherwise)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < giveUp, otherwise());
            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }
    }

    public async ValueTask DisposeAsync()
    {
        using var giveUp = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        foreach (var service in Enumerable.Reverse(_hosted))
        {
            try
            {
                await service.StopAsync(giveUp.Token);
            }
            catch (OperationCanceledException)
            {
                // A callback that still waits when the test has failed.
            }
        }

        await _services.DisposeAsync();
    }
}

/// <summary>
/// Lost responses that arrive over Redis Streams at a subscriber with its default options, and callbacks that go on with another
/// wait. And a callback that publishes to the id it was called for, on two real channels.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71RecoveryIntegrationTests(DataBatchFixture fixture)
{
    private static string NewPrefix() => "r71-recovery-" + Guid.NewGuid().ToString("N");

    private static Round71OrdersHost BuildHost(IConnectionMultiplexer client, string prefix) => new(services =>
    {
        services.AddSingleton(client);
        services.AddAsyncResponse()
            .WithRedisChannel(options => options.KeyPrefix = prefix)
            .WithRedisTransport(options => options.KeyPrefix = prefix)
            .WithInMemoryDurableFlows();
    })
    {
        Send = id => client.GetDatabase().StreamAddAsync($"{prefix}:transport:response", [new("payload", Round71OrdersHost.Answer), new("correlationId", id)])
    };

    private static async Task CleanUpAsync(IConnectionMultiplexer client, string prefix)
    {
        foreach (var server in client.GetServers())
        {
            await foreach (var key in server.KeysAsync(pattern: $"{prefix}*"))
                await client.GetDatabase().KeyDeleteAsync(key);
        }
    }

    /// <summary>A redeploy has lost more waits than the subscriber has places (16), and each callback sends its order's next request.</summary>
    [Fact]
    public async Task CallbacksThatWaitForTheirNextAnswer_AllGetIt_AndSoDoesEverybodyElse()
    {
        const int lost = 24;
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        try
        {
            await using var host = BuildHost(client, prefix);
            host.OnGoOn = static (process, _) => process.AskAsync();
            var ids = Enumerable.Range(0, lost).Select(static i => $"order-{i:00}").ToArray();
            foreach (var id in ids)
                await host.RegisterAsync(id);
            await host.StartAsync();

            foreach (var id in ids)
                await host.Send(id);
            await Round71OrdersHost.UntilAsync(() => Task.FromResult(host.Begun.Count >= 16), () => $"only {host.Begun.Count} callbacks have begun");
            await host.AskAsync().WaitAsync(Round71OrdersHost.HangGuard);

            await Round71OrdersHost.UntilAsync(
                () => Task.FromResult(host.Ended.Count >= lost),
                () => $"{host.Begun.Count} of {lost} callbacks have begun and {host.Ended.Count} have ended");
            Assert.Equal(ids, host.Begun.Order());
        }
        finally
        {
            await CleanUpAsync(client, prefix);
        }
    }

    [Fact]
    public async Task ACallbackThatWaitsForItsOwnId_GetsTheNextResponseToIt()
    {
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        try
        {
            await using var host = BuildHost(client, prefix);
            host.OnGoOn = static (process, id) => process.ReattachAsync(id);
            await host.RegisterAsync("order");
            await host.StartAsync();

            await host.Send("order");
            await host.UntilSomebodyWaitsAsync("order");
            await host.Send("order");

            await Round71OrdersHost.UntilAsync(() => Task.FromResult(!host.Ended.IsEmpty), () => "the answer waits for the callback that waits for it");
            Assert.Equal(["order"], host.Begun);
        }
        finally
        {
            await CleanUpAsync(client, prefix);
        }
    }

    [Theory]
    [InlineData("Redis")]
    [InlineData("PostgreSQL")]
    public async Task ACallbackThatPublishesToItsOwnId_IsCalledOnce(string channel)
    {
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        var schema = prefix.Replace('-', '_');
        try
        {
            await using var host = new Round71OrdersHost(services =>
            {
                var builder = services.AddAsyncResponse().WithInMemoryTransport().WithInMemoryDurableFlows();
                if (channel is "Redis")
                {
                    services.AddSingleton<IConnectionMultiplexer>(client);
                    builder.WithRedisChannel(options => options.KeyPrefix = prefix);
                }
                else
                {
                    services.AddSingleton(_ => NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString));
                    builder.WithPostgreSqlChannel(options =>
                    {
                        options.SchemaName = schema;
                        options.NotificationChannel = $"{schema}_channel";
                        options.DeliveryConfirmationTimeout = TimeSpan.FromSeconds(1);
                    });
                }
            })
            {
                Send = static _ => Task.CompletedTask
            };
            host.OnGoOn = async (process, id) =>
            {
                if (process.Begun.Count < 20) // where nothing else ends it
                    await process.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Round71Answer(), id);
            };
            await host.StartAsync();
            await host.RegisterAsync("order");

            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Round71Answer(), "order").WaitAsync(Round71OrdersHost.HangGuard);

            Assert.Equal(["order"], host.Begun);
            Assert.Equal(["order"], host.Ended);
            Assert.Empty(await host.Services.GetRequiredService<IRecoveryStateStore>().GetAllAsync("order"));
        }
        finally
        {
            await CleanUpAsync(client, prefix);
            await using var database = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
            await using var drop = database.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }

    /// <summary>
    /// The refusal of an answer that is too large crosses the channel as a failure with a mark. The run ends over it, because the next
    /// answer to the same request would be no smaller.
    /// </summary>
    [Theory]
    [InlineData("Redis")]
    [InlineData("NATS")]
    [InlineData("PostgreSQL")]
    public async Task ADurableRun_EndsOverAnAnswerThatIsTooLarge(string channel)
    {
        const int budget = 64 * 1024;
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        var schema = prefix.Replace('-', '_');
        try
        {
            await using var host = new Round71OrdersHost(services =>
            {
                var builder = services.AddAsyncResponse(options => options.MaxInboundMessageChars = budget)
                    .WithInMemoryTransport()
                    .WithInMemoryDurableFlows()
                    .WithDurableFlow<Round71ReportFlow, string>();
                if (channel is "Redis")
                {
                    services.AddSingleton<IConnectionMultiplexer>(client);
                    builder.WithRedisChannel(options => options.KeyPrefix = prefix);
                }
                else if (channel is "NATS")
                {
                    services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString }));
                    builder.WithNatsChannel(options =>
                    {
                        options.SubjectPrefix = prefix;
                        options.RecoveryBucket = prefix;
                    });
                }
                else
                {
                    services.AddSingleton(_ => NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString));
                    builder.WithPostgreSqlChannel(options =>
                    {
                        options.SchemaName = schema;
                        options.NotificationChannel = $"{schema}_channel";
                    });
                }
            })
            {
                Send = static _ => Task.CompletedTask
            };
            await host.StartAsync();
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var flowId = await flows.StartAsync<Round71ReportFlow, string>("monthly", flowId: prefix);
            await Round71OrdersHost.UntilAsync(() => Task.FromResult(Requests(flowId).Length > 0), () => "the flow has sent no request");
            var id = Requests(flowId)[0];
            await host.UntilSomebodyWaitsAsync(id);

            await host.Services.GetRequiredService<IAsyncResponseIngress>()
                .HandleResponseMessageAsync($$"""{"N":1,"text":"{{new string('x', budget)}}"}""", id).WaitAsync(Round71OrdersHost.HangGuard);

            await Round71OrdersHost.UntilAsync(async () => (await flows.GetStateAsync(flowId))!.Status is not FlowRunStatus.Running, () => "the run goes on");
            var ledger = (await flows.GetStateAsync(flowId))!;
            Assert.Equal(FlowRunStatus.Failed, ledger.Status);
            Assert.Contains(nameof(AsyncResponseOptions.MaxInboundMessageChars), ledger.LastMessage, StringComparison.Ordinal);
            Assert.Single(Requests(flowId));
        }
        finally
        {
            await CleanUpAsync(client, prefix);
            await using var database = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
            await using var drop = database.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
            if (channel is "NATS")
            {
                await using var nats = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
                await new NatsKVContext(new NatsJSContext(nats)).DeleteStoreAsync(prefix);
            }
        }

        static string[] Requests(string flowId) => [.. Round71ReportFlow.Requests.Where(request => request.FlowId == flowId).Select(static request => request.CorrelationId)];
    }

    /// <summary>
    /// A queue delivers a message again when its visibility is over, here 20 seconds after the receive. The callback waits longer than
    /// that, and for the very id that it was called for: the same response once more would pass for the next one.
    /// </summary>
    [Fact]
    public async Task OnSqs_AResponseIsHeldForAsLongAsItsCallbackWaits()
    {
        using var sdk = new AmazonSQSClient(
            new BasicAWSCredentials("test", "test"),
            new AmazonSQSConfig { ServiceURL = fixture.LocalStackServiceUrl, AuthenticationRegion = "us-east-1" });
        var queue = (await sdk.CreateQueueAsync(new CreateQueueRequest
        {
            QueueName = NewPrefix(),
            Attributes = new Dictionary<string, string> { [QueueAttributeName.VisibilityTimeout] = "20" }
        })).QueueUrl;
        try
        {
            var got = 0;
            await using var host = new Round71OrdersHost(services =>
            {
                services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
                services.AddSingleton<IHostedService>(provider => new SqsResponseIngressSubscriber(
                    Microsoft.Extensions.Options.Options.Create(new SqsAsyncResponseOptions { ResponseQueue = queue }),
                    new SqsClientAdapter(sdk, ownsClient: false),
                    provider.GetRequiredService<IAsyncResponseIngress>(),
                    NullLogger<SqsResponseIngressSubscriber>.Instance));
            })
            {
                Send = _ => sdk.SendMessageAsync(queue, """{"N":1,"CorrelationId":"order"}""")
            };
            host.OnGoOn = async (process, id) => got = (await process.ReattachAsync(id)).N;
            await host.RegisterAsync("order");
            await host.StartAsync();
            await host.Send("order");
            await host.UntilSomebodyWaitsAsync("order");

            await Task.Delay(TimeSpan.FromSeconds(25)); // past the queue's visibility
            Assert.Empty(host.Ended);
            await sdk.SendMessageAsync(queue, """{"N":2,"CorrelationId":"order"}""");

            await Round71OrdersHost.UntilAsync(() => Task.FromResult(!host.Ended.IsEmpty), () => "the callback has not got the next answer");
            Assert.Equal(2, got);
            Assert.Equal(["order"], host.Begun);
        }
        finally
        {
            await sdk.DeleteQueueAsync(queue);
        }
    }
}
