using System.Globalization;
using System.Net;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.Transports.PostgreSQL;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The durable-flow context against real servers: what a flow is told when the channel is out of reach at the
/// moment it comes to an awaited step.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70FlowContextIntegrationTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The channel is down for the moment in which a flow reaches its first awaited step, while its store and its
    /// transport are up. The driver's exception must not reach the documented compensation as a failed step:
    /// nothing has been sent. The run waits for the channel instead, as part of the same attempt, and once the
    /// channel is back, it goes on.
    /// </summary>
    [Theory]
    [InlineData("redis")]
    [InlineData("sqlserver")]
    public async Task AChannelThatIsAwayWhenAStepIsReached_DoesNotRefundTheRun(string channel)
    {
        var name = $"r70_away_{channel}_{Guid.NewGuid():N}"[..36];
        await using var proxy = ProxyFor(channel);
        var charge = new ChargeProbe();
        using var host = BuildHost(channel, proxy, name, charge);
        await host.StartAsync();
        try
        {
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            await flows.StartAsync<ChargeFlow, ChargeInput>(new ChargeInput(1), name);
            await charge.Prepared.Task.WaitAsync(Guard);

            proxy.Cut();
            charge.GoOn.SetResult();
            var reached = await Task.WhenAny(charge.WaitsForChannel.Task, charge.AttemptFailed.Task, charge.Refunded.Task).WaitAsync(Guard);
            output.WriteLine($"flow code was told: {charge.Failure ?? "nothing"}");
            proxy.Restore();

            Assert.False(reached == charge.Refunded.Task, "a run was refunded for a request that was never sent");
            Assert.True(reached == charge.WaitsForChannel.Task, "the outage has cost the run an attempt");
            var correlationId = await charge.Sent.Task.WaitAsync(Guard);
            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Charged { Receipt = "r-1" }, correlationId);

            var finished = await FinishedAsync(flows, name);
            Assert.Equal(FlowRunStatus.Succeeded, finished.Status);
            Assert.Equal("\"r-1\"", finished.Values!["receipt"]);
            Assert.False(charge.Refunded.Task.IsCompleted);
            Assert.False(charge.AttemptFailed.Task.IsCompleted);
            Assert.Equal(1, charge.Requests);
        }
        finally
        {
            proxy.Restore();
            using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await host.StopAsync(budget.Token);
            await CleanUpAsync(channel, name);
        }
    }

    private FaultProxy ProxyFor(string channel)
    {
        if (channel == "sqlserver")
        {
            var address = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString).DataSource.Split(',');
            return new FaultProxy(address[0], int.Parse(address[1], CultureInfo.InvariantCulture));
        }

        return ConfigurationOptions.Parse(fixture.RedisConnectionString).EndPoints[0] switch
        {
            DnsEndPoint name => new FaultProxy(name.Host, name.Port),
            IPEndPoint address => new FaultProxy(address.Address.ToString(), address.Port),
            var other => throw new InvalidOperationException($"No proxy for {other}.")
        };
    }

    private IHost BuildHost(string channel, FaultProxy proxy, string name, ChargeProbe charge)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(charge);
        builder.Services.AddSingleton<IDurableFlowExecutionObserver>(charge);
        builder.Logging.AddProvider(charge);
        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString));
        var asyncResponse = builder.Services.AddAsyncResponse();
        if (channel == "sqlserver")
        {
            asyncResponse.WithSqlServerChannel(options =>
            {
                options.SchemaName = name;
                options.ConnectionString = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString)
                {
                    DataSource = $"{proxy.Host},{proxy.Port}",
                    ConnectTimeout = 5,
                    ConnectRetryCount = 0,
                    PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock
                }.ConnectionString;
            });
        }
        else
        {
            builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
            {
                var options = ConfigurationOptions.Parse(fixture.RedisConnectionString);
                options.EndPoints.Clear();
                options.EndPoints.Add(proxy.Host, proxy.Port);
                options.AbortOnConnectFail = false;
                (options.ConnectTimeout, options.SyncTimeout, options.AsyncTimeout) = (1000, 1000, 1000);
                return ConnectionMultiplexer.Connect(options);
            });
            asyncResponse.WithRedisChannel(options => options.KeyPrefix = name);
        }

        asyncResponse.WithPostgreSqlTransport(options =>
        {
            options.SchemaName = name;
            options.NotificationChannel = $"{name}_jobs";
            options.WorkerSubscriber.MaxDeliveryAttempts = 1000;
            options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(200);
        });
        asyncResponse.WithPostgreSqlDurableFlows(options =>
        {
            options.SchemaName = name;
            options.ConnectionString = fixture.PostgreSqlConnectionString;
        });
        asyncResponse.WithDurableFlow<ChargeFlow, ChargeInput>();
        return builder.Build();
    }

    private static async Task<FlowState> FinishedAsync(IDurableFlows flows, string flowId)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (true)
        {
            if (await flows.GetStateAsync(flowId) is { Status: not FlowRunStatus.Running } finished)
                return finished;
            await Task.Delay(100, guard.Token);
        }
    }

    private async Task CleanUpAsync(string channel, string name)
    {
        await using (var postgreSql = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString))
        await using (var drop = postgreSql.CreateCommand($"DROP SCHEMA IF EXISTS \"{name}\" CASCADE;"))
            await drop.ExecuteNonQueryAsync();

        if (channel == "sqlserver")
        {
            await using var connection = new SqlConnection(fixture.SqlServerConnectionString);
            await connection.OpenAsync();
            await using var tables = connection.CreateCommand();
            // SQL Server has no DROP SCHEMA ... CASCADE.
            tables.CommandText = $"""
                DECLARE @drop nvarchar(max) = N'';
                SELECT @drop += N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';'
                FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = N'{name}';
                SELECT @drop += N'DROP SEQUENCE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(q.name) + N';'
                FROM sys.sequences q JOIN sys.schemas s ON s.schema_id = q.schema_id WHERE s.name = N'{name}';
                IF SCHEMA_ID(N'{name}') IS NOT NULL
                    SET @drop += N'DROP SCHEMA ' + QUOTENAME(N'{name}') + N';';
                EXEC (@drop);
                """;
            await tables.ExecuteNonQueryAsync();
            return;
        }

        await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        foreach (var server in redis.GetServers())
        {
            await foreach (var key in server.KeysAsync(pattern: $"{name}*"))
                await redis.GetDatabase().KeyDeleteAsync(key);
        }
    }

    public sealed record ChargeInput(int Id);

    public sealed class Charged : IAsyncResponsePayload
    {
        public string? Receipt { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Charges remotely, and refunds as docs/durable-flows.md says when that fails.</summary>
    internal sealed class ChargeFlow(ChargeProbe probe) : IDurableFlow<ChargeInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ChargeInput input)
        {
            await flow.StepAsync("prepare", async () =>
            {
                probe.Prepared.TrySetResult();
                await probe.GoOn.Task;
            });

            var failure = flow.GetValue<string>("charge-failed");
            if (failure is null)
            {
                try
                {
                    var charged = await flow.AwaitStepAsync<Charged>("charge", probe.SendAsync, timeout: TimeSpan.FromMinutes(5));
                    await flow.SetValueAsync("receipt", charged.Receipt);
                }
                catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException))
                {
                    probe.Failure ??= ex.GetType().Name;
                    failure = ex.Message;
                    await flow.SetValueAsync("charge-failed", failure);
                }
            }

            if (failure is not null)
            {
                probe.Refunded.TrySetResult();
                throw new DurableFlowFailedException($"Charge failed and was refunded: {failure}");
            }
        }
    }

    /// <summary>What the flow of one test does and reports, and what the engine logs about it.</summary>
    internal sealed class ChargeProbe : IDurableFlowExecutionObserver, ILoggerProvider, ILogger
    {
        private int _requests;

        public TaskCompletionSource Prepared { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource GoOn { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AttemptFailed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The engine has said that the run waits until the channel is back.</summary>
        public TaskCompletionSource WaitsForChannel { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Refunded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<string> Sent { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Requests => Volatile.Read(ref _requests);

        /// <summary>The type of what flow code caught first.</summary>
        public volatile string? Failure;

        public Task SendAsync(string correlationId)
        {
            Interlocked.Increment(ref _requests);
            Sent.TrySetResult(correlationId);
            return Task.CompletedTask;
        }

        public ValueTask OnRunAttemptFailedAsync(DurableFlowRunEvent run)
        {
            AttemptFailed.TrySetResult();
            return default;
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel) && formatter(state, exception).Contains("cannot wait for the response to step", StringComparison.Ordinal))
                WaitsForChannel.TrySetResult();
        }

        public void Dispose()
        {
        }
    }
}
