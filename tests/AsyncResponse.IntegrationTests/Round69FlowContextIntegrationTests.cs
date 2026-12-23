using System.Transactions;
using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Net;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 against real servers: an awaited step of a durable flow that lives through deploys on a
/// transport that counts delivery attempts, what the deploys leave in the recovery stores, and an answer
/// that arrives while the flow store is out of reach.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69FlowContextIntegrationTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    /// <summary>A dead process's claim and lease lapse after this; nothing waits for it while the hand-over works.</summary>
    private static readonly TimeSpan Lapse = TimeSpan.FromSeconds(10);

    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(45);

    /// <summary>What a process has to stop in. A sixth of it goes to waits that may still get their answer.</summary>
    private static readonly TimeSpan StopBudget = TimeSpan.FromSeconds(6);

    /// <summary>
    /// Four processes in turn wait for an approval that never comes, on a transport that gives a delivery
    /// two attempts, and are stopped as a deploy stops them. Before, the third process gets nothing: the
    /// wake-up has been dead-lettered unrun, and the step's timeout never fires.
    /// </summary>
    [Fact]
    public async Task AnAwaitedStepThatOutlivesTheAttemptLimit_StillTimesOut()
    {
        await using var run = new Deployments(fixture, "deploys", stepTimeout: TimeSpan.FromSeconds(25));
        await run.StartFlowAsync();
        for (var deploy = 1; deploy <= 4; deploy++)
        {
            await using var process = await run.DeployAsync();
            var waits = await run.Probe.Waiting.WaitAsync(Guard);
            output.WriteLine($"process {deploy}: waits={waits}");
            if (!waits)
                break;
            Assert.Single(await run.RegistrationsAsync(process));
        }

        await using var last = await run.DeployAsync();
        var finished = await run.FinishedAsync(last);
        var deadLetters = await run.DeadLettersAsync();

        Assert.True(finished is not null, $"nobody acted on the step's timeout: the run is still Running, with {deadLetters} dead-lettered wake-up(s)");
        Assert.Equal(FlowRunStatus.Succeeded, finished.Status);
        Assert.Equal("\"nobody has answered\"", finished.Values!["outcome"]);
        Assert.Equal(0, deadLetters);
        Assert.Equal(1, run.Probe.Sent);
        Assert.Empty(await run.RegistrationsAsync(last));
    }

    /// <summary>
    /// A process is stopped in the middle of the step, and the next one gets the answer. What the first
    /// one registered is replaced, on a store with one row per registration and on the two that keep them
    /// in one value. Before, it stays, and is reported as a stuck flow a day later.
    /// </summary>
    [Theory]
    [InlineData("postgresql")]
    [InlineData("redis")]
    [InlineData("nats")]
    public async Task ADeployInTheMiddleOfAStep_LeavesNoRegistrationBehind(string channel)
    {
        await using var run = new Deployments(fixture, $"left_{channel}", stepTimeout: TimeSpan.FromMinutes(5), channel);
        await run.StartFlowAsync();
        Guid first;
        await using (var process = await run.DeployAsync())
        {
            Assert.True(await run.Probe.Waiting.WaitAsync(Guard), "the step was never reached");
            first = Assert.Single(await run.RegistrationsAsync(process)).RegistrationId;
        }

        await using var next = await run.DeployAsync();
        Assert.True(await run.Probe.Waiting.WaitAsync(Guard), "the next process did not take the wait up");
        Assert.NotEqual(first, Assert.Single(await run.RegistrationsAsync(next)).RegistrationId);

        await next.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Approval { By = "kim" }, run.Probe.CorrelationId!);
        var finished = await run.FinishedAsync(next);

        Assert.Equal(FlowRunStatus.Succeeded, finished?.Status);
        Assert.Equal("\"kim\"", finished!.Values!["outcome"]);
        Assert.Equal(1, run.Probe.Sent);
        Assert.Empty(await run.RegistrationsAsync(next));
    }

    /// <summary>
    /// The answer reaches the waiting step through Redis while the flow store, PostgreSQL behind a proxy,
    /// refuses every connection. Before, the answer is dropped and the step waits out its timeout.
    /// </summary>
    [Fact]
    public async Task AnAnswerThatArrivesWhileTheFlowStoreIsDown_IsStoredOnceItIsBack()
    {
        var target = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
        await using var proxy = new FaultProxy(target.Host!, target.Port);
        await using var run = new Deployments(fixture, "outage", stepTimeout: TimeSpan.FromMinutes(5), channel: "redis", flowStoreBehind: proxy);
        await using var process = await run.DeployAsync();
        await run.StartFlowAsync(process);
        Assert.True(await run.Probe.Waiting.WaitAsync(Guard), "the step was never reached");

        proxy.Cut();
        await process.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Approval { By = "kim" }, run.Probe.CorrelationId!);
        var held = await run.Probe.HoldsAResponse.Task.WaitAsync(TimeSpan.FromSeconds(20)).ContinueWith(static task => task.IsCompletedSuccessfully);
        output.WriteLine($"the execution holds the answer: {held}");
        proxy.Restore();

        var finished = await run.FinishedAsync(process);
        Assert.True(finished is not null, "the answer is gone: the run still waits for an id that has been answered");
        Assert.Equal(FlowRunStatus.Succeeded, finished.Status);
        Assert.Equal("\"kim\"", finished.Values!["outcome"]);
        Assert.Equal(1, run.Probe.Sent);
    }

    /// <summary>
    /// Flow code holds a <see cref="TransactionScope"/> around its wait, and the process is stopped. The stop
    /// rolls the scope back, but not the wake-up, so the next process gets the run. Before, the wake-up went
    /// with the scope: the queue was empty, and the run stranded.
    /// </summary>
    [Fact]
    public async Task ADeployDuringAWaitInsideATransactionScope_DoesNotStrandTheRun()
    {
        await using var run = new Deployments(fixture, "scope", stepTimeout: TimeSpan.FromMinutes(5));
        run.Probe.WaitsInsideAScope = true;
        await run.StartFlowAsync();
        await using (await run.DeployAsync())
            Assert.True(await run.Probe.Waiting.WaitAsync(Guard), "the step was never reached");

        await using var next = await run.DeployAsync();
        Assert.True(await run.Probe.Waiting.WaitAsync(Guard), "the run is stranded: its wake-up was rolled back with the scope that flow code held around the wait");
        await next.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Approval { By = "kim" }, run.Probe.CorrelationId!);
        var finished = await run.FinishedAsync(next);

        Assert.Equal(FlowRunStatus.Succeeded, finished?.Status);
        Assert.Equal("\"kim\"", finished!.Values!["outcome"]);
        Assert.Equal(1, run.Probe.Sent);
    }

    public sealed record ApprovalInput(int Id);

    public sealed class Approval : IAsyncResponsePayload
    {
        public string? By { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Asks for an approval, and goes on by itself when none comes in time.</summary>
    internal sealed class ApprovalFlow(ApprovalProbe probe) : IDurableFlow<ApprovalInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ApprovalInput input)
        {
            using var scope = probe.WaitsInsideAScope ? new TransactionScope(TransactionScopeAsyncFlowOption.Enabled) : null;
            string outcome;
            try
            {
                outcome = (await flow.AwaitStepAsync<Approval>("approval", probe.SendAsync, timeout: probe.StepTimeout)).By!;
            }
            catch (TimeoutException)
            {
                outcome = "nobody has answered";
            }

            await flow.SetValueAsync("outcome", outcome);
            scope?.Complete();
        }
    }

    /// <summary>What the flow does and reports, across the processes of one test.</summary>
    internal sealed class ApprovalProbe(TimeSpan stepTimeout) : IDurableFlowExecutionObserver, ILoggerProvider, ILogger
    {
        private int _sent;

        public TimeSpan StepTimeout => stepTimeout;

        public int Sent => Volatile.Read(ref _sent);

        /// <summary>Whether the flow holds a transaction scope around everything it does.</summary>
        public bool WaitsInsideAScope { get; set; }

        public volatile string? CorrelationId;

        /// <summary>Released each time an execution comes to wait for the approval.</summary>
        public SemaphoreSlim Waiting { get; } = new(0);

        public TaskCompletionSource HoldsAResponse { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task SendAsync(string correlationId)
        {
            Interlocked.Increment(ref _sent);
            CorrelationId = correlationId;
            return Task.CompletedTask;
        }

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            Waiting.Release();
            return default;
        }

        public ILogger CreateLogger(string categoryName) => this;

        public void Dispose()
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).Contains("holds a response for step", StringComparison.Ordinal))
                HoldsAResponse.TrySetResult();
        }
    }

    /// <summary>One flow, in a schema of its own, and the processes that run it one after the other.</summary>
    private sealed class Deployments(DataBatchFixture fixture, string name, TimeSpan stepTimeout, string channel = "postgresql", FaultProxy? flowStoreBehind = null) : IAsyncDisposable
    {
        private readonly string _schema = $"r69_{name}_{Guid.NewGuid():N}"[..Math.Min(40, name.Length + 37)];

        public ApprovalProbe Probe { get; } = new(stepTimeout);

        private string FlowId => $"approval-{_schema}";

        /// <summary>Starts the flow from <paramref name="process"/>, or from a process that runs no jobs.</summary>
        public async Task StartFlowAsync(Process? process = null)
        {
            await using var starter = process is null ? new Process(Build()) : null;
            await (process ?? starter!).Services.GetRequiredService<IDurableFlows>().StartAsync<ApprovalFlow, ApprovalInput>(new ApprovalInput(1), FlowId);
        }

        public async Task<Process> DeployAsync()
        {
            var host = Build();
            await host.StartAsync();
            return new Process(host);
        }

        /// <summary>The finished run, or <c>null</c> when it has not finished in time. Tolerates a store that is still coming back.</summary>
        public async Task<FlowState?> FinishedAsync(Process process)
        {
            var flows = process.Services.GetRequiredService<IDurableFlows>();
            var guard = Task.Delay(Guard);
            while (!guard.IsCompleted)
            {
                try
                {
                    if (await flows.GetStateAsync(FlowId) is { Status: not FlowRunStatus.Running } finished)
                        return finished;
                }
                catch (NpgsqlException)
                {
                }

                await Task.Delay(100);
            }

            return null;
        }

        public Task<IReadOnlyList<RecoveryState>> RegistrationsAsync(Process process)
            => process.Services.GetRequiredService<IRecoveryStateStore>().GetAllAsync(Probe.CorrelationId!);

        public async Task<long> DeadLettersAsync()
        {
            await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
            await using var command = dataSource.CreateCommand($"SELECT count(*) FROM \"{_schema}\".\"asyncresponse_transport_messages\" WHERE queue = 'deadletter';");
            return Convert.ToInt64(await command.ExecuteScalarAsync());
        }

        private IHost Build()
        {
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Logging.AddProvider(Probe);
            builder.Services.AddSingleton(Probe);
            builder.Services.AddSingleton<IDurableFlowExecutionObserver>(Probe);
            // Without a shared data source the flow store opens its own connections, through the proxy.
            if (flowStoreBehind is null)
                builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString));

            var asyncResponse = builder.Services.AddAsyncResponse();
            switch (channel)
            {
                case "redis":
                    builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(fixture.RedisConnectionString));
                    asyncResponse.WithRedisChannel(options => options.KeyPrefix = _schema);
                    break;
                case "nats":
                    builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString }));
                    asyncResponse.WithNatsChannel(options =>
                    {
                        options.SubjectPrefix = _schema;
                        options.RecoveryBucket = _schema;
                    });
                    break;
                default:
                    asyncResponse.WithPostgreSqlChannel(options =>
                    {
                        options.SchemaName = _schema;
                        options.NotificationChannel = $"{_schema}_channel";
                    });
                    break;
            }

            if (flowStoreBehind is null)
            {
                asyncResponse.WithPostgreSqlTransport(options =>
                {
                    options.SchemaName = _schema;
                    options.NotificationChannel = $"{_schema}_jobs";
                    options.LockTimeout = Lapse;
                    options.HostShutdownTimeout = StopBudget;
                    options.WorkerSubscriber.MaxDeliveryAttempts = 2;
                    options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(100);
                });
            }
            else
            {
                asyncResponse.WithRedisTransport(options =>
                {
                    options.KeyPrefix = $"{_schema}:jobs";
                    options.HostShutdownTimeout = StopBudget;
                    options.WorkerSubscriber.PendingMessageMinIdleTime = TimeSpan.FromSeconds(3);
                    options.WorkerSubscriber.PendingClaimInterval = TimeSpan.FromMilliseconds(500);
                });
            }

            asyncResponse.WithPostgreSqlDurableFlows(options =>
            {
                options.SchemaName = _schema;
                options.ExecutionLeaseDuration = Lapse;
                options.ExecutionLeaseRenewInterval = Lapse / 5;
                if (flowStoreBehind is { } proxy)
                {
                    options.ConnectionString = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString)
                    {
                        Host = proxy.Host,
                        Port = proxy.Port,
                        Timeout = 5
                    }.ConnectionString;
                }
            });
            asyncResponse.WithDurableFlow<ApprovalFlow, ApprovalInput>();
            return builder.Build();
        }

        public async ValueTask DisposeAsync()
        {
            await using (var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString))
            await using (var drop = dataSource.CreateCommand($"DROP SCHEMA IF EXISTS \"{_schema}\" CASCADE;"))
                await drop.ExecuteNonQueryAsync();

            if (channel == "redis")
            {
                await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
                foreach (var server in redis.GetServers())
                {
                    await foreach (var key in server.KeysAsync(pattern: $"{_schema}*"))
                        await redis.GetDatabase().KeyDeleteAsync(key);
                }
            }
            else if (channel == "nats")
            {
                await using var nats = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
                await nats.CreateKeyValueStoreContext().DeleteStoreAsync(_schema);
            }
        }
    }

    /// <summary>One process of the application. Its disposal is a deploy: stopped within its budget, then gone.</summary>
    private sealed class Process(IHost host) : IAsyncDisposable
    {
        public IServiceProvider Services => host.Services;

        public async ValueTask DisposeAsync()
        {
            using (var budget = new CancellationTokenSource(StopBudget))
            {
                try
                {
                    await host.StopAsync(budget.Token);
                }
                catch (OperationCanceledException)
                {
                    // Something did not finish in time, as in a real shutdown.
                }
            }

            if (host is IAsyncDisposable disposable)
                await disposable.DisposeAsync();
            else
                host.Dispose();
        }
    }
}
