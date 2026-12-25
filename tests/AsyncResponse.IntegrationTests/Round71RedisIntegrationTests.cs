using AsyncResponse.Conformance;
using AsyncResponse.Sample;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using System.Collections.Concurrent;
using System.Net;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>What the recovery callbacks of these tests call.</summary>
public interface IRound71RedisFlow
{
    Task ResumeAsync(OperationResult payload, string correlationId);
    Task FailAsync(Exception failure, string correlationId);
}

/// <summary>
/// The Redis channel against a real server: waits that end while Redis is away, a publish right after an outage, many
/// waits on one correlation id, a foreign key under the prefix, and what a lost pub/sub connection leaves in the log.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71RedisIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly string _prefix = "r71-" + Guid.NewGuid().ToString("N");
    private readonly RecordingFlow _calls = new();
    private readonly LogLines _logs = new();

    [Fact]
    public async Task WaitsThatEndWhileRedisIsAway_LeaveNoRegistrationBehind()
    {
        // Their process is cut off, and the publisher's is not. The answers come after the outage.
        await using var publishingClient = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var (proxy, waitingClient) = await ConnectThroughAProxyAsync();
        await using var _ = proxy;
        await using var __ = waitingClient;
        await using var publishingHost = BuildHost(publishingClient);
        await using var waitingHost = BuildHost(waitingClient);
        var registrations = publishingHost.GetRequiredService<IRecoveryStateStore>();
        var ids = Enumerable.Range(0, 20).Select(static i => $"wait-{i}").ToArray();
        var waiters = await Task.WhenAll(ids.Select(id => CreateWaiterAsync(waitingHost, id, TimeSpan.FromSeconds(5))));

        proxy.Cut();
        await PollUntilAsync(() => Task.FromResult(!waitingClient.IsConnected), "the connection survived the cut");
        Task ends = Task.WhenAll(waiters.Select(static waiter => waiter.ResponseTask));
        await ends.WaitAsync(HangGuard).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
        Assert.All(waiters, static waiter => Assert.IsType<TimeoutException>(waiter.ResponseTask.Exception?.InnerException));
        await Task.WhenAll(waiters.Select(static waiter => waiter.DisposeAsync().AsTask())).WaitAsync(HangGuard); // each has had its one try by now
        Assert.NotEmpty(await registrations.GetAllAsync(ids[0]));
        proxy.Restore();

        foreach (var id in ids)
            await PollUntilAsync(async () => (await registrations.GetAllAsync(id)).Count == 0, "a wait that is over is still registered");
        foreach (var id in ids)
            await publishingHost.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, id);
        Assert.Empty(_calls.Resumed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the application publishes for the first time, on a client that it had before the outage
    public async Task APublishRightAfterAnOutage_ServesAWaiterWhoseProcessNeedsLonger(bool theChannelIsYounger)
    {
        // The outage cuts both processes off, and the publisher's is back first.
        var (publishersProxy, publishingClient) = await ConnectThroughAProxyAsync();
        await using var _ = publishersProxy;
        await using var __ = publishingClient;
        var (waitersProxy, waitingClient) = await ConnectThroughAProxyAsync();
        await using var ___ = waitersProxy;
        await using var ____ = waitingClient;
        await using var publishingHost = BuildHost(publishingClient);
        if (!theChannelIsYounger)
            publishingHost.GetRequiredService<IAsyncResponsePublisher>();
        await using var waitingHost = BuildHost(waitingClient);
        await using var waiter = await CreateWaiterAsync(waitingHost, "late", TimeSpan.FromHours(1));
        publishersProxy.Cut();
        waitersProxy.Cut();
        await PollUntilAsync(() => Task.FromResult(!publishingClient.IsConnected && !waitingClient.IsConnected), "a connection survived the cut");

        // Until the server has noticed as well, it counts the lost connection as a receiver, and the response goes with it.
        await using var observer = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await PollUntilAsync(
            async () => await observer.GetServers()[0].SubscriptionSubscriberCountAsync(RedisChannel.Literal($"{_prefix}:response:late")) == 0,
            "the server still counts the waiter that has been cut off");
        publishersProxy.Restore();
        await PollUntilAsync(() => Task.FromResult(publishingClient.IsConnected), "the publisher's process did not come back");

        var publish = publishingHost.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, "late");
        await PollUntilAsync(() => Task.FromResult(publish.IsCompleted || _logs.Has("may not have subscribed again yet")), "the publish neither ended nor waited");
        waitersProxy.Restore();

        await publish.WaitAsync(HangGuard);
        Assert.Empty(_calls.Resumed);
        Assert.True(_logs.Has("may not have subscribed again yet"), "The publish has not waited for anybody.");
        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask.WaitAsync(HangGuard)).Status);
    }

    [Fact]
    public async Task TwentyWaitsOnOneId_AllGetTheAnswer_AndCleanUpTogether()
    {
        // 61 messages for each, 1,220 for the process.
        await using var publishingClient = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var waitingClient = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var publishingHost = BuildHost(publishingClient);
        await using var waitingHost = BuildHost(waitingClient);
        var publisher = publishingHost.GetRequiredService<IAsyncResponsePublisher>();
        var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiters = new List<IAsyncResponseWaiter<OperationResult>>();
        for (var i = 0; i < 20; i++)
        {
            waiters.Add(await CreateWaiterAsync(waitingHost, "watched", TimeSpan.FromHours(1), async payload =>
            {
                await busy.Task;
                return payload.Status is OperationStatus.Completed;
            }));
        }

        for (var i = 0; i < 60; i++)
            await publisher.SetResponse(new OperationResult { Status = OperationStatus.Running }, "watched");
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "watched");
        var profile = new ProfilingSession();
        waitingClient.RegisterProfiler(() => profile);
        busy.SetResult();

        foreach (var waiter in waiters)
            Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask.WaitAsync(HangGuard)).Status);
        await Task.WhenAll(waiters.Select(static waiter => waiter.DisposeAsync().AsTask())).WaitAsync(HangGuard);
        Assert.Empty(await publishingHost.GetRequiredService<IRecoveryStateStore>().GetAllAsync("watched"));

        // Each transaction holds the connection for a round trip, also one that loses its race. Here none does.
        Assert.DoesNotContain(profile.FinishProfiling(), static command => command.Command is "UNWATCH" or "DISCARD");
    }

    [Fact]
    public async Task AKeyOfAnotherTypeUnderThePrefix_HidesNoRegistration()
    {
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var host = BuildHost(client);
        var waiters = await Task.WhenAll(Enumerable.Range(0, 5).Select(i => CreateWaiterAsync(host, $"wait-{i}", TimeSpan.FromHours(1))));
        await client.GetDatabase().HashSetAsync($"{_prefix}:recovery:stats", "count", 1);
        var seen = 0;

        try
        {
            var failure = await Record.ExceptionAsync(async () =>
            {
                await foreach (var registration in host.GetRequiredService<IRecoveryStateScanner>().ScanAsync())
                    seen++;
            });

            Assert.Equal(1, Assert.IsType<RecoveryStateScanUnreadableException>(failure).UnreadableCount);
            Assert.Equal(5, seen);
            Assert.True(_logs.Has($"{_prefix}:recovery:stats"));
        }
        finally
        {
            await client.GetDatabase().KeyDeleteAsync($"{_prefix}:recovery:stats");
            foreach (var waiter in waiters)
                await waiter.DisposeAsync();
        }
    }

    /// <summary>
    /// Redis carries the responses only, and goes away. The flow has not asked yet, and its delivery does not fail. Once
    /// Redis is back it asks, and ends under the attempt that it began with.
    /// </summary>
    [Fact]
    public async Task AFlowThatReachesItsWaitWhileRedisIsAway_GoesOnWithIt_UnderTheSameAttempt()
    {
        var (proxy, client) = await ConnectThroughAProxyAsync();
        await using var _ = proxy;
        await using var __ = client;
        var asked = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Logging.AddProvider(_logs);
        builder.Services.AddSingleton<IConnectionMultiplexer>(client);
        builder.Services.AddSingleton(asked);
        builder.Services.AddAsyncResponse()
            .WithRedisChannel(options => options.KeyPrefix = _prefix)
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows()
            .WithDurableFlow<AskingFlow, string>();
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            proxy.Cut();
            await PollUntilAsync(() => Task.FromResult(!client.IsConnected), "the connection survived the cut");
            var flow = await flows.StartAsync<AskingFlow, string>("how are you");
            await PollUntilAsync(() => Task.FromResult(_logs.Has("because the response channel is out of reach")), "the flow does not wait for the channel");
            Assert.False(asked.Task.IsCompleted);

            proxy.Restore();
            var question = await asked.Task.WaitAsync(HangGuard);
            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, question);

            await PollUntilAsync(async () => (await flows.GetStateAsync(flow))?.Status is FlowRunStatus.Succeeded, "the flow has not ended");
            Assert.Equal(1, (await flows.GetStateAsync(flow))!.Attempts);
        }
        finally
        {
            proxy.Restore();
            await host.StopAsync();
        }
    }

    /// <summary>Asks one question and waits for the answer.</summary>
    public sealed class AskingFlow(TaskCompletionSource<string> asked) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input)
            => flow.AwaitStepAsync<OperationResult>("question", id => { asked.TrySetResult(id); return Task.CompletedTask; }, TimeSpan.FromMinutes(5));
    }

    [Theory]
    [InlineData("protocol=resp2")]
    [InlineData("protocol=resp3")]
    [InlineData("protocol=resp3,sharedSubscriptionConnection=true")] // one connection for commands and pub/sub
    public async Task APubSubConnectionThatRedisCloses_IsReportedWithTheNumberOfOpenWaits(string client)
    {
        // As it does when more waits in the connection than client-output-buffer-limit pubsub allows.
        await using var user = await Round69RedisIntegrationTests.RedisUser.CreateAsync($"{fixture.RedisConnectionString},{client}", "+@all");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var host = BuildHost(multiplexer);
        await using var first = await CreateWaiterAsync(host, "first", TimeSpan.FromHours(1));
        await using var second = await CreateWaiterAsync(host, "second", TimeSpan.FromHours(1));

        await user.KillAsync("TYPE", "pubsub");

        await PollUntilAsync(() => Task.FromResult(_logs.Has("The pub/sub connection to Redis")), "nothing says that responses may be lost");
        Assert.True(_logs.Has("while 2 waits of this process were open"));
    }

    // ---------------------------------------------------------------- helpers

    private async Task<(FaultProxy Proxy, ConnectionMultiplexer Client)> ConnectThroughAProxyAsync()
    {
        var options = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        var proxy = options.EndPoints[0] switch
        {
            DnsEndPoint name => new FaultProxy(name.Host, name.Port),
            IPEndPoint ip => new FaultProxy(ip.Address.ToString(), ip.Port),
            var other => throw new NotSupportedException(other.ToString())
        };
        options.EndPoints.Clear();
        options.EndPoints.Add(proxy.Host, proxy.Port);
        options.AbortOnConnectFail = false;
        options.AsyncTimeout = options.SyncTimeout = 2_000;
        options.ReconnectRetryPolicy = new LinearRetry(500);
        return (proxy, await ConnectionMultiplexer.ConnectAsync(options));
    }

    private ServiceProvider BuildHost(IConnectionMultiplexer client)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(_logs));
        services.AddSingleton(client);
        services.AddSingleton<IRound71RedisFlow>(_calls);
        services.AddAsyncResponse().WithRedisChannel(options => options.KeyPrefix = _prefix);
        return services.BuildServiceProvider();
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(
        IServiceProvider host,
        string correlationId,
        TimeSpan timeout,
        Func<OperationResult, ValueTask<bool>>? until = null)
        => host.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<OperationResult>(
            correlationId,
            Callback(nameof(IRound71RedisFlow.ResumeAsync), PlaceholderType.Payload),
            Callback(nameof(IRound71RedisFlow.FailAsync), PlaceholderType.Exception),
            until,
            timeout);

    private static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IRound71RedisFlow).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
    };

    private static Task PollUntilAsync(Func<Task<bool>> condition, string failure) => Round69RedisIntegrationTests.PollUntilAsync(condition, failure);

    private sealed class RecordingFlow : IRound71RedisFlow
    {
        public ConcurrentQueue<string> Resumed { get; } = new();

        public Task ResumeAsync(OperationResult payload, string correlationId)
        {
            Resumed.Enqueue(correlationId);
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception failure, string correlationId)
        {
            Resumed.Enqueue("failed " + correlationId);
            return Task.CompletedTask;
        }
    }

    /// <summary>Every line that the hosts of a test log at Information or above.</summary>
    private sealed class LogLines : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<string> _lines = new();

        public bool Has(string text) => _lines.Any(line => line.Contains(text, StringComparison.Ordinal));

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                _lines.Enqueue(formatter(state, exception));
        }

        public void Dispose()
        {
        }
    }
}
