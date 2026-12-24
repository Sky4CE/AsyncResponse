using AsyncResponse.Conformance;
using AsyncResponse.Sample;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>What the recovery callbacks of these tests call.</summary>
public interface IRound70RedisFlow
{
    Task ResumeAsync(OperationResult payload, string correlationId);
    Task FailAsync(Exception failure, string correlationId);
}

/// <summary>What the worker jobs of these tests call.</summary>
public interface IRound70RedisJobs
{
    Task RunAsync(string name);
    Task AnswerAsync(string correlationId);
}

/// <summary>
/// The Redis channel and transport against a real server: a response that meets a wait being handed over, jobs
/// beside a flow that waits, an acknowledgement that meets an outage, and a consumer that may not run scripts.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70RedisIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- a wait that is handed over

    [Theory]
    [InlineData("protocol=resp2")]
    [InlineData("protocol=resp3")]
    [InlineData("protocol=resp3,sharedSubscriptionConnection=true")]
    public async Task AResponseThatMeetsAHandOver_IsNotLost_OnASlowLink(string client)
    {
        // The UNSUBSCRIBE needs a tenth of a second to reach Redis, and the response is published meanwhile.
        var target = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        await using var link = new SlowLink(target.EndPoints[0], TimeSpan.FromMilliseconds(100));
        var slow = ConfigurationOptions.Parse($"{fixture.RedisConnectionString},{client}");
        slow.EndPoints.Clear();
        slow.EndPoints.Add(link.EndPoint);
        slow.ConnectTimeout = slow.AsyncTimeout = slow.SyncTimeout = 15_000;
        await using var waitingClient = await ConnectionMultiplexer.ConnectAsync(slow);
        await using var publishingClient = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var calls = new RecordingFlow();
        var prefix = NewPrefix();
        await using var waitingHost = BuildChannel(waitingClient, prefix, calls);
        await using var publishingHost = BuildChannel(publishingClient, prefix, calls);
        var waiter = await CreateWaiterAsync(waitingHost, "slow");

        var handOver = HandOverAsync(waiter);
        await Task.Delay(10);
        await publishingHost.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, "slow");
        await handOver.WaitAsync(HangGuard);

        // Either the wait has it, or its registration has been used, in case the publish was slower than the link.
        Assert.True(waiter.ResponseTask.IsCompletedSuccessfully ^ calls.Has("slow"), $"The wait ended as {waiter.ResponseTask.Status}, and the callback {(calls.Has("slow") ? "ran" : "did not run")}.");
        Assert.Empty(await publishingHost.GetRequiredService<IRecoveryStateStore>().GetAllAsync("slow"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ResponsesThatMeetAHandOver_AreNeverLost(bool inACluster)
    {
        var connection = inACluster ? await Round69RedisIntegrationTests.PrepareClusterAsync(fixture) : fixture.RedisConnectionString;
        await using var waitingClient = await ConnectionMultiplexer.ConnectAsync(connection);
        await using var publishingClient = await ConnectionMultiplexer.ConnectAsync(connection);
        var calls = new RecordingFlow();
        var prefix = NewPrefix();
        await using var waitingHost = BuildChannel(waitingClient, prefix, calls);
        await using var publishingHost = BuildChannel(publishingClient, prefix, calls);
        var publisher = publishingHost.GetRequiredService<IAsyncResponsePublisher>();
        var lost = new ConcurrentQueue<string>();
        var (kept, recovered) = (0, 0);

        foreach (var round in Enumerable.Range(0, 1_500).Chunk(50))
        {
            await Task.WhenAll(round.Select(async i =>
            {
                var id = $"round-{i}";
                var waiter = await CreateWaiterAsync(waitingHost, id);
                var publish = Task.Run(() => publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, id));
                var handOver = Task.Run(() => HandOverAsync(waiter));
                await Task.WhenAll(publish, handOver).WaitAsync(HangGuard);

                if (waiter.ResponseTask.IsCompletedSuccessfully)
                    Interlocked.Increment(ref kept);
                else if (calls.Has(id))
                    Interlocked.Increment(ref recovered);
                else
                    lost.Enqueue(id);
            }));
        }

        Assert.True(lost.IsEmpty, $"{lost.Count} of 1500 responses are lost ({kept} completed their wait, {recovered} were recovered), the first is {lost.FirstOrDefault()}.");
    }

    // ---------------------------------------------------------------- jobs beside a flow that waits

    [Fact]
    public async Task WhileAFlowWaits_TheNextJobRuns_AndItsAnswerMayComeFromOne()
    {
        // Default options: one job at a time.
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        var remote = new Remote();
        await using var host = await StartHostAsync(client, prefix, remote, withFlows: true);
        var flows = host.Services.GetRequiredService<IDurableFlows>();
        var builder = host.Services.GetRequiredService<IAsyncResponseBuilder>();

        var waits = await flows.StartAsync<AskingFlow, string>("somebody else");
        var question = await remote.AskedAsync(waits);
        await builder.EnqueueWorkerAsync<IRound70RedisJobs>(jobs => jobs.RunAsync("beside it"));
        await PollUntilAsync(() => Task.FromResult(remote.Ran.Contains("beside it")), "the job behind the waiting flow never ran");

        var answeredHere = await flows.StartAsync<AskingFlow, string>("a job");
        await PollUntilAsync(async () => (await flows.GetStateAsync(answeredHere))?.Status is FlowRunStatus.Succeeded, "the flow that waits for a job of its own host never got its answer");

        Assert.Equal(FlowRunStatus.Running, (await flows.GetStateAsync(waits))!.Status);
        await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, question);
        await PollUntilAsync(async () => (await flows.GetStateAsync(waits))?.Status is FlowRunStatus.Succeeded, "the waiting flow never went on");
        await PollUntilAsync(async () => await client.GetDatabase().StreamLengthAsync($"{prefix}:transport:worker") == 0, "a job was not settled");
        Assert.False(await client.GetDatabase().KeyExistsAsync($"{prefix}:transport:deadletter"));
    }

    // ---------------------------------------------------------------- attempts

    [Fact]
    public async Task TheDeliveryOfAJobThatOnlyWaits_IsOutOfTheCount_AndCountsAgainBeforeTheJobGoesOn()
    {
        // One attempt is all there is, and the first host loses Redis for good while the job waits.
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var (proxy, proxied) = await ConnectThroughAProxyAsync();
        await using var _ = proxy;
        await using var __ = proxied;
        var redis = direct.GetDatabase();
        var prefix = NewPrefix();
        var stream = $"{prefix}:transport:worker";
        var remote = new Remote();
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var goesOnWith = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        remote.OnRun = async () =>
        {
            var isOnTheSecondHost = remote.Ran.Count == 2;
            var slot = DeliverySlot.Current!; // what a flow does while a step waits
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
            if (isOnTheSecondHost)
                goesOnWith.SetResult(await CountedDeliveriesAsync(redis, stream));
        };
        static void OneAttempt(RedisAsyncResponseTransportOptions options)
        {
            options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            options.WorkerSubscriber.PendingMessageMinIdleTime = TimeSpan.FromSeconds(4);
            options.WorkerSubscriber.PendingClaimInterval = TimeSpan.FromMilliseconds(500);
        }

        await using var first = await StartHostAsync(proxied, prefix, remote, configure: OneAttempt);
        await first.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound70RedisJobs>(jobs => jobs.RunAsync("waits"));
        await PollUntilAsync(async () => !remote.Ran.IsEmpty && await CountedDeliveriesAsync(redis, stream) == 0, "the delivery of the waiting job still counts");
        proxy.Cut();

        await using var second = await StartHostAsync(direct, prefix, remote, configure: OneAttempt);
        await PollUntilAsync(() => Task.FromResult(remote.Ran.Count == 2), "the job was buried instead of being run again");
        await PollUntilAsync(async () => await CountedDeliveriesAsync(redis, stream) == 0, "the second delivery still counts");
        answer.SetResult();

        Assert.Equal(1, await goesOnWith.Task.WaitAsync(HangGuard));
        await PollUntilAsync(async () => await redis.StreamLengthAsync(stream) == 0, "the job was not settled");
        Assert.False(await redis.KeyExistsAsync($"{prefix}:transport:deadletter"));
    }

    [Fact]
    public async Task AWakeUpWhoseRunIsAliveInAnotherHost_IsKept_UntilThatRunHasEnded()
    {
        // The first host loses Redis for good and goes on with its run, whose lease it renews. One attempt is all there is.
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var (proxy, proxied) = await ConnectThroughAProxyAsync();
        await using var _ = proxy;
        await using var __ = proxied;
        var redis = direct.GetDatabase();
        var prefix = NewPrefix();
        var stream = $"{prefix}:transport:worker";
        var remote = new Remote();
        static void OneAttempt(RedisAsyncResponseTransportOptions options)
        {
            options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            options.WorkerSubscriber.PendingMessageMinIdleTime = TimeSpan.FromSeconds(3);
            options.WorkerSubscriber.PendingClaimInterval = TimeSpan.FromMilliseconds(500);
        }

        await using var first = await StartHostAsync(proxied, prefix, remote, withFlows: true, configure: OneAttempt);
        var flows = first.Services.GetRequiredService<IDurableFlows>();
        var run = await flows.StartAsync<NappingFlow, TimeSpan>(TimeSpan.FromSeconds(20));
        await PollUntilAsync(async () => await CountedDeliveriesAsync(redis, stream) == 0, "the delivery of the sleeping flow still counts");
        proxy.Cut();

        var store = first.Services.GetRequiredService<InMemoryFlowStateStore>();
        await using var second = await StartHostAsync(direct, prefix, remote, withFlows: true, configure: OneAttempt, store: store);
        await PollUntilAsync(async () => (await flows.GetStateAsync(run))?.Status is FlowRunStatus.Succeeded, "the run never ended");
        await PollUntilAsync(async () => await redis.StreamLengthAsync(stream) == 0, "the wake-up was not settled after its run had ended");

        Assert.Equal(1, remote.Naps);
        Assert.False(await redis.KeyExistsAsync($"{prefix}:transport:deadletter"));
    }

    // ---------------------------------------------------------------- settlements

    [Fact]
    public async Task AFinishedJobWhoseAcknowledgementMeetsAnOutage_IsNeitherRepeatedNorBuried()
    {
        var target = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        var (address, port) = AddressOf(target.EndPoints[0]);
        await using var proxy = new FaultProxy(address, port);
        var throughTheProxy = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        throughTheProxy.EndPoints.Clear();
        throughTheProxy.EndPoints.Add(proxy.Host, proxy.Port);
        throughTheProxy.AbortOnConnectFail = false;
        throughTheProxy.HeartbeatInterval = TimeSpan.FromMilliseconds(200);
        throughTheProxy.ReconnectRetryPolicy = new LinearRetry(200);
        throughTheProxy.AsyncTimeout = throughTheProxy.SyncTimeout = 2_000; // shorter than the outage: the client gives the ACK up
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var proxied = await ConnectionMultiplexer.ConnectAsync(throughTheProxy);
        var prefix = NewPrefix();
        var remote = new Remote();
        var peerListens = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        remote.OnRun = async () =>
        {
            await peerListens.Task.WaitAsync(HangGuard);
            proxy.Cut(); // the job is done, and Redis cannot be told
        };
        static void OneAttempt(RedisAsyncResponseTransportOptions options)
        {
            options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            options.WorkerSubscriber.PendingMessageMinIdleTime = TimeSpan.FromSeconds(20);
            options.WorkerSubscriber.PendingClaimInterval = TimeSpan.FromSeconds(1);
        }

        await using var worker = await StartHostAsync(proxied, prefix, remote, configure: OneAttempt);
        await worker.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound70RedisJobs>(jobs => jobs.RunAsync("once"));
        await PollUntilAsync(() => Task.FromResult(!remote.Ran.IsEmpty), "the job never ran");
        await using var peer = await StartHostAsync(direct, prefix, remote, configure: OneAttempt);
        peerListens.SetResult();
        await PollUntilAsync(() => Task.FromResult(!proxied.IsConnected), "the connection survived the cut");
        await Task.Delay(TimeSpan.FromSeconds(5));
        proxy.Restore();

        await PollUntilAsync(async () => await direct.GetDatabase().StreamLengthAsync($"{prefix}:transport:worker") == 0, "the job was not settled");
        Assert.Equal(["once"], remote.Ran);
        Assert.False(await direct.GetDatabase().KeyExistsAsync($"{prefix}:transport:deadletter"));
    }

    [Fact]
    public async Task AConsumerThatMayNotRunScripts_SettlesItsJobs()
    {
        await using var user = await Round69RedisIntegrationTests.RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all", "-@scripting");
        await using var consuming = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var publishing = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var prefix = NewPrefix();
        var remote = new Remote();
        await using var consumer = await StartHostAsync(consuming, prefix, remote, configure: options => options.WorkerSubscriber.PendingMessageMinIdleTime = TimeSpan.FromSeconds(2));
        await using var publisher = BuildHost(publishing, prefix, remote);

        for (var i = 0; i < 3; i++)
        {
            var name = $"job {i}";
            await publisher.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound70RedisJobs>(jobs => jobs.RunAsync(name));
        }

        await PollUntilAsync(() => Task.FromResult(remote.Ran.Count >= 3), "the jobs never ran");
        await PollUntilAsync(async () => await publishing.GetDatabase().StreamLengthAsync($"{prefix}:transport:worker") == 0, "the jobs were not settled");
        Assert.Equal(0, (await publishing.GetDatabase().StreamPendingAsync($"{prefix}:transport:worker", new RedisAsyncResponseTransportOptions().WorkerConsumerGroup)).PendingMessageCount);
        Assert.Equal(["job 0", "job 1", "job 2"], remote.Ran);
        Assert.False(await publishing.GetDatabase().KeyExistsAsync($"{prefix}:transport:deadletter"));
    }

    // ---------------------------------------------------------------- helpers

    private async Task<(FaultProxy Proxy, ConnectionMultiplexer Client)> ConnectThroughAProxyAsync()
    {
        var options = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        var (address, port) = AddressOf(options.EndPoints[0]);
        var proxy = new FaultProxy(address, port);
        options.EndPoints.Clear();
        options.EndPoints.Add(proxy.Host, proxy.Port);
        options.AbortOnConnectFail = false;
        options.AsyncTimeout = options.SyncTimeout = 2_000;
        return (proxy, await ConnectionMultiplexer.ConnectAsync(options));
    }

    /// <summary>How many deliveries Redis counts for the only pending entry, -1 without one.</summary>
    private static async Task<long> CountedDeliveriesAsync(IDatabase redis, string stream)
    {
        if (!await redis.KeyExistsAsync(stream))
            return -1;

        var pending = await redis.StreamPendingMessagesAsync(stream, new RedisAsyncResponseTransportOptions().WorkerConsumerGroup, 1, RedisValue.Null);
        return pending.Length == 0 ? -1 : pending[0].DeliveryCount;
    }

    private static string NewPrefix() => "r70-" + Guid.NewGuid().ToString("N");

    private static ServiceProvider BuildChannel(IConnectionMultiplexer client, string prefix, RecordingFlow calls)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(client);
        services.AddSingleton<IRound70RedisFlow>(calls);
        services.AddAsyncResponse().WithRedisChannel(options => options.KeyPrefix = prefix);
        return services.BuildServiceProvider();
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(IServiceProvider host, string correlationId)
        => host.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<OperationResult>(
            correlationId,
            Callback(nameof(IRound70RedisFlow.ResumeAsync), PlaceholderType.Payload),
            Callback(nameof(IRound70RedisFlow.FailAsync), PlaceholderType.Exception),
            timeout: TimeSpan.FromHours(1));

    private static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IRound70RedisFlow).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
    };

    private static Task HandOverAsync(IAsyncResponseWaiter<OperationResult> waiter)
        => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();

    private static ServiceProvider BuildHost(
        IConnectionMultiplexer client,
        string prefix,
        Remote remote,
        bool withFlows = false,
        Action<RedisAsyncResponseTransportOptions>? configure = null,
        InMemoryFlowStateStore? store = null)
    {
        var services = new ServiceCollection();
        if (store is not null)
            services.AddSingleton(store);
        services.AddLogging();
        services.AddSingleton(client);
        services.AddSingleton(remote);
        services.AddTransient<IRound70RedisJobs, Jobs>();
        var builder = services.AddAsyncResponse()
            .WithRedisChannel(options => options.KeyPrefix = prefix)
            .WithRedisTransport(options =>
            {
                options.KeyPrefix = prefix;
                configure?.Invoke(options);
            })
            .WithInMemoryDurableFlows(options =>
            {
                options.ExecutionLeaseDuration = TimeSpan.FromSeconds(3);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(1);
            });
        if (withFlows)
            builder.WithDurableFlow<AskingFlow, string>().WithDurableFlow<NappingFlow, TimeSpan>();
        return services.BuildServiceProvider();
    }

    private static async Task<RunningHost> StartHostAsync(
        IConnectionMultiplexer client,
        string prefix,
        Remote remote,
        bool withFlows = false,
        Action<RedisAsyncResponseTransportOptions>? configure = null,
        InMemoryFlowStateStore? store = null)
    {
        var host = new RunningHost(BuildHost(client, prefix, remote, withFlows, configure, store), client, prefix);
        foreach (var service in host.Hosted)
            await service.StartAsync(CancellationToken.None);
        return host;
    }

    private sealed class RunningHost(ServiceProvider services, IConnectionMultiplexer client, string prefix) : IAsyncDisposable
    {
        public IServiceProvider Services => services;

        public IReadOnlyList<IHostedService> Hosted { get; } = [.. services.GetServices<IHostedService>()];

        public async ValueTask DisposeAsync()
        {
            using var giveUp = new CancellationTokenSource(HangGuard);
            foreach (var service in Hosted.Reverse())
                await service.StopAsync(giveUp.Token);
            await services.DisposeAsync();
            try
            {
                await client.GetDatabase().KeyDeleteAsync([$"{prefix}:transport:worker", $"{prefix}:transport:response", $"{prefix}:transport:deadletter"]);
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // The client of the test's outage. The other host's one has cleaned up.
            }
        }
    }

    private static Task PollUntilAsync(Func<Task<bool>> condition, string failure) => Round69RedisIntegrationTests.PollUntilAsync(condition, failure);

    private static (string Host, int Port) AddressOf(EndPoint endPoint) => endPoint switch
    {
        DnsEndPoint name => (name.Host, name.Port),
        IPEndPoint ip => (ip.Address.ToString(), ip.Port),
        _ => throw new NotSupportedException(endPoint.ToString())
    };

    /// <summary>What the jobs and flows of a test have done.</summary>
    private sealed class Remote
    {
        private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _asked = new();

        private int _naps;

        public ConcurrentQueue<string> Ran { get; } = new();

        /// <summary>How often a flow has gone on after its nap.</summary>
        public int Naps => Volatile.Read(ref _naps);

        public void NapIsOver() => Interlocked.Increment(ref _naps);

        /// <summary>What a job goes on to do once it is noted.</summary>
        public Func<Task> OnRun { get; set; } = static () => Task.CompletedTask;

        public void Ask(string flowId, string correlationId) => Question(flowId).TrySetResult(correlationId);

        public Task<string> AskedAsync(string flowId) => Question(flowId).Task.WaitAsync(HangGuard);

        private TaskCompletionSource<string> Question(string flowId)
            => _asked.GetOrAdd(flowId, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    private sealed class Jobs(Remote remote, IAsyncResponsePublisher publisher) : IRound70RedisJobs
    {
        public Task RunAsync(string name)
        {
            remote.Ran.Enqueue(name);
            return remote.OnRun();
        }

        public Task AnswerAsync(string correlationId) => publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId);
    }

    /// <summary>Asks one question and waits for the answer, which comes from outside or from a job of the same host.</summary>
    private sealed class AskingFlow(Remote remote, IAsyncResponseBuilder builder) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string answeredBy)
            => await flow.AwaitStepAsync<OperationResult>("ask", async correlationId =>
            {
                if (answeredBy == "a job")
                    await builder.EnqueueWorkerAsync<IRound70RedisJobs>(jobs => jobs.AnswerAsync(correlationId));
                remote.Ask(flow.FlowId, correlationId);
            });
    }

    /// <summary>Sleeps in process, as every timer does on Redis.</summary>
    private sealed class NappingFlow(Remote remote) : IDurableFlow<TimeSpan>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, TimeSpan nap)
        {
            await flow.DelayAsync("nap", nap);
            remote.NapIsOver();
        }
    }

    private sealed class RecordingFlow : IRound70RedisFlow
    {
        private readonly ConcurrentDictionary<string, byte> _resumed = new();

        public bool Has(string correlationId) => _resumed.ContainsKey(correlationId);

        public Task ResumeAsync(OperationResult payload, string correlationId)
        {
            _resumed[correlationId] = 0;
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception failure, string correlationId) => Task.CompletedTask;
    }

    /// <summary>Forwards TCP both ways, each byte the given time after it came in.</summary>
    private sealed class SlowLink : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly EndPoint _target;
        private readonly TimeSpan _delay;
        private readonly Task _accepting;

        public SlowLink(EndPoint target, TimeSpan delay)
        {
            _target = target;
            _delay = delay;
            _listener.Start();
            EndPoint = (IPEndPoint)_listener.LocalEndpoint;
            _accepting = AcceptAsync();
        }

        public IPEndPoint EndPoint { get; }

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                    _ = ForwardAsync(await _listener.AcceptTcpClientAsync(_stop.Token));
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
            }
        }

        private async Task ForwardAsync(TcpClient client)
        {
            try
            {
                using (client)
                using (var server = new TcpClient())
                {
                    var (host, port) = AddressOf(_target);
                    await server.ConnectAsync(host, port, _stop.Token);
                    client.NoDelay = server.NoDelay = true;
                    await Task.WhenAny(PumpAsync(client.GetStream(), server.GetStream()), PumpAsync(server.GetStream(), client.GetStream()));
                }
            }
            catch (Exception)
            {
                // The connection is gone, or the test is over.
            }
        }

        private async Task PumpAsync(NetworkStream from, NetworkStream to)
        {
            var onTheWay = Channel.CreateUnbounded<(long SentAt, byte[] Bytes)>();
            var reading = Task.Run(async () =>
            {
                var buffer = new byte[64 * 1024];
                try
                {
                    int read;
                    while ((read = await from.ReadAsync(buffer, _stop.Token)) > 0)
                        onTheWay.Writer.TryWrite((Stopwatch.GetTimestamp(), buffer.AsSpan(0, read).ToArray()));
                }
                catch (Exception)
                {
                    // Closed.
                }
                finally
                {
                    onTheWay.Writer.TryComplete();
                }
            });

            await foreach (var (sentAt, bytes) in onTheWay.Reader.ReadAllAsync(_stop.Token))
            {
                var left = _delay - Stopwatch.GetElapsedTime(sentAt);
                if (left > TimeSpan.Zero)
                    await Task.Delay(left, _stop.Token);
                await to.WriteAsync(bytes, _stop.Token);
            }

            await reading;
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            await _accepting;
        }
    }
}
