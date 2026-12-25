using AsyncResponse.Conformance;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>What the worker jobs of these tests call.</summary>
public interface IRound71RedisJobs
{
    Task RunAsync(string name);
}

/// <summary>
/// The Redis Streams transport against a real server: what a stop leaves behind, how soon failed jobs run again, a server that
/// refuses a command, an outage under early ACK, and the first job of a host that is still starting.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71RedisTransportIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly string Group = new RedisAsyncResponseTransportOptions().WorkerConsumerGroup;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStop_LeavesNothingBehindThatAPeerHasToWaitFor(bool earlyAck)
    {
        // The replies are a fifth of a second on their way. When the test sees that Redis has handed entries out, the
        // subscriber does not know of them yet, and is stopped.
        var target = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        await using var link = new SlowReplies(target.EndPoints[0], TimeSpan.FromMilliseconds(200));
        var slow = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        slow.EndPoints.Clear();
        slow.EndPoints.Add(link.EndPoint);
        slow.ConnectTimeout = slow.AsyncTimeout = slow.SyncTimeout = 15_000;
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var far = await ConnectionMultiplexer.ConnectAsync(slow);
        var redis = direct.GetDatabase();
        await using var queue = new Queue(redis);
        await redis.StreamCreateConsumerGroupAsync(queue.Stream, Group, StreamPosition.Beginning);
        var ran = new ConcurrentQueue<string>();
        void Configure(RedisSubscriberOptions options)
        {
            if (earlyAck)
                options.UseAckAfterEnqueue(1, 64, TimeSpan.FromSeconds(10));
        }

        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 20; i++)
                await redis.StreamAddAsync(queue.Stream, "payload", $"{round}/{i}");
            using var stopping = queue.Worker(far, ran, Configure);
            await stopping.StartAsync(CancellationToken.None);
            var started = Stopwatch.GetTimestamp();
            while (!(await queue.PendingAsync()).Any(static entry => IsOfASubscriber(entry.ConsumerName.ToString())))
            {
                Assert.True(Stopwatch.GetElapsedTime(started) < HangGuard, "no entry was handed out");
                await Task.Delay(10);
            }

            await stopping.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

            var pending = await queue.PendingAsync();
            Assert.True(pending.Length > 0 || !earlyAck); // a batch takes seconds to be accepted on that link
            Assert.All(pending, static entry => Assert.Equal(0, entry.DeliveryCount));
            Assert.Equal(pending.Length, (await queue.PendingAsync(idleFor: TimeSpan.FromMinutes(1))).Length); // a peer with twice the default would take them
            Assert.DoesNotContain(await redis.StreamConsumerInfoAsync(queue.Stream, Group), static consumer => IsOfASubscriber(consumer.Name));
        }

        using var peer = queue.Worker(direct, ran);
        await peer.StartAsync(CancellationToken.None);
        await PollAsync(async () => await redis.StreamLengthAsync(queue.Stream) == 0, "the peer did not work the queue off");
        await peer.StopAsync(CancellationToken.None);

        Assert.Equal(60, ran.Count);
        Assert.Equal(60, ran.Distinct().Count());
        Assert.False(await redis.KeyExistsAsync(queue.DeadLetters));

        static bool IsOfASubscriber(string consumer) => consumer.EndsWith("-worker", StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFlowWhoseStepOutlastsTheStopOfItsHost_IsLeftToAPeerAtOnce()
    {
        // The real order of a stop: the application is told, its services are stopped one after the other, and then the step ends and the
        // flow comes to a timer, for which Redis has nothing.
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = client.GetDatabase();
        await using var queue = new Queue(redis);
        var step = new StepAtWork();
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services
            .AddSingleton<IConnectionMultiplexer>(client)
            .AddSingleton(step)
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithRedisTransport(options => options.KeyPrefix = queue.Prefix)
            .WithInMemoryDurableFlows()
            .WithDurableFlow<StepAndTimerFlow, string>();
        using var host = builder.Build();
        await host.StartAsync(CancellationToken.None).WaitAsync(HangGuard);
        await host.Services.GetRequiredService<IDurableFlows>().StartAsync<StepAndTimerFlow, string>("order");
        await step.Begun.Task.WaitAsync(HangGuard);
        Assert.Equal(1, Assert.Single(await queue.PendingAsync()).DeliveryCount);

        // The step has the only place, so nothing but the subscriber's own stop ends its loop.
        var states = host.Services.GetRequiredService<SubscriberStates>();
        var stopping = host.StopAsync(CancellationToken.None);
        await PollAsync(
            () => Task.FromResult(states.All.Any(static state => state is { Role: "worker", Condition: SubscriberCondition.Paused })),
            "the worker subscriber was not stopped");
        step.Ends.SetResult();
        await stopping.WaitAsync(HangGuard);

        var entry = Assert.Single(await queue.PendingAsync(idleFor: TimeSpan.FromMinutes(1))); // a peer with twice the default would take it
        Assert.Equal(0, entry.DeliveryCount);
        Assert.DoesNotContain(
            await redis.StreamConsumerInfoAsync(queue.Stream, Group),
            static consumer => consumer.Name.EndsWith("-worker", StringComparison.Ordinal));
    }

    [Fact]
    public async Task JobsThatHaveFailed_AreAllTakenUp_ByOneScan()
    {
        // The scan at the start is the only one within the hour.
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = client.GetDatabase();
        await using var queue = new Queue(redis);
        for (var i = 0; i < 100; i++)
            await redis.StreamAddAsync(queue.Stream, "payload", $"job {i}");
        static void Configure(RedisSubscriberOptions options)
        {
            options.PendingMessageMinIdleTime = TimeSpan.FromSeconds(2);
            options.PendingClaimInterval = TimeSpan.FromHours(1);
        }

        var failed = 0;
        using (var failing = queue.Worker(client, _ =>
               {
                   Interlocked.Increment(ref failed);
                   throw new InvalidOperationException("What the jobs need is away.");
               }, Configure))
        {
            await failing.StartAsync(CancellationToken.None);
            await PollAsync(() => Task.FromResult(Volatile.Read(ref failed) == 100), "the jobs did not run");
            await failing.StopAsync(CancellationToken.None);
        }

        await PollAsync(async () => (await queue.PendingAsync(idleFor: TimeSpan.FromSeconds(2))).Length == 100, "the failed jobs did not get old enough");
        var ran = new ConcurrentQueue<string>();
        using var next = queue.Worker(client, ran, Configure);
        await next.StartAsync(CancellationToken.None);
        await PollAsync(async () => await redis.StreamLengthAsync(queue.Stream) == 0, $"the failed jobs were not all taken up, but {ran.Count}");
        await next.StopAsync(CancellationToken.None);

        Assert.Equal(Enumerable.Range(0, 100).Select(static i => $"job {i}"), ran);
    }

    [Fact]
    public async Task AConsumerThatMayNotCreateGroups_WorksWithTheOneThatIsThere()
    {
        // A server without free memory refuses the same command, but this one is shared with every other test.
        await using var user = await Round69RedisIntegrationTests.RedisUser.CreateAsync(fixture.RedisConnectionString, "+@all", "-xgroup");
        await using var restricted = await ConnectionMultiplexer.ConnectAsync(user.Options);
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = direct.GetDatabase();
        await using var queue = new Queue(redis);
        var ran = new ConcurrentQueue<string>();
        using var subscriber = queue.Worker(restricted, ran);

        await subscriber.StartAsync(CancellationToken.None);
        await redis.StreamAddAsync(queue.Stream, "payload", "job");
        await redis.StreamCreateConsumerGroupAsync(queue.Stream, Group, StreamPosition.Beginning);
        await PollAsync(async () => await redis.StreamLengthAsync(queue.Stream) == 0, "the job did not run");
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(["job"], ran);
    }

    [Fact]
    public async Task AnOutageOfSeconds_CostsNoAcknowledgedJobItsCopy()
    {
        // Each job needs the same Redis, so those that run meanwhile fail.
        var options = ConfigurationOptions.Parse(fixture.RedisConnectionString);
        var (address, port) = AddressOf(options.EndPoints[0]);
        await using var proxy = new FaultProxy(address, port);
        options.EndPoints.Clear();
        options.EndPoints.Add(proxy.Host, proxy.Port);
        options.AbortOnConnectFail = false;
        options.HeartbeatInterval = TimeSpan.FromMilliseconds(200);
        options.ReconnectRetryPolicy = new LinearRetry(200);
        options.AsyncTimeout = options.SyncTimeout = 1_000;
        await using var proxied = await ConnectionMultiplexer.ConnectAsync(options);
        await using var direct = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        var redis = direct.GetDatabase();
        await using var queue = new Queue(redis);
        for (var i = 0; i < 10; i++)
            await redis.StreamAddAsync(queue.Stream, "payload", $"job {i}");
        var begin = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var succeeded = new ConcurrentQueue<string>();
        var reported = new ConcurrentQueue<string>();
        using var subscriber = queue.Worker(
            proxied,
            async job =>
            {
                await begin.Task;
                await proxied.GetDatabase().KeyExistsAsync(queue.Stream);
                succeeded.Enqueue(job);
            },
            subscriber =>
            {
                subscriber.OnBackgroundFailure = failure =>
                {
                    reported.Enqueue(failure.Payload);
                    return ValueTask.CompletedTask;
                };
                subscriber.UseAckAfterEnqueue(1, 64, TimeSpan.FromSeconds(10));
            });

        await subscriber.StartAsync(CancellationToken.None);
        await PollAsync(async () => await redis.StreamLengthAsync(queue.Stream) == 0, "the jobs were not acknowledged");
        proxy.Cut();
        begin.SetResult();
        await Task.Delay(TimeSpan.FromSeconds(6)); // longer than three tries take
        proxy.Restore();
        await PollAsync(() => Task.FromResult(succeeded.Count + reported.Count == 10), "the jobs did not end");
        await subscriber.StopAsync(CancellationToken.None);

        var copies = (await redis.StreamRangeAsync(queue.DeadLetters)).Select(static copy => copy["payload"].ToString()).ToArray();
        Assert.NotEmpty(reported);
        Assert.Equal(reported.Order().ToArray(), copies.Order().ToArray());
        Assert.Equal(Enumerable.Range(0, 10).Select(static i => $"job {i}").ToArray(), succeeded.Concat(copies).Order().ToArray());
    }

    [Fact]
    public async Task AJobThatIsQueuedBeforeTheApplicationHasStarted_WaitsForTheLastOfItsServices()
    {
        await using var client = await ConnectionMultiplexer.ConnectAsync(fixture.RedisConnectionString);
        await using var queue = new Queue(client.GetDatabase());
        var events = new ConcurrentQueue<string>();
        void AddTo(IServiceCollection services) => services
            .AddSingleton<IConnectionMultiplexer>(client)
            .AddSingleton<IRound71RedisJobs>(new Jobs(events))
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithRedisTransport(options => options.KeyPrefix = queue.Prefix)
            .WithInMemoryDurableFlows();
        var publishing = new ServiceCollection();
        AddTo(publishing);
        publishing.AddLogging();
        await using (var publisher = publishing.BuildServiceProvider())
            await publisher.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound71RedisJobs>(static jobs => jobs.RunAsync("the job"));

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        AddTo(builder.Services);
        builder.Services.AddHostedService(services => new LastService(services.GetRequiredService<SubscriberStates>(), events));
        using var host = builder.Build();
        await host.StartAsync(CancellationToken.None).WaitAsync(HangGuard);
        await PollAsync(() => Task.FromResult(events.Count == 2), "the job did not run");
        await host.StopAsync(CancellationToken.None);

        Assert.Equal(["the last service has started", "the job"], events);
    }

    // ---------------------------------------------------------------- helpers

    private static Task PollAsync(Func<Task<bool>> condition, string failure) => Round69RedisIntegrationTests.PollUntilAsync(condition, failure);

    private static (string Host, int Port) AddressOf(EndPoint endPoint) => endPoint switch
    {
        DnsEndPoint name => (name.Host, name.Port),
        IPEndPoint ip => (ip.Address.ToString(), ip.Port),
        _ => throw new NotSupportedException(endPoint.ToString())
    };

    /// <summary>The worker stream of one test, which leaves nothing of it behind.</summary>
    private sealed class Queue(IDatabase redis) : IAsyncDisposable
    {
        public string Prefix { get; } = "r71-" + Guid.NewGuid().ToString("N");

        public string Stream => $"{Prefix}:transport:worker";

        public string DeadLetters => $"{Prefix}:transport:deadletter";

        /// <summary>Everything that is pending, or what has been idle for as long as that.</summary>
        public Task<StreamPendingMessageInfo[]> PendingAsync(TimeSpan? idleFor = null)
            => redis.StreamPendingMessagesAsync(Stream, Group, 1_000, RedisValue.Null, minIdleTimeInMs: (long?)idleFor?.TotalMilliseconds);

        /// <summary>A subscriber whose jobs are noted, and succeed.</summary>
        public RedisWorkerSubscriber Worker(IConnectionMultiplexer client, ConcurrentQueue<string> ran, Action<RedisSubscriberOptions>? configure = null)
            => Worker(client, job =>
            {
                ran.Enqueue(job);
                return Task.CompletedTask;
            }, configure);

        public RedisWorkerSubscriber Worker(IConnectionMultiplexer client, Func<string, Task> handle, Action<RedisSubscriberOptions>? configure = null)
        {
            var options = new RedisAsyncResponseTransportOptions { KeyPrefix = Prefix };
            configure?.Invoke(options.WorkerSubscriber);
            return new RedisWorkerSubscriber(Options.Create(options), client, new Ingress(handle), NullLogger<RedisWorkerSubscriber>.Instance);
        }

        public async ValueTask DisposeAsync() => await redis.KeyDeleteAsync([Stream, DeadLetters, $"{Prefix}:transport:response"]);
    }

    private sealed class Ingress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public bool IsOverInboundBudget(string messageJson) => false;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handle(messageJson);
    }

    private sealed class Jobs(ConcurrentQueue<string> events) : IRound71RedisJobs
    {
        public Task RunAsync(string name)
        {
            events.Enqueue(name);
            return Task.CompletedTask;
        }
    }

    private sealed class StepAtWork
    {
        public TaskCompletionSource Begun { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Ends { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class StepAndTimerFlow(StepAtWork step) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            await flow.StepAsync("charge", () =>
            {
                step.Begun.TrySetResult();
                return step.Ends.Task;
            });
            await flow.DelayAsync("grace period", TimeSpan.FromHours(1));
        }
    }

    /// <summary>Takes until the worker subscriber waits for it, or until the job has run that should have waited.</summary>
    private sealed class LastService(SubscriberStates states, ConcurrentQueue<string> events) : IHostedService
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            await PollAsync(
                () => Task.FromResult(!events.IsEmpty || states.All.Any(static state => state is { Role: "worker", Condition: SubscriberCondition.Paused })),
                "the worker subscriber does not wait");
            events.Enqueue("the last service has started");
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>A link on which everything the server sends is on its way for the given time.</summary>
    private sealed class SlowReplies : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly EndPoint _target;
        private readonly TimeSpan _delay;
        private readonly Task _accepting;

        public SlowReplies(EndPoint target, TimeSpan delay)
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
                    _ = RelayAsync(await _listener.AcceptTcpClientAsync(_stop.Token));
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
            }
        }

        private async Task RelayAsync(TcpClient client)
        {
            try
            {
                using (client)
                using (var server = new TcpClient())
                {
                    var (host, port) = AddressOf(_target);
                    await server.ConnectAsync(host, port, _stop.Token);
                    client.NoDelay = server.NoDelay = true;
                    await Task.WhenAny(client.GetStream().CopyToAsync(server.GetStream(), _stop.Token), DelayAsync(server.GetStream(), client.GetStream()));
                }
            }
            catch (Exception)
            {
                // The connection is gone, or the test is over.
            }
        }

        private async Task DelayAsync(NetworkStream from, NetworkStream to)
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
