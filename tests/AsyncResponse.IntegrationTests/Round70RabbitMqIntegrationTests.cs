using System.Collections.Concurrent;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// What a real RabbitMQ does with the deliveries a subscriber keeps for a while: failed ones, those of durable flows that
/// wait, and those of a queue that is deleted meanwhile; and with publishes that find no queue or no answer.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round70RabbitMqIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture), IAsyncDisposable
{
    /// <summary>What the tests declared; every name starts with one of these.</summary>
    private readonly List<string> _prefixes = [];

    /// <summary>What the jobs and flows of one test have done, and what its jobs wait for.</summary>
    public sealed class Board
    {
        public ConcurrentQueue<string> Runs { get; } = new();
        public ConcurrentQueue<string> Requests { get; } = new();
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public volatile bool DependencyIsAway;
    }

    public interface IJob
    {
        Task RunAsync(string job);
    }

    public sealed class Job(Board board, IAsyncResponseBuilder builder) : IJob
    {
        public async Task RunAsync(string job)
        {
            board.Runs.Enqueue(job);
            if (job == "needs the dependency" && board.DependencyIsAway)
                throw new InvalidOperationException("connection refused");
            if (job == "enqueues another")
            {
                await board.Release.Task;
                await builder.EnqueueWorkerAsync<IJob>(next => next.RunAsync("enqueued by the other"));
            }
        }
    }

    public sealed class Answer : IAsyncResponsePayload
    {
        public bool Granted { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class WaitingFlow(Board board) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            if (input == "sleep")
            {
                board.Runs.Enqueue("sleeps");
                await flow.DelayAsync("nap", TimeSpan.FromSeconds(6));
                return;
            }

            await flow.AwaitStepAsync<Answer>("ask", id =>
            {
                board.Requests.Enqueue(id);
                return Task.CompletedTask;
            });
        }
    }

    [Fact]
    public async Task AnOutageOfSeconds_CostsAJobAFewAttempts_WhereTheBrokerItselfAllowsOnlyTwenty()
    {
        // x-delivery-limit = 20 is what RabbitMQ 4.0 to 4.2 give every quorum queue. Past it the broker drops the message.
        var prefix = NewPrefix("r70-rabbit-outage");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, new() { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = 20 });
        var board = new Board { DependencyIsAway = true };
        await using var host = await StartHostAsync(prefix, board, options => options.DeclareTopology = false);

        await host.EnqueueAsync("needs the dependency");
        await PollUntilAsync(() => Task.FromResult(!board.Runs.IsEmpty), "the job did not run");
        await host.EnqueueAsync("next");
        await PollUntilAsync(() => Task.FromResult(board.Runs.Contains("next")), "the next job did not run while the failed one waits");
        await Task.Delay(TimeSpan.FromSeconds(3)); // the outage
        Assert.InRange(board.Runs.Count(run => run == "needs the dependency"), 1, 2);

        var failed = board.Runs.Count(run => run == "needs the dependency");
        board.DependencyIsAway = false;
        await PollUntilAsync(() => Task.FromResult(board.Runs.Count(run => run == "needs the dependency") > failed), "the job was given up");
        await host.StopAsync();

        Assert.Equal(0u, await admin.MessageCountAsync($"{prefix}.worker"));
    }

    [Fact]
    public async Task FlowsThatWaitForTheirAnswers_DoNotHoldUpTheQueue_AlsoAfterTheConnectionWasLost()
    {
        var prefix = NewPrefix("r70-rabbit-waits");
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        var board = new Board();
        await using var host = await StartHostAsync(prefix, board, options => options.ConnectionString = Through(proxy));
        var flows = new List<string>();
        for (var number = 0; number < 3; number++)
            flows.Add(await host.StartFlowAsync("answer"));
        await PollUntilAsync(() => Task.FromResult(board.Requests.Count == 3), "a flow that waits held up the next one");
        await host.EnqueueAsync("before");
        await PollUntilAsync(() => Task.FromResult(board.Runs.Contains("before")), "the flows that wait held up a job");

        proxy.Cut();
        await PollUntilAsync(
            () => Task.FromResult(host.Log.Lines.Any(line => line.Message.Contains("RabbitMQ subscriber failed", StringComparison.Ordinal))),
            "the subscriber did not notice the lost connection");
        proxy.Restore();
        await PollUntilAsync(() => SucceedsAsync(() => host.EnqueueAsync("after")), "nothing can be published any more");
        await PollUntilAsync(() => Task.FromResult(board.Runs.Contains("after")), "the flows that wait held up a job after the reconnect");

        foreach (var id in board.Requests)
            await host.AnswerAsync(id);
        foreach (var flow in flows)
            await host.WaitForSuccessAsync(flow);
        Assert.Equal(3, board.Requests.Count); // no request was sent twice
    }

    [Fact]
    public async Task AFlowThatSleeps_WhoseQueueIsDeleted_FindsAQueueForItsNextWakeUp()
    {
        var prefix = NewPrefix("r70-rabbit-sleeper");
        var board = new Board();
        await using var host = await StartHostAsync(prefix, board, flowOptions: options => options.MaxInProcessParkDuration = TimeSpan.FromSeconds(2));
        var flow = await host.StartFlowAsync("sleep");
        await PollUntilAsync(() => Task.FromResult(!board.Runs.IsEmpty), "the flow did not start");

        await DeleteQueueAsync($"{prefix}.worker");

        await host.WaitForSuccessAsync(flow);
        Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("is lost", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AJobOfADeletedQueue_CanStillEnqueueAnotherOne()
    {
        // It holds the only place, so the subscriber cannot declare the queue again before it has ended.
        var prefix = NewPrefix("r70-rabbit-deleted");
        var board = new Board();
        await using var host = await StartHostAsync(prefix, board);
        await host.EnqueueAsync("enqueues another");
        await PollUntilAsync(() => Task.FromResult(!board.Runs.IsEmpty), "the job did not start");

        await DeleteQueueAsync($"{prefix}.worker");
        board.Release.SetResult();

        await PollUntilAsync(() => Task.FromResult(board.Runs.Contains("enqueued by the other")), "the job it enqueued did not run");
        Assert.Equal(["enqueues another", "enqueued by the other"], board.Runs);
    }

    [Fact]
    public async Task AWakeUpThatHasWaitedForLong_IsReplacedByACopy_AndTheFlowEndsOnce()
    {
        // Only the subscriber is told of so short a timeout. The broker would close the channel at a real one, a minute or more later.
        var prefix = NewPrefix("r70-rabbit-replaced");
        var board = new Board();
        await using var host = await StartHostAsync(prefix, board, options =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromSeconds(8);
            options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(1);
        });
        var flow = await host.StartFlowAsync("answer");
        await PollUntilAsync(
            () => Task.FromResult(host.Log.Lines.Any(line => line.Message.Contains("has taken its place", StringComparison.Ordinal))),
            "the wake-up was not replaced");
        await host.EnqueueAsync("behind the copy");
        await PollUntilAsync(() => Task.FromResult(board.Runs.Contains("behind the copy")), "the copy held up a job");

        await host.AnswerAsync(Assert.Single(board.Requests));
        await host.WaitForSuccessAsync(flow);
        await PollUntilAsync(
            () => Task.FromResult(host.Log.Lines.Any(line => line.Message.Contains("the run it is another wake-up of has seen to the message", StringComparison.Ordinal))),
            "the copy did not go with the end of the run");

        Assert.Single(board.Requests);
        Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("RabbitMQ subscriber failed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AStreamAsTheWorkerQueue_IsReported()
    {
        var prefix = NewPrefix("r70-rabbit-stream");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, new() { ["x-queue-type"] = "stream" });
        var board = new Board();
        await using var host = await StartHostAsync(prefix, board, options => options.DeclareTopology = false);

        // A subscriber sees only what is published once it is connected, which is what is wrong with it.
        await PollUntilAsync(
            async () =>
            {
                await host.EnqueueAsync("job");
                return !board.Runs.IsEmpty;
            },
            "no job ran");
        await PollUntilAsync(() => Task.FromResult(host.Log.Lines.Any(IsStreamReport)), "nothing says that the queue is a stream");

        Assert.Contains($"{prefix}.worker", Assert.Single(host.Log.Lines, IsStreamReport).Message, StringComparison.Ordinal);

        static bool IsStreamReport((LogLevel Level, string Message) line)
            => line.Level == LogLevel.Error && line.Message.Contains("is a stream", StringComparison.Ordinal);
    }

    [Fact]
    public async Task APublishWhoseChannelTheBrokerDoesNotOpen_EndsWithATimeout_AndNotAsCancelled()
    {
        // The client gives the request up after 20 seconds, and cancels it.
        var prefix = NewPrefix("r70-rabbit-silent");
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, []);
        await using var publisher = BuildHost(prefix, new Board(), options =>
        {
            options.ConnectionString = Through(proxy);
            options.DeclareTopology = false;
            options.PublishTimeout = TimeSpan.FromMinutes(1);
        });
        await publisher.EnqueueAsync("before");
        await admin.ExchangeDeleteAsync($"{prefix}.worker");
        await Assert.ThrowsAnyAsync<Exception>(() => publisher.EnqueueAsync("finds no exchange")); // and has its channel closed

        proxy.Freeze();
        var publish = publisher.EnqueueAsync("during");
        await Task.WhenAny(publish, Task.Delay(TimeSpan.FromSeconds(35)));

        Assert.True(publish.IsCompleted, "the publish still waits for the broker");
        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => publish);
        Assert.Contains("was not sent", timeout.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- helpers

    private string NewPrefix(string name)
    {
        var prefix = NewId(name);
        _prefixes.Add(prefix);
        return prefix;
    }

    private Task<IConnection> ConnectAsync()
        => new ConnectionFactory { Uri = new Uri(Fixture.RabbitMqConnectionString!), AutomaticRecoveryEnabled = false }.CreateConnectionAsync();

    private string Through(FaultProxy proxy)
        => new UriBuilder(Fixture.RabbitMqConnectionString!) { Host = proxy.Host, Port = proxy.Port }.Uri.ToString();

    /// <summary>The worker queue as <paramref name="arguments"/> say, and a plain one for the responses.</summary>
    private static async Task DeclareAsync(IChannel admin, string prefix, Dictionary<string, object?> arguments)
    {
        foreach (var (name, declaredWith) in new[] { ($"{prefix}.worker", arguments), ($"{prefix}.response", new Dictionary<string, object?>()) })
        {
            await admin.ExchangeDeclareAsync(name, ExchangeType.Direct, durable: true);
            await admin.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false, declaredWith);
            await admin.QueueBindAsync(name, name, name);
        }
    }

    private async Task DeleteQueueAsync(string queue)
    {
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await admin.QueueDeleteAsync(queue);
    }

    private HostRun BuildHost(string prefix, Board board, Action<RabbitMqAsyncResponseOptions>? configure = null, Action<DurableFlowOptions>? flowOptions = null)
    {
        var log = new HostLog();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Debug).AddProvider(log));
        services.AddSingleton(board);
        services.AddTransient<IJob, Job>();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options => flowOptions?.Invoke(options))
            .WithDurableFlow<WaitingFlow, string>()
            .WithRabbitMqTransport(options =>
            {
                options.ConnectionString = Fixture.RabbitMqConnectionString!;
                options.WorkerExchange = options.WorkerRoutingKey = options.WorkerQueue = $"{prefix}.worker";
                options.ResponseExchange = options.ResponseRoutingKey = options.ResponseQueue = $"{prefix}.response";
                configure?.Invoke(options);
            });
        return new HostRun(services.BuildServiceProvider(), log);
    }

    private async Task<HostRun> StartHostAsync(string prefix, Board board, Action<RabbitMqAsyncResponseOptions>? configure = null, Action<DurableFlowOptions>? flowOptions = null)
    {
        var host = BuildHost(prefix, board, configure, flowOptions);
        await host.StartAsync();
        return host;
    }

    private static async Task<bool> SucceedsAsync(Func<Task> step)
    {
        try
        {
            await step();
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static async Task PollUntilAsync(Func<Task<bool>> condition, string failure)
    {
        for (var waited = 0; !await condition(); waited++)
        {
            Assert.True(waited < 300, failure);
            await Task.Delay(TimeSpan.FromMilliseconds(100));
        }
    }

    public async ValueTask DisposeAsync()
    {
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        foreach (var prefix in _prefixes)
        {
            foreach (var name in new[] { $"{prefix}.worker", $"{prefix}.response" })
            {
                await channel.QueueDeleteAsync(name);
                await channel.ExchangeDeleteAsync(name);
            }
        }
    }

    /// <summary>One process with the RabbitMQ transport and durable flows. It publishes at once, and consumes once started.</summary>
    private sealed class HostRun(ServiceProvider provider, HostLog log) : IAsyncDisposable
    {
        private readonly List<IHostedService> _started = [];

        public HostLog Log { get; } = log;

        public Task EnqueueAsync(string job) => provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IJob>(target => target.RunAsync(job));

        public Task<string> StartFlowAsync(string input) => provider.GetRequiredService<IDurableFlows>().StartAsync<WaitingFlow, string>(input);

        public Task AnswerAsync(string correlationId) => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Granted = true }, correlationId);

        public Task WaitForSuccessAsync(string flow)
            => PollUntilAsync(
                async () => (await provider.GetRequiredService<IDurableFlows>().GetStateAsync(flow))?.Status is FlowRunStatus.Succeeded,
                "the flow did not end");

        public async Task StartAsync()
        {
            foreach (var service in provider.GetServices<IHostedService>())
            {
                await service.StartAsync(CancellationToken.None);
                _started.Add(service);
            }
        }

        public async Task StopAsync()
        {
            for (var i = _started.Count - 1; i >= 0; i--)
                await _started[i].StopAsync(CancellationToken.None);
            _started.Clear();
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync();
            await provider.DisposeAsync();
        }
    }

    private sealed class HostLog : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _lines = new();

        public (LogLevel Level, string Message)[] Lines => [.. _lines];

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue((logLevel, formatter(state, exception)));

        public void Dispose()
        {
        }
    }
}
