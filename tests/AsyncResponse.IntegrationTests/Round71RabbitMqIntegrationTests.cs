using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// What a real RabbitMQ makes of a consumer that takes a new prefetch window beside the flows that wait, how it counts what a lost
/// connection returns and what a consumer publishes again, what it does with a delivery held for too long, and how many dead-letter
/// copies it takes while a host stops.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round71RabbitMqIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture), IAsyncDisposable
{
    /// <summary>What the tests declared; every name starts with one of these.</summary>
    private readonly List<string> _prefixes = [];

    /// <summary>What the jobs and flows of one test have done, and what they wait for.</summary>
    public sealed class Board
    {
        public ConcurrentQueue<string> Runs { get; } = new();
        public ConcurrentQueue<string> Requests { get; } = new();
        public ConcurrentQueue<long> Failures { get; } = new();
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public interface IJob
    {
        Task RunAsync(string job);
    }

    public sealed class Job(Board board, IAsyncResponsePublisher publisher) : IJob
    {
        public async Task RunAsync(string job)
        {
            board.Runs.Enqueue(job);
            if (job.StartsWith("answer ", StringComparison.Ordinal))
            {
                await publisher.SetResponse(new Answer { Granted = true }, job["answer ".Length..]);
            }
            else if (job.StartsWith("long", StringComparison.Ordinal))
            {
                await board.Release.Task;
            }
            else if (job == "fails while the connection is lost" && board.Failures.IsEmpty)
            {
                await board.Release.Task;
                board.Failures.Enqueue(Stopwatch.GetTimestamp());
                throw new InvalidOperationException("connection refused");
            }
        }
    }

    public sealed class Answer : IAsyncResponsePayload
    {
        public bool Granted { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class AskingFlow(Board board, IAsyncResponseBuilder builder) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            await flow.AwaitStepAsync<Answer>("ask", async id =>
            {
                board.Requests.Enqueue(id);
                var answer = $"answer {id}"; // a job takes values, not expressions that it would have to compute
                if (input == "a worker")
                    await builder.EnqueueWorkerAsync<IJob>(job => job.RunAsync(answer));
            });
            if (input == "somebody, and fail then")
            {
                await flow.StepAsync("work", () =>
                {
                    board.Failures.Enqueue(Stopwatch.GetTimestamp());
                    return Task.FromException(new InvalidOperationException("the step fails"));
                });
            }
        }
    }

    /// <summary>Fails in every run, and in the fifth one only when it is told to.</summary>
    public sealed class FailingFlow(Board board) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input)
            => flow.StepAsync("work", async () =>
            {
                board.Failures.Enqueue(Stopwatch.GetTimestamp());
                if (board.Failures.Count == 5)
                    await board.Release.Task;
                throw new InvalidOperationException("the step fails");
            });
    }

    [Theory]
    [InlineData("classic", 40, 16, 10)]
    [InlineData("quorum", 40, 16, 10)]
    [InlineData("classic", 400, 16, 30)]
    [InlineData("quorum", 400, 16, 30)]
    [InlineData("classic", 400, 1, 60)] // four hundred registrations that are cancelled and still hold a message each
    [InlineData("quorum", 400, 1, 60)]
    public async Task FortyFlows_OrHundreds_WhoseAnswersComeFromJobsBehindThem_AllEndInSeconds(string queueType, int count, ushort prefetchCount, int seconds)
    {
        // All starts are in the queue before the first job that answers one of them.
        var prefix = NewPrefix("r71-rabbit-batch");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, queueType);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options => (options.WorkerSubscriber.PrefetchCount, options.WorkerSubscriber.MaxWaitingJobs) = (prefetchCount, 1000));
        var flows = new List<string>();
        for (var number = 0; number < count; number++)
            flows.Add(await host.StartFlowAsync("a worker"));

        await host.StartAsync();
        await host.WaitUntilAsync(async () => await host.CountSucceededAsync(flows) == count, "not every flow has ended", TimeSpan.FromSeconds(seconds));
        await host.StopAsync();

        Assert.Equal(count, board.Requests.Count);
        Assert.Equal(count, board.Runs.Count);
        Assert.Equal(0u, await admin.MessageCountAsync($"{prefix}.worker")); // so every delivery was settled, those of an earlier window as well
        Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("RabbitMQ subscriber failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("classic")]
    [InlineData("quorum")]
    public async Task PastTheLimit_OneMoreMessageASecondIsTakenIn_AndAWholeWindowAgainWhenTheFlowsHaveEnded(string queueType)
    {
        var prefix = NewPrefix("r71-rabbit-pace");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, queueType);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options => (options.WorkerSubscriber.PrefetchCount, options.WorkerSubscriber.MaxWaitingJobs) = (4, 4));
        var flows = new List<string>();
        for (var number = 0; number < 8; number++)
            flows.Add(await host.StartFlowAsync("a worker"));

        await host.StartAsync();
        var began = Stopwatch.GetTimestamp();
        await host.WaitUntilAsync(() => Task.FromResult(board.Requests.Count == 8), "the flows that wait held up the next one for good");
        var took = Stopwatch.GetElapsedTime(began);
        await host.WaitUntilAsync(async () => await host.CountSucceededAsync(flows) == 8, "not every flow has ended");
        Assert.InRange(took, TimeSpan.FromSeconds(2.5), TimeSpan.FromSeconds(20)); // four at once and the fifth, then three a second apart

        for (var number = 0; number < 8; number++)
            await host.EnqueueAsync("long");
        await host.WaitUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.worker") <= 4, "the jobs are not prefetched as before");
        board.Release.SetResult();
        await host.WaitUntilAsync(() => Task.FromResult(board.Runs.Count == 16), "not every job has run");
        Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("RabbitMQ subscriber failed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task FlowsOfEveryWindow_WhoseQueueIsDeleted_HaveTheirWakeUpsInTheNewOne()
    {
        var prefix = NewPrefix("r71-rabbit-windows");
        var board = new Board();
        await using var host = BuildHost(prefix, board, options =>
        {
            options.DeclareTopology = true;
            options.WorkerSubscriber.PrefetchCount = 2;
        });
        await host.StartAsync();
        var flows = new List<string>();
        for (var number = 0; number < 5; number++)
            flows.Add(await host.StartFlowAsync("somebody"));
        await host.WaitUntilAsync(() => Task.FromResult(board.Requests.Count == 5), "the flows that wait held up the next one");

        await using (var connection = await ConnectAsync())
        await using (var admin = await connection.CreateChannelAsync())
            await admin.QueueDeleteAsync($"{prefix}.worker");
        await host.WaitUntilAsync(
            () => Task.FromResult(host.Log.Lines.Count(line => line.Message.Contains("has taken its place", StringComparison.Ordinal)) == 5),
            "not every wake-up has a copy");
        await host.WaitUntilAsync(() => SucceedsAsync(() => host.EnqueueAsync("after")), "nothing can be published any more");
        await host.WaitUntilAsync(() => Task.FromResult(board.Runs.Contains("after")), "the copies held up a job");

        foreach (var id in board.Requests)
            await host.AnswerAsync(id);
        foreach (var flow in flows)
            await host.WaitForSuccessAsync(flow);
        Assert.Equal(5, board.Requests.Count); // no request was sent twice
    }

    [Fact]
    public async Task AFlowThatOnlyWaits_HasAllItsAttemptsLeft_AfterItsConnectionWasLostAgainAndAgain()
    {
        var prefix = NewPrefix("r71-rabbit-attempts");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, "quorum", deadLetters: true);
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options =>
        {
            options.ConnectionString = Through(proxy);
            options.DeadLetterExchange = options.DeadLetterRoutingKey = options.DeadLetterQueue = $"{prefix}.dead";
            options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(100);
            options.WorkerSubscriber.MaxDeliveryAttempts = 5;
            options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(200);
        });
        await host.StartAsync();
        await host.StartFlowAsync("somebody, and fail then");
        await host.WaitUntilAsync(() => Task.FromResult(board.Requests.Count == 1), "the flow did not start");

        for (var time = 1; time <= 4; time++)
        {
            var before = host.CountFailedSubscribers();
            proxy.Cut();
            await host.WaitUntilAsync(() => Task.FromResult(host.CountFailedSubscribers() > before), "the subscriber did not notice the lost connection");
            proxy.Restore();
            await host.WaitUntilAsync(() => SucceedsAsync(() => host.EnqueueAsync($"after {time}")), "nothing can be published any more");
            await host.WaitUntilAsync(() => Task.FromResult(board.Runs.Contains($"after {time}")), "the subscriber did not come back");
        }

        await host.AnswerAsync(Assert.Single(board.Requests));
        await host.WaitUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.dead") == 1, "the flow was not given up");

        Assert.Equal(5, board.Failures.Count);
    }

    [Theory]
    [InlineData("classic")]
    [InlineData("quorum")]
    public async Task AFlowInARetryCycle_WhoseWakeUpHadToBeReplaced_KeepsTheAttemptsThatTheCycleHasCounted(string queueType)
    {
        // Red-on-old with RabbitMQ 4, which no longer goes on counting from an x-death header that a consumer has sent: there the
        // flow ran ten times.
        var prefix = NewPrefix("r71-rabbit-cycle");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, queueType, deadLetters: true, retryAfter: 200);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options =>
        {
            options.DeadLetterExchange = options.DeadLetterRoutingKey = $"{prefix}.dead";
            options.ParkQueue = $"{prefix}.parked";
            options.BrokerConsumerTimeout = TimeSpan.FromSeconds(4); // the copy comes after three quarters of it
            options.WorkerSubscriber.MaxDeliveryAttempts = 6;
            options.WorkerSubscriber.RedeliveryDelay = options.ResponseSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(100);
        });
        await host.StartAsync();
        await host.StartFailingFlowAsync();
        await host.WaitUntilAsync(
            () => Task.FromResult(host.Log.Lines.Any(line => line.Message.Contains("has taken its place", StringComparison.Ordinal))),
            "the wake-up was not replaced");
        Assert.Equal(5, board.Failures.Count);

        board.Release.SetResult();
        await host.WaitUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.parked") == 1, "the flow was not given up");

        // The six, and the one before the cycle. Only that counts on a classic queue; a quorum queue of RabbitMQ 4.0 to 4.2 passes its own count on.
        Assert.InRange(board.Failures.Count, queueType == "classic" ? 7 : 6, 7);
    }

    [Fact]
    public async Task AJobPastConsumerTimeout_RunsAgain_AndTheJobsBehindItRunOnce()
    {
        await using var connection = await ConnectAsync();
        var version = Version.Parse(Encoding.UTF8.GetString(Assert.IsType<byte[]>(connection.ServerProperties!["version"])));
        Assert.SkipUnless(version >= new Version(4, 3), $"RabbitMQ {version} looks at consumer_timeout once a minute, and closes the channel for it. From 4.3 on it cancels the consumer, at once.");

        var prefix = NewPrefix("r71-rabbit-timeout");
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, "quorum", consumerTimeout: 6000);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromSeconds(4); // well below, or a slow machine takes the cancel for that of a deleted queue
            options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(100);
            options.WorkerSubscriber.MaxDeliveryAttempts = 5;
            options.WorkerSubscriber.RedeliveryDelay = options.ResponseSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(100);
        });
        foreach (var job in new[] { "long", "behind", "and behind that" })
            await host.EnqueueAsync(job);
        await host.StartAsync();
        await host.WaitUntilAsync(async () => !board.Runs.IsEmpty && await admin.MessageCountAsync($"{prefix}.worker") == 0, "the subscriber did not receive the jobs");
        await host.WaitUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.worker") == 3, "the broker did not take the deliveries back");
        Assert.Equal(["long"], board.Runs); // the subscriber waits for it before it consumes again, for 20 seconds at most

        board.Release.SetResult();
        await host.WaitUntilAsync(() => Task.FromResult(board.Runs.Count >= 4), "the jobs did not run");
        await host.StopAsync();

        Assert.Equal(["and behind that", "behind", "long", "long"], board.Runs.Order(StringComparer.Ordinal));
        Assert.Equal(0u, await admin.MessageCountAsync($"{prefix}.worker"));
        Assert.Contains(host.Log.Lines, line => line.Message.Contains("for holding a delivery past consumer_timeout", StringComparison.Ordinal));
        Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("its queue was deleted", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AJobThatFailsWhileItsConnectionIsLost_WaitsForItsNextAttemptAllTheSame()
    {
        var delay = TimeSpan.FromSeconds(10);
        var prefix = NewPrefix("r71-rabbit-pause");
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        var board = new Board();
        await using var host = BuildHost(prefix, board, options =>
        {
            options.ConnectionString = Through(proxy);
            options.DeclareTopology = true;
            options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(100);
            options.WorkerSubscriber.RedeliveryDelay = delay;
            options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromSeconds(1); // for so long a lost consumer waits for the job that runs
        });
        await host.StartAsync();
        await host.EnqueueAsync("fails while the connection is lost");
        await host.WaitUntilAsync(() => Task.FromResult(!board.Runs.IsEmpty), "the job did not start");

        proxy.Cut();
        await host.WaitUntilAsync(() => Task.FromResult(host.CountFailedSubscribers() > 0), "the subscriber did not notice the lost connection");
        board.Release.SetResult();
        await host.WaitUntilAsync(() => Task.FromResult(!board.Failures.IsEmpty), "the job did not fail");
        proxy.Restore();
        await host.WaitUntilAsync(() => Task.FromResult(board.Runs.Count == 2), "the job did not run again");

        var pause = Stopwatch.GetElapsedTime(Assert.Single(board.Failures));
        Assert.True(pause > delay - TimeSpan.FromMilliseconds(100), $"the next attempt came after {pause}");
    }

    [Fact]
    public async Task AStopWithThousandsOfEarlyAckedJobs_LeavesACopyOfEachOneThatDidNotRun()
    {
        const int jobs = 3000;
        var prefix = NewPrefix("r71-rabbit-early");
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await DeclareAsync(admin, prefix, "classic", deadLetters: true);
        var board = new Board();
        var reported = 0;
        await using var host = BuildHost(prefix, board, options =>
        {
            options.DeadLetterExchange = options.DeadLetterRoutingKey = options.DeadLetterQueue = $"{prefix}.dead";
            options.WorkerSubscriber.PrefetchCount = 200;
            options.WorkerSubscriber.UseAckAfterEnqueue(1, jobs, TimeSpan.FromSeconds(8));
            options.WorkerSubscriber.OnBackgroundFailure = _ =>
            {
                Interlocked.Increment(ref reported);
                return ValueTask.CompletedTask;
            };
        });
        await host.StartAsync();
        await host.EnqueueAsync("long");
        await host.WaitUntilAsync(() => Task.FromResult(!board.Runs.IsEmpty), "the long job did not start");
        foreach (var some in Enumerable.Range(0, jobs).Chunk(100))
            await Task.WhenAll(some.Select(number => host.EnqueueAsync($"job {number}")));
        await host.WaitUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.worker") == 0, "the subscriber did not take the jobs");
        await Task.Delay(TimeSpan.FromSeconds(1)); // the last ones are on their way into its queue

        await host.StopAsync();
        board.Release.SetResult();

        var copies = (int)await admin.MessageCountAsync($"{prefix}.dead");
        var left = (int)await admin.MessageCountAsync($"{prefix}.worker");
        Assert.Equal(jobs, copies + left);
        await host.WaitUntilAsync(() => Task.FromResult(Volatile.Read(ref reported) == copies), "not every copy was reported");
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

    /// <summary>
    /// The queues as this package declares them, but the worker queue of the type asked for. With <paramref name="retryAfter"/>
    /// milliseconds the queue for the dead gives them back, and there is one to park them in.
    /// </summary>
    private static async Task DeclareAsync(IChannel admin, string prefix, string queueType, bool deadLetters = false, int? retryAfter = null, int? consumerTimeout = null)
    {
        foreach (var role in new[] { "dead", "worker", "response", "parked" })
        {
            var name = $"{prefix}.{role}";
            var arguments = new Dictionary<string, object?>();
            if (role == "worker")
                arguments["x-queue-type"] = queueType;
            if (role == "worker" && consumerTimeout is not null)
                arguments["x-consumer-timeout"] = consumerTimeout;
            if (role == "dead" && retryAfter is not null)
                (arguments["x-message-ttl"], arguments["x-dead-letter-exchange"], arguments["x-dead-letter-routing-key"]) = (retryAfter, $"{prefix}.worker", $"{prefix}.worker");
            if (role is "worker" or "response" && deadLetters)
                (arguments["x-dead-letter-exchange"], arguments["x-dead-letter-routing-key"]) = ($"{prefix}.dead", $"{prefix}.dead");
            await admin.ExchangeDeclareAsync(name, ExchangeType.Direct, durable: true);
            await admin.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false, arguments);
            await admin.QueueBindAsync(name, name, name);
        }
    }

    private HostRun BuildHost(string prefix, Board board, Action<RabbitMqAsyncResponseOptions>? configure = null)
    {
        var log = new HostLog();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Debug).AddProvider(log));
        services.AddSingleton(board);
        services.AddTransient<IJob, Job>();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options => options.AllowEarlyAckWorkerSubscriber = true) // for the test with nothing but jobs
            .WithDurableFlow<AskingFlow, string>()
            .WithDurableFlow<FailingFlow, string>()
            .WithRabbitMqTransport(options =>
            {
                options.ConnectionString = Fixture.RabbitMqConnectionString!;
                options.WorkerExchange = options.WorkerRoutingKey = options.WorkerQueue = $"{prefix}.worker";
                options.ResponseExchange = options.ResponseRoutingKey = options.ResponseQueue = $"{prefix}.response";
                options.DeclareTopology = false;
                configure?.Invoke(options);
            });
        return new HostRun(services.BuildServiceProvider(), log, board);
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

    public async ValueTask DisposeAsync()
    {
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        foreach (var name in _prefixes.SelectMany(prefix => new[] { $"{prefix}.worker", $"{prefix}.response", $"{prefix}.dead", $"{prefix}.parked" }))
        {
            await channel.QueueDeleteAsync(name);
            await channel.ExchangeDeleteAsync(name);
        }
    }

    /// <summary>One process with the RabbitMQ transport and durable flows. It publishes at once, and consumes once started.</summary>
    private sealed class HostRun(ServiceProvider provider, HostLog log, Board board) : IAsyncDisposable
    {
        private readonly List<IHostedService> _started = [];

        public HostLog Log { get; } = log;

        /// <summary>Waits for <paramref name="condition"/>. When it does not come true the test ends with how far everything has got.</summary>
        public async Task WaitUntilAsync(Func<Task<bool>> condition, string failure, TimeSpan? atMost = null)
        {
            var began = Stopwatch.GetTimestamp();
            while (!await condition())
            {
                if (Stopwatch.GetElapsedTime(began) > (atMost ?? TimeSpan.FromSeconds(30)))
                    Assert.Fail($"{failure} after {Stopwatch.GetElapsedTime(began).TotalSeconds:0} s: {Describe()}");
                await Task.Delay(TimeSpan.FromMilliseconds(100));
            }
        }

        /// <summary>How far everything has got, what has gone wrong, and the end of the log.</summary>
        private string Describe()
        {
            var lines = Log.Lines;
            return $"{board.Requests.Count} requests were sent, {board.Runs.Count} jobs have begun, {board.Failures.Count} have failed on purpose."
                + $"{Environment.NewLine}Warnings and errors:{Print(lines.Where(line => line.Level >= LogLevel.Warning).Take(20))}"
                + $"{Environment.NewLine}The last of {lines.Length} lines:{Print(lines.TakeLast(40))}";

            static string Print(IEnumerable<(TimeSpan At, LogLevel Level, string Message)> lines)
                => string.Concat(lines.Select(line => $"{Environment.NewLine}  +{line.At.TotalSeconds:0.000} {line.Level}: {line.Message[..Math.Min(400, line.Message.Length)].ReplaceLineEndings(" ")}"));
        }

        public int CountFailedSubscribers() => Log.Lines.Count(line => line.Message.Contains("RabbitMQ subscriber failed for queue", StringComparison.Ordinal) && line.Message.Contains("(Worker)", StringComparison.Ordinal));

        public Task EnqueueAsync(string job) => provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IJob>(target => target.RunAsync(job));

        public Task<string> StartFlowAsync(string input) => provider.GetRequiredService<IDurableFlows>().StartAsync<AskingFlow, string>(input);

        public Task<string> StartFailingFlowAsync() => provider.GetRequiredService<IDurableFlows>().StartAsync<FailingFlow, string>("");

        public Task AnswerAsync(string correlationId) => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Granted = true }, correlationId);

        public async Task<int> CountSucceededAsync(IEnumerable<string> flows)
        {
            var succeeded = 0;
            foreach (var flow in flows)
            {
                if ((await provider.GetRequiredService<IDurableFlows>().GetStateAsync(flow))?.Status is FlowRunStatus.Succeeded)
                    succeeded++;
            }

            return succeeded;
        }

        public Task WaitForSuccessAsync(string flow)
            => WaitUntilAsync(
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
        private readonly long _began = Stopwatch.GetTimestamp();
        private readonly ConcurrentQueue<(TimeSpan At, LogLevel Level, string Message)> _lines = new();

        public (TimeSpan At, LogLevel Level, string Message)[] Lines => [.. _lines];

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue((Stopwatch.GetElapsedTime(_began), logLevel, exception is null ? formatter(state, exception) : $"{formatter(state, exception)} ({exception.GetType().Name}: {exception.Message})"));

        public void Dispose()
        {
        }
    }
}
