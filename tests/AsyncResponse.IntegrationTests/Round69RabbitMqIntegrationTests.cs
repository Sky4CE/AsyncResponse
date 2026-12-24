using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Reflection;
using System.Text;
using Aspire.Hosting;
using Aspire.Hosting.Testing;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// RabbitMQ behaviour that only a real broker can confirm: which queues an exchange copies a job to, how a
/// quorum queue counts the deliveries whose process died, what a refused or unanswered publish costs, and the
/// jobs of a queue that is deleted under its consumer.
/// </summary>
[Collection(BrokersCollection.Name)]
[Trait(Batches.Trait, Batches.Brokers)]
public sealed class Round69RabbitMqIntegrationTests(BrokersBatchFixture fixture) : IntegrationTestBase(fixture), IAsyncDisposable
{
    /// <summary>What the tests declared; every name starts with one of these.</summary>
    private readonly List<string> _prefixes = [];

    public interface IRecordedJob
    {
        Task RunAsync(string test, string job);
    }

    /// <summary>Writes down which deployment ran which job. "poison" always fails, "held" runs until its test lets it go.</summary>
    public sealed class RecordedJob(string deployment) : IRecordedJob
    {
        public static readonly ConcurrentQueue<(string Test, string Deployment, string Job)> Runs = new();
        public static readonly ConcurrentDictionary<string, TaskCompletionSource> Held = new(StringComparer.Ordinal);

        public Task RunAsync(string test, string job)
        {
            Runs.Enqueue((test, deployment, job));
            return job switch
            {
                "poison" => throw new InvalidOperationException("this job always fails"),
                "held" => Held.GetOrAdd(test, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task,
                _ => Task.CompletedTask
            };
        }

        public static string[] Of(string test, string deployment = "")
            => [.. Runs.Where(run => run.Test == test && (deployment.Length == 0 || run.Deployment == deployment)).Select(run => run.Job)];
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoDeploymentsOnOneVirtualHost_KeepTheirJobsApart_OnlyWithAnExchangeAndARoutingKeyEach(bool ownAddress)
    {
        // With queue names of their own only, as the docs once advised, both queues hang on the one default
        // exchange, which copies every job to both. The hosts say so when they start.
        var test = NewId("r69-rabbit-two");
        await using var production = await StartHostAsync(options => Configure(options, "production"), "production");
        await using var staging = await StartHostAsync(options => Configure(options, "staging"), "staging");
        // Each has run a job: from here on both queues are bound and consumed.
        foreach (var (host, name) in new[] { (production, "production"), (staging, "staging") })
            await RunAsync(host, name, $"first of {name}");

        await RunAsync(production, "production", "order");
        await RunAsync(staging, "staging", "after the order"); // and behind it in staging's queue

        Assert.Single(RecordedJob.Of(test, "production"), job => job == "order");
        Assert.Equal(ownAddress ? 0 : 1, RecordedJob.Of(test, "staging").Count(job => job == "order"));
        foreach (var host in new[] { production, staging })
        {
            foreach (var option in new[] { "WorkerExchange", "ResponseExchange" })
            {
                Assert.Equal(
                    ownAddress ? 0 : 1,
                    host.Log.Lines.Count(line => line.Level == LogLevel.Warning && line.Message.Contains(option, StringComparison.Ordinal)));
            }
        }

        async Task RunAsync(HostRun host, string deployment, string job)
        {
            await host.EnqueueAsync(test, job);
            await PollUntilAsync(() => Task.FromResult(RecordedJob.Of(test, deployment).Contains(job)), $"{deployment} did not run '{job}'");
        }

        void Configure(RabbitMqAsyncResponseOptions options, string deployment)
        {
            UseOwnNames(options, NewPrefix($"{test}-{deployment}"));
            if (ownAddress)
                return;

            var defaults = new RabbitMqAsyncResponseOptions();
            options.WorkerExchange = defaults.WorkerExchange;
            options.WorkerRoutingKey = defaults.WorkerRoutingKey;
            options.ResponseExchange = defaults.ResponseExchange;
            options.ResponseRoutingKey = defaults.ResponseRoutingKey;
        }
    }

    [Theory]
    [InlineData(2, false)] // as two deploys do: at its cap by the queue's count, and yet it may never have run
    [InlineData(18, true)] // two more than the prefetch count: the first job kills its process
    public async Task JobsWhoseProcessDied_RunAgain_UntilTheirPrefetchWindowExplainsItNoMore(int deaths, bool firstIsGivenUp)
    {
        // A process that dies throws nothing: the broker only sees its connection close. A quorum queue counts
        // that delivery, and with it those of the jobs the process had received and never started.
        var prefix = NewPrefix(NewId("r69-rabbit-dies"));
        var queue = $"{prefix}.worker";
        await using var connection = await ConnectAsync();
        await using var admin = await connection.CreateChannelAsync();
        await admin.ExchangeDeclareAsync($"{prefix}.dlx", ExchangeType.Direct, durable: true);
        await admin.QueueDeclareAsync($"{prefix}.dead", durable: true, exclusive: false, autoDelete: false);
        await admin.QueueBindAsync($"{prefix}.dead", $"{prefix}.dlx", queue);
        foreach (var name in new[] { queue, $"{prefix}.response" })
        {
            await admin.ExchangeDeclareAsync(name, ExchangeType.Direct, durable: true);
            await admin.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false, new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-dead-letter-exchange"] = $"{prefix}.dlx"
            });
            await admin.QueueBindAsync(name, name, name);
        }

        string[] jobs = ["first", "behind-1", "behind-2"];
        await using (var publisher = BuildHost(Configure))
        {
            foreach (var job in jobs)
                await publisher.EnqueueAsync(prefix, job);
        }

        for (var death = 1; death <= deaths; death++)
            await TakeEverythingAndDieAsync(queue, jobs.Length);

        var expected = firstIsGivenUp ? jobs[1..] : jobs;
        await using var host = await StartHostAsync(Configure);
        await PollUntilAsync(() => Task.FromResult(RecordedJob.Of(prefix).Length >= expected.Length), "the healthy jobs did not run");
        if (firstIsGivenUp)
            await PollUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.dead") == 1, "the first job was not dead-lettered");

        Assert.Equal(expected, RecordedJob.Of(prefix));
        var dead = await admin.BasicGetAsync($"{prefix}.dead", autoAck: true);
        if (firstIsGivenUp)
            Assert.Contains("first", Encoding.UTF8.GetString(dead!.Body.Span), StringComparison.Ordinal);
        else
            Assert.Null(dead);

        void Configure(RabbitMqAsyncResponseOptions options)
        {
            UseOwnNames(options, prefix);
            options.DeclareTopology = false;
            options.DeadLetterExchange = $"{prefix}.dlx";
            options.WorkerSubscriber.MaxDeliveryAttempts = 2;
        }
    }

    [Fact]
    public async Task AParkTheBrokerRefuses_LeavesTheConsumerRunning_AndLandsOnceTheUserMayWriteIt()
    {
        // A park goes through the default exchange, which a least-privilege user may not write to. RabbitMQ
        // answers by closing the channel: once that was the consumer's, and the job came first again.
        var prefix = NewPrefix(NewId("r69-rabbit-park"));
        var own = $"^{prefix}\\..*";
        using var management = ManagementClient();
        var password = Guid.NewGuid().ToString("N"); // of a user that exists only for this test, on the test's broker
        (await management.PutAsJsonAsync($"api/users/{prefix}", new { password, tags = "" })).EnsureSuccessStatusCode();
        try
        {
            await PermitAsync(write: own);
            await using var connection = await ConnectAsync();
            await using var admin = await connection.CreateChannelAsync();
            await admin.ExchangeDeclareAsync($"{prefix}.dlx", ExchangeType.Direct, durable: true);
            await admin.QueueDeclareAsync($"{prefix}.retry", durable: true, exclusive: false, autoDelete: false, new Dictionary<string, object?>
            {
                ["x-message-ttl"] = 200,
                ["x-dead-letter-exchange"] = $"{prefix}.worker",
                ["x-dead-letter-routing-key"] = $"{prefix}.worker"
            });
            await admin.QueueBindAsync($"{prefix}.retry", $"{prefix}.dlx", $"{prefix}.worker");

            await using var host = await StartHostAsync(options =>
            {
                UseOwnNames(options, prefix);
                options.ConnectionString = new UriBuilder(Fixture.RabbitMqConnectionString!) { UserName = prefix, Password = password }.Uri.ToString();
                options.DeadLetterExchange = $"{prefix}.dlx";
                options.ParkQueue = $"{prefix}.parked";
                options.WorkerSubscriber.MaxDeliveryAttempts = 2;
                options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(100);
                options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(300);
            });
            await host.EnqueueAsync(prefix, "poison");
            await PollUntilAsync(() => Task.FromResult(host.Log.Lines.Count(IsRefusedPark) >= 3), "the park was not tried");
            await host.EnqueueAsync(prefix, "healthy");
            await PollUntilAsync(() => Task.FromResult(RecordedJob.Of(prefix).Contains("healthy")), "the job behind the refused park did not run");

            // Requeued, sent round the cycle, and at its cap: three runs, and none for a retry of the park.
            Assert.Equal(["poison", "poison", "poison", "healthy"], RecordedJob.Of(prefix));
            Assert.DoesNotContain(host.Log.Lines, line => line.Message.Contains("RabbitMQ subscriber failed", StringComparison.Ordinal));

            await PermitAsync(write: $"{own}|^amq\\.default$");
            await PollUntilAsync(async () => await admin.MessageCountAsync($"{prefix}.parked") == 1, "the park did not land once it was permitted");
            Assert.Equal(3, RecordedJob.Of(prefix).Count(job => job == "poison"));
        }
        finally
        {
            await management.DeleteAsync($"api/users/{prefix}");
        }

        async Task PermitAsync(string write)
            => (await management.PutAsJsonAsync($"api/permissions/%2F/{prefix}", new { configure = own, write, read = own })).EnsureSuccessStatusCode();

        static bool IsRefusedPark((LogLevel Level, string Message) line)
            => line.Level == LogLevel.Error && line.Message.StartsWith("Failed to park capped RabbitMQ delivery", StringComparison.Ordinal);
    }

    [Fact]
    public async Task APublishTheBrokerNeverAnswers_EndsWithPublishTimeout_AndPublishingGoesOnAfterwards()
    {
        var prefix = NewPrefix(NewId("r69-rabbit-silent"));
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        await using var publisher = BuildHost(options =>
        {
            UseOwnNames(options, prefix);
            options.ConnectionString = Through(proxy);
            options.PublishTimeout = TimeSpan.FromSeconds(3);
        });
        await publisher.EnqueueAsync(prefix, "before");

        proxy.Freeze();
        var publish = publisher.EnqueueAsync(prefix, "during");
        await Task.WhenAny(publish, Task.Delay(TimeSpan.FromSeconds(20)));
        Assert.True(publish.IsCompleted, "the publish still waits for the broker");
        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => publish);
        Assert.Contains("may have been accepted", timeout.Message, StringComparison.Ordinal);

        proxy.Cut(); // what the client's own heartbeat finds out later
        proxy.Restore();
        await PollUntilAsync(() => SucceedsAsync(() => publisher.EnqueueAsync(prefix, "after")), "nothing can be published any more");
    }

    [Fact]
    public async Task JobsReceivedFromAQueueSinceDeleted_AlsoRunWhenTheConnectionIsLostMeanwhile()
    {
        // The broker hands them to nobody else: the subscriber once dropped them, as it must drop the jobs of
        // a queue that still exists.
        var prefix = NewPrefix(NewId("r69-rabbit-deleted"));
        var broker = new Uri(Fixture.RabbitMqConnectionString!);
        var release = RecordedJob.Held[prefix] = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var proxy = new FaultProxy(broker.Host, broker.Port);
        await using var host = await StartHostAsync(options =>
        {
            UseOwnNames(options, prefix);
            options.ConnectionString = Through(proxy);
        });
        try
        {
            foreach (var job in new[] { "held", "2", "3", "4" })
                await host.EnqueueAsync(prefix, job);
            await using var connection = await ConnectAsync();
            await using var admin = await connection.CreateChannelAsync();
            await PollUntilAsync(
                async () => RecordedJob.Of(prefix).Length == 1 && await admin.MessageCountAsync($"{prefix}.worker") == 0,
                "the subscriber did not take all four jobs");

            await admin.QueueDeleteAsync($"{prefix}.worker");
            await Task.Delay(TimeSpan.FromSeconds(2)); // the broker's cancel reaches the subscriber; nothing shows it
            proxy.Cut();
            await PollUntilAsync(
                () => Task.FromResult(host.Log.Lines.Any(line => line.Message.Contains($"consumer for queue {prefix}.worker", StringComparison.Ordinal)
                    && line.Message.Contains("is gone", StringComparison.Ordinal))),
                "the subscriber did not notice the lost connection");
            release.SetResult();
            await PollUntilAsync(() => Task.FromResult(RecordedJob.Of(prefix).Length == 4), "jobs the subscriber had received were not run");

            proxy.Restore();
            await PollUntilAsync(() => SucceedsAsync(() => host.EnqueueAsync(prefix, "5")), "the subscriber did not declare its queue again");
            await PollUntilAsync(() => Task.FromResult(RecordedJob.Of(prefix).Contains("5")), "the subscriber does not consume the new queue");
            Assert.Equal(["held", "2", "3", "4"], RecordedJob.Of(prefix).Take(4));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>A process that receives what the queue holds, starts on it and is killed: nothing is settled.</summary>
    private async Task TakeEverythingAndDieAsync(string queue, int count)
    {
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.BasicQosAsync(0, 16, global: false);
        var received = 0;
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, _) =>
        {
            if (Interlocked.Increment(ref received) == count)
                all.TrySetResult();
            return Task.CompletedTask;
        };
        await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
        await all.Task.WaitAsync(DefaultTimeout);
        await connection.AbortAsync();
    }

    private string NewPrefix(string prefix)
    {
        _prefixes.Add(prefix);
        return prefix;
    }

    private void UseOwnNames(RabbitMqAsyncResponseOptions options, string prefix)
    {
        options.ConnectionString = Fixture.RabbitMqConnectionString!;
        options.WorkerExchange = options.WorkerRoutingKey = options.WorkerQueue = $"{prefix}.worker";
        options.ResponseExchange = options.ResponseRoutingKey = options.ResponseQueue = $"{prefix}.response";
    }

    private string Through(FaultProxy proxy)
        => new UriBuilder(Fixture.RabbitMqConnectionString!) { Host = proxy.Host, Port = proxy.Port }.Uri.ToString();

    private Task<IConnection> ConnectAsync()
        => new ConnectionFactory { Uri = new Uri(Fixture.RabbitMqConnectionString!), AutomaticRecoveryEnabled = false }.CreateConnectionAsync();

    /// <summary>The broker's management API, for a user with permissions of its own. The fixture keeps its AppHost to its own classes.</summary>
    private HttpClient ManagementClient()
    {
        var app = (DistributedApplication)typeof(IntegrationFixture)
            .GetProperty("App", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(Fixture)!;
        var client = new HttpClient { BaseAddress = app.GetEndpoint("rabbitmq", "management") };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String("guest:guest"u8));
        return client;
    }

    private static HostRun BuildHost(Action<RabbitMqAsyncResponseOptions> configure, string deployment = "only")
    {
        var log = new HostLog();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(log));
        services.AddSingleton<IRecordedJob>(new RecordedJob(deployment));
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithRabbitMqTransport(configure);
        return new HostRun(services.BuildServiceProvider(), log);
    }

    private static async Task<HostRun> StartHostAsync(Action<RabbitMqAsyncResponseOptions> configure, string deployment = "only")
    {
        var host = BuildHost(configure, deployment);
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
            foreach (var queue in new[] { "worker", "response", "dead", "retry", "parked" })
                await channel.QueueDeleteAsync($"{prefix}.{queue}");
            foreach (var exchange in new[] { "worker", "response", "dlx" })
                await channel.ExchangeDeleteAsync($"{prefix}.{exchange}");
        }
    }

    /// <summary>One process with the RabbitMQ transport. It publishes at once, and consumes once started.</summary>
    private sealed class HostRun(ServiceProvider provider, HostLog log) : IAsyncDisposable
    {
        private readonly List<IHostedService> _started = [];

        public HostLog Log { get; } = log;

        public Task EnqueueAsync(string test, string job)
            => provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRecordedJob>(target => target.RunAsync(test, job));

        public async Task StartAsync()
        {
            foreach (var service in provider.GetServices<IHostedService>())
            {
                await service.StartAsync(CancellationToken.None);
                _started.Add(service);
            }
        }

        public async ValueTask DisposeAsync()
        {
            for (var i = _started.Count - 1; i >= 0; i--)
                await _started[i].StopAsync(CancellationToken.None);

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
