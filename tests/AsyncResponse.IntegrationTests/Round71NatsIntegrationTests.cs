using AsyncResponse.Channels.NATS;
using AsyncResponse.Conformance;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Net;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The NATS channel against a real server: a lost response beside a wildcard subscription, a slow waiter whose id is used
/// again, waits and publishes around an outage, and the watchdog's scan of a large bucket.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71NatsIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(30);
    private const string Response = """{"Status":2,"Message":"here"}""";

    private readonly string _run = Guid.NewGuid().ToString("N");

    // ---------------------------------------------------------------- silence that proves nothing

    [Fact]
    public async Task ALostResponse_IsHandedBack_WhileAWildcardSubscriptionHearsIt_AndRecoveredAfterwards()
    {
        // `nats sub`, on this test's own subjects: the server counts it as a listener for every response.
        await using var app = await StartAsync(configure: options => options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(500));
        await ((IRecoveryRetainingWaiter)await app.WaitRecoverablyAsync("cid")).DisposeKeepingRecoveryAsync(); // its host is gone
        await using var auditor = await ConnectAsync();
        var audit = await auditor.SubscribeCoreAsync<string>(app.Prefix + ".>");
        await auditor.PingAsync();
        await app.StartHostAsync();
        Assert.Equal(1, app.Log.Count(LogLevel.Warning, "does not tell this host when nobody listens"));

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => app.Raw.SetRawResponseJson(Response, "cid").WaitAsync(Generous));
        Assert.Empty(app.Resumed);

        await audit.DisposeAsync();
        await auditor.PingAsync();
        await app.Raw.SetRawResponseJson(Response, "cid").WaitAsync(Generous); // the transport delivers it again
        Assert.Equal(["cid"], app.Resumed);
        Assert.Empty(await app.Store.GetAllAsync("cid"));
    }

    [Fact]
    public async Task AHostWithTheSubjectsToItself_StartsWithoutAWarning()
    {
        await using var app = await StartAsync();

        await app.StartHostAsync();

        Assert.Equal(0, app.Log.Count(LogLevel.Warning, "NATS"));
    }

    // ---------------------------------------------------------------- a slow waiter

    [Fact]
    public async Task TheNextWaitOnAnId_NeverGetsTheResponseOfTheWaitBefore()
    {
        // An Until that works on a progress message for a little longer than the publisher waits for an acknowledgement,
        // and an application that waits on the same id again as soon as it has its response.
        await using var waiting = await StartAsync();
        await using var publishing = await StartAsync(configure: options => options.DeliveryConfirmationTimeout = TimeSpan.FromSeconds(1));
        var publisher = publishing.Provider.GetRequiredService<IAsyncResponsePublisher>();
        var wrong = new ConcurrentQueue<string>();

        await Parallel.ForEachAsync(Enumerable.Range(0, 48), new ParallelOptions { MaxDegreeOfParallelism = 12 }, async (round, _) =>
        {
            var id = "round-" + round;
            Task publish;
            await using (var first = await waiting.WaitAsync(id, async response =>
            {
                if (response.Status != ConformanceStatus.Running)
                    return true;
                await Task.Delay(TimeSpan.FromMilliseconds(1_000 + 10 * round), CancellationToken.None);
                return false;
            }))
            {
                await publisher.SetResponse(new ConformanceResult { Status = ConformanceStatus.Running }, id);
                publish = publisher.SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = "first" }, id);
                Assert.Equal("first", (await first.ResponseTask.WaitAsync(Generous)).Message);
            }

            await using var second = await waiting.WaitAsync(id, static _ => ValueTask.FromResult(true));
            await publish.WaitAsync(Generous);
            await publisher.SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = "second" }, id);
            if ((await second.ResponseTask.WaitAsync(Generous)).Message != "second")
                wrong.Enqueue(id);
        });

        Assert.Empty(wrong);
    }

    // ---------------------------------------------------------------- around an outage

    [Fact]
    public async Task AWaiterThatComesBackAfterThePublisher_GetsTheResponse_FromTheSamePublish()
    {
        // The outage has cut off both. The publisher is back first, and hears that nobody listens.
        var server = new Uri(fixture.NatsConnectionString);
        await using var waitersWay = new FaultProxy(server.Host, server.Port);
        await using var publishersWay = new FaultProxy(server.Host, server.Port);
        await using var waiting = await StartAsync(Through(waitersWay));
        await using var publishing = await StartAsync(Through(publishersWay));
        await using var waiter = await waiting.WaitRecoverablyAsync("cid");
        waitersWay.Cut();
        publishersWay.Cut();
        await EventuallyAsync(() => waiting.Connection.ConnectionState != NatsConnectionState.Open && publishing.Connection.ConnectionState != NatsConnectionState.Open);
        publishersWay.Restore();
        await EventuallyAsync(() => publishing.Log.Count(LogLevel.Information, "NATS channel uses is back") == 1);

        var publish = publishing.Provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = "here" }, "cid");
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.False(publish.IsCompleted, $"the publish has ended already: {publish.Exception?.InnerException}");
        waitersWay.Restore();

        await publish.WaitAsync(Generous);
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(Generous)).Message);
        Assert.Empty(publishing.Resumed);
        Assert.Equal(1, publishing.Log.Count(LogLevel.Warning, "NATS channel uses is lost"));
    }

    [Fact]
    public async Task RegistrationsOfWaitsThatEndWhileNatsDoesNotAnswer_AreDeletedLater()
    {
        // The server is there and says nothing, so the deletes are sent and fail.
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var direct = await StartAsync();
        await using var app = await StartAsync(
            Through(proxy) with { PingInterval = TimeSpan.FromSeconds(2), RequestTimeout = TimeSpan.FromSeconds(1) },
            options => options.DisposalDrainTimeout = TimeSpan.FromSeconds(8));
        var ids = Enumerable.Range(0, 20).Select(i => "cid-" + i).ToArray();
        var waits = await Task.WhenAll(ids.Select(id => app.WaitRecoverablyAsync(id)));

        proxy.Freeze();
        await Task.WhenAll(waits.Select(wait => wait.DisposeAsync().AsTask())).WaitAsync(Generous); // the callers have given up
        Assert.Equal(ids.Length, await RegisteredAsync());
        proxy.Restore();

        await EventuallyAsync(async () => await RegisteredAsync() == 0);
        await direct.Raw.SetRawResponseJson(Response, ids[0]).WaitAsync(Generous); // the late answer
        Assert.Empty(direct.Resumed);

        async Task<int> RegisteredAsync()
        {
            var found = await Task.WhenAll(ids.Select(id => direct.Store.GetAllAsync(id)));
            return found.Sum(static registrations => registrations.Count);
        }
    }

    [Fact]
    public async Task AWaitThatBeginsDuringAnOutage_FailsAfterThirtySeconds_AndSendsNothing()
    {
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var app = await StartAsync(Through(proxy));
        proxy.Cut();
        await EventuallyAsync(() => app.Connection.ConnectionState != NatsConnectionState.Open);
        var triggered = false;
        var clock = Stopwatch.StartNew();

        var failure = await Assert.ThrowsAsync<TimeoutException>(() => app.Provider.GetRequiredService<IAsyncResponseBuilder>()
            .For<ConformanceResult>()
            .WaitAsync(_ =>
            {
                triggered = true;
                return Task.CompletedTask;
            })
            .WaitAsync(TimeSpan.FromSeconds(60)));

        Assert.Contains("No remote operation was triggered", failure.Message, StringComparison.Ordinal);
        Assert.InRange(clock.Elapsed, TimeSpan.FromSeconds(25), TimeSpan.FromSeconds(55));
        Assert.False(triggered);
        proxy.Restore();
    }

    // ---------------------------------------------------------------- the watchdog's scan

    [Fact]
    public async Task TheScanOfALargeBucket_FindsEveryRegistration_AndTheConnectionAnswersMeanwhile()
    {
        // More keys than the client keeps of a listing (16,384), on a connection that waits for room for the rest instead
        // of throwing it away. What it waits for then comes over the same connection.
        const int registrations = 30_000;
        await using var filler = await StartAsync();
        await filler.Store.SaveAsync("seed-0000000", Registration("seed-0000000"), TimeSpan.FromMinutes(5));
        var jetStream = filler.Connection.CreateJetStreamContext();
        var bucket = $"$KV.{filler.Bucket}.";
        var value = (await (await jetStream.GetStreamAsync("KV_" + filler.Bucket)).GetAsync(new StreamMsgGetRequest { LastBySubj = bucket + NatsSubjectSchema.RecoveryKey("seed-0000000") })).Message.Data;
        var template = System.Text.Encoding.UTF8.GetString(value.Span);
        await Parallel.ForEachAsync(Enumerable.Range(1, registrations - 1), new ParallelOptions { MaxDegreeOfParallelism = 256 }, async (i, token) =>
        {
            var id = $"seed-{i:0000000}";
            (await jetStream.PublishAsync(bucket + NatsSubjectSchema.RecoveryKey(id), template.Replace("seed-0000000", id, StringComparison.Ordinal), cancellationToken: token)).EnsureSuccess();
        });

        await using var scanning = await StartAsync(new NatsOpts { Url = fixture.NatsConnectionString, SubPendingChannelFullMode = BoundedChannelFullMode.Wait });
        var found = new HashSet<string>(StringComparer.Ordinal);
        var scan = Task.Run(async () =>
        {
            await foreach (var state in scanning.Provider.GetRequiredService<IRecoveryStateScanner>().ScanAsync())
                found.Add(state.CorrelationId!);
        });
        var longest = TimeSpan.Zero;
        while (!scan.IsCompleted)
        {
            var ping = Stopwatch.StartNew();
            await scanning.Connection.PingAsync(new CancellationTokenSource(Generous).Token);
            longest = ping.Elapsed > longest ? ping.Elapsed : longest;
            await Task.Delay(5);
        }

        await scan;
        Assert.Equal(registrations, found.Count);
        Assert.True(longest < TimeSpan.FromSeconds(4), $"The connection did not answer for {longest}."); // it stood still for 5 s
    }

    // ---------------------------------------------------------------- helpers

    private static NatsOpts Through(FaultProxy proxy) => new() { Url = $"nats://{proxy.Host}:{proxy.Port}" };

    private static RecoveryState Registration(string correlationId) => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = correlationId,
        PayloadTypeFullName = typeof(ConformanceResult).FullName,
        RegisteredAtUtc = DateTime.UtcNow
    };

    private async Task<NatsConnection> ConnectAsync(NatsOpts? opts = null)
    {
        var connection = new NatsConnection(opts ?? new NatsOpts { Url = fixture.NatsConnectionString });
        await connection.ConnectAsync();
        return connection;
    }

    /// <summary>One process of the application. All of them share the subjects and the bucket of this test.</summary>
    private async Task<App> StartAsync(NatsOpts? opts = null, Action<NatsAsyncResponseChannelOptions>? configure = null)
    {
        var app = new App("app" + _run, "bucket-" + _run, await ConnectAsync(opts));
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Information).AddProvider(app.Log));
        services.AddSingleton<IRound71NatsSpy>(app);
        services.AddSingleton<INatsConnection>(app.Connection);
        services.AddAsyncResponse()
            .WithNatsChannel(options =>
            {
                options.SubjectPrefix = app.Prefix;
                options.RecoveryBucket = app.Bucket;
                options.RecoveryStateExpiry = TimeSpan.FromMinutes(5);
                configure?.Invoke(options);
            })
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows();
        app.Provider = services.BuildServiceProvider();
        _ = app.Provider.GetRequiredService<IAsyncResponseSubscriber>();
        return app;
    }

    private static Task EventuallyAsync(Func<bool> condition) => EventuallyAsync(() => Task.FromResult(condition()));

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var clock = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(clock.Elapsed < Generous, $"It had not happened after {Generous}.");
            await Task.Delay(25);
        }
    }

    private sealed class App(string prefix, string bucket, NatsConnection connection) : IRound71NatsSpy, IAsyncDisposable
    {
        public string Prefix => prefix;
        public string Bucket => bucket;
        public NatsConnection Connection => connection;
        public HostLog Log { get; } = new();
        public ServiceProvider Provider { get; set; } = null!;

        /// <summary>The correlation ids whose recovery callback this process has run.</summary>
        public ConcurrentQueue<string> Resumed { get; } = [];

        public IRawAsyncResponsePublisher Raw => Provider.GetRequiredService<IRawAsyncResponsePublisher>();
        public IRecoveryStateStore Store => Provider.GetRequiredService<IRecoveryStateStore>();

        public Task ResumeAsync(string correlationId)
        {
            Resumed.Enqueue(correlationId);
            return Task.CompletedTask;
        }

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitAsync(string correlationId, Func<ConformanceResult, ValueTask<bool>> until)
            => Provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter(correlationId, until, TimeSpan.FromMinutes(1));

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitRecoverablyAsync(string correlationId)
            => Provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<ConformanceResult>(
                correlationId,
                new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IRound71NatsSpy).FullName!,
                    MethodName = nameof(IRound71NatsSpy.ResumeAsync),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
                },
                timeout: TimeSpan.FromMinutes(1));

        /// <summary>Runs the checks a host runs when it starts.</summary>
        public Task StartHostAsync()
            => Provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            await Provider.DisposeAsync();
            await using var direct = connection.ConnectionState == NatsConnectionState.Open ? null : new NatsConnection(connection.Opts);
            try
            {
                await (direct ?? connection).CreateKeyValueStoreContext().DeleteStoreAsync(bucket, new CancellationTokenSource(TimeSpan.FromSeconds(10)).Token);
            }
            catch (Exception ex) when (ex is NatsException or OperationCanceledException)
            {
                // Another process of the test has done it, or the server cannot be reached this way.
            }

            await connection.DisposeAsync();
        }
    }

    /// <summary>What the library logs, from Information up.</summary>
    private sealed class HostLog : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _lines = new();

        public int Count(LogLevel level, string text) => _lines.Count(line => line.Level == level && line.Message.Contains(text, StringComparison.Ordinal));

        public ILogger CreateLogger(string categoryName) => categoryName.StartsWith("AsyncResponse", StringComparison.Ordinal) ? this : NullLogger.Instance;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue((logLevel, formatter(state, exception)));

        public void Dispose()
        {
        }
    }
}

public interface IRound71NatsSpy
{
    Task ResumeAsync(string correlationId);
}
