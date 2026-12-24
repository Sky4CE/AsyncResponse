using AsyncResponse.Channels.NATS;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using NATS.Net;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The NATS channel and transport against a real server: a response that crosses a hand-over of its wait, what a
/// waiter's acknowledgement can be made to do, a flow and a waiter that hold up nobody else, and settlements while
/// the connection is down.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70NatsIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(30);
    private const string Response = """{"Status":2,"Message":"here"}""";

    private readonly string _run = Guid.NewGuid().ToString("N");

    // ---------------------------------------------------------------- a wait that is handed over

    [Fact]
    public async Task NoResponseIsLost_WhileItsWaitIsHandedOver()
    {
        // What a flow does when its host stops, and what the next execution does, with the response somewhere in
        // between. Each round has its own point in time, so together they meet every window.
        await using var app = await StartAsync();
        await using var publishing = await StartAsync(configure: options => options.DeliveryConfirmationTimeout = TimeSpan.FromMilliseconds(500));
        var lost = new ConcurrentQueue<string>();

        await Parallel.ForEachAsync(Enumerable.Range(0, 200), new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (round, _) =>
        {
            var id = "round-" + round;
            var first = await app.WaitRecoverablyAsync(id);
            var old = (await app.Store.GetAllAsync(id)).Select(registration => registration.RegistrationId).ToArray();
            var publish = Task.Run(() => publishing.Raw.SetRawResponseJson(Response, id));
            Spin(TimeSpan.FromMicroseconds(Random.Shared.Next(0, 900)));

            await ((IRecoveryRetainingWaiter)first).DisposeKeepingRecoveryAsync();
            await using var second = await app.WaitRecoverablyAsync(id);
            foreach (var registration in old)
                await app.Store.TryDeleteAsync(id, registration);

            var handedBack = await Record.ExceptionAsync(() => publish) is not null; // the transport delivers it again
            if (!handedBack
                && !first.ResponseTask.IsCompletedSuccessfully
                && !await CompletesAsync(second.ResponseTask)
                && !publishing.Resumed.Contains(id))
            {
                lost.Enqueue(id);
            }
        });

        Assert.Empty(lost);
    }

    [Fact]
    public async Task AResponseThatWentToAHostThatIsGone_ReachesTheWaiterThatTookOver()
    {
        // The server keeps the subscription of a host that vanished until its ping timeout: the response goes there,
        // and nobody acknowledges it.
        await using var app = await StartAsync();
        await using var publishing = await StartAsync();
        await using var vanished = await ConnectAsync();
        var silent = await vanished.SubscribeCoreAsync<string>(new NatsSubjectSchema(app.Prefix).ResponseSubject("cid"));
        await vanished.PingAsync();

        var publish = publishing.Raw.SetRawResponseJson(Response, "cid");
        Assert.NotNull((await silent.Msgs.ReadAsync(new CancellationTokenSource(Generous).Token)).Data);
        await silent.DisposeAsync();
        await using var waiter = await app.WaitRecoverablyAsync("cid");
        await publish.WaitAsync(Generous);

        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(Generous)).Message);
    }

    // ---------------------------------------------------------------- acknowledgements

    [Fact]
    public async Task AWaiterPublishesToNoSubjectButAnInbox()
    {
        // With the application's rights, and for whoever may publish a response.
        await using var app = await StartAsync();
        await using var waiter = await app.WaitAsync("cid", static response => response.Message == "here");
        await using var sender = await ConnectAsync();
        await using var watched = await sender.SubscribeCoreAsync<string>("orders" + _run + ".cancel-all");
        await using var inbox = await sender.SubscribeCoreAsync<string>("_INBOX." + _run + ".1");
        await sender.PingAsync();
        var subject = new NatsSubjectSchema(app.Prefix).ResponseSubject("cid");
        var envelope = AsyncResponseEnvelopeJson.SerializeRawSuccess("""{"Status":1,"Message":"working"}""");

        await sender.PublishAsync(subject, envelope, replyTo: "orders" + _run + ".cancel-all");
        await sender.PublishAsync(subject, envelope, replyTo: "_INBOX." + _run + ".1");

        // The waiter answers one after the other over one connection, and so does the server.
        await inbox.Msgs.ReadAsync(new CancellationTokenSource(Generous).Token);
        await sender.PingAsync();
        Assert.False(watched.Msgs.TryRead(out _));
        Assert.False(waiter.ResponseTask.IsCompleted);
    }

    [Fact]
    public async Task TheHostDoesNotStart_OnAConnectionThatDoesNotHearItself()
    {
        await using var app = await StartAsync(new NatsOpts { Url = fixture.NatsConnectionString, Echo = false });

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(app.StartHostAsync);

        Assert.Contains("NatsOpts.Echo", refusal.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- places

    [Fact]
    public async Task AFlowIsAnsweredByAJob_ThatOnlyThisHostCanRun()
    {
        // The flow's message stays unacknowledged for the whole wait, and the job behind it in the queue runs.
        var prefix = "flow" + _run;
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Services.AddSingleton<INatsConnection>(await ConnectAsync());
        builder.Services.AddTransient<IRound70NatsResponder, Round70NatsResponder>();
        builder.Services.AddAsyncResponse()
            .WithNatsChannel(options =>
            {
                options.SubjectPrefix = prefix;
                options.RecoveryBucket = "bucket-" + _run;
            })
            .WithNatsTransport(options => options.SubjectPrefix = prefix)
            .WithInMemoryDurableFlows()
            .WithDurableFlow<Round70NatsFlow, Round70NatsFlowInput>();
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var ids = new List<string>();
            for (var i = 0; i < 3; i++)
                ids.Add(await flows.StartAsync<Round70NatsFlow, Round70NatsFlowInput>(new Round70NatsFlowInput()));

            foreach (var id in ids)
                await EventuallyAsync(async () => (await flows.GetStateAsync(id))?.Status == FlowRunStatus.Succeeded);
        }
        finally
        {
            await host.StopAsync();
            await DeleteTransportAsync(host.Services.GetRequiredService<INatsConnection>(), prefix, "bucket-" + _run);
            await ((NatsConnection)host.Services.GetRequiredService<INatsConnection>()).DisposeAsync();
        }
    }

    [Fact]
    public async Task ABusyWaiterElsewhere_HoldsUpNoOtherResponse()
    {
        // Another host has the waiters. One of them is busy and acknowledges nothing, and five responses for it are
        // in front of everybody else's.
        await using var waiting = await StartAsync();
        var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var busyWaiter = await waiting.WaitAsync("busy", async _ =>
        {
            await busy.Task;
            return false;
        });
        var others = new List<IAsyncResponseWaiter<ConformanceResult>>();
        for (var i = 0; i < 20; i++)
            others.Add(await waiting.WaitAsync("other-" + i));

        await using var delivering = await StartAsync();
        var options = new NatsAsyncResponseTransportOptions { SubjectPrefix = delivering.Prefix };
        var subscriber = new NatsResponseIngressSubscriber(
            Options.Create(options), delivering.Connection, delivering.Provider.GetRequiredService<IAsyncResponseIngress>(), NullLogger<NatsResponseIngressSubscriber>.Instance);
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            var schema = new NatsTransportSubjectSchema(options);
            var jetStream = delivering.Connection.CreateJetStreamContext();
            await EventuallyAsync(() => ExistsAsync(jetStream, schema.ResponseStream));
            for (var i = 0; i < 5; i++)
                await PublishResponseAsync("busy");
            for (var i = 0; i < 20; i++)
                await PublishResponseAsync("other-" + i);

            foreach (var other in others)
                Assert.Equal("here", (await other.ResponseTask.WaitAsync(Generous)).Message);

            async Task PublishResponseAsync(string id)
                => await jetStream.PublishAsync(schema.ResponseSubject, Response, headers: new NatsHeaders { ["AR-Correlation-Id"] = id });
        }
        finally
        {
            busy.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
            subscriber.Dispose();
            foreach (var other in others)
                await other.DisposeAsync();
            await DeleteTransportAsync(delivering.Connection, delivering.Prefix, bucket: null);
        }
    }

    [Fact]
    public async Task ACreatedConsumer_HasNoLimitOnUnacknowledgedMessages()
    {
        await using var connection = await ConnectAsync();
        var jetStream = connection.CreateJetStreamContext();
        await jetStream.CreateStreamAsync(new StreamConfig("S-" + _run, ["s" + _run]));
        try
        {
            using var adapter = new NatsJetStreamTransportAdapter(jetStream);
            await adapter.EnsureConsumerAsync("S-" + _run, "s" + _run, "workers", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

            Assert.Equal(-1, (await jetStream.GetConsumerAsync("S-" + _run, "workers")).Info.Config.MaxAckPending);
        }
        finally
        {
            await jetStream.DeleteStreamAsync("S-" + _run);
        }
    }

    // ---------------------------------------------------------------- an outage

    [Fact]
    public async Task AJobThatIsDoneWhileTheServerIsAway_IsAcknowledgedLater_AndNotRunAgain()
    {
        // This connection gives a write up after a second without the server, so the ACK fails and is repeated.
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var connection = await ConnectAsync(new NatsOpts
        {
            Url = $"nats://{proxy.Host}:{proxy.Port}",
            CommandTimeout = TimeSpan.FromSeconds(1),
            PublishTimeoutOnDisconnected = true
        });
        await using var direct = await ConnectAsync();
        var runs = 0;
        await using var worker = await Worker.StartAsync(connection, direct, "ack" + _run, async _ =>
        {
            Interlocked.Increment(ref runs);
            proxy.Cut();
            while (connection.ConnectionState == NatsConnectionState.Open)
                await Task.Delay(20);
        });

        await worker.EnqueueAsync("the job");
        await EventuallyAsync(() => Volatile.Read(ref runs) == 1 && connection.ConnectionState != NatsConnectionState.Open);
        await Task.Delay(TimeSpan.FromSeconds(3)); // the first try has failed by then
        proxy.Restore();

        // Long before the message would come back (30 s).
        var clock = Stopwatch.StartNew();
        await EventuallyAsync(async () => await worker.UnacknowledgedAsync() == 0);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), $"The job was acknowledged only after {clock.Elapsed}.");
        Assert.Equal(1, Volatile.Read(ref runs));
    }

    [Fact]
    public async Task AMessageThatComesAgainAfterAnOutage_IsNotRunBesideItself_AndItsFirstDeliverySettlesIt()
    {
        // The outage is longer than the ack wait, so the server hands the message out once more as soon as it is back,
        // and the only process that takes any still has it in hand.
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var connection = await ConnectAsync(new NatsOpts { Url = $"nats://{proxy.Host}:{proxy.Port}" });
        await using var direct = await ConnectAsync();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;
        await using var worker = await Worker.StartAsync(
            connection,
            direct,
            "again" + _run,
            async _ =>
            {
                Interlocked.Increment(ref runs);
                DeliverySlot.Current!.Leave(); // as a flow that waits does, so the subscriber goes on fetching
                await release.Task;
            },
            ackWait: TimeSpan.FromSeconds(3));

        await worker.EnqueueAsync("the flow");
        await EventuallyAsync(() => Volatile.Read(ref runs) == 1);
        proxy.Cut();
        while (connection.ConnectionState == NatsConnectionState.Open)
            await Task.Delay(20);
        await Task.Delay(TimeSpan.FromSeconds(4));
        proxy.Restore();
        await EventuallyAsync(async () => await worker.DeliveriesAsync() >= 2);

        // A job that comes after it has been taken after it too.
        await worker.EnqueueAsync("the next");
        await EventuallyAsync(async () => await worker.WaitingAsync() == 0);
        release.TrySetResult();
        await EventuallyAsync(async () => await worker.RemainingAsync() == 0);
        Assert.Equal(2, Volatile.Read(ref runs)); // the flow once, and the next job
    }

    [Fact]
    public async Task AStopWhileTheServerIsAway_ReportsEveryJobThatWasAcknowledged()
    {
        // One job runs for good, five are queued and acknowledged, and the next one waits for room in the queue.
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var connection = await ConnectAsync(new NatsOpts { Url = $"nats://{proxy.Host}:{proxy.Port}" });
        await using var direct = await ConnectAsync();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = 0;
        await using var worker = await Worker.StartAsync(connection, direct, "stop" + _run, _ => release.Task, options =>
        {
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 5, TimeSpan.FromSeconds(4));
            options.OnBackgroundFailure = _ =>
            {
                Interlocked.Increment(ref reported);
                return ValueTask.CompletedTask;
            };
        });
        for (var i = 0; i < 10; i++)
            await worker.EnqueueAsync("job " + i);
        await EventuallyAsync(async () => await worker.RemainingAsync() == 4); // 10 less the 6 that were acknowledged

        proxy.Cut();
        while (connection.ConnectionState == NatsConnectionState.Open)
            await Task.Delay(20);
        var clock = Stopwatch.StartNew();
        await worker.StopAsync();

        Assert.Equal(5, Volatile.Read(ref reported));
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(15), $"The stop took {clock.Elapsed}.");
        proxy.Restore();
        release.TrySetResult();
    }

    // ---------------------------------------------------------------- helpers

    private static void Spin(TimeSpan time)
    {
        var until = Stopwatch.GetTimestamp() + (long)(time.TotalSeconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < until)
            Thread.SpinWait(8);
    }

    private static async Task<bool> CompletesAsync(Task task)
    {
        await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(2)));
        return task.IsCompletedSuccessfully;
    }

    private static async Task<bool> ExistsAsync(INatsJSContext jetStream, string stream)
    {
        try
        {
            await jetStream.GetStreamAsync(stream);
            return true;
        }
        catch (NatsJSApiException)
        {
            return false;
        }
    }

    private static async Task DeleteTransportAsync(INatsConnection connection, string prefix, string? bucket)
    {
        var schema = new NatsTransportSubjectSchema(new NatsAsyncResponseTransportOptions { SubjectPrefix = prefix });
        var jetStream = connection.CreateJetStreamContext();
        foreach (var stream in new[] { schema.WorkerStream, schema.ResponseStream, schema.DeadLetterStream, bucket is null ? null : "KV_" + bucket })
        {
            if (stream is not null && await ExistsAsync(jetStream, stream))
                await jetStream.DeleteStreamAsync(stream);
        }
    }

    private async Task<NatsConnection> ConnectAsync(NatsOpts? opts = null)
    {
        var connection = new NatsConnection(opts ?? new NatsOpts { Url = fixture.NatsConnectionString });
        await connection.ConnectAsync();
        return connection;
    }

    private async Task<App> StartAsync(NatsOpts? opts = null, Action<NatsAsyncResponseChannelOptions>? configure = null)
    {
        var app = new App("app" + _run, "bucket-" + _run, await ConnectAsync(opts));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IRound70NatsSpy>(app);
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

    /// <summary>One process with the channel. Several of them share the test's prefix and bucket.</summary>
    private sealed class App(string prefix, string bucket, NatsConnection connection) : IRound70NatsSpy, IAsyncDisposable
    {
        public string Prefix => prefix;
        public string Bucket => bucket;
        public NatsConnection Connection => connection;
        public ServiceProvider Provider { get; set; } = null!;

        /// <summary>The correlation ids whose recovery callback this process has run.</summary>
        public ConcurrentBag<string> Resumed { get; } = [];

        public IRawAsyncResponsePublisher Raw => Provider.GetRequiredService<IRawAsyncResponsePublisher>();
        public IRecoveryStateStore Store => Provider.GetRequiredService<IRecoveryStateStore>();

        public Task ResumeAsync(string correlationId)
        {
            Resumed.Add(correlationId);
            return Task.CompletedTask;
        }

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitAsync(string correlationId, Func<ConformanceResult, bool>? until = null)
            => WaitAsync(correlationId, response => ValueTask.FromResult(until?.Invoke(response) ?? true));

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitAsync(string correlationId, Func<ConformanceResult, ValueTask<bool>> until)
            => Provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter(correlationId, until, TimeSpan.FromMinutes(1));

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitRecoverablyAsync(string correlationId)
            => Provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<ConformanceResult>(
                correlationId,
                new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IRound70NatsSpy).FullName!,
                    MethodName = nameof(IRound70NatsSpy.ResumeAsync),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)]
                },
                timeout: TimeSpan.FromMinutes(1));

        /// <summary>Runs the checks a host runs when it starts.</summary>
        public Task StartHostAsync()
            => Provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            await Provider.DisposeAsync();
            var buckets = connection.CreateKeyValueStoreContext();
            try
            {
                await buckets.DeleteStoreAsync(bucket);
            }
            catch (NatsJSApiException)
            {
                // Another process of the test has done it, or nobody has created one.
            }

            await connection.DisposeAsync();
        }
    }

    /// <summary>A worker subscriber with streams of its own, over a connection that can fail, and a second connection that does not.</summary>
    private sealed class Worker(NatsWorkerSubscriber subscriber, INatsJSContext direct, NatsTransportSubjectSchema schema, string consumer) : IAsyncDisposable
    {
        private bool _stopped;

        public static async Task<Worker> StartAsync(
            NatsConnection connection, NatsConnection direct, string prefix, Func<string, Task> job, Action<NatsSubscriberOptions>? configure = null, TimeSpan? ackWait = null)
        {
            var options = new NatsAsyncResponseTransportOptions { SubjectPrefix = prefix };
            options.AckWait = ackWait ?? options.AckWait;
            configure?.Invoke(options.WorkerSubscriber);
            var schema = new NatsTransportSubjectSchema(options);
            var subscriber = new NatsWorkerSubscriber(Options.Create(options), connection, new Ingress(job), NullLogger<NatsWorkerSubscriber>.Instance);
            await subscriber.StartAsync(CancellationToken.None);
            var worker = new Worker(subscriber, direct.CreateJetStreamContext(), schema, options.WorkerConsumer);
            await EventuallyAsync(async () => await worker.InfoAsync() is not null);
            return worker;
        }

        public async Task EnqueueAsync(string job) => await direct.PublishAsync(schema.WorkerSubject, job);

        public async Task<long> UnacknowledgedAsync() => (await InfoAsync())!.NumAckPending;

        /// <summary>How many times a message has been handed out.</summary>
        public async Task<ulong> DeliveriesAsync() => (await InfoAsync())!.Delivered.ConsumerSeq;

        /// <summary>How many messages have never been handed out.</summary>
        public async Task<long> WaitingAsync() => (long)(await InfoAsync())!.NumPending;

        /// <summary>How many jobs have not been acknowledged, delivered or not.</summary>
        public async Task<long> RemainingAsync() => (await direct.GetStreamAsync(schema.WorkerStream)).Info.State.Messages;

        private async Task<ConsumerInfo?> InfoAsync()
        {
            try
            {
                return (await direct.GetConsumerAsync(schema.WorkerStream, consumer)).Info;
            }
            catch (NatsJSApiException)
            {
                return null; // not created yet
            }
        }

        /// <summary>Stops within the time a host gives its services.</summary>
        public async Task StopAsync()
        {
            _stopped = true;
            using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            await subscriber.StopAsync(budget.Token);
        }

        public async ValueTask DisposeAsync()
        {
            if (!_stopped)
                await StopAsync();
            subscriber.Dispose();
            foreach (var stream in new[] { schema.WorkerStream, schema.DeadLetterStream })
            {
                if (await ExistsAsync(direct, stream))
                    await direct.DeleteStreamAsync(stream);
            }
        }

        private sealed class Ingress(Func<string, Task> job) : IAsyncResponseIngress
        {
            public Task HandleWorkerMessageAsync(string messageJson) => job(messageJson);

            public Task HandleResponseMessageAsync(string messageJson, string? correlationId = null) => Task.CompletedTask;
        }
    }
}

public interface IRound70NatsSpy
{
    Task ResumeAsync(string correlationId);
}

public interface IRound70NatsResponder
{
    Task RespondAsync(string correlationId);
}

public sealed class Round70NatsResponder(IAsyncResponsePublisher publisher) : IRound70NatsResponder
{
    public Task RespondAsync(string correlationId) => publisher.SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = "here" }, correlationId);
}

public sealed record Round70NatsFlowInput;

/// <summary>A flow whose step is answered by a job of its own application.</summary>
public sealed class Round70NatsFlow(IAsyncResponseBuilder builder) : IDurableFlow<Round70NatsFlowInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, Round70NatsFlowInput input)
        => await flow.AwaitStepAsync<ConformanceResult>("answer", async correlationId => await builder.EnqueueWorkerAsync<IRound70NatsResponder>(responder => responder.RespondAsync(correlationId)));
}
