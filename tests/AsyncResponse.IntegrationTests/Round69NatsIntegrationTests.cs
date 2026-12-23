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
using NATS.Client.Serializers.Json;
using NATS.Net;
using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The NATS channel and transport against a real server: a stream that captures the response subjects,
/// an outage of the connection, a connection with a serializer registry of the application's own, a
/// recovery bucket or dead-letter stream that is not there, and messages the client cannot decode or
/// that fill the size limit.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69NatsIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(30);

    private readonly string _run = Guid.NewGuid().ToString("N");

    // ---------------------------------------------------------------- who else listens

    [Fact]
    public async Task AStreamOverTheResponseSubjects_KeepsTheHostFromStarting_UntilItIsGone()
    {
        await using var app = await StartAsync();
        var jetStream = app.Connection.CreateJetStreamContext();
        await jetStream.CreateStreamAsync(new StreamConfig("APP-" + _run, [app.Prefix + ".>"]));
        try
        {
            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(app.StartHostAsync);

            Assert.Contains($"'APP-{_run}'", refusal.Message, StringComparison.Ordinal);
            Assert.Contains($"'{app.Prefix}.>'", refusal.Message, StringComparison.Ordinal);
        }
        finally
        {
            await jetStream.DeleteStreamAsync("APP-" + _run);
        }

        await app.StartHostAsync();
    }

    [Fact]
    public async Task AStreamThatAppearsLater_NeverPassesForAWaiter()
    {
        // The start has asked already, so only the answers can tell: the stream acknowledges every
        // publish, and with a live waiter there are two answers.
        await using var app = await StartAsync();
        await app.StartHostAsync();
        await app.ArmAsync("lost");
        var jetStream = app.Connection.CreateJetStreamContext();
        await jetStream.CreateStreamAsync(new StreamConfig("APP-" + _run, [app.Prefix + ".>"]));
        try
        {
            await using var waiter = await app.WaitAsync("live");
            await app.Raw.SetRawResponseJson("""{"Status":2,"Message":"here"}""", "live");
            Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(Generous)).Message);

            await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => app.Raw.SetRawResponseJson("""{"Status":2}""", "lost"));
            Assert.Equal(-1, await app.Probe.CountActiveSubscribersAsync("lost"));
            Assert.Empty(app.Spy.Resumed);
        }
        finally
        {
            await jetStream.DeleteStreamAsync("APP-" + _run);
        }

        // What the transport does with a response that was handed back.
        await app.Raw.SetRawResponseJson("""{"Status":2}""", "lost");
        await EventuallyAsync(() => app.Spy.Resumed.Count == 1);
    }

    // ---------------------------------------------------------------- an outage

    [Fact]
    public async Task AResponseWaitsForAServerThatRestarts_WhileProbesAndJobPublishesEnd()
    {
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var app = await StartAsync(new NatsOpts { Url = $"nats://{proxy.Host}:{proxy.Port}" });
        await using var waiter = await app.WaitAsync("cid");
        const string response = """{"Status":2,"Message":"here"}""";
        var transport = new NatsWorkerTransport(
            Options.Create(new NatsAsyncResponseTransportOptions { SubjectPrefix = app.Prefix, PublishMaxAttempts = 1 }),
            app.Connection);
        proxy.Cut();
        while (app.Connection.ConnectionState == NatsConnectionState.Open)
            await Task.Delay(20);

        var clock = Stopwatch.StartNew();
        var publish = app.Raw.SetRawResponseJson(response, "cid");
        var probe = app.Probe.CountActiveSubscribersAsync("cid").AsTask();
        var job = transport.PublishAsync(Job());

        // 2 + 5 s, and 5 + 5 s. Without limits of their own they waited for the server.
        Assert.Equal(-1, await probe.WaitAsync(Generous));
        Assert.IsType<TimeoutException>(await Record.ExceptionAsync(() => job.WaitAsync(Generous)));
        Assert.True(clock.Elapsed < Generous, "the job publish ran into the test's guard");

        // The job behind the response has finished, so its publish has 5 + 25 s. The client looks for the
        // server every 5 s by now.
        Assert.False(publish.IsCompleted, "the response publish gave up after ten seconds");
        proxy.Restore();
        await publish.WaitAsync(Generous);
        Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(Generous)).Message);
        await transport.PublishAsync(Job()).WaitAsync(Generous);
        await app.Connection.CreateJetStreamContext().DeleteStreamAsync(new NatsTransportSubjectSchema(new NatsAsyncResponseTransportOptions { SubjectPrefix = app.Prefix }).WorkerStream);
    }

    // ---------------------------------------------------------------- the application's serializer registry

    [Fact]
    public async Task WithAJsonRegistryOnTheConnection_WaitsResponsesAndRecoveryWork()
    {
        await using var app = await StartAsync(new NatsOpts { Url = fixture.NatsConnectionString, SerializerRegistry = NatsJsonSerializerRegistry.Default });

        await using (var waiter = await app.WaitAsync("cid"))
        {
            await app.Raw.SetRawResponseJson("""{"Status":2,"Message":"here"}""", "cid");
            Assert.Equal("here", (await waiter.ResponseTask.WaitAsync(Generous)).Message);
        }

        // The second registration of an id reads the first one: a flow that re-attaches after a crash.
        await app.ArmAsync("lost");
        await app.ArmAsync("lost");
        Assert.Equal(2, (await app.Store.GetAllAsync("lost")).Count);
        await app.Raw.SetRawResponseJson("""{"Status":2}""", "lost");
        await EventuallyAsync(() => app.Spy.Resumed.Count == 2);
    }

    [Fact]
    public async Task ARegistrationAnOlderHostWroteThroughAJsonRegistry_FailsOnlyItsOwnId()
    {
        // One JSON string instead of an envelope. It was never readable; it must not stop anything else.
        await using var app = await StartAsync();
        await app.ArmAsync("other"); // creates the bucket
        var bucket = await app.Connection.CreateKeyValueStoreContext().GetStoreAsync(app.Bucket);
        await bucket.PutAsync(NatsSubjectSchema.RecoveryKey("quoted"), """{"States":[]}""", NatsJsonSerializerRegistry.Default.GetSerializer<string>());

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => app.Store.GetAllAsync("quoted"));
        await using var waiter = await app.WaitAsync("cid");
        Assert.Single(await app.Store.GetAllAsync("other"));
    }

    [Fact]
    public async Task AResponseFromARemoteSystem_KeepsItsBody_WithAJsonRegistry()
    {
        const string body = """{"CorrelationId":"cid","Status":2}""";
        await using var connection = await ConnectAsync(new NatsOpts { Url = fixture.NatsConnectionString, SerializerRegistry = NatsJsonSerializerRegistry.Default });
        await using var stream = await StreamAsync(connection, "REG-" + _run, "reg" + _run + ".response");
        await stream.Transport.EnsureConsumerAsync(stream.Name, stream.Subject, "responses", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        await stream.JetStream.PublishAsync(stream.Subject, Encoding.UTF8.GetBytes(body), NatsRawSerializer<byte[]>.Default);

        Assert.Equal(body, (await stream.NextAsync("responses")).Payload);
    }

    // ---------------------------------------------------------------- things that are not there

    [Fact]
    public async Task ARecoveryBucketThatWasDeleted_IsCreatedAgain_ByWhateverNeedsItNext()
    {
        await using var app = await StartAsync();
        var buckets = app.Connection.CreateKeyValueStoreContext();
        await using (await app.WaitAsync("before"))
        {
        }

        // A wait, which writes.
        await buckets.DeleteStoreAsync(app.Bucket);
        await using (var waiter = await app.WaitAsync("after"))
        {
            Assert.False(waiter.ResponseTask.IsCompleted);
            Assert.Single(await app.Store.GetAllAsync("after"));

            // A look-up, a scan and the end of the wait, which read and delete.
            await buckets.DeleteStoreAsync(app.Bucket);
            Assert.Empty(await app.Store.GetAllAsync("after"));
            await buckets.DeleteStoreAsync(app.Bucket);
            var scanned = 0;
            await foreach (var _ in app.Scanner.ScanAsync())
                scanned++;
            Assert.Equal(0, scanned);
            await buckets.DeleteStoreAsync(app.Bucket);
        }

        await app.ArmAsync("lost");
        await app.Raw.SetRawResponseJson("""{"Status":2}""", "lost");
        await EventuallyAsync(() => app.Spy.Resumed.Count == 1);
    }

    [Fact]
    public async Task TheCopyOfAnAckedJob_IsWrittenOnce_WhenTheDeadLetterStreamAnswersAgain()
    {
        // The stream exists, but nobody answers on its subject, as while its leader is being elected.
        await using var connection = await ConnectAsync();
        var (options, schema) = Transport();
        await using var deadLetters = await StreamAsync(connection, schema.DeadLetterStream, "elsewhere" + _run);
        await using var jobs = await StreamAsync(connection, schema.WorkerStream, schema.WorkerSubject);
        await jobs.Transport.EnsureConsumerAsync(jobs.Name, jobs.Subject, "workers", TimeSpan.FromSeconds(30), 5, CancellationToken.None);
        await jobs.Transport.PublishAsync(jobs.Subject, "the job", headers: null, CancellationToken.None);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4);
        await using var dispatcher = new NatsMessageDispatcher(
            (_, _) =>
            {
                failed.TrySetResult();
                throw new InvalidOperationException("boom");
            },
            jobs.Transport, options, options.WorkerSubscriber, schema, NullLogger.Instance, NatsSubscriberRole.Worker, "workers");

        await dispatcher.HandleAsync(await jobs.NextAsync("workers"), CancellationToken.None);
        await failed.Task.WaitAsync(Generous);
        await Task.Delay(TimeSpan.FromSeconds(2)); // several attempts fall into this; the outcome does not depend on how many
        await deadLetters.JetStream.UpdateStreamAsync(new StreamConfig(schema.DeadLetterStream, [schema.DeadLetterSubject]));

        await EventuallyAsync(async () => await deadLetters.CountAsync() == 1);
    }

    // ---------------------------------------------------------------- messages out of the ordinary

    [Fact]
    public async Task AMessageWithAMalformedHeader_IsDeadLetteredWithItsBody()
    {
        await using var connection = await ConnectAsync();
        var (options, schema) = Transport();
        await using var jobs = await StreamAsync(connection, schema.WorkerStream, schema.WorkerSubject);
        await using var deadLetters = await StreamAsync(connection, schema.DeadLetterStream, schema.DeadLetterSubject);
        await jobs.Transport.EnsureConsumerAsync(jobs.Name, jobs.Subject, "workers", TimeSpan.FromSeconds(30), 5, CancellationToken.None);
        const string body = """{"CorrelationId":"cid","Status":2}""";
        await PublishRawAsync(jobs.Subject, "NATS/1.0\r\nX-Token : s3cret\r\n\r\n", body);
        var handled = false;
        await using var dispatcher = new NatsMessageDispatcher(
            (_, _) =>
            {
                handled = true;
                return Task.CompletedTask;
            },
            jobs.Transport, options, options.WorkerSubscriber, schema, NullLogger.Instance, NatsSubscriberRole.Worker, "workers");

        await dispatcher.HandleAsync(await jobs.NextAsync("workers"), CancellationToken.None);

        Assert.False(handled);
        await deadLetters.Transport.EnsureConsumerAsync(deadLetters.Name, deadLetters.Subject, "reader", TimeSpan.FromSeconds(30), 1, CancellationToken.None);
        var copy = await deadLetters.NextAsync("reader");
        Assert.Equal(body, copy.Payload);
        Assert.DoesNotContain("s3cret", copy.Headers["AR-DeadLetter-Reason"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task AJobThatFillsTheServersLimit_IsDeadLettered()
    {
        await using var connection = await ConnectAsync();
        var (options, schema) = Transport();
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
        await using var jobs = await StreamAsync(connection, schema.WorkerStream, schema.WorkerSubject);
        await using var deadLetters = await StreamAsync(connection, schema.DeadLetterStream, schema.DeadLetterSubject);
        await jobs.Transport.EnsureConsumerAsync(jobs.Name, jobs.Subject, "workers", TimeSpan.FromSeconds(30), 1, CancellationToken.None);
        var headers = new Dictionary<string, string> { ["Nats-Msg-Id"] = Guid.NewGuid().ToString("N") };
        var headerBlock = "NATS/1.0\r\n\r\n".Length + headers.Sum(header => header.Key.Length + header.Value.Length + ": \r\n".Length);
        var body = new string('x', connection.ServerInfo!.MaxPayload - headerBlock); // to the last byte
        await jobs.Transport.PublishAsync(jobs.Subject, body, headers, CancellationToken.None);
        await using var dispatcher = new NatsMessageDispatcher(
            (_, _) => throw new InvalidOperationException(new string('e', 600)),
            jobs.Transport, options, options.WorkerSubscriber, schema, NullLogger.Instance, NatsSubscriberRole.Worker, "workers");

        await dispatcher.HandleAsync(await jobs.NextAsync("workers"), CancellationToken.None);

        Assert.Equal(1, await deadLetters.CountAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // several filters are a different request to the server
    public async Task ACreatedConsumer_LeavesTheStreamsOtherMessagesAlone(bool withReplyTarget)
    {
        await using var connection = await ConnectAsync();
        var prefix = "app" + _run;
        await using var stream = await StreamAsync(connection, "APP-" + _run, prefix + ".>");
        await stream.Transport.EnsureConsumerAsync(
            stream.Name, prefix + ".response", withReplyTarget ? [prefix + ".response.eu"] : [], "responses", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        await stream.Transport.PublishAsync(prefix + ".deadletter", "a foreign message", headers: null, CancellationToken.None);
        if (withReplyTarget)
            await stream.Transport.PublishAsync(prefix + ".response.eu", "a response", headers: null, CancellationToken.None);
        await stream.Transport.PublishAsync(prefix + ".response", "a response", headers: null, CancellationToken.None);

        Assert.Equal("a response", (await stream.NextAsync("responses")).Payload);
        if (withReplyTarget)
            Assert.Equal("a response", (await stream.NextAsync("responses")).Payload);
    }

    // ---------------------------------------------------------------- helpers

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] }
    };

    private (NatsAsyncResponseTransportOptions Options, NatsTransportSubjectSchema Schema) Transport()
    {
        var options = new NatsAsyncResponseTransportOptions { SubjectPrefix = "t" + _run };
        return (options, new NatsTransportSubjectSchema(options));
    }

    private async Task<NatsConnection> ConnectAsync(NatsOpts? opts = null)
    {
        var connection = new NatsConnection(opts ?? new NatsOpts { Url = fixture.NatsConnectionString });
        await connection.ConnectAsync();
        return connection;
    }

    private async Task<App> StartAsync(NatsOpts? opts = null)
    {
        var connection = await ConnectAsync(opts);
        var app = new App("app" + _run, "bucket-" + _run, connection);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IConformanceRecoverySpy>(new ConformanceRecoverySpy());
        services.AddSingleton<INatsConnection>(connection);
        services.AddAsyncResponse()
            .WithNatsChannel(options =>
            {
                options.SubjectPrefix = app.Prefix;
                options.RecoveryBucket = app.Bucket;
                options.RecoveryStateExpiry = TimeSpan.FromMinutes(5);
            })
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows();
        app.Provider = services.BuildServiceProvider();
        return app;
    }

    /// <summary>A stream of the test's own, with the transport's adapter over it.</summary>
    private static async Task<OwnedStream> StreamAsync(NatsConnection connection, string name, string subject)
    {
        var jetStream = connection.CreateJetStreamContext();
        await jetStream.CreateStreamAsync(new StreamConfig(name, [subject]));
        return new OwnedStream(jetStream, new NatsJetStreamTransportAdapter(jetStream), name, subject);
    }

    /// <summary>Publishes a message no client library would send: its header block goes out as it is.</summary>
    private async Task PublishRawAsync(string subject, string headers, string body)
    {
        using var guard = new CancellationTokenSource(Generous);
        var server = new Uri(fixture.NatsConnectionString);
        using var client = new TcpClient();
        await client.ConnectAsync(server.Host, server.Port, guard.Token);
        var wire = client.GetStream();
        using var answers = new StreamReader(wire, Encoding.ASCII);
        await wire.WriteAsync(Encoding.UTF8.GetBytes(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n" +
            $"HPUB {subject} {headers.Length} {headers.Length + body.Length}\r\n{headers}{body}\r\nPING\r\n"), guard.Token);
        while (await answers.ReadLineAsync(guard.Token) is { } line && line != "PONG")
            Assert.False(line.StartsWith("-ERR", StringComparison.Ordinal), line);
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

    private sealed class App(string prefix, string bucket, NatsConnection connection) : IAsyncDisposable
    {
        public string Prefix => prefix;
        public string Bucket => bucket;
        public NatsConnection Connection => connection;
        public ServiceProvider Provider { get; set; } = null!;

        public IRawAsyncResponsePublisher Raw => Provider.GetRequiredService<IRawAsyncResponsePublisher>();
        public IActiveSubscriberProbe Probe => Provider.GetRequiredService<IActiveSubscriberProbe>();
        public IRecoveryStateStore Store => Provider.GetRequiredService<IRecoveryStateStore>();
        public IRecoveryStateScanner Scanner => Provider.GetRequiredService<IRecoveryStateScanner>();
        public ConformanceRecoverySpy Spy => (ConformanceRecoverySpy)Provider.GetRequiredService<IConformanceRecoverySpy>();

        public Task<IAsyncResponseWaiter<ConformanceResult>> WaitAsync(string correlationId)
            => Provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter<ConformanceResult>(correlationId, timeout: TimeSpan.FromMinutes(1));

        /// <summary>Runs the checks a host runs when it starts.</summary>
        public Task StartHostAsync()
            => Provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);

        /// <summary>The registration a process that has ended left behind.</summary>
        public Task ArmAsync(string correlationId)
            => Store.SaveAsync(
                correlationId,
                new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = correlationId,
                    PayloadTypeFullName = typeof(ConformanceResult).FullName,
                    RegisteredAtUtc = DateTime.UtcNow,
                    ResumeCallback = new ReflectionCallDto
                    {
                        ServiceInterfaceFullName = typeof(IConformanceRecoverySpy).FullName!,
                        MethodName = nameof(IConformanceRecoverySpy.OnResume),
                        Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
                    }
                },
                TimeSpan.FromMinutes(5));

        public async ValueTask DisposeAsync()
        {
            await Provider.DisposeAsync();
            try
            {
                await connection.CreateKeyValueStoreContext().DeleteStoreAsync(bucket);
            }
            catch (NatsJSApiException)
            {
                // Never created.
            }

            await connection.DisposeAsync();
        }
    }

    private sealed record OwnedStream(INatsJSContext JetStream, NatsJetStreamTransportAdapter Transport, string Name, string Subject) : IAsyncDisposable
    {
        public async Task<NatsJobDelivery> NextAsync(string consumer)
        {
            await foreach (var delivery in Transport.FetchAsync(Name, consumer, 1, TimeSpan.FromSeconds(10), CancellationToken.None))
                return delivery;

            throw new InvalidOperationException($"Nothing was delivered from {Name} within 10 s.");
        }

        public async Task<long> CountAsync() => (long)(await JetStream.GetStreamAsync(Name)).Info.State.Messages;

        public async ValueTask DisposeAsync() => await JetStream.DeleteStreamAsync(Name);
    }
}
