using AsyncResponse.Conformance;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Net;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The NATS transport against a real server: a header that the client itself obeys, an acknowledgement that is lost on
/// its way, dead letters that are hard to write, an operator's consumer and stream, and a connection that goes away.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71NatsTransportIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMessageWithAPinId_StopsNoSubscriber(bool worker)
    {
        await using var rig = await Rig.CreateAsync(fixture, worker);
        await rig.StartAsync();

        await rig.PublishAsync("pinned", new NatsHeaders { ["Nats-Pin-Id"] = "x" });
        for (var i = 0; i < 5; i++)
            await rig.PublishAsync("ordinary-" + i);

        await EventuallyAsync(() => rig.Handled.Count == 6, () => $"handled: {string.Join(", ", rig.Handled)}");
        Assert.DoesNotContain(rig.Log.Lines, static line => line.Contains("NATS subscriber failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("+ACK")]
    [InlineData("+TERM")]
    public async Task AnAcknowledgementLostWithItsConnection_IsRepeated(string verb)
    {
        // The line is written, and the connection dies before it arrives. Within the ack wait the server would give the
        // message to somebody else: the finished job runs again, and the buried one gets a second dead letter.
        await using var rig = await Rig.CreateAsync(fixture, worker: true, throughProxy: true);
        rig.Options.AckWait = TimeSpan.FromSeconds(10);
        if (verb == "+TERM")
        {
            rig.Options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            rig.OnMessage = static _ => throw new InvalidOperationException("boom");
        }

        await rig.StartAsync();
        rig.Proxy!.FreezeNext(verb);
        await rig.PublishAsync("job");
        await EventuallyAsync(() => !rig.Proxy.FreezePending, () => "nothing was acknowledged");
        await Task.Delay(TimeSpan.FromSeconds(1));
        rig.Proxy.Cut();
        rig.Proxy.Restore();

        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
        Assert.Equal(["job"], rig.Handled);
        if (verb == "+TERM")
            Assert.Equal(1, await rig.CountAsync(rig.Schema.DeadLetterStream));
    }

    [Fact]
    public async Task AnAcknowledgement_SettlesNobodyElsesJob_OnAStreamThatWasCreatedAgain()
    {
        // As after a server has lost its storage: the new stream counts from one again, and another host has its first message.
        await using var rig = await Rig.CreateAsync(fixture, worker: true, throughProxy: true);
        var ends = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.OnMessage = _ => ends.Task;
        await rig.StartAsync();
        await rig.PublishAsync("first");
        await EventuallyAsync(() => rig.Handled.Count == 1, () => "the first job has not begun");
        rig.Proxy!.Cut();

        var jetStream = rig.Direct.CreateJetStreamContext();
        await jetStream.DeleteStreamAsync(rig.Stream);
        using var elsewhere = new NatsJetStreamTransportAdapter(jetStream);
        await elsewhere.EnsureStreamAsync(rig.Stream, rig.Subject, null, CancellationToken.None);
        await elsewhere.EnsureConsumerAsync(rig.Stream, rig.Subject, rig.Options.WorkerConsumer, TimeSpan.FromSeconds(30), 5, CancellationToken.None);
        await rig.PublishAsync("second");
        await foreach (var delivery in elsewhere.FetchAsync(rig.Stream, rig.Options.WorkerConsumer, 1, TimeSpan.FromSeconds(10), CancellationToken.None))
            Assert.Equal("second", delivery.Payload);

        rig.Proxy.Restore();
        ends.SetResult();
        await EventuallyAsync(() => rig.Log.Lines.Any(static line => line.Contains("Failed to ACK", StringComparison.Ordinal)), () => string.Join(" | ", rig.Log.Lines.TakeLast(3)));
        Assert.Equal(1, await rig.CountAsync(rig.Stream));
    }

    [Fact]
    public async Task ASecondAcknowledgement_IsAnsweredLikeTheFirst()
    {
        // What a repeated one relies on when the first had got through and only its answer was lost.
        await using var rig = await Rig.CreateAsync(fixture, worker: true);
        var jetStream = rig.Direct.CreateJetStreamContext();
        using var adapter = new NatsJetStreamTransportAdapter(jetStream);
        await adapter.EnsureStreamAsync(rig.Stream, rig.Subject, null, CancellationToken.None);
        await adapter.EnsureConsumerAsync(rig.Stream, rig.Subject, "workers", TimeSpan.FromSeconds(30), 5, CancellationToken.None);
        await rig.PublishAsync("job");
        NatsJobDelivery? delivery = null;
        await foreach (var received in adapter.FetchAsync(rig.Stream, "workers", 1, TimeSpan.FromSeconds(10), CancellationToken.None))
            delivery = received;

        await delivery!.AckAsync();
        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
        await delivery.AckAsync();
        await delivery.TermAsync();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AMessageThatIsHardToWriteAgain_IsDeadLetteredByteForByte(bool undecodable, bool earlyAck)
    {
        // A header name that the client reads but does not write, and a body that grows to three times its size as text.
        var body = Enumerable.Repeat((byte)0xFF, 600_000).ToArray();
        await using var rig = await Rig.CreateAsync(fixture, worker: true);
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.StartAsync();

        await rig.PublishRawAsync("X-Fine: yes\r\nX-\u0001Tag: v\r\n" + (undecodable ? "Bad : v\r\n" : ""), body);

        await EventuallyAsync(async () => await rig.CountAsync(rig.Schema.DeadLetterStream) == 1, () => string.Join(" | ", rig.Log.Lines.TakeLast(3)));
        var copy = await rig.FirstDeadLetterAsync();
        Assert.True(copy.Data.Span.SequenceEqual(body), $"the copy has {copy.Data.Length} bytes");
        Assert.Contains("X-Fine: yes", Encoding.UTF8.GetString(Convert.FromBase64String(copy.Hdrs!)), StringComparison.Ordinal);
        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AMessageLargerThanTheDeadLetterStreamTakes_LeavesTheQueue_WithoutItsBody(bool earlyAck)
    {
        await using var rig = await Rig.CreateAsync(fixture, worker: true);
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.Direct.CreateJetStreamContext().CreateStreamAsync(new StreamConfig(rig.Schema.DeadLetterStream, [rig.Schema.DeadLetterSubject]) { MaxMsgs = 100_000, MaxMsgSize = 5_000 });
        await rig.StartAsync();

        await rig.PublishAsync(new string('x', 10_000), new NatsHeaders { ["AR-Correlation-Id"] = "invoice-4711" });

        await EventuallyAsync(async () => await rig.CountAsync(rig.Schema.DeadLetterStream) == 1, () => string.Join(" | ", rig.Log.Lines.TakeLast(3)));
        var copy = await rig.FirstDeadLetterAsync();
        Assert.True(copy.Data.IsEmpty);
        Assert.Contains("invoice-4711", Encoding.UTF8.GetString(Convert.FromBase64String(copy.Hdrs!)), StringComparison.Ordinal);
        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadLetterStreamThatIsDeleted_IsCreatedAgain_ByTheNextCopy(bool earlyAck)
    {
        await using var rig = await Rig.CreateAsync(fixture, worker: true);
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.StartAsync();
        await rig.PublishAsync("first");
        await EventuallyAsync(async () => await rig.CountAsync(rig.Schema.DeadLetterStream) == 1, () => "the first job was not buried");

        await rig.Direct.CreateJetStreamContext().DeleteStreamAsync(rig.Schema.DeadLetterStream);
        await rig.PublishAsync("second");

        await EventuallyAsync(async () => await rig.CountAsync(rig.Schema.DeadLetterStream) == 1, () => string.Join(" | ", rig.Log.Lines.TakeLast(3)));
        Assert.Equal("second", Encoding.UTF8.GetString((await rig.FirstDeadLetterAsync()).Data.Span));
        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
    }

    [Fact]
    public async Task AJobPublishedInAnOutage_IsSent_AlsoWhenTheClientGivesUpItsWaits()
    {
        await using var rig = await Rig.CreateAsync(fixture, worker: true, throughProxy: true, static options => options with
        {
            PublishTimeoutOnDisconnected = true,
            CommandTimeout = TimeSpan.FromSeconds(1),
            ReconnectWaitMin = TimeSpan.FromMilliseconds(100),
            ReconnectWaitMax = TimeSpan.FromMilliseconds(200)
        });
        rig.Options.PublishMaxAttempts = 20;
        var transport = new NatsWorkerTransport(Microsoft.Extensions.Options.Options.Create(rig.Options), rig.Connection);
        await transport.PublishAsync(Job());
        rig.Proxy!.Cut();
        while (rig.Connection.ConnectionState == NatsConnectionState.Open)
            await Task.Delay(10);

        var publishing = transport.PublishAsync(Job());
        await Task.Delay(TimeSpan.FromSeconds(1.5)); // the client has given up the first try
        rig.Proxy.Restore();
        await publishing.WaitAsync(Generous);

        Assert.Equal(2, await rig.CountAsync(rig.Stream));
    }

    [Fact]
    public async Task AnExistingConsumersRequestLimits_AreKept()
    {
        await using var rig = await Rig.CreateAsync(fixture, worker: false);
        var jetStream = rig.Direct.CreateJetStreamContext();
        await jetStream.CreateStreamAsync(new StreamConfig(rig.Stream, [rig.Subject]) { Retention = StreamConfigRetention.Workqueue, Discard = StreamConfigDiscard.New, MaxMsgs = 100_000 });
        await jetStream.CreateConsumerAsync(rig.Stream, new ConsumerConfig(rig.Options.ResponseConsumer)
        {
            AckPolicy = ConsumerConfigAckPolicy.Explicit, MaxDeliver = -1, MaxAckPending = -1, MaxBatch = 1, MaxExpires = TimeSpan.FromSeconds(2)
        });
        await rig.StartAsync();

        for (var i = 0; i < 5; i++)
            await rig.PublishAsync("response-" + i);
        await EventuallyAsync(() => rig.Handled.Count == 5, () => $"{rig.Handled.Count} handled; {string.Join(" | ", rig.Log.Lines.TakeLast(3))}");
        await Task.Delay(TimeSpan.FromSeconds(5)); // two polls of two seconds come to their end
        await rig.PublishAsync("last");
        await EventuallyAsync(() => rig.Handled.Count == 6, () => $"{rig.Handled.Count} handled");

        Assert.DoesNotContain(rig.Log.Lines, static line => line.Contains("NATS subscriber failed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TheEndOfAMessage_IsWhenTheStreamReallyRemovesIt()
    {
        // JetStream does that whatever the heartbeat says.
        await using var rig = await Rig.CreateAsync(fixture, worker: true);
        await rig.Direct.CreateJetStreamContext().CreateStreamAsync(new StreamConfig(rig.Stream, [rig.Subject])
        {
            Retention = StreamConfigRetention.Workqueue, Discard = StreamConfigDiscard.New, MaxMsgs = 100_000, MaxAge = TimeSpan.FromSeconds(6), DuplicateWindow = TimeSpan.FromSeconds(6)
        });
        rig.Options.AckWait = TimeSpan.FromSeconds(3);
        var ends = new TaskCompletionSource<DateTime?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.OnMessage = _ =>
        {
            ends.TrySetResult(DeliverySlot.Current?.MessageEndsUtc);
            return release.Task;
        };
        await rig.StartAsync();

        await rig.PublishAsync("wake-up");
        var expected = await ends.Task.WaitAsync(Generous);
        var stored = (await rig.FirstMessageAsync(rig.Stream)).Time;
        await EventuallyAsync(async () => await rig.CountAsync(rig.Stream) == 0, () => "the message is still there");
        release.TrySetResult();

        // By the server's clock, which need not be this machine's.
        Assert.NotNull(expected);
        Assert.InRange(expected.Value - stored.UtcDateTime, TimeSpan.FromMilliseconds(5_999), TimeSpan.FromMilliseconds(6_001));
        Assert.Single(rig.Log.Lines, static line => line.Contains("max_age", StringComparison.Ordinal));
    }

    [Fact]
    public async Task WhileTheConnectionIsAway_TheSubscriberIsNotReceiving_AndTheLogSaysSo()
    {
        await using var rig = await Rig.CreateAsync(fixture, worker: false, throughProxy: true);
        await rig.StartAsync();
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Receiving, () => $"it is {rig.Condition}");

        rig.Proxy!.Cut();
        await EventuallyAsync(
            () => rig.Condition is SubscriberCondition.Failing && rig.Log.Lines.Any(static line => line.Contains("that the NATS transport uses is lost", StringComparison.Ordinal)),
            () => $"it is {rig.Condition}");

        rig.Proxy.Restore();
        await EventuallyAsync(
            () => rig.Condition is SubscriberCondition.Receiving && rig.Log.Lines.Any(static line => line.Contains("that the NATS transport uses is back", StringComparison.Ordinal)),
            () => $"it is {rig.Condition}");
        await rig.PublishAsync("response");
        await EventuallyAsync(() => rig.Handled.Count == 1, () => "the response was not handled");
    }

    // ---------------------------------------------------------------- helpers

    private static WorkerJobEnvelope Job() => new() { Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] } };

    private static Task EventuallyAsync(Func<bool> condition, Func<string> otherwise) => EventuallyAsync(() => Task.FromResult(condition()), otherwise);

    private static async Task EventuallyAsync(Func<Task<bool>> condition, Func<string> otherwise)
    {
        var clock = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(clock.Elapsed < Generous, $"It had not happened after {Generous}: {otherwise()}.");
            await Task.Delay(25);
        }
    }

    private sealed class LogLines : ILogger<NatsWorkerSubscriber>, ILogger<NatsResponseIngressSubscriber>
    {
        public ConcurrentQueue<string> Lines { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        void ILogger.Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                Lines.Enqueue($"{logLevel}: {formatter(state, exception)} {exception?.Message}");
        }
    }

    /// <summary>One subscriber with streams of its own, on a connection that can fail, and a second connection that does not.</summary>
    private sealed class Rig : IAsyncDisposable, IAsyncResponseIngress
    {
        private readonly SubscriberStates _states = new();
        private readonly bool _worker;
        private readonly Uri _server;
        private BackgroundService? _subscriber;

        private Rig(bool worker, Uri server, FaultProxy? proxy, NatsConnection connection, NatsConnection direct)
            => (_worker, _server, Proxy, Connection, Direct) = (worker, server, proxy, connection, direct);

        public static async Task<Rig> CreateAsync(DataBatchFixture fixture, bool worker, bool throughProxy = false, Func<NatsOpts, NatsOpts>? configure = null)
        {
            var server = new Uri(fixture.NatsConnectionString);
            var proxy = throughProxy ? new FaultProxy(server.Host, server.Port) : null;
            var options = new NatsOpts { Url = proxy is null ? fixture.NatsConnectionString : $"nats://{proxy.Host}:{proxy.Port}" };
            var connection = new NatsConnection(configure?.Invoke(options) ?? options);
            var direct = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
            await connection.ConnectAsync();
            await direct.ConnectAsync();
            return new Rig(worker, server, proxy, connection, direct);
        }

        public FaultProxy? Proxy { get; }
        public NatsConnection Connection { get; }
        public NatsConnection Direct { get; }
        public LogLines Log { get; } = new();
        public NatsAsyncResponseTransportOptions Options { get; } = new() { SubjectPrefix = "r71" + Guid.NewGuid().ToString("N") };
        public ConcurrentQueue<string> Handled { get; } = new();
        public Func<string, Task> OnMessage { get; set; } = static _ => Task.CompletedTask;

        public NatsTransportSubjectSchema Schema => new(Options);
        public string Stream => _worker ? Schema.WorkerStream : Schema.ResponseStream;
        public string Subject => _worker ? Schema.WorkerSubject : Schema.ResponseSubject;
        public SubscriberCondition? Condition => _states.All.SingleOrDefault()?.Condition;

        /// <summary>A handler that always fails, one attempt, and a redelivery that comes only after the test.</summary>
        public void BuryAtTheFirstFailure(bool earlyAck)
        {
            OnMessage = static _ => throw new InvalidOperationException("boom");
            Options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            Options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(5);
            if (earlyAck)
                Options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4, TimeSpan.FromSeconds(4));
        }

        public async Task StartAsync()
        {
            var options = Microsoft.Extensions.Options.Options.Create(Options);
            _subscriber = _worker
                ? new NatsWorkerSubscriber(options, Connection, this, Log, states: _states)
                : new NatsResponseIngressSubscriber(options, Connection, this, Log, _states);
            await _subscriber.StartAsync(CancellationToken.None);
            var consumer = _worker ? Options.WorkerConsumer : Options.ResponseConsumer;
            await EventuallyAsync(async () => await FoundAsync(() => Direct.CreateJetStreamContext().GetConsumerAsync(Stream, consumer)), () => "there is no consumer");
        }

        public async Task PublishAsync(string body, NatsHeaders? headers = null)
            => (await Direct.CreateJetStreamContext().PublishAsync(Subject, body, headers: headers)).EnsureSuccess();

        /// <summary>Publishes what no client library would send: these header lines go out as they are.</summary>
        public async Task PublishRawAsync(string headerLines, byte[] body)
        {
            using var guard = new CancellationTokenSource(Generous);
            using var client = new TcpClient();
            await client.ConnectAsync(_server.Host, _server.Port, guard.Token);
            var wire = client.GetStream();
            using var answers = new StreamReader(wire, Encoding.ASCII);
            var headers = Encoding.UTF8.GetBytes("NATS/1.0\r\n" + headerLines + "\r\n");
            await wire.WriteAsync(Encoding.UTF8.GetBytes(
                "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n" +
                $"HPUB {Subject} {headers.Length} {headers.Length + body.Length}\r\n"), guard.Token);
            await wire.WriteAsync(headers, guard.Token);
            await wire.WriteAsync(body, guard.Token);
            await wire.WriteAsync("\r\nPING\r\n"u8.ToArray(), guard.Token);
            while (await answers.ReadLineAsync(guard.Token) is { } line && line != "PONG")
                Assert.False(line.StartsWith("-ERR", StringComparison.Ordinal), line);
        }

        /// <summary>How many messages a stream holds; -1 when there is no such stream.</summary>
        public async Task<long> CountAsync(string stream)
        {
            try
            {
                return (long)(await Direct.CreateJetStreamContext().GetStreamAsync(stream)).Info.State.Messages;
            }
            catch (NatsJSApiException)
            {
                return -1;
            }
        }

        public Task<StoredMessage> FirstDeadLetterAsync() => FirstMessageAsync(Schema.DeadLetterStream);

        public async Task<StoredMessage> FirstMessageAsync(string name)
        {
            var stream = await Direct.CreateJetStreamContext().GetStreamAsync(name);
            return (await stream.GetAsync(new StreamMsgGetRequest { Seq = stream.Info.State.FirstSeq })).Message;
        }

        private static async Task<bool> FoundAsync<T>(Func<ValueTask<T>> lookUp)
        {
            try
            {
                await lookUp();
                return true;
            }
            catch (NatsJSApiException)
            {
                return false;
            }
        }

        public Task HandleWorkerMessageAsync(string messageJson) => HandleAsync(messageJson);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId = null) => HandleAsync(messageJson);

        private Task HandleAsync(string message)
        {
            Handled.Enqueue(message);
            return OnMessage(message);
        }

        public async ValueTask DisposeAsync()
        {
            Proxy?.Restore();
            if (_subscriber is not null)
            {
                using var guard = new CancellationTokenSource(Generous);
                await _subscriber.StopAsync(guard.Token);
                _subscriber.Dispose();
            }

            var jetStream = Direct.CreateJetStreamContext();
            foreach (var stream in new[] { Schema.WorkerStream, Schema.ResponseStream, Schema.DeadLetterStream })
            {
                if (await FoundAsync(() => jetStream.GetStreamAsync(stream)))
                    await jetStream.DeleteStreamAsync(stream);
            }

            await Connection.DisposeAsync();
            await Direct.DisposeAsync();
            if (Proxy is not null)
                await Proxy.DisposeAsync();
        }
    }
}
