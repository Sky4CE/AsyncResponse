using AsyncResponse.Conformance;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Net;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The NATS transport through the real client library, against an in-process JetStream server: what a header, a size,
/// a lost line, a consumer's limits or a lost connection does to a subscriber, its acknowledgements and its dead letters.
/// </summary>
public sealed class Round71NatsTransportWireTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private const string Reason = "AR-DeadLetter-Reason: ";

    // ---------------------------------------------------------------- a header that the client itself obeys

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task AMessageWithAPinId_StopsNoSubscriber(bool worker, bool undecodable)
    {
        // The client keeps the id and sends it with every later request, which the server then refuses. A responder
        // that copies the headers of a request from a pinned-client consumer sends one with every answer.
        await using var rig = new Rig(worker);
        await rig.StartAsync();

        rig.Store("pinned", "Nats-Pin-Id: x\r\n" + (undecodable ? "Bad : v\r\n" : ""));
        for (var i = 0; i < 3; i++)
            rig.Store("ordinary-" + i);

        await EventuallyAsync(() => rig.Handled.Count(body => body.StartsWith("ordinary", StringComparison.Ordinal)) == 3, () => $"handled: {string.Join(", ", rig.Handled)}");
        Assert.Equal(0, rig.Log.CountEntries(LogLevel.Warning, "NATS subscriber failed"));
        Assert.All(rig.Server.Pulls, pull => Assert.Null(pull.PinId));
    }

    // ---------------------------------------------------------------- an acknowledgement that is lost on its way

    [Theory]
    [InlineData("+ACK", false, null)]
    [InlineData("+TERM", false, null)]
    [InlineData("+ACK", false, NatsRequestReplyMode.SharedInbox)]
    [InlineData("+ACK", true, null)]
    [InlineData("+ACK", true, NatsRequestReplyMode.Direct)] // set by the application, it takes "nobody listens" for an answer
    [InlineData("+TERM", true, NatsRequestReplyMode.SharedInbox)]
    public async Task AnAcknowledgementThatReachesNobody_IsRepeated(string verb, bool noLeader, NatsRequestReplyMode? mode)
    {
        // Lost with a dying connection, or sent while the consumer has no leader. The client reports success as soon
        // as the line is written, and the finished job runs once more.
        await using var rig = new Rig(worker: true, connection: options => mode is { } set ? options with { RequestReplyMode = set } : options);
        rig.Options.AckWait = TimeSpan.FromSeconds(3);
        var tries = 0;
        if (noLeader)
            rig.Server.NobodyListens = subject => subject.StartsWith("$JS.ACK.", StringComparison.Ordinal) && Interlocked.Increment(ref tries) == 1;
        else
            rig.Server.Loses = (_, text) => text == verb && Interlocked.Increment(ref tries) == 1;
        if (verb == "+TERM")
        {
            rig.Options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            rig.OnMessage = _ => throw new InvalidOperationException("boom");
        }

        await rig.StartAsync();
        rig.Store("job");

        await EventuallyAsync(() => Volatile.Read(ref tries) > 0 && rig.Server.Messages(rig.Stream).Count == 0, () => $"{tries} tries");
        Assert.Equal(["job"], rig.Handled);
        Assert.Equal(verb == "+TERM" ? 1 : 0, rig.Server.Messages(rig.Schema.DeadLetterStream).Count);
        Assert.True(rig.Server.Acknowledgements.Count(ack => ack.Verb == verb) >= 2);
    }

    [Fact]
    public async Task AnAcknowledgement_OutlastsAnOutage_AndTheElectionBehindIt()
    {
        // The connection is lost as the job ends, for longer than the ack wait, and the server that has come back has no
        // leader for the consumer yet.
        await using var rig = new Rig(worker: true, throughProxy: true);
        rig.Options.AckWait = TimeSpan.FromSeconds(3);
        rig.Server.NobodyListens = subject => subject.StartsWith("$JS.ACK.", StringComparison.Ordinal) && rig.Server.Acknowledgements.Count(static ack => ack.Verb == "+ACK") <= 3;
        await rig.StartAsync();
        rig.Proxy!.FreezeNext("+ACK");
        rig.Store("job");
        await EventuallyAsync(() => !rig.Proxy.FreezePending, () => "the job was not acknowledged");

        rig.Proxy.Cut();
        await Task.Delay(rig.Options.AckWait + TimeSpan.FromMilliseconds(500));
        rig.Proxy.Restore();

        await EventuallyAsync(() => rig.Server.Messages(rig.Stream).Count == 0, () => $"it is still there after {rig.Server.Acknowledgements.Count} acknowledgements");
        Assert.Equal(["job"], rig.Handled);
    }

    [Fact]
    public async Task TheAcknowledgementsOfOneFetch_DoNotWaitForEachOther()
    {
        // In early ACK each job is acknowledged as it is queued. The server answers none of these, so one after the
        // other the second would come only after the first has been given up.
        await using var rig = new Rig(worker: true, connection: static options => options with { RequestTimeout = HangGuard });
        rig.Options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 20, TimeSpan.FromSeconds(1));
        rig.Server.Loses = static (_, text) => text == "+ACK";
        rig.PrepareStream();
        for (var i = 0; i < 8; i++)
            rig.Store("job-" + i);

        await rig.StartAsync();

        await EventuallyAsync(() => Acknowledged().Length >= 8, () => $"{Acknowledged().Length} acknowledged");
        Assert.Equal(Enumerable.Range(1, 8).Select(static sequence => (ulong)sequence), Acknowledged().Take(8));

        ulong[] Acknowledged() => rig.Server.Acknowledgements.Where(static ack => ack.Verb == "+ACK").Select(static ack => ack.Sequence).ToArray();
    }

    [Theory]
    [InlineData("+ACK", "no outage")]
    [InlineData("+TERM", "no outage")]
    [InlineData("+ACK", "the job ends during an outage")]
    [InlineData("+ACK", "the job ends after an outage")]
    public async Task AnAcknowledgement_SettlesNobodyElsesJob_OnAStreamThatWasCreatedAgain(string verb, string when)
    {
        // The new stream counts from one again, and the server knows a message by that number only.
        var outage = when != "no outage";
        await using var rig = new Rig(worker: true, throughProxy: outage);
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ends = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!outage)
            rig.Server.Loses = (_, text) => text == verb && lost.TrySetResult(); // the first one
        rig.Options.WorkerSubscriber.MaxDeliveryAttempts = verb == "+TERM" ? 1 : 5;
        rig.OnMessage = _ => outage ? ends.Task : verb == "+TERM" ? throw new InvalidOperationException("boom") : Task.CompletedTask;
        await rig.StartAsync();
        rig.Store("first");
        await EventuallyAsync(() => rig.Handled.Count == 1, () => "the first job has not begun");
        if (outage)
        {
            rig.Proxy!.Cut();
            await EventuallyAsync(() => rig.Connection.ConnectionState != NatsConnectionState.Open, () => "the connection is still there");
        }
        else
        {
            await lost.Task.WaitAsync(HangGuard);
        }

        // Another host has found neither stream nor consumer, creates both, and works on the first message of the new one.
        rig.Server.DeleteStream(rig.Stream);
        rig.PrepareStream();
        rig.Server.CreateConsumer(rig.Stream, rig.Options.WorkerConsumer);
        rig.Store("second");
        await using var elsewhere = new NatsConnection(new NatsOpts { Url = rig.Server.Url });
        using var other = new NatsJetStreamTransportAdapter(elsewhere.CreateJetStreamContext());
        await foreach (var delivery in other.FetchAsync(rig.Stream, rig.Options.WorkerConsumer, 1, TimeSpan.FromSeconds(10), CancellationToken.None))
            Assert.Equal("second", delivery.Payload);

        if (when == "the job ends during an outage")
            ends.SetResult();
        rig.Proxy?.Restore();
        await EventuallyAsync(() => rig.Connection.ConnectionState == NatsConnectionState.Open, () => "the connection is not back");
        ends.TrySetResult();

        await EventuallyAsync(
            () => rig.Server.Messages(rig.Stream).Count == 0 || rig.Log.CountEntries(LogLevel.Warning, $"Failed to {verb[1..]}") == 1,
            () => $"{rig.Server.Acknowledgements.Count(ack => ack.Verb == verb)} tries");
        Assert.Equal("second", Encoding.UTF8.GetString(Assert.Single(rig.Server.Messages(rig.Stream)).Body));
    }

    [Fact]
    public async Task AnAcknowledgement_IsNotRepeated_OnceItsStreamIsGone()
    {
        // There is nothing left to settle, and until it is given up nobody creates the stream again here.
        await using var rig = new Rig(worker: true);
        var ends = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.OnMessage = message => message == "first" ? ends.Task : Task.CompletedTask;
        await rig.StartAsync();
        rig.Store("first");
        await EventuallyAsync(() => rig.Handled.Count == 1, () => "the first job has not begun");

        rig.Server.DeleteStream(rig.Stream);
        ends.SetResult();

        await EventuallyAsync(() => rig.Server.Exists(rig.Stream), () => "there is no new stream");
        Assert.Single(rig.Server.Acknowledgements, static ack => ack.Verb == "+ACK");
    }

    // ---------------------------------------------------------------- a job that nobody takes

    [Fact]
    public async Task APublishThatNobodyAnswers_FailsWithAnExceptionOfItsOwn()
    {
        // The client has one instance of it for the whole process. What anybody notes on that one (that the channel is
        // away, say), everybody would read.
        await using var rig = new Rig(worker: true);
        rig.PrepareStream();
        rig.Server.NobodyListens = subject => subject == rig.Subject;
        var job = new WorkerJobEnvelope { Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] } };

        var failure = await Assert.ThrowsAsync<NatsJSPublishNoResponseException>(() => rig.Publisher().PublishAsync(job).WaitAsync(HangGuard));

        Assert.NotSame(NatsJSPublishNoResponseException.Default, failure);
    }

    // ---------------------------------------------------------------- dead-letter copies that the client or the server refuses

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AHeaderNameThatTheClientReadsButDoesNotWrite_KeepsNoMessageFromItsBurial(bool undecodable, bool earlyAck)
    {
        await using var rig = new Rig(worker: true);
        rig.OnMessage = _ => throw new InvalidOperationException("boom");
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.StartAsync();

        rig.Store("""{"a":1}""", "X-Fine: yes\r\nX-\u0001Tag: v\r\nX-Also: fine\r\n" + (undecodable ? "Bad : v\r\n" : ""));

        var copy = await rig.DeadLetterAsync();
        Assert.Equal("""{"a":1}""", Encoding.UTF8.GetString(copy.Body));
        Assert.Contains("X-Fine: yes\r\n", copy.Headers, StringComparison.Ordinal);
        Assert.Contains("X-Also: fine\r\n", copy.Headers, StringComparison.Ordinal);
        await rig.LeavesTheQueueAsync();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task ABinaryBody_IsDeadLetteredByteForByte(bool undecodable, bool earlyAck)
    {
        // As text each of these bytes becomes a replacement character of three, and the copy is larger than the server
        // allows.
        var body = Enumerable.Repeat((byte)0xFF, 600_000).ToArray();
        await using var rig = new Rig(worker: true);
        rig.OnMessage = _ => throw new InvalidOperationException("boom");
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.StartAsync();

        rig.Server.Store(rig.Subject, body, undecodable ? "Bad : v\r\n" : "X-Fine: yes\r\n");

        var copy = await rig.DeadLetterAsync();
        Assert.True(body.AsSpan().SequenceEqual(copy.Body), $"the copy has {copy.Body.Length} bytes");
        await rig.LeavesTheQueueAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AMessageTheDeadLetterStreamHasNoRoomFor_LeavesTheQueue_WithoutItsBody(bool earlyAck)
    {
        // A limit of the operator's, below what the worker stream takes. The refusal is the same at every try.
        await using var rig = new Rig(worker: true);
        rig.OnMessage = _ => throw new InvalidOperationException("boom");
        rig.BuryAtTheFirstFailure(earlyAck);
        rig.Server.CreateStream(rig.Schema.DeadLetterStream, rig.Schema.DeadLetterSubject, ("retention", "limits"), ("discard", "old"), ("max_msg_size", 5_000));
        await rig.StartAsync();

        rig.Store(new string('x', 10_000), "AR-Correlation-Id: invoice-4711\r\n");

        var copy = await rig.DeadLetterAsync();
        Assert.Empty(copy.Body);
        Assert.Contains("AR-Correlation-Id: invoice-4711\r\n", copy.Headers, StringComparison.Ordinal);
        Assert.Contains("10000 bytes", copy.Headers[copy.Headers.IndexOf(Reason, StringComparison.Ordinal)..], StringComparison.Ordinal);
        Assert.Contains("boom", copy.Headers, StringComparison.Ordinal);
        await rig.LeavesTheQueueAsync();
    }

    [Fact]
    public async Task AMessageWhoseHeadersNoLongerFit_KeepsItsBody()
    {
        // JetStream takes 64 KB of headers. The client writes a space behind each colon, so a block that was just small
        // enough is too large when it is written again.
        await using var rig = new Rig(worker: true);
        rig.OnMessage = _ => throw new InvalidOperationException("boom");
        rig.BuryAtTheFirstFailure(earlyAck: false);
        await rig.StartAsync();

        rig.Store("the body", string.Concat(Enumerable.Range(0, 7_200).Select(static i => $"h{i:D4}:v\r\n")));

        var copy = await rig.DeadLetterAsync();
        Assert.Equal("the body", Encoding.UTF8.GetString(copy.Body));
        Assert.Contains("boom", copy.Headers, StringComparison.Ordinal);
        await rig.LeavesTheQueueAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadLetterStreamThatIsDeleted_IsCreatedAgain_ByTheNextCopy(bool earlyAck)
    {
        // The start's own warning tells the operator to delete it, and the hosts run on.
        await using var rig = new Rig(worker: true);
        rig.OnMessage = _ => throw new InvalidOperationException("boom");
        rig.BuryAtTheFirstFailure(earlyAck);
        await rig.StartAsync();
        rig.Store("first");
        await rig.DeadLetterAsync();

        rig.Server.DeleteStream(rig.Schema.DeadLetterStream);
        rig.Store("second");

        Assert.Equal("second", Encoding.UTF8.GetString((await rig.DeadLetterAsync()).Body));
        await rig.LeavesTheQueueAsync();
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 0)]
    public async Task ADeadLetterStreamThatNobodyCreates_IsMissedAtTheStart(bool exists, int warnings)
    {
        await using var rig = new Rig(worker: true);
        rig.PrepareStream();
        rig.Options.CreateStreams = false;
        if (exists)
            rig.Server.CreateStream(rig.Schema.DeadLetterStream, rig.Schema.DeadLetterSubject, ("retention", "limits"), ("discard", "old"));

        await rig.StartAsync();
        rig.Store("job");
        await EventuallyAsync(() => rig.Handled.Count == 1, () => "the job did not run");

        Assert.Equal(warnings, rig.Log.CountEntries(LogLevel.Warning, $"dead-letter stream {rig.Schema.DeadLetterStream} does not exist"));
        Assert.Equal(exists, rig.Server.Exists(rig.Schema.DeadLetterStream));
    }

    // ---------------------------------------------------------------- an operator's stream and consumer

    [Fact]
    public async Task AnExistingConsumersRequestLimits_AreKept()
    {
        // Sixteen responses may be handled at once, and a poll waits half a minute; this consumer allows neither.
        await using var rig = new Rig(worker: false);
        rig.PrepareStream();
        rig.Server.CreateConsumer(rig.Stream, rig.Options.ResponseConsumer, ("max_batch", 2), ("max_expires", 2_000_000_000L));
        await rig.StartAsync();
        for (var i = 0; i < 5; i++)
            rig.Store("response-" + i);

        await EventuallyAsync(() => rig.Handled.Count == 5, () => $"{rig.Handled.Count} handled");
        await EventuallyAsync(() => rig.Server.Pulls.Count(static pull => !pull.NoWait) >= 2, () => "no poll has come to its end");
        Assert.All(rig.Server.Pulls, static pull => Assert.True(pull.Batch <= 2 && pull.Expires <= TimeSpan.FromSeconds(2), pull.ToString()));
        Assert.Equal(0, rig.Log.CountEntries(LogLevel.Warning, "NATS subscriber failed"));
    }

    [Fact]
    public async Task AConsumerWithPriorityGroups_IsRefusedByName()
    {
        // The server refuses each request that names no group, in words that do not say whose setting it is.
        await using var rig = new Rig(worker: true);
        rig.PrepareStream();
        rig.Server.CreateConsumer(rig.Stream, rig.Options.WorkerConsumer, ("priority_groups", new System.Text.Json.Nodes.JsonArray("blue")), ("priority_policy", "overflow"));

        await rig.StartAsync();

        await EventuallyAsync(() => rig.Log.Failures.Any(static failure => failure.Contains("priority groups", StringComparison.Ordinal)), () => string.Join(" | ", rig.Log.Failures));
        Assert.Empty(rig.Server.Pulls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)] // the streams are provisioned out of band
    public async Task AStreamThatDropsOldMessages_IsReportedOnce_AndTheFlowEngineIsToldWhen(bool createStreams)
    {
        // JetStream removes a message at that age, held or not. The wake-up of a flow that waits longer would be gone.
        await using var rig = new Rig(worker: true);
        rig.Options.CreateStreams = createStreams;
        rig.PrepareStream(("max_age", 3_600_000_000_000L));
        var told = new TaskCompletionSource<DateTime?>(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.OnMessage = _ =>
        {
            told.SetResult(DeliverySlot.Current?.MessageEndsUtc);
            return Task.CompletedTask;
        };
        await rig.StartAsync();

        var before = DateTime.UtcNow;
        rig.Store("wake-up");
        await EventuallyAsync(() => told.Task.IsCompleted, () => "the message was not handled");
        var ends = await told.Task;

        Assert.NotNull(ends);
        Assert.Equal(DateTimeKind.Utc, ends.Value.Kind);
        Assert.InRange(ends.Value, before.AddHours(1).AddMilliseconds(-10), DateTime.UtcNow.AddHours(1));
        Assert.Equal(1, rig.Log.CountEntries(LogLevel.Warning, "max_age"));
    }

    // ---------------------------------------------------------------- what others hear of a subscriber

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnIdleSubscriber_IsReceiving_OnceItsConsumerHasAnswered(bool worker)
    {
        await using var rig = new Rig(worker);

        await rig.StartAsync();

        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Receiving, () => $"it is {rig.Condition}");
    }

    [Fact]
    public async Task ASubscriberWhoseRequestsNobodyAnswers_IsNotReceiving()
    {
        // Such a fetch ends like one that has found nothing.
        await using var rig = new Rig(worker: true);
        rig.Server.NobodyListens = static subject => subject.Contains(".CONSUMER.MSG.NEXT.", StringComparison.Ordinal);
        var seen = new ConcurrentQueue<SubscriberCondition?>();
        rig.Log.OnEntry = _ => seen.Enqueue(rig.Condition);

        await rig.StartAsync();
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Failing, () => $"it is {rig.Condition}");
        Assert.DoesNotContain(SubscriberCondition.Receiving, seen);

        rig.Server.NobodyListens = static _ => false;
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Receiving, () => $"it is {rig.Condition}");
    }

    [Fact]
    public async Task WhileTheConnectionIsAway_TheSubscriberIsNotReceiving_AndTheLogSaysSo()
    {
        // The client looks for the server for as long as it takes, and keeps the fetch waiting: nothing fails.
        await using var rig = new Rig(worker: false, throughProxy: true);
        await rig.StartAsync();
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Receiving, () => $"it is {rig.Condition}");

        rig.Proxy!.Cut();
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Failing, () => $"it is {rig.Condition}");
        await EventuallyAsync(() => rig.Log.CountEntries(LogLevel.Warning, "The NATS connection that the NATS transport uses is lost") == 1, () => "no warning");

        rig.Proxy.Restore();
        await EventuallyAsync(() => rig.Condition is SubscriberCondition.Receiving, () => $"it is {rig.Condition}");
        await EventuallyAsync(() => rig.Log.CountEntries(LogLevel.Information, "The NATS connection that the NATS transport uses is back") == 1, () => "it does not say that it is back");
    }

    // ---------------------------------------------------------------- the first job

    [Fact]
    public async Task AJobThatWaitsInTheQueue_IsNotTaken_BeforeTheWholeApplicationHasStarted()
    {
        // A later service may still fail the start, and the job would have lost an attempt with it.
        await using var server = new NatsJetStreamDouble();
        await using var connection = new NatsConnection(new NatsOpts { Url = server.Url });
        var transport = new NatsAsyncResponseTransportOptions();
        var schema = new NatsTransportSubjectSchema(transport);
        server.CreateStream(schema.WorkerStream, schema.WorkerSubject);
        server.Store(schema.WorkerSubject, "job");
        var ingress = new Ingress { OnMessage = static _ => Task.CompletedTask };
        var last = new LastService(async states =>
        {
            // Both subscribers have been started by now: the one takes responses, the other has parked itself.
            await EventuallyAsync(
                () => states.All.Any(static state => state is { Role: "response", Condition: SubscriberCondition.Receiving })
                    && states.All.Any(static state => state is { Role: "worker", Condition: SubscriberCondition.Paused }),
                () => string.Join(", ", states.All.Select(static state => $"{state.Role} {state.Condition}")));
            Assert.DoesNotContain(server.Pulls, pull => pull.Consumer == transport.WorkerConsumer);
            Assert.Empty(ingress.Handled);
        });
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Services.AddSingleton<INatsConnection>(connection);
        builder.Services.AddAsyncResponse().WithInMemoryChannel().WithNatsTransport(static _ => { }).WithInMemoryDurableFlows();
        builder.Services.AddSingleton<IAsyncResponseIngress>(ingress);
        builder.Services.AddSingleton<IHostedService>(provider => last.With(provider.GetRequiredService<SubscriberStates>()));
        using var host = builder.Build();

        await host.StartAsync().WaitAsync(HangGuard);
        await EventuallyAsync(() => ingress.Handled.Count == 1, () => "the job did not run");
        await host.StopAsync().WaitAsync(HangGuard);
    }

    private sealed class LastService(Func<SubscriberStates, Task> start) : IHostedService
    {
        private SubscriberStates _states = null!;

        public LastService With(SubscriberStates states)
        {
            _states = states;
            return this;
        }

        public Task StartAsync(CancellationToken cancellationToken) => start(_states);

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    // ---------------------------------------------------------------- helpers

    private static async Task EventuallyAsync(Func<bool> condition, Func<string> otherwise)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}: {otherwise()}.");
            await Task.Delay(5);
        }
    }

    private sealed class Ingress : IAsyncResponseIngress
    {
        public ConcurrentQueue<string> Handled { get; } = new();

        public required Func<string, Task> OnMessage { get; init; }

        public Task HandleWorkerMessageAsync(string messageJson) => HandleAsync(messageJson);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId = null) => HandleAsync(messageJson);

        private Task HandleAsync(string message)
        {
            Handled.Enqueue(message);
            return OnMessage(message);
        }
    }

    /// <summary>What a subscriber logs, with its level.</summary>
    private sealed class Log : ILogger<NatsWorkerSubscriber>, ILogger<NatsResponseIngressSubscriber>
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message, Exception? Exception)> _entries = new();

        public Action<string>? OnEntry { get; set; }

        /// <summary>The errors that came with the lines.</summary>
        public IEnumerable<string> Failures => _entries.Select(static entry => entry.Exception?.Message).OfType<string>();

        public int CountEntries(LogLevel level, string fragment) => _entries.Count(entry => entry.Level == level && entry.Message.Contains(fragment, StringComparison.Ordinal));

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        void ILogger.Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            _entries.Enqueue((logLevel, message, exception));
            OnEntry?.Invoke(message);
        }
    }

    /// <summary>One subscriber on a connection of its own, and the server behind it.</summary>
    private sealed class Rig : IAsyncDisposable
    {
        private readonly bool _worker;
        private readonly NatsConnection _connection;
        private readonly Ingress _ingress;
        private readonly SubscriberStates _states = new();
        private BackgroundService? _subscriber;

        public Rig(bool worker, bool throughProxy = false, Func<NatsOpts, NatsOpts>? connection = null)
        {
            _worker = worker;
            _ingress = new Ingress { OnMessage = message => OnMessage(message) };
            Proxy = throughProxy ? new FaultProxy("127.0.0.1", Server.Port) : null;
            var options = new NatsOpts
            {
                Url = Proxy is null ? Server.Url : $"nats://{Proxy.Host}:{Proxy.Port}",
                RequestTimeout = TimeSpan.FromSeconds(1),
                ReconnectWaitMin = TimeSpan.FromMilliseconds(50),
                ReconnectWaitMax = TimeSpan.FromMilliseconds(100),
                ReconnectJitter = TimeSpan.Zero
            };
            _connection = new NatsConnection(connection?.Invoke(options) ?? options);
        }

        public NatsJetStreamDouble Server { get; } = new();
        public FaultProxy? Proxy { get; }
        public NatsConnection Connection => _connection;
        public Log Log { get; } = new();

        public NatsAsyncResponseTransportOptions Options { get; } = new()
        {
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(20)
        };

        public Func<string, Task> OnMessage { get; set; } = static _ => Task.CompletedTask;

        public ConcurrentQueue<string> Handled => _ingress.Handled;
        public NatsTransportSubjectSchema Schema => new(Options);
        public string Stream => _worker ? Schema.WorkerStream : Schema.ResponseStream;
        public string Subject => _worker ? Schema.WorkerSubject : Schema.ResponseSubject;

        /// <summary>What the subscriber says of itself to the health check.</summary>
        public SubscriberCondition? Condition => _states.All.SingleOrDefault()?.Condition;

        /// <summary>The operator has created the subscriber's stream, with settings of its own.</summary>
        public void PrepareStream(params (string Setting, System.Text.Json.Nodes.JsonNode Value)[] settings) => Server.CreateStream(Stream, Subject, settings);

        /// <summary>One attempt, in either ACK mode. A NAK would come back much later than the test waits.</summary>
        public void BuryAtTheFirstFailure(bool earlyAck)
        {
            Options.WorkerSubscriber.MaxDeliveryAttempts = 1;
            Options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(5);
            if (earlyAck)
                Options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4, TimeSpan.FromSeconds(2));
        }

        public async Task StartAsync()
        {
            var options = Microsoft.Extensions.Options.Options.Create(Options);
            _subscriber = _worker
                ? new NatsWorkerSubscriber(options, _connection, _ingress, Log, states: _states)
                : new NatsResponseIngressSubscriber(options, _connection, _ingress, Log, _states);
            await _subscriber.StartAsync(CancellationToken.None);
            await EventuallyAsync(
                () => Server.Exists(Stream, _worker ? Options.WorkerConsumer : Options.ResponseConsumer),
                () => "there is no consumer; " + string.Join(" | ", Log.Failures.Distinct()));
        }

        /// <summary>What the application publishes its jobs with, on the same connection.</summary>
        public NatsWorkerTransport Publisher() => new(Microsoft.Extensions.Options.Options.Create(Options), _connection);

        public void Store(string body, string headerLines = "") => Server.Store(Subject, body, headerLines);

        /// <summary>The one dead letter, once it is there.</summary>
        public async Task<(string Subject, string Headers, byte[] Body)> DeadLetterAsync()
        {
            await EventuallyAsync(() => Server.Messages(Schema.DeadLetterStream).Count > 0, () => "there is no dead letter; " + string.Join(" | ", Log.Failures.Distinct()));
            return Assert.Single(Server.Messages(Schema.DeadLetterStream));
        }

        /// <summary>The message is gone from the stream, and was not given back in between.</summary>
        public async Task LeavesTheQueueAsync()
        {
            await EventuallyAsync(() => Server.Messages(Stream).Count == 0, () => "it is still there");
            Assert.DoesNotContain(Server.Acknowledgements, static ack => ack.Verb == "-NAK");
        }

        public async ValueTask DisposeAsync()
        {
            Server.Loses = static (_, _) => false;
            Server.NobodyListens = static _ => false;
            Proxy?.Restore();
            if (_subscriber is not null)
            {
                using var guard = new CancellationTokenSource(HangGuard);
                await _subscriber.StopAsync(guard.Token);
                _subscriber.Dispose();
            }

            await _connection.DisposeAsync();
            if (Proxy is not null)
                await Proxy.DisposeAsync();
            await Server.DisposeAsync();
        }
    }
}
