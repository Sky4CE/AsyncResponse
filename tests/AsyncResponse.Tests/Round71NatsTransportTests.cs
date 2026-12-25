using AsyncResponse.Testing;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Net;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS transport: what a stop has time for, calls that the client gives up by itself, dead-letter copies that are
/// refused, settings that would leave a subscriber without work, and what the log and the metrics say of a message.
/// </summary>
public sealed class Round71NatsTransportTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly Task Never = new TaskCompletionSource().Task;
    private const string Reason = "AR-DeadLetter-Reason";

    private readonly VirtualTimeProvider _clock = new();
    private readonly JetStream _jetStream = new();
    private readonly RecordingThrowingLogger<NatsWorkerSubscriber> _log = new();

    // ---------------------------------------------------------------- the time of a stop

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStopGivesASettlementItsTime_HoweverLongThatHasWaitedBefore(bool earlyAck)
    {
        // It has been waiting for the server for 20 seconds when the stop begins, and the answer comes after that.
        var tries = 0;
        var waits = NewSignal();
        var answer = NewSignal();
        using var stopping = new CancellationTokenSource();
        var dispatcher = Dispatcher((_, _) => Task.CompletedTask, options =>
        {
            options.AckWait = TimeSpan.FromHours(1);
            if (earlyAck)
                options.WorkerSubscriber.UseAckAfterEnqueue(1, 4, TimeSpan.FromSeconds(20));
        });
        var handling = dispatcher.HandleAsync(Delivery("job", ack: () =>
        {
            if (++tries == 1)
                return ValueTask.FromException(new NatsException("the connection takes nothing"));

            waits.TrySetResult();
            return new ValueTask(answer.Task);
        }), stopping.Token);
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(_clock, TimeSpan.FromSeconds(1));
        _clock.AdvanceTo(_clock.NextTimerDueAt!.Value);
        await waits.Task.WaitAsync(HangGuard);
        _clock.Advance(TimeSpan.FromSeconds(20));

        await stopping.CancelAsync();
        await EventuallyAsync(() => _clock.NextTimerDueAt == _clock.GetUtcNow() + TimeSpan.FromSeconds(5), () => $"the next timer is due at {_clock.NextTimerDueAt}");
        answer.SetResult();
        await handling.WaitAsync(HangGuard);

        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "Failed to ACK"));
        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AnAcknowledgementUnderWay_AsTheHostBeginsToStop_TakesNoTimeFromTheHandlers()
    {
        // The host stops this subscriber last, here six seconds later. Only then does its drain budget begin.
        using var host = new StoppingHost();
        var states = new SubscriberStates();
        var (acknowledging, answer, runs, release) = (NewSignal(), NewSignal(), NewSignal(), NewSignal());
        var fake = new FakeNatsJetStreamTransport();
        fake.EnqueueDelivery(Delivery("job", ack: () =>
        {
            acknowledging.TrySetResult();
            return new ValueTask(answer.Task);
        }));
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns(() =>
        {
            runs.TrySetResult();
            return release.Task;
        });
        var options = new NatsAsyncResponseTransportOptions { AckWait = TimeSpan.FromHours(1) };
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4, TimeSpan.FromSeconds(20));
        var worker = new NatsWorkerSubscriber(Options.Create(options), fake, ingress.Object, _log, _clock, host, states);
        await worker.StartAsync(CancellationToken.None);
        await acknowledging.Task.WaitAsync(HangGuard);
        await runs.Task.WaitAsync(HangGuard);

        host.StopApplication();
        answer.SetResult();
        await EventuallyAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], () => "the subscriber has not parked");
        _clock.Advance(TimeSpan.FromSeconds(6));
        var stop = worker.StopAsync(CancellationToken.None);

        await AdvanceToTimerAsync(TimeSpan.FromSeconds(15)); // three quarters of 20 s
        release.SetResult();
        await LetTimePassAsync(stop);
        worker.Dispose();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatTheFlowEngineHandsBack_IsHandedBack_HoweverFarTheStopHasCome(bool earlyAck)
    {
        // The subscriber's own stop has cancelled what its handlers wait for as well, which looks the same.
        using var stopping = new CancellationTokenSource();
        var (runs, handedBack, reported) = (NewSignal(), NewSignal(), new ConcurrentQueue<string?>());
        var naks = new List<TimeSpan>();
        var dispatcher = Dispatcher(async (_, _) =>
        {
            runs.TrySetResult();
            await handedBack.Task;
            throw new DurableFlowInterruptedException("the host is stopping");
        }, options =>
        {
            if (earlyAck)
                EarlyAck(options, reported);
        });

        var handling = dispatcher.HandleAsync(Delivery("wake-up", nak: delay =>
        {
            naks.Add(delay);
            return ValueTask.CompletedTask;
        }), stopping.Token);
        await runs.Task.WaitAsync(HangGuard);
        await stopping.CancelAsync();
        var stop = dispatcher.DisposeAsync().AsTask();
        if (earlyAck)
            await AdvanceToTimerAsync(TimeSpan.FromSeconds(15)); // the drain has lapsed
        handedBack.SetResult();
        await handling.WaitAsync(HangGuard);
        if (earlyAck)
            await EventuallyAsync(() => !reported.IsEmpty, () => "it was not reported"); // which comes after the copy
        await LetTimePassAsync(stop);

        if (earlyAck)
            Assert.StartsWith(NatsMessageDispatcher.HandedBackAfterCommitReason, Assert.Single(_jetStream.Stored).Headers[Reason], StringComparison.Ordinal);
        else
            Assert.Equal(TimeSpan.Zero, Assert.Single(naks));
    }

    [Fact]
    public async Task TheCopiesOfAStop_AreWrittenSideBySide()
    {
        // Each copy takes the server 100 ms, and the stop has five seconds for all of them.
        _jetStream.OnPublish = (_, token) => Task.Delay(TimeSpan.FromMilliseconds(100), _clock, token);
        var busy = await BusyAsync(queued: 200);
        var stop = busy.Dispatcher.DisposeAsync().AsTask();
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(15));

        // The clock goes on for the server only, until every copy is written: the limits of the stop are not to end
        // because this machine is slow to start the next ones.
        await LetTimePassAsync(stop, due => due - _clock.GetUtcNow() <= TimeSpan.FromMilliseconds(100) || busy.Reported.Count == 200);

        Assert.Equal(Enumerable.Range(0, 200).Select(static i => $"queued-{i:D3}"), _jetStream.Stored.Select(static copy => copy.Text).Order());
        busy.Release.TrySetResult();
    }

    [Fact]
    public async Task AStop_ReportsTheJobsToo_ForWhoseCopiesNoTimeIsLeft()
    {
        // The first copy is written, and then the server is gone.
        _jetStream.OnPublish = (attempt, token) => attempt == 1 ? Task.CompletedTask : Never.WaitAsync(token);
        var busy = await BusyAsync(queued: 100);
        var stop = busy.Dispatcher.DisposeAsync().AsTask();
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(15));
        await EventuallyAsync(() => _jetStream.Attempts.Count >= 2, () => "the second copy is not under way");
        await LetTimePassAsync(stop);

        await EventuallyAsync(() => busy.Reported.Count == 100, () => $"{busy.Reported.Count} reported");
        Assert.Equal(Enumerable.Range(0, 100).Select(static i => $"queued-{i:D3}"), busy.Reported);
        Assert.Single(_jetStream.Stored);
        Assert.Equal(1, _log.CountEntries(LogLevel.Error, "99 with no dead-letter copy"));
        busy.Release.TrySetResult();
    }

    [Fact]
    public async Task AFailedJobsCopy_KeepsNoHealthyJobFromRunning_WhileTheHostStops()
    {
        // The server is gone, so the copy cannot be written. The jobs behind it need no server.
        var asked = NewSignal();
        _jetStream.OnPublish = (_, token) =>
        {
            asked.TrySetResult();
            return Never.WaitAsync(token);
        };
        var handled = new ConcurrentQueue<string>();
        var reported = new ConcurrentQueue<string?>();
        var dispatcher = Dispatcher((delivery, _) =>
        {
            handled.Enqueue(delivery.Payload);
            return delivery.Payload == "broken" ? throw new InvalidOperationException("boom") : Task.CompletedTask;
        }, options => EarlyAck(options, reported));
        foreach (var job in new[] { "broken", "healthy-1", "healthy-2" })
            await dispatcher.HandleAsync(Delivery(job), CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);

        var stop = dispatcher.DisposeAsync().AsTask();
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(5));
        await stop.WaitAsync(HangGuard);

        Assert.Equal(["broken", "healthy-1", "healthy-2"], handled);
        Assert.Equal(["broken"], reported);
    }

    // ---------------------------------------------------------------- calls that the client gives up by itself

    [Fact]
    public async Task APublishThatTheClientGivesUp_IsTriedAgain()
    {
        // With NatsOpts.PublishTimeoutOnDisconnected it cancels its own wait for the connection after a while.
        _jetStream.OnPublish = static (attempt, _) => attempt < 3 ? Task.FromException(new TaskCanceledException()) : Task.CompletedTask;
        var transport = new NatsWorkerTransport(Options.Create(new NatsAsyncResponseTransportOptions()), _jetStream, _clock);

        await LetTimePassAsync(transport.PublishAsync(Job()));

        Assert.Single(_jetStream.Stored);
        Assert.Single(_jetStream.Attempts.Select(static attempt => attempt.Headers["Nats-Msg-Id"]).Distinct());
    }

    [Fact]
    public async Task APublishThatTheClientAlwaysGivesUp_EndsAsATimeout_NotAsACancellationNobodyAskedFor()
    {
        _jetStream.OnPublish = static (_, _) => Task.FromException(new TaskCanceledException());
        var transport = new NatsWorkerTransport(Options.Create(new NatsAsyncResponseTransportOptions()), _jetStream, _clock);

        await Assert.ThrowsAsync<TimeoutException>(() => LetTimePassAsync(transport.PublishAsync(Job())));

        Assert.Equal(3, _jetStream.Attempts.Count);
    }

    [Fact]
    public async Task APublishThatItsCallerCancels_StaysCancelled()
    {
        using var caller = new CancellationTokenSource();
        _jetStream.OnPublish = (_, token) =>
        {
            caller.Cancel();
            return Never.WaitAsync(token);
        };
        var transport = new NatsWorkerTransport(Options.Create(new NatsAsyncResponseTransportOptions()), _jetStream, _clock);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => transport.PublishAsync(Job(), caller.Token).WaitAsync(HangGuard));

        Assert.Single(_jetStream.Attempts);
    }

    [Fact]
    public async Task ACopyThatTheClientGivesUp_IsWrittenAfterAll()
    {
        // The only record of a job that was acknowledged before it failed.
        _jetStream.OnPublish = static (attempt, _) => attempt == 1 ? Task.FromException(new TaskCanceledException()) : Task.CompletedTask;
        var reported = new ConcurrentQueue<string?>();
        await using var dispatcher = Dispatcher(static (_, _) => throw new InvalidOperationException("boom"), options => EarlyAck(options, reported));

        await dispatcher.HandleAsync(Delivery("job"), CancellationToken.None);
        await LetTimePassAsync(UntilAsync(() => !reported.IsEmpty));

        Assert.Equal("job", Assert.Single(_jetStream.Stored).Text);
    }

    // ---------------------------------------------------------------- acknowledgements side by side

    [Fact]
    public async Task AnEarlyAckedMessage_StaysHeld_UntilItsAckIsConfirmed()
    {
        // The ACK gets through only after five renewals, so it needs them to go on once the job has been queued.
        var fake = new FakeNatsJetStreamTransport { LiveAckWait = TimeSpan.FromSeconds(3) }; // renewed every second
        var (renewals, acknowledged) = (0, false);
        fake.EnqueueDelivery(Delivery("job", ack: () =>
        {
            if (Volatile.Read(ref renewals) < 5)
                return ValueTask.FromException(new NatsNoRespondersException());

            Volatile.Write(ref acknowledged, true);
            return ValueTask.CompletedTask;
        }) with
        {
            ProgressAsync = _ =>
            {
                Interlocked.Increment(ref renewals);
                return ValueTask.CompletedTask;
            }
        });
        var options = new NatsAsyncResponseTransportOptions { AckWait = TimeSpan.FromHours(1) };
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4);
        var worker = new NatsWorkerSubscriber(Options.Create(options), fake, Mock.Of<IAsyncResponseIngress>(), _log, _clock);
        await worker.StartAsync(CancellationToken.None);

        await LetTimePassAsync(UntilAsync(() => Volatile.Read(ref acknowledged)));

        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "Failed to ACK"));
        await LetTimePassAsync(worker.StopAsync(CancellationToken.None));
        worker.Dispose();
    }

    // ---------------------------------------------------------------- an outage

    [Fact]
    public async Task AnAcknowledgement_GetsItsTimeAnew_AfterAnOutage()
    {
        // The call waits an hour for the connection, and the server that has come back has no leader for the consumer yet.
        // Given up now, the finished job would run again.
        var back = NewSignal();
        var tries = 0;
        await using var dispatcher = Dispatcher(static (_, _) => Task.CompletedTask);
        var handling = dispatcher.HandleAsync(Delivery("job", ack: async () =>
        {
            if (++tries == 1)
                await back.Task;
            if (tries < 5)
                throw new NatsNoRespondersException();
        }), CancellationToken.None);

        dispatcher.NoteOutage();
        _clock.Advance(TimeSpan.FromHours(1));
        back.SetResult();
        await LetTimePassAsync(handling);

        Assert.Equal(5, tries);
        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "Failed to ACK"));
    }

    [Theory]
    [InlineData(30, 30)]
    [InlineData(3600, 60)] // the ack wait of somebody whose jobs take long
    public async Task AnAcknowledgementThatNobodyTakes_IsGivenUp_InTime(int ackWait, int limit)
    {
        // The consumer has been deleted, say, and is not set up again before its messages are let go. An outage before
        // that changes nothing.
        await using var dispatcher = Dispatcher(static (_, _) => Task.CompletedTask, options => options.AckWait = TimeSpan.FromSeconds(ackWait));
        dispatcher.NoteOutage();
        var began = _clock.GetUtcNow();

        await LetTimePassAsync(dispatcher.HandleAsync(Delivery("job", ack: static () => ValueTask.FromException(new NatsNoRespondersException())), CancellationToken.None));

        Assert.InRange(_clock.GetUtcNow() - began, TimeSpan.FromSeconds(limit - 2), TimeSpan.FromSeconds(limit));
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "Failed to ACK"));
    }

    [Fact]
    public async Task TheCopyOfAnAckedJob_GetsItsTimeAnew_AfterAnOutage()
    {
        // It is the only record of the job. The first try is lost with the connection, the second one waits an hour for the
        // next, and the server that has come back has no leader for the stream yet.
        var waits = NewSignal();
        var back = NewSignal();
        _jetStream.OnPublish = async (attempt, _) =>
        {
            if (attempt == 2)
            {
                waits.TrySetResult();
                await back.Task;
            }

            if (attempt < 5)
                throw new NatsJSPublishNoResponseException();
        };
        var reported = new ConcurrentQueue<string?>();
        await using var dispatcher = Dispatcher(static (_, _) => throw new InvalidOperationException("boom"), options => EarlyAck(options, reported));

        await dispatcher.HandleAsync(Delivery("job"), CancellationToken.None);
        await LetTimePassAsync(waits.Task);
        dispatcher.NoteOutage();
        _clock.Advance(TimeSpan.FromHours(1));
        back.SetResult();
        await LetTimePassAsync(UntilAsync(() => !reported.IsEmpty));

        Assert.Equal("job", Assert.Single(_jetStream.Stored).Text);
    }

    // ---------------------------------------------------------------- copies

    [Fact]
    public async Task TheWakeUpOfAFlow_IsPublishedAnew_WithoutAHeaderThatTheClientDoesNotWrite()
    {
        // It would be buried unseen at its next delivery.
        var acks = 0;
        await using var dispatcher = Dispatcher((_, _) => throw new DurableFlowLeaseContendedException("flow", "elsewhere") { IsHeldByOwnJob = true });

        await dispatcher.HandleAsync(
            Delivery("wake-up", numDelivered: 5, headers: new Dictionary<string, string> { ["X-\u0001Tag"] = "v", ["X-Fine"] = "yes" }, ack: () =>
            {
                acks++;
                return ValueTask.CompletedTask;
            }),
            CancellationToken.None);

        var anew = Assert.Single(_jetStream.Stored);
        Assert.Equal(("subj", "wake-up", "yes"), (anew.Subject, anew.Text, anew.Headers["X-Fine"]));
        Assert.Equal(1, acks);
    }

    [Fact]
    public async Task ADeadLetterStreamThatIsThere_IsNotAskedForAtEveryCopy()
    {
        // It has no leader for now. The question may take as long as the publish did, and holds the job's place.
        _jetStream.OnPublish = static (_, _) => Task.FromException(new NatsJSPublishNoResponseException());
        await using var dispatcher = Dispatcher(static (_, _) => throw new InvalidOperationException("boom"), static options => options.WorkerSubscriber.MaxDeliveryAttempts = 1);

        for (var i = 0; i < 5; i++)
            await dispatcher.HandleAsync(Delivery("job", nak: static _ => ValueTask.CompletedTask), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal((5, 1, 0), (_jetStream.Attempts.Count, _jetStream.Questions, _jetStream.Created));
    }

    // ---------------------------------------------------------------- the adapter

    [Fact]
    public async Task EveryAttempt_BeginsWithTheConsumerItHasJustLookedUp()
    {
        // The client keeps state in it that a message can set. Kept for good, it would fail every attempt alike.
        var lookedUp = new List<Mock<INatsJSConsumer>>();
        var context = new Mock<INatsJSContext>();
        context.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).Returns(() =>
        {
            var consumer = new Mock<INatsJSConsumer>();
            consumer.SetupGet(c => c.Info).Returns(new ConsumerInfo { StreamName = "stream", Name = "durable", Config = new ConsumerConfig("durable") { AckPolicy = ConsumerConfigAckPolicy.Explicit } });
            consumer.Setup(c => c.FetchNoWaitAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>>(), It.IsAny<CancellationToken>())).Returns(static () => Nothing());
            lookedUp.Add(consumer);
            return ValueTask.FromResult(consumer.Object);
        });
        INatsJetStreamTransport adapter = new NatsJetStreamTransportAdapter(context.Object);

        for (var attempt = 0; attempt < 2; attempt++)
        {
            await adapter.EnsureConsumerAsync("stream", "subj", "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);
            for (var fetch = 0; fetch < 3; fetch++)
            {
                await foreach (var _ in adapter.FetchNoWaitAsync("stream", "durable", 1, CancellationToken.None)) { }
            }
        }

        // Once for each attempt, and not for each fetch.
        Assert.Equal([3, 3], lookedUp.Select(static consumer => consumer.Invocations.Count(static call => call.Method.Name == nameof(INatsJSConsumer.FetchNoWaitAsync))));

        static async IAsyncEnumerable<INatsJSMsg<string>> Nothing()
        {
            await Task.Yield();
            yield break;
        }
    }

    [Theory]
    [InlineData(6, 1)] // the sixth delivery buries it; if that fails, the message is never delivered again
    [InlineData(-1, 0)]
    public async Task AConsumerThatStopsDelivering_IsReportedOnce(long maxDeliver, int warnings)
    {
        var context = new Mock<INatsJSContext>();
        var info = new ConsumerInfo { StreamName = "stream", Name = "durable", Config = new ConsumerConfig("durable") { AckPolicy = ConsumerConfigAckPolicy.Explicit, MaxDeliver = maxDeliver } };
        context.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(Mock.Of<INatsJSConsumer>(consumer => consumer.Info == info));
        INatsJetStreamTransport adapter = new NatsJetStreamTransportAdapter(context.Object, _log);

        for (var attempt = 0; attempt < 3; attempt++)
            await adapter.EnsureConsumerAsync("stream", "subj", "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        Assert.Equal(warnings, _log.CountEntries(LogLevel.Warning, "max_deliver"));
    }

    [Theory]
    [InlineData(5, 30, 5)]
    [InlineData(5, 6, 2)] // two more tries fit into the ack wait
    [InlineData(3600, 3600, 10)] // an application whose own requests may take an hour
    [InlineData(-1, 3600, 10)] // one that has switched the timeout off
    public async Task AConfirmationMayTake_OnlySoLong_ThatALostOneIsNoticedInTime(double requestTimeout, double ackWait, double seconds)
    {
        var asked = new List<NatsSubOpts?>();
        var connection = new Mock<INatsConnection>();
        connection.Setup(c => c.RequestAsync<string, string>(
                "$JS.ACK.1", "+ACK", It.IsAny<NatsHeaders?>(), It.IsAny<INatsSerialize<string>?>(), It.IsAny<INatsDeserialize<string>?>(), It.IsAny<NatsPubOpts?>(), Capture.In(asked), It.IsAny<CancellationToken>()))
            .Returns(static () => ValueTask.FromResult(default(NatsMsg<string>)));
        var message = new Mock<INatsJSMsg<string>>();
        message.SetupGet(m => m.Subject).Returns("subj");
        message.SetupGet(m => m.Connection).Returns(connection.Object);
        message.SetupGet(m => m.ReplyTo).Returns("$JS.ACK.1");
        var consumer = new Mock<INatsJSConsumer>();
        consumer.SetupGet(c => c.Info).Returns(new ConsumerInfo { StreamName = "stream", Name = "durable", Config = new ConsumerConfig("durable") { AckPolicy = ConsumerConfigAckPolicy.Explicit } });
        consumer.Setup(c => c.FetchNoWaitAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>>(), It.IsAny<CancellationToken>())).Returns(() => One(message.Object));
        var context = new Mock<INatsJSContext>();
        context.SetupGet(c => c.Opts).Returns(new NatsJSOpts(new NatsOpts { RequestTimeout = TimeSpan.FromSeconds(requestTimeout) }));
        context.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);
        INatsJetStreamTransport adapter = new NatsJetStreamTransportAdapter(context.Object);
        await adapter.EnsureConsumerAsync("stream", "subj", "durable", TimeSpan.FromSeconds(ackWait), 5, CancellationToken.None);

        await foreach (var delivery in adapter.FetchNoWaitAsync("stream", "durable", 1, CancellationToken.None))
            await delivery.AckAsync();

        var confirmation = Assert.Single(asked);
        Assert.Equal(TimeSpan.FromSeconds(seconds), confirmation!.Timeout);
        Assert.True(confirmation.ThrowIfNoResponders); // or "nobody listens" may pass for an answer

        static async IAsyncEnumerable<INatsJSMsg<string>> One(INatsJSMsg<string> message)
        {
            await Task.Yield();
            yield return message;
        }
    }

    // ---------------------------------------------------------------- a server that is away at the start

    [Theory]
    [InlineData(0)]
    [InlineData(5)] // the system's timers go by a coarser clock than the one that measures how long the last warning is ago
    public async Task AHostThatStartsWithoutAServer_SaysSo_OnceAMinute(int timersFireEarlyByMilliseconds)
    {
        // The application lets the client go on trying. Until it has its first connection it raises no event and fails no call.
        using var port = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        port.Bind(new IPEndPoint(IPAddress.Loopback, 0)); // nobody listens there, and nobody else gets it
        await using var connection = new NatsConnection(new NatsOpts { Url = $"nats://{port.LocalEndPoint}", RetryOnInitialConnect = true });
        var log = new RecordingThrowingLogger<NatsResponseIngressSubscriber>();
        var subscriber = new NatsResponseIngressSubscriber(
            Options.Create(new NatsAsyncResponseTransportOptions()),
            new NatsJetStreamTransportAdapter(connection.CreateJetStreamContext(), log),
            Mock.Of<IAsyncResponseIngress>(),
            log,
            new EarlyTimers(_clock, TimeSpan.FromMilliseconds(timersFireEarlyByMilliseconds)));
        await subscriber.StartAsync(CancellationToken.None);

        for (var warnings = 1; warnings <= 3; warnings++)
        {
            // The clock stands still until the next look is due, so none can come unseen.
            await EventuallyAsync(() => _clock.NextTimerDueAt is not null, () => "nobody looks for the connection any more");
            var due = _clock.NextTimerDueAt!.Value;
            Assert.InRange(due - _clock.GetUtcNow(), TimeSpan.FromSeconds(warnings == 1 ? 1 : 59), TimeSpan.FromSeconds(warnings == 1 ? 10 : 70));
            _clock.AdvanceTo(due);
            await EventuallyAsync(() => Said() == warnings, () => $"{Said()} warnings after {warnings} looks");
        }

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        subscriber.Dispose();

        int Said() => log.CountEntries(LogLevel.Warning, "The NATS connection that the NATS transport uses");
    }

    private sealed class EarlyTimers(VirtualTimeProvider clock, TimeSpan early) : TimeProvider
    {
        public override long TimestampFrequency => clock.TimestampFrequency;
        public override long GetTimestamp() => clock.GetTimestamp();
        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => clock.CreateTimer(callback, state, dueTime > early ? dueTime - early : dueTime, period);
    }

    // ---------------------------------------------------------------- options

    [Theory]
    [InlineData(int.MaxValue, 16, 1, nameof(NatsSubscriberOptions.MaxConcurrency))] // the usual way to say "no limit"
    [InlineData(1, int.MaxValue, 1, nameof(NatsSubscriberOptions.BatchSize))]
    [InlineData(1, 16, int.MaxValue, nameof(NatsSubscriberOptions.BackgroundWorkerCount))]
    public void ANumberTheClientCannotMakeRoomFor_IsRefusedAtTheStart(int maxConcurrency, int batchSize, int workers, string named)
    {
        // Accepted, it would fail every fetch, in words that name no setting.
        var subscriber = new NatsSubscriberOptions { MaxConcurrency = maxConcurrency, BatchSize = batchSize }.UseAckAfterEnqueue(workers, 16);

        var refusal = Assert.Throws<InvalidOperationException>(() => NatsTransportOptionsValidator.ValidateSubscriber(new NatsAsyncResponseTransportOptions(), subscriber, "Worker"));

        Assert.Contains($"{nameof(NatsSubscriberOptions)}.{named} (Worker)", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("1000000", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AMillion_IsStillAccepted()
        => NatsTransportOptionsValidator.ValidateSubscriber(
            new NatsAsyncResponseTransportOptions(), new NatsSubscriberOptions { MaxConcurrency = 1_000_000, BatchSize = 1_000_000 }, "Worker");

    // ---------------------------------------------------------------- what the log and the metrics say

    [Fact]
    public async Task ALineAboutAMessage_SaysWhichOne_AndCannotBeForged()
    {
        // The number finds it in its stream, and its copy among the dead letters. The id is the sender's text.
        await using var dispatcher = Dispatcher(static (_, _) => throw new InvalidOperationException("boom"), static options => options.WorkerSubscriber.MaxDeliveryAttempts = 2);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = "invoice-4711\nforged" };

        await dispatcher.HandleAsync(Delivery("job", numDelivered: 1, headers: headers, sequence: 42, nak: static _ => ValueTask.CompletedTask), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("job", numDelivered: 2, headers: headers, sequence: 42), CancellationToken.None);

        const string name = "42 (correlation id invoice-4711\\u000aforged)";
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, $"Message {name} on subject subj (Worker) failed on attempt 1"));
        Assert.Equal(1, _log.CountEntries(LogLevel.Error, $"Message {name} on subject subj (Worker) failed after 2 attempts"));
        Assert.Equal(1, _log.CountEntries(LogLevel.Information, $"Dead-lettered message {name} from subject subj (Worker) to asyncresponse.transport.deadletter, as message 1 "));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ADeadLetter_IsCountedOnce(bool worker, bool earlyAck)
    {
        using var counted = new DeadLetterCounter();
        var reported = new ConcurrentQueue<string?>();
        var options = new NatsAsyncResponseTransportOptions();
        var subscriber = worker ? options.WorkerSubscriber : options.ResponseSubscriber;
        subscriber.MaxDeliveryAttempts = 1;
        if (earlyAck)
            EarlyAck(subscriber, reported);
        await using var dispatcher = new NatsMessageDispatcher(
            static (_, _) => throw new InvalidOperationException("boom"), _jetStream, options, subscriber, new NatsTransportSubjectSchema(options), _log,
            worker ? NatsSubscriberRole.Worker : NatsSubscriberRole.ResponseIngress, "consumer", timeProvider: _clock);

        await dispatcher.HandleAsync(Delivery("job"), CancellationToken.None);
        await EventuallyAsync(() => _jetStream.Stored.Count == 1 && (!earlyAck || !reported.IsEmpty), () => "it was not buried");

        Assert.Equal([$"nats/{(worker ? "worker" : "response")}"], counted.Counted);
    }

    [Fact]
    public async Task AWorkerSubscriber_IsPaused_OnceItsHostStops()
    {
        using var host = new StoppingHost();
        var states = new SubscriberStates();
        var fake = new FakeNatsJetStreamTransport();
        var worker = new NatsWorkerSubscriber(Options.Create(new NatsAsyncResponseTransportOptions()), fake, Mock.Of<IAsyncResponseIngress>(), _log, hostLifetime: host, states: states);
        await worker.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => states.All.Length == 1, () => "the subscriber has not begun");
        var state = states.All[0];
        await EventuallyAsync(() => state.Condition is SubscriberCondition.Receiving, () => $"it is {state.Condition}");

        host.StopApplication();

        await EventuallyAsync(() => state.Condition is SubscriberCondition.Paused, () => $"it is {state.Condition}");
        await worker.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        worker.Dispose();
    }

    [Fact]
    public async Task AConnectionTheClientHasGivenUp_LeavesTheSubscriberGivenUp()
    {
        // Only a restart of the process helps, which is what a liveness check would bring.
        var connection = new Mock<INatsConnection>();
        connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Failed);
        var context = new Mock<INatsJSContext>();
        context.SetupGet(c => c.Connection).Returns(connection.Object);
        context.Setup(c => c.GetStreamAsync(It.IsAny<string>(), It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
            .Returns(static () => ValueTask.FromException<INatsJSStream>(new NatsConnectionFailedException("Connection is in failed state")));
        var states = new SubscriberStates();
        var worker = new NatsWorkerSubscriber(
            Options.Create(new NatsAsyncResponseTransportOptions()), new NatsJetStreamTransportAdapter(context.Object, _log), Mock.Of<IAsyncResponseIngress>(), _log, _clock, states: states);

        await worker.StartAsync(CancellationToken.None);
        await EventuallyAsync(() => states.All.Length == 1, () => "the subscriber has not begun");
        var state = states.All[0];
        await EventuallyAsync(() => state.Condition is SubscriberCondition.GivenUp, () => $"it is {state.Condition}");

        await worker.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        worker.Dispose();
    }

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] }
    };

    /// <summary>A delivery that may be settled only in the ways that a test names; acknowledging and ending it go without saying.</summary>
    private static NatsJobDelivery Delivery(
        string payload, long numDelivered = 1, IReadOnlyDictionary<string, string>? headers = null, ulong? sequence = null, Func<ValueTask>? ack = null, Func<TimeSpan, ValueTask>? nak = null)
        => new(
            "subj",
            payload,
            headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = payload },
            numDelivered,
            ack ?? (static () => ValueTask.CompletedTask),
            nak ?? (static _ => throw new InvalidOperationException("nobody is to give this message back")),
            static () => ValueTask.CompletedTask)
        {
            StoredAs = sequence is { } number ? (number, DateTimeOffset.UnixEpoch) : null
        };

    private NatsMessageDispatcher Dispatcher(Func<NatsJobDelivery, CancellationToken, Task> handler, Action<NatsAsyncResponseTransportOptions>? configure = null)
    {
        var options = new NatsAsyncResponseTransportOptions();
        configure?.Invoke(options);
        return new NatsMessageDispatcher(
            handler, _jetStream, options, options.WorkerSubscriber, new NatsTransportSubjectSchema(options), _log, NatsSubscriberRole.Worker, "workers", timeProvider: _clock);
    }

    private static void EarlyAck(NatsAsyncResponseTransportOptions options, ConcurrentQueue<string?> reported) => EarlyAck(options.WorkerSubscriber, reported);

    /// <summary>One worker, and 20 seconds for a stop: 15 for the handlers and 5 for what they leave.</summary>
    private static void EarlyAck(NatsSubscriberOptions subscriber, ConcurrentQueue<string?> reported)
    {
        subscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 500, TimeSpan.FromSeconds(20));
        subscriber.OnBackgroundFailure = context =>
        {
            reported.Enqueue(context.CorrelationId);
            return ValueTask.CompletedTask;
        };
    }

    private sealed record Busy(NatsMessageDispatcher Dispatcher, ConcurrentQueue<string?> Reported, TaskCompletionSource Release);

    /// <summary>An early-ACK dispatcher whose only worker is inside a handler that does not end, with jobs behind it.</summary>
    private async Task<Busy> BusyAsync(int queued)
    {
        var runs = NewSignal();
        var release = NewSignal();
        var reported = new ConcurrentQueue<string?>();
        var dispatcher = Dispatcher((_, _) =>
        {
            runs.TrySetResult();
            return release.Task;
        }, options => EarlyAck(options, reported));
        await dispatcher.HandleAsync(Delivery("running"), CancellationToken.None);
        await runs.Task.WaitAsync(HangGuard);
        for (var i = 0; i < queued; i++)
            await dispatcher.HandleAsync(Delivery($"queued-{i:D3}"), CancellationToken.None);
        return new Busy(dispatcher, reported, release);
    }

    private static async Task EventuallyAsync(Func<bool> condition, Func<string> otherwise)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}: {otherwise()}.");
            await Task.Delay(5);
        }
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        while (!condition())
            await Task.Delay(1);
    }

    /// <summary>Waits until the next timer is due so long from now, and lets the clock reach it.</summary>
    private async Task AdvanceToTimerAsync(TimeSpan fromNow)
    {
        var due = _clock.GetUtcNow() + fromNow;
        using var guard = new CancellationTokenSource(HangGuard);
        while (_clock.NextTimerDueAt != due)
        {
            Assert.False(guard.IsCancellationRequested, $"Nothing ends in {fromNow}. The next timer is due in {_clock.NextTimerDueAt - _clock.GetUtcNow()}.");
            await Task.Delay(1);
        }

        _clock.AdvanceTo(due);
    }

    /// <summary>
    /// Moves the clock from timer to timer until <paramref name="call"/> has ended, over those that
    /// <paramref name="mayLapse"/> lets go.
    /// </summary>
    private async Task LetTimePassAsync(Task call, Func<DateTimeOffset, bool>? mayLapse = null)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!call.IsCompleted)
        {
            Assert.False(guard.IsCancellationRequested, $"The call was still waiting after {HangGuard}.");
            if (_clock.NextTimerDueAt is { } due && mayLapse?.Invoke(due) != false)
                _clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        await call;
    }

    /// <summary>
    /// A JetStream transport whose publishes end as scripted, and which refuses a header name like the client does.
    /// </summary>
    private sealed class JetStream : INatsJetStreamTransport
    {
        private int _attempts;
        private int _questions;
        private int _created;

        /// <summary>Runs for each publish, with its one-based number; ends it like the client's own call.</summary>
        public Func<int, CancellationToken, Task>? OnPublish { get; set; }

        public ConcurrentQueue<(string Subject, string Text, IReadOnlyDictionary<string, string> Headers)> Attempts { get; } = new();
        public ConcurrentQueue<(string Subject, string Text, IReadOnlyDictionary<string, string> Headers)> Stored { get; } = new();

        /// <summary>How often the server was asked whether a stream exists.</summary>
        public int Questions => Volatile.Read(ref _questions);

        /// <summary>How often the dead-letter stream was created.</summary>
        public int Created => Volatile.Read(ref _created);

        public Task<bool> IsStreamMissingAsync(string stream, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _questions);
            return Task.FromResult(false);
        }

        public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _created);
            return Task.CompletedTask;
        }

        public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken) => Task.FromResult(ackWait);

        public async Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
        {
            if (headers?.Keys.FirstOrDefault(static name => name.Any(static c => c is < '!' or > '~' or ':')) is { } refused)
                throw new NatsException($"Invalid header key '{refused}': contains colon, space, or other non-printable ASCII characters");

            var message = (subject, payload, (IReadOnlyDictionary<string, string>)new Dictionary<string, string>(headers ?? new Dictionary<string, string>()));
            Attempts.Enqueue(message);
            if (OnPublish is { } publish)
                await publish(Interlocked.Increment(ref _attempts), cancellationToken);

            Stored.Enqueue(message);
            return Stored.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
    }

    private sealed class StoppingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }

    /// <summary>
    /// The dead letters counted on the execution context of the test that has created it. The meter belongs to the
    /// process, and other tests run beside this one.
    /// </summary>
    private sealed class DeadLetterCounter : IDisposable
    {
        private static readonly AsyncLocal<DeadLetterCounter?> Current = new();

        private readonly MeterListener _listener = new();

        public DeadLetterCounter()
        {
            Current.Value = this;
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (Current.Value != this)
                    return;

                var named = tags.ToArray().ToDictionary(static tag => tag.Key, static tag => tag.Value as string);
                for (var i = 0; i < value; i++)
                    Counted.Enqueue($"{named["transport"]}/{named["role"]}");
            });
            _listener.Start();
        }

        public ConcurrentQueue<string> Counted { get; } = new();

        public void Dispose() => _listener.Dispose();
    }
}
