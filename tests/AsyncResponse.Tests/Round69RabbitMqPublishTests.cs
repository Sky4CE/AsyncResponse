using System.Collections.Concurrent;
using System.Text;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;
using static AsyncResponse.Tests.Round69RabbitMqTests;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 regressions of everything the RabbitMQ transport publishes: the time a publish may take while the
/// broker withholds its confirm or cannot be reached, and the parks and dead-letter copies, which must cost
/// the consumer neither its channel nor its other deliveries when the broker refuses them.
/// </summary>
public sealed class Round69RabbitMqPublishTests
{
    /// <summary>Hang guard: nothing here is expected to take this long.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>A limit the test wants to see lapse.</summary>
    private static readonly TimeSpan ShortLimit = TimeSpan.FromMilliseconds(100);

    // ---------------------------------------------------------------- the time limit of a publish

    [Fact]
    public async Task APublishTheBrokerDoesNotConfirm_EndsWithATimeout_ThatSaysTheJobMayHaveBeenAccepted()
    {
        // Red-on-old: during a memory or disk alarm the broker takes the message and withholds the confirm
        // until the alarm ends, and the publish waited with it, as long as its caller had no token of its own.
        var withheld = false;
        var broker = new FakeBroker { OnPublish = (_, _) => Volatile.Read(ref withheld) ? Never() : Task.CompletedTask };
        RabbitMqAsyncResponseOptions options = null!;
        await using var transport = NewTransport(broker, created => options = created);
        await EndedAsync(transport.PublishAsync(Job("c1"))); // connected: the short limit is for the confirm alone
        Volatile.Write(ref withheld, true);
        options.PublishTimeout = ShortLimit;

        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c2"))));

        Assert.Contains("may have been accepted", timeout.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(RabbitMqAsyncResponseOptions.PublishTimeout), timeout.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APublishThatCannotConnect_EndsWithATimeout_ThatSaysNothingWasSent(bool honoursTheToken)
    {
        // Red-on-old: an address that swallows every packet holds a connect attempt for the client's own
        // timeouts, and each publisher behind it made another attempt.
        var broker = new FakeBroker { OnConnect = (_, token) => honoursTheToken ? Task.Delay(Timeout.InfiniteTimeSpan, token) : Never() };
        await using var transport = NewTransport(broker, options => options.PublishTimeout = ShortLimit);

        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c1"))));

        Assert.Contains("not sent", timeout.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("may have been accepted", timeout.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ThePublishAfterOneThatTimedOut_IsNotHeldUpByIt()
    {
        var withheld = false;
        var broker = new FakeBroker { OnPublish = (_, _) => Volatile.Read(ref withheld) ? Never() : Task.CompletedTask };
        RabbitMqAsyncResponseOptions options = null!;
        await using var transport = NewTransport(broker, created => options = created);
        await EndedAsync(transport.PublishAsync(Job("c1")));
        Volatile.Write(ref withheld, true);
        options.PublishTimeout = ShortLimit;
        await Assert.ThrowsAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c2"))));

        Volatile.Write(ref withheld, false);
        options.PublishTimeout = HangGuard;
        await EndedAsync(transport.PublishAsync(Job("c3")));

        Assert.Equal(1, broker.ConnectAttempts); // the connection was never bad
    }

    [Fact]
    public async Task AConnectThatTakesLongerThanPublishTimeout_IsNotStartedAnewByEveryPublish()
    {
        // With a limit shorter than the connect (a slow TLS handshake, a first address that does not answer)
        // each publish would end the attempt of the one before it, and none would ever get through.
        var connected = NewSignal();
        var broker = new FakeBroker { OnConnect = (_, token) => connected.Task.WaitAsync(token) };
        RabbitMqAsyncResponseOptions options = null!;
        await using var transport = NewTransport(broker, created =>
        {
            options = created;
            options.PublishTimeout = ShortLimit;
        });
        await Assert.ThrowsAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c1"))));
        await Assert.ThrowsAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c2"))));

        connected.TrySetResult();
        options.PublishTimeout = HangGuard;
        await EndedAsync(transport.PublishAsync(Job("c3")));

        Assert.Equal(1, broker.ConnectAttempts);
        Assert.Contains("c3", Assert.Single(broker.Published).Body, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACallersOwnCancellation_IsNoTimeout()
    {
        using var givenUp = new CancellationTokenSource();
        var published = NewSignal();
        var broker = new FakeBroker
        {
            OnPublish = (_, _) =>
            {
                published.TrySetResult();
                return Never();
            }
        };
        await using var transport = NewTransport(broker);

        var publishing = transport.PublishAsync(Job("c1"), givenUp.Token);
        await published.Task.WaitAsync(HangGuard);
        givenUp.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => EndedAsync(publishing));
    }

    [Fact]
    public async Task PublishersWaitingBehindAFailingConnect_GetItsFailure()
    {
        // Red-on-old: each of them started an attempt of its own once the one before it had failed, so while
        // the broker was away the tenth caller waited for ten connect timeouts, one after the other.
        var fail = NewSignal();
        var broker = new FakeBroker
        {
            OnConnect = async (attempt, _) =>
            {
                await fail.Task;
                throw new InvalidOperationException($"attempt {attempt}: connection refused");
            }
        };
        await using var transport = NewTransport(broker);
        var publishes = Enumerable.Range(1, 10).Select(number => transport.PublishAsync(Job($"c{number}"))).ToArray();

        fail.TrySetResult();

        foreach (var publish in publishes)
        {
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => EndedAsync(publish));
            Assert.Contains("attempt 1:", failure.Message, StringComparison.Ordinal);
        }

        // The next one is not answered from memory.
        var next = await Assert.ThrowsAsync<InvalidOperationException>(() => EndedAsync(transport.PublishAsync(Job("c11"))));
        Assert.Contains("attempt 2:", next.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(long.MaxValue)]
    public void APublishTimeoutNoTimerCanKeep_IsRefusedAtStart(long ticks)
    {
        var options = NewOptions();
        options.PublishTimeout = TimeSpan.FromTicks(ticks);

        var transport = Assert.Throws<InvalidOperationException>(() => new RabbitMqWorkerTransport(Options.Create(options), new FakeBroker()));
        var subscriber = Assert.Throws<InvalidOperationException>(
            () => RabbitMqMessageDispatcher.ValidateOptions(options, options.WorkerSubscriber, RabbitMqSubscriberRole.Worker));

        Assert.Contains(nameof(options.PublishTimeout), transport.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(options.PublishTimeout), subscriber.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ABlockedConnection_IsReportedWhenItBegins_AndWhenItEnds()
    {
        // Red-on-old: nobody listened, so during an alarm neither a log line nor an exception said why jobs waited.
        var client = new Mock<IConnection>();
        var logger = new LevelLogger();
        _ = new RabbitMqConnectionAdapter(client.Object, logger: logger);

        client.Raise(c => c.ConnectionBlockedAsync += null, client.Object, new ConnectionBlockedEventArgs("low on memory"));
        var blocked = Assert.Single(logger.Entries);
        client.Raise(c => c.ConnectionUnblockedAsync += null, client.Object, new AsyncEventArgs());

        Assert.Equal(LogLevel.Warning, blocked.Level);
        Assert.Contains("low on memory", blocked.Message, StringComparison.Ordinal);
        Assert.Equal(2, logger.Entries.Length);
        Assert.Contains("unblocked", logger.Entries[1].Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- alarms

    [Fact]
    public async Task DuringAnAlarm_AJobIsHeldBack_AndSentOnceWhenTheAlarmEnds()
    {
        // Red-on-old: it was written into the blocked connection. The broker takes everything it finds there when
        // the alarm ends, also what its caller had given up and sent again: one copy for every try.
        var broker = new FakeBroker();
        await using var transport = NewTransport(broker);
        await EndedAsync(transport.PublishAsync(Job("c1")));
        broker.BeginAlarm();

        var provokesTheBlock = transport.PublishAsync(Job("c2"));
        var held = transport.PublishAsync(Job("c3"));
        var writtenDuringTheAlarm = broker.Unread;
        broker.EndAlarm();
        await EndedAsync(provokesTheBlock);
        await EndedAsync(held);

        Assert.Equal(1, writtenDuringTheAlarm);
        Assert.Equal(3, broker.Published.Count);
        Assert.Single(broker.Published, publish => publish.Body.Contains("c3", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AJobHeldBackForItsWholePublishTimeout_WasNotSent_AndTheExceptionSaysSo()
    {
        var broker = new FakeBroker();
        RabbitMqAsyncResponseOptions options = null!;
        await using var transport = NewTransport(broker, created => options = created);
        await EndedAsync(transport.PublishAsync(Job("c1")));
        broker.BeginAlarm();
        options.PublishTimeout = TimeSpan.FromSeconds(1); // enough to be written

        var provokesTheBlock = await Assert.ThrowsAnyAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c2"))));
        options.PublishTimeout = ShortLimit;
        var held = await Assert.ThrowsAnyAsync<TimeoutException>(() => EndedAsync(transport.PublishAsync(Job("c3"))));
        broker.EndAlarm();

        Assert.Contains("may have been accepted", provokesTheBlock.Message, StringComparison.Ordinal);
        Assert.Contains("was not sent", held.Message, StringComparison.Ordinal);
        Assert.Contains("alarm", held.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("may have been accepted", held.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(broker.Published, publish => publish.Body.Contains("c3", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AConnectionLostDuringAnAlarm_LetsTheHeldJobsGo()
    {
        // A new connection starts unblocked, and nobody sends an "unblocked" for the old one any more.
        var broker = new FakeBroker();
        await using var transport = NewTransport(broker);
        await EndedAsync(transport.PublishAsync(Job("c1")));
        broker.BeginAlarm();
        var provokesTheBlock = transport.PublishAsync(Job("c2"));
        var held = transport.PublishAsync(Job("c3"));

        broker.EndAlarmByRestart();

        await Assert.ThrowsAsync<AlreadyClosedException>(() => EndedAsync(provokesTheBlock));
        await EndedAsync(held);
        Assert.Equal(2, broker.ConnectAttempts);
        Assert.Single(broker.Published, publish => publish.Body.Contains("c3", StringComparison.Ordinal));
    }

    [Fact]
    public async Task DuringAnAlarm_JobsAtTheirCapWaitUnacknowledged_AndAreParkedOnceWhenItEnds()
    {
        // Red-on-old: each try of a park was written into the blocked connection and given up, and the delivery
        // requeued and tried again. The alarm over, the broker took all those copies; and meanwhile the consumer
        // waited out the limit of each.
        var broker = new FakeBroker();
        var jobs = new Jobs(failing: "poison");
        var options = NewOptions();
        options.PublishTimeout = TimeSpan.FromSeconds(2);
        broker.BeginAlarm();

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison-1", deadLetteredBefore: true); // its park provokes the block
        consumer.Deliver(2, "m2");
        consumer.Deliver(3, "poison-2", deadLetteredBefore: true); // its park is held back
        consumer.Deliver(4, "m4");
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Length == 2, HangGuard);
        var settledDuringTheAlarm = consumer.Events;
        var writtenDuringTheAlarm = broker.Unread;

        broker.EndAlarm();
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Length == 4, HangGuard);

        Assert.Equal(["ack:2", "ack:4"], settledDuringTheAlarm);
        Assert.Equal(1, writtenDuringTheAlarm);
        Assert.Equal(["ack:1", "ack:3"], consumer.Events.Skip(2).Order(StringComparer.Ordinal));
        Assert.Equal(["poison-1", "poison-2"], broker.Published.Select(publish => publish.Body).Order(StringComparer.Ordinal));
        Assert.Equal(["poison-1", "m2", "poison-2", "m4"], jobs.Started); // parked later, not run again
    }

    [Fact]
    public async Task AParkThatIsLostWithItsConnectionDuringAnAlarm_IsWrittenAgain()
    {
        var broker = new FakeBroker();
        var jobs = new Jobs(failing: "poison");
        broker.BeginAlarm();

        await using var subscriber = await RunningSubscriber.StartAsync(NewOptions(), jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison", deadLetteredBefore: true);
        consumer.Deliver(2, "m2");
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:2"), HangGuard);

        broker.EndAlarmByRestart(consumer.Connection); // the connection of the copies; the consumer's is another
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Length == 2, HangGuard);

        // That copy is gone and nothing says so but the broken connection: the delivery goes back, for another park.
        Assert.Equal(["ack:2", "requeue:1"], consumer.Events);
        Assert.Equal(["poison", "m2"], jobs.Started);
        Assert.Empty(broker.Published);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobThatFailsBecauseTheBrokerTakesNoPublishes_RunsAgainAfterTheAlarm(bool earlyAck)
    {
        // Red-on-old: a flow that sleeps on a timer publishes its own next wake-up. The alarm made that fail again
        // and again, and a few minutes of it used up the attempts of a flow that had nothing wrong with it. Under
        // early ACK the first failure was the last.
        var broker = new FakeBroker();
        RabbitMqAsyncResponseOptions transportOptions = null!;
        await using var transport = NewTransport(broker, created => transportOptions = created);
        await EndedAsync(transport.PublishAsync(Job("opens the connection")));
        broker.BeginAlarm();
        var provokesTheBlock = transport.PublishAsync(Job("provokes the block"));
        transportOptions.PublishTimeout = ShortLimit;
        var failed = NewSignal();
        var jobs = new Jobs(act: async job =>
        {
            if (job != "sleeper")
                return;

            try
            {
                await transport.PublishAsync(Job("wake-up"));
            }
            catch (TimeoutException ex)
            {
                failed.TrySetResult();
                throw new InvalidOperationException("the step failed", ex);
            }
        });
        var logger = new LevelLogger();

        await using var subscriber = await RunningSubscriber.StartAsync(NewOptions(earlyAck), jobs, logger, broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "sleeper");
        await failed.Task.WaitAsync(HangGuard);
        if (!earlyAck)
        {
            consumer.Deliver(2, "m2"); // the consumer does not wait for the end of the alarm
            await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:2"), HangGuard);
        }

        transportOptions.PublishTimeout = HangGuard;
        broker.EndAlarm();
        await EndedAsync(provokesTheBlock);
        await KafkaTestData.WaitUntilAsync(() => jobs.Finished.Contains("sleeper") && consumer.Events.Contains("ack:1"), HangGuard);

        Assert.Equal(earlyAck ? ["ack:1"] : ["ack:2", "ack:1"], consumer.Events);
        Assert.Equal(2, jobs.Started.Count(job => job == "sleeper"));
        Assert.Single(broker.Published, publish => publish.Body.Contains("wake-up", StringComparison.Ordinal));
        Assert.DoesNotContain(broker.Published, publish => publish.Exchange == "dlx");
    }

    [Fact]
    public async Task DuringAnAlarm_TheOnlyCopyOfAJobIsSentOnce_AndHoldsUpNobody()
    {
        // The broker has forgotten the job, so its copy goes into the blocked connection all the same and is taken
        // when the alarm ends. Red-on-old: the worker waited for that until its limit was over, for every job.
        var broker = new FakeBroker();
        var reported = new ConcurrentQueue<ulong>();
        var options = NewOptions(earlyAck: true);
        options.PublishTimeout = TimeSpan.FromMinutes(5);
        options.WorkerSubscriber.OnBackgroundFailure = context =>
        {
            reported.Enqueue(context.DeliveryTag);
            return ValueTask.CompletedTask;
        };
        var jobs = new Jobs(failing: "poison");
        broker.BeginAlarm();

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison-1");
        consumer.Deliver(2, "poison-2");
        consumer.Deliver(3, "m3");
        await KafkaTestData.WaitUntilAsync(() => jobs.Finished.Contains("m3"), HangGuard);
        broker.EndAlarm();

        Assert.Equal([1UL, 2UL], reported);
        Assert.Equal(["poison-1", "poison-2"], broker.Published.Select(publish => publish.Body));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStopDuringAnAlarm_WaitsForNothingThatNeedsItsEnd(bool earlyAck)
    {
        var broker = new FakeBroker();
        var options = NewOptions(earlyAck);
        var reported = new ConcurrentQueue<ulong>();
        options.WorkerSubscriber.OnBackgroundFailure = context =>
        {
            reported.Enqueue(context.DeliveryTag);
            return ValueTask.CompletedTask;
        };
        var ended = NewSignal(); // never set: the alarm outlasts the test
        var jobs = new Jobs(act: job => job.StartsWith("sleeper", StringComparison.Ordinal)
            ? throw new InvalidOperationException("the step failed", new RabbitMqBlockedException("held back", ended.Task))
            : Task.CompletedTask);

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "sleeper-1");
        consumer.Deliver(2, "sleeper-2");
        if (earlyAck)
            await KafkaTestData.WaitUntilAsync(() => consumer.Events.Length == 2, HangGuard);
        await KafkaTestData.WaitUntilAsync(() => jobs.Started.Length == (earlyAck ? 1 : 2), HangGuard);

        await subscriber.StopAsync().WaitAsync(HangGuard);

        if (earlyAck)
        {
            // Nothing else holds them: a copy and a report, as for any other failure.
            Assert.Equal([1UL, 2UL], reported);
            Assert.Equal(["sleeper-1", "sleeper-2"], broker.Published.Select(publish => publish.Body));
        }
        else
        {
            Assert.Empty(consumer.Events); // the broker hands them to another host
        }
    }

    [Fact]
    public void TheConnectionAdapter_KnowsWhenTheBrokerBlocksIt()
    {
        var client = new Mock<IConnection>();
        IRabbitMqConnection connection = new RabbitMqConnectionAdapter(client.Object);
        Assert.Null(connection.Block.Ended);

        client.Raise(c => c.ConnectionBlockedAsync += null, client.Object, new ConnectionBlockedEventArgs("low on disk"));
        var ended = connection.Block.Ended;
        Assert.False(Assert.IsAssignableFrom<Task>(ended).IsCompleted);
        client.Raise(c => c.ConnectionUnblockedAsync += null, client.Object, new AsyncEventArgs());
        Assert.True(ended!.IsCompleted);
        Assert.Null(connection.Block.Ended);

        // A connection that goes down is told nothing any more, and the client may bring it back under this adapter.
        client.Raise(c => c.ConnectionBlockedAsync += null, client.Object, new ConnectionBlockedEventArgs("low on disk"));
        client.Raise(c => c.ConnectionShutdownAsync += null, client.Object, new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED"));
        Assert.Null(connection.Block.Ended);
    }

    [Fact]
    public async Task ADeliverySetAside_IsHandledAgain_AndCountsAsHeldMeanwhile()
    {
        // Held: the age of the oldest unacknowledged delivery tells a consumer_timeout from a deleted queue.
        var ended = NewSignal();
        var handled = new ConcurrentQueue<ulong>();
        var first = NewSignal();
        var second = NewSignal();
        RabbitMqDeliveryPump pump = null!;
        pump = new RabbitMqDeliveryPump(delivery =>
        {
            handled.Enqueue(delivery.DeliveryTag);
            if (handled.Count == 1)
                Assert.True(pump.TrySetAside(delivery, ended.Task));
            (handled.Count == 1 ? first : second).TrySetResult();
            return Task.CompletedTask;
        });

        pump.Enqueue(new RabbitMqDelivery("tag", 1, false, "ex", "rk", new BasicProperties(), default, pump.Revoked) { Source = pump });
        await first.Task.WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => pump.HeldFor > TimeSpan.Zero, HangGuard);
        ended.TrySetResult();
        await second.Task.WaitAsync(HangGuard);
        pump.Complete();
        await pump.Completion.WaitAsync(HangGuard);

        Assert.Equal([1UL, 1UL], handled);
        Assert.Equal(TimeSpan.Zero, pump.HeldFor);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADeliverySetAside_WhenTheConsumerEnds(bool queueDeleted)
    {
        // Its queue deleted, this process holds the only copy: it comes up at once. Taken back by the broker, it is
        // somebody else's.
        var handled = new ConcurrentQueue<ulong>();
        var first = NewSignal();
        RabbitMqDeliveryPump pump = null!;
        pump = new RabbitMqDeliveryPump(delivery =>
        {
            handled.Enqueue(delivery.DeliveryTag);
            if (handled.Count == 1)
                Assert.True(pump.TrySetAside(delivery, Never()));
            else
                Assert.False(pump.TrySetAside(delivery, Never()));
            first.TrySetResult();
            return Task.CompletedTask;
        });
        pump.Enqueue(new RabbitMqDelivery("tag", 1, false, "ex", "rk", new BasicProperties(), default, pump.Revoked) { Source = pump });
        await first.Task.WaitAsync(HangGuard);

        if (queueDeleted)
            pump.CompleteWithOnlyCopies();
        else
            pump.Revoke();
        await pump.Completion.WaitAsync(HangGuard);

        Assert.Equal(queueDeleted ? [1UL, 1UL] : [1UL], handled);
        Assert.Equal(TimeSpan.Zero, pump.HeldFor);
    }

    // ---------------------------------------------------------------- parks and dead-letter copies

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusedCopy_CostsTheConsumerNeitherItsChannelNorItsOtherDeliveries(bool earlyAck)
    {
        // Red-on-old: copies went out on the consumer's own channel. RabbitMQ answers a publish it refuses
        // (no `write` on the default exchange, no such exchange) by closing the channel, so the deliveries
        // behind the poison job went back to the queue, and it came first again.
        var broker = new FakeBroker
        {
            OnPublish = static (channel, publish) =>
            {
                var reason = channel.CloseByBroker(403, $"ACCESS_REFUSED - write access to exchange '{publish.Exchange}' refused");
                throw new AlreadyClosedException(reason);
            }
        };
        var logger = new LevelLogger();
        var jobs = new Jobs(failing: "poison");
        var options = NewOptions(earlyAck);
        var reported = NewSignal();
        options.WorkerSubscriber.OnBackgroundFailure = _ =>
        {
            reported.TrySetResult();
            return ValueTask.CompletedTask;
        };

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, logger, broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison", deadLetteredBefore: true);
        consumer.Deliver(2, "m2");
        consumer.Deliver(3, "m3");
        await KafkaTestData.WaitUntilAsync(
            () => (jobs.Finished.Contains("m3") && consumer.Events.Length == 3) || broker.Consumers.Length > 1,
            HangGuard);

        Assert.Equal(["m2", "m3"], jobs.Finished);
        Assert.Single(broker.Consumers);
        Assert.True(consumer.IsOpen);
        if (earlyAck)
        {
            Assert.Equal(["ack:1", "ack:2", "ack:3"], consumer.Events);
            await reported.Task.WaitAsync(HangGuard); // nothing else holds the job any more
        }
        else
        {
            Assert.Equal(["requeue:1", "ack:2", "ack:3"], consumer.Events); // never ACKed without a copy
        }

        // The operator is told what to grant.
        Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Error
            && entry.Exception?.Message.Contains("ACCESS_REFUSED", StringComparison.Ordinal) == true);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACopy_GoesOutOnAConnectionOfItsOwn_AndIsConfirmedBeforeTheOriginalIsAcknowledged(bool earlyAck)
    {
        // Red-on-old: RabbitMQ blocks a connection that publishes during an alarm. The copy made the
        // consumer's connection such a one, and with it stopped the acknowledgements of healthy jobs.
        var confirm = NewSignal();
        var published = new TaskCompletionSource<(FakeChannel Channel, Publish Publish)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new FakeBroker
        {
            OnPublish = (channel, publish) =>
            {
                published.TrySetResult((channel, publish));
                return confirm.Task;
            }
        };
        var jobs = new Jobs(failing: "poison");

        await using var subscriber = await RunningSubscriber.StartAsync(NewOptions(earlyAck), jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison", deadLetteredBefore: true);
        var (copyChannel, copy) = await published.Task.WaitAsync(HangGuard);
        var settledBefore = consumer.Events;
        confirm.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:1"), HangGuard);

        Assert.NotSame(consumer.Connection, copyChannel.Connection);
        Assert.True(copyChannel.Confirms);
        Assert.False(consumer.Confirms); // it publishes nothing
        if (!earlyAck)
            Assert.Empty(settledBefore);
        Assert.Equal(earlyAck ? "dlx" : "", copy.Exchange);
        Assert.Equal("poison", copy.Body);
    }

    [Fact]
    public async Task AParkTheBrokerDoesNotConfirm_HoldsTheConsumerNoLongerThanPublishTimeout()
    {
        // Red-on-old: the park waited for its confirm without a limit, and with it every delivery behind it.
        var broker = new FakeBroker { OnPublish = static (_, _) => Never() };
        var jobs = new Jobs(failing: "poison");
        var options = NewOptions();
        options.PublishTimeout = ShortLimit;

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison", deadLetteredBefore: true);
        consumer.Deliver(2, "m2");
        await KafkaTestData.WaitUntilAsync(() => jobs.Finished.Contains("m2"), HangGuard);

        Assert.Equal("requeue:1", consumer.Events[0]);
    }

    [Fact]
    public async Task AnEarlyAckCopy_OutlivesALostConnection()
    {
        // The broker has forgotten the job, so this copy is all there is of it: a broker restart under the
        // publish, or a connect that fails once, must not lose it.
        var tries = 0;
        var broker = new FakeBroker
        {
            OnConnect = static (attempt, _) => attempt == 3 ? throw new InvalidOperationException("connection refused") : Task.CompletedTask,
            OnPublish = (channel, _) =>
            {
                if (Interlocked.Increment(ref tries) > 1)
                    return Task.CompletedTask;

                channel.Connection.Lose();
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED - broker forced connection closure"));
            }
        };
        var jobs = new Jobs(failing: "poison");
        var logger = new LevelLogger();

        await using var subscriber = await RunningSubscriber.StartAsync(NewOptions(earlyAck: true), jobs, logger, broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison");
        await KafkaTestData.WaitUntilAsync(() => !broker.Published.IsEmpty, HangGuard);

        Assert.Equal("poison", Assert.Single(broker.Published).Body);
        Assert.DoesNotContain(logger.Entries, entry => entry.Message.Contains("Failed to dead-letter", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ACopyTheBrokerStaysAwayFrom_IsGivenUpAfterPublishTimeout_WithTheReason()
    {
        var broker = new FakeBroker { OnConnect = static (attempt, _) => attempt == 1 ? Task.CompletedTask : throw new InvalidOperationException("connection refused") };
        var reported = NewSignal();
        var options = NewOptions(earlyAck: true);
        options.PublishTimeout = TimeSpan.FromSeconds(1); // room for many tries, a few milliseconds apart
        options.WorkerSubscriber.OnBackgroundFailure = _ =>
        {
            reported.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var logger = new LevelLogger();

        await using var subscriber = await RunningSubscriber.StartAsync(options, new Jobs(failing: "poison"), logger, broker);
        (await broker.WaitForConsumerAsync(1)).Deliver(1, "poison");
        await reported.Task.WaitAsync(HangGuard);

        Assert.True(broker.ConnectAttempts > 2, "tried once and gave up");
        var failure = Assert.Single(logger.Entries, entry => entry.Message.Contains("Failed to dead-letter", StringComparison.Ordinal));
        Assert.Equal("connection refused", Assert.IsType<TimeoutException>(failure.Exception).InnerException?.Message);
    }

    [Fact]
    public async Task ACopyTheBrokerDoesNotConfirm_HoldsUpNobodyElses()
    {
        // Red-on-old: the copies of all background workers went out one after the other, each waiting for the
        // confirm of the one before it.
        var withheld = NewSignal();
        var broker = new FakeBroker
        {
            OnPublish = (_, publish) =>
            {
                if (publish.Body != "poison-1")
                    return Task.CompletedTask;
                withheld.TrySetResult();
                return Never();
            }
        };
        var options = NewOptions();
        options.WorkerSubscriber.UseAckAfterEnqueue(2, 8);
        options.ShutdownTimeout = ShortLimit;

        await using var subscriber = await RunningSubscriber.StartAsync(options, new Jobs(failing: "poison"), new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison-1");
        await withheld.Task.WaitAsync(HangGuard);
        consumer.Deliver(2, "poison-2");
        await KafkaTestData.WaitUntilAsync(() => !broker.Published.IsEmpty, HangGuard);

        Assert.Equal("poison-2", Assert.Single(broker.Published).Body);
    }

    [Fact]
    public async Task ACopyTheBrokerCannotRoute_IsReportedAtOnce()
    {
        var tries = 0;
        var broker = new FakeBroker
        {
            OnPublish = (_, _) =>
            {
                Interlocked.Increment(ref tries);
                throw new PublishReturnException(1, "312 NO_ROUTE");
            }
        };
        var reported = NewSignal();
        var options = NewOptions(earlyAck: true);
        options.WorkerSubscriber.OnBackgroundFailure = _ =>
        {
            reported.TrySetResult();
            return ValueTask.CompletedTask;
        };

        await using var subscriber = await RunningSubscriber.StartAsync(options, new Jobs(failing: "poison"), new LevelLogger(), broker);
        (await broker.WaitForConsumerAsync(1)).Deliver(1, "poison");
        await reported.Task.WaitAsync(HangGuard);

        Assert.Equal(1, tries); // no binding appears by asking again
    }

    [Fact]
    public async Task AStop_WhileTheBrokerIsGone_RunsTheQueuedJobsInsteadOfWaitingForTheCopyOfAFailedOne()
    {
        // While the host runs a copy is worth PublishTimeout. In a stop the jobs queued behind it, which the
        // broker has forgotten as well, need that time.
        var broker = new FakeBroker { OnConnect = static (attempt, _) => attempt == 1 ? Task.CompletedTask : Never() };
        var options = NewOptions(earlyAck: true);
        options.ShutdownTimeout = ShortLimit;
        var jobs = new Jobs(failing: "poison", held: "poison");
        var logger = new LevelLogger();

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, logger, broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison");
        await KafkaTestData.WaitUntilAsync(() => jobs.Started.Contains("poison"), HangGuard);
        consumer.Deliver(2, "m2");
        consumer.Deliver(3, "m3");
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:3"), HangGuard);

        var stopping = subscriber.StopAsync();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("Draining RabbitMQ", StringComparison.Ordinal)), HangGuard);
        jobs.Release();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["m2", "m3"], jobs.Finished);
    }

    [Fact]
    public async Task AStopThatFindsTheBrokerSilent_TriesEachCopyOnce_AndReportsEveryQueuedJob()
    {
        // Red-on-old: the first copy spent all the time the drain keeps back for the jobs it did not get to, and
        // OnBackgroundFailure, then the only record, was not called for any of them.
        var tries = 0;
        var broker = new FakeBroker
        {
            OnPublish = (_, _) =>
            {
                Interlocked.Increment(ref tries);
                return Never();
            }
        };
        var reported = new ConcurrentQueue<ulong>();
        var options = NewOptions();
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(6)); // the last 1.5 s in reserve
        options.WorkerSubscriber.OnBackgroundFailure = context =>
        {
            reported.Enqueue(context.DeliveryTag);
            return ValueTask.CompletedTask;
        };
        var jobs = new Jobs(held: "m1");

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        for (ulong tag = 1; tag <= 4; tag++)
            consumer.Deliver(tag, $"m{tag}");
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:4"), HangGuard);

        await subscriber.StopAsync().WaitAsync(HangGuard); // m1 runs through all of it

        Assert.Equal([2UL, 3UL, 4UL], reported);
        Assert.Equal(3, tries); // side by side
        jobs.Release();
    }

    [Fact]
    public async Task AStopWithWorkLeft_ConnectsForTheCopiesBeforeItNeedsThem()
    {
        // At the end of the drain there is time for a copy, but on a slow line not for a new connection as well.
        var broker = new FakeBroker();
        var jobs = new Jobs(held: "m1");

        await using var subscriber = await RunningSubscriber.StartAsync(NewOptions(earlyAck: true), jobs, new LevelLogger(), broker);
        (await broker.WaitForConsumerAsync(1)).Deliver(1, "m1");
        await KafkaTestData.WaitUntilAsync(() => jobs.Started.Contains("m1"), HangGuard);
        Assert.Equal(1, broker.ConnectAttempts);

        var stopping = subscriber.StopAsync();
        await KafkaTestData.WaitUntilAsync(() => broker.ConnectAttempts == 2, HangGuard);
        jobs.Release();
        await stopping.WaitAsync(HangGuard);

        Assert.Empty(broker.Published);
    }

    [Fact]
    public async Task ABrokerThatIsBackBeforeTheStopEnds_StillGetsTheCopies()
    {
        // A connect that is refused costs no time, so it says nothing about the next copy.
        var away = false;
        var broker = new FakeBroker
        {
            OnConnect = (_, _) => Volatile.Read(ref away) ? throw new InvalidOperationException("connection refused") : Task.CompletedTask
        };
        var options = NewOptions(earlyAck: true);
        options.WorkerSubscriber.OnBackgroundFailure = _ =>
        {
            Volatile.Write(ref away, false); // after the first copy has failed, before the next job runs
            return ValueTask.CompletedTask;
        };
        var jobs = new Jobs(failing: "poison", held: "poison-1");

        await using var subscriber = await RunningSubscriber.StartAsync(options, jobs, new LevelLogger(), broker);
        var consumer = await broker.WaitForConsumerAsync(1);
        consumer.Deliver(1, "poison-1");
        await KafkaTestData.WaitUntilAsync(() => jobs.Started.Contains("poison-1"), HangGuard);
        consumer.Deliver(2, "poison-2");
        consumer.Deliver(3, "poison-3");
        await KafkaTestData.WaitUntilAsync(() => consumer.Events.Contains("ack:3"), HangGuard);

        Volatile.Write(ref away, true);
        var stopping = subscriber.StopAsync();
        await KafkaTestData.WaitUntilAsync(() => broker.ConnectAttempts == 2, HangGuard); // the drain has begun
        jobs.Release();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["poison-2", "poison-3"], broker.Published.Select(publish => publish.Body));
    }

    [Fact]
    public async Task AStop_WaitsNoLongerThanShutdownTimeoutForTheConnectionOfTheCopies()
    {
        var broker = new FakeBroker();
        var options = NewOptions(earlyAck: true);
        options.ShutdownTimeout = ShortLimit;

        await using var subscriber = await RunningSubscriber.StartAsync(options, new Jobs(failing: "poison"), new LevelLogger(), broker);
        (await broker.WaitForConsumerAsync(1)).Deliver(1, "poison");
        await KafkaTestData.WaitUntilAsync(() => !broker.Published.IsEmpty, HangGuard);
        foreach (var connection in broker.Connections)
            connection.CloseHangs = true;

        await subscriber.StopAsync().WaitAsync(HangGuard);

        await KafkaTestData.WaitUntilAsync(() => broker.Connections.All(connection => connection.Aborts == 1), HangGuard);
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>What <paramref name="work"/> ended with; a failed test when it is still pending, so that the guard's own timeout is not taken for its.</summary>
    private static async Task EndedAsync(Task work)
    {
        await Task.WhenAny(work, Task.Delay(HangGuard));
        Assert.True(work.IsCompleted, "still pending");
        await work;
    }

    private static Task Never() => new TaskCompletionSource().Task;

    private static RabbitMqWorkerTransport NewTransport(FakeBroker broker, Action<RabbitMqAsyncResponseOptions>? configure = null)
    {
        var options = NewOptions();
        configure?.Invoke(options);
        return new RabbitMqWorkerTransport(Options.Create(options), broker);
    }

    private static RabbitMqAsyncResponseOptions NewOptions(bool earlyAck = false)
    {
        var options = new RabbitMqAsyncResponseOptions
        {
            WorkerExchange = "worker.ex",
            WorkerQueue = "worker.q",
            WorkerRoutingKey = "worker.rk",
            DeadLetterExchange = "dlx",
            ParkQueue = "parked",
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };
        if (earlyAck)
            options.WorkerSubscriber.UseAckAfterEnqueue(1, 8);
        else
            options.WorkerSubscriber.MaxDeliveryAttempts = 2;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        return options;
    }

    private static WorkerJobEnvelope Job(string correlationId) => new()
    {
        CorrelationId = correlationId,
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Svc", MethodName = "Run", Params = [] }
    };

    /// <summary>The application behind the ingress: what it started and finished; the jobs of one name fail, and one waits to be released.</summary>
    private sealed class Jobs
    {
        private readonly ConcurrentQueue<string> _started = new();
        private readonly ConcurrentQueue<string> _finished = new();
        private readonly TaskCompletionSource _release = NewSignal();

        public Jobs(string? failing = null, string? held = null, Func<string, Task>? act = null)
        {
            var ingress = new Mock<IAsyncResponseIngress>();
            ingress
                .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
                .Returns<string>(async job =>
                {
                    _started.Enqueue(job);
                    if (job == held)
                        await _release.Task;
                    if (act is not null)
                        await act(job);
                    if (failing is not null && job.StartsWith(failing, StringComparison.Ordinal))
                        throw new InvalidOperationException("the job fails");
                    _finished.Enqueue(job);
                });
            Ingress = ingress.Object;
        }

        public IAsyncResponseIngress Ingress { get; }
        public string[] Started => [.. _started];
        public string[] Finished => [.. _finished];

        public void Release() => _release.TrySetResult();
    }

    private sealed class RunningSubscriber(RabbitMqWorkerSubscriber subscriber) : IAsyncDisposable
    {
        private Task? _stopping;

        public static async Task<RunningSubscriber> StartAsync(RabbitMqAsyncResponseOptions options, Jobs jobs, LevelLogger logger, FakeBroker broker)
        {
            var subscriber = new RabbitMqWorkerSubscriber(Options.Create(options), jobs.Ingress, logger.For<RabbitMqWorkerSubscriber>(), broker);
            await subscriber.StartAsync(CancellationToken.None);
            return new RunningSubscriber(subscriber);
        }

        public Task StopAsync() => _stopping ??= subscriber.StopAsync(CancellationToken.None);

        public async ValueTask DisposeAsync() => await StopAsync().WaitAsync(HangGuard);
    }

    internal sealed record Publish(string Exchange, string RoutingKey, BasicProperties Properties, string Body);

    /// <summary>
    /// A broker at the package's client seam. It hands out connections and channels, runs a consumer's
    /// deliveries the way the real adapter does, and answers publishes as the test decides. Closing a channel
    /// takes its consumer down with it.
    /// </summary>
    internal sealed class FakeBroker : IRabbitMqConnectionFactory
    {
        private readonly ConcurrentQueue<FakeConnection> _connections = new();
        private readonly ConcurrentQueue<FakeChannel> _consumers = new();
        private int _connectAttempts;

        /// <summary>What a connect attempt comes to, by its number and the caller's token; an open connection by default.</summary>
        public Func<int, CancellationToken, Task>? OnConnect { get; init; }

        /// <summary>What a publish comes to: a confirm when the task completes.</summary>
        public Func<FakeChannel, Publish, Task>? OnPublish { get; init; }

        public int ConnectAttempts => Volatile.Read(ref _connectAttempts);
        public FakeConnection[] Connections => [.. _connections];

        /// <summary>The channels something has consumed on, in order.</summary>
        public FakeChannel[] Consumers => [.. _consumers];

        /// <summary>The confirmed messages.</summary>
        public ConcurrentQueue<Publish> Published { get; } = new();

        private readonly List<(FakeConnection Connection, Publish Publish, TaskCompletionSource Confirmed)> _unread = [];
        private volatile bool _alarm;

        public bool Alarm => _alarm;

        /// <summary>What has been written during the alarm and not been read.</summary>
        public int Unread
        {
            get
            {
                lock (_unread)
                    return _unread.Count;
            }
        }

        /// <summary>A memory or disk alarm: the broker blocks every connection with its next publish and reads nothing more from it.</summary>
        public void BeginAlarm() => _alarm = true;

        /// <summary>The alarm is over: the broker unblocks its connections and takes everything that was written to them.</summary>
        public void EndAlarm()
        {
            _alarm = false;
            var unread = TakeUnread(static _ => true);
            foreach (var (_, publish, _) in unread)
                Published.Enqueue(publish);
            foreach (var connection in _connections)
                connection.Block.End();
            foreach (var (_, _, confirmed) in unread)
                confirmed.TrySetResult();
        }

        /// <summary>The broker comes back without the alarm, its connections (all but <paramref name="spared"/>) and what was written to them.</summary>
        public void EndAlarmByRestart(FakeConnection? spared = null)
        {
            _alarm = false;
            foreach (var connection in _connections)
            {
                if (connection != spared)
                    connection.Lose();
            }
        }

        internal Task LeaveUnread(FakeConnection connection, Publish publish)
        {
            var confirmed = NewSignal();
            lock (_unread)
                _unread.Add((connection, publish, confirmed));
            connection.Block.Begin();
            return confirmed.Task;
        }

        internal void Drop(FakeConnection connection)
        {
            foreach (var (_, _, confirmed) in TakeUnread(unread => unread == connection))
                confirmed.TrySetException(new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED")));
        }

        private List<(FakeConnection Connection, Publish Publish, TaskCompletionSource Confirmed)> TakeUnread(Predicate<FakeConnection> of)
        {
            lock (_unread)
            {
                var taken = _unread.FindAll(unread => of(unread.Connection));
                _unread.RemoveAll(unread => of(unread.Connection));
                return taken;
            }
        }

        public async Task<FakeChannel> WaitForConsumerAsync(int number)
        {
            await KafkaTestData.WaitUntilAsync(() => _consumers.Count >= number, HangGuard);
            return Consumers[number - 1];
        }

        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            var attempt = Interlocked.Increment(ref _connectAttempts);
            if (OnConnect is { } connect)
                await connect(attempt, cancellationToken);

            var connection = new FakeConnection(this);
            _connections.Enqueue(connection);
            return connection;
        }

        internal void Consuming(FakeChannel channel) => _consumers.Enqueue(channel);
    }

    internal sealed class FakeConnection(FakeBroker broker) : IRabbitMqConnection
    {
        private readonly ConcurrentQueue<FakeChannel> _channels = new();
        private int _aborts;
        private volatile bool _open = true;

        public bool IsOpen => _open;
        public RabbitMqBlock Block { get; } = new();
        public bool CloseHangs { get; set; }
        public int Aborts => Volatile.Read(ref _aborts);

        /// <summary>The connection drops, and its channels with it.</summary>
        public void Lose()
        {
            _open = false;
            foreach (var channel in _channels)
                channel.CloseByBroker(320, "CONNECTION_FORCED");
            broker.Drop(this);
            Block.End();
        }

        public Task<IRabbitMqChannel> CreateChannelAsync(bool publisherConfirmations = false, CancellationToken cancellationToken = default)
        {
            var channel = new FakeChannel(broker, this, publisherConfirmations);
            _channels.Enqueue(channel);
            return Task.FromResult<IRabbitMqChannel>(channel);
        }

        public Task CloseAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
        {
            if (CloseHangs)
                return Never();
            Lose();
            return Task.CompletedTask;
        }

        public Task AbortAsync()
        {
            Interlocked.Increment(ref _aborts);
            Lose();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Lose();
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class FakeChannel(FakeBroker broker, FakeConnection connection, bool confirms) : IRabbitMqChannel
    {
        private readonly TaskCompletionSource<string> _terminated = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentQueue<string> _events = new();
        private RabbitMqDeliveryPump? _pump;
        private volatile bool _open = true;

        public FakeConnection Connection => connection;
        public bool Confirms => confirms;
        public bool IsOpen => _open;

        /// <summary>The settlements that reached the broker, in order.</summary>
        public string[] Events => [.. _events];

        public void Deliver(ulong deliveryTag, string body, bool deadLetteredBefore = false)
        {
            var properties = new BasicProperties();
            if (deadLetteredBefore)
            {
                properties.Headers = new Dictionary<string, object?>
                {
                    ["x-death"] = new List<object?>
                    {
                        new Dictionary<string, object?> { ["count"] = 1L, ["queue"] = Encoding.UTF8.GetBytes("worker.q"), ["reason"] = Encoding.UTF8.GetBytes("rejected") }
                    }
                };
            }

            _pump!.Enqueue(new RabbitMqDelivery("tag", deliveryTag, false, "worker.ex", "worker.rk", properties, Encoding.UTF8.GetBytes(body), _pump.Revoked)
            {
                Source = _pump
            });
        }

        /// <summary>The channel is closed under whoever uses it, as RabbitMQ does for a refused publish. Returns the reason it gives.</summary>
        public ShutdownEventArgs CloseByBroker(ushort replyCode, string replyText)
        {
            _open = false;
            _pump?.Revoke();
            _terminated.TrySetResult($"the channel shut down ({replyCode} {replyText})");
            return new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText);
        }

        public Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default)
        {
            _pump = new RabbitMqDeliveryPump(handler);
            broker.Consuming(this);
            return Task.FromResult(new RabbitMqConsumer("tag", _terminated.Task) { HandlersDone = _pump.Completion });
        }

        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
        {
            _pump?.Complete();
            _terminated.TrySetResult("this process canceled the consumer");
            return Task.CompletedTask;
        }

        public async ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        {
            var publish = new Publish(exchange, routingKey, properties, Encoding.UTF8.GetString(body.Span));
            if (broker.Alarm)
            {
                await broker.LeaveUnread(connection, publish).WaitAsync(cancellationToken);
                return;
            }

            if (broker.OnPublish is { } answer)
                await answer(this, publish).WaitAsync(cancellationToken); // as the client: the token ends the wait for the confirm
            broker.Published.Enqueue(publish);
        }

        public ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default) => Settle($"ack:{deliveryTag}");

        public ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
            => Settle($"{(requeue ? "requeue" : "reject")}:{deliveryTag}");

        private ValueTask Settle(string settlement)
        {
            if (!_open)
                throw new InvalidOperationException("Already closed");
            _events.Enqueue(settlement);
            return ValueTask.CompletedTask;
        }

        public Task CloseAsync(CancellationToken cancellationToken = default)
        {
            CloseByBroker(200, "closed by this side");
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            CloseByBroker(200, "closed by this side");
            return ValueTask.CompletedTask;
        }

        public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }
}
