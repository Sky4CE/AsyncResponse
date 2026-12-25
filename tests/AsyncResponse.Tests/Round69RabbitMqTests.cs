using System.Collections.Concurrent;
using System.Text;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 regressions of the RabbitMQ consumer side: what counts as a delivery attempt on classic and
/// on quorum queues, the jobs of a queue that is deleted under its consumer, what OnBackgroundFailure is
/// told, and the names that two deployments on one virtual host must not share.
/// </summary>
public sealed class Round69RabbitMqTests
{
    /// <summary>Hang guard: nothing here is expected to take this long.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private const string Queue = "worker.q";

    // ---------------------------------------------------------------- delivery attempts

    [Theory]
    // A classic queue only says "delivered before": a second delivery is all a cap can see, until the
    // dead-letter cycle does the counting (the requeue before the first dead-lettering is not in x-death).
    [InlineData(QueueKind.Classic, false, 2, 2)]
    [InlineData(QueueKind.Classic, false, 5, 2)]
    [InlineData(QueueKind.Classic, true, 2, 3)]
    [InlineData(QueueKind.Classic, true, 5, 6)]
    // A quorum queue counts every delivery.
    [InlineData(QueueKind.Quorum313, false, 2, 2)]
    [InlineData(QueueKind.Quorum313, false, 5, 5)]
    [InlineData(QueueKind.Quorum42, false, 5, 5)]
    [InlineData(QueueKind.Quorum43, false, 5, 5)]
    // With a retry cycle a failed job enters the cycle at its second delivery on every queue, so that the
    // cycle spaces its attempts. RabbitMQ 4 carries the count through the dead-letter exchange.
    [InlineData(QueueKind.Quorum313, true, 5, 6)]
    [InlineData(QueueKind.Quorum42, true, 2, 2)]
    [InlineData(QueueKind.Quorum42, true, 5, 5)]
    [InlineData(QueueKind.Quorum43, true, 5, 5)]
    public async Task AFailingJob_IsGivenUpOnceItsAttemptsAreUsedUp(QueueKind kind, bool retryCycle, int cap, int expectedRuns)
    {
        var message = new SimulatedMessage(kind, retryCycle);

        var runs = await DeliverUntilGoneAsync(message, cap, processDies: false);

        Assert.Equal(expectedRuns, runs);
    }

    [Theory]
    [InlineData(QueueKind.Classic, 6)]
    [InlineData(QueueKind.Quorum313, 9)]
    [InlineData(QueueKind.Quorum42, 8)]
    [InlineData(QueueKind.Quorum43, 8)]
    public async Task AFailingJobInARetryCycleWithoutAParkQueue_RunsUpToTwiceItsCap(QueueKind kind, int expectedRuns)
    {
        // Nothing tells the transport that the dead-letter exchange leads back, so a quorum queue first gives the
        // job all its attempts as requeues. The queue does not send that count along. Documented, with the advice
        // to set ParkQueue.
        var message = new SimulatedMessage(kind, retryCycle: true);

        var runs = await DeliverUntilGoneAsync(
            message,
            cap: 5,
            processDies: false,
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx", DeadLetterQueue = "dead" });

        Assert.Equal(expectedRuns, runs);
    }

    [Theory]
    [InlineData(QueueKind.Classic, false, 1, 1)]
    [InlineData(QueueKind.Quorum42, false, 1, 1)]
    // A quorum queue counts what it hands out, not what is started. Two returns more than the prefetch count (16) are proof
    // enough by themselves, fewer happen to healthy jobs; a higher cap is the application's word.
    [InlineData(QueueKind.Quorum313, false, 2, 18)]
    [InlineData(QueueKind.Quorum313, false, 20, 20)]
    [InlineData(QueueKind.Quorum42, false, 2, 18)]
    [InlineData(QueueKind.Quorum42, false, 20, 20)]
    [InlineData(QueueKind.Quorum43, false, 2, 18)]
    [InlineData(QueueKind.Quorum43, false, 20, 20)]
    [InlineData(QueueKind.Quorum313, true, 5, 36)] // the count starts again behind the dead-letter exchange
    [InlineData(QueueKind.Quorum42, true, 5, 18)]
    [InlineData(QueueKind.Quorum43, true, 5, 18)]
    public async Task AJobThatKillsItsProcess_IsGivenUpWithoutRunning_InTheEnd(QueueKind kind, bool retryCycle, int cap, int expectedRuns)
    {
        // Red-on-old: the pre-execution check only saw `redelivered`, which never says more than
        // "attempt 2", so with a cap of 2 or more the job ran again on every delivery, for ever.
        var message = new SimulatedMessage(kind, retryCycle);

        var runs = await DeliverUntilGoneAsync(message, cap, processDies: true);

        Assert.Equal(expectedRuns, runs);
    }

    [Fact]
    public async Task AJobThatKillsItsProcessOnItsLastAttempt_IsParkedByAClassicQueueToo()
    {
        // Red-on-old: with x-death present `redelivered` was not looked at, so its last attempt went on for ever.
        var message = new SimulatedMessage(QueueKind.Classic, retryCycle: true) { Deaths = 1 };

        var runs = await DeliverUntilGoneAsync(message, cap: 2, processDies: true);

        Assert.Equal(1, runs); // the dead-lettering it came with was the other attempt
    }

    [Theory]
    [InlineData(QueueKind.Quorum313, 2, 2)]
    [InlineData(QueueKind.Quorum42, 2, 9)]
    [InlineData(QueueKind.Quorum43, 3, 9)]
    [InlineData(QueueKind.Quorum42, 5, 9)]
    public async Task AJobSentBackBeforeItsTurn_StillRuns(QueueKind kind, int cap, int timesSentBack)
    {
        // Red-on-old: a rolling deploy returned a job that had waited behind others on two hosts, and the third
        // one gave it up as "attempt 3". It had never run, and without a dead-letter exchange it was gone.
        var message = new SimulatedMessage(kind, retryCycle: false);
        for (var time = 0; time < timesSentBack; time++)
            message.Settle(null);
        var channel = new RecordingChannel();
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap);

        await dispatcher.HandleAsync(message.NextDelivery(), channel, CancellationToken.None);

        Assert.Single(ran);
        Assert.Equal("ack", channel.LastSettlement);
    }

    [Fact]
    public async Task AJobReturnedTogetherWithOneThatKillsItsProcess_RunsOnWhateverConsumerItReaches()
    {
        // Red-on-old: the queue hands what it has got back to all consumers in turn. The one that did not receive
        // the job to blame gave up the first it did receive instead.
        var (first, second) = (new RecordingChannel(), new RecordingChannel());
        var ran = new ConcurrentQueue<ulong>();
        await using var one = NewDispatcher(delivery => Record(ran, delivery), first, cap: 2);
        await using var other = NewDispatcher(delivery => Record(ran, delivery), second, cap: 2);

        await one.HandleAsync(Counted(1, 2), first, CancellationToken.None); // two processes have died of this one
        await other.HandleAsync(Counted(2, 2), second, CancellationToken.None);

        Assert.Contains(2UL, ran);
        Assert.Equal("ack", second.LastSettlement);
    }

    [Theory]
    [InlineData(2, 17, true)]
    [InlineData(2, 18, false)]
    [InlineData(20, 19, true)]
    [InlineData(20, 20, false)]
    public async Task AQuorumQueuesOwnCount_SpeaksAgainstAJob_FromTwoReturnsMoreThanThePrefetchCountOn(int cap, int returned, bool runs)
    {
        var logger = new LevelLogger();
        var channel = new RecordingChannel();
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap, logger: logger);

        await dispatcher.HandleAsync(Counted(7, returned), channel, CancellationToken.None);

        Assert.Equal(runs ? 1 : 0, ran.Count);
        Assert.Equal(runs ? "ack" : "reject", channel.LastSettlement);
        if (!runs)
        {
            // Red-on-old: the line named only the delivery tag, which nobody can look up afterwards.
            var givenUp = Assert.Single(logger.Entries, entry => entry.Level >= LogLevel.Warning);
            Assert.Contains("id-7", givenUp.Message, StringComparison.Ordinal);
            Assert.Contains("c-7", givenUp.Message, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(1, 3)]
    [InlineData(2, 4)]
    public async Task ADeliveryAStoppingHostHandedBack_CostsAJobInTheRetryCycleNothing(int deaths, int cap)
    {
        // A classic queue marks it `redelivered`, started or not. The cycle counts the failures by itself.
        var channel = new RecordingChannel();
        await using var dispatcher = NewDispatcher(_ => throw new InvalidOperationException("the job fails"), channel, cap);

        await dispatcher.HandleAsync(NewDelivery(1, redelivered: true, headers: Deaths(Queue, "rejected", deaths)), channel, CancellationToken.None);

        Assert.Equal("reject", channel.LastSettlement); // once more round the cycle, as without the hand-back
        Assert.Empty(channel.Published); // not parked
    }

    [Theory]
    [InlineData(QueueKind.Classic)]
    [InlineData(QueueKind.Quorum313)]
    [InlineData(QueueKind.Quorum42)]
    [InlineData(QueueKind.Quorum43)]
    public async Task AJobAtItsCap_IsNotRunAgain_WhileItsParkKeepsFailing(QueueKind kind)
    {
        // Red-on-old: the failed park requeues the delivery, and with x-death present its `redelivered`
        // flag was not counted: the same last attempt, side effects included, on every retry of the park.
        var message = new SimulatedMessage(kind, retryCycle: true) { Deaths = 1 };
        var channel = new RecordingChannel { PublishFailure = new InvalidOperationException("312 NO_ROUTE") };
        var runs = 0;
        await using var dispatcher = NewDispatcher(
            _ =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("the job fails, after its side effects");
            },
            channel,
            cap: 2);

        for (var delivery = 1; delivery <= 5; delivery++)
        {
            await dispatcher.HandleAsync(message.NextDelivery((ulong)delivery), channel, CancellationToken.None).WaitAsync(HangGuard);
            message.Settle(channel.LastSettlement);
        }

        Assert.Equal(Enumerable.Repeat("requeue", 5), channel.Settlements.Select(settlement => settlement.Verb));
        // RabbitMQ 4 delivers it with `redelivered` set already, so there the park comes first.
        Assert.Equal(kind is QueueKind.Quorum42 or QueueKind.Quorum43 ? 0 : 1, runs);
    }

    [Fact]
    public async Task AJobWhosePostponedParkFails_IsNotTakenForOneBehindItself()
    {
        // Its park had to wait for the end of an alarm, and the jobs behind it went on as behind any other that is
        // given up. When the park then fails the message comes back, close behind its own first delivery.
        var channel = new RecordingChannel();
        channel.PublishFailures.Enqueue(new RabbitMqBlockedException("held back", Task.CompletedTask));
        channel.PublishFailures.Enqueue(new InvalidOperationException("312 NO_ROUTE"));
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap: 2);
        var pump = new RabbitMqDeliveryPump(delivery => dispatcher.HandleAsync(delivery, channel, CancellationToken.None));

        pump.Enqueue(UsedUp(1));
        await KafkaTestData.WaitUntilAsync(() => channel.LastSettlement == "requeue", HangGuard);
        pump.Enqueue(UsedUp(2));
        await KafkaTestData.WaitUntilAsync(() => channel.LastSettlement == "ack", HangGuard);

        Assert.Empty(ran);
        Assert.Equal("parked", Assert.Single(channel.Published).RoutingKey);

        RabbitMqDelivery UsedUp(ulong tag)
            => NewDelivery(tag, redelivered: true, headers: Deaths(Queue, "rejected", 1)) with { Source = pump };
    }

    [Fact]
    public async Task AJobThatThrowsAnOldAlarmAgain_IsExcusedOnlyOnce()
    {
        // A memoized task fails with the same exception on every run. Excused each time, the job would run for ever,
        // at full speed and never counted. The run the alarm did hit is excused also when it has just ended.
        RabbitMqBlockedException? memoized = null;
        var channel = new RecordingChannel();
        var runs = 0;
        await using var dispatcher = NewDispatcher(
            _ =>
            {
                Interlocked.Increment(ref runs);
                memoized ??= new RabbitMqBlockedException("held back", Task.CompletedTask);
                throw new InvalidOperationException("the step failed", memoized);
            },
            channel,
            cap: 2);
        var pump = new RabbitMqDeliveryPump(delivery => dispatcher.HandleAsync(delivery, channel, CancellationToken.None));

        pump.Enqueue(NewDelivery(1) with { Source = pump });
        await KafkaTestData.WaitUntilAsync(() => channel.LastSettlement is not null, HangGuard);

        Assert.Equal(2, runs);
        Assert.Equal([(1UL, "requeue")], channel.Settlements);
    }

    [Theory]
    [InlineData("producer.delay", "expired", 1, false)] // the one attempt it has, then dropped as documented
    [InlineData("producer.delay", "expired", 2, true)]
    [InlineData("producer.delay", "expired", 3, true)]
    [InlineData("upstream", "rejected", 2, true)]
    [InlineData(Queue, "expired", 2, true)] // waited past a message TTL here: nobody was given it
    [InlineData(Queue, "maxlen", 2, true)]
    public async Task ADeathThatWasNoDeliveryOfThisQueue_IsNoAttempt(string queue, string reason, int cap, bool retried)
    {
        // Red-on-old: any x-death entry counted. A message a producer had delayed through a TTL queue
        // arrived as "attempt 2": never run under a cap of 1, dropped at its first failure above.
        var channel = new RecordingChannel();
        var runs = 0;
        await using var dispatcher = NewDispatcher(
            _ =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("a transient failure");
            },
            channel,
            cap,
            new RabbitMqAsyncResponseOptions());

        await dispatcher.HandleAsync(NewDelivery(1, headers: Deaths(queue, reason, 1)), channel, CancellationToken.None);

        Assert.Equal(1, runs);
        Assert.Equal([retried ? "requeue" : "reject"], channel.Settlements.Select(settlement => settlement.Verb));
    }

    [Fact]
    public async Task JobsPrefetchedBehindAJobThatIsGivenUp_StillRun()
    {
        // The first job has killed its process eighteen times. Each time the broker took back all sixteen deliveries
        // of the consumer and counted one for every one of them, although it only ever ran the first.
        var channel = new RecordingChannel();
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap: 2);

        for (ulong tag = 1; tag <= 16; tag++)
            await dispatcher.HandleAsync(Counted(tag, 18), channel, CancellationToken.None);

        Assert.Equal(Enumerable.Range(2, 15).Select(tag => (ulong)tag), ran);
        Assert.Equal((1UL, "reject"), channel.Settlements.First());
        Assert.All(channel.Settlements.Skip(1), settlement => Assert.Equal("ack", settlement.Verb));
    }

    [Theory]
    [InlineData("one prefetch further back")]
    [InlineData("a higher count")]
    [InlineData("a cap of one")]
    [InlineData("dead-lettered often enough")]
    public async Task AJobGivenUp_ExplainsNothingAbout(string next)
    {
        var channel = new RecordingChannel();
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap: next == "a cap of one" ? 1 : 2);
        await dispatcher.HandleAsync(Counted(1, 18), channel, CancellationToken.None);

        await dispatcher.HandleAsync(
            next switch
            {
                "one prefetch further back" => Counted(17, 18),
                "a higher count" => Counted(2, 19),
                "a cap of one" => Counted(2, 1),
                _ => NewDelivery(2, redelivered: true, headers: Deaths(Queue, "rejected", 2))
            },
            channel,
            CancellationToken.None);

        Assert.Empty(ran);
        Assert.NotEqual("requeue", channel.LastSettlement);
    }

    [Fact]
    public async Task ACountOnAMessageDeliveredForTheFirstTime_IsNotThisQueuesOwn()
    {
        // A copy somebody published with the headers it had read: the queue counts from its own first delivery.
        var channel = new RecordingChannel();
        var ran = new ConcurrentQueue<ulong>();
        await using var dispatcher = NewDispatcher(delivery => Record(ran, delivery), channel, cap: 2);

        await dispatcher.HandleAsync(
            NewDelivery(1, headers: new() { ["x-delivery-count"] = 9L, ["x-acquired-count"] = 9L }),
            channel,
            CancellationToken.None);

        Assert.Equal([1UL], ran);
        Assert.Equal("ack", channel.LastSettlement);
    }

    [Fact]
    public async Task AParkedCopy_LeavesTheCountsOfItsQueueBehind()
    {
        // Replayed with them, a copy would be taken for a message that has used up its attempts again.
        var channel = new RecordingChannel();
        await using var dispatcher = NewDispatcher(_ => Task.CompletedTask, channel, cap: 2);
        var headers = Deaths(Queue, "rejected", 2);
        headers["x-delivery-count"] = 3L;
        headers["x-acquired-count"] = 4L;
        headers["tenant"] = "a";

        await dispatcher.HandleAsync(NewDelivery(1, redelivered: true, headers: headers), channel, CancellationToken.None);

        var copy = Assert.Single(channel.Published);
        Assert.Equal("parked", copy.RoutingKey);
        Assert.Equal("a", copy.Properties.Headers!["tenant"]);
        Assert.DoesNotContain("x-delivery-count", copy.Properties.Headers.Keys);
        Assert.DoesNotContain("x-acquired-count", copy.Properties.Headers.Keys);
        Assert.Equal("ack", channel.LastSettlement);
    }

    /// <summary>
    /// Delivers <paramref name="message"/> as often as its queue does and returns how often the job ran. Each
    /// delivery meets a new dispatcher on a new channel, as after a restart. A process that dies settles
    /// nothing: its handler never returns.
    /// </summary>
    private static async Task<int> DeliverUntilGoneAsync(SimulatedMessage message, int cap, bool processDies, RabbitMqAsyncResponseOptions? options = null)
    {
        var runs = 0;
        for (var deliveries = 0; message.InQueue; deliveries++)
        {
            Assert.True(deliveries < 40, $"delivered {deliveries} times, ran {runs} times, and still in the queue");
            var channel = new RecordingChannel();
            var started = NewSignal();
            var dispatcher = NewDispatcher(
                _ =>
                {
                    Interlocked.Increment(ref runs);
                    started.TrySetResult();
                    return processDies ? new TaskCompletionSource().Task : throw new InvalidOperationException("the job fails");
                },
                channel,
                cap,
                options ?? (message.RetryCycle ? null : new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx" }));

            var handling = dispatcher.HandleAsync(message.NextDelivery(), channel, CancellationToken.None);
            await Task.WhenAny(handling, processDies ? started.Task : handling).WaitAsync(HangGuard);
            message.Settle(channel.LastSettlement);
        }

        return runs;
    }

    /// <summary>What the queue of a <see cref="SimulatedMessage"/> is and how it counts.</summary>
    public enum QueueKind
    {
        Classic,
        Quorum313,
        Quorum42,
        Quorum43
    }

    /// <summary>
    /// One message as RabbitMQ keeps it: what a settlement, a lost consumer and a trip through the dead-letter
    /// exchange do to the headers and the flag of its next delivery. After rabbit_fifo and rabbit_fifo_client
    /// of 3.13, 4.2 and 4.3. A classic queue only remembers that a message was delivered. A quorum queue counts
    /// its returns; from 4.0 it also counts the failed ones and hands that number on when it dead-letters the
    /// message, and until its next own return a message shows the number it came with. 4.3 shows both.
    /// </summary>
    private sealed class SimulatedMessage(QueueKind kind, bool retryCycle)
    {
        private readonly bool _handsFailuresOn = kind is QueueKind.Quorum42 or QueueKind.Quorum43;
        private long _returns;
        private long _failures;
        private long _deaths;

        public bool RetryCycle => retryCycle;
        public bool InQueue { get; private set; } = true;

        /// <summary>How often the queue has already dead-lettered it when the test begins.</summary>
        public long Deaths
        {
            init => _deaths = _failures = value;
        }

        public RabbitMqDelivery NextDelivery(ulong deliveryTag = 1)
        {
            var headers = _deaths > 0 ? Round69RabbitMqTests.Deaths(Queue, "rejected", _deaths) : new Dictionary<string, object?>();
            var count = _returns > 0 || !_handsFailuresOn ? _returns : _failures;
            if (count > 0 && kind is QueueKind.Quorum313 or QueueKind.Quorum42)
                headers["x-delivery-count"] = count;
            if (count > 0 && kind is QueueKind.Quorum43)
            {
                headers["x-acquired-count"] = count;
                if (_failures > 0)
                    headers["x-delivery-count"] = _failures;
            }

            return NewDelivery(deliveryTag, redelivered: count > 0, headers: headers);
        }

        /// <param name="settlement">What reached the broker; <c>null</c> when the consumer was lost instead.</param>
        public void Settle(string? settlement)
        {
            switch (settlement)
            {
                case "ack":
                    InQueue = false;
                    break;
                case "requeue":
                    _returns++;
                    break;
                case "reject":
                    _failures++;
                    _deaths++;
                    _returns = 0;
                    InQueue = retryCycle;
                    break;
                default:
                    _returns++;
                    _failures++;
                    break;
            }
        }
    }

    // ---------------------------------------------------------------- a queue deleted under its consumer

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task JobsReceivedFromADeletedQueue_AllRun_AlsoWhenTheirChannelDiesMeanwhile(bool earlyAck)
    {
        // Red-on-old: a lost channel dropped whatever still waited, with a Debug line that said the broker
        // redelivers it. From a deleted queue it redelivers nothing.
        var logger = new LevelLogger();
        var consumer = await DeletedQueueConsumer.StartAsync(logger, earlyAck);

        consumer.LoseChannel();
        consumer.Release();
        await consumer.Done.WaitAsync(HangGuard);
        await consumer.Dispatcher.DisposeAsync(); // early ACK: the drain runs what is queued

        Assert.Equal(["m1", "m2", "m3", "m4"], consumer.Started);
        Assert.DoesNotContain(logger.Entries, entry => entry.Level >= LogLevel.Warning); // no settlement was missed: there is none left
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AStop_NamesEveryJobOfADeletedQueueItDrops(bool earlyAck, bool channelDies)
    {
        // Red-on-old: they were left "for the broker to redeliver", without a line at any level.
        var logger = new LevelLogger();
        var consumer = await DeletedQueueConsumer.StartAsync(logger, earlyAck);
        if (channelDies)
            consumer.LoseChannel();

        consumer.Stop();
        await using (consumer.Dispatcher)
        {
            if (earlyAck)
                await consumer.Done.WaitAsync(HangGuard); // before m1 ends and makes room in the queue
            consumer.Release();
            await consumer.Done.WaitAsync(HangGuard);
        }

        // Early ACK has taken m2 into its own queue, so its drain runs it; the rest were never started.
        string[] ran = earlyAck ? ["m1", "m2"] : ["m1"];
        Assert.Equal(ran, consumer.Started);
        foreach (var job in new[] { "m1", "m2", "m3", "m4" })
        {
            Assert.Equal(ran.Contains(job) ? 0 : 1, logger.Entries.Count(entry => entry.Level == LogLevel.Error
                && entry.Message.Contains($"id-{job}", StringComparison.Ordinal)));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStop_ThatDoesNotWaitForTheRunningJob_NamesTheOnesBehindItAsWell(bool channelDies)
    {
        // They never get their turn: the process ends while the job in front of them still runs.
        var logger = new LevelLogger();
        var consumer = await DeletedQueueConsumer.StartAsync(logger, earlyAck: false, inFlightWait: TimeSpan.FromMilliseconds(50));
        if (channelDies)
            consumer.LoseChannel();

        consumer.Stop();
        await consumer.Dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);

        foreach (var job in new[] { "m1", "m2", "m3", "m4" })
            Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error && entry.Message.Contains($"id-{job}", StringComparison.Ordinal));
        consumer.Release();
        await consumer.Done.WaitAsync(HangGuard);
        Assert.Equal(["m1"], consumer.Started);
    }

    [Fact]
    public async Task AJobOfADeletedQueueThatFails_IsReportedAsLost()
    {
        // Red-on-old: requeued into a queue that does not exist, which the broker accepts without a word.
        var logger = new LevelLogger();
        var consumer = await DeletedQueueConsumer.StartAsync(logger, earlyAck: false, fails: "m1");

        consumer.Release();
        await consumer.Done.WaitAsync(HangGuard);
        await consumer.Dispatcher.DisposeAsync();

        Assert.Equal(["m1", "m2", "m3", "m4"], consumer.Started);
        var lost = Assert.Single(logger.Entries, entry => IsLoss(entry) && entry.Message.Contains("id-m1", StringComparison.Ordinal));
        Assert.Contains(Queue, lost.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(2, 0)] // its attempts are used up
    [InlineData(1, 1)] // the last one fails now
    public async Task AJobOfADeletedQueue_AtItsCap_IsParkedLikeAnyOther(int deaths, int expectedRuns)
    {
        // Red-on-old: one line said that it was lost. The park needs neither the deleted queue nor an exchange.
        var logger = new LevelLogger();
        var channel = new RecordingChannel();
        var runs = 0;
        await using var dispatcher = NewDispatcher(
            _ =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("the job fails");
            },
            channel,
            cap: 2,
            logger: logger);

        await dispatcher.HandleAsync(OnlyCopy(NewDelivery(1, headers: Deaths(Queue, "rejected", deaths))), channel, CancellationToken.None);

        Assert.Equal(expectedRuns, runs);
        var copy = Assert.Single(channel.Published);
        Assert.Equal(("", "parked"), (copy.Exchange, copy.RoutingKey));
        Assert.DoesNotContain(logger.Entries, IsLoss);
        Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error); // about the failure, or else about the end
    }

    [Theory]
    [InlineData(false)] // the attempts of a quorum queue are used up
    [InlineData(true)] // an ordinary failure; no queue is left to requeue it into
    public async Task AJobOfADeletedQueue_ThatWillNotRunAgain_LeavesADeadLetterCopy(bool failsNow)
    {
        // Red-on-old: lost with one line, although the application has a place for jobs that came to nothing.
        var logger = new LevelLogger();
        var channel = new RecordingChannel();
        await using var dispatcher = NewDispatcher(_ => throw new InvalidOperationException("the job fails"), channel, cap: 5, logger: logger);

        await dispatcher.HandleAsync(OnlyCopy(failsNow ? NewDelivery(1) : Counted(1, 18)), channel, CancellationToken.None);

        var copy = Assert.Single(channel.Published);
        Assert.Equal(("dlx", "rk"), (copy.Exchange, copy.RoutingKey));
        Assert.DoesNotContain(logger.Entries, IsLoss);
        Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error);
    }

    [Theory]
    [InlineData(true)] // the copy cannot be written
    [InlineData(false)] // there is no place for one
    public async Task AJobOfADeletedQueue_OfWhichNothingCanBeKept_IsReportedAsLost(bool hasDestination)
    {
        var logger = new LevelLogger();
        var channel = new RecordingChannel { PublishFailure = new InvalidOperationException("312 NO_ROUTE") };
        await using var dispatcher = NewDispatcher(
            _ => Task.CompletedTask,
            channel,
            cap: 2,
            hasDestination ? null : new RabbitMqAsyncResponseOptions(),
            logger);

        await dispatcher.HandleAsync(OnlyCopy(NewDelivery(1, headers: Deaths(Queue, "rejected", 2))), channel, CancellationToken.None);

        Assert.Single(logger.Entries, IsLoss);
        Assert.DoesNotContain(channel.Settlements, settlement => settlement.Verb == "requeue"); // into a queue that is gone
    }

    private static bool IsLoss((LogLevel Level, string Message, Exception? Exception) entry)
        => entry.Level == LogLevel.Error && entry.Message.Contains("is lost", StringComparison.Ordinal);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStop_ThatCutsOffAJobOfADeletedQueue_NamesIt(bool handedBack)
    {
        var logger = new LevelLogger();
        var channel = new RecordingChannel();
        var started = NewSignal();
        var release = NewSignal();
        await using var dispatcher = NewDispatcher(
            async _ =>
            {
                started.TrySetResult();
                await release.Task;
                throw new DurableFlowInterruptedException("Host is stopping; the wake-up is handed back.");
            },
            channel,
            cap: 0,
            logger: logger,
            inFlightWait: TimeSpan.FromMilliseconds(50));

        var handling = dispatcher.HandleAsync(OnlyCopy(NewDelivery(1)), channel, CancellationToken.None);
        await started.Task.WaitAsync(HangGuard);
        if (handedBack)
            release.TrySetResult();
        else
            await dispatcher.DisposeAsync();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Level == LogLevel.Error), HangGuard);

        Assert.Contains("message id id-1", Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error).Message, StringComparison.Ordinal);
        release.TrySetResult();
        await handling.WaitAsync(HangGuard);
    }

    /// <summary><paramref name="delivery"/> as it is once its queue has been deleted under the consumer.</summary>
    private static RabbitMqDelivery OnlyCopy(RabbitMqDelivery delivery)
    {
        var pump = new RabbitMqDeliveryPump(static _ => Task.CompletedTask);
        pump.CompleteWithOnlyCopies();
        return delivery with { Source = pump };
    }

    /// <summary>
    /// A consumer of the real channel adapter that has received four jobs and runs the first when its queue is
    /// deleted. Under early ACK, with one worker and room for one, m2 is queued and m3 waits for the slot.
    /// </summary>
    private sealed class DeletedQueueConsumer
    {
        private readonly Mock<IChannel> _client = new();
        private readonly TaskCompletionSource _release = NewSignal();
        private readonly ConcurrentQueue<string> _started = new();
        private readonly CancellationTokenSource _stopping = new();
        private IDisposable? _attachment;
        private bool _open = true;

        private DeletedQueueConsumer()
        {
        }

        public RabbitMqMessageDispatcher Dispatcher { get; private set; } = null!;
        public string[] Started => [.. _started];

        /// <summary>Everything received has been handled or dropped.</summary>
        public Task Done { get; private set; } = null!;

        public static async Task<DeletedQueueConsumer> StartAsync(LevelLogger logger, bool earlyAck, string? fails = null, TimeSpan? inFlightWait = null)
        {
            var started = new DeletedQueueConsumer();
            await started.RunAsync(logger, earlyAck, fails, inFlightWait);
            return started;
        }

        private async Task RunAsync(LevelLogger logger, bool earlyAck, string? fails, TimeSpan? inFlightWait)
        {
            AsyncEventingBasicConsumer? consumer = null;
            _client.SetupGet(c => c.IsOpen).Returns(() => Volatile.Read(ref _open));
            _client
                .Setup(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() => Volatile.Read(ref _open) ? ValueTask.CompletedTask : throw new InvalidOperationException("Already closed"));
            _client
                .Setup(c => c.BasicConsumeAsync(
                    It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(), It.IsAny<IAsyncBasicConsumer>(), It.IsAny<CancellationToken>()))
                .Callback((string _, bool _, string _, bool _, bool _, IDictionary<string, object?>? _, IAsyncBasicConsumer c, CancellationToken _)
                    => consumer = (AsyncEventingBasicConsumer)c)
                .ReturnsAsync("tag");
            var adapter = new RabbitMqChannelAdapter(_client.Object, TimeSpan.FromMinutes(30));
            var subscriber = new RabbitMqSubscriberOptions();
            if (earlyAck)
                subscriber.UseAckAfterEnqueue(1, 1);
            else if (inFlightWait is { } wait)
                subscriber.BackgroundDrainTimeout = wait;

            var firstStarted = NewSignal();
            Dispatcher = RabbitMqMessageDispatcher.Create(
                async (delivery, _) =>
                {
                    var job = Encoding.UTF8.GetString(delivery.Body.Span);
                    _started.Enqueue(job);
                    if (job == "m1")
                    {
                        firstStarted.TrySetResult();
                        await _release.Task;
                    }

                    if (job == fails)
                        throw new InvalidOperationException("the job fails");
                },
                new RabbitMqAsyncResponseOptions(),
                subscriber,
                logger,
                Queue,
                RabbitMqSubscriberRole.Worker);

            _attachment = Dispatcher.AttachChannel(adapter);
            var active = await adapter.BasicConsumeAsync(Queue, delivery => Dispatcher.HandleAsync(delivery, adapter, _stopping.Token));
            Done = active.HandlersDone;
            for (ulong tag = 1; tag <= 4; tag++)
            {
                await consumer!.HandleBasicDeliverAsync(
                    "tag", tag, redelivered: false, "ex", "rk", new BasicProperties { MessageId = $"id-m{tag}" }, Encoding.UTF8.GetBytes($"m{tag}"));
                if (tag == 1)
                    await firstStarted.Task.WaitAsync(HangGuard);
            }

            if (earlyAck)
                await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("is full; pausing", StringComparison.Ordinal)), HangGuard);
            await consumer!.HandleBasicCancelAsync("tag"); // the queue is gone; the channel stays open
        }

        public void Release() => _release.TrySetResult();

        public void Stop() => _stopping.Cancel();

        /// <summary>The connection drops, and the subscriber gives this attempt up.</summary>
        public void LoseChannel()
        {
            Volatile.Write(ref _open, false);
            _client.Raise(c => c.ChannelShutdownAsync += null, _client.Object, new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED"));
            _attachment!.Dispose();
        }
    }

    // ---------------------------------------------------------------- the failure report

    [Fact]
    public async Task OnBackgroundFailure_IsGivenTheWholeMessage()
    {
        // Red-on-old: the context named the queue and the delivery tag. The broker has forgotten the job by
        // then, so nothing the callback could write down was enough to run it again.
        var memory = Encoding.UTF8.GetBytes("the job");
        var reported = new TaskCompletionSource<RabbitMqBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        AsyncEventingBasicConsumer? consumer = null;
        var client = new Mock<IChannel>();
        client.SetupGet(c => c.IsOpen).Returns(true);
        client
            .Setup(c => c.BasicConsumeAsync(
                It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(), It.IsAny<IAsyncBasicConsumer>(), It.IsAny<CancellationToken>()))
            .Callback((string _, bool _, string _, bool _, bool _, IDictionary<string, object?>? _, IAsyncBasicConsumer c, CancellationToken _)
                => consumer = (AsyncEventingBasicConsumer)c)
            .ReturnsAsync("tag");
        var adapter = new RabbitMqChannelAdapter(client.Object);
        var release = NewSignal();
        var subscriber = new RabbitMqSubscriberOptions
        {
            OnBackgroundFailure = context =>
            {
                reported.TrySetResult(context);
                return ValueTask.CompletedTask;
            }
        }.UseAckAfterEnqueue(1, 8);
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            async (_, _) =>
            {
                await release.Task;
                throw new InvalidOperationException("the job fails");
            },
            new RabbitMqAsyncResponseOptions(),
            subscriber,
            new LevelLogger(),
            Queue,
            RabbitMqSubscriberRole.Worker);
        await adapter.BasicConsumeAsync(Queue, delivery => dispatcher.HandleAsync(delivery, adapter, CancellationToken.None));

        await consumer!.HandleBasicDeliverAsync(
            "tag",
            7,
            redelivered: false,
            "ex",
            "rk",
            new BasicProperties { MessageId = "id-7", CorrelationId = "c-7", ContentType = "application/json", Headers = new Dictionary<string, object?> { ["tenant"] = "a" } },
            memory);
        Array.Clear(memory); // the client takes the body's memory back as soon as its callback has returned
        release.TrySetResult();
        var failure = await reported.Task.WaitAsync(HangGuard);

        Assert.Equal("the job", Encoding.UTF8.GetString(failure.Body.Span));
        Assert.Equal("a", failure.Headers["tenant"]);
        Assert.Equal("id-7", failure.BasicProperties.MessageId);
        Assert.Equal("c-7", failure.BasicProperties.CorrelationId);
        Assert.Equal("application/json", failure.BasicProperties.ContentType);
    }

    // ---------------------------------------------------------------- names of a deployment

    [Theory]
    [InlineData("orders-prod", null, null, true)]
    [InlineData("orders-prod", "orders-prod", null, false)] // a key or an exchange of its own is enough
    [InlineData("orders-prod", null, "orders-prod", false)]
    [InlineData("orders-prod", "orders-prod", "orders-prod", false)]
    [InlineData(null, null, null, false)]
    public async Task AQueueOfItsOwn_OnTheDefaultExchangeAndRoutingKey_IsPointedOutAtStart(string? queue, string? exchange, string? routingKey, bool warns)
    {
        // Red-on-old: nothing said that a second deployment with another queue on the same defaults gets a
        // copy of every message, so that both run every job.
        var options = new RabbitMqAsyncResponseOptions();
        options.WorkerQueue = queue ?? options.WorkerQueue;
        options.WorkerExchange = exchange ?? options.WorkerExchange;
        options.WorkerRoutingKey = routingKey ?? options.WorkerRoutingKey;
        options.ResponseQueue = queue is null ? options.ResponseQueue : $"{queue}-response";
        options.ResponseExchange = exchange is null ? options.ResponseExchange : $"{exchange}-response";
        options.ResponseRoutingKey = routingKey is null ? options.ResponseRoutingKey : $"{routingKey}-response";
        var logger = new LevelLogger();
        var ingress = Mock.Of<IAsyncResponseIngress>();
        var broker = new Mock<IRabbitMqConnectionFactory>();
        broker.Setup(factory => factory.CreateConnectionAsync(It.IsAny<CancellationToken>())).Returns(new TaskCompletionSource<IRabbitMqConnection>().Task);
        IHostedService[] subscribers =
        [
            new RabbitMqWorkerSubscriber(Options.Create(options), ingress, logger.For<RabbitMqWorkerSubscriber>(), broker.Object),
            new RabbitMqResponseIngressSubscriber(Options.Create(options), ingress, logger.For<RabbitMqResponseIngressSubscriber>(), broker.Object)
        ];

        foreach (var subscriber in subscribers)
            await subscriber.StartAsync(CancellationToken.None);
        foreach (var subscriber in subscribers)
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        foreach (var option in new[] { nameof(options.WorkerExchange), nameof(options.ResponseExchange) })
        {
            Assert.Equal(warns ? 1 : 0, logger.Entries.Count(entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains(option, StringComparison.Ordinal)
                && entry.Message.Contains("orders-prod", StringComparison.Ordinal)));
        }
    }

    // ---------------------------------------------------------------- helpers

    internal static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static Task Record(ConcurrentQueue<ulong> ran, RabbitMqDelivery delivery)
    {
        ran.Enqueue(delivery.DeliveryTag);
        return Task.CompletedTask;
    }

    /// <summary>A dispatcher in ack-after-handler mode; by default with a dead-letter exchange and a park queue, the settings of a retry cycle.</summary>
    private static RabbitMqMessageDispatcher NewDispatcher(
        Func<RabbitMqDelivery, Task> handler,
        RecordingChannel channel,
        int cap,
        RabbitMqAsyncResponseOptions? options = null,
        LevelLogger? logger = null,
        TimeSpan? inFlightWait = null)
    {
        options ??= new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx", ParkQueue = "parked" };
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        return RabbitMqMessageDispatcher.Create(
            (delivery, _) => handler(delivery),
            options,
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = cap, BackgroundDrainTimeout = inFlightWait ?? HangGuard, RedeliveryDelay = TimeSpan.Zero },
            logger ?? new LevelLogger(),
            Queue,
            RabbitMqSubscriberRole.Worker,
            copies: channel);
    }

    /// <summary>A delivery the way a quorum queue marks one it has handed out <paramref name="count"/> times before.</summary>
    private static RabbitMqDelivery Counted(ulong deliveryTag, long count)
        => NewDelivery(deliveryTag, redelivered: true, headers: new() { ["x-delivery-count"] = count });

    /// <summary>An <c>x-death</c> header as it arrives: text as UTF-8 bytes.</summary>
    private static Dictionary<string, object?> Deaths(string queue, string reason, long count) => new()
    {
        ["x-death"] = new List<object?>
        {
            new Dictionary<string, object?>
            {
                ["count"] = count,
                ["exchange"] = Encoding.UTF8.GetBytes("ex"),
                ["queue"] = Encoding.UTF8.GetBytes(queue),
                ["reason"] = Encoding.UTF8.GetBytes(reason)
            }
        }
    };

    private static RabbitMqDelivery NewDelivery(ulong deliveryTag, bool redelivered = false, Dictionary<string, object?>? headers = null)
        => new(
            "consumer",
            deliveryTag,
            redelivered,
            "ex",
            "rk",
            new BasicProperties { MessageId = $"id-{deliveryTag}", CorrelationId = $"c-{deliveryTag}", Headers = headers },
            Encoding.UTF8.GetBytes($"m{deliveryTag}"),
            CancellationToken.None);

    /// <summary>An open channel that records what is settled on it, and stands in for the publisher of the copies.</summary>
    private sealed class RecordingChannel : IRabbitMqChannel, IRabbitMqCopyPublisher
    {
        public List<(ulong DeliveryTag, string Verb)> Settlements { get; } = [];
        public string? LastSettlement => Settlements.Count == 0 ? null : Settlements[^1].Verb;
        public List<(string Exchange, string RoutingKey, BasicProperties Properties)> Published { get; } = [];
        public Exception? PublishFailure { get; init; }

        /// <summary>What the next publishes fail with, one each.</summary>
        public ConcurrentQueue<Exception> PublishFailures { get; } = new();

        public bool IsOpen => true;

        public ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default) => Settle(deliveryTag, "ack");

        public ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
            => Settle(deliveryTag, requeue ? "requeue" : "reject");

        private ValueTask Settle(ulong deliveryTag, string verb)
        {
            Settlements.Add((deliveryTag, verb));
            return ValueTask.CompletedTask;
        }

        public ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        {
            if (PublishFailure is not null)
                throw PublishFailure;
            if (PublishFailures.TryDequeue(out var failure))
                throw failure;
            Published.Add((exchange, routingKey, properties));
            return ValueTask.CompletedTask;
        }

        Task IRabbitMqCopyPublisher.PublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, RabbitMqPublishKind kind, CancellationToken cancellationToken)
            => BasicPublishAsync(exchange, routingKey, properties, body, cancellationToken).AsTask();

        public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();
        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task CloseAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>Records each line with its level.</summary>
    internal sealed class LevelLogger : ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message, Exception? Exception)> _entries = new();

        public (LogLevel Level, string Message, Exception? Exception)[] Entries => [.. _entries];

        public ILogger<T> For<T>() => new Typed<T>(this);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _entries.Enqueue((logLevel, formatter(state, exception), exception));

        private sealed class Typed<T>(LevelLogger owner) : ILogger<T>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
                => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => owner.Log(logLevel, eventId, state, exception, formatter);
        }
    }
}
