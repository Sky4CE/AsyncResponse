using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka transport's dispatchers, producer and startup checks: which failures count as delivery
/// attempts, when a handler whose partition moved on stops, who creates the topics, and which client
/// settings startup refuses. The poll loop is in <see cref="Round69KafkaPollLoopTests"/>.
/// </summary>
public sealed class Round69KafkaTests
{
    private const string Topic = "workers";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------- a wake-up whose flow is alive on another replica ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWakeUpWhoseFlowStillRunsElsewhere_IsTriedAgainWithoutCounting(bool earlyAck)
    {
        // What a rebalance does to a long flow: the partition's new owner consumes the job that its live
        // lease holder is still executing. It is the run's only wake-up, however many looks find the flow alive.
        // The partition waits for the flow in any case, so a look a minute is enough.
        var clock = new VirtualTimeProvider();
        var began = clock.GetTimestamp();
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new LevelLogger();
        var reported = 0;
        var looks = 0;
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriberOptions = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2 });
        if (earlyAck)
            subscriberOptions.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        subscriberOptions.OnBackgroundFailure = _ =>
        {
            Interlocked.Increment(ref reported);
            return ValueTask.CompletedTask;
        };
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                if (Interlocked.Increment(ref looks) <= 6)
                    return Task.FromException(HeldByOwnJob());

                finished.TrySetResult(); // the flow has ended by now: the wake-up finds it terminal
                return Task.CompletedTask;
            },
            subscriberOptions,
            consumer,
            producer,
            logger: logger,
            clock: clock);

        var handling = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await Round70KafkaTests.AdvanceUntilAsync(clock, () => finished.Task.IsCompleted || producer.Publishes.Count > 0);
        await handling.WaitAsync(HangGuard);

        Assert.Empty(producer.Publishes);
        Assert.Equal(6 * KafkaMessageDispatcher.RunningFlowPause, clock.GetElapsedTime(began));
        var lines = logger.Entries.Where(entry => entry.Message.Contains("still running on another replica", StringComparison.Ordinal));
        Assert.Equal([LogLevel.Information, .. Enumerable.Repeat(LogLevel.Debug, 5)], lines.Select(entry => entry.Level));
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
        Assert.Equal(0, reported);
        Assert.DoesNotContain(logger.Entries, entry => entry.Level >= LogLevel.Warning); // a healthy flow raises no alarm
    }

    [Fact]
    public async Task ALeaseContentionWithoutProofOfALiveHolder_StillCounts()
    {
        // A store that reports no leases, or a skewed clock, throws the same type, and may do so for ever.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var looks = 0;
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref looks);
                return Task.FromException(new DurableFlowLeaseContendedException("flow-1", "the flow state store does not report leases"));
            },
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3 }),
            consumer,
            producer);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(3, looks);
        Assert.Equal("handler_failed_max_attempts", FakeKafkaProducerClient.Header(Assert.Single(producer.Publishes).Headers, "reason"));
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheFlowEngine_SaysWhetherTheLeaseIsHeldByThisSameJob(bool holderIsAlive)
    {
        // Alive: the lease is renewed under the job's own tag while this delivery waits. Not proven: it
        // never changes, and stays refused past its own expiry (a skewed clock looks like that).
        var clock = new VirtualTimeProvider();
        var transport = new DurableFlowContextTestSupport.RecordingTransport();
        await using var provider = DurableFlowContextTestSupport.BuildProvider(transport, clock);
        var options = provider.GetRequiredService<DurableFlowOptions>();
        var store = new HeldLeaseStore(
            provider.GetRequiredService<IFlowStateStore>(),
            FlowLeaseContention.NewLeaseId(FlowLeaseContention.JobTag("job-1")),
            clock,
            holderIsAlive ? options.ExecutionLeaseDuration : null);
        await store.TryCreateAsync("flow-1", DurableFlowContextTestSupport.State("flow-1"), TimeSpan.FromDays(1));
        var executor = new DurableFlowExecutor(
            new SingleStoreScopeFactory(provider, store),
            provider.GetRequiredService<IAsyncResponseBuilder>(),
            provider.GetRequiredService<IAsyncResponseSubscriber>(),
            recoverableSubscriber: null,
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            options,
            NullLogger<DurableFlowExecutor>.Instance,
            timeProvider: clock,
            workerTransport: transport);

        using var job = WorkerJobScope.Enter(new WorkerJobEnvelope
        {
            Call = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(target => target.ExecuteAsync("flow-1")),
            JobId = "job-1"
        });
        var look = executor.ExecuteAsync("flow-1");
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!look.IsCompleted)
        {
            hangGuard.Token.ThrowIfCancellationRequested();
            if (clock.NextTimerDueAt is null)
                await Task.Delay(1); // the wait's next timer is not armed yet
            else
                clock.Advance(TimeSpan.FromSeconds(1));
        }

        var contended = await Assert.ThrowsAsync<DurableFlowLeaseContendedException>(() => look);
        Assert.Equal(holderIsAlive, contended.IsHeldByOwnJob);
    }

    // ---------- a handler whose partition has moved on ----------

    [Fact]
    public async Task AHandlerTheGroupHasCommittedPast_IsNotRunAgain_AndItsMessageIsNotDeadLettered()
    {
        // The new owner of the partition finished the job, which is also the likeliest reason for the old
        // copy to fail: its work is already done.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new LevelLogger();
        var handler = new FailsAtFirst(offset: 10, failures: int.MaxValue);
        await using var dispatcher = CreateDispatcher(
            handler.HandleAsync,
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3, DetachHandlerAfter = TimeSpan.Zero }),
            consumer,
            producer,
            logger: logger);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await handler.Running.WaitAsync(HangGuard);

        consumer.Revoke(0); // to a member that settles @10 and commits; the partition comes back at @11
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 11), CancellationToken.None);
        await SettleUntilAsync(dispatcher, () => consumer.StoredOffsets.Count == 1);
        handler.Fail();
        await logger.WaitForAsync($"Orphaned Kafka handler for {Topic}[0]@10");

        Assert.Equal((1, 0), (handler.Runs, producer.Publishes.Count));
        Assert.Equal(11, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task AHandlerWhosePartitionWentToAnotherMember_IsNotRunAgain_AndTheCopyThatComesBackIs()
    {
        // That member runs the message itself, so every further attempt here is a duplicate. Should the
        // partition come back before it was settled there, the message is fetched again and starts afresh.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var producer = new FakeKafkaProducerClient();
        var logger = new LevelLogger();
        var handler = new FailsAtFirst(offset: 10);
        await using var dispatcher = CreateDispatcher(
            handler.HandleAsync,
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3, DetachHandlerAfter = TimeSpan.Zero }),
            librdkafka.Adapter,
            producer,
            logger: logger);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await handler.Running.WaitAsync(HangGuard);

        librdkafka.RevokeAll();
        librdkafka.Assign(1);
        Poll(librdkafka);
        dispatcher.SettleCompleted();
        handler.Fail();
        await SettleUntilAsync(dispatcher, () => !dispatcher.HasDetachedWork);
        await logger.WaitForAsync($"Orphaned Kafka handler for {Topic}[0]@10");

        Assert.Equal(1, handler.Runs);
        Assert.Empty(producer.Publishes);

        librdkafka.RevokeAll();
        librdkafka.Assign(0);
        Poll(librdkafka);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await SettleUntilAsync(dispatcher, () => librdkafka.StoredOffsets.Count == 1);

        Assert.Equal(2, handler.Runs);
        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));
        Assert.False(librdkafka.IsPaused(0));
        Assert.Empty(producer.Publishes);
    }

    [Fact]
    public async Task AHandlerWhosePartitionIsHandedStraightBack_KeepsItsRetries()
    {
        // The eager protocol revokes every partition in every rebalance and gives most of them back, so
        // a revoke alone must not cost a handler its attempts.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var producer = new FakeKafkaProducerClient();
        var handler = new FailsAtFirst(offset: 10);
        await using var dispatcher = CreateDispatcher(
            handler.HandleAsync,
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3, DetachHandlerAfter = TimeSpan.Zero }),
            librdkafka.Adapter,
            producer);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await handler.Running.WaitAsync(HangGuard);

        librdkafka.RevokeAll();
        Poll(librdkafka);
        dispatcher.SettleCompleted(); // the rebalance is under way: nobody has the partition yet
        librdkafka.Assign(0);
        Poll(librdkafka);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None); // fetched again, held behind the running one
        handler.Fail();
        await SettleUntilAsync(dispatcher, () => librdkafka.StoredOffsets.Count == 1);

        Assert.Equal(2, handler.Runs); // the failed attempt and its retry
        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));
        Assert.Empty(producer.Publishes);
    }

    [Fact]
    public async Task AHandlerAbandonedByAFaultTeardown_IsNotDeadLettered_WhenItFailsLater()
    {
        // Its message is redelivered to the rebuilt consumer: a copy in the dead-letter topic would be a
        // false alarm, and replaying it would run the job twice.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new LevelLogger();
        var handler = new FailsAtFirst(offset: 10);
        using var session = new CancellationTokenSource();
        await using var dispatcher = CreateDispatcher(
            handler.HandleAsync,
            new KafkaSubscriberOptions { MaxDeliveryAttempts = 1, DetachHandlerAfter = TimeSpan.Zero, FaultDrainTimeout = TimeSpan.Zero },
            consumer,
            producer,
            logger: logger);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), session.Token);
        await handler.Running.WaitAsync(HangGuard);

        await dispatcher.TeardownAfterFaultAsync();
        await session.CancelAsync();
        handler.Fail();
        await logger.WaitForAsync($"Abandoned Kafka handler for {Topic}[0]@10");

        Assert.Empty(producer.Publishes);
        Assert.Empty(consumer.StoredOffsets);
    }

    [Fact]
    public async Task ABurialThatKeepsFailing_EndsOnceAnotherMemberHasThePartition()
    {
        // That member consumes the message and buries it itself: once the dead-letter topic is back, the
        // copy from here would be a second one.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var producer = new FakeKafkaProducerClient { PublishException = new InvalidOperationException("dead-letter topic gone") };
        var logger = new LevelLogger();
        var options = KafkaTestData.NewOptions();
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"),
            new KafkaSubscriberOptions { MaxDeliveryAttempts = 1, DetachHandlerAfter = TimeSpan.Zero },
            librdkafka.Adapter,
            producer,
            options,
            logger);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => producer.PublishAttempts >= 2, HangGuard);

        librdkafka.RevokeAll();
        librdkafka.Assign(1);
        Poll(librdkafka);
        await SettleUntilAsync(dispatcher, () => !dispatcher.HasDetachedWork);
        await logger.WaitForAsync($"Orphaned Kafka handler for {Topic}[0]@10");
        producer.PublishException = null;

        Assert.Empty(producer.Publishes);
        Assert.Empty(librdkafka.StoredOffsets);
    }

    [Fact]
    public async Task AStoppingMember_GivesARebalanceItsTime_HoweverLateItComes()
    {
        // The default assignor takes every partition away in every rebalance and gives most of them straight
        // back. Counted from the beginning of the stop, the time to wait for that was over before a later
        // rebalance had even begun: the job was given up, and run again, although its partition had not moved.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var clock = new VirtualTimeProvider();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = CreateDispatcher(
            (_, _) => release.Task,
            new KafkaSubscriberOptions { DetachHandlerAfter = TimeSpan.Zero },
            librdkafka.Adapter,
            new FakeKafkaProducerClient(),
            clock: clock);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        dispatcher.BeginStop(CancellationToken.None);
        clock.Advance(TimeSpan.FromSeconds(20));

        librdkafka.RevokeAll();
        AssertItStays();
        clock.Advance(TimeSpan.FromMinutes(1)); // the rebalance waits for a member that is slow to answer
        AssertItStays();

        librdkafka.Assign(0);
        AssertItStays();
        clock.Advance(AwaitingKafkaMessageDispatcher.UndecidedPartitionWait - TimeSpan.FromMilliseconds(1));
        AssertItStays();

        // The first message says that nobody has settled the job meanwhile: it owns its partition again.
        dispatcher.ObserveUnsettled(KafkaTestData.Message(Topic, offset: 10, "job"));
        clock.Advance(TimeSpan.FromHours(1));
        AssertItStays();

        release.SetResult();
        await SettleUntilAsync(dispatcher, () => dispatcher.CanLeaveGroup);
        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));

        void AssertItStays()
        {
            Poll(librdkafka);
            dispatcher.SettleCompleted();
            Assert.False(dispatcher.CanLeaveGroup);
        }
    }

    [Fact]
    public async Task AStoppingMember_DoesNotWaitForEver_ForAPartitionThatStaysSilent()
    {
        // Only the partition's first message tells whether the job may still store its offset, and none
        // need ever come: the member that had it in between may have finished everything in it.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var clock = new VirtualTimeProvider();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = CreateDispatcher(
            (_, _) => release.Task,
            new KafkaSubscriberOptions { DetachHandlerAfter = TimeSpan.Zero },
            librdkafka.Adapter,
            new FakeKafkaProducerClient(),
            clock: clock);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        dispatcher.BeginStop(CancellationToken.None);

        for (var rebalance = 0; rebalance < 2; rebalance++) // the second one starts the time afresh
        {
            librdkafka.RevokeAll();
            librdkafka.Assign(0);
            Poll(librdkafka);
            dispatcher.SettleCompleted();
            clock.Advance(AwaitingKafkaMessageDispatcher.UndecidedPartitionWait - TimeSpan.FromMilliseconds(1));
            dispatcher.SettleCompleted();
            Assert.False(dispatcher.CanLeaveGroup);
        }

        clock.Advance(TimeSpan.FromMilliseconds(1));
        dispatcher.SettleCompleted();
        Assert.True(dispatcher.CanLeaveGroup);
        release.SetResult();
    }

    [Fact]
    public async Task AStoppingMember_DoesNotWaitForEver_ForARebalanceThatNeverEnds_OnceItsJobIsDone()
    {
        // Without a broker nobody ends the rebalance. While the job runs, that costs nothing, since the stop
        // waits for it anyway. After that only its offset is at stake, and the rest of the host's budget
        // belongs to the services that stop after this one.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var clock = new VirtualTimeProvider();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = CreateDispatcher(
            (_, _) => release.Task,
            new KafkaSubscriberOptions { DetachHandlerAfter = TimeSpan.Zero },
            librdkafka.Adapter,
            new FakeKafkaProducerClient(),
            clock: clock);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        dispatcher.BeginStop(CancellationToken.None);
        librdkafka.RevokeAll();
        Poll(librdkafka);
        dispatcher.SettleCompleted();
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.False(dispatcher.CanLeaveGroup);

        var finished = clock.GetTimestamp();
        release.SetResult();
        await SettleUntilAsync(dispatcher, () =>
        {
            clock.Advance(TimeSpan.FromMilliseconds(100));
            return dispatcher.CanLeaveGroup;
        });

        // Not at once either: the rebalance may be about to end, and give the finished job its partition back.
        Assert.True(clock.GetElapsedTime(finished) >= AwaitingKafkaMessageDispatcher.UndecidedPartitionWait);
        Assert.Empty(librdkafka.StoredOffsets);
    }

    // ---------- a response whose channel cannot tell yet who gets it ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseWhoseChannelCannotTellYetWhoGetsIt_IsKeptUntilItCan(bool earlyAck)
    {
        // For a while after an outage a channel cannot tell a waiter that is gone from one that is still on its
        // way back, 90 s on Redis and NATS. The transport's own attempts are over in a few seconds, so the
        // response was dead-lettered although its waiter would have taken it a moment later.
        await using var partition = new ResponsePartition(refuses: (_, elapsed) => elapsed < TimeSpan.FromSeconds(90), earlyAck);
        partition.Append("response");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("response") || !partition.DeadLetters.IsEmpty);

        Assert.Empty(partition.DeadLetters);
        Assert.InRange(partition.Taken["response"], TimeSpan.FromSeconds(90), TimeSpan.FromSeconds(105));
        Assert.Single(partition.Logger.Entries, entry => entry.Level >= LogLevel.Warning); // said once, not at every look
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseWhoseChannelNeverTells_CountsItsAttempts_OnceTheWaitForItIsOver(bool earlyAck)
    {
        // Something else is wrong then, and it must not go round for ever.
        await using var partition = new ResponsePartition(refuses: (_, _) => true, earlyAck);
        partition.Append("response");

        await partition.RunUntilAsync(() => !partition.DeadLetters.IsEmpty);

        var (at, attempts) = partition.DeadLetters["response"];
        Assert.InRange(at, KafkaMessageDispatcher.UnconfirmedResponseWait, KafkaMessageDispatcher.UnconfirmedResponseWait + TimeSpan.FromSeconds(30));
        Assert.Equal("2", attempts); // as configured
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ResponsesThatNobodyWaitsFor_DoNotHoldUpTheOneBehindThem(bool earlyAck)
    {
        // A response whose wait has long timed out is refused for as long as the channel cannot tell. Kept at the
        // head of its partition, it held up every response behind it, for waiters that are alive and well.
        await using var partition = new ResponsePartition(refuses: (id, _) => id != "live", earlyAck);
        partition.Append("lost-1", "lost-2", "live");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("live"));

        Assert.True(partition.Taken["live"] < TimeSpan.FromSeconds(30), $"taken after {partition.Taken["live"]}");
        Assert.Empty(partition.DeadLetters);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStateThatLasts_HoldsThePartitionUpOnce_WhereNothingCanBeWrittenToTheTopic(bool earlyAck)
    {
        // An application need not have the right to write to the topic it gets its responses from. Then a refused
        // one can only wait where it is. But every one of them waited for the whole time anew.
        await using var partition = new ResponsePartition(refuses: (id, _) => id != "live", earlyAck, readOnly: true);
        partition.Append("lost-1", "lost-2", "lost-3", "live");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("live"));

        Assert.InRange(
            partition.Taken["live"],
            KafkaMessageDispatcher.UnconfirmedResponseWait,
            KafkaMessageDispatcher.UnconfirmedResponseWait + TimeSpan.FromSeconds(60));
        Assert.All(partition.DeadLetters.Values, dead => Assert.Equal("2", dead.Attempts));
        Assert.Equal(["lost-1", "lost-2", "lost-3"], partition.DeadLetters.Keys.Order());

        // The answer to that does not change, and every such produce makes the shared producer start over.
        Assert.Equal(1, partition.RefusedCopies);
        Assert.Single(partition.Logger.Entries, entry => entry.Message.Contains("could not be put back", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheNextOutage_HasItsOwnTime_OnceTheChannelHasToldAgain(bool aRefusedOneWasTaken)
    {
        // Told by a response that is refused at first and then taken, or by a quiet period as long as the wait.
        var refusals = 0;
        await using var partition = new ResponsePartition(
            refuses: (id, _) => id != "late" || Interlocked.Increment(ref refusals) <= 4, // one look is four tries
            readOnly: true);
        partition.Append("lost-1");
        await partition.RunUntilAsync(() => partition.DeadLetters.ContainsKey("lost-1"));

        if (aRefusedOneWasTaken)
        {
            partition.Append("late");
            await partition.RunUntilAsync(() => partition.Taken.ContainsKey("late"));
        }
        else
        {
            partition.Clock.Advance(KafkaMessageDispatcher.UnconfirmedResponseWait);
        }

        var next = partition.Elapsed;
        partition.Append("lost-2");
        await partition.RunUntilAsync(() => partition.DeadLetters.ContainsKey("lost-2"));

        Assert.True(partition.DeadLetters["lost-2"].At - next >= KafkaMessageDispatcher.UnconfirmedResponseWait, $"dead-lettered after {partition.DeadLetters["lost-2"].At - next}");
    }

    [Fact]
    public async Task AResponseThatIsPutBack_IsTheSameRecord_AtTheEndOfItsOwnPartition()
    {
        // The partition by number: a responder may use another partitioner than this client, or no key, and the
        // responses of one correlation id belong together. Its failed attempts go with it.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var clock = new VirtualTimeProvider();
        var runs = 0;
        await using var dispatcher = CreateDispatcher(
            (_, _) => Task.FromException(Interlocked.Increment(ref runs) == 1 ? new InvalidOperationException("boom") : CannotTellYet()),
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 5 }),
            consumer,
            producer,
            clock: clock,
            role: KafkaSubscriberRole.ResponseIngress);
        KafkaTransportHeader[] headers = [KafkaTransportHeader.Utf8("correlationId", "corr"), new("trace", [0xFF, 0x00]), new("trace", null)];

        var handling = dispatcher.HandleAsync(new KafkaDelivery(Topic, 3, 10, "payload-json", "corr", headers, Key: "key"), CancellationToken.None);
        while (!handling.IsCompleted)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            else
                await Task.Delay(1);
        }

        await handling;
        var copy = Assert.Single(producer.Publishes);
        Assert.Equal((Topic, 3, "key", "payload-json"), (copy.Topic, copy.Partition, copy.Key, copy.Payload));
        Assert.Equal(headers, copy.Headers.SkipLast(1));
        var putBack = KafkaPutBackHeader.Read(copy.Headers)!.Value;
        Assert.Equal((1, "workers-group", clock.GetUtcNow()), (putBack.Attempts, putBack.ConsumerGroup, putBack.PutBackAt));
        Assert.Equal(clock.GetUtcNow() - KafkaMessageDispatcher.UnconfirmedResponseStay, putBack.RefusedSince);
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset); // settled: the partition goes on
    }

    [Fact]
    public async Task ACopyOfAnotherConsumerGroup_IsSettledUnhandled()
    {
        // That group and this one have both had the response itself. Two groups that put back each other's
        // copies would double their number every time.
        await using var partition = new ResponsePartition(refuses: (_, _) => true);
        partition.AppendCopy("theirs", refusedAgo: TimeSpan.FromSeconds(20), putBackAgo: TimeSpan.FromSeconds(10), group: "another-group");
        partition.AppendCopy("theirs, too", refusedAgo: TimeSpan.FromSeconds(20), putBackAgo: TimeSpan.FromSeconds(10), group: "another-group");

        await partition.RunUntilAsync(() => partition.Consumer.StoredOffsets.Count == 2);

        Assert.Equal(TimeSpan.Zero, partition.Elapsed);
        Assert.Equal(0, partition.Copies);
        Assert.Empty(partition.DeadLetters);

        // It cannot tell whether that is this group under a former name, so one of them is a warning.
        Assert.Single(partition.Logger.Entries, entry => entry.Level >= LogLevel.Warning);
    }

    [Theory]
    [InlineData(-3600, 240)] // the other replica's clock is an hour ahead
    [InlineData(200, 240)] // that may have been an outage, after which the channel needs a time of its own
    [InlineData(400, 80)]
    [InlineData(3600, 0)] // replayed long after
    public async Task ACopyFromAnotherReplica_GetsTheRestOfItsTime_AndNeverMoreThanAllOfIt(int refusedSecondsAgo, int secondsLeft)
    {
        await using var partition = new ResponsePartition(refuses: (_, _) => true);
        partition.AppendCopy("response", TimeSpan.FromSeconds(refusedSecondsAgo), putBackAgo: TimeSpan.FromSeconds(refusedSecondsAgo));

        await partition.RunUntilAsync(() => !partition.DeadLetters.IsEmpty);

        Assert.InRange(partition.DeadLetters["response"].At, TimeSpan.FromSeconds(secondsLeft), TimeSpan.FromSeconds(secondsLeft + 20));
        Assert.Equal("2", partition.DeadLetters["response"].Attempts);
        if (partition.LastCopy is { } copy)
            Assert.True(copy.RefusedSince < partition.Clock.GetUtcNow(), "passed on with a time that is still to come");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatGoesRoundInAnIdlePartition_IsWrittenEveryTenSecondsAtMost(bool earlyAck)
    {
        // There it comes up again as soon as it is written.
        await using var partition = new ResponsePartition(refuses: (_, elapsed) => elapsed < TimeSpan.FromSeconds(90), earlyAck);
        partition.Append("response");

        await partition.RunUntilAsync(() => partition.Taken.ContainsKey("response"));

        Assert.InRange(partition.Copies, 1, 9);
    }

    [Fact]
    public async Task AnEarlyAckStop_PutsARefusedResponseBackAtOnce()
    {
        // It is committed, so the drain is all this replica can give it. In the topic a live one takes it over,
        // where it would otherwise be dead-lettered when the drain is over.
        var producer = new FakeKafkaProducerClient();
        var clock = new VirtualTimeProvider();
        var reported = 0;
        var options = new KafkaSubscriberOptions().UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        options.OnBackgroundFailure = _ =>
        {
            Interlocked.Increment(ref reported);
            return ValueTask.CompletedTask;
        };
        var dispatcher = CreateDispatcher(
            (_, _) => Task.FromException(CannotTellYet()), options, new FakeKafkaConsumerClient(), producer, clock: clock, role: KafkaSubscriberRole.ResponseIngress);
        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt is not null, HangGuard); // it waits for the next look

        dispatcher.BeginStop(CancellationToken.None);
        var drain = dispatcher.DisposeAsync().AsTask();
        clock.Advance(KafkaMessageDispatcher.UnconfirmedResponsePause);
        await drain.WaitAsync(HangGuard);

        Assert.Equal(Topic, Assert.Single(producer.Publishes).Topic);
        Assert.Equal(0, reported);
    }

    [Theory]
    [InlineData("")]
    [InlineData("2026-12-23T18:00:00.0000000+00:00;2026-12-23T18:00:10.0000000+00:00;0")]
    [InlineData("yesterday;2026-12-23T18:00:10.0000000+00:00;0;group")]
    [InlineData("2026-12-23T18:00:00.0000000+00:00;2026-12-23T18:00:10.0000000+00:00;-1;group")]
    public void APutBackHeaderThatMakesNoSense_CountsAsNone(string value)
        => Assert.Null(KafkaPutBackHeader.Read([KafkaTransportHeader.Utf8(KafkaPutBackHeader.Key, value)]));

    [Fact]
    public void APutBackHeader_IsReadAsItWasWritten()
    {
        var written = new KafkaPutBackHeader(
            new DateTimeOffset(2026, 12, 23, 18, 0, 0, 123, TimeSpan.Zero), new DateTimeOffset(2026, 12, 23, 18, 0, 10, TimeSpan.Zero), Attempts: 3, "a;group;with;semicolons");

        Assert.Equal(written, KafkaPutBackHeader.Read([KafkaTransportHeader.Utf8("other", "x"), written.ToHeader()]));
    }

    [Fact]
    public async Task ADeadLetterCopy_DoesNotSayThatItWasPutBack()
    {
        // Replayed one day it is a new response, with all its time, for every group that reads the topic.
        var producer = new FakeKafkaProducerClient();
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"),
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 5 }),
            new FakeKafkaConsumerClient(),
            producer,
            role: KafkaSubscriberRole.ResponseIngress);
        var longAgo = DateTimeOffset.UtcNow.AddHours(-1);
        var copy = new KafkaPutBackHeader(longAgo, longAgo, Attempts: 3, "workers-group").ToHeader();

        await dispatcher.HandleAsync(new KafkaDelivery(Topic, 0, 10, "payload-json", "corr", [copy]), CancellationToken.None).WaitAsync(HangGuard);

        var dead = Assert.Single(producer.Publishes);
        Assert.Null(KafkaPutBackHeader.Read(dead.Headers));
        Assert.Equal("5", FakeKafkaProducerClient.Header(dead.Headers, "attempts")); // three before, two here
    }

    [Fact]
    public async Task AWorkerJobThatFailsForThatReason_StillCounts()
    {
        // A job that publishes a response itself is the application's own code: run again and again, it
        // would repeat everything it does before that.
        var producer = new FakeKafkaProducerClient();
        var runs = 0;
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                return Task.FromException(CannotTellYet());
            },
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2 }),
            new FakeKafkaConsumerClient(),
            producer);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(2, runs);
        Assert.Single(producer.Publishes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AResponseThatIsKept_GoesToThePartitionsNextOwner_AfterAStopOrARebalance(bool stop)
    {
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        var producer = new FakeKafkaProducerClient();
        var clock = new VirtualTimeProvider();
        var looks = 0;
        using var subscriberStop = new CancellationTokenSource();
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref looks);
                return Task.FromException(CannotTellYet());
            },
            FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2, DetachHandlerAfter = TimeSpan.Zero }),
            librdkafka.Adapter,
            producer,
            clock: clock,
            role: KafkaSubscriberRole.ResponseIngress);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), subscriberStop.Token);
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt is not null || producer.Publishes.Count > 0, HangGuard); // it waits for the next look

        if (stop)
        {
            await subscriberStop.CancelAsync();
        }
        else
        {
            librdkafka.RevokeAll();
            librdkafka.Assign(1);
            Poll(librdkafka);
            dispatcher.SettleCompleted();
            clock.Advance(TimeSpan.FromMinutes(1));
        }

        await SettleUntilAsync(dispatcher, () => !dispatcher.HasDetachedWork);
        Assert.Equal(1, looks);
        Assert.Empty(producer.Publishes);
        Assert.Empty(librdkafka.StoredOffsets);
    }

    // ---------- topics ----------

    [Fact]
    public async Task ThePublishThatComesFirst_HasTheWorkerTopicCreatedAsConfigured()
    {
        // The subscriber creates the topics in the background, and in a host that publishes while it is
        // starting not before that publish has returned. Left to the broker, the topic got the broker's
        // one partition and one replica, for good.
        var admin = new FakeKafkaAdminClient();
        var producer = new FakeKafkaProducerClient();
        await using var provider = BuildTransport(admin, producer, options => options.TopicReplicationFactor = 3);
        var transport = provider.GetRequiredService<IWorkerTransport>();

        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => transport.PublishAsync(NewJob()))).WaitAsync(HangGuard);
        await transport.PublishAsync(NewJob()).WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => admin.EnsureTopicsCalls.Count > 0, HangGuard);

        var created = Assert.Single(admin.EnsureTopicsCalls);
        Assert.Equal([Topic], created.Topics);
        Assert.Equal((8, (short)3), (created.NumPartitions, created.ReplicationFactor));
        Assert.Equal(5, producer.Publishes.Count);
    }

    [Fact]
    public async Task APublish_DoesNotWaitForTheAdminClient()
    {
        // Creating a topic needs a connection of its own and the controller, which an existing topic does
        // not. Waited for, and begun again by the next publish whenever its caller gave up first, that call
        // kept every job of an app with short time limits from going out.
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admin = new UnhelpfulAdmin((_, token) => answer.Task.WaitAsync(token));
        var producer = new FakeKafkaProducerClient();
        await using var provider = BuildTransport(admin, producer);
        var transport = provider.GetRequiredService<IWorkerTransport>();

        for (var publish = 1; publish <= 3; publish++)
        {
            using var caller = new CancellationTokenSource();
            await transport.PublishAsync(NewJob(), caller.Token).WaitAsync(HangGuard);
            await caller.CancelAsync();
            Assert.Equal(publish, producer.Publishes.Count);
        }

        await KafkaTestData.WaitUntilAsync(() => admin.Calls > 0, HangGuard);
        Assert.Equal(1, admin.Calls);
        answer.SetResult();
    }

    [Fact]
    public async Task ATopicThatCannotBeCreated_DoesNotKeepAPublishFromAnExistingOne()
    {
        // Creating topics may not be permitted while the topic is there.
        var admin = new UnhelpfulAdmin((_, _) => throw new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed)));
        var producer = new FakeKafkaProducerClient();
        await using var provider = BuildTransport(admin, producer);
        var transport = provider.GetRequiredService<IWorkerTransport>();

        await transport.PublishAsync(NewJob()).WaitAsync(HangGuard);
        await transport.PublishAsync(NewJob()).WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => admin.Calls > 0, HangGuard);

        Assert.Equal(2, producer.Publishes.Count);
        Assert.Equal(1, admin.Calls);
    }

    [Fact]
    public async Task PublishesThatFindTheirTopicMissing_HaveItCreatedAgain_OnceForAllOfThem()
    {
        // No broker answered when the process began, or the topic was deleted since. An app that only publishes
        // has no subscriber that would create it. The real client over librdkafka's mock cluster: having
        // found a topic missing, it refuses it until it looks again.
        using var cluster = new Round68KafkaTests.MockCluster();
        var bootstrapServers = cluster.TransportOptions().BootstrapServers;
        var admin = new UnhelpfulAdmin((call, _) =>
        {
            if (call == 1)
                throw new KafkaException(new Error(ErrorCode.Local_TimedOut));

            cluster.CreateTopic(Topic, partitions: 8);
            return Task.CompletedTask;
        });
        await using var provider = BuildTransport(admin, producer: null, options =>
        {
            options.BootstrapServers = bootstrapServers;
            options.OperationTimeout = TimeSpan.FromSeconds(1); // how long a produce waits for the topic to appear
        });
        var transport = provider.GetRequiredService<IWorkerTransport>();

        await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => transport.PublishAsync(NewJob()))).WaitAsync(HangGuard);

        Assert.Equal(2, admin.Calls);
        Assert.Equal(8, Describe(provider.GetRequiredService<IOptions<KafkaAsyncResponseTransportOptions>>().Value).Partitions.Count);
    }

    [Fact]
    public async Task APublishWhoseTopicIsMissingAndCannotBeCreated_SaysBoth()
    {
        var producer = new FakeKafkaProducerClient { PublishException = new KafkaException(new Error(ErrorCode.UnknownTopicOrPart)) };
        var admin = new UnhelpfulAdmin((_, _) => throw new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed)));
        await using var provider = BuildTransport(admin, producer);

        var refused = await Assert.ThrowsAsync<KafkaException>(
            () => provider.GetRequiredService<IWorkerTransport>().PublishAsync(NewJob()).WaitAsync(HangGuard));

        Assert.True(KafkaTransportRetry.IsMissingTopic(refused), $"{refused.Error.Code}");
        Assert.Contains($"'{Topic}'", refused.Message, StringComparison.Ordinal);
        Assert.Contains(new Error(ErrorCode.TopicAuthorizationFailed).Reason, refused.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadLetterTopicDeletedWhileTheAppRuns_IsCreatedAgain(bool earlyAck)
    {
        // The producer does not let the broker create topics, so nobody else would bring it back: the
        // message would hold its partition for good, or under early ACK be lost.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient { PublishException = new KafkaException(new Error(ErrorCode.Local_UnknownTopic)) };
        var subscriberOptions = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 });
        if (earlyAck)
            subscriberOptions.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        var created = 0;
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"),
            subscriberOptions,
            consumer,
            producer,
            createTopics: _ =>
            {
                Interlocked.Increment(ref created);
                producer.PublishException = null;
                return Task.CompletedTask;
            });

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => producer.Publishes.Count == 1, HangGuard);

        Assert.Equal(1, created);
        Assert.Equal(2, producer.PublishAttempts); // the client has waited for the topic already, so once is enough to know
        Assert.Equal("10", FakeKafkaProducerClient.Header(Assert.Single(producer.Publishes).Headers, "sourceOffset"));
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task ADeadLetterTopicCreatedAgain_IsFoundByTheRealClient_InTheSameBurial()
    {
        // The client refuses a topic it has found missing until it looks again, so how long the burial
        // waits after the creation has to match the client's own pace.
        using var cluster = new Round68KafkaTests.MockCluster();
        var options = cluster.TransportOptions();
        options.OperationTimeout = TimeSpan.FromSeconds(1);
        using var producer = new KafkaProducerClientAdapter(options);
        var consumer = new FakeKafkaConsumerClient();
        var logger = new LevelLogger();
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"),
            new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 },
            consumer,
            producer,
            options,
            logger,
            createTopics: _ =>
            {
                cluster.CreateTopic($"{Topic}.deadletter", partitions: 1);
                return Task.CompletedTask;
            });

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
        Assert.DoesNotContain(logger.Entries, entry => entry.Message.StartsWith("Failed to dead-letter", StringComparison.Ordinal));
    }

    [Fact]
    public async Task APublishToATopicNobodyHasCreated_IsRefused_AndDoesNotCreateIt()
    {
        // Over librdkafka's own mock cluster, which creates a missing topic when the client allows it, as
        // a broker with auto.create.topics.enable does.
        using var cluster = new Round68KafkaTests.MockCluster();
        var options = cluster.TransportOptions();
        options.OperationTimeout = TimeSpan.FromSeconds(1); // how long a produce waits for the topic to appear
        using var adapter = new KafkaProducerClientAdapter(options);

        var refused = await Assert.ThrowsAnyAsync<KafkaException>(() => PublishAsync(adapter));

        Assert.True(KafkaTransportRetry.IsMissingTopic(refused), $"{refused.Error.Code}");
        Assert.Contains($"'{Topic}'", refused.Message, StringComparison.Ordinal); // the client's own text names no topic
        Assert.Equal(ErrorCode.UnknownTopicOrPart, Describe(options).Error.Code);
    }

    [Fact]
    public async Task APublishBeforeTheTopicExists_WaitsForIt_AndLeavesItsPartitionsAlone()
    {
        using var cluster = new Round68KafkaTests.MockCluster();
        var options = cluster.TransportOptions();
        using var adapter = new KafkaProducerClientAdapter(options);

        var publishing = PublishAsync(adapter);
        cluster.CreateTopic(Topic, partitions: 8);
        await publishing;

        Assert.Equal(8, Describe(options).Partitions.Count);
    }

    [Fact]
    public async Task TheRealClient_WritesToThePartitionItIsTold_WhateverTheKey()
    {
        using var cluster = new Round68KafkaTests.MockCluster();
        cluster.CreateTopic(Topic, partitions: 8);
        using var adapter = new KafkaProducerClientAdapter(cluster.TransportOptions());

        for (var partition = 0; partition < 8; partition++)
        {
            var written = await adapter.PublishAsync(Topic, "one key", [1], [], CancellationToken.None, partition).WaitAsync(HangGuard);
            Assert.Equal(partition, written.Partition);
        }
    }

    // ---------- settings that switch commits or confirmations off ----------

    [Theory]
    [InlineData("enable.auto.commit", "false")]
    [InlineData("enable.auto.commit", "0")]
    [InlineData("auto.commit.interval.ms", "0")]
    [InlineData("enable.auto.offset.store", "true")]
    public async Task StartupRefuses_AConsumerSettingThatBreaksTheOffsets(string setting, string value)
    {
        using var subscriber = CreateSubscriber(options => options.ConfigureConsumer = config => config.Set(setting, value));

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(KafkaAsyncResponseTransportOptions.ConfigureConsumer), refused.Message, StringComparison.Ordinal);
        Assert.Contains(setting, refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StartupRefuses_AClearedOffsetStoreSetting_BecauseTheClientsDefaultIsOn()
    {
        using var subscriber = CreateSubscriber(options => options.ConfigureConsumer = config => config.EnableAutoOffsetStore = null);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains("enable.auto.offset.store", refused.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("dotnet.producer.enable.delivery.reports", "False")]
    [InlineData("dotnet.producer.enable.background.poll", "False")]
    [InlineData("acks", "0")]
    [InlineData("request.required.acks", "0")]
    public async Task StartupAndPublishRefuse_AProducerSettingThatSwitchesConfirmationsOff(string setting, string value)
    {
        // Without a confirmation a publish, and a dead-letter copy, counts as written the moment the
        // client has it, and the message's offset is stored on the strength of that.
        void Configure(KafkaAsyncResponseTransportOptions options) => options.ConfigureProducer = config =>
        {
            config.EnableIdempotence = false; // the client itself refuses acks=0 beside it
            config.Set(setting, value);
        };
        using var subscriber = CreateSubscriber(Configure);

        var atStartup = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(KafkaAsyncResponseTransportOptions.ConfigureProducer), atStartup.Message, StringComparison.Ordinal);
        Assert.Contains(setting, atStartup.Message, StringComparison.Ordinal);

        // A transport built by hand has no subscriber whose start would check it.
        var options = KafkaTestData.NewOptions();
        Configure(options);
        using var adapter = new KafkaProducerClientAdapter(options);
        var atPublish = await Assert.ThrowsAsync<InvalidOperationException>(() => PublishAsync(adapter));
        Assert.Contains(setting, atPublish.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StartupAccepts_TheSameSettingsSpelledOut_AndAProducerHookThatFailsForNow()
    {
        // Every one of these started before. A hook that reads a secret may fail once; the first publish
        // calls it again and reports it.
        using var subscriber = CreateSubscriber(options =>
        {
            options.ConfigureConsumer = config =>
            {
                config.Set("enable.auto.commit", "1");
                config.Set("enable.auto.offset.store", "f");
                config.AutoCommitIntervalMs = 1;
            };
            options.ConfigureProducer = _ => throw new InvalidOperationException("the secret store is not up yet");
        });

        await subscriber.StartAsync(CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);
    }

    // ---------- helpers ----------

    private static DurableFlowLeaseContendedException HeldByOwnJob()
        => new("flow-1", "the lease is held by a live execution of this same worker job") { IsHeldByOwnJob = true };

    internal static RecoveryStateUnconfirmedException CannotTellYet()
        => new("corr", new InvalidOperationException("the connection was away until moments ago"));

    /// <summary>
    /// One partition of the response topic behind the response subscriber's dispatcher and the real ingress, on
    /// virtual time. It hands responses out as Kafka does, strictly in order, and what the dispatcher writes to
    /// the topic comes last. The channel refuses what the test says, with "cannot tell yet" unless the test has
    /// another error for it; every response has two attempts.
    /// </summary>
    internal sealed class ResponsePartition : IKafkaProducerClient, IRawAsyncResponsePublisher, IAsyncResponsePublisher, IAsyncDisposable
    {
        private readonly Func<string, TimeSpan, bool> _refuses;
        private readonly Func<TimeSpan, Exception> _refusal;
        private readonly bool _readOnly;
        private readonly KafkaMessageDispatcher _dispatcher;
        private readonly CancellationTokenSource _stop = new();
        private readonly ConcurrentQueue<KafkaDelivery> _waiting = new();
        private readonly long _began;
        private Task _handling = Task.CompletedTask;
        private long _end;
        private int _copies;
        private int _refusedCopies;

        public ResponsePartition(Func<string, TimeSpan, bool> refuses, bool earlyAck = false, bool readOnly = false, Func<TimeSpan, Exception>? refusal = null)
        {
            _refuses = refuses;
            _refusal = refusal ?? (_ => CannotTellYet());
            _readOnly = readOnly;
            _began = Clock.GetTimestamp();
            var ingress = new AsyncResponseIngress(
                this,
                this,
                new WorkerJobExecutor(new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
                new AsyncResponseContextPropagation([]),
                NullLogger<AsyncResponseIngress>.Instance,
                _timeProvider: Clock);
            var subscriberOptions = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2 });
            if (earlyAck)
                subscriberOptions.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
            _dispatcher = CreateDispatcher(
                (delivery, _) => ingress.HandleResponseMessageAsync(delivery.Payload, delivery.CorrelationId),
                subscriberOptions,
                Consumer,
                this,
                logger: Logger,
                clock: Clock,
                role: KafkaSubscriberRole.ResponseIngress);
        }

        public VirtualTimeProvider Clock { get; } = new();

        public TimeSpan Elapsed => Clock.GetElapsedTime(_began);

        public FakeKafkaConsumerClient Consumer { get; } = new();

        public LevelLogger Logger { get; } = new();

        /// <summary>When the channel took a response, by correlation id.</summary>
        public ConcurrentDictionary<string, TimeSpan> Taken { get; } = new();

        /// <summary>When a response was dead-lettered, and after how many attempts, by correlation id.</summary>
        public ConcurrentDictionary<string, (TimeSpan At, string? Attempts)> DeadLetters { get; } = new();

        /// <summary>How often the dispatcher has put a response back to the end of the partition.</summary>
        public int Copies => Volatile.Read(ref _copies);

        /// <summary>What the last of these copies says about itself.</summary>
        public KafkaPutBackHeader? LastCopy { get; private set; }

        /// <summary>How often it tried to without having the right to.</summary>
        public int RefusedCopies => Volatile.Read(ref _refusedCopies);

        /// <summary>A copy that another replica, or another group, has put back.</summary>
        public void AppendCopy(string correlationId, TimeSpan refusedAgo, TimeSpan putBackAgo, string group = "workers-group")
        {
            var now = Clock.GetUtcNow();
            Append(correlationId, "payload-json",
            [
                KafkaTransportHeader.Utf8("correlationId", correlationId),
                new KafkaPutBackHeader(now - refusedAgo, now - putBackAgo, Attempts: 0, group).ToHeader()
            ]);
        }

        public void Append(params string[] correlationIds)
        {
            foreach (var id in correlationIds)
                Append(id, "payload-json", [KafkaTransportHeader.Utf8("correlationId", id)]);
        }

        /// <summary>Hands out one response after the other, and lets virtual time jump to the next timer whenever nothing else is left to do.</summary>
        public async Task RunUntilAsync(Func<bool> reached)
        {
            using var hangGuard = new CancellationTokenSource(HangGuard);
            while (!reached())
            {
                hangGuard.Token.ThrowIfCancellationRequested();
                if (!_stop.IsCancellationRequested && _handling.IsCompleted && _waiting.TryDequeue(out var next))
                {
                    await _handling;
                    _handling = _dispatcher.HandleAsync(next, _stop.Token);
                }
                else if (Clock.NextTimerDueAt is { } due)
                {
                    Clock.AdvanceTo(due);
                }
                else
                {
                    await Task.Delay(1); // the next timer is not armed yet
                }
            }
        }

        public Task<KafkaPublishResult> PublishAsync(string topic, string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers, CancellationToken cancellationToken, int? partition = null)
        {
            var id = FakeKafkaProducerClient.Header(headers, "correlationId")!;
            if (topic != Topic)
                DeadLetters[id] = (Elapsed, FakeKafkaProducerClient.Header(headers, "attempts"));
            else if (_readOnly)
            {
                Interlocked.Increment(ref _refusedCopies);
                throw new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed));
            }
            else
            {
                LastCopy = KafkaPutBackHeader.Read(headers);
                Interlocked.Increment(ref _copies);
                Append(id, Encoding.UTF8.GetString(payload), headers);
            }

            return Task.FromResult(new KafkaPublishResult(topic, 0, 0));
        }

        private void Append(string id, string payload, IReadOnlyList<KafkaTransportHeader> headers)
            => _waiting.Enqueue(new KafkaDelivery(Topic, 0, Interlocked.Increment(ref _end), payload, id, headers));

        Task IRawAsyncResponsePublisher.SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken)
        {
            if (_refuses(correlationId, Elapsed))
                return Task.FromException(_refusal(Elapsed));

            Taken[correlationId] = Elapsed;
            return Task.CompletedTask;
        }

        Task IAsyncResponsePublisher.SetResponse<T>(T response, string? correlationId, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        Task IAsyncResponsePublisher.SetException(Exception exception, string? correlationId, CancellationToken cancellationToken)
            => throw new NotSupportedException("the waiter must not be told that its response failed");

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            var disposal = _dispatcher.DisposeAsync().AsTask();
            await RunUntilAsync(() => disposal.IsCompleted && _handling.IsCompleted);
        }

        void IDisposable.Dispose()
        {
        }
    }

    /// <summary>
    /// A handler whose first run of one offset waits for the test before it fails. The next runs of that
    /// offset fail too, up to <paramref name="failures"/> in all; everything else succeeds.
    /// </summary>
    private sealed class FailsAtFirst(long offset, int failures = 1)
    {
        private readonly TaskCompletionSource _running = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _fail = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _runs;

        /// <summary>Completes once the first run has begun.</summary>
        public Task Running => _running.Task;

        /// <summary>How often the message at that offset was run.</summary>
        public int Runs => Volatile.Read(ref _runs);

        public void Fail() => _fail.SetResult();

        public async Task HandleAsync(KafkaDelivery delivery, CancellationToken cancellationToken)
        {
            if (delivery.Offset != offset)
                return;

            var run = Interlocked.Increment(ref _runs);
            if (run == 1)
            {
                _running.SetResult();
                await _fail.Task;
            }

            if (run <= failures)
                throw new InvalidOperationException("boom");
        }
    }

    private static async Task SettleUntilAsync(KafkaMessageDispatcher dispatcher, Func<bool> reached)
        => await KafkaTestData.WaitUntilAsync(
            () =>
            {
                dispatcher.SettleCompleted();
                return reached();
            },
            HangGuard);

    /// <summary>One poll, which runs the rebalances queued so far.</summary>
    private static void Poll(RebalancingKafkaConsumer librdkafka)
        => Assert.Null(librdkafka.Adapter.Consume(TimeSpan.FromMilliseconds(1)));

    private static Task<KafkaPublishResult> PublishAsync(KafkaProducerClientAdapter adapter)
        => adapter.PublishAsync(Topic, key: null, [1], [], CancellationToken.None).WaitAsync(HangGuard);

    /// <summary>What the cluster knows about the topic, asked without creating it.</summary>
    private static TopicMetadata Describe(KafkaAsyncResponseTransportOptions options)
    {
        using var client = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = options.BootstrapServers,
            AllowAutoCreateTopics = false
        }).Build();
        return client.GetMetadata(Topic, HangGuard).Topics.Single();
    }

    private static WorkerJobEnvelope NewJob() => new()
    {
        Call = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(target => target.ExecuteAsync("flow-1"))
    };

    /// <summary>An admin client whose topic creation does what the test says.</summary>
    private sealed class UnhelpfulAdmin(Func<int, CancellationToken, Task> create) : IKafkaAdminClient
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public Task EnsureTopicsAsync(IReadOnlyList<string> topics, int numPartitions, short replicationFactor, CancellationToken cancellationToken)
            => create(Interlocked.Increment(ref _calls), cancellationToken);
    }

    /// <summary>The transport as an application registers it; without a <paramref name="producer"/>, on the real client.</summary>
    private static ServiceProvider BuildTransport(
        IKafkaAdminClient admin,
        FakeKafkaProducerClient? producer,
        Action<KafkaAsyncResponseTransportOptions>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(admin);
        if (producer is not null)
            services.AddSingleton<IKafkaProducerClient>(producer);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithKafkaTransport(options =>
            {
                options.BootstrapServers = "localhost:9092";
                options.WorkerTopic = Topic;
                configure?.Invoke(options);
            });
        return services.BuildServiceProvider();
    }

    private static KafkaSubscriberOptions FastRetries(KafkaSubscriberOptions options)
    {
        options.HandlerRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        return options;
    }

    private static KafkaMessageDispatcher CreateDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        KafkaSubscriberOptions subscriberOptions,
        IKafkaConsumerClient consumer,
        IKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions? options = null,
        ILogger? logger = null,
        Func<CancellationToken, Task>? createTopics = null,
        TimeProvider? clock = null,
        KafkaSubscriberRole role = KafkaSubscriberRole.Worker)
        => KafkaMessageDispatcher.Create(
            handler,
            consumer,
            producer,
            options ?? KafkaTestData.NewOptions(),
            subscriberOptions,
            logger ?? NullLogger.Instance,
            Topic,
            "workers-group",
            role,
            createTopics: createTopics,
            clock: clock);

    private static KafkaWorkerSubscriber CreateSubscriber(Action<KafkaAsyncResponseTransportOptions> configure)
    {
        var options = KafkaTestData.NewOptions();
        options.CreateTopics = false;
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        configure(options);
        return new KafkaWorkerSubscriber(
            Options.Create(options),
            new FakeKafkaConsumerClientFactory(new FakeKafkaConsumerClient()),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            new NoIngress(),
            NullLogger<KafkaWorkerSubscriber>.Instance);
    }

    private sealed class NoIngress : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => Task.CompletedTask;
    }

    /// <summary>Records what was logged, and at which level.</summary>
    internal sealed class LevelLogger : ILogger
    {
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get { lock (_entries) return [.. _entries]; }
        }

        public Task WaitForAsync(string fragment)
            => KafkaTestData.WaitUntilAsync(() => Entries.Any(entry => entry.Message.Contains(fragment, StringComparison.Ordinal)), HangGuard);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            lock (_entries)
                _entries.Add((logLevel, message));
        }
    }

    /// <summary>A ledger whose execution lease somebody else holds: renewed all the time, or never touched again.</summary>
    private sealed class HeldLeaseStore(IFlowStateStore inner, string leaseId, VirtualTimeProvider clock, TimeSpan? renewedFor)
        : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        private readonly DateTime _untouchedExpiry = clock.GetUtcNow().UtcDateTime.AddMinutes(1);

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromResult(false);

        public override Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
            => Task.FromResult<FlowLeaseObservation?>(new(
                leaseId,
                renewedFor is { } duration ? clock.GetUtcNow().UtcDateTime + duration : _untouchedExpiry));
    }

    /// <summary>The provider's scopes, with <paramref name="store"/> as their ledger.</summary>
    private sealed class SingleStoreScopeFactory(IServiceProvider provider, IFlowStateStore store) : IServiceScopeFactory
    {
        public IServiceScope CreateScope() => new Scope(provider.CreateScope(), store);

        private sealed class Scope(IServiceScope inner, IFlowStateStore store) : IServiceScope, IServiceProvider
        {
            public IServiceProvider ServiceProvider => this;

            public object? GetService(Type serviceType)
                => serviceType == typeof(IFlowStateStore) ? store : inner.ServiceProvider.GetService(serviceType);

            public void Dispose() => inner.Dispose();
        }
    }
}
