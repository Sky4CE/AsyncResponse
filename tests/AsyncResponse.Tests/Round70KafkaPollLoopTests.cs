using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka subscribers' poll loop: responses that wait for their waiter side by side, what a stop does with a job
/// between two attempts, and a consumer that cannot leave its group. They run the real loop, except where a test
/// says that it is the poll thread itself.
/// </summary>
public sealed class Round70KafkaPollLoopTests
{
    private const string Topic = "workers";
    private const string Responses = "responses";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Longer than any test waits: a poll thread that waits for a handler as long as it may does not come back in time.</summary>
    private static readonly TimeSpan LongDetach = TimeSpan.FromMinutes(2);

    // ---------- responses side by side ----------

    [Fact]
    public async Task ResponsesOfDifferentPartitions_AreHandledSideBySide()
    {
        // A response is settled once its waiter has confirmed it. Whoever waits in another process takes a poll
        // interval for that, or seconds when it is busy, and nobody else's answer depends on it.
        const int partitions = 8;
        var librdkafka = new RebalancingKafkaConsumer(Responses, [.. Enumerable.Range(0, partitions)]);
        for (var partition = 0; partition < partitions; partition++)
            librdkafka.Enqueue(partition, offset: 10, $"response-{partition}");
        var running = 0;
        var allRun = NewSignal();
        using var subscriber = CreateResponseSubscriber(librdkafka.Adapter, async _ =>
        {
            if (Interlocked.Increment(ref running) == partitions)
                allRun.TrySetResult();
            await allRun.Task;
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await allRun.Task.WaitAsync(HangGuard);
            await KafkaTestData.WaitUntilAsync(() => librdkafka.StoredOffsets.Count == partitions, HangGuard);
        }
        finally
        {
            allRun.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(Enumerable.Range(0, partitions).Select(partition => (partition, 11L)), librdkafka.StoredOffsets.Order());
    }

    [Fact]
    public async Task ResponsesOfOnePartition_AreHandledInOrder_WithoutAPauseBetweenThem()
    {
        // A pause makes the client throw away what it has fetched, and it takes about half a second to fetch it
        // again: more than most confirmations take.
        var consumer = new FakeKafkaConsumerClient();
        const int responses = 5;
        var confirmed = Enumerable.Range(0, responses).Select(_ => NewSignal()).ToArray();
        var started = new ConcurrentQueue<int>();
        for (var offset = 0; offset < responses; offset++)
            consumer.Enqueue(KafkaTestData.Message(Responses, offset, offset.ToString()));
        using var subscriber = CreateResponseSubscriber(consumer, async response =>
        {
            var offset = int.Parse(response);
            started.Enqueue(offset);
            await confirmed[offset].Task;
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            for (var offset = 0; offset < responses; offset++)
            {
                await KafkaTestData.WaitUntilAsync(() => started.Count > offset && consumer.PendingMessages == 0, HangGuard);
                Assert.Equal(offset + 1, started.Count); // the ones behind it wait for it
                confirmed[offset].SetResult();
            }

            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == responses, HangGuard);
        }
        finally
        {
            foreach (var signal in confirmed)
                signal.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(Enumerable.Range(0, responses), started);
        Assert.Equal(Enumerable.Range(0, responses).Select(offset => (long)offset), consumer.StoredOffsets.Select(stored => stored.Offset));
        Assert.Empty(consumer.PartitionPauses);
    }

    [Fact]
    public async Task APartitionIsPaused_OnlyWhileHalfOfWhatMayWaitBehindAResponse_IsStillThere()
    {
        // The waiting ones are held in memory, so there have to be limits. It fetches again before the last of them
        // is done, because that takes the client a moment.
        const int responses = AwaitingKafkaMessageDispatcher.MaxHeldResponses + 100;
        var consumer = new FakeKafkaConsumerClient();
        for (var offset = 0; offset < responses; offset++)
            consumer.Enqueue(KafkaTestData.Message(Responses, offset, offset.ToString()));
        var confirmed = Enumerable.Range(0, responses).Select(_ => NewSignal()).ToArray();
        var handled = new ConcurrentQueue<int>();
        using var subscriber = CreateResponseSubscriber(consumer, async response =>
        {
            var offset = int.Parse(response);
            await confirmed[offset].Task;
            handled.Enqueue(offset);
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // The first one is being handled, and as many as may wait behind it have been fetched.
            await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(0), HangGuard);
            Assert.Equal(responses - 1 - AwaitingKafkaMessageDispatcher.MaxHeldResponses, consumer.PendingMessages);

            for (var offset = 0; offset < (AwaitingKafkaMessageDispatcher.MaxHeldResponses / 2) - 1; offset++)
                confirmed[offset].SetResult();
            await KafkaTestData.WaitUntilAsync(() => handled.Count == (AwaitingKafkaMessageDispatcher.MaxHeldResponses / 2) - 1, 4 * HangGuard); // one after the other
            Assert.Empty(consumer.PartitionResumes);

            foreach (var signal in confirmed)
                signal.TrySetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == responses, 4 * HangGuard);
        }
        finally
        {
            foreach (var signal in confirmed)
                signal.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(Enumerable.Range(0, responses), handled);
        Assert.NotEmpty(consumer.PartitionResumes);
    }

    [Fact]
    public async Task QuickResponses_KeepTheirPartitionOpen_HoweverManyWait()
    {
        // The client would fetch the same messages again after a pause, and quick handlers are done with all that
        // waits here before that. The test is the poll thread here, and time passes only where it says so: however
        // long the handlers take to get a thread, they are quick.
        const int responses = 3 * AwaitingKafkaMessageDispatcher.MaxHeldResponses;
        const int hiccup = 500;
        var clock = new VirtualTimeProvider();
        var consumer = new FakeKafkaConsumerClient();
        var hiccupOver = NewSignal();
        var handled = new ConcurrentQueue<long>();
        await using var dispatcher = KafkaMessageDispatcher.Create(
            async (delivery, _) =>
            {
                if (delivery.Offset == hiccup)
                    await hiccupOver.Task;
                handled.Enqueue(delivery.Offset);
            },
            consumer,
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            new KafkaSubscriberOptions(),
            NullLogger.Instance,
            Responses,
            "responses-group",
            KafkaSubscriberRole.ResponseIngress,
            clock: clock);
        void Accept(int offset) => dispatcher.Accept(KafkaTestData.Delivery(Responses, offset), CancellationToken.None);

        var next = 0;
        while (next < hiccup + AwaitingKafkaMessageDispatcher.MaxHeldResponses)
            Accept(next++);

        // As many wait as may, and the one before them takes far longer than the ones before it.
        clock.Advance(TimeSpan.FromMilliseconds(100));
        var accepting = Task.Run(() => Accept(next++));
        hiccupOver.SetResult();
        await accepting.WaitAsync(HangGuard);
        while (next < responses)
            Accept(next++);

        Assert.Empty(consumer.PartitionPauses);
        var deadline = DateTimeOffset.UtcNow + HangGuard;
        while (dispatcher.HasDetachedWork)
        {
            Assert.True(DateTimeOffset.UtcNow < deadline, "The responses that wait were not started.");
            dispatcher.WaitBesideWork();
            dispatcher.SettleCompleted();
        }

        Assert.Equal(Enumerable.Range(0, responses).Select(offset => (long)offset), handled);
        Assert.Equal(handled, consumer.StoredOffsets.Select(stored => stored.Offset));
    }

    [Fact]
    public async Task LargeResponses_PauseTheirPartitionEarlier()
    {
        var consumer = new FakeKafkaConsumerClient();
        var large = new string('x', (AwaitingKafkaMessageDispatcher.MaxHeldCharacters / 2) + 1);
        for (var offset = 0; offset < 6; offset++)
            consumer.Enqueue(KafkaTestData.Message(Responses, offset, large));
        var confirmed = NewSignal();
        using var subscriber = CreateResponseSubscriber(consumer, _ => confirmed.Task);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(0), HangGuard);
            Assert.Equal(3, consumer.PendingMessages); // one is handled, two wait
        }
        finally
        {
            confirmed.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 6, HangGuard);
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ASlowResponse_HoldsUpTheOtherPartitionsForHalfASecond_WhenALargeOneWaitsBehindIt()
    {
        // Of such responses one is as much as may wait here. The poll thread gives the one before it the time of a
        // fetch and no more, although that partition was quick so far. The test is the poll thread here, and time
        // passes only where it says so.
        var clock = new VirtualTimeProvider();
        var consumer = new FakeKafkaConsumerClient();
        var confirmed = NewSignal();
        await using var dispatcher = KafkaMessageDispatcher.Create(
            (delivery, _) => delivery.Offset == 0 ? Task.CompletedTask : confirmed.Task,
            consumer,
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            new KafkaSubscriberOptions(),
            NullLogger.Instance,
            Responses,
            "responses-group",
            KafkaSubscriberRole.ResponseIngress,
            clock: clock);
        var large = new string('x', AwaitingKafkaMessageDispatcher.MaxHeldCharacters);
        void Accept(long offset, string response) => dispatcher.Accept(KafkaTestData.Delivery(Responses, offset, response), CancellationToken.None);

        Accept(offset: 0, "quick");
        Accept(offset: 1, large); // waits until the quick one has ended
        Assert.False(consumer.IsPartitionPaused(0));
        var accepting = Task.Run(() => Accept(offset: 2, large));
        clock.Advance(TimeSpan.FromMilliseconds(500));
        try
        {
            await accepting.WaitAsync(HangGuard);
            Assert.True(consumer.IsPartitionPaused(0));
        }
        finally
        {
            confirmed.SetResult();
            await accepting.WaitAsync(HangGuard);
        }
    }

    [Fact]
    public async Task AResponseThatTakesLong_HasItsPartitionPaused()
    {
        // As a job's is: nothing more of the partition is fetched while its handler may run for minutes.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Responses, offset: 10, "slow"));
        var confirmed = NewSignal();
        using var subscriber = CreateResponseSubscriber(
            consumer, _ => confirmed.Task, options => options.ResponseSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(50));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(0), HangGuard);
            Assert.Empty(consumer.StoredOffsets);
        }
        finally
        {
            confirmed.SetResult();
        }

        await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1 && !consumer.IsPartitionPaused(0), HangGuard);
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task AStop_FinishesTheResponseInHand_AndLeavesTheWaitingOnesToTheNextOwner()
    {
        var consumer = new FakeKafkaConsumerClient();
        for (var offset = 0; offset < 4; offset++)
            consumer.Enqueue(KafkaTestData.Message(Responses, offset, offset.ToString()));
        var confirmed = NewSignal();
        var started = new ConcurrentQueue<string>();
        using var subscriber = CreateResponseSubscriber(consumer, response =>
        {
            started.Enqueue(response);
            return confirmed.Task;
        });
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.PendingMessages == 0 && !started.IsEmpty, HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.Paused, HangGuard); // the stop has reached the poll loop
        confirmed.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["0"], started);
        Assert.Equal(0, Assert.Single(consumer.StoredOffsets).Offset);
        Assert.True(consumer.Closed);
    }

    [Fact]
    public async Task AResponseInHandDuringAStop_KeepsItsOffset_WhenARebalanceGivesItsPartitionBack()
    {
        // The replicas of one deploy stop one after the other, and every departure takes all partitions away for a
        // moment. The first message of a returned one tells that nobody has handled the response meanwhile, and in
        // spite of the stop's pause it has to arrive.
        var librdkafka = new RebalancingKafkaConsumer(Responses, 0);
        librdkafka.Enqueue(partition: 0, offset: 10, "response");
        var confirmed = NewSignal();
        var started = new ConcurrentQueue<string>();
        using var subscriber = CreateResponseSubscriber(librdkafka.Adapter, response =>
        {
            started.Enqueue(response);
            return confirmed.Task;
        });
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => !started.IsEmpty, HangGuard);
        await librdkafka.PollLoopCaughtUpAsync(HangGuard); // detached, and its partition open
        Assert.False(librdkafka.IsPaused(0));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => librdkafka.IsPaused(0), HangGuard);
            librdkafka.RevokeAll();
            librdkafka.Assign(0);
            librdkafka.Enqueue(partition: 0, offset: 10, "response"); // fetched again from the committed offset
            await KafkaTestData.WaitUntilAsync(() => librdkafka.PendingMessages == 0, HangGuard);
        }
        finally
        {
            confirmed.SetResult();
            await stopping.WaitAsync(HangGuard);
        }

        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));
        Assert.Equal(["response"], started);
    }

    [Fact]
    public async Task ARebalance_DoesNotHaveAResponseHandledAgain_ThatIsConfirmedJustBeforeIt()
    {
        // Until the partition is gone its offset can be stored, and the revoke commits it. The response here is
        // confirmed inside the very poll that runs the rebalance, so no tick of the loop has seen it.
        var librdkafka = new RebalancingKafkaConsumer(Responses, 0, 1);
        librdkafka.Enqueue(partition: 0, offset: 10, "confirmed");
        librdkafka.Enqueue(partition: 0, offset: 11, "waits behind it");
        var confirmed = NewSignal();
        var finished = NewSignal();
        var started = new ConcurrentQueue<string>();
        using var subscriber = CreateResponseSubscriber(librdkafka.Adapter, async response =>
        {
            started.Enqueue(response);
            await confirmed.Task;
            finished.TrySetResult();
        });
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => librdkafka.PendingMessages == 0 && !started.IsEmpty, HangGuard);
            ConfirmOnceARevokeHasBegun(librdkafka, confirmed, finished.Task);
            librdkafka.RevokeAll();
            librdkafka.Assign(1); // partition 0 has gone to another member
            await librdkafka.PollLoopCaughtUpAsync(HangGuard);
        }
        finally
        {
            confirmed.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));
        Assert.Equal(["confirmed"], started); // the other one is the next owner's
    }

    // ---------- a job between two attempts ----------

    [Fact]
    public async Task AJobThatWaitsForItsNextAttempt_HoldsUpNoOtherPartition_AndKeepsTheOrderOfItsOwn()
    {
        // Nothing runs here during that pause, and every other partition has work for the poll thread. The test is
        // that thread, which may wait for a handler for two minutes.
        var clock = new VirtualTimeProvider();
        var consumer = new FakeKafkaConsumerClient();
        var started = new ConcurrentQueue<string>();
        await using var dispatcher = KafkaMessageDispatcher.Create(
            (delivery, _) =>
            {
                started.Enqueue(delivery.Payload);
                return delivery.Payload == "fails once" && started.Count(job => job == "fails once") == 1
                    ? Task.FromException(new TimeoutException("chosen as the victim of a deadlock"))
                    : Task.CompletedTask;
            },
            consumer,
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            new KafkaSubscriberOptions { DetachHandlerAfter = LongDetach },
            NullLogger.Instance,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker,
            clock: clock);
        void Accept(int partition, long offset, string job)
            => dispatcher.Accept(KafkaTestData.Delivery(Topic, offset, job, partition: partition), CancellationToken.None);

        var polling = Task.Run(() =>
        {
            Accept(partition: 0, offset: 10, "fails once");
            Accept(partition: 1, offset: 20, "of another partition");
            Accept(partition: 0, offset: 11, "behind it"); // fetched before its partition was paused
        });
        try
        {
            await polling.WaitAsync(HangGuard);
            Assert.Equal(["fails once", "of another partition"], started);
            Assert.Equal((1, 20L), consumer.StoredOffsets.Select(stored => (stored.Partition, stored.Offset)).Single());
            Assert.True(consumer.IsPartitionPaused(0));
        }
        finally
        {
            while (!polling.IsCompleted)
            {
                if (clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                await Task.Delay(1);
            }
        }

        await KafkaTestData.WaitUntilAsync(
            () =>
            {
                if (clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                dispatcher.SettleCompleted();
                return !dispatcher.HasDetachedWork;
            },
            HangGuard);

        Assert.Equal(["fails once", "of another partition", "fails once", "behind it"], started);
        Assert.Equal([(1, 20L), (0, 10L), (0, 11L)], consumer.StoredOffsets.Select(stored => (stored.Partition, stored.Offset)));
        Assert.False(consumer.IsPartitionPaused(0));
    }

    [Fact]
    public async Task AShortPauseBetweenTwoAttempts_DoesNotPauseThePartition()
    {
        // To pause the partition and fetch it again would take longer than that.
        var consumer = new FakeKafkaConsumerClient();
        var runs = 0;
        var shortPause = TimeSpan.FromMilliseconds(400);
        await using var dispatcher = KafkaMessageDispatcher.Create(
            (_, _) => Interlocked.Increment(ref runs) == 1 ? Task.FromException(new TimeoutException("chosen as the victim of a deadlock")) : Task.CompletedTask,
            consumer,
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            new KafkaSubscriberOptions { DetachHandlerAfter = LongDetach, HandlerRetryBaseDelay = shortPause, HandlerRetryMaxDelay = shortPause },
            NullLogger.Instance,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker);

        await Task.Run(() => dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None)).WaitAsync(HangGuard);

        Assert.Equal(2, runs); // the poll thread has waited for it
        Assert.Empty(consumer.PartitionPauses);
        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task AMalformedMessageThatCannotBeDeadLettered_HoldsUpNoOtherPartition()
    {
        // The pause before its burial is tried again is like the one between two attempts.
        var consumer = new FakeKafkaConsumerClient();
        var options = KafkaTestData.NewOptions();
        options.SubscriberRetryBaseDelay = TimeSpan.FromMinutes(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMinutes(1);
        using var stop = new CancellationTokenSource();
        await using var dispatcher = KafkaMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            consumer,
            new FakeKafkaProducerClient { PublishDelay = _ => Task.FromException(new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed))) },
            options,
            new KafkaSubscriberOptions { DetachHandlerAfter = LongDetach },
            NullLogger.Instance,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker);

        var polling = Task.Run(() =>
        {
            dispatcher.AcceptUnprocessable(KafkaTestData.Message(Topic, offset: 10, "malformed"), new InvalidDataException("no payload"), stop.Token);
            dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 20, "job", partition: 1), stop.Token);
        });
        try
        {
            await polling.WaitAsync(HangGuard);
            Assert.Equal((1, 20L), consumer.StoredOffsets.Select(stored => (stored.Partition, stored.Offset)).Single());
            Assert.True(consumer.IsPartitionPaused(0));
        }
        finally
        {
            await stop.CancelAsync();
            await polling.WaitAsync(HangGuard);
        }
    }

    // ---------- stop ----------

    [Fact]
    public async Task AJobThatWaitsForItsNextAttempt_GoesBackToTheGroup_WhenTheHostStops()
    {
        // A partition has one owner. While this member stays in the group to go on retrying, no live replica can run
        // the jobs of its partitions, and the host may stop for another half minute.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 10, "job"));
        var producer = new FakeKafkaProducerClient();
        var failed = NewSignal();
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            _ =>
            {
                failed.TrySetResult();
                return Task.FromException(new TimeoutException("the flow store refuses connections"));
            },
            options =>
            {
                options.WorkerSubscriber.HandlerRetryBaseDelay = TimeSpan.FromMinutes(1);
                options.WorkerSubscriber.HandlerRetryMaxDelay = TimeSpan.FromMinutes(1);
            },
            producer,
            host);
        await subscriber.StartAsync(CancellationToken.None);
        await failed.Task.WaitAsync(HangGuard);

        host.StopApplication();
        await KafkaTestData.WaitUntilAsync(() => consumer.Closed, HangGuard); // ahead of the subscriber's own stop
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Empty(consumer.StoredOffsets);
        Assert.Empty(producer.Publishes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AConsumerThatCannotLeaveItsGroup_DoesNotTakeTheWorkersTimeForTheirDrain(bool responseHandled)
    {
        // Without a broker the client's close waits for up to the session time-out. The jobs in the worker's queue
        // are committed: when the host's time is over before their drain, they are gone without a copy or a report.
        var closing = NewSignal();
        var brokersBack = NewSignal();
        var responses = new FakeKafkaConsumerClient();
        if (responseHandled)
            responses.Enqueue(KafkaTestData.Message(Responses, offset: 10, "response"));
        var jobs = new FakeKafkaConsumerClient();
        foreach (var (offset, job) in new[] { (1, "running"), (2, "queued-1"), (3, "queued-2") })
            jobs.Enqueue(KafkaTestData.Message(Topic, offset, job));
        var producer = new FakeKafkaProducerClient();
        var logger = new CollectingLogger();
        var never = NewSignal();
        var ingress = new DelegateIngress(_ => never.Task, _ => Task.CompletedTask);
        var options = NewOptions(options =>
        {
            options.HostShutdownTimeout = TimeSpan.FromSeconds(5);
            options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(4));
        });
        using var workerSubscriber = new KafkaWorkerSubscriber(
            Options.Create(options), new FakeKafkaConsumerClientFactory(jobs), producer, new FakeKafkaAdminClient(), ingress, NullLogger<KafkaWorkerSubscriber>.Instance);
        using var responseSubscriber = new KafkaResponseIngressSubscriber(
            Options.Create(options),
            new FakeKafkaConsumerClientFactory(new StuckInItsGroup(responses, closing, brokersBack.Task)),
            producer,
            new FakeKafkaAdminClient(),
            ingress,
            logger.For<KafkaResponseIngressSubscriber>());
        await workerSubscriber.StartAsync(CancellationToken.None);
        await responseSubscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => jobs.StoredOffsets.Count == 3 && responses.StoredOffsets.Count == (responseHandled ? 1 : 0), HangGuard);

        try
        {
            using var hostBudget = new CancellationTokenSource(HangGuard); // far longer than configured, for a slow machine
            await responseSubscriber.StopAsync(hostBudget.Token);
            await workerSubscriber.StopAsync(hostBudget.Token);
            await closing.Task.WaitAsync(HangGuard); // under way all the time, and left to itself

            Assert.Equal(["queued-1", "queued-2"], producer.Publishes.Select(copy => copy.Payload).Order());
        }
        finally
        {
            never.SetResult();
            brokersBack.SetResult();
        }

        await KafkaTestData.WaitUntilAsync(() => responses.Closed && responses.Disposed, HangGuard); // it still leaves
        Assert.Single(logger.Messages, message => message.Contains("has not left its group", StringComparison.Ordinal));
    }

    // ---------- helpers ----------

    /// <summary>
    /// Lets the response in hand end inside the revoke callback, before the subscriber hears of the revoke: on the poll
    /// thread, and with the partitions still assigned.
    /// </summary>
    private static void ConfirmOnceARevokeHasBegun(RebalancingKafkaConsumer librdkafka, TaskCompletionSource confirmed, Task finished)
    {
        var subscriber = librdkafka.Adapter.PartitionsRevoking;
        librdkafka.Adapter.PartitionsRevoking = partitions =>
        {
            confirmed.TrySetResult();
            finished.Wait(HangGuard);
            subscriber?.Invoke(partitions);
        };
    }

    /// <summary>A consumer whose close does not come back before the test lets it.</summary>
    private sealed class StuckInItsGroup(FakeKafkaConsumerClient inner, TaskCompletionSource closing, Task letGo) : IKafkaConsumerClient
    {
        public void Close()
        {
            closing.TrySetResult();
            letGo.Wait();
            inner.Close();
        }

        public void Subscribe(string topic) => inner.Subscribe(topic);

        public KafkaIncomingMessage? Consume(TimeSpan maxWait) => inner.Consume(maxWait);

        public void StoreOffset(string topic, int partition, long offset) => inner.StoreOffset(topic, partition, offset);

        public long GetAssignmentGeneration(string topic, int partition) => inner.GetAssignmentGeneration(topic, partition);

        public void PauseAssignment() => inner.PauseAssignment();

        public void ResumeAssignment() => inner.ResumeAssignment();

        public void PausePartition(string topic, int partition) => inner.PausePartition(topic, partition);

        public void ResumePartition(string topic, int partition) => inner.ResumePartition(topic, partition);

        public void Dispose() => inner.Dispose();
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static KafkaResponseIngressSubscriber CreateResponseSubscriber(
        IKafkaConsumerClient consumer,
        Func<string, Task> handle,
        Action<KafkaAsyncResponseTransportOptions>? configure = null)
        => new(
            Options.Create(NewOptions(configure)),
            new FakeKafkaConsumerClientFactory(consumer),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            new DelegateIngress(_ => Task.CompletedTask, handle),
            NullLogger<KafkaResponseIngressSubscriber>.Instance);

    private static KafkaWorkerSubscriber CreateWorkerSubscriber(
        IKafkaConsumerClient consumer,
        Func<string, Task> handle,
        Action<KafkaAsyncResponseTransportOptions>? configure = null,
        IKafkaProducerClient? producer = null,
        IHostApplicationLifetime? host = null)
        => new(
            Options.Create(NewOptions(configure)),
            new FakeKafkaConsumerClientFactory(consumer),
            producer ?? new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            new DelegateIngress(handle, _ => Task.CompletedTask),
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);

    private static KafkaAsyncResponseTransportOptions NewOptions(Action<KafkaAsyncResponseTransportOptions>? configure)
    {
        var options = KafkaTestData.NewOptions();
        options.WorkerTopic = Topic;
        options.ResponseTopic = Responses;
        options.CreateTopics = false;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
        foreach (var subscriber in new[] { options.WorkerSubscriber, options.ResponseSubscriber })
        {
            subscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
            subscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
            subscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        }

        options.ResponseSubscriber.DetachHandlerAfter = LongDetach;
        configure?.Invoke(options);
        return options;
    }

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string, Task> handleResponse) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }
}
