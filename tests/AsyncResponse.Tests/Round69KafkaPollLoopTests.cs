using AsyncResponse.Transports.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka subscriber's poll loop: what a stopping member still does for its group, and what a full
/// background queue costs. Every test runs the real loop, most of them over the real consumer adapter.
/// </summary>
public sealed class Round69KafkaPollLoopTests
{
    private const string Topic = "workers";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------- stop ----------

    [Fact]
    public async Task AStopThatWaitsForARunningJob_StillAnswersARebalance_AndCommitsTheJob()
    {
        // The group waits for every member to answer, and a member answers from inside a poll. One that
        // stopped polling while its last job ran kept every other replica idle for as long as that took.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0, 1);
        librdkafka.Enqueue(partition: 0, offset: 10, "long job");
        var finish = NewSignal();
        var started = new ConcurrentQueue<string>();
        using var subscriber = CreateWorkerSubscriber(librdkafka.Adapter, async job =>
        {
            started.Enqueue(job);
            await finish.Task;
        });
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => librdkafka.IsPaused(0), HangGuard); // detached

        var stopping = subscriber.StopAsync(CancellationToken.None);
        try
        {
            // Another replica joins, and the group gives this one both partitions back.
            librdkafka.RevokeAll();
            librdkafka.Assign(0, 1);
            await librdkafka.PollLoopCaughtUpAsync(HangGuard);
            Assert.Equal(2, librdkafka.AssignedCount);

            librdkafka.Enqueue(partition: 0, offset: 10, "long job"); // fetched again from the committed offset
            librdkafka.Enqueue(partition: 1, offset: 5, "published after the stop began");
            await KafkaTestData.WaitUntilAsync(() => librdkafka.PendingMessages == 1, HangGuard);
            Assert.False(stopping.IsCompleted);
            Assert.False(librdkafka.Closed);
        }
        finally
        {
            finish.TrySetResult();
            await stopping.WaitAsync(HangGuard);
        }

        Assert.True(librdkafka.Closed);
        Assert.Equal((0, 11L), Assert.Single(librdkafka.StoredOffsets));
        Assert.Equal(["long job"], started);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnceTheHostStopsWaiting_TheReplicaLeavesItsGroup_WithTheJobStillRunning(bool disposed)
    {
        // The process is about to end. Without the close, the group learns that only from the session
        // time-out, and nobody runs the jobs of this member's partitions until then.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        librdkafka.Enqueue(partition: 0, offset: 10, "long job");
        var finish = NewSignal();
        var logger = new CollectingLogger();
        using var subscriber = CreateWorkerSubscriber(librdkafka.Adapter, _ => finish.Task, logger: logger);
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => librdkafka.IsPaused(0), HangGuard); // detached

        try
        {
            if (disposed)
            {
                subscriber.Dispose(); // a host torn down without a graceful stop
            }
            else
            {
                using var hostBudget = new CancellationTokenSource();
                var stopping = subscriber.StopAsync(hostBudget.Token);
                await hostBudget.CancelAsync();
                await stopping.WaitAsync(HangGuard);
            }

            await KafkaTestData.WaitUntilAsync(() => librdkafka.Closed, HangGuard);

            Assert.Empty(librdkafka.StoredOffsets); // the next owner of the partition runs the job again
        }
        finally
        {
            finish.TrySetResult();
        }

        await subscriber.ExecuteTask!.WaitAsync(HangGuard);
        Assert.Empty(librdkafka.StoredOffsets);
        Assert.Single(logger.Messages, message => message.Contains($"Abandoning detached Kafka handler for {Topic}[0]@10", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStop_LetsAJobFinish_WhosePartitionWentToAnotherMember(bool beforeTheStop)
    {
        // That member runs the job as well, which nothing can prevent. But the process ends with the stop, and
        // a stop that did not wait for this run cut it off in the middle, with the host's budget unused.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0, 1);
        librdkafka.Enqueue(partition: 0, offset: 10, "long job");
        var started = NewSignal();
        var finish = NewSignal();
        var finished = new ConcurrentQueue<string>();
        var logger = new CollectingLogger();
        using var subscriber = CreateWorkerSubscriber(
            librdkafka.Adapter,
            async job =>
            {
                started.TrySetResult();
                await finish.Task;
                finished.Enqueue(job);
            },
            logger: logger);
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => librdkafka.IsPaused(0), HangGuard); // detached
        await started.Task.WaitAsync(HangGuard); // a job that has not begun is not started once its partition is gone

        var stopping = beforeTheStop ? Task.CompletedTask : subscriber.StopAsync(CancellationToken.None);
        try
        {
            librdkafka.RevokeAll();
            librdkafka.Assign(1);
            await librdkafka.PollLoopCaughtUpAsync(HangGuard);
            if (beforeTheStop)
                stopping = subscriber.StopAsync(CancellationToken.None);

            await KafkaTestData.WaitUntilAsync(() => librdkafka.Closed, HangGuard); // it holds partition 1 up no longer
            await AssertItWaitsForTheJobAsync(stopping, logger);
        }
        finally
        {
            finish.TrySetResult();
            await stopping.WaitAsync(HangGuard);
        }

        Assert.Equal(["long job"], finished);
        Assert.Empty(librdkafka.StoredOffsets); // not its message to settle any more
    }

    [Fact]
    public async Task AStop_LetsAJobFinish_WhoseConsumerHasBeenRebuilt()
    {
        // The rebuild after a failed poll leaves a long job behind, whose message is run again. It still runs
        // in this process, and the stop of that process must not cut it off either.
        var failing = new FakeKafkaConsumerClient();
        failing.Enqueue(KafkaTestData.Message(Topic, offset: 10, "long job"));
        var rebuilt = new FakeKafkaConsumerClient();
        var started = NewSignal();
        var finish = NewSignal();
        var finished = new ConcurrentQueue<string>();
        var logger = new CollectingLogger();
        using var subscriber = CreateWorkerSubscriber(
            failing,
            async job =>
            {
                started.TrySetResult();
                await finish.Task;
                finished.Enqueue(job);
            },
            options => options.WorkerSubscriber.FaultDrainTimeout = TimeSpan.Zero,
            logger: logger,
            rebuilt: rebuilt);
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => failing.IsPartitionPaused(0), HangGuard); // detached
        await started.Task.WaitAsync(HangGuard); // a job that has not begun is not started once its partition is gone
        failing.NextConsumeException = new InvalidOperationException("the client reported an error");
        await KafkaTestData.WaitUntilAsync(() => rebuilt.Subscriptions.Count > 0, HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        try
        {
            await AssertItWaitsForTheJobAsync(stopping, logger);
        }
        finally
        {
            finish.TrySetResult();
            await stopping.WaitAsync(HangGuard);
        }

        Assert.Equal(["long job"], finished);
    }

    [Fact]
    public async Task OnceTheHostStopsWaiting_AJobWithoutItsPartition_IsNamed()
    {
        // The process ends under it then, and nothing else would say which job that cut off.
        var librdkafka = new RebalancingKafkaConsumer(Topic, 0);
        librdkafka.Enqueue(partition: 0, offset: 10, "long job");
        var started = NewSignal();
        var finish = NewSignal();
        var logger = new CollectingLogger();
        using var subscriber = CreateWorkerSubscriber(
            librdkafka.Adapter,
            _ =>
            {
                started.TrySetResult();
                return finish.Task;
            },
            logger: logger);
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => librdkafka.IsPaused(0), HangGuard); // detached
        await started.Task.WaitAsync(HangGuard);

        using var hostBudget = new CancellationTokenSource();
        var stopping = subscriber.StopAsync(hostBudget.Token);
        try
        {
            librdkafka.RevokeAll();
            librdkafka.Assign();
            await AssertItWaitsForTheJobAsync(stopping, logger);

            await hostBudget.CancelAsync();
            await stopping.WaitAsync(HangGuard);
            await subscriber.ExecuteTask!.WaitAsync(HangGuard);
            Assert.Single(logger.Messages, message => message.Contains($"Abandoning detached Kafka handler for {Topic}[0]@10", StringComparison.Ordinal));
        }
        finally
        {
            finish.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheResponseSubscribersStop_LeavesAnEarlyAckWorkerSubscriberTheTimeForItsDrain(bool partitionMoved)
    {
        // The host stops the response subscriber first and the worker subscriber last, in one budget. One response
        // handler that did not end took all of it. The jobs in the worker's queue are committed, so when the process
        // ended before the drain they were gone, without a copy or a report.
        var librdkafka = new RebalancingKafkaConsumer("responses", 0);
        librdkafka.Enqueue(partition: 0, offset: 10, "response");
        var jobs = new FakeKafkaConsumerClient();
        foreach (var (offset, job) in new[] { (1, "running"), (2, "queued-1"), (3, "queued-2") })
            jobs.Enqueue(KafkaTestData.Message(Topic, offset, job));
        var producer = new FakeKafkaProducerClient();
        var never = NewSignal();
        var ingress = new DelegateIngress(_ => never.Task, _ => never.Task);
        var options = NewOptions(options =>
        {
            options.ResponseTopic = "responses";
            options.HostShutdownTimeout = TimeSpan.FromSeconds(5);
            options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(4));
        });
        using var workers = new KafkaWorkerSubscriber(
            Options.Create(options), new FakeKafkaConsumerClientFactory(jobs), producer, new FakeKafkaAdminClient(), ingress, NullLogger<KafkaWorkerSubscriber>.Instance);
        using var responses = new KafkaResponseIngressSubscriber(
            Options.Create(options), new FakeKafkaConsumerClientFactory(librdkafka.Adapter), producer, new FakeKafkaAdminClient(), ingress, NullLogger<KafkaResponseIngressSubscriber>.Instance);
        await workers.StartAsync(CancellationToken.None);
        await responses.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => jobs.StoredOffsets.Count == 3 && librdkafka.IsPaused(0), HangGuard);
        if (partitionMoved)
        {
            librdkafka.RevokeAll();
            librdkafka.Assign();
            await librdkafka.PollLoopCaughtUpAsync(HangGuard);
        }

        try
        {
            using var hostBudget = new CancellationTokenSource(HangGuard); // far longer than configured, for a slow machine
            await responses.StopAsync(hostBudget.Token);
            await workers.StopAsync(hostBudget.Token);

            Assert.Equal(["queued-1", "queued-2"], producer.Publishes.Select(copy => copy.Payload).Order());
            Assert.Empty(librdkafka.StoredOffsets); // the response is handled again by whoever gets its partition
        }
        finally
        {
            never.SetResult();
        }
    }

    /// <summary>The stop says that it waits, and does. Without that, it would be over within a moment.</summary>
    private static async Task AssertItWaitsForTheJobAsync(Task stopping, CollectingLogger logger)
    {
        await KafkaTestData.WaitUntilAsync(
            () => stopping.IsCompleted || logger.Messages.Any(message => message.Contains("still waits for", StringComparison.Ordinal)),
            HangGuard);
        Assert.False(stopping.IsCompleted, "the stop ended with the job still running");
    }

    [Fact]
    public async Task AnEarlyAckStop_LeavesTheGroupAtOnce_AndDrainsItsQueueBesideThat()
    {
        // What is queued is committed already, so nothing ties this member to its partitions any more.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 1, "running"));
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 2, "queued"));
        var producer = new FakeKafkaProducerClient();
        var release = NewSignal();
        var handled = new ConcurrentQueue<string>();
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            async job =>
            {
                if (job == "running")
                    await release.Task;
                handled.Enqueue(job);
            },
            options =>
            {
                options.HostShutdownTimeout = TimeSpan.FromMinutes(10);
                options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromMinutes(5));
            },
            producer);
        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 2, HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => consumer.Closed, HangGuard);
            Assert.False(stopping.IsCompleted);
            Assert.Empty(handled);
        }
        finally
        {
            release.TrySetResult();
            await stopping.WaitAsync(HangGuard);
        }

        Assert.Equal(["running", "queued"], handled);
        Assert.Empty(producer.Publishes);
    }

    [Fact]
    public async Task AnEarlyAckStop_BeginsItsDrain_WhileThePollUnderWayHasNotReturned()
    {
        // Startup checks the drain against the host's budget. A poll takes no token, so a drain that began
        // only after it spent up to a whole PollTimeout that nobody had counted.
        var consumer = new HoldablePolls(new FakeKafkaConsumerClient());
        var logger = new CollectingLogger();
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            _ => Task.CompletedTask,
            options => options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(5)),
            logger: logger);
        await subscriber.StartAsync(CancellationToken.None);
        consumer.HoldPolls();
        await consumer.PollHeld.WaitAsync(HangGuard);

        var stopping = subscriber.StopAsync(CancellationToken.None);
        try
        {
            await logger.WaitForAsync("Draining Kafka ACK-after-enqueue dispatcher");
        }
        finally
        {
            consumer.LetGo();
            await stopping.WaitAsync(HangGuard);
        }
    }

    [Fact]
    public async Task AnIdlePoll_NeverOutlastsASecond_WhateverThePollTimeout()
    {
        // Copied from the long-poll wait of another broker, 20 s here were also how late a stop was noticed.
        var consumer = new HoldablePolls(new FakeKafkaConsumerClient());
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            _ => Task.CompletedTask,
            options => options.WorkerSubscriber.PollTimeout = TimeSpan.FromSeconds(20));

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.LongestWait > TimeSpan.Zero, HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(TimeSpan.FromSeconds(1), consumer.LongestWait);
    }

    [Fact]
    public async Task AnEarlyAckStop_DoesNotWaitOutTheBurialOfAMalformedMessage()
    {
        // That burial holds the poll thread for up to a quarter of max.poll.interval.ms, 75 s here. Its
        // offset is not stored, so the message is buried by whoever consumes it next.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 5, payload: ""));
        var burying = NewSignal();
        var answer = NewSignal();
        var producer = new FakeKafkaProducerClient
        {
            PublishDelay = _ =>
            {
                burying.TrySetResult();
                return answer.Task;
            }
        };
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            _ => Task.CompletedTask,
            options => options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(4)),
            producer);
        await subscriber.StartAsync(CancellationToken.None);
        await burying.Task.WaitAsync(HangGuard);

        try
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

            Assert.Empty(consumer.StoredOffsets);
            Assert.True(consumer.Closed);
        }
        finally
        {
            answer.TrySetResult();
        }
    }

    // ---------- a full background queue ----------

    [Fact]
    public async Task AFullQueueThatFreesASlotInTime_DoesNotPauseTheAssignment()
    {
        // A pause makes the client throw away everything it has fetched, and the first message after it can
        // take a second to arrive: megabytes and a second for every handful of short jobs.
        const int jobs = 6;
        var consumer = new FakeKafkaConsumerClient();
        for (var job = 1; job <= jobs; job++)
            consumer.Enqueue(KafkaTestData.Message(Topic, offset: job, job.ToString()));
        var finish = Enumerable.Range(0, jobs + 1).Select(_ => NewSignal()).ToArray();
        var handled = new ConcurrentQueue<string>();
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            async job =>
            {
                await finish[int.Parse(job)].Task;
                handled.Enqueue(job);
            },
            options =>
            {
                options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 1, TimeSpan.FromSeconds(5));
                options.WorkerSubscriber.DetachHandlerAfter = HangGuard;
            });
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            for (var job = 1; job <= jobs; job++)
            {
                // This one runs, and the next one, if there is one, fills the queue.
                var taken = Math.Min(job + 1, jobs);
                await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count >= taken, HangGuard);
                finish[job].SetResult();
            }

            await KafkaTestData.WaitUntilAsync(() => handled.Count == jobs, HangGuard);
            Assert.Equal(0, consumer.PauseCount);
        }
        finally
        {
            foreach (var signal in finish)
                signal.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TheWaitForAFreeSlot_NeverCostsTheMemberItsPlaceInTheGroup()
    {
        // Early ACK has always accepted any DetachHandlerAfter, because it had no meaning there. Taken
        // literally now, this one would keep the poll thread from polling for ten minutes.
        var release = NewSignal();
        var subscriberOptions = new KafkaSubscriberOptions
        {
            DetachHandlerAfter = TimeSpan.FromMinutes(10),
            MaxPollInterval = TimeSpan.FromSeconds(4),
            PollTimeout = TimeSpan.FromSeconds(1)
        }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 1, TimeSpan.FromSeconds(5));
        var dispatcher = KafkaMessageDispatcher.Create(
            (_, _) => release.Task,
            new FakeKafkaConsumerClient(),
            new FakeKafkaProducerClient(),
            KafkaTestData.NewOptions(),
            subscriberOptions,
            NullLogger.Instance,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker);
        try
        {
            dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 1), CancellationToken.None);
            await KafkaTestData.WaitUntilAsync(() => dispatcher.CanAcceptMore, HangGuard); // it runs
            dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 2), CancellationToken.None); // and this one fills the queue

            Assert.False(await Task.Run(() => dispatcher.WaitForRoom(CancellationToken.None)).WaitAsync(HangGuard));
        }
        finally
        {
            release.SetResult();
            await dispatcher.DisposeAsync();
        }
    }

    [Fact]
    public async Task AfterAPause_FetchingResumes_OnlyOnceTheQueueIsHalfEmpty()
    {
        // Resumed at the first free slot, the client fetched its whole buffer again to hand out one message.
        const int jobs = 7;
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 1, "1"));
        var finish = Enumerable.Range(0, jobs + 1).Select(_ => NewSignal()).ToArray();
        var started = new ConcurrentQueue<string>();
        using var subscriber = CreateWorkerSubscriber(
            consumer,
            job =>
            {
                started.Enqueue(job);
                return finish[int.Parse(job)].Task;
            },
            options =>
            {
                options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4, TimeSpan.FromSeconds(5));
                options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.Zero; // pause at once
            });
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => started.Contains("1"), HangGuard);
            for (var job = 2; job <= jobs; job++)
                consumer.Enqueue(KafkaTestData.Message(Topic, offset: job, job.ToString()));

            // 1 runs, 2 to 5 fill the queue, 6 and 7 are still at the broker.
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 5 && consumer.Paused, HangGuard);

            finish[1].SetResult();
            await KafkaTestData.WaitUntilAsync(() => started.Contains("2"), HangGuard); // three left, one slot free
            var ticks = consumer.PauseCount;
            await KafkaTestData.WaitUntilAsync(() => consumer.PauseCount >= ticks + 3, HangGuard);
            Assert.Equal(0, consumer.ResumeCount);

            finish[2].SetResult(); // two left: half of the capacity
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == jobs, HangGuard);
            Assert.Equal(1, consumer.ResumeCount);
        }
        finally
        {
            foreach (var signal in finish)
                signal.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task APartitionGainedWhileTheQueueIsFull_DoesNotParkThePollThread_AndItsMessageRunsInTurn()
    {
        // The poll that runs the rebalance goes on waiting for a message, and can return the first one of a
        // partition that no pause covered yet. Written to the full queue, it held the poll thread until a
        // worker was free, and past max.poll.interval.ms the member was evicted, rebuilt, and held again.
        await using var replica = await SaturatedReplica.StartAsync();

        await replica.GainAnotherPartitionAsync();
        Assert.DoesNotContain(replica.Librdkafka.StoredOffsets, stored => stored.Partition == 1); // not taken yet, so not committed

        replica.Release.SetResult();
        await KafkaTestData.WaitUntilAsync(() => replica.Handled.Count == 3, HangGuard);

        Assert.Equal(["job-1", "job-2", "gained"], replica.Handled);
        Assert.Contains((1, 8L), replica.Librdkafka.StoredOffsets);
    }

    [Fact]
    public async Task AMessageKeptAside_IsDropped_WhenItsPartitionMovesOn()
    {
        // It was never committed: the partition's next owner consumes it, and run here as well it would run twice.
        await using var replica = await SaturatedReplica.StartAsync();
        await replica.GainAnotherPartitionAsync();

        replica.Librdkafka.RevokeAll();
        replica.Librdkafka.Assign(0);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        replica.Release.SetResult();
        replica.Librdkafka.Enqueue(partition: 0, offset: 3, "job-3");
        await KafkaTestData.WaitUntilAsync(() => replica.Handled.Contains("job-3"), HangGuard);

        Assert.Equal(["job-1", "job-2", "job-3"], replica.Handled);
        Assert.DoesNotContain(replica.Librdkafka.StoredOffsets, stored => stored.Partition == 1);
    }

    [Fact]
    public async Task AMessageKeptAside_IsLeftToThePartitionsNextOwner_ByAStop()
    {
        await using var replica = await SaturatedReplica.StartAsync();
        await replica.GainAnotherPartitionAsync();

        var stopping = replica.StopAsync();
        replica.Release.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["job-1", "job-2"], replica.Handled);
        Assert.DoesNotContain(replica.Librdkafka.StoredOffsets, stored => stored.Partition == 1);
        Assert.True(replica.Librdkafka.Closed);
    }

    // ---------- helpers ----------

    /// <summary>An early-ACK replica on partition 0: one job runs until the test releases it, a second one fills the queue.</summary>
    private sealed class SaturatedReplica : IAsyncDisposable
    {
        private readonly KafkaWorkerSubscriber _subscriber;

        private SaturatedReplica()
            => _subscriber = CreateWorkerSubscriber(
                Librdkafka.Adapter,
                async job =>
                {
                    await Release.Task;
                    Handled.Enqueue(job);
                },
                options => options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 1, TimeSpan.FromSeconds(5)));

        public RebalancingKafkaConsumer Librdkafka { get; } = new(Topic, 0);

        public TaskCompletionSource Release { get; } = NewSignal();

        public ConcurrentQueue<string> Handled { get; } = new();

        public static async Task<SaturatedReplica> StartAsync()
        {
            var replica = new SaturatedReplica();
            replica.Librdkafka.Enqueue(partition: 0, offset: 1, "job-1");
            replica.Librdkafka.Enqueue(partition: 0, offset: 2, "job-2");
            replica.Librdkafka.Enqueue(partition: 1, offset: 7, "gained");
            await replica._subscriber.StartAsync(CancellationToken.None);
            await KafkaTestData.WaitUntilAsync(() => replica.Librdkafka.PendingMessages == 1 && replica.Librdkafka.IsPaused(0), HangGuard);
            await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
            return replica;
        }

        /// <summary>A peer leaves: the group gives partition 0 back and partition 1, with its backlog, as well.</summary>
        public async Task GainAnotherPartitionAsync()
        {
            Librdkafka.RevokeAll();
            Librdkafka.Assign(0, 1);
            await Librdkafka.PollLoopCaughtUpAsync(HangGuard);
            Assert.Equal(0, Librdkafka.PendingMessages); // consumed in the very poll that ran the rebalance
        }

        public Task StopAsync() => _subscriber.StopAsync(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            Release.TrySetResult();
            await StopAsync();
            _subscriber.Dispose();
        }
    }

    /// <summary>A client whose polls, once held, do not return before the test lets them.</summary>
    private sealed class HoldablePolls(FakeKafkaConsumerClient inner) : IKafkaConsumerClient
    {
        private readonly TaskCompletionSource _held = NewSignal();
        private readonly TaskCompletionSource _letGo = NewSignal();
        private volatile bool _hold;
        private long _longestWait;

        /// <summary>Completes once a poll is being held.</summary>
        public Task PollHeld => _held.Task;

        /// <summary>The longest wait any poll was asked for.</summary>
        public TimeSpan LongestWait => TimeSpan.FromTicks(Volatile.Read(ref _longestWait));

        public void HoldPolls() => _hold = true;

        public void LetGo() => _letGo.TrySetResult();

        public KafkaIncomingMessage? Consume(TimeSpan maxWait)
        {
            Volatile.Write(ref _longestWait, Math.Max(_longestWait, maxWait.Ticks));
            if (_hold)
            {
                _held.TrySetResult();
                _letGo.Task.Wait();
            }

            return inner.Consume(maxWait);
        }

        public void Subscribe(string topic) => inner.Subscribe(topic);

        public void StoreOffset(string topic, int partition, long offset) => inner.StoreOffset(topic, partition, offset);

        public long GetAssignmentGeneration(string topic, int partition) => inner.GetAssignmentGeneration(topic, partition);

        public void PauseAssignment() => inner.PauseAssignment();

        public void ResumeAssignment() => inner.ResumeAssignment();

        public void PausePartition(string topic, int partition) => inner.PausePartition(topic, partition);

        public void ResumePartition(string topic, int partition) => inner.ResumePartition(topic, partition);

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static KafkaWorkerSubscriber CreateWorkerSubscriber(
        IKafkaConsumerClient consumer,
        Func<string, Task> handle,
        Action<KafkaAsyncResponseTransportOptions>? configure = null,
        IKafkaProducerClient? producer = null,
        CollectingLogger? logger = null,
        IKafkaConsumerClient? rebuilt = null)
        => new(
            Options.Create(NewOptions(configure)),
            rebuilt is null ? new FakeKafkaConsumerClientFactory(consumer) : new FakeKafkaConsumerClientFactory(consumer, rebuilt),
            producer ?? new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            new DelegateIngress(handle),
            logger?.For<KafkaWorkerSubscriber>() ?? NullLogger<KafkaWorkerSubscriber>.Instance);

    private static KafkaAsyncResponseTransportOptions NewOptions(Action<KafkaAsyncResponseTransportOptions>? configure)
    {
        var options = KafkaTestData.NewOptions();
        options.WorkerTopic = Topic;
        options.CreateTopics = false;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
        foreach (var subscriber in new[] { options.WorkerSubscriber, options.ResponseSubscriber })
        {
            subscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
            subscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
            subscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        }

        configure?.Invoke(options);
        return options;
    }

    private sealed class DelegateIngress(Func<string, Task> handle, Func<string, Task>? handleResponse = null) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handleResponse?.Invoke(messageJson) ?? Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }
}
