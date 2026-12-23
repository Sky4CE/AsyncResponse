using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.InteropServices;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 regressions for the Kafka transport. The producer tests run the real client against
/// librdkafka's own in-process mock cluster (loopback listeners, no container), because what they pin
/// is the client's behaviour: that it refuses every produce after a fatal error, and which partition
/// it picks for a record without a key.
/// </summary>
public sealed class Round68KafkaTests
{
    private const string Topic = "workers";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly FieldInfo ProducerField = typeof(KafkaProducerClientAdapter)
        .GetField("_producer", BindingFlags.Instance | BindingFlags.NonPublic)!;

    private static readonly PropertyInfo ProducerProperty = typeof(KafkaProducerClientAdapter)
        .GetProperty("Producer", BindingFlags.Instance | BindingFlags.NonPublic)!;

    // ---------- the shared producer ----------

    [Fact]
    public async Task AFatalProducerError_IsFollowedByANewProducer_NotByAPermanentRefusal()
    {
        // Red-on-old: the adapter kept the dead producer for the life of the process, so the last
        // publish failed with the same error although the cluster was healthy again.
        using var cluster = new MockCluster();
        cluster.CreateTopic(Topic, partitions: 1);
        var clock = new VirtualTimeProvider();
        using var adapter = new KafkaProducerClientAdapter(cluster.TransportOptions(), clock: clock);
        await PublishAsync(adapter);

        // What a broker answers once: the partition lost its tail, and the producer's sequence with it.
        cluster.FailNext(MockCluster.Produce, ErrorCode.OutOfOrderSequenceNumber);
        await Assert.ThrowsAnyAsync<KafkaException>(() => PublishAsync(adapter));

        clock.Advance(TimeSpan.FromSeconds(1));
        await PublishAsync(adapter);
    }

    [Fact]
    public async Task AProducerRefusedFromTheStart_IsReplacedAtMostOnceASecond_AndRecoversOnceItIsAccepted()
    {
        // Red-on-old: a producer id refused once (the ACL for idempotent writes was missing when the
        // first job was published) was final, so the last publish failed after the ACL was granted.
        // The floor is what keeps a lasting refusal from building a native client per publish.
        using var cluster = new MockCluster();
        cluster.CreateTopic(Topic, partitions: 1);
        cluster.FailNext(MockCluster.InitProducerId, ErrorCode.ClusterAuthorizationFailed);
        var builds = 0;
        var options = cluster.TransportOptions();
        options.ConfigureProducer = _ => Interlocked.Increment(ref builds);
        var clock = new VirtualTimeProvider();
        using var adapter = new KafkaProducerClientAdapter(options, clock: clock);

        await Assert.ThrowsAnyAsync<KafkaException>(() => PublishAsync(adapter));
        await Assert.ThrowsAnyAsync<KafkaException>(() => PublishAsync(adapter));
        Assert.Equal(1, builds);

        clock.Advance(TimeSpan.FromSeconds(1));
        await PublishAsync(adapter);
        Assert.Equal(2, builds);
    }

    [Fact]
    public async Task AReplacedProducer_IsDisposedOnlyOnceItOwesNobodyADeliveryReport()
    {
        // Guards the replacement itself: a publish whose batch was in flight when the fatal error was
        // raised still awaits its report from the dead instance, and would wait for ever if that were
        // disposed first. (Old code never replaced a producer at all.)
        var options = KafkaTestData.NewOptions();
        options.OperationTimeout = TimeSpan.FromMilliseconds(100);
        using var adapter = new KafkaProducerClientAdapter(options);
        var owedReports = 3;
        var owedAtDispose = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dead = new Mock<IProducer<string?, byte[]>>();
        dead.Setup(producer => producer.Flush(It.IsAny<TimeSpan>())).Returns(() => Interlocked.Decrement(ref owedReports));
        dead.Setup(producer => producer.Dispose()).Callback(() => owedAtDispose.TrySetResult(Volatile.Read(ref owedReports)));
        ProducerField.SetValue(adapter, dead.Object);

        adapter.OnProducerError(dead.Object, new Error(ErrorCode.Local_Fatal));
        var replacement = ProducerProperty.GetValue(adapter);

        Assert.NotNull(replacement);
        Assert.NotSame(dead.Object, replacement);
        Assert.Equal(0, await owedAtDispose.Task.WaitAsync(HangGuard));
    }

    [Fact]
    public void ANonFatalClientError_ReachesTheLogger_AndLeavesTheProducerInUse()
    {
        // Guards the callback itself: librdkafka stops logging its errors once one is registered, so
        // an outage it rides out must be logged here, and must not cost the producer.
        var logger = new CollectingLogger();
        using var adapter = new KafkaProducerClientAdapter(KafkaTestData.NewOptions(), logger);
        var producer = new Mock<IProducer<string?, byte[]>>();
        producer.SetupGet(client => client.Name).Returns("client-a#producer-1");
        ProducerField.SetValue(adapter, producer.Object);

        adapter.OnProducerError(producer.Object, new Error(ErrorCode.Local_AllBrokersDown, "1/1 brokers are down"));

        Assert.Contains(logger.Messages, message => message.Contains("client-a#producer-1", StringComparison.Ordinal)
            && message.Contains("1/1 brokers are down", StringComparison.Ordinal));
        Assert.Same(producer.Object, ProducerProperty.GetValue(adapter));
    }

    [Fact]
    public async Task KeylessJobsPublishedTogether_AreSpreadOverThePartitions()
    {
        // Red-on-old: librdkafka's default sends every keyless record published within 10 ms to one
        // partition, so all 64 landed on a single one and ran one after the other. A partition per
        // job makes fewer than five distinct ones out of eight practically impossible.
        using var cluster = new MockCluster();
        cluster.CreateTopic(Topic, partitions: 8);
        using var adapter = new KafkaProducerClientAdapter(cluster.TransportOptions());
        // Until the client knows the partitions' leaders it draws a partition per record even with the
        // default, so a burst that is also the first publish is spread on the old code too.
        await PublishAsync(adapter);

        var published = await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => PublishAsync(adapter)));

        Assert.InRange(published.Select(result => result.Partition).Distinct().Count(), 5, 8);
    }

    // ---------- burial ----------

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AHandlerFailureWhoseMessageCannotBeRead_IsStillDeadLettered(bool earlyAck, bool nullMessage)
    {
        // Red-on-old: the burial read Exception.Message unguarded. A getter that throws or returns
        // null failed it every time, dead-letter topic healthy or not: ack-after-handler never got
        // past the message, and under early ACK the only copy of the job was lost.
        Exception failure = nullMessage ? new NullMessageException() : new ThrowingMessageException();
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var subscriberOptions = new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 };
        if (earlyAck)
            subscriberOptions.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher((_, _) => throw failure, subscriberOptions, consumer, producer);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 4), CancellationToken.None).WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => producer.Publishes.Count == 1, HangGuard);

        var copy = Assert.Single(producer.Publishes);
        Assert.Equal(failure.GetType().Name, FakeKafkaProducerClient.Header(copy.Headers, "exceptionMessage"));
        Assert.Equal(4, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task AFailingBurial_HoldsOnlyItsPartition_AndNeverRunsTheHandlerAgain()
    {
        // Red-on-old: the failed burial faulted the poll loop. The consumer was rebuilt every cycle,
        // the long job on the other partition was abandoned with its offset unstored and started
        // again beside itself, and the poison handler ran again on every restart.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 0, offset: 10, "poison"));
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 0, offset: 11, "behind-poison"));
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 1, offset: 20, "long"));
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 1, offset: 21, "after-long"));
        var factory = new FakeKafkaConsumerClientFactory(consumer);
        var producer = new FakeKafkaProducerClient { PublishException = new InvalidOperationException("dead-letter topic gone") };
        var releaseLong = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();
        using var subscriber = CreateWorkerSubscriber(factory, producer, async payload =>
        {
            handled.Enqueue(payload);
            if (payload == "poison")
                throw new InvalidOperationException("handler boom");
            if (payload == "long")
                await releaseLong.Task;
        });

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => producer.PublishAttempts >= 3 && handled.Contains("long"), HangGuard);
            releaseLong.SetResult();
            await KafkaTestData.WaitUntilAsync(() => handled.Contains("after-long") && consumer.StoredOffsets.Count == 2, HangGuard);

            // The healthy partition moved on, on the first and only consumer; the other one is held.
            Assert.Single(factory.CreatedRoles);
            Assert.DoesNotContain("behind-poison", handled);
            Assert.DoesNotContain(consumer.StoredOffsets, stored => stored.Partition == 0);

            // The dead-letter topic is back: the partition moves on by itself.
            producer.PublishException = null;
            await KafkaTestData.WaitUntilAsync(() => handled.Contains("behind-poison") && consumer.StoredOffsets.Count == 4, HangGuard);
        }
        finally
        {
            releaseLong.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(4, handled.Count); // each message ran once, the poison one included
        Assert.Single(factory.CreatedRoles);
        var copy = Assert.Single(producer.Publishes);
        Assert.Equal("10", FakeKafkaProducerClient.Header(copy.Headers, "sourceOffset"));
        Assert.Equal("1", FakeKafkaProducerClient.Header(copy.Headers, "attempts"));
        Assert.Equal("handler boom", FakeKafkaProducerClient.Header(copy.Headers, "exceptionMessage"));
    }

    [Fact]
    public async Task AStalledBurial_KeepsNamingItsRemedy_AndTheStopEndsItWithTheOffsetUnstored()
    {
        // Red-on-old: the first failed burial threw out of the dispatch instead of being tried again.
        // The copy here can never fit the producer's limit, so the remedy is the size, not the topic.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new CollectingLogger();
        var options = KafkaTestData.NewOptions();
        options.ConfigureProducer = config => config.MessageMaxBytes = 10_000;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        using var stopping = new CancellationTokenSource();
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("handler boom"),
            new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 },
            consumer,
            producer,
            options,
            logger);

        var settling = dispatcher.HandleAsync(
            KafkaTestData.Delivery(Topic, offset: 1, payload: new string('p', 9_900)),
            stopping.Token);
        await logger.WaitForAsync("raise the producer's message.max.bytes", occurrences: 2);
        Assert.False(settling.IsCompleted);

        await stopping.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => settling.WaitAsync(HangGuard));

        Assert.Equal(0, producer.PublishAttempts);
        Assert.Empty(consumer.StoredOffsets);
    }

    [Fact]
    public async Task AMalformedMessagesBurial_ThatGetsNoAnswer_HoldsItsPartition_NotThePollLoop()
    {
        // Red-on-old: that burial ran on the poll thread, so no other partition was served while it
        // waited for the dead-letter topic, and once it failed the consumer was rebuilt.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 0, offset: 5, payload: ""));
        consumer.Enqueue(KafkaTestData.MessageOn(Topic, partition: 1, offset: 6, "fine"));
        var factory = new FakeKafkaConsumerClientFactory(consumer);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        var producer = new FakeKafkaProducerClient
        {
            PublishDelay = _ =>
            {
                Interlocked.Increment(ref attempts);
                return answer.Task;
            }
        };
        using var subscriber = CreateWorkerSubscriber(factory, producer, _ => Task.CompletedTask);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // Partition 1 is served while the burial on partition 0 still waits for its answer.
            await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref attempts) == 1 && consumer.StoredOffsets.Count == 1, HangGuard);
            Assert.Equal(new FakeKafkaConsumerClient.StoredOffset(Topic, 1, 6), Assert.Single(consumer.StoredOffsets));
            Assert.True(consumer.IsPartitionPaused(0));

            answer.SetException(new InvalidOperationException("dead-letter topic gone"));
            await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref attempts) >= 3, HangGuard);
            Assert.Single(consumer.StoredOffsets);

            producer.PublishDelay = null;
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 2, HangGuard);
        }
        finally
        {
            answer.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(new FakeKafkaConsumerClient.StoredOffset(Topic, 0, 5), consumer.StoredOffsets[1]);
        Assert.Single(producer.Publishes);
        Assert.Single(factory.CreatedRoles);
    }

    // ---------- stop ----------

    [Fact]
    public async Task AStop_StoresTheOffsetOfAHandlerThatFinishedBehindOneStillRunning()
    {
        // Red-on-old: the stop awaited the detached handlers one after the other, in the order they
        // were detached, so partition 1's offset was not stored before partition 0's handler ended —
        // never, when the host's shutdown budget ended first, and the finished job ran again.
        var consumer = new FakeKafkaConsumerClient();
        var stillRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = CreateDispatcher(
            (delivery, _) => delivery.Partition == 0 ? stillRunning.Task : finishing.Task,
            new KafkaSubscriberOptions { DetachHandlerAfter = TimeSpan.Zero },
            consumer,
            new FakeKafkaProducerClient());
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10, partition: 0), CancellationToken.None);
        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 20, partition: 1), CancellationToken.None);

        var stop = dispatcher.DisposeAsync().AsTask();
        try
        {
            finishing.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1, HangGuard);

            Assert.Equal(new FakeKafkaConsumerClient.StoredOffset(Topic, 1, 20), Assert.Single(consumer.StoredOffsets));
            Assert.False(stop.IsCompleted);
        }
        finally
        {
            stillRunning.TrySetResult();
        }

        await stop.WaitAsync(HangGuard);
        Assert.Equal(new FakeKafkaConsumerClient.StoredOffset(Topic, 0, 10), consumer.StoredOffsets[1]);
    }

    [Fact]
    public async Task OnceTheHostBeginsStopping_AWorkerWithNothingRunning_LeavesItsGroupBeforeItsOwnStop()
    {
        // Red-on-old: the consumer stayed in its group, partitions paused, until the subscriber's own
        // stop. That is the last one of the host, so for as long as a web host drained its requests no
        // replica ran the jobs of those partitions.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message(Topic, offset: 1, "job"));
        var factory = new FakeKafkaConsumerClientFactory(consumer);
        using var subscriber = CreateWorkerSubscriber(factory, new FakeKafkaProducerClient(), _ => Task.CompletedTask, host);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1, HangGuard);
            Assert.False(consumer.Closed);

            host.StopApplication();
            await KafkaTestData.WaitUntilAsync(() => consumer.Closed, HangGuard);
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Single(factory.CreatedRoles); // it left; the supervisor did not rebuild it
        Assert.Single(consumer.StoredOffsets);
    }

    [Fact]
    public async Task AHostStop_APartitionHandedStraightBack_KeepsItsRunningJob_HoweverManyReplicasLeaveFirst()
    {
        // Red-on-old: the stop re-asserted its pause on every poll, so a partition handed back never
        // fetched again, and a message it did deliver was skipped unread. The job still running on it
        // was taken for an orphan: its offset was dropped and it ran again after the deploy. Every idle
        // replica that leaves early sets off such a rebalance, hence two in a row.
        await using var replica = new BusyReplica(0, 1);
        await replica.StartAsync();
        replica.Host.StopApplication();
        await KafkaTestData.WaitUntilAsync(() => replica.Librdkafka.IsPaused(1), HangGuard); // nothing new is taken
        replica.Librdkafka.Enqueue(partition: 1, offset: 5, "published after the stop began");

        for (var leaving = 0; leaving < 2; leaving++)
        {
            replica.Librdkafka.RevokeAll();
            replica.Librdkafka.Assign(0, 1);
            await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);

            // The re-fetch from the committed offset arrives only now, with the stop's pause
            // re-asserted since the assignment. It is consumed; what is left is partition 1's message.
            replica.Librdkafka.Enqueue(partition: 0, offset: 10, "job");
            await KafkaTestData.WaitUntilAsync(() => replica.Librdkafka.PendingMessages == 1, HangGuard);
        }

        Assert.False(replica.Librdkafka.Closed); // the job is still running
        replica.FinishJob();
        await replica.LeftItsGroupAsync();

        Assert.Equal((0, 11L), Assert.Single(replica.Librdkafka.StoredOffsets));
        Assert.Equal(["job"], replica.Started);
    }

    [Fact]
    public async Task AHostStop_AJobThatFinishesWhileItsPartitionIsAway_IsCommittedOnceThePartitionIsBack()
    {
        // Red-on-old: a finished job whose partition had been revoked lost its offset on the next
        // poll, although the rebalance was still under way and about to hand the partition back.
        await using var replica = new BusyReplica(0);
        await replica.StartAsync();
        replica.Host.StopApplication();
        replica.Librdkafka.RevokeAll();
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);

        replica.FinishJob();
        await replica.JobFinished.WaitAsync(HangGuard);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        Assert.False(replica.Librdkafka.Closed); // the group has not decided yet who gets the partition

        replica.Librdkafka.Assign(0);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        Assert.False(replica.Librdkafka.Closed); // it is back, but may have been committed further meanwhile
        replica.Librdkafka.Enqueue(partition: 0, offset: 10, "job");
        await replica.LeftItsGroupAsync();

        Assert.Equal((0, 11L), Assert.Single(replica.Librdkafka.StoredOffsets));
        Assert.Equal(["job"], replica.Started);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AHostStop_AFinishedJobWhosePartitionWentToAnotherReplica_IsCommittedIfItComesBackInTime(bool comesBack)
    {
        // Three replicas stop together. The idle one leaves first, and the assignor deals all partitions
        // out again: partition 0 goes from this replica to the third one, which is stopping as well,
        // starts nothing, and gives the partition up when it leaves in its turn. Red-on-old (when it
        // comes back): the finished job was forgotten as soon as its partition was gone, so it ran again
        // after the deploy although this replica was still in the group for its other job.
        await using var replica = new BusyReplica(0, 1);
        await replica.StartAsync();
        await replica.StartOtherJobAsync(partition: 1, offset: 20);
        replica.Host.StopApplication();

        replica.Librdkafka.RevokeAll();
        replica.Librdkafka.Assign(1);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard); // gone before the job finishes
        replica.FinishJob();
        await replica.JobFinished.WaitAsync(HangGuard);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        Assert.False(replica.Librdkafka.Closed); // the other job is still running
        Assert.Empty(replica.Librdkafka.StoredOffsets);

        if (comesBack)
        {
            replica.Librdkafka.RevokeAll();
            replica.Librdkafka.Assign(0, 1);
            await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
            replica.Librdkafka.Enqueue(partition: 0, offset: 10, "job"); // re-fetched from the committed offset
        }

        // The other job ends, and with it the reason to stay: the finished one does not count as one.
        replica.Librdkafka.Enqueue(partition: 1, offset: 20, BusyReplica.OtherJob);
        replica.FinishOtherJob();
        await replica.LeftItsGroupAsync();

        (int, long)[] committed = comesBack ? [(0, 11), (1, 21)] : [(1, 21)];
        Assert.Equal(committed, replica.Librdkafka.StoredOffsets.Order());
        Assert.Equal(["job", BusyReplica.OtherJob], replica.Started);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AHostStop_AJobWhosePartitionWentToAnotherMember_DoesNotKeepTheReplicaInItsGroup(bool beforeTheStop)
    {
        // Red-on-old: the orphaned job counted as one to wait for until it ended, so no live replica
        // could run the jobs of the partitions this one still held.
        await using var replica = new BusyReplica(0, 1);
        await replica.StartAsync();
        if (!beforeTheStop)
            replica.Host.StopApplication();

        // Another member gets partition 0; during the stop this one is left with nothing at all.
        int[] stillAssigned = beforeTheStop ? [1] : [];
        replica.Librdkafka.RevokeAll();
        replica.Librdkafka.Assign(stillAssigned);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        if (beforeTheStop)
        {
            Assert.False(replica.Librdkafka.Closed);
            replica.Host.StopApplication();
        }

        await replica.LeftItsGroupAsync();

        Assert.False(replica.JobFinished.IsCompleted); // it left with the job still running
        Assert.Empty(replica.Librdkafka.StoredOffsets); // whoever has the partition now runs it again
    }

    [Fact]
    public async Task AHostStop_AMessageConsumedAfterItBegan_IsNotStarted_EvenWhenItSupersedesTheRunningJob()
    {
        // The other verdict a partition's first message can give: the member that held it meanwhile
        // has committed past the running job. That job's offset must never be stored, and the message,
        // consumed after the stop began, must not be started in its place. Red-on-old: the message was
        // never looked at, so the superseded job kept the replica in its group.
        await using var replica = new BusyReplica(0);
        await replica.StartAsync();
        replica.Host.StopApplication();
        replica.Librdkafka.RevokeAll();
        replica.Librdkafka.Assign(0);
        await replica.Librdkafka.PollLoopCaughtUpAsync(HangGuard);
        replica.Librdkafka.Enqueue(partition: 0, offset: 11, "next");
        await replica.LeftItsGroupAsync();

        Assert.Equal(0, replica.Librdkafka.PendingMessages); // consumed
        Assert.Equal(["job"], replica.Started); // and not started
        Assert.Empty(replica.Librdkafka.StoredOffsets);
    }

    // ---------- helpers ----------

    /// <summary>
    /// A replica with the real poll loop and the real consumer adapter over a scripted client. Started,
    /// it runs one job, partition 0 offset 10, which has outlived its inline wait and is detached.
    /// </summary>
    private sealed class BusyReplica : IAsyncDisposable
    {
        /// <summary>The payload of the second job a test can give the replica, which ends on its own.</summary>
        public const string OtherJob = "other job";

        private readonly TaskCompletionSource _finish = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _finishOther = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly KafkaWorkerSubscriber _subscriber;

        public BusyReplica(params int[] partitions)
        {
            Librdkafka = new RebalancingKafkaConsumer(Topic, partitions);
            _subscriber = CreateWorkerSubscriber(
                new FakeKafkaConsumerClientFactory(Librdkafka.Adapter),
                new FakeKafkaProducerClient(),
                async payload =>
                {
                    Started.Enqueue(payload);
                    if (payload == OtherJob)
                    {
                        await _finishOther.Task;
                        return;
                    }

                    await _finish.Task;
                    _finished.TrySetResult();
                },
                Host);
        }

        public DurableFlowContextTestSupport.StoppingHost Host { get; } = new();

        public RebalancingKafkaConsumer Librdkafka { get; }

        /// <summary>Every job started, in order.</summary>
        public ConcurrentQueue<string> Started { get; } = new();

        public Task JobFinished => _finished.Task;

        public async Task StartAsync()
        {
            Librdkafka.Enqueue(partition: 0, offset: 10, "job");
            await _subscriber.StartAsync(CancellationToken.None);
            await KafkaTestData.WaitUntilAsync(() => Librdkafka.IsPaused(0) && Started.Contains("job"), HangGuard); // detached, and running
        }

        public async Task StartOtherJobAsync(int partition, long offset)
        {
            Librdkafka.Enqueue(partition, offset, OtherJob);
            await KafkaTestData.WaitUntilAsync(() => Librdkafka.IsPaused(partition) && Started.Contains(OtherJob), HangGuard);
        }

        public void FinishJob() => _finish.TrySetResult();

        public void FinishOtherJob() => _finishOther.TrySetResult();

        /// <summary>Waits until it has left on its own, ahead of the subscriber's stop.</summary>
        public Task LeftItsGroupAsync() => KafkaTestData.WaitUntilAsync(() => Librdkafka.Closed, HangGuard);

        public async ValueTask DisposeAsync()
        {
            FinishJob();
            FinishOtherJob();
            await _subscriber.StopAsync(CancellationToken.None);
            _subscriber.Dispose();
            Host.Dispose();
        }
    }

    private static Task<KafkaPublishResult> PublishAsync(KafkaProducerClientAdapter adapter)
        => adapter.PublishAsync(Topic, key: null, [1], [], CancellationToken.None).WaitAsync(HangGuard);

    private static KafkaMessageDispatcher CreateDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        KafkaSubscriberOptions subscriberOptions,
        FakeKafkaConsumerClient consumer,
        FakeKafkaProducerClient producer,
        KafkaAsyncResponseTransportOptions? options = null,
        ILogger? logger = null)
        => KafkaMessageDispatcher.Create(
            handler,
            consumer,
            producer,
            options ?? KafkaTestData.NewOptions(),
            subscriberOptions,
            logger ?? NullLogger.Instance,
            Topic,
            "workers-group",
            KafkaSubscriberRole.Worker);

    private static KafkaWorkerSubscriber CreateWorkerSubscriber(
        FakeKafkaConsumerClientFactory factory,
        FakeKafkaProducerClient producer,
        Func<string, Task> handle,
        IHostApplicationLifetime? host = null)
    {
        var options = KafkaTestData.NewOptions();
        options.WorkerTopic = Topic;
        options.CreateTopics = false;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        options.WorkerSubscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
        options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        return new KafkaWorkerSubscriber(
            Options.Create(options),
            factory,
            producer,
            new FakeKafkaAdminClient(),
            new DelegateIngress(handle),
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);
    }

    private sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    private sealed class ThrowingMessageException : Exception
    {
        public override string Message => throw new InvalidOperationException("message getter");
    }

    private sealed class NullMessageException : Exception
    {
        public override string Message => null!;
    }

    /// <summary>
    /// librdkafka's in-process mock cluster: real protocol, one broker on loopback, failures injected
    /// per request type. Driven through the exports of the very library build the .NET client runs on.
    /// </summary>
    internal sealed class MockCluster : IDisposable
    {
        /// <summary>Kafka protocol request types.</summary>
        public const short Produce = 0;
        public const short InitProducerId = 22;

        private static readonly nint ClientLibrary = LoadClientLibrary();

        private readonly string _bootstrapServers;
        private readonly nint _owner;
        private readonly nint _cluster;

        public MockCluster()
        {
            var configuration = Function<NewConfiguration>("rd_kafka_conf_new")();
            var set = Function<SetOption>("rd_kafka_conf_set");
            if (set(configuration, "test.mock.num.brokers", "1", IntPtr.Zero, UIntPtr.Zero) != 0
                || set(configuration, "log_level", "0", IntPtr.Zero, UIntPtr.Zero) != 0)
            {
                throw new InvalidOperationException("librdkafka refused the mock cluster's configuration.");
            }

            const int producerType = 0;
            _owner = Function<NewClient>("rd_kafka_new")(producerType, configuration, IntPtr.Zero, UIntPtr.Zero);
            if (_owner == IntPtr.Zero)
                throw new InvalidOperationException("librdkafka could not start the mock cluster.");

            _cluster = Function<Lookup>("rd_kafka_handle_mock_cluster")(_owner);
            _bootstrapServers = Marshal.PtrToStringUTF8(Function<Lookup>("rd_kafka_mock_cluster_bootstraps")(_cluster))!;
        }

        public KafkaAsyncResponseTransportOptions TransportOptions() => new() { BootstrapServers = _bootstrapServers };

        public void CreateTopic(string topic, int partitions)
        {
            var error = Function<NewTopic>("rd_kafka_mock_topic_create")(_cluster, topic, partitions, 1);
            if (error != 0)
                throw new InvalidOperationException($"The mock cluster refused topic '{topic}': {(ErrorCode)error}.");
        }

        /// <summary>Answers the next request of one type with an error; the one after it succeeds again.</summary>
        public void FailNext(short requestType, ErrorCode error)
            => Function<PushErrors>("rd_kafka_mock_push_request_errors_array")(_cluster, requestType, 1, [(int)error]);

        public void Dispose() => Function<Release>("rd_kafka_destroy")(_owner);

        private static T Function<T>(string name)
            where T : Delegate
            => Marshal.GetDelegateForFunctionPointer<T>(NativeLibrary.GetExport(ClientLibrary, name));

        /// <summary>
        /// Tried in the .NET client's own order. The default Linux build needs a libsasl2 that Debian
        /// and Ubuntu do not ship; the client then falls back to the next one, and so must this.
        /// </summary>
        private static nint LoadClientLibrary()
        {
            string[] builds = ["librdkafka", "centos8-librdkafka", "alpine-librdkafka"];
            foreach (var build in builds)
            {
                if (NativeLibrary.TryLoad(build, typeof(Library).Assembly, searchPath: null, out var library))
                    return library;
            }

            throw new DllNotFoundException("None of the librdkafka builds could be loaded.");
        }

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate nint NewConfiguration();

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate int SetOption(
            nint configuration,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string name,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string value,
            nint errorText,
            nuint errorTextSize);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate nint NewClient(int type, nint configuration, nint errorText, nuint errorTextSize);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate nint Lookup(nint handle);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate int NewTopic(nint cluster, [MarshalAs(UnmanagedType.LPUTF8Str)] string topic, int partitions, int replicationFactor);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate void PushErrors(nint cluster, short requestType, nuint count, int[] errors);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate void Release(nint client);
    }
}
