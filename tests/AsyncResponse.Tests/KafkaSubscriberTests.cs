using AsyncResponse.Transports.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

public class KafkaSubscriberTests
{
    // The bound on a wait for something that must happen, never a timing under test. Since
    // Microsoft.Extensions.Hosting 10.0.0, BackgroundService.StartAsync queues ExecuteAsync to the
    // thread pool instead of running it inline, so on net10 a subscriber's first poll waits for a
    // pool thread, and on a loaded CI runner that took longer than the 5 s these waits used
    // to allow. A generous bound costs nothing when the message arrives; a real hang still fails.
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task WorkerSubscriber_ForwardsPayloadAndStoresOffset()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 5, payload: "worker-json", ("correlationId", "corr-worker")));

        var ingress = new Mock<IAsyncResponseIngress>();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ingress.Setup(i => i.HandleWorkerMessageAsync("worker-json"))
            .Returns(() =>
            {
                handled.TrySetResult();
                return Task.CompletedTask;
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options =>
        {
            options.WorkerTopic = "workers";
            options.WorkerConsumerGroup = "workers-group";
        });

        await subscriber.StartAsync(CancellationToken.None);
        await handled.Task.WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1);
        await subscriber.StopAsync(CancellationToken.None);

        ingress.Verify(i => i.HandleWorkerMessageAsync("worker-json"), Times.Once);
        Assert.Equal("workers", Assert.Single(consumer.Subscriptions));
        Assert.Equal(new FakeKafkaConsumerClient.StoredOffset("workers", 0, 5), Assert.Single(consumer.StoredOffsets));
        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task ResponseSubscriber_ForwardsPayloadWithHeaderCorrelation()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("responses", offset: 1, payload: """{"State":"ok"}""", ("correlationId", "corr-header")));

        var ingress = new Mock<IAsyncResponseIngress>();
        var handled = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>()))
            .Returns((string _, string? correlationId) =>
            {
                handled.TrySetResult(correlationId);
                return Task.CompletedTask;
            });

        var subscriber = CreateResponseSubscriber(consumer, ingress.Object, options => options.ResponseTopic = "responses");

        await subscriber.StartAsync(CancellationToken.None);
        Assert.Equal("corr-header", await handled.Task.WaitAsync(HangGuard));
        await subscriber.StopAsync(CancellationToken.None);

        ingress.Verify(i => i.HandleResponseMessageAsync("""{"State":"ok"}""", "corr-header"), Times.Once);
        Assert.Equal(KafkaSubscriberRole.ResponseIngress, Assert.Single(FactoryOf(subscriber).CreatedRoles));
    }

    [Fact]
    public async Task ResponseSubscriber_FallsBackToJsonBodyCorrelation()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("responses", offset: 1, payload: """{"CorrelationId":"corr-body"}"""));

        var ingress = new Mock<IAsyncResponseIngress>();
        var handled = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>()))
            .Returns((string _, string? correlationId) =>
            {
                handled.TrySetResult(correlationId);
                return Task.CompletedTask;
            });

        var subscriber = CreateResponseSubscriber(consumer, ingress.Object, options => options.ResponseTopic = "responses");

        await subscriber.StartAsync(CancellationToken.None);
        Assert.Equal("corr-body", await handled.Task.WaitAsync(HangGuard));
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriber_EmptyPayload_DeadLettersWithoutInvokingIngress()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 2, payload: "", ("correlationId", "corr-x")));

        var ingress = new Mock<IAsyncResponseIngress>();
        var producer = new FakeKafkaProducerClient();
        var subscriber = CreateWorkerSubscriber(
            consumer,
            ingress.Object,
            options => options.WorkerTopic = "workers",
            producer);

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => producer.Publishes.Count == 1 && consumer.StoredOffsets.Count == 1);
        await subscriber.StopAsync(CancellationToken.None);

        ingress.Verify(i => i.HandleWorkerMessageAsync(It.IsAny<string>()), Times.Never);
        var dead = Assert.Single(producer.Publishes);
        Assert.Equal("workers.deadletter", dead.Topic);
        Assert.Equal("unprocessable_message", FakeKafkaProducerClient.Header(dead.Headers, "reason"));
        Assert.Equal(2, Assert.Single(consumer.StoredOffsets).Offset);
    }

    [Fact]
    public async Task Subscriber_CreateTopics_ProvisionsTopicAndDeadLetterTopic()
    {
        var consumer = new FakeKafkaConsumerClient();
        var adminClient = new FakeKafkaAdminClient();
        var subscriber = CreateWorkerSubscriber(
            consumer,
            Mock.Of<IAsyncResponseIngress>(),
            options =>
            {
                options.WorkerTopic = "workers";
                options.TopicNumPartitions = 4;
            },
            adminClient: adminClient);

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => adminClient.EnsureTopicsCalls.Count == 1);
        await subscriber.StopAsync(CancellationToken.None);

        var call = Assert.Single(adminClient.EnsureTopicsCalls);
        Assert.Equal(["workers", "workers.deadletter"], call.Topics);
        Assert.Equal(4, call.NumPartitions);
        Assert.Equal(-1, call.ReplicationFactor);
    }

    [Fact]
    public async Task Subscriber_CreateTopicsDisabled_SkipsProvisioning()
    {
        var consumer = new FakeKafkaConsumerClient();
        var adminClient = new FakeKafkaAdminClient();
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "{}"));
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(() =>
            {
                subscribed.TrySetResult();
                return Task.CompletedTask;
            });

        var subscriber = CreateWorkerSubscriber(
            consumer,
            ingress.Object,
            options =>
            {
                options.WorkerTopic = "workers";
                options.CreateTopics = false;
            },
            adminClient: adminClient);

        await subscriber.StartAsync(CancellationToken.None);
        await subscribed.Task.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Empty(adminClient.EnsureTopicsCalls);
    }

    [Fact]
    public async Task Subscriber_CloseFailure_StillDisposesConsumer()
    {
        var consumer = new FakeKafkaConsumerClient
        {
            CloseException = new InvalidOperationException("close failed")
        };
        var subscriber = CreateWorkerSubscriber(
            consumer,
            Mock.Of<IAsyncResponseIngress>(),
            options => options.WorkerTopic = "workers");

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => consumer.Subscriptions.Count == 1);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task Subscriber_RestartsWithFreshConsumerAfterConsumeFailure()
    {
        var failingConsumer = new FakeKafkaConsumerClient
        {
            NextConsumeException = new InvalidOperationException("broker hiccup")
        };
        var recoveredConsumer = new FakeKafkaConsumerClient();
        recoveredConsumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "worker-json"));

        var ingress = new Mock<IAsyncResponseIngress>();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ingress.Setup(i => i.HandleWorkerMessageAsync("worker-json"))
            .Returns(() =>
            {
                handled.TrySetResult();
                return Task.CompletedTask;
            });

        var factory = new FakeKafkaConsumerClientFactory(failingConsumer, recoveredConsumer);
        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(options => options.WorkerTopic = "workers")),
            factory,
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        await handled.Task.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None);

        Assert.Equal(2, factory.CreatedRoles.Count);
        Assert.True(failingConsumer.Closed); // the failed consumer left the group cleanly
        Assert.Single(recoveredConsumer.StoredOffsets);
    }

    [Fact]
    public async Task Subscriber_PausesAndResumesPartitions_UnderQueueSaturation()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "job-1"));
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 2, payload: "job-2"));
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 3, payload: "job-3"));

        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string _) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    handlerStarted.TrySetResult();
                    await releaseHandler.Task.ConfigureAwait(false);
                }
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options =>
        {
            options.WorkerTopic = "workers";
            options.WorkerSubscriber.UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 1,
                TimeSpan.FromSeconds(5));
        });

        await subscriber.StartAsync(CancellationToken.None);

        // Worker blocks on job-1 while job-2 fills the single-slot queue → the subscriber pauses.
        await handlerStarted.Task.WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => consumer.PauseCount >= 1);

        // Freeing the worker drains the queue → the subscriber resumes and consumes job-3.
        releaseHandler.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => consumer.ResumeCount >= 1);
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref calls) == 3 && consumer.StoredOffsets.Count == 3);

        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Subscriber_ReassertsThePauseEverySaturatedTick_SoARebalanceCannotUnpauseIt()
    {
        // Regression (r24): the poll loop paused only on the !paused edge, but Pause() snapshots
        // the CURRENT assignment and a rebalance during backpressure hands this member partitions
        // with their pause state reset — the edge-triggered pause left them fetching into the full
        // queue and parked the poll thread. The loop now re-asserts the pause on every saturated
        // tick, so PauseAssignment keeps being called while the queue stays full.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "job-1"));
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 2, payload: "job-2"));

        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string _) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    handlerStarted.TrySetResult();
                    await releaseHandler.Task.ConfigureAwait(false);
                }
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options =>
        {
            options.WorkerTopic = "workers";
            options.WorkerSubscriber.UseAckAfterEnqueue(
                backgroundWorkerCount: 1,
                backgroundQueueCapacity: 1,
                TimeSpan.FromSeconds(5));
        });

        await subscriber.StartAsync(CancellationToken.None);
        await handlerStarted.Task.WaitAsync(HangGuard);

        // Reach a steady saturated state (paused, handler parked, queue full)...
        await KafkaTestData.WaitUntilAsync(() => consumer.Paused);
        var pausesAtSteadyState = consumer.PauseCount;

        // ...then, with NOTHING changing (the handler stays parked, so no resume can intervene),
        // the count must keep growing: every backpressure tick re-asserts the pause. The old
        // edge-triggered pause froze the count here, because `paused` never flipped back.
        await KafkaTestData.WaitUntilAsync(() => consumer.PauseCount >= pausesAtSteadyState + 2);

        releaseHandler.TrySetResult();
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Subscriber_InvalidEarlyAckOptions_FailFastOnStart()
    {
        var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClient(),
            Mock.Of<IAsyncResponseIngress>(),
            options => options.WorkerSubscriber.AckMode = KafkaAckMode.AckAfterEnqueue);

        // Red-on-old (Hosting 10.0.0+): validation used to sit at the top of ExecuteAsync, which
        // BackgroundService.StartAsync no longer runs inline — StartAsync returned without
        // throwing and the fault surfaced only through ExecuteTask (or never, on a fast stop).
        // Validation now runs in StartAsync so the name of this test is true again.
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => subscriber.StartAsync(CancellationToken.None));
        Assert.Contains(nameof(KafkaSubscriberOptions.BackgroundWorkerCount), ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Round 35: the reviewer's two-message scenario. Offset 10 exhausts its handling and its
    /// dead-letter publish fails; offset 11 then succeeds. Pre-fix, the burial failure was swallowed
    /// with offset 10 left unstored, offset 11's settlement stored the partition position past it,
    /// and the auto-committer committed that — a restart skipped offset 10 with no dead-letter copy
    /// anywhere. The partition must stop at offset 10, never storing past it, for as long as the
    /// burial fails. Round 68: the subscriber no longer restarts for it — the restart re-ran the
    /// long handlers of every other partition — so the consumer that hit it is still the only one.
    /// </summary>
    [Fact]
    public async Task WorkerSubscriber_WhenAFailedMessageCannotBeDeadLettered_NeverCommitsPastIt_AndDoesNotRestart()
    {
        var first = new FakeKafkaConsumerClient();
        first.Enqueue(KafkaTestData.Message("workers", offset: 10, payload: "poison", ("correlationId", "corr-poison")));
        first.Enqueue(KafkaTestData.Message("workers", offset: 11, payload: "fine", ("correlationId", "corr-fine")));
        var second = new FakeKafkaConsumerClient();
        var factory = new FakeKafkaConsumerClientFactory(first, second);
        var producer = new FakeKafkaProducerClient { PublishException = new InvalidOperationException("dead-letter topic gone") };

        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("poison")).ThrowsAsync(new InvalidOperationException("handler boom"));
        ingress.Setup(i => i.HandleWorkerMessageAsync("fine")).Returns(Task.CompletedTask);

        var options = NewOptions(o =>
        {
            o.WorkerTopic = "workers";
            o.WorkerConsumerGroup = "workers-group";
            o.WorkerSubscriber.MaxDeliveryAttempts = 1;
            o.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
            o.WorkerSubscriber.HandlerRetryBaseDelay = TimeSpan.FromMilliseconds(1);
            o.WorkerSubscriber.HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(2);
            o.PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1);
            o.PublishRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        });
        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(options),
            factory,
            producer,
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // The burial has failed several times over, and the poll loop is still the first one.
            await KafkaTestData.WaitUntilAsync(() => producer.PublishAttempts >= 3 && first.IsPartitionPaused(0), HangGuard);
            Assert.Single(factory.CreatedRoles);
            Assert.False(first.Closed);
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }

        // Nothing was ever stored: offset 11 was never handled behind the unresolved offset 10, so
        // the close at the stop committed nothing past the poison message.
        Assert.Empty(first.StoredOffsets);
        Assert.True(first.Closed);
        ingress.Verify(i => i.HandleWorkerMessageAsync("fine"), Times.Never);
    }

    // ---------- Round 37: a long handler no longer stalls the poll loop (F7) ----------

    [Fact]
    public async Task WorkerSubscriber_KeepsPollingWhileAHandlerRunsLong()
    {
        // Regression (round 37, F7): the poll thread awaited the whole handler, so a durable-flow
        // step awaiting a remote response or a timer stopped every Consume() call for its duration
        // — past max.poll.interval.ms the broker evicted the consumer, rebalanced its partitions,
        // and redelivered the message to a peer that started the same work again. Past
        // DetachHandlerAfter (the default second here) the handler is detached and the loop must
        // keep calling Consume, which is what the broker counts as liveness.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "slow-job"));

        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("slow-job"))
            .Returns(async () =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options => options.WorkerTopic = "workers");
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await handlerStarted.Task.WaitAsync(HangGuard);

            // Past the inline budget: with the handler still parked, the poll count must keep
            // climbing. The old loop was blocked inside the handler and froze it here. How fast it
            // climbs is the machine's business, so it is waited for, not counted over a fixed time.
            await Task.Delay(TimeSpan.FromMilliseconds(1500));
            var pollsAfterDetach = consumer.ConsumeCalls;
            await KafkaTestData.WaitUntilAsync(() => consumer.ConsumeCalls > pollsAfterDetach + 5, HangGuard);
            Assert.Empty(consumer.StoredOffsets); // not settled yet

            releaseHandler.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1);
            Assert.Equal(new FakeKafkaConsumerClient.StoredOffset("workers", 0, 1), Assert.Single(consumer.StoredOffsets));
        }
        finally
        {
            releaseHandler.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        ingress.Verify(i => i.HandleWorkerMessageAsync("slow-job"), Times.Once);
    }

    [Fact]
    public async Task WorkerSubscriber_OtherPartitionsKeepFlowing_WhileOneHandlerIsDetached()
    {
        // Same finding, the other consequence: with the poll thread parked in one partition's
        // handler, every other partition assigned to the consumer stalled behind it.
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.MessageOn("workers", partition: 0, offset: 1, payload: "slow-job"));
        consumer.Enqueue(KafkaTestData.MessageOn("workers", partition: 1, offset: 1, payload: "quick-job"));

        var slowStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSlow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var quickHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("slow-job"))
            .Returns(async () =>
            {
                slowStarted.TrySetResult();
                await releaseSlow.Task.ConfigureAwait(false);
            });
        ingress.Setup(i => i.HandleWorkerMessageAsync("quick-job"))
            .Returns(() =>
            {
                quickHandled.TrySetResult();
                return Task.CompletedTask;
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options => options.WorkerTopic = "workers");
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await slowStarted.Task.WaitAsync(HangGuard);

            // Partition 1's message is handled while partition 0's handler is still running.
            await quickHandled.Task.WaitAsync(HangGuard);
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1);
            Assert.Equal(new FakeKafkaConsumerClient.StoredOffset("workers", 1, 1), Assert.Single(consumer.StoredOffsets));
            Assert.False(releaseSlow.Task.IsCompleted);

            releaseSlow.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 2);
        }
        finally
        {
            releaseSlow.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task WorkerSubscriber_DetachedHandler_PausesItsPartition_AndResumesItOnceSettled()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.MessageOn("workers", partition: 3, offset: 5, payload: "slow-job"));
        consumer.Enqueue(KafkaTestData.MessageOn("workers", partition: 3, offset: 6, payload: "next-job"));

        var slowStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSlow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new List<string>();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string payload) =>
            {
                lock (handled)
                {
                    handled.Add(payload);
                }

                if (payload == "slow-job")
                {
                    slowStarted.TrySetResult();
                    await releaseSlow.Task.ConfigureAwait(false);
                }
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options =>
        {
            options.WorkerTopic = "workers";
            options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        });
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await slowStarted.Task.WaitAsync(HangGuard);
            await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(3));

            // Paused: the next message on the partition is NOT consumed behind the running one.
            await Task.Delay(200);
            lock (handled)
            {
                Assert.Equal(["slow-job"], handled);
            }

            Assert.Empty(consumer.StoredOffsets);

            releaseSlow.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 2);
            Assert.Equal([5L, 6L], consumer.StoredOffsets.Select(stored => stored.Offset));
            // The detach threshold is a real 20 ms, so on a loaded runner "next-job" can detach too
            // and pause the partition a second time; every pause is still on partition 3 and is
            // matched by a resume once its handler settles.
            await KafkaTestData.WaitUntilAsync(() => consumer.PartitionResumes.Count == consumer.PartitionPauses.Count);
            Assert.NotEmpty(consumer.PartitionPauses);
            Assert.All(consumer.PartitionPauses, partition => Assert.Equal(3, partition));
            Assert.All(consumer.PartitionResumes, partition => Assert.Equal(3, partition));
            lock (handled)
            {
                Assert.Equal(["slow-job", "next-job"], handled);
            }
        }
        finally
        {
            releaseSlow.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task WorkerSubscriber_StopWaitsForADetachedHandler_AndStoresItsOffsetBeforeClosing()
    {
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 8, payload: "slow-job"));

        var slowStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSlow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("slow-job"))
            .Returns(async () =>
            {
                slowStarted.TrySetResult();
                await releaseSlow.Task.ConfigureAwait(false);
            });

        var subscriber = CreateWorkerSubscriber(consumer, ingress.Object, options =>
        {
            options.WorkerTopic = "workers";
            options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
        });
        await subscriber.StartAsync(CancellationToken.None);
        await slowStarted.Task.WaitAsync(HangGuard);
        await KafkaTestData.WaitUntilAsync(() => consumer.IsPartitionPaused(0));

        var stopping = subscriber.StopAsync(CancellationToken.None);
        await Task.Delay(200);
        Assert.False(stopping.IsCompleted);
        Assert.False(consumer.Closed);

        releaseSlow.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(new FakeKafkaConsumerClient.StoredOffset("workers", 0, 8), Assert.Single(consumer.StoredOffsets));
        Assert.True(consumer.Closed);
    }

    [Fact]
    public async Task WorkerSubscriber_DetachedHandlerThatCannotBeDeadLettered_HoldsItsPartitionWithoutCommittingPastIt()
    {
        // The same contract through the detached path: while the burial fails the partition stays
        // paused with the offset unstored, on the same consumer, and once the dead-letter topic is
        // back the offset is stored and the partition resumed without a restart.
        var first = new FakeKafkaConsumerClient();
        first.Enqueue(KafkaTestData.Message("workers", offset: 10, payload: "poison"));
        var second = new FakeKafkaConsumerClient();
        var factory = new FakeKafkaConsumerClientFactory(first, second);
        var producer = new FakeKafkaProducerClient { PublishException = new InvalidOperationException("dead-letter topic gone") };

        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync("poison"))
            .Returns(async () =>
            {
                await Task.Delay(100);
                throw new InvalidOperationException("handler boom");
            });

        var options = NewOptions(o =>
        {
            o.WorkerTopic = "workers";
            o.WorkerSubscriber.MaxDeliveryAttempts = 1;
            o.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
            o.PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1);
            o.PublishRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        });
        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(options),
            factory,
            producer,
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // Both are waited for: the poll thread pauses the partition once its 20 ms wait is over,
            // and on a loaded runner that can be after the third attempt, made on the thread pool.
            await KafkaTestData.WaitUntilAsync(() => producer.PublishAttempts >= 3 && first.IsPartitionPaused(0), HangGuard);
            Assert.Empty(first.StoredOffsets);

            producer.PublishException = null;
            await KafkaTestData.WaitUntilAsync(() => first.StoredOffsets.Count == 1 && !first.IsPartitionPaused(0), HangGuard);
            Assert.Single(factory.CreatedRoles);
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(new FakeKafkaConsumerClient.StoredOffset("workers", 0, 10), Assert.Single(first.StoredOffsets));
        Assert.True(first.Closed);
    }

    // ---------- Round-1 fixpoint (G10) ----------

    [Fact]
    public async Task WorkerSubscriber_EarlyAck_APollLoopFaultNeitherDrainsNorBuriesTheQueuedWork()
    {
        // Regression (r1 S7#3): the ACK-after-enqueue dispatcher was created per supervised
        // attempt and its fault teardown was the full stop-time drain, so one transient consume
        // error on a healthy host stopped every partition for the drain budget (20 s here) and
        // then produced the committed-but-unstarted work to the dead-letter topic as "lapsed" —
        // or lost it, when the fault was the dead-letter topic itself. The dispatcher now belongs
        // to the hosted service: the consumer is rebuilt at once and the queued work just runs.
        var first = new FakeKafkaConsumerClient();
        first.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "job-1"));
        first.Enqueue(KafkaTestData.Message("workers", offset: 2, payload: "job-2"));
        var second = new FakeKafkaConsumerClient();
        var factory = new FakeKafkaConsumerClientFactory(first, second);
        var producer = new FakeKafkaProducerClient();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string payload) =>
            {
                if (payload == "job-1")
                {
                    started.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                }

                handled.Enqueue(payload);
            });

        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(options =>
            {
                options.WorkerTopic = "workers";
                options.WorkerSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(20));
            })),
            factory,
            producer,
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await started.Task.WaitAsync(HangGuard);
            await KafkaTestData.WaitUntilAsync(() => first.StoredOffsets.Count == 2); // job-2 committed and queued

            first.NextConsumeException = new InvalidOperationException("broker hiccup");

            // Rebuilt at once — not after a 20 s drain parked behind the running job.
            await KafkaTestData.WaitUntilAsync(() => factory.CreatedRoles.Count >= 2);

            release.TrySetResult();
            await KafkaTestData.WaitUntilAsync(() => handled.Count == 2);
        }
        finally
        {
            release.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["job-1", "job-2"], handled.ToArray());
        Assert.Empty(producer.Publishes); // nothing "lapsed", nothing buried
        Assert.True(first.Closed);
    }

    [Fact]
    public async Task Subscriber_MaxPollIntervalBelowTheSessionTimeout_FailsStartup()
    {
        // Regression (r1 S7#13): librdkafka refuses to build a classic-protocol consumer whose
        // max.poll.interval.ms is below session.timeout.ms (45 s by default). That check runs only
        // at construction, inside the supervised loop, so a 30 s MaxPollInterval started the host
        // cleanly and then failed every attempt forever with nothing consumed.
        var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClient(),
            Mock.Of<IAsyncResponseIngress>(),
            options => options.WorkerSubscriber.MaxPollInterval = TimeSpan.FromSeconds(30));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => subscriber.StartAsync(CancellationToken.None));

        Assert.Contains(nameof(KafkaSubscriberOptions.MaxPollInterval), ex.Message, StringComparison.Ordinal);
        Assert.Contains("session.timeout.ms", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Subscriber_AShortMaxPollInterval_StartsOnceConfigureConsumerLowersTheSessionTimeout()
    {
        var subscriber = CreateWorkerSubscriber(
            new FakeKafkaConsumerClient(),
            Mock.Of<IAsyncResponseIngress>(),
            options =>
            {
                options.WorkerSubscriber.MaxPollInterval = TimeSpan.FromSeconds(30);
                options.ConfigureConsumer = config => config.SessionTimeoutMs = 6_000;
            });

        await subscriber.StartAsync(CancellationToken.None);
        await subscriber.StopAsync(CancellationToken.None);
    }

    // ---------- Fixpoint round 2 (G9) ----------

    [Fact]
    public async Task WorkerSubscriber_EarlyAck_ARebalanceDuringBackpressure_DoesNotLeaveTheHandedBackPartitionPaused()
    {
        // Regression (r2 S7#1), through the real poll loop and the real consumer adapter over a
        // scripted librdkafka: the queue is full, so the assignment is paused; an eager rebalance
        // revokes the partition (librdkafka keeps the pause on it) and, while the group re-joins, a
        // queue slot frees — the resume then covers an empty assignment and the loop takes the
        // pause as lifted. The partition is handed straight back still paused: job-3 was never
        // fetched, nothing refilled the queue to trip another pause-and-resume, and the member
        // stayed stalled, polling, for the rest of the consumer's life.
        var librdkafka = new RebalancingKafkaConsumer("workers", 0);
        librdkafka.Enqueue(partition: 0, offset: 1, "job-1");
        librdkafka.Enqueue(partition: 0, offset: 2, "job-2");
        librdkafka.Enqueue(partition: 0, offset: 3, "job-3");

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string payload) =>
            {
                if (payload == "job-1")
                {
                    started.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                }

                handled.Enqueue(payload);
            });

        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(options =>
            {
                options.WorkerTopic = "workers";
                options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 1, TimeSpan.FromSeconds(5));
            })),
            new FakeKafkaConsumerClientFactory(librdkafka.Adapter),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // job-1 runs, job-2 fills the one-slot queue: the loop pauses the assignment (steady —
            // job-2 consumed and the pause taken after it; a pause taken before job-2 was consumed
            // is lifted again at once).
            await started.Task.WaitAsync(HangGuard);
            await KafkaTestData.WaitUntilAsync(() => librdkafka.PendingMessages == 1 && librdkafka.IsPaused(0));

            librdkafka.RevokeAll();
            await KafkaTestData.WaitUntilAsync(() => librdkafka.AssignedCount == 0);

            // A slot frees while nothing is assigned: the loop's resume covers an empty assignment.
            release.SetResult();
            await KafkaTestData.WaitUntilAsync(() => librdkafka.ResumesWhileUnassigned >= 1);

            librdkafka.Assign(0);
            await KafkaTestData.WaitUntilAsync(() => handled.Contains("job-3"));
        }
        finally
        {
            release.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["job-1", "job-2", "job-3"], handled.ToArray());
    }

    [Fact]
    public async Task WorkerSubscriber_EarlyAck_TakesNothingNewOnceTheHostBeginsStopping()
    {
        // Regression (r2 S7#2, the round-2 worker intake rule): the flow engine hands every
        // in-process timer over at ApplicationStopping by publishing an immediate wake-up for a
        // live replica — and this subscriber, which stops only after the web host and the response
        // subscriber, kept consuming meanwhile: each such wake-up was committed at enqueue, ran
        // into the stopping host's hand-back, and became a handed_back_after_commit dead-letter
        // copy stranding its flow. From ApplicationStopping on nothing new is taken: the assignment
        // is paused (the loop keeps polling), and a record consumed anyway — fetched before the
        // pause took hold — is neither started nor stored, so the partition's next owner gets it.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var consumer = new FakeKafkaConsumerClient();
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 1, payload: "job-1"));
        var handled = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns((string payload) =>
            {
                handled.Enqueue(payload);
                return Task.CompletedTask;
            });

        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(options =>
            {
                options.WorkerTopic = "workers";
                options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(5));
            })),
            new FakeKafkaConsumerClientFactory(consumer),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await KafkaTestData.WaitUntilAsync(() => handled.Count == 1 && consumer.StoredOffsets.Count == 1);

            host.StopApplication();
            await KafkaTestData.WaitUntilAsync(() => consumer.Paused);

            consumer.IgnoreAssignmentPause = true; // a record fetched before the pause took hold
            consumer.Enqueue(KafkaTestData.Message("workers", offset: 2, payload: "job-2"));
            await KafkaTestData.WaitUntilAsync(() => consumer.PendingMessages == 0);
            var polls = consumer.ConsumeCalls;
            await KafkaTestData.WaitUntilAsync(() => consumer.ConsumeCalls > polls + 3); // the loop is past it
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["job-1"], handled.ToArray());
        Assert.Equal(1, Assert.Single(consumer.StoredOffsets).Offset);
        Assert.Equal(0, consumer.ResumeCount); // never resumed once the host began stopping
    }

    [Fact]
    public async Task WorkerSubscriber_AckAfterHandler_StartsNothingItHeldOnceTheHostBeginsStopping()
    {
        // r2 S7#2 under ack-after-handler: a message held behind a detached handler was received
        // but not started. Started after ApplicationStopping, a flow wake-up only runs into the
        // stopping host's hand-back, and any job holds the graceful stop, which waits for detached
        // handlers. The running handler still settles and stores its offset; what it held is left
        // unsettled (offset unstored) for the partition's next owner.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var consumer = new FakeKafkaConsumerClient { IgnorePartitionPause = true }; // @6 arrives behind the detached @5
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 5, payload: "slow-job"));
        consumer.Enqueue(KafkaTestData.Message("workers", offset: 6, payload: "held-job"));

        var slowStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSlow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(async (string payload) =>
            {
                handled.Enqueue(payload);
                if (payload == "slow-job")
                {
                    slowStarted.TrySetResult();
                    await releaseSlow.Task.ConfigureAwait(false);
                }
            });

        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(options =>
            {
                options.WorkerTopic = "workers";
                options.WorkerSubscriber.DetachHandlerAfter = TimeSpan.FromMilliseconds(20);
            })),
            new FakeKafkaConsumerClientFactory(consumer),
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            ingress.Object,
            NullLogger<KafkaWorkerSubscriber>.Instance,
            host);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await slowStarted.Task.WaitAsync(HangGuard);
            // @6 consumed and held: holding it re-asserts the partition's pause (the detach paused it first).
            await KafkaTestData.WaitUntilAsync(() => consumer.PartitionPauses.Count >= 2);

            host.StopApplication();
            await KafkaTestData.WaitUntilAsync(() => consumer.Paused);
            Assert.False(consumer.Closed); // the running handler's offset still has to be stored
            releaseSlow.SetResult();
            await KafkaTestData.WaitUntilAsync(() => consumer.StoredOffsets.Count == 1);
            // The loop is past the held message: with nothing detached any more it has left the group.
            await KafkaTestData.WaitUntilAsync(() => consumer.Closed, HangGuard);
        }
        finally
        {
            releaseSlow.TrySetResult();
            await subscriber.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["slow-job"], handled.ToArray());
        Assert.Equal(5, Assert.Single(consumer.StoredOffsets).Offset);
    }

    // ---------- Helpers ----------

    private static readonly Dictionary<KafkaSubscriberService, FakeKafkaConsumerClientFactory> Factories = [];

    private static FakeKafkaConsumerClientFactory FactoryOf(KafkaSubscriberService subscriber)
        => Factories[subscriber];

    private static KafkaAsyncResponseTransportOptions NewOptions(Action<KafkaAsyncResponseTransportOptions>? configure = null)
    {
        var options = KafkaTestData.NewOptions();
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
        options.WorkerSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        options.WorkerSubscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
        options.ResponseSubscriber.PollTimeout = TimeSpan.FromMilliseconds(10);
        options.ResponseSubscriber.BackpressurePollDelay = TimeSpan.FromMilliseconds(5);
        configure?.Invoke(options);
        return options;
    }

    private static KafkaWorkerSubscriber CreateWorkerSubscriber(
        FakeKafkaConsumerClient consumer,
        IAsyncResponseIngress ingress,
        Action<KafkaAsyncResponseTransportOptions>? configure = null,
        FakeKafkaProducerClient? producer = null,
        FakeKafkaAdminClient? adminClient = null)
    {
        var factory = new FakeKafkaConsumerClientFactory(consumer);
        var subscriber = new KafkaWorkerSubscriber(
            Options.Create(NewOptions(configure)),
            factory,
            producer ?? new FakeKafkaProducerClient(),
            adminClient ?? new FakeKafkaAdminClient(),
            ingress,
            NullLogger<KafkaWorkerSubscriber>.Instance);
        Factories[subscriber] = factory;
        return subscriber;
    }

    private static KafkaResponseIngressSubscriber CreateResponseSubscriber(
        FakeKafkaConsumerClient consumer,
        IAsyncResponseIngress ingress,
        Action<KafkaAsyncResponseTransportOptions>? configure = null)
    {
        var factory = new FakeKafkaConsumerClientFactory(consumer);
        var subscriber = new KafkaResponseIngressSubscriber(
            Options.Create(NewOptions(configure)),
            factory,
            new FakeKafkaProducerClient(),
            new FakeKafkaAdminClient(),
            ingress,
            NullLogger<KafkaResponseIngressSubscriber>.Instance);
        Factories[subscriber] = factory;
        return subscriber;
    }
}
