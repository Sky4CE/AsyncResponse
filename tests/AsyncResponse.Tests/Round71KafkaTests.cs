using AsyncResponse.Testing;
using AsyncResponse.Transports.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The Kafka transport where something would be lost, or go on for ever, without a word: a topic that deletes what nobody has
/// read, a flow that ends every process it is in, committed jobs that a stop leaves behind, messages too large to be copied,
/// a consumer group with a new name. The poll loop and the start are in <see cref="Round71KafkaPollLoopTests"/>.
/// </summary>
public sealed class Round71KafkaTests
{
    private const string Topic = "workers";
    private const string Group = "workers-group";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------- a topic deletes its records at some age, read or not ----------

    [Fact]
    public async Task TheJobsBehindAFlowThatWaits_RunBeforeTheTopicDeletesThem()
    {
        await using var partition = new WorkerPartition(retention: TimeSpan.FromDays(7));
        partition.Script.Body = flow => flow.DelayAsync("nap", TimeSpan.FromDays(30));
        await partition.StartFlowAsync();
        string[] jobs = ["job-1", "job-2", "job-3", "job-4", "job-5"];
        foreach (var job in jobs)
            await partition.EnqueueAsync(job);

        await partition.RunUntilAsync(() => partition.FlowHasEnded && partition.IsIdle);

        Assert.Empty(partition.DeletedUnread);
        Assert.Equal(jobs, partition.JobsRun);
        Assert.InRange(partition.Elapsed, TimeSpan.FromDays(30), TimeSpan.FromDays(31));
    }

    [Fact]
    public async Task AFlowThatWaitsForLongerThanItsTopicKeepsAJob_OutlivesItsProcess()
    {
        await using var partition = new WorkerPartition(retention: TimeSpan.FromDays(1));
        partition.Script.Body = flow => flow.DelayAsync("nap", TimeSpan.FromDays(30));
        await partition.StartFlowAsync();
        await partition.RunUntilAsync(() => partition.Elapsed >= TimeSpan.FromDays(20), notBeyond: TimeSpan.FromDays(20));

        await partition.KillTheProcessAsync();
        await partition.RunUntilAsync(() => partition.FlowHasEnded || partition.IsIdle);

        Assert.Empty(partition.DeletedUnread);
        Assert.True(partition.FlowHasEnded, "nothing has woken the run up again");
    }

    [Theory]
    [InlineData(20, KafkaAckMode.AckAfterHandlerCompletes, 20)]
    [InlineData(null, KafkaAckMode.AckAfterHandlerCompletes, null)] // a topic that keeps everything
    [InlineData(20, KafkaAckMode.AckAfterEnqueue, null)] // committed before its handler starts: nobody reads it again
    public void TheTransport_TellsTheEngine_HowLongAWakeUpIsThere(int? retentionSeconds, KafkaAckMode mode, int? expectedSeconds)
    {
        var options = KafkaTestData.NewOptions();
        options.WorkerTopicRetention = retentionSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
        options.WorkerSubscriber.AckMode = mode;

        var transport = Assert.IsAssignableFrom<IWorkerTransportInFlightLimit>(new KafkaWorkerTransport(Options.Create(options), new FakeKafkaProducerClient()));

        Assert.Equal(expectedSeconds is { } expected ? TimeSpan.FromSeconds(expected) : (TimeSpan?)null, transport.MaxInFlightDuration);
        Assert.Equal(TimeSpan.FromDays(7), new KafkaAsyncResponseTransportOptions().WorkerTopicRetention); // as the broker
    }

    // ---------- a flow that ends its process, every time ----------

    [Theory]
    [InlineData(1, 2)] // once proves nothing: a deploy may have ended that process
    [InlineData(2, 2)]
    [InlineData(3, 3)]
    public async Task AFlowThatEndsEveryProcessItIsIn_IsDeadLetteredAtItsLimit_AndTheJobBehindItRuns(int maxDeliveryAttempts, int runs)
    {
        await using var partition = new WorkerPartition(TimeSpan.FromDays(7), options => options.WorkerSubscriber.MaxDeliveryAttempts = maxDeliveryAttempts);
        partition.Script.Body = _ => partition.EndTheProcess();
        await partition.StartFlowAsync();
        await partition.EnqueueAsync("job-behind");

        for (var process = 1; process <= 6 && partition.DeadLetters.IsEmpty; process++)
        {
            await partition.RunUntilAsync(() => partition.IsDying || !partition.JobsRun.IsEmpty);
            if (partition.IsDying)
                await partition.KillTheProcessAsync();
        }

        Assert.Equal(runs, partition.Script.Runs);
        var letter = Assert.Single(partition.DeadLetters);
        Assert.Equal(("0", runs.ToString(), "handler_failed_max_attempts"), (Header(letter, "sourceOffset"), Header(letter, "attempts"), Header(letter, "reason")));
        Assert.Equal(["job-behind"], partition.JobsRun);
        Assert.Equal(FlowRunStatus.Running, (await partition.LedgerAsync()).Status); // for whoever finds the cause
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AFlowThatWasGivenUp_HasAllItsAttemptsAgain_WhenItIsWokenUp(bool endsItsProcess)
    {
        // Whoever wakes it up has found the cause, as a rule. It must neither be given up unseen nor after one more failure.
        await using var partition = new WorkerPartition(TimeSpan.FromDays(7), options => options.WorkerSubscriber.MaxDeliveryAttempts = 3);
        partition.Script.Body = _ => endsItsProcess ? partition.EndTheProcess() : Task.FromException(new InvalidOperationException("boom"));
        await partition.StartFlowAsync();
        await LiveUntilDeadLettersAsync(1);
        Assert.Equal(3, partition.Script.Runs);

        await partition.ResumeFlowAsync();
        await LiveUntilDeadLettersAsync(2);
        Assert.Equal(6, partition.Script.Runs);

        partition.Script.Body = _ => Task.CompletedTask;
        await partition.ResumeFlowAsync();
        await partition.RunUntilAsync(() => partition.FlowHasEnded || partition.DeadLetters.Count > 2);
        Assert.Equal((2, FlowRunStatus.Succeeded), (partition.DeadLetters.Count, (await partition.LedgerAsync()).Status));

        async Task LiveUntilDeadLettersAsync(int count)
        {
            for (var process = 0; process < 6 && partition.DeadLetters.Count < count; process++)
            {
                await partition.RunUntilAsync(() => partition.IsDying || partition.DeadLetters.Count >= count);
                if (partition.IsDying)
                    await partition.KillTheProcessAsync();
            }
        }
    }

    [Theory]
    [InlineData(0)] // no limit
    [InlineData(1)] // a flow that only waits is not what ends its process
    [InlineData(2)]
    [InlineData(3)]
    public async Task AFlowIsNotGivenUp_ForProcessesThatEndWhileItWaits_NorWithoutALimit(int maxDeliveryAttempts)
    {
        await using var partition = new WorkerPartition(TimeSpan.FromDays(7), options => options.WorkerSubscriber.MaxDeliveryAttempts = maxDeliveryAttempts);
        partition.Script.Body = async flow =>
        {
            if (maxDeliveryAttempts == 0 && partition.Script.Runs <= 10)
                await partition.EndTheProcess();
            await flow.DelayAsync("nap", TimeSpan.FromHours(100));
        };
        await partition.StartFlowAsync();

        for (var process = 1; process <= 10 && partition.DeadLetters.IsEmpty; process++)
        {
            await partition.RunUntilAsync(
                () => partition.IsDying || partition.Elapsed >= TimeSpan.FromHours(process) || !partition.DeadLetters.IsEmpty, notBeyond: TimeSpan.FromHours(process));
            await partition.KillTheProcessAsync();
        }

        await partition.RunUntilAsync(() => partition.FlowHasEnded || !partition.DeadLetters.IsEmpty);
        Assert.Empty(partition.WhyGivenUp);
        Assert.True(partition.FlowHasEnded);
    }

    /// <summary>What a run waits for in its first step.</summary>
    public enum FirstWait
    {
        Timer,
        Answer,
        ChildFlow
    }

    [Theory]
    [InlineData(FirstWait.Timer, 1)]
    [InlineData(FirstWait.Timer, 2)]
    [InlineData(FirstWait.Answer, 1)]
    [InlineData(FirstWait.Answer, 2)]
    [InlineData(FirstWait.ChildFlow, 1)]
    [InlineData(FirstWait.ChildFlow, 2)]
    public async Task AFlowWhoseFirstStepWaits_IsNotGivenUp_WhenItIsWokenUp(FirstWait wait, int maxDeliveryAttempts)
    {
        // No step has completed yet. But the run has come to its wait, and goes on under one fresh message after the other
        // before the topic deletes the present one, or is woken up by its child.
        await using var partition = new WorkerPartition(TimeSpan.FromDays(1), options => options.WorkerSubscriber.MaxDeliveryAttempts = maxDeliveryAttempts);
        partition.Script.Body = async flow =>
        {
            if (flow.FlowId != WorkerPartition.FlowId)
                return; // the child

            switch (wait)
            {
                case FirstWait.Timer:
                    await flow.DelayAsync("nap", TimeSpan.FromHours(40));
                    break;
                case FirstWait.ChildFlow:
                    await flow.AwaitChildFlowAsync<ScriptedFlow, string>("child", "input");
                    break;
                default:
                    try
                    {
                        await flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask, TimeSpan.FromHours(40));
                    }
                    catch (TimeoutException)
                    {
                        // Nobody answers. What hands the wait over passes through here.
                    }

                    break;
            }
        };
        await partition.StartFlowAsync();

        await partition.RunUntilAsync(() => partition.FlowHasEnded || !partition.DeadLetters.IsEmpty);

        Assert.Empty(partition.WhyGivenUp);
        Assert.Equal(FlowRunStatus.Succeeded, (await partition.LedgerAsync()).Status);
        Assert.InRange(partition.Script.Runs, 3, int.MaxValue); // it was woken up at least twice, or once and its child ran
    }

    [Theory]
    [InlineData(1, 1, true)]
    [InlineData(2, 1, true)]
    [InlineData(2, 1, false)]
    [InlineData(5, 4, true)]
    [InlineData(5, 4, false)]
    public async Task AFlowThatWaitsAfterAll_IsNotGivenUp_ForWhatWentWrongBefore(int maxDeliveryAttempts, int executions, bool endedTheirProcess)
    {
        // As often as it may, it leads nowhere: the processes were stopped in the middle of it, or what it calls was away.
        // Then it comes to its wait. The next wake-up finds nothing wrong with it.
        await using var partition = new WorkerPartition(TimeSpan.FromDays(7), options => options.WorkerSubscriber.MaxDeliveryAttempts = maxDeliveryAttempts);
        partition.Script.Body = flow => partition.Script.Runs > executions
            ? flow.DelayAsync("nap", TimeSpan.FromDays(12))
            : endedTheirProcess ? partition.EndTheProcess() : Task.FromException(new InvalidOperationException("boom"));
        await partition.StartFlowAsync();

        while (!partition.FlowHasEnded && partition.DeadLetters.IsEmpty)
        {
            await partition.RunUntilAsync(() => partition.IsDying || partition.FlowHasEnded || !partition.DeadLetters.IsEmpty);
            if (partition.IsDying)
                await partition.KillTheProcessAsync();
        }

        Assert.Empty(partition.WhyGivenUp);
        Assert.Equal(FlowRunStatus.Succeeded, (await partition.LedgerAsync()).Status);
    }

    [Theory]
    [InlineData(5, false)]
    [InlineData(6, true)]
    public async Task AFlowThatWaits_IsGivenUp_OnceMoreExecutionsThanItsLimitHaveLedNowhere(int executions, bool isGivenUp)
    {
        // A wait that fails every time, and is begun anew, must come to an end. The execution that has begun the present one
        // is in the count, so that alone does not tell the two apart.
        await using var partition = new WorkerPartition(TimeSpan.FromDays(7), options => options.WorkerSubscriber.MaxDeliveryAttempts = 5);
        partition.Script.Body = flow => flow.DelayAsync("nap", TimeSpan.FromHours(10));
        await partition.StartFlowAsync();
        await partition.RunUntilAsync(() => partition.Elapsed >= TimeSpan.FromHours(1), notBeyond: TimeSpan.FromHours(1));
        await partition.KillTheProcessAsync();
        await partition.SetExecutionsThatLedNowhereAsync(executions);

        await partition.RunUntilAsync(() => partition.FlowHasEnded || !partition.DeadLetters.IsEmpty);

        Assert.Equal((isGivenUp ? 1 : 0, !isGivenUp), (partition.DeadLetters.Count, partition.FlowHasEnded));
    }

    // ---------- committed jobs that a stop leaves behind ----------

    [Fact]
    public async Task AStop_CopiesEveryCommittedJobItLeavesBehind_HoweverManyThereAre()
    {
        // The brokers take a moment for each, and the stop has two seconds for all of them.
        const int queued = 120;
        var producer = new FakeKafkaProducerClient { PublishDelay = _ => Task.Delay(50) };
        var stop = await StopWithAQueueAsync(producer, queued, drain: TimeSpan.FromSeconds(8));

        var copied = producer.Publishes.Select(copy => long.Parse(Header(copy, "sourceOffset")!)).ToHashSet();
        var withoutAnything = Enumerable.Range(2, queued).Select(offset => (long)offset).Where(offset => !copied.Contains(offset) && !stop.Reported.Contains(offset)).ToArray();
        Assert.True(withoutAnything.Length == 0, $"{withoutAnything.Length} of {queued} jobs have neither a copy nor a report");
        Assert.Equal(queued, copied.Count);
        Assert.Equal(queued, stop.Reported.Distinct().Count());
        Assert.Contains(stop.Log, entry => entry.Message.Contains($"lapsed with {queued} already-committed", StringComparison.Ordinal)
            && entry.Message.Contains("partition 0: 2-121", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AStopWhileTheBrokersAreSilent_ReportsEveryCommittedJobItLeavesBehind_AndSaysWhereTheyAre()
    {
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new FakeKafkaProducerClient { PublishDelay = _ => never.Task };

        var stop = await StopWithAQueueAsync(producer, queued: 5, drain: TimeSpan.FromSeconds(4));

        Assert.Equal([2L, 3L, 4L, 5L, 6L], stop.Reported);
        var summary = Assert.Single(stop.Log, entry => entry.Message.Contains("lapsed with 5 already-committed", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Error, summary.Level);
        Assert.Contains("5 of them have no confirmed dead letter (partition 0: 2-6)", summary.Message, StringComparison.Ordinal);
        Assert.Contains("5 of the reports had finished", summary.Message, StringComparison.Ordinal);
        Assert.Contains(stop.Log, entry => entry.Level == LogLevel.Error && entry.Message.Contains("1 already-committed message(s) still being handled (partition 0: 1)", StringComparison.Ordinal));
        never.SetResult();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADrain_RunsTheHealthyJobs_WhileTheCopyOfAFailedOneGetsNoAnswer(bool brokersAnswer)
    {
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new FakeKafkaProducerClient { PublishDelay = brokersAnswer ? null : _ => never.Task };
        var firstRuns = NewSignal();
        var fails = NewSignal();
        var handled = new ConcurrentQueue<long>();
        var reported = new ConcurrentQueue<long>();
        var options = new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(8));
        options.OnBackgroundFailure = failure =>
        {
            reported.Enqueue(failure.Offset);
            return ValueTask.CompletedTask;
        };
        var dispatcher = CreateDispatcher(
            async (delivery, _) =>
            {
                if (delivery.Offset <= 2)
                {
                    firstRuns.TrySetResult();
                    await fails.Task;
                    throw new InvalidOperationException("boom");
                }

                handled.Enqueue(delivery.Offset); // needs no broker
            },
            options,
            producer: producer);
        for (var offset = 1; offset <= 5; offset++)
            await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset), CancellationToken.None);
        await firstRuns.Task.WaitAsync(HangGuard);

        var stop = dispatcher.DisposeAsync().AsTask();
        fails.SetResult();
        await stop.WaitAsync(HangGuard);

        Assert.Equal([3L, 4L, 5L], handled);
        Assert.Equal([1L, 2L], reported);
        never.SetResult();
    }

    [Fact]
    public async Task AStop_SettlesEveryJobOnce_WhenItsWorkersReachForTheQueueAsWell()
    {
        // Handlers that take the token end when the time of the drain is over, and their workers go on beside the stop.
        const int workers = 4, jobs = 200;
        var running = 0;
        var reported = new ConcurrentQueue<long>();
        var producer = new FakeKafkaProducerClient { PublishDelay = _ => Task.Delay(1) };
        var options = new KafkaSubscriberOptions().UseAckAfterEnqueue(workers, backgroundQueueCapacity: jobs, TimeSpan.FromSeconds(4));
        options.OnBackgroundFailure = async failure =>
        {
            await Task.Yield();
            reported.Enqueue(failure.Offset);
        };
        var dispatcher = CreateDispatcher(
            async (_, stopping) =>
            {
                Interlocked.Increment(ref running);
                await Task.Delay(Timeout.InfiniteTimeSpan, stopping);
            },
            options,
            producer: producer);
        for (var offset = 1; offset <= jobs; offset++)
            await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset), CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref running) == workers, HangGuard);

        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);

        var all = Enumerable.Range(1, jobs).Select(offset => (long)offset).ToArray();
        await KafkaTestData.WaitUntilAsync(() => reported.Count >= jobs && producer.Publishes.Count >= jobs, HangGuard); // a worker settles what it has taken itself
        Assert.Equal(all, reported.Order());
        Assert.Equal(all, producer.Publishes.Select(copy => long.Parse(Header(copy, "sourceOffset")!)).Order());
        Assert.Equal(workers, Volatile.Read(ref running));
    }

    [Fact]
    public async Task AJobThatFailsOnceTheStopIsOver_StillGetsItsCopyAndItsReport()
    {
        // The process may live a little longer, and nothing else is left of the job.
        var started = NewSignal();
        var ends = NewSignal();
        var reported = new TaskCompletionSource<KafkaBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new FakeKafkaProducerClient();
        var logger = new Round69KafkaTests.LevelLogger();
        var options = new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 }.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(1));
        options.OnBackgroundFailure = failure =>
        {
            reported.TrySetResult(failure);
            return ValueTask.CompletedTask;
        };
        var dispatcher = CreateDispatcher(
            async (_, _) =>
            {
                started.SetResult();
                await ends.Task;
                throw new InvalidOperationException("boom");
            },
            options,
            producer: producer,
            logger: logger);
        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 7), CancellationToken.None);
        await started.Task.WaitAsync(HangGuard);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard);
        Assert.Empty(producer.Publishes);
        Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error && entry.Message.Contains("still being handled (partition 0: 7)", StringComparison.Ordinal));

        ends.SetResult();

        Assert.Equal(7, (await reported.Task.WaitAsync(HangGuard)).Offset);
        Assert.Equal("7", Header(Assert.Single(producer.Publishes), "sourceOffset"));
    }

    [Fact]
    public void TheOffsetsThatAreLeft_AreNamedAsRanges_PartitionByPartition()
    {
        static KafkaDelivery At(int partition, long offset) => KafkaTestData.Delivery(Topic, offset, partition: partition);

        Assert.Equal("partition 0: 2-4, 7; partition 3: 5", QueuedKafkaMessageDispatcher.DescribeOffsets([At(3, 5), At(0, 4), At(0, 2), At(0, 3), At(0, 7), At(0, 7)]));

        // A line has room for so many.
        var scattered = QueuedKafkaMessageDispatcher.DescribeOffsets(Enumerable.Range(0, 40).Select(number => At(0, number * 2)));
        Assert.EndsWith(", 62, and 8 more stretch(es)", scattered, StringComparison.Ordinal);
    }

    // ---------- messages that are too large to be copied ----------

    [Theory]
    [InlineData(1_040_000, true)] // a broker takes this by default
    [InlineData(1_048_400, false)] // and this, but not with what a dead letter adds to it
    public async Task ALargeMessageOfSomebodyElse_DoesNotHoldItsPartition(int bytes, bool isCopied)
    {
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new Round69KafkaTests.LevelLogger();
        using var stop = new CancellationTokenSource(HangGuard);
        await using var dispatcher = CreateDispatcher((_, _) => Task.CompletedTask, new KafkaSubscriberOptions(), consumer, producer, logger: logger, role: KafkaSubscriberRole.ResponseIngress);
        var blank = new KafkaIncomingMessage(Topic, 0, 10, Encoding.UTF8.GetBytes(new string(' ', bytes)), [KafkaTransportHeader.Utf8("sentBy", "a partner")]);

        dispatcher.AcceptUnprocessable(blank, new InvalidDataException("no payload"), stop.Token);
        await SettleUntilAsync(dispatcher, () => consumer.StoredOffsets.Count > 0 || logger.Entries.Any(entry => entry.Message.StartsWith("Failed to dead-letter", StringComparison.Ordinal)));

        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
        var letter = Assert.Single(producer.Publishes);
        Assert.Equal(isCopied ? bytes : 0, letter.Payload.Length);
        Assert.Equal(isCopied ? null : bytes.ToString(), Header(letter, "omittedPayloadBytes"));
        Assert.Equal((Topic, "0", "10", "a partner"), (Header(letter, "sourceTopic"), Header(letter, "sourcePartition"), Header(letter, "sourceOffset"), Header(letter, "sentBy")));
        Assert.InRange(KafkaMessageDispatcher.EstimateRecordSize(letter.Key, Encoding.UTF8.GetBytes(letter.Payload), letter.Headers), 1, 1_048_588);
    }

    [Theory]
    [InlineData(false, 100)] // the payload is what is so large
    [InlineData(true, 100)]
    [InlineData(false, 2)] // so are its headers
    public async Task AResponseThatTheDeadLetterTopicDoesNotTake_IsBuriedWithoutWhatIsSoLarge(bool earlyAck, int limitInKilobytes)
    {
        // The limit is the topic's own, max.message.bytes, which no client knows before it is refused.
        var consumer = new FakeKafkaConsumerClient();
        var producer = new LimitedTopic(limitInKilobytes * 1_000);
        var options = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 });
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        using var stop = new CancellationTokenSource(HangGuard);
        await using var dispatcher = CreateDispatcher((_, _) => throw new InvalidOperationException("boom"), options, consumer, producer, role: KafkaSubscriberRole.ResponseIngress);
        var response = new KafkaDelivery(Topic, 0, 10, new string('x', 200_000), "corr", [KafkaTransportHeader.Utf8("correlationId", "corr"), KafkaTransportHeader.Utf8("trace", new string('t', 5_000))]);

        dispatcher.Accept(response, stop.Token);
        await SettleUntilAsync(dispatcher, () => !producer.Taken.IsEmpty || producer.Refusals > 5);

        var letter = Assert.Single(producer.Taken);
        Assert.Equal((string.Empty, "200000", "10"), (letter.Payload, Header(letter, "omittedPayloadBytes"), Header(letter, "sourceOffset")));
        Assert.Equal(limitInKilobytes == 100 ? "corr" : null, letter.Key);
        Assert.Equal(limitInKilobytes == 100, letter.Headers.Any(header => header.Key == "trace"));
        await SettleUntilAsync(dispatcher, () => consumer.StoredOffsets.Count == 1);
    }

    [Fact]
    public async Task AWorkerJobThatIsTooLargeToBeCopied_StillWaitsForTheLimitToBeRaised()
    {
        // Without its body such a job is lost, and nobody but this library writes jobs.
        var options = KafkaTestData.NewOptions();
        options.SubscriberRetryBaseDelay = options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1);
        var consumer = new FakeKafkaConsumerClient();
        var producer = new LimitedTopic(100_000);
        using var stop = new CancellationTokenSource(HangGuard);
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"), FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 }), consumer, producer, options);

        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10, new string('x', 200_000)), stop.Token);
        await SettleUntilAsync(dispatcher, () => producer.Refusals > 5);
        Assert.Empty(consumer.StoredOffsets);
        Assert.Empty(producer.Taken);

        producer.Limit = 1_000_000;
        await SettleUntilAsync(dispatcher, () => consumer.StoredOffsets.Count > 0);
        Assert.Equal(200_000, Assert.Single(producer.Taken).Payload.Length);
    }

    // ---------- a size limit that could not be read once ----------

    [Fact]
    public async Task ASizeLimitThatCouldNotBeRead_IsReadAgain_ByThePublisher()
    {
        var (options, secretStore) = LimitFromASecretStore();
        var transport = new KafkaWorkerTransport(Options.Create(options), new FakeKafkaProducerClient());
        await transport.PublishAsync(Job("small"));

        secretStore.IsUp = true;
        await transport.PublishAsync(Job(new string('x', 2_000_000)));

        secretStore.IsUp = false; // read once, it is known
        await transport.PublishAsync(Job(new string('x', 2_000_000)));
    }

    [Fact]
    public async Task ASizeLimitThatCouldNotBeRead_IsReadAgain_ByTheDeadLetters()
    {
        var (options, secretStore) = LimitFromASecretStore();
        options.SubscriberRetryBaseDelay = options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(1);
        var consumer = new FakeKafkaConsumerClient();
        var producer = new FakeKafkaProducerClient();
        var logger = new CollectingLogger();
        using var stop = new CancellationTokenSource(HangGuard);
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"), FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 1 }), consumer, producer, options, logger);

        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10, new string('x', 2_000_000)), stop.Token);
        await SettleUntilAsync(dispatcher, () => Failures() > 0);
        secretStore.IsUp = true;
        var before = Failures();
        await SettleUntilAsync(dispatcher, () => consumer.StoredOffsets.Count > 0 || Failures() > before + 20);

        Assert.Equal(10, Assert.Single(consumer.StoredOffsets).Offset);
        Assert.Equal(2_000_000, Assert.Single(producer.Publishes).Payload.Length);

        int Failures() => logger.Messages.Count(message => message.StartsWith("Failed to dead-letter", StringComparison.Ordinal));
    }

    // ---------- a response group with a new name ----------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponsePutBackByAFormerNameOfTheGroup_IsHandled(bool earlyAck)
    {
        // The response itself is committed under the old name, and the copy at the end of the partition is all that is left of it.
        var options = KafkaTestData.NewOptions();
        options.FormerResponseConsumerGroups = ["an-older-name", "old-name"];
        var (handled, _, _) = await HandleCopyForAsync("old-name", options, earlyAck);

        Assert.Equal(1, handled);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponsePutBackByAnotherGroup_IsSkipped_AndTheLogSaysSo(bool earlyAck)
    {
        var (handled, stored, log) = await HandleCopyForAsync("another\r\ngroup", KafkaTestData.NewOptions(), earlyAck);

        Assert.Equal((0, 1), (handled, stored));
        var line = Assert.Single(log, entry => entry.Message.Contains("another\\u000d\\u000agroup", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Warning, line.Level);
        Assert.Contains($"{Topic}[0]@42", line.Message, StringComparison.Ordinal);
        Assert.Contains("FormerResponseConsumerGroups", line.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusedResponse_GoesToTheEndOfItsPartition_OnceItHasHadItsTime(bool earlyAck)
    {
        // The ingress asks for some twenty seconds who is to get it, and the partition waits meanwhile.
        var clock = new VirtualTimeProvider();
        var producer = new FakeKafkaProducerClient();
        var runs = 0;
        var options = new KafkaSubscriberOptions();
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                clock.Advance(TimeSpan.FromSeconds(22));
                return Task.FromException(Round69KafkaTests.CannotTellYet());
            },
            options,
            producer: producer,
            role: KafkaSubscriberRole.ResponseIngress,
            clock: clock);

        _ = dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (producer.Publishes.Count == 0)
        {
            hangGuard.Token.ThrowIfCancellationRequested();
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            else
                await Task.Delay(1);
        }

        Assert.Equal(1, Volatile.Read(ref runs));
        Assert.NotNull(KafkaPutBackHeader.Read(producer.Publishes[0].Headers));
    }

    // ---------- what an operator is woken up for ----------

    [Fact]
    public async Task AFailedAttempt_IsAWarning_UntilItIsTheLastOne()
    {
        var logger = new Round69KafkaTests.LevelLogger();
        await using var dispatcher = CreateDispatcher(
            (_, _) => throw new InvalidOperationException("boom"), FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 3 }), logger: logger);

        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(
            [LogLevel.Warning, LogLevel.Warning, LogLevel.Error],
            logger.Entries.Where(entry => entry.Message.StartsWith("Kafka message handling failed", StringComparison.Ordinal)).Select(entry => entry.Level));
    }

    // ---------- what the producer is told ----------

    [Fact]
    public void ARequestWithoutAnAnswer_IsSentAgain_WhileThePublishStillHasTime()
    {
        // A broker that hangs closes nothing. The client's own limit for a request is a minute, twice the time of a publish.
        var options = KafkaTestData.NewOptions();
        var config = KafkaProducerClientAdapter.BuildConfig(options);
        Assert.InRange(config.SocketTimeoutMs ?? 60_000, 5_000, config.MessageTimeoutMs!.Value / 3);

        options.ConfigureProducer = own => own.SocketTimeoutMs = 45_000;
        Assert.Equal(45_000, KafkaProducerClientAdapter.BuildConfig(options).SocketTimeoutMs);
    }

    [Fact]
    public void AnErrorThatTheProducerKeepsReporting_IsLoggedOncePerKind()
    {
        // As for the consumers: it reports one for every attempt to connect.
        var logger = new Round69KafkaTests.LevelLogger();
        using var adapter = new KafkaProducerClientAdapter(KafkaTestData.NewOptions(), logger);
        var producer = Moq.Mock.Of<IProducer<string?, byte[]>>(client => client.Name == "client-a#producer-1");

        for (var attempt = 0; attempt < 5; attempt++)
        {
            adapter.OnProducerError(producer, new Error(ErrorCode.Local_AllBrokersDown, "1/1 brokers are down"));
            adapter.OnProducerError(producer, new Error(ErrorCode.Local_Transport, "Connect failed:\r\nforged line"));
        }

        Assert.Collection(
            logger.Entries,
            down => Assert.Contains("Local_AllBrokersDown: 1/1 brokers are down", down.Message, StringComparison.Ordinal),
            refused => Assert.Contains("Connect failed:\\u000d\\u000aforged line", refused.Message, StringComparison.Ordinal)); // a broker's text
        Assert.All(logger.Entries, entry => Assert.Equal(LogLevel.Warning, entry.Level));
    }

    // ---------- a counter for the dead letters ----------

    [Theory]
    [InlineData(false, KafkaSubscriberRole.Worker, "worker")]
    [InlineData(true, KafkaSubscriberRole.Worker, "worker")]
    [InlineData(false, KafkaSubscriberRole.ResponseIngress, "response")]
    [InlineData(true, KafkaSubscriberRole.ResponseIngress, "response")]
    internal async Task ADeadLetter_IsCountedOnce(bool earlyAck, KafkaSubscriberRole role, string expectedRole)
    {
        // Other tests write dead letters at the same time, so only what this test's own context does is counted.
        using var counted = new DeadLetterCount();
        var producer = new FakeKafkaProducerClient { TransientPublishFailuresBeforeSuccess = 1 };
        var options = FastRetries(new KafkaSubscriberOptions { MaxDeliveryAttempts = 2 });
        if (earlyAck)
            options.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        await using var dispatcher = CreateDispatcher((_, _) => throw new InvalidOperationException("boom"), options, producer: producer, role: role);

        dispatcher.Accept(KafkaTestData.Delivery(Topic, offset: 10), CancellationToken.None);
        await SettleUntilAsync(dispatcher, () => producer.Publishes.Count == 1);
        await KafkaTestData.WaitUntilAsync(() => counted.All.Length > 0, HangGuard);

        Assert.Equal([("kafka", expectedRole)], counted.All);
    }

    // ---------- helpers ----------

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static string? Header(FakeKafkaProducerClient.PublishCall copy, string name) => FakeKafkaProducerClient.Header(copy.Headers, name);

    private static KafkaSubscriberOptions FastRetries(KafkaSubscriberOptions options)
    {
        options.HandlerRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.HandlerRetryMaxDelay = TimeSpan.FromMilliseconds(2);
        return options;
    }

    private static Task SettleUntilAsync(KafkaMessageDispatcher dispatcher, Func<bool> reached)
        => KafkaTestData.WaitUntilAsync(
            () =>
            {
                dispatcher.SettleCompleted();
                return reached();
            },
            HangGuard);

    private static KafkaMessageDispatcher CreateDispatcher(
        Func<KafkaDelivery, CancellationToken, Task> handler,
        KafkaSubscriberOptions subscriberOptions,
        IKafkaConsumerClient? consumer = null,
        IKafkaProducerClient? producer = null,
        KafkaAsyncResponseTransportOptions? options = null,
        ILogger? logger = null,
        KafkaSubscriberRole role = KafkaSubscriberRole.Worker,
        string group = Group,
        TimeProvider? clock = null)
        => KafkaMessageDispatcher.Create(
            handler,
            consumer ?? new FakeKafkaConsumerClient(),
            producer ?? new FakeKafkaProducerClient(),
            options ?? KafkaTestData.NewOptions(),
            subscriberOptions,
            logger ?? NullLogger.Instance,
            Topic,
            group,
            role,
            clock: clock);

    private sealed record Stop(IReadOnlyList<long> Reported, IReadOnlyList<(LogLevel Level, string Message)> Log);

    /// <summary>
    /// Stops an early-ACK dispatcher whose only worker is in a long job (offset 1) with <paramref name="queued"/> jobs behind it,
    /// all of them committed.
    /// </summary>
    private static async Task<Stop> StopWithAQueueAsync(IKafkaProducerClient producer, int queued, TimeSpan drain)
    {
        var started = NewSignal();
        var ends = NewSignal();
        var reported = new ConcurrentQueue<long>();
        var logger = new Round69KafkaTests.LevelLogger();
        var options = new KafkaSubscriberOptions().UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: queued + 1, drain);
        options.OnBackgroundFailure = failure =>
        {
            reported.Enqueue(failure.Offset);
            return ValueTask.CompletedTask;
        };
        var dispatcher = CreateDispatcher(
            async (_, _) =>
            {
                started.TrySetResult();
                await ends.Task; // it takes no token, like every worker job
            },
            options,
            producer: producer,
            logger: logger);
        await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset: 1), CancellationToken.None);
        await started.Task.WaitAsync(HangGuard);
        for (var offset = 2; offset <= queued + 1; offset++)
            await dispatcher.HandleAsync(KafkaTestData.Delivery(Topic, offset), CancellationToken.None);

        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard); // the process ends after it
        var stop = new Stop([.. reported], logger.Entries);
        ends.SetResult();
        return stop;
    }

    /// <summary>Hands a copy that <paramref name="group"/> has put back to the response subscriber of the group "new-name".</summary>
    private static async Task<(int Handled, int Stored, IReadOnlyList<(LogLevel Level, string Message)> Log)> HandleCopyForAsync(
        string group,
        KafkaAsyncResponseTransportOptions options,
        bool earlyAck)
    {
        var handled = 0;
        var consumer = new FakeKafkaConsumerClient();
        var logger = new Round69KafkaTests.LevelLogger();
        var subscriberOptions = new KafkaSubscriberOptions();
        if (earlyAck)
            subscriberOptions.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8);
        var dispatcher = CreateDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            },
            subscriberOptions,
            consumer,
            options: options,
            logger: logger,
            role: KafkaSubscriberRole.ResponseIngress,
            group: "new-name");
        var now = DateTimeOffset.UtcNow;
        var copy = new KafkaDelivery(
            Topic, 0, 42, "{}", "corr",
            [KafkaTransportHeader.Utf8("correlationId", "corr"), new KafkaPutBackHeader(now.AddSeconds(-20), now.AddSeconds(-5), 0, group).ToHeader()]);

        await dispatcher.HandleAsync(copy, CancellationToken.None).WaitAsync(HangGuard);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(HangGuard); // lets the background worker finish
        return (Volatile.Read(ref handled), consumer.StoredOffsets.Count, logger.Entries);
    }

    private sealed class SecretStore
    {
        public volatile bool IsUp;
    }

    private static (KafkaAsyncResponseTransportOptions Options, SecretStore Store) LimitFromASecretStore()
    {
        var store = new SecretStore();
        var options = KafkaTestData.NewOptions();
        options.ConfigureProducer = config =>
        {
            if (!store.IsUp)
                throw new InvalidOperationException("the secret store is not up yet");
            config.MessageMaxBytes = 5_000_000;
        };
        return (options, store);
    }

    private static WorkerJobEnvelope Job(string argument) => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Shop.IOrders", MethodName = "Run", Params = [new CallbackParam { Value = argument }] },
        JobId = "job"
    };

    /// <summary>A topic that takes records up to a size, which it says only when it refuses one.</summary>
    private sealed class LimitedTopic(int limit) : IKafkaProducerClient
    {
        private int _refusals;

        public volatile int Limit = limit;

        public ConcurrentQueue<FakeKafkaProducerClient.PublishCall> Taken { get; } = new();

        public int Refusals => Volatile.Read(ref _refusals);

        public Task<KafkaPublishResult> PublishAsync(
            string topic, string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers, CancellationToken cancellationToken, int? partition = null)
        {
            if (KafkaMessageDispatcher.EstimateRecordSize(key, payload, headers) > Limit)
            {
                Interlocked.Increment(ref _refusals);
                return Task.FromException<KafkaPublishResult>(new KafkaException(new Error(ErrorCode.MsgSizeTooLarge)));
            }

            Taken.Enqueue(new(topic, key, Encoding.UTF8.GetString(payload), headers, partition));
            return Task.FromResult(new KafkaPublishResult(topic, 0, Taken.Count));
        }

        public void Dispose()
        {
        }
    }

    /// <summary>The dead letters that the instrument counts for whatever is called from where this was made.</summary>
    private sealed class DeadLetterCount : IDisposable
    {
        private readonly AsyncLocal<bool> _isMine = new();
        private readonly MeterListener _listener = new();
        private readonly ConcurrentQueue<(string?, string?)> _counted = new();

        public DeadLetterCount()
        {
            _isMine.Value = true;
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((_, count, tags, _) =>
            {
                if (!_isMine.Value)
                    return;

                string? transport = null, role = null;
                foreach (var (name, value) in tags)
                    (transport, role) = name switch { "transport" => (value as string, role), "role" => (transport, value as string), _ => (transport, role) };
                for (var i = 0; i < count; i++)
                    _counted.Enqueue((transport, role));
            });
            _listener.Start();
        }

        public (string?, string?)[] All => [.. _counted];

        public void Dispose() => _listener.Dispose();
    }

    /// <summary>What the flow does, and how often it was entered.</summary>
    public sealed class Script
    {
        public Func<IDurableFlowContext, Task> Body { get; set; } = _ => Task.CompletedTask;

        public int Runs;
    }

    public sealed class ScriptedFlow(Script script) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            Interlocked.Increment(ref script.Runs);
            return script.Body(flow);
        }
    }

    public interface IPlainJobs
    {
        Task RunAsync(string name);
    }

    public sealed class PlainJobs(ConcurrentQueue<string> run) : IPlainJobs
    {
        public Task RunAsync(string name)
        {
            run.Enqueue(name);
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// One partition of the worker topic on virtual time, and one process after the other that reads it. Transport, dispatcher,
    /// ingress and flow engine are the real ones. The partition hands its jobs out strictly in order, from the group's committed
    /// offset on, and deletes what is older than its retention, handled or not. Time passes only while a flow is asleep.
    /// </summary>
    private sealed class WorkerPartition : IDurableFlowExecutionObserver, IInProcessTimerParkObserver, IAsyncDisposable
    {
        public const string FlowId = "flow-1";
        private readonly TimeSpan _retention;
        private readonly KafkaAsyncResponseTransportOptions _options = KafkaTestData.NewOptions();
        private readonly InMemoryFlowStateStore _ledgers;
        private readonly object _gate = new();
        private readonly List<(KafkaDelivery Job, DateTime WrittenAtUtc)> _log = [];
        private readonly List<ServiceProvider> _providers = [];
        private readonly DateTimeOffset _began;
        private Process _process;
        private long _position;
        private DateTimeOffset? _asleepUntil;
        private volatile bool _isDying;
        private volatile bool _waitsForAnAnswer;

        public WorkerPartition(TimeSpan retention, Action<KafkaAsyncResponseTransportOptions>? configure = null)
        {
            _retention = retention;
            _began = Clock.GetUtcNow();
            _ledgers = new InMemoryFlowStateStore(Clock);
            _options.WorkerTopic = Topic;
            _options.WorkerTopicRetention = retention;
            FastRetries(_options.WorkerSubscriber);
            configure?.Invoke(_options);
            _process = new Process(this);
        }

        public VirtualTimeProvider Clock { get; } = new();

        public TimeSpan Elapsed => Clock.GetUtcNow() - _began;

        public Script Script { get; } = new();

        public ConcurrentQueue<string> JobsRun { get; } = new();

        public ConcurrentQueue<FakeKafkaProducerClient.PublishCall> DeadLetters { get; } = new();

        public string?[] WhyGivenUp => [.. DeadLetters.Select(letter => Header(letter, "exceptionMessage"))];

        /// <summary>The offsets that were deleted before anybody had handled them.</summary>
        public ConcurrentQueue<long> DeletedUnread { get; } = new();

        public bool FlowHasEnded { get; private set; }

        /// <summary>The flow's code is about to end the process.</summary>
        public bool IsDying => _isDying;

        /// <summary>Nothing is being handled, and there is nothing left to hand out.</summary>
        public bool IsIdle
        {
            get { lock (_gate) return _process.Handling.IsCompleted && _position >= _log.Count; }
        }

        public async Task<FlowState> LedgerAsync() => (await _ledgers.LoadAsync(FlowId))!;

        public async Task SetExecutionsThatLedNowhereAsync(int count)
        {
            var ledger = await LedgerAsync();
            ledger.AttemptsWithoutProgress = count;
            var revision = ledger.Revision++;
            Assert.True(await _ledgers.TryUpdateAsync(FlowId, ledger, revision, TimeSpan.FromDays(90)));
        }

        public Task StartFlowAsync() => _process.Services.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", FlowId);

        public Task ResumeFlowAsync() => _process.Services.GetRequiredService<IDurableFlows>().ResumeAsync(FlowId);

        public Task EnqueueAsync(string job) => _process.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IPlainJobs>(jobs => jobs.RunAsync(job));

        /// <summary>For the flow: what it does next ends the process.</summary>
        public Task EndTheProcess()
        {
            _isDying = true;
            return new TaskCompletionSource().Task;
        }

        /// <summary>The process is gone, and so is its lease by the time that the next one takes the partition over.</summary>
        public async Task KillTheProcessAsync()
        {
            _process.IsDead = true;
            if (await _ledgers.ObserveLeaseAsync(FlowId) is { LeaseId: { } lease })
                await _ledgers.ReleaseLeaseAsync(FlowId, lease);

            lock (_gate)
            {
                _asleepUntil = null;
                _position = _process.Committed;
            }

            _isDying = _waitsForAnAnswer = false;
            _process = new Process(this);
        }

        public async Task RunUntilAsync(Func<bool> reached, TimeSpan? notBeyond = null)
        {
            using var hangGuard = new CancellationTokenSource(HangGuard);
            while (!reached())
            {
                hangGuard.Token.ThrowIfCancellationRequested();
                if (_process.Handling.IsCompleted && Next() is { } job)
                {
                    await _process.HandleAsync(job);
                    continue;
                }

                DateTimeOffset? until;
                lock (_gate)
                    (until, _asleepUntil) = (_asleepUntil, null);
                if (until is not { } end)
                {
                    if (_waitsForAnAnswer && await StepAsync())
                        continue;

                    await Task.Delay(1); // the engine is at work
                    continue;
                }

                if (notBeyond is { } limit && end > _began + limit)
                {
                    lock (_gate)
                        _asleepUntil = end;
                    end = _began + limit;
                }

                Clock.AdvanceTo(end > Clock.GetUtcNow() ? end : Clock.GetUtcNow());
            }
        }

        /// <summary>
        /// Goes to the next timer while a run waits for an answer. False while there is nothing to go to yet: such a run looks at
        /// its ledger every quarter of an hour at least, so a later timer means that it has not armed its own. One that is due
        /// within half a minute limits what the engine is doing just now, as a rule, so it gets the time to finish.
        /// </summary>
        private async Task<bool> StepAsync()
        {
            if (Clock.NextTimerDueAt is not { } due || due - Clock.GetUtcNow() is var left && left > DurableFlowContext.MaxLedgerLookGap)
                return false;

            if (left <= FlowExecutionLease.DisposeJoinLimit && await HappensAsync(() => Clock.NextTimerDueAt != due))
                return true;

            var armed = Clock.ArmSequence;
            Clock.AdvanceTo(due);
            await HappensAsync(() => Clock.ArmSequence != armed); // what the timer has led to
            return true;

            async Task<bool> HappensAsync(Func<bool> change)
            {
                var began = TimeProvider.System.GetTimestamp();
                while (_waitsForAnAnswer && !change())
                {
                    if (TimeProvider.System.GetElapsedTime(began) > TimeSpan.FromSeconds(1))
                        return false;
                    await Task.Delay(1);
                }

                return true;
            }
        }

        private KafkaDelivery? Next()
        {
            lock (_gate)
            {
                while (_position < _log.Count)
                {
                    var (job, writtenAtUtc) = _log[(int)_position++];
                    if (Clock.GetUtcNow().UtcDateTime - writtenAtUtc <= _retention)
                        return job;

                    DeletedUnread.Enqueue(job.Offset);
                }

                return null;
            }
        }

        private void Append(string topic, string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers)
        {
            if (topic != Topic)
            {
                DeadLetters.Enqueue(new(topic, key, Encoding.UTF8.GetString(payload), headers));
                return;
            }

            lock (_gate)
            {
                var now = Clock.GetUtcNow().UtcDateTime;
                _log.Add((new KafkaDelivery(Topic, 0, _log.Count, Encoding.UTF8.GetString(payload), null, headers, key, now + _retention), now));
            }
        }

        // Told once the timer exists, so the clock may move.
        void IInProcessTimerParkObserver.OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
        {
            lock (_gate)
                _asleepUntil = new DateTimeOffset(waitEndsAtUtc);
        }

        ValueTask IDurableFlowExecutionObserver.OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            if (step.Kind is DurableFlowStepKind.Awaited)
                _waitsForAnAnswer = true;
            return default;
        }

        void IInProcessTimerParkObserver.OnAwaitedStepWaitEnded(string flowId, string stepName) => _waitsForAnAnswer = false;

        ValueTask IDurableFlowExecutionObserver.OnRunFinishedAsync(DurableFlowRunEvent run)
        {
            if (run.FlowId == FlowId)
                FlowHasEnded = true;
            return default;
        }

        public async ValueTask DisposeAsync()
        {
            _process.IsDead = true;
            foreach (var provider in _providers)
                await provider.DisposeAsync();
        }

        /// <summary>One process: once it is dead, nothing it had begun goes on.</summary>
        private sealed class Process : DurableFlowContextTestSupport.DelegatingFlowStateStore, IKafkaProducerClient
        {
            private readonly WorkerPartition _partition;
            private readonly FakeKafkaConsumerClient _consumer = new();
            private readonly KafkaMessageDispatcher _dispatcher;
            private readonly long _startedAt;

            public Process(WorkerPartition partition)
                : base(partition._ledgers)
            {
                _partition = partition;
                _startedAt = partition._position;
                var services = new ServiceCollection();
                services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
                services.AddSingleton<TimeProvider>(partition.Clock).AddSingleton(partition.Script).AddSingleton(partition.JobsRun);
                services.AddSingleton<IDurableFlowExecutionObserver>(partition).AddSingleton<IPlainJobs, PlainJobs>();
                services.AddAsyncResponse()
                    .WithInMemoryChannel()
                    .WithInMemoryDurableFlows(options =>
                    {
                        // The clock jumps by days, and a lease has to outlive that.
                        options.ExecutionLeaseDuration = TimeSpan.FromDays(90);
                        options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(40);
                    })
                    .WithDurableFlow<ScriptedFlow, string>();
                services.AddSingleton<IFlowStateStore>(this);
                services.AddSingleton<IWorkerTransport>(new KafkaWorkerTransport(Options.Create(partition._options), this));
                Services = services.BuildServiceProvider();
                partition._providers.Add(Services);
                var ingress = Services.GetRequiredService<IAsyncResponseIngress>();
                _dispatcher = CreateDispatcher((delivery, _) => ingress.HandleWorkerMessageAsync(delivery.Payload), partition._options.WorkerSubscriber, _consumer, this, partition._options);
            }

            public ServiceProvider Services { get; }

            public volatile bool IsDead;

            public Task Handling { get; private set; } = Task.CompletedTask;

            public long Committed => _consumer.StoredOffsets is [.., var last] ? last.Offset + 1 : _startedAt;

            public async Task HandleAsync(KafkaDelivery job)
            {
                await Handling;
                Handling = _dispatcher.HandleAsync(job, CancellationToken.None);
            }

            private Task<T> WhileAlive<T>(Func<Task<T>> call) => IsDead ? new TaskCompletionSource<T>().Task : call();

            Task<KafkaPublishResult> IKafkaProducerClient.PublishAsync(
                string topic, string? key, byte[] payload, IReadOnlyList<KafkaTransportHeader> headers, CancellationToken cancellationToken, int? partition)
                => WhileAlive(() =>
                {
                    _partition.Append(topic, key, payload, headers);
                    return Task.FromResult(new KafkaPublishResult(topic, 0, 0));
                });

            public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
                => WhileAlive(() => base.LoadAsync(flowId, cancellationToken));

            public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
                => WhileAlive(() => base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken));

            public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
                => WhileAlive(() => base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));

            public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
                => WhileAlive(() => base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));

            public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
                => IsDead ? new TaskCompletionSource().Task : base.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

            void IDisposable.Dispose()
            {
            }
        }
    }
}
