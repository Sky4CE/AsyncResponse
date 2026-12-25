using System.Collections.Concurrent;
using System.Text;
using AsyncResponse.Testing;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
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
/// What a RabbitMQ subscriber does with a delivery that is not over at once: one that failed and waits for its next
/// attempt, one whose time has not come, a durable flow that waits, and responses that wait for their waiters.
/// </summary>
public sealed class Round70RabbitMqTests
{
    /// <summary>Hang guard: nothing here is expected to take this long.</summary>
    internal static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan DefaultDelay = TimeSpan.FromSeconds(5);

    // ---------------------------------------------------------------- the pause before the next attempt

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedDelivery_GoesBackAfterTheRedeliveryDelay_AndTheOthersRunMeanwhile(bool response)
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.MaxConcurrency = 1; // so that the pause of the first has begun when the second runs
        var failed = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RoleOf(response),
            options,
            job => job == "fails" && Interlocked.Exchange(ref failed, 1) == 0 ? throw new InvalidOperationException("the store is away") : Task.CompletedTask,
            clock: clock);
        broker.Send("fails");
        broker.Send("next");

        await broker.WaitForAsync("ack:next");
        clock.Advance(DefaultDelay - TimeSpan.FromMilliseconds(1));
        Assert.Equal(["ack:next"], broker.Events);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await broker.WaitForAsync("ack:fails");

        Assert.Equal(["ack:next", "requeue:fails", "ack:fails"], broker.Events);
    }

    [Fact]
    public async Task ADependencyThatIsAwayForSeconds_CostsAJobAnAttemptPerDelay_AndNotTheJob()
    {
        // The delivery limit is the one RabbitMQ 4.0 to 4.2 give every quorum queue: past it the broker drops the message without a word.
        var clock = new VirtualTimeProvider();
        var back = clock.GetUtcNow() + TimeSpan.FromSeconds(12);
        var broker = new WorkQueueBroker { DeliveryLimit = 20 };
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            NewOptions(),
            _ =>
            {
                Interlocked.Increment(ref runs);
                return clock.GetUtcNow() < back ? throw new InvalidOperationException("connection refused") : Task.CompletedTask;
            },
            clock: clock);
        broker.Send("job");

        await AdvanceUntilAsync(clock, () => broker.Events.Any(entry => entry is "ack:job" or "drop:job"));

        Assert.Equal("ack:job", broker.Events.Last());
        Assert.InRange(runs, 2, 4); // after 0, 5 and 10 seconds, and once it is back; fewer when the clock runs ahead of the test
    }

    [Fact]
    public async Task ManyFailedJobs_HoldUpNoHealthyOne_WhileTheyWait()
    {
        // More of them than any share of the prefetch window: each keeps its prefetch credit and nothing else.
        var broker = new WorkQueueBroker();
        var clock = new VirtualTimeProvider();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            NewOptions(),
            job => job.StartsWith("poison", StringComparison.Ordinal) ? throw new InvalidOperationException("the job fails") : Task.CompletedTask,
            clock: clock);
        for (var number = 1; number <= 12; number++)
            broker.Send($"poison-{number}");
        for (var number = 1; number <= 40; number++)
            broker.Send($"healthy-{number}");

        await broker.WaitForAsync("ack:healthy-40");

        Assert.Equal(40, broker.Events.Count); // the clock has not moved: no failed one has gone back
    }

    [Fact]
    public async Task ARedeliveryDelayOfZero_GivesTheMessageBackAtOnce()
    {
        var broker = new WorkQueueBroker();
        var failed = 0;
        var options = NewOptions();
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => Interlocked.Exchange(ref failed, 1) == 0 ? throw new InvalidOperationException("the job fails") : Task.CompletedTask,
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("job");

        await broker.WaitForAsync("ack:job");

        Assert.Equal(["requeue:job", "ack:job"], broker.Events);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStop_GivesTheJobsThatWaitForTheirNextAttemptBackAtOnce(bool hostHasBegunToStop)
    {
        // Before the channel closes, which a handler still at work can hold up. While the consumer is registered the broker
        // would hand them straight back to this host, so a stop that has only begun does not send them yet.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var lifetime = new StoppingLifetime();
        var release = NewSignal();
        var started = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            NewOptions(),
            job =>
            {
                if (job == "fails")
                    throw new InvalidOperationException("the store is away");
                started.TrySetResult();
                return release.Task;
            },
            clock: clock,
            lifetime: lifetime);
        broker.Send("fails");
        broker.Send("still running");
        await started.Task.WaitAsync(HangGuard);
        if (hostHasBegunToStop)
        {
            lifetime.StopApplication();
            clock.Advance(DefaultDelay);
            Assert.Empty(broker.Events);
        }

        var stopping = host.StopAsync();
        await broker.WaitForAsync("requeue:fails");
        Assert.Equal(["requeue:fails"], broker.Events);
        release.TrySetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["requeue:fails", "ack:still running"], broker.Events);
        Assert.Equal(1, broker.Left);
    }

    [Fact]
    public async Task AJobThatWaitsForItsNextAttempt_WaitsForItOnTheNextChannelToo_WhenItsOwnIsLost()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            NewOptions(),
            job => job == "fails" && Interlocked.Increment(ref runs) == 1 ? throw new InvalidOperationException("the store is away") : Task.CompletedTask,
            logger,
            clock);
        broker.Send("fails");
        broker.Send("next");
        await broker.WaitForAsync("ack:next");

        broker.DropConnections();
        broker.Send("after");
        await broker.WaitForAsync("ack:after"); // on the next channel, which has given the failed one out before it
        Assert.Equal(1, Volatile.Read(ref runs));
        clock.Advance(DefaultDelay);
        await broker.WaitForAsync("ack:fails");

        Assert.Equal(["ack:next", "ack:after", "ack:fails"], broker.Events);
        Assert.Empty(broker.Errors);
        Assert.DoesNotContain(logger.Entries, entry => entry.Message.Contains("Skipping NACK", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AJobThatWaitsForItsNextAttempt_WhenItsQueueIsDeleted_LeavesACopyOrIsReported(bool hasDeadLetterExchange)
    {
        // A NACK into a queue that is gone is accepted without a word.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        var options = NewOptions();
        options.DeadLetterExchange = hasDeadLetterExchange ? "dlx" : null;
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job => job == "fails" ? throw new InvalidOperationException("the store is away") : Task.CompletedTask,
            logger,
            clock);
        broker.Send("fails");
        broker.Send("next");
        await broker.WaitForAsync("ack:next");

        broker.DeleteQueue();
        clock.Advance(DefaultDelay);

        await KafkaTestData.WaitUntilAsync(
            () => broker.Published.Any(copy => copy is { Exchange: "dlx", Body: "fails" }) || logger.Entries.Any(IsLoss),
            HangGuard);
        await host.StopAsync().WaitAsync(HangGuard);
        Assert.Equal(hasDeadLetterExchange, broker.Published.Any(copy => copy is { Exchange: "dlx", Body: "fails" }));
        Assert.Equal(!hasDeadLetterExchange, logger.Entries.Any(IsLoss));
        Assert.DoesNotContain("requeue:fails", broker.Events);

        // Its failure was a Warning: it was to run again.
        Assert.Contains("message id fails", Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error).Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, 1)]
    [InlineData("dlx", 0)]
    public async Task ACapOfZeroWithoutADeadLetterExchange_IsPointedOutAtStart(string? deadLetterExchange, int expected)
    {
        // On a quorum queue of RabbitMQ 4.0 to 4.2 "unlimited" ends after 20 returns, and nothing else says so.
        foreach (var role in new[] { RabbitMqSubscriberRole.Worker, RabbitMqSubscriberRole.ResponseIngress })
        {
            var logger = new LevelLogger();
            var options = NewOptions();
            options.DeadLetterExchange = deadLetterExchange;
            var broker = new WorkQueueBroker();
            await using var host = await SubscriberHost.StartAsync(broker, role, options, _ => Task.CompletedTask, logger);
            broker.Send("job");
            await broker.WaitForAsync("ack:job");

            var warnings = logger.Entries.Where(entry => entry.Level == LogLevel.Warning && entry.Message.Contains("4.0 to 4.2", StringComparison.Ordinal)).ToArray();
            Assert.Equal(expected, warnings.Length);
            Assert.All(warnings, warning =>
            {
                Assert.Contains(nameof(options.DeadLetterExchange), warning.Message, StringComparison.Ordinal);
                Assert.Contains(role is RabbitMqSubscriberRole.Worker ? "WorkerSubscriber.MaxDeliveryAttempts" : "ResponseSubscriber.MaxDeliveryAttempts", warning.Message, StringComparison.Ordinal);
            });
        }
    }

    [Theory]
    [InlineData(5, null, LogLevel.Error, "drops it")]
    [InlineData(5, "dlx", LogLevel.Warning, "'dlx'")]
    [InlineData(1, null, LogLevel.Error, "drops it")]
    public async Task TheLastAttemptOfAJob_IsReportedWithItsIdsAndWhatBecomesOfIt(int cap, string? deadLetterExchange, LogLevel level, string outcome)
    {
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        options.DeadLetterExchange = deadLetterExchange;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => throw new InvalidOperationException("the job fails"),
            logger);
        broker.Send("job-7", correlationId: "c-7");

        await broker.WaitForAsync("reject:job-7");
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(IsLastAttempt), HangGuard);

        Assert.Equal(cap - 1, broker.Events.Count(entry => entry == "requeue:job-7"));
        var line = Assert.Single(logger.Entries, IsLastAttempt);
        Assert.Equal(level, line.Level);
        Assert.Contains("c-7", line.Message, StringComparison.Ordinal);
        Assert.Contains($"attempt {cap}", line.Message, StringComparison.Ordinal);
        Assert.Contains(outcome, line.Message, StringComparison.Ordinal);

        static bool IsLastAttempt((LogLevel Level, string Message, Exception? Exception) entry)
            => entry.Message.Contains("job-7", StringComparison.Ordinal) && entry.Message.Contains("without requeue", StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- deliveries whose time has not come

    [Theory]
    [InlineData("own job", false)]
    [InlineData("own job", true)]
    [InlineData("refused response", false)]
    [InlineData("refused response", true)]
    [InlineData("channel outage", false)]
    [InlineData("channel outage", true)]
    public async Task ADeliveryWhoseTimeHasNotCome_IsLookedAtAgain_WithoutCostingAnAttempt(string reason, bool quorum)
    {
        // Its queue has returned it once, so a classic queue would give it up at its first failure.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { CountsReturns = quorum };
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.WorkerSubscriber.MaxDeliveryAttempts = options.ResponseSubscriber.MaxDeliveryAttempts = 5;
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            reason == "own job" ? RabbitMqSubscriberRole.Worker : RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ => Interlocked.Increment(ref looks) <= 7 ? throw NotYet(reason) : Task.CompletedTask,
            clock: clock);
        broker.Send("message", correlationId: "c", returns: 1);

        await AdvanceUntilAsync(clock, () => !broker.Events.IsEmpty, reason == "own job" ? TimeSpan.FromMinutes(1) : null);

        Assert.Equal(["ack:message"], broker.Events);
        Assert.Equal(8, looks);
    }

    [Fact]
    public async Task ARefusedResponse_IsNotTriedAgainWithoutAPause_AlsoWhereFailedOnesAre()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            response => response == "refused" && Interlocked.Increment(ref looks) == 1 ? throw NotYet("refused response") : Task.CompletedTask,
            clock: clock);
        broker.Send("refused", correlationId: "a");
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt is not null, HangGuard);

        Assert.Equal(1, Volatile.Read(ref looks));
        clock.Advance(TimeSpan.FromSeconds(1));
        await broker.WaitForAsync("ack:refused");
        Assert.Equal(2, looks);
    }

    [Fact]
    public async Task AResponseTheChannelGoesOnRefusing_CountsAsFailedAfterFourMinutes()
    {
        var clock = new VirtualTimeProvider();
        var began = clock.GetUtcNow();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.MaxDeliveryAttempts = 1;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ => throw NotYet("refused response"),
            clock: clock);
        broker.Send("response", correlationId: "c");

        await AdvanceUntilAsync(clock, () => !broker.Events.IsEmpty);

        Assert.Equal(["reject:response"], broker.Events);
        Assert.InRange(clock.GetUtcNow() - began, TimeSpan.FromMinutes(4), TimeSpan.FromMinutes(5));
    }

    [Fact]
    public async Task AWorkerJobThatFailsOnARefusedResponse_HasFailed()
    {
        // It has published a response itself, and repeating it repeats whatever else it does.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => throw NotYet("refused response"),
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("job");

        await broker.WaitForAsync("reject:job");

        Assert.Equal(["reject:job"], broker.Events);
    }

    [Theory]
    [InlineData("own job")]
    [InlineData("refused response")]
    public async Task WhileADeliveryWaitsForAnotherLook_TheOthersRun_AndAStopGivesItBack(string reason)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.MaxConcurrency = 1;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            reason == "own job" ? RabbitMqSubscriberRole.Worker : RabbitMqSubscriberRole.ResponseIngress,
            options,
            job => job == "too early" ? throw NotYet(reason) : Task.CompletedTask,
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("too early", correlationId: "a");
        for (var number = 1; number <= 20; number++)
            broker.Send($"next-{number}", correlationId: $"b{number}");
        await broker.WaitForAsync("ack:next-20");
        Assert.DoesNotContain("requeue:too early", broker.Events);

        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal("requeue:too early", broker.Events.Last());
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task WakeUpsOfFlowsThatRunElsewhere_DoNotCountAsFlowsThatWait()
    {
        // After a broker restart there are as many of them as flows, and nothing depends on them but the case that a process dies.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxWaitingJobs = 0; // a flow that waits would hold up the queue
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job => job.StartsWith("wake-up", StringComparison.Ordinal) ? throw NotYet("own job") : Task.CompletedTask,
            clock: new VirtualTimeProvider()); // never advanced
        for (var number = 1; number <= 3; number++)
            broker.Send($"wake-up-{number}");
        broker.Send("next");

        await broker.WaitForAsync("ack:next");

        Assert.Equal(["ack:next"], broker.Events);
    }

    private static Exception NotYet(string reason)
    {
        switch (reason)
        {
            case "own job":
                return new DurableFlowLeaseContendedException("flow", "the lease is held by a live execution of this same worker job") { IsHeldByOwnJob = true };
            case "refused response":
                return new RecoveryStateUnconfirmedException("c", new InvalidOperationException("the connection was away until moments ago"));
            default:
                var outage = new TimeoutException("the channel's store does not answer");
                ChannelOutage.Mark(outage);
                return outage;
        }
    }

    [Fact]
    public async Task ALongOutageOfTheChannel_DoesNotUseUpTheTimeThatItNeedsAfterwards()
    {
        // Away for more than three minutes, and then unable to tell for 90 seconds: both responses can be taken only after four
        // minutes and a half. One has waited from the beginning, the other arrives when the channel is back.
        var clock = new VirtualTimeProvider();
        var start = clock.GetTimestamp();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.MaxDeliveryAttempts = 2;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ => clock.GetElapsedTime(start).TotalSeconds switch
            {
                < 200 => throw NotYet("channel outage"),
                < 290 => throw NotYet("refused response"),
                _ => Task.CompletedTask
            },
            clock: clock);
        broker.Send("early", correlationId: "a");
        await AdvanceUntilAsync(clock, () => clock.GetElapsedTime(start) >= TimeSpan.FromSeconds(210));
        broker.Send("late", correlationId: "b");

        await AdvanceUntilAsync(clock, () => broker.Events.Count >= 2);

        Assert.Equal(["ack:early", "ack:late"], broker.Events.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task AResponse_HasAnEndOfItsOwn_HoweverOftenTheChannelComesBack()
    {
        // It may be the response itself that takes the connection down each time.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            NewOptions(),
            _ => throw NotYet(Interlocked.Increment(ref looks) % 2 == 1 ? "channel outage" : "refused response"),
            clock: clock);
        broker.Send("response", correlationId: "c");

        await AdvanceUntilAsync(clock, () => !broker.Events.IsEmpty, TimeSpan.FromSeconds(5));

        Assert.Equal("requeue:response", broker.Events.First()); // that attempt has counted
        Assert.True(looks > 2, $"it was given up at look {looks}");
    }

    [Fact]
    public async Task EarlyAck_AWakeUpOfARunningFlow_DoesNotOccupyAWorkerForAsLongAsTheFlowRuns()
    {
        // The broker has forgotten it, and what is left of it here waits for nothing but a crash of the other process.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 8);
        var next = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job == "wake-up")
                    throw NotYet("own job");
                next.TrySetResult();
                return Task.CompletedTask;
            },
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up");
        broker.Send("next");

        await next.Task.WaitAsync(HangGuard);

        Assert.Equal(("dlx", "wake-up"), broker.Published.Select(copy => (copy.Exchange, copy.Body)).Single());
    }

    [Theory]
    [InlineData("refused response")]
    [InlineData("channel outage")]
    public async Task EarlyAck_AResponseWhoseTimeHasNotCome_RunsAgain_AndIsNotDeadLettered(string reason)
    {
        // The broker has forgotten it: its first failure would be its last.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.ResponseSubscriber.UseAckAfterEnqueue(1, 8);
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ => Interlocked.Increment(ref looks) <= 5 ? throw NotYet(reason) : Task.CompletedTask,
            clock: clock);
        broker.Send("response", correlationId: "c");

        await AdvanceUntilAsync(clock, () => Volatile.Read(ref looks) == 6 || !broker.Published.IsEmpty);

        Assert.Empty(broker.Published);
        Assert.Equal(6, looks);
    }

    [Fact]
    public async Task EarlyAck_AStop_DoesNotWaitForAnotherLook_AndKeepsACopy()
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.ResponseSubscriber.UseAckAfterEnqueue(1, 8);
        var looked = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            _ =>
            {
                looked.TrySetResult();
                throw NotYet("refused response");
            },
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("response", correlationId: "c");
        await looked.Task.WaitAsync(HangGuard);

        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(("dlx", "response"), broker.Published.Select(copy => (copy.Exchange, copy.Body)).Single());
    }

    // ---------------------------------------------------------------- responses side by side

    [Fact]
    public async Task ResponsesToDifferentWaits_AreHandledSideBySide_AndThoseToOneWaitInTheirOrder()
    {
        // A response is settled only when its waiter has confirmed it: one busy waiter must not delay everybody else's answer.
        var broker = new WorkQueueBroker();
        var release = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            NewOptions(),
            response => response == "busy-1" ? release.Task : Task.CompletedTask);
        broker.Send("busy-1", correlationId: "busy");
        broker.Send("busy-2", correlationId: "busy");
        for (var number = 1; number <= 10; number++)
            broker.Send($"other-{number}", correlationId: $"c{number}");

        await KafkaTestData.WaitUntilAsync(() => broker.Events.Count == 10, HangGuard);
        Assert.DoesNotContain("ack:busy-2", broker.Events);
        release.TrySetResult();
        await broker.WaitForAsync("ack:busy-2");

        Assert.Equal(["ack:busy-1", "ack:busy-2"], broker.Events.Where(entry => entry.Contains("busy", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task ResponsesToOneWait_KeepTheirOrder_AlsoWhenTheIdIsOnlyInTheBody()
    {
        var broker = new WorkQueueBroker();
        var release = NewSignal();
        var handled = new ConcurrentQueue<string>();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            NewOptions(),
            async response =>
            {
                if (response.Contains("first", StringComparison.Ordinal))
                    await release.Task;
                handled.Enqueue(response);
            });
        broker.Send("""{"CorrelationId":"one","Step":"first"}""");
        broker.Send("""{"CorrelationId":"one","Step":"second"}""");
        broker.Send("""{"CorrelationId":"two","Step":"other"}""");

        await KafkaTestData.WaitUntilAsync(() => !handled.IsEmpty, HangGuard);
        release.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => handled.Count == 3, HangGuard);

        Assert.Equal(["other", "first", "second"], handled.Select(response => new[] { "first", "second", "other" }.Single(step => response.Contains(step, StringComparison.Ordinal))));
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 3)]
    public async Task JobsRunSideBySide_AsFarAsMaxConcurrencyAllows(int maxConcurrency, int expected)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxConcurrency = maxConcurrency;
        var release = NewSignal();
        var running = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                Interlocked.Increment(ref running);
                return release.Task;
            });
        for (var number = 1; number <= 6; number++)
            broker.Send($"job-{number}");

        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref running) >= expected, HangGuard);
        Assert.Equal(expected, Volatile.Read(ref running));
        release.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Events.Count == 6, HangGuard);
        Assert.Equal(6, running);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MessagesRunSideBySide_AlsoWhenTheirHandlersNeverGiveTheThreadBack(bool response)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxConcurrency = 3;
        using var together = new Barrier(3);
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RoleOf(response),
            options,
            _ => together.SignalAndWait(HangGuard) ? Task.CompletedTask : throw new TimeoutException("the others have not started"));
        for (var number = 1; number <= 3; number++)
            broker.Send($"message-{number}", correlationId: $"c{number}");

        await KafkaTestData.WaitUntilAsync(() => broker.Events.Count == 3, HangGuard);

        Assert.All(broker.Events, entry => Assert.StartsWith("ack:", entry, StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- flows that wait

    [Fact]
    public async Task AFlowThatWaitsForItsAnswer_DoesNotHoldUpTheNextJob_NorItself()
    {
        var broker = new WorkQueueBroker();
        await using var host = await FlowHost.StartAsync(broker);
        var flow = await host.StartFlowAsync("approval");
        var id = await host.WaitForRequestAsync(flow);

        await host.EnqueuePingAsync("next");
        await KafkaTestData.WaitUntilAsync(() => host.Pings.Contains("next"), HangGuard);
        Assert.Equal(FlowRunStatus.Running, (await host.StateAsync(flow))!.Status);
        await host.AnswerAsync(id);

        await host.WaitForSuccessAsync(flow);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AfterAReconnect_TheFlowsThatStillWait_NeitherDelayTheNextConsumerNorHoldUpTheQueue()
    {
        // Every wake-up is delivered a second time and waits beside the run it belongs to: twice as many wait as may.
        var broker = new WorkQueueBroker();
        await using var host = await FlowHost.StartAsync(broker, options =>
        {
            options.WorkerSubscriber.PrefetchCount = 8;
            options.WorkerSubscriber.MaxWaitingJobs = 6;
            options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromMinutes(10);
        });
        var flows = new List<string>();
        for (var number = 1; number <= 6; number++)
            flows.Add(await host.StartFlowAsync("approval"));
        var ids = new List<string>();
        foreach (var flow in flows)
            ids.Add(await host.WaitForRequestAsync(flow));

        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers == 2 && broker.Unsettled == 6, HangGuard);
        await host.EnqueuePingAsync("next");
        await KafkaTestData.WaitUntilAsync(() => host.Pings.Contains("next"), HangGuard);

        foreach (var id in ids)
            await host.AnswerAsync(id);
        foreach (var flow in flows)
            await host.WaitForSuccessAsync(flow);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
        Assert.Equal(6, host.Requests);
    }

    [Fact]
    public async Task ASecondDeliveryOfAWakeUp_WaitsForTheRunInThisProcess_AndDoesNotAskTheStore()
    {
        // The connection was lost under a flow that waits. Its run goes on here, and a look at it can only find it alive.
        var broker = new WorkQueueBroker();
        var answer = NewSignal();
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, NewOptions(), async job =>
        {
            if (job == "wake-up" && Interlocked.Increment(ref looks) == 1)
                await WaitLikeAFlowAsync(answer.Task);
        });
        broker.Send("wake-up");
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref looks) == 1, HangGuard);

        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers == 2 && broker.Unsettled == 1, HangGuard);
        broker.Send("next");
        await broker.WaitForAsync("ack:next");
        Assert.Equal(1, Volatile.Read(ref looks));
        answer.TrySetResult();
        await broker.WaitForAsync("ack:wake-up");

        Assert.Equal(1, looks); // nor does anybody ask whether there is something left to do
        Assert.Equal(["ack:next", "ack:wake-up"], broker.Events);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task WhenEveryWaitHoldsUpTheQueue_TheWarningNamesTheOptionThatIsInTheWay(int maxConcurrency)
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        await using var host = await FlowHost.StartAsync(
            broker,
            options =>
            {
                options.WorkerSubscriber.MaxWaitingJobs = 0;
                options.WorkerSubscriber.MaxConcurrency = maxConcurrency;
                options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromMilliseconds(50); // the flows still wait at the end
            },
            logger,
            clock);
        for (var number = 1; number <= 4; number++)
            await host.StartFlowAsync("approval");

        await AdvanceUntilAsync(clock, () => logger.Entries.Any(IsStandstill), TimeSpan.FromMinutes(1));

        Assert.Contains("WorkerSubscriber.MaxWaitingJobs", Assert.Single(logger.Entries, IsStandstill).Message, StringComparison.Ordinal);
        Assert.InRange(host.Requests, maxConcurrency, 2 * maxConcurrency - 1); // one can be taken while the one beside it does not wait yet

        static bool IsStandstill((LogLevel Level, string Message, Exception? Exception) entry)
            => entry.Level == LogLevel.Warning && entry.Message.Contains("nothing more", StringComparison.Ordinal);
    }

    [Fact]
    public async Task AWakeUpThatHasWaitedForLong_IsReplacedByACopy_BeforeTheBrokerTakesItBack()
    {
        // RabbitMQ closes the channel under a delivery older than consumer_timeout, and with it goes every other delivery on it.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        await using var host = await FlowHost.StartAsync(broker, WithConsumerTimeoutPassed, clock: clock);
        var flow = await host.StartFlowAsync("approval");
        var id = await host.WaitForRequestAsync(flow);
        Assert.Equal(1, broker.Unsettled);
        var sent = broker.Published.Count;

        await AdvanceUntilAsync(clock, () => broker.Published.Count > sent && broker.Events.Any(entry => entry.StartsWith("ack:", StringComparison.Ordinal)));
        Assert.Equal(broker.Published.First().Body, broker.Published.Last().Body);
        Assert.Equal(broker.Published.First().Properties.MessageId, broker.Published.Last().Properties.MessageId);
        Assert.Equal(1, broker.Left); // one wake-up is always there

        // The copy only waits for the run, and is replaced in its turn: that is no further run.
        await AdvanceUntilAsync(clock, () => broker.Published.Count > sent + 1 && broker.Unsettled == 1);
        Assert.All(broker.Published.Skip(sent), copy => Assert.Equal(1L, copy.Properties.Headers!["AR-Earlier-Runs"]));

        await host.AnswerAsync(id);
        await host.WaitForSuccessAsync(flow);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
        Assert.Equal(1, host.Requests);
        Assert.Equal(1, broker.Consumers);
    }

    [Fact]
    public async Task ARunThatFails_AfterItsWakeUpWasReplaced_IsReported_AndTheCopyGetsTheNextAttempt()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var answer = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async _ =>
            {
                if (Interlocked.Increment(ref runs) > 1)
                    return;
                await WaitLikeAFlowAsync(answer.Task);
                throw new InvalidOperationException("the next step fails");
            },
            logger,
            clock);
        broker.Send("wake-up");

        await AdvanceUntilAsync(clock, () => !broker.Published.IsEmpty && !broker.Events.IsEmpty && broker.Unsettled == 1);
        Assert.Equal(1, Volatile.Read(ref runs));
        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref runs) == 2 && broker.Left == 0, HangGuard);

        Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error && entry.Exception?.Message == "the next step fails");
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AWakeUpThatCannotBeReplaced_IsKept_AndTheNextRoundTriesAgain()
    {
        var clock = new VirtualTimeProvider();
        var refusals = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ => Interlocked.Increment(ref refusals) <= 2 ? throw new InvalidOperationException("the broker has no room") : Task.CompletedTask
        };
        var logger = new LevelLogger();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var answer = NewSignal();
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => WaitLikeAFlowAsync(answer.Task), logger, clock);
        broker.Send("wake-up");

        await AdvanceUntilAsync(clock, () => !broker.Events.IsEmpty);
        answer.TrySetResult();

        Assert.Equal("ack:wake-up", broker.Events.First());
        Assert.NotEmpty(broker.Published);
        var warning = Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Warning && entry.Message.Contains("could not be replaced", StringComparison.Ordinal));
        Assert.Contains("worker.ex", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task UnderACapOfOne_NoWakeUpIsReplaced()
    {
        // The copy would start the flow a second time once this process has died, and that cap promises that nothing is.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
        var answer = NewSignal();
        var started = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                started.TrySetResult();
                return WaitLikeAFlowAsync(answer.Task);
            },
            clock: clock);
        broker.Send("wake-up");
        await started.Task.WaitAsync(HangGuard);

        for (var round = 0; round < 20; round++)
            clock.Advance(TimeSpan.FromSeconds(1));
        answer.TrySetResult();
        await broker.WaitForAsync("ack:wake-up");

        Assert.Empty(broker.Published);
    }

    [Fact]
    public async Task AFlowThatWaits_WhenItsQueueIsDeleted_HasAWakeUpInTheNewOne()
    {
        // It was the only one there was: without it nothing would go on with the flow when this process dies.
        var broker = new WorkQueueBroker();
        await using var host = await FlowHost.StartAsync(broker, options => options.DeclareTopology = true);
        var flow = await host.StartFlowAsync("approval");
        var id = await host.WaitForRequestAsync(flow);

        broker.DeleteQueue();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers == 2 && broker.Left == 1, HangGuard);

        await host.AnswerAsync(id);
        await host.WaitForSuccessAsync(flow);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
        Assert.Equal(1, host.Requests);
    }

    [Theory]
    [InlineData(16, 5, 16, "ack:wake-up")] // it goes back as another copy, which says that it has failed
    [InlineData(16, 5, 17, "reject:wake-up")]
    [InlineData(1, 40, 38, "ack:wake-up")]
    [InlineData(1, 40, 39, "reject:wake-up")]
    public async Task AFlowWhoseRunsFailAfterALongWaitEachTime_IsGivenUpAtLast(ushort prefetchCount, int cap, int earlierRuns, string expected)
    {
        // The broker counts the deliveries of every copy from the start.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.PrefetchCount = prefetchCount;
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => throw new InvalidOperationException("nobody has answered"),
            clock: clock);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = (long)earlierRuns });

        await AdvanceUntilAsync(clock, () => !broker.Events.IsEmpty);

        Assert.Equal(expected, broker.Events.First());
        Assert.Equal(expected == "ack:wake-up" ? 1L : null, broker.Published.FirstOrDefault().Properties?.Headers!["AR-Earlier-Deliveries"]);
    }

    [Fact]
    public async Task AJobThatRuns_IsNotReplacedByACopy_HoweverLongItTakes()
    {
        // A copy of it would run at once, beside it.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var release = NewSignal();
        var started = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                started.TrySetResult();
                return release.Task;
            },
            clock: clock);
        broker.Send("job");
        await started.Task.WaitAsync(HangGuard);

        for (var tick = 0; tick < 20; tick++)
            clock.Advance(TimeSpan.FromSeconds(1));
        release.TrySetResult();
        await broker.WaitForAsync("ack:job");

        Assert.Empty(broker.Published);
        Assert.Equal(["ack:job"], broker.Events);
    }

    [Fact]
    public async Task AFlowThatSleeps_WhenItsQueueIsDeleted_HasAQueueForItsNextWakeUp()
    {
        // The subscriber declares the queue again only when nothing it has received runs any more, and the flow has to
        // publish into that queue first.
        var broker = new WorkQueueBroker();
        await using var host = await FlowHost.StartAsync(
            broker,
            options => options.DeclareTopology = true,
            flowOptions: options => options.MaxInProcessParkDuration = TimeSpan.FromMilliseconds(300));
        var flow = await host.StartFlowAsync("nap");
        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 1, HangGuard);

        broker.DeleteQueue();

        await host.WaitForSuccessAsync(flow);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AJobOfADeletedQueue_CanStillPublishAnotherOne()
    {
        // It runs, and holds the only place there is, while the queue is gone.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeclareTopology = true;
        await using var transport = new RabbitMqWorkerTransport(Options.Create(options), broker);
        var deleted = NewSignal();
        var started = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "parent")
                    return;
                started.TrySetResult();
                await deleted.Task;
                await transport.PublishAsync(Envelope("child"));
            });
        await transport.PublishAsync(Envelope("opens the channel"));
        broker.Send("parent");
        await started.Task.WaitAsync(HangGuard);

        broker.DeleteQueue();
        deleted.TrySetResult();

        await broker.WaitForAsync("ack:parent");
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Contains(broker.Published, publish => publish.Body.Contains("child", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- wake-ups and their copies

    [Theory]
    [InlineData(2, 0)]
    [InlineData(5, 0)]
    [InlineData(5, 2)] // the first fail at once, on the delivery itself
    public async Task AFlowWhoseRunsWaitForLongAndFail_IsGivenUpAfterTheLastItMayHave(int cap, int quickRuns)
    {
        // Every run fails on a wake-up that has been replaced, and the broker counts the deliveries of each copy from the start.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        ReplacedOnceARun(broker, options);
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up")
                    return;
                var run = Interlocked.Increment(ref runs);
                if (run <= quickRuns)
                    throw new InvalidOperationException("refused at once");
                DeliverySlot.Current!.ExecutesRun = true;
                options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
                var acknowledged = Count(broker, "ack");
                await WaitLikeAFlowAsync(WaitForItsCopyAsync(broker, $"next-{run}", () => Count(broker, "ack") > acknowledged));
                throw new InvalidOperationException("nobody has answered");
            },
            clock: clock);
        broker.Send("wake-up");

        await AdvanceUntilAsync(clock, () => Count(broker, "reject") > 0);

        Assert.Equal(cap, runs);
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(2, true, 2)]
    [InlineData(3, true, 3)]
    [InlineData(4, true, 4)] // the last attempt is one whose wake-up is replaced
    [InlineData(5, true, 5)]
    [InlineData(8, true, 8)]
    [InlineData(18, true, 18)]
    [InlineData(5, false, 2)] // a classic queue counts to two
    public async Task AFlowWhoseStepFailsEachTime_HasAsManyAttemptsAsTheCapSays(int cap, bool countsReturns, int expected)
    {
        // The queue has counted every failure. From the fourth delivery on a copy takes the place of the wake-up when the flow
        // begins to wait, because it may be another job that sends everything back; what has failed must not be forgotten by that.
        var broker = new WorkQueueBroker { CountsReturns = countsReturns };
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, async job =>
        {
            if (job != "wake-up")
                return;
            var run = Interlocked.Increment(ref runs);
            await WaitLikeAFlowAsync(WaitForItsCopyAsync(broker, $"next-{run}", () => run != 4 || broker.Published.Count == 1));
            throw new TimeoutException("nobody has answered");
        });
        broker.Send("wake-up");

        await KafkaTestData.WaitUntilAsync(() => Count(broker, "reject") > 0, HangGuard);

        Assert.Equal(expected, runs);
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task ARunThatAStopHandsBack_IsNoneOfTheAttemptsOfAFlowThatFails()
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var (waits, stopped) = (NewSignal(), NewSignal());
        var runs = 0;
        async Task HandleAsync(string job)
        {
            if (job != "wake-up")
                return;
            var run = Interlocked.Increment(ref runs);
            await WaitLikeAFlowAsync(WaitForItsCopyAsync(broker, $"next-{run}", () => run != 4 || broker.Published.Count == 1));
            if (run != 4)
                throw new TimeoutException("nobody has answered");
            waits.TrySetResult();
            await stopped.Task;
            throw new DurableFlowInterruptedException("the host is stopping");
        }

        var (logger, lifetime) = (new LevelLogger(), new StoppingLifetime());
        await using (var first = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, HandleAsync, logger, lifetime: lifetime))
        {
            broker.Send("wake-up");
            await waits.Task.WaitAsync(HangGuard);
            lifetime.StopApplication();
            var stop = first.StopAsync();
            await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("handler still running", StringComparison.Ordinal)), HangGuard);
            stopped.TrySetResult(); // the broker sends this host nothing more by now
            await stop.WaitAsync(HangGuard);
        }

        await using var second = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, HandleAsync);
        await KafkaTestData.WaitUntilAsync(() => Count(broker, "reject") > 0, HangGuard);

        Assert.Equal(6, runs);
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AFailedRunWhoseWakeUpWasReplaced_WaitsForTheRedeliveryDelayAsWell()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        ReplacedOnceARun(broker, options);
        var fail = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, async job =>
        {
            if (job != "wake-up" || Interlocked.Increment(ref runs) > 1)
                return;
            await WaitLikeAFlowAsync(fail.Task);
            throw new TimeoutException("nobody has answered");
        }, clock: clock);
        broker.Send("wake-up");
        await AdvanceUntilAsync(clock, () => Count(broker, "ack") > 0);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(1);
        broker.Send("next");
        await broker.WaitForAsync("ack:next"); // so the copy waits for the run

        fail.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 1, HangGuard);
        broker.Send("after"); // a flow that goes on comes before what has not started
        await broker.WaitForAsync("ack:after");
        Assert.Equal(1, Volatile.Read(ref runs));

        await AdvanceUntilAsync(clock, () => broker.Left == 0, TimeSpan.FromMinutes(1));
        Assert.Equal(2, runs);
    }

    [Fact]
    public async Task AJobThatWasHeldUpBehindAFullListOfFlows_KeepsItsAttempts()
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxWaitingJobs = 0;
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        ReplacedOnceARun(broker, options);
        var answer = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job == "wake-up")
                    return WaitLikeAFlowAsync(answer.Task);
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("fails each time");
            },
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up");
        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 1, HangGuard);
        broker.Send("job", returns: 3);
        await KafkaTestData.WaitUntilAsync(() => Count(broker, "ack") == 1, HangGuard); // a copy has taken its place

        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);

        Assert.Equal(2, runs); // the fourth and the fifth
        Assert.Contains("reject:job", broker.Events);
    }

    [Fact]
    public async Task TheLastRunAFlowMayHave_CanStillSucceed_WhenItWaitsForLong()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxDeliveryAttempts = 2;
        ReplacedOnceARun(broker, options);
        var answer = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job == "next")
                    return Task.CompletedTask;
                Interlocked.Increment(ref runs);
                return WaitLikeAFlowAsync(answer.Task);
            },
            clock: clock);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = 17L });
        await AdvanceUntilAsync(clock, () => Count(broker, "ack") > 0);
        broker.Send("next");
        await broker.WaitForAsync("ack:next"); // so the copy waits for the run

        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);

        Assert.Equal(["ack:wake-up", "ack:next", "ack:wake-up"], broker.Events);
        Assert.Equal(1, runs); // and the copy is not asked whether there is something left to do
    }

    [Theory]
    [InlineData(17, "ack:wake-up")]
    [InlineData(18, "reject:wake-up")]
    public async Task AWakeUpWhoseFlowHasHadItsRuns_StartsNoOtherOne(int earlierRuns, string expected)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 2;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => Task.CompletedTask);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = (long)earlierRuns });

        await KafkaTestData.WaitUntilAsync(() => !broker.Events.IsEmpty, HangGuard);

        Assert.Equal([expected], broker.Events);
    }

    [Fact]
    public async Task AFlowThatWaitsAcrossManyDeploys_IsNotGivenUp()
    {
        // Each host holds the copy of its wake-up when it stops. The run hands itself over to a fresh wake-up a few seconds later,
        // and the copy must go with it: it has counted the run, and would go on with the flow in place of the fresh one.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var store = new InMemoryFlowStateStore(clock);
        var (flow, id) = ("", "");
        for (var deploy = 1; deploy <= 22; deploy++)
        {
            RabbitMqAsyncResponseOptions? live = null;
            var lifetime = new StoppingLifetime();
            await using var host = await FlowHost.StartAsync(
                broker,
                options =>
                {
                    live = options;
                    WithConsumerTimeoutPassed(options);
                    ReplacedOnceARun(broker, options);
                    options.WorkerSubscriber.MaxDeliveryAttempts = 5;
                },
                clock: clock,
                store: store,
                lifetime: lifetime,
                engineClock: clock);
            if (deploy == 1)
            {
                flow = await host.StartFlowAsync("approval");
                id = await host.WaitForRequestAsync(flow);
                live!.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
            }

            var acknowledged = Count(broker, "ack");
            await AdvanceUntilAsync(clock, () => Count(broker, "ack") > acknowledged); // the wake-up of this run has been replaced
            await host.EnqueuePingAsync("next");
            await KafkaTestData.WaitUntilAsync(() => host.Pings.Length == 1, HangGuard); // so the copy waits here

            lifetime.StopApplication();
            var stop = host.DisposeAsync().AsTask();
            await Task.Delay(20); // the subscriber stops before the run does
            clock.Advance(TimeSpan.FromSeconds(5)); // for so long the step still waits for its answer
            await stop.WaitAsync(HangGuard);
            Assert.Equal((0, 1), (Count(broker, "reject"), broker.Left)); // the fresh wake-up
        }

        await using var last = await FlowHost.StartAsync(broker, options => options.WorkerSubscriber.MaxDeliveryAttempts = 5, store: store, engineClock: clock);
        await last.AnswerUntilSuccessAsync(flow, id, () => clock.Advance(TimeSpan.FromSeconds(1)));
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(0, Count(broker, "reject"));
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(20)] // the job kills the process at once, and a publish takes its time
    public async Task OneJobThatKillsItsProcess_DoesNotUseUpTheFlowsThatWaitBesideIt(int millisecondsOfAPublish)
    {
        // The broker takes everything back each time a process dies, and hands the flows out first: they are older.
        var broker = new WorkQueueBroker { OnPublish = _ => Task.Delay(millisecondsOfAPublish) };
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromMilliseconds(50); // for the end of the test: the handlers never return
        for (var flow = 1; flow <= 3; flow++)
            broker.Send($"flow-{flow}");
        broker.Send("killer");

        var hosts = new List<SubscriberHost>();
        for (var death = 0; Count(broker, "reject") == 0; death++)
        {
            Assert.True(death < 40, "nothing is given up");
            var process = new ProcessConnections(broker);
            var killed = NewSignal();
            var never = new TaskCompletionSource().Task;
            hosts.Add(await SubscriberHost.StartAsync(process, RabbitMqSubscriberRole.Worker, options, job =>
            {
                if (job != "killer")
                    return WaitLikeAFlowAsync(never);
                killed.TrySetResult();
                return never;
            }));
            await KafkaTestData.WaitUntilAsync(() => killed.Task.IsCompleted || Count(broker, "reject") > 0, HangGuard);
            await process.DieAsync();
        }

        // One of them may be there twice: the process can end between the copy of a wake-up and its acknowledgement.
        Assert.Equal(["reject:killer"], broker.Events.Where(entry => entry.StartsWith("reject:", StringComparison.Ordinal)));
        Assert.Equal(["flow-1", "flow-2", "flow-3"], broker.NamesLeft.Distinct().Order(StringComparer.Ordinal));
        await Task.WhenAll(hosts.Select(host => host.DisposeAsync().AsTask()));
    }

    [Fact]
    public async Task TwoQueuesOnOneAddress_DoNotMultiplyTheWakeUpsOfAFlow()
    {
        // Each copy goes to the exchange, and so to both queues. Every deployment has a store of its own here, and a run of its own.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { SecondQueue = "worker.q2" };
        await using var one = await FlowHost.StartAsync(broker, WithConsumerTimeoutPassed, clock: clock);
        await using var other = await FlowHost.StartAsync(
            broker,
            options =>
            {
                WithConsumerTimeoutPassed(options);
                options.WorkerQueue = "worker.q2";
            },
            clock: clock);
        var flow = await one.StartFlowAsync("approval");
        var ids = new[] { await one.WaitForRequestAsync(flow), await other.WaitForRequestAsync(flow) };

        await AdvanceUntilAsync(clock, () => broker.Published.Count > 12);
        await KafkaTestData.WaitUntilAsync(() => broker.LeftIn("worker.q") == 1 && broker.LeftIn("worker.q2") == 1, HangGuard);

        await one.AnswerAsync(ids[0]);
        await one.WaitForSuccessAsync(flow);
        await other.AnswerAsync(ids[1]);
        await other.WaitForSuccessAsync(flow);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
        Assert.Equal((1, 1), (one.Requests, other.Requests));
    }

    [Fact]
    public async Task ACopyThatArrivesBeforeItsPublishIsConfirmed_IsKept()
    {
        // The delivery it replaces is still held at that moment, and goes when the confirmation has come.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var confirmed = NewSignal();
        var answer = NewSignal();
        var runs = 0;
        broker.OnConfirm = () =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30); // one copy is enough
            return confirmed.Task;
        };
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job != "wake-up")
                    return Task.CompletedTask;
                Interlocked.Increment(ref runs);
                return WaitLikeAFlowAsync(answer.Task);
            },
            clock: clock);
        broker.Send("wake-up");
        await AdvanceUntilAsync(clock, () => broker.Unsettled == 2);
        broker.Send("next");
        await broker.WaitForAsync("ack:next"); // so the copy has been looked at
        Assert.Equal(["ack:next"], broker.Events);

        confirmed.TrySetResult();
        await broker.WaitForAsync("ack:wake-up");

        Assert.Equal(1, broker.Left);
        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(1, runs);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task ACopyWhosePublishWasNotConfirmed_IsNoWakeUpTooMany()
    {
        // The publish failed after the broker had taken the message. The delivery stays, and the copy arrives beside it.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var confirms = 0;
        var answer = NewSignal();
        broker.OnConfirm = () => Interlocked.Increment(ref confirms) <= 3 ? throw new TimeoutException("not confirmed") : Task.CompletedTask;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => WaitLikeAFlowAsync(answer.Task), clock: clock);
        broker.Send("wake-up");

        await AdvanceUntilAsync(clock, () => Volatile.Read(ref confirms) > 5);
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 1, HangGuard);
        answer.TrySetResult();

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task ALostAcknowledgement_LeavesOneWakeUpAfterTheReconnect()
    {
        // The copy is with the broker, and so is what it was to replace. Both come back on the next channel.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { LosesAck = name => name == "wake-up" };
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        var answer = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => Interlocked.Increment(ref runs) == 1 ? WaitLikeAFlowAsync(answer.Task) : Task.CompletedTask,
            clock: clock);
        broker.Send("wake-up");
        await AdvanceUntilAsync(clock, () => broker.Unsettled == 2);
        broker.LosesAck = null;

        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers == 2 && broker.Left == 1, HangGuard);
        Assert.Equal(1, Volatile.Read(ref runs));
        answer.TrySetResult();

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task WhatWaitsBehindAFullListOfFlows_GoesBackToTheQueue_BeforeTheBrokerTakesItBack()
    {
        // Nothing of it has been started. The broker would close the channel under everything else the subscriber holds, count a
        // return, and give the message up after enough of them.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxWaitingJobs = 0;
        var answer = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job == "wake-up")
                    return WaitLikeAFlowAsync(answer.Task);
                Interlocked.Increment(ref runs);
                return Task.CompletedTask;
            },
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up");
        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 1, HangGuard);
        broker.Send("job", returns: 2);

        await KafkaTestData.WaitUntilAsync(() => !broker.Published.IsEmpty, HangGuard);
        options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30); // once is enough
        var copy = broker.Published.First();
        Assert.Equal(("worker.ex", "job", 2L), (copy.Exchange, copy.Body, copy.Properties.Headers!["AR-Earlier-Runs"])); // its returns are not forgotten
        Assert.Equal(0, Volatile.Read(ref runs));

        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(1, runs);
        Assert.Equal(1, broker.Consumers);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task WhatWaitsBehindAFullListOfFlows_StaysAsItIs_UnderACapOfOne()
    {
        // That cap promises that nothing is started twice. A publish that seems to have failed can leave a copy too many.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        options.WorkerSubscriber.MaxWaitingJobs = 0;
        options.WorkerSubscriber.MaxDeliveryAttempts = 1;
        var answer = NewSignal();
        var logger = new LevelLogger();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job => job == "wake-up" ? WaitLikeAFlowAsync(answer.Task) : Task.CompletedTask,
            logger: logger,
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up");
        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 1, HangGuard);
        broker.Send("job");
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("starts nothing more for now", StringComparison.Ordinal)), HangGuard);

        answer.TrySetResult();
        await broker.WaitForAsync("ack:job");

        Assert.Empty(broker.Published);
    }

    [Fact]
    public async Task TheWakeUpOfARunThatAnotherHostHandedBack_EndsTheWaitOfItsCopyHere()
    {
        // The other host has stopped, and has published the wake-up once more with the count from before its run.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 2;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var looks = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => Interlocked.Increment(ref looks) switch
            {
                1 => throw NotYet("own job"),
                2 => throw new InvalidOperationException("fails"),
                _ => Task.CompletedTask
            },
            clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = 17L });
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref looks) == 1, HangGuard);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = 3L });

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);

        // With 17 that failure would have been the last. The one that has failed went back as another copy.
        Assert.Equal((3, 0, 0), (Count(broker, "ack"), Count(broker, "requeue"), Count(broker, "reject")));
        Assert.Equal(3, looks);
    }

    [Fact]
    public async Task AStop_HandsARunBackWithTheSmallestCount_ThatOneOfItsCopiesHas()
    {
        // The run began on a copy that had counted the run before it. Another copy knows that a stop has ended that one.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        ReplacedOnceARun(broker, options);
        var stop = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job == "next" || Interlocked.Increment(ref runs) > 1)
                    return;
                await WaitLikeAFlowAsync(stop.Task);
                throw new DurableFlowInterruptedException("the host is stopping");
            },
            clock: clock);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = 5L });
        await AdvanceUntilAsync(clock, () => Count(broker, "ack") > 0);
        broker.Send("wake-up", headers: new() { ["AR-Earlier-Runs"] = 4L });
        broker.Send("next");
        await broker.WaitForAsync("ack:next"); // so all copies wait for the run

        stop.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);

        Assert.Equal([6L, 4L], broker.Published.Select(copy => copy.Properties.Headers!["AR-Earlier-Runs"]));
        Assert.Equal([1L, 0L], broker.Published.Select(copy => copy.Properties.Headers!["AR-Earlier-Deliveries"]));
    }

    [Fact]
    public async Task WhenTheProcessOfAFlowDies_TheHolderOfItsCopyGoesOnWithIt()
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var ledgers = new InMemoryFlowStateStore(clock);
        var (connections, store) = (new ProcessConnections(broker), new ProcessStore(ledgers));
        var first = await FlowHost.StartAsync(
            connections,
            options =>
            {
                WithConsumerTimeoutPassed(options);
                options.WorkerSubscriber.PrefetchCount = 1; // it has no room for the copy
                options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromMilliseconds(50);
            },
            clock: clock,
            store: store,
            engineClock: clock);
        var flow = await first.StartFlowAsync("approval");
        var id = await first.WaitForRequestAsync(flow);
        await using var second = await FlowHost.StartAsync(broker, clock: clock, store: ledgers, engineClock: clock);
        await AdvanceUntilAsync(clock, () => Count(broker, "ack") > 0 && broker.Unsettled == 1);

        store.IsDead = true;
        await connections.DieAsync();
        await second.AnswerUntilSuccessAsync(flow, id, () => clock.Advance(TimeSpan.FromSeconds(5)));

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal((1, 0), (first.Requests, second.Requests)); // the request was not sent again
        Assert.Empty(broker.Errors);
        await first.DisposeAsync();
    }

    [Theory]
    [InlineData(1, 2)] // the copy is taken when the run has ended, and looks itself
    [InlineData(2, 1)] // the copy is held beside the run, and goes with it
    public async Task AFlowThatRunsOneStepForLong_KeepsItsWakeUpAsWell(int places, int looks)
    {
        // It does not wait, and yet the lease of its run keeps the copy from running beside it.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithConsumerTimeoutPassed(options);
        ReplacedOnceARun(broker, options);
        options.WorkerSubscriber.MaxConcurrency = places;
        var release = NewSignal();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job == "next")
                    return Task.CompletedTask;
                Interlocked.Increment(ref runs);
                DeliverySlot.Current!.ExecutesRun = true;
                return release.Task;
            },
            clock: clock);
        broker.Send("wake-up");

        await AdvanceUntilAsync(clock, () => Count(broker, "ack") > 0);
        broker.Send("next");
        if (places > 1)
            await broker.WaitForAsync("ack:next"); // so the copy has given its place away, and waits for the run
        Assert.Equal(1, Volatile.Read(ref runs));
        release.TrySetResult();

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(looks, runs);
        Assert.Empty(broker.Errors);
    }

    // ---------------------------------------------------------------- attempts that were none, and queues that are none

    [Theory]
    [InlineData(16, 5, 15, true)]
    [InlineData(16, 5, 17, true)]
    [InlineData(16, 5, 18, false)]
    [InlineData(1, 5, 9, true)]
    [InlineData(1, 5, 10, false)]
    [InlineData(500, 5, 19, true)]
    [InlineData(500, 5, 20, false)] // before RabbitMQ 4 drops it at its own limit, without a word
    [InlineData(16, 40, 39, true)]
    [InlineData(16, 40, 40, false)]
    public async Task AQuorumQueuesCount_SpeaksAgainstAJob_OnlyPastWhatItsPrefetchWindowExplains(ushort prefetchCount, int cap, int returned, bool runs)
    {
        // Every time a long job in front ends its consumer, the jobs behind it are returned as well and move up one place.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.PrefetchCount = prefetchCount;
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => Task.CompletedTask);
        broker.Send("job", returns: returned);

        await KafkaTestData.WaitUntilAsync(() => !broker.Events.IsEmpty, HangGuard);

        Assert.Equal([runs ? "ack:job" : "reject:job"], broker.Events);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task AStreamInPlaceOfAQueue_IsReportedOnce(bool response, bool earlyAck)
    {
        // It hands every message to every subscriber and takes a NACK for an acknowledgement; only this header shows it.
        var broker = new WorkQueueBroker();
        var logger = new LevelLogger();
        var options = NewOptions();
        if (earlyAck)
            options.WorkerSubscriber.UseAckAfterEnqueue(1, 8);
        await using var host = await SubscriberHost.StartAsync(broker, RoleOf(response), options, _ => Task.CompletedTask, logger);
        for (var number = 0; number < 3; number++)
            broker.Send($"job-{number}", headers: new() { ["x-stream-offset"] = (long)number });

        await KafkaTestData.WaitUntilAsync(() => broker.Events.Count == 3, HangGuard);

        var line = Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error);
        Assert.Contains("stream", line.Message, StringComparison.Ordinal);
        Assert.Contains(response ? "response.q" : "worker.q", line.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- options

    [Theory]
    [InlineData(0, false, true)]
    [InlineData(5, false, true)]
    [InlineData(1, false, false)] // nothing is replaced
    [InlineData(5, true, false)] // nothing is held
    public void TheTransportSays_WhetherAStepMayWaitForLongerThanTheCeiling(int cap, bool earlyAck, bool expected)
    {
        var options = new RabbitMqAsyncResponseOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        if (earlyAck)
            options.WorkerSubscriber.UseAckAfterEnqueue(1, 8);

        Assert.Equal(expected, new RabbitMqWorkerTransport(Options.Create(options)).LooksAfterWaitingFlows);
    }

    [Theory]
    [InlineData("RedeliveryDelay", -1)]
    [InlineData("RedeliveryDelay", 100 * 24 * 3600)] // no timer runs that long
    [InlineData("RedeliveryDelay", 1800)] // the broker would take the message back first
    [InlineData("MaxConcurrency", 0)]
    [InlineData("MaxConcurrency", 65)] // more than are ever delivered at once
    [InlineData("MaxWaitingJobs", -1)]
    public void AValueThatCannotWork_IsRefusedAtStart(string option, int value)
    {
        foreach (var role in new[] { RabbitMqSubscriberRole.Worker, RabbitMqSubscriberRole.ResponseIngress })
        {
            var options = new RabbitMqAsyncResponseOptions();
            var subscriber = role is RabbitMqSubscriberRole.Worker ? options.WorkerSubscriber : options.ResponseSubscriber;
            switch (option)
            {
                case "RedeliveryDelay":
                    subscriber.RedeliveryDelay = TimeSpan.FromSeconds(value);
                    break;
                case "MaxConcurrency":
                    subscriber.MaxConcurrency = value;
                    break;
                default:
                    subscriber.MaxWaitingJobs = value;
                    break;
            }

            var refused = Assert.Throws<InvalidOperationException>(() => RabbitMqMessageDispatcher.ValidateOptions(options, subscriber, role));
            Assert.Contains(option, refused.Message, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    [InlineData(16)]
    public async Task APrefetchCountBelowTheDefaultResponseConcurrency_StillStarts(ushort prefetchCount)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.PrefetchCount = prefetchCount;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.ResponseIngress, options, _ => Task.CompletedTask);
        broker.Send("response", correlationId: "c");

        await broker.WaitForAsync("ack:response");
    }

    [Theory]
    [InlineData(1, 1, 256, 30)] // nothing else is ever held: the whole timeout
    [InlineData(2, 1, 256, 15)]
    [InlineData(16, 1, 256, 15)]
    [InlineData(200, 1, 256, 15)] // a large window for flows that wait must not turn timers into a stream of wake-ups
    [InlineData(16, 1, 0, 1.875)] // every wait holds up the next: one after the other
    [InlineData(16, 1, 8, 15)] // however many wait
    [InlineData(16, 4, 0, 7.5)]
    [InlineData(200, 1, 0, 1)] // never less than a minute
    public void TheInFlightCeiling_SharesTheConsumerTimeout_OnlyAmongWaitsThatHoldEachOtherUp(ushort prefetchCount, int maxConcurrency, int maxWaitingJobs, double minutes)
    {
        var options = new RabbitMqAsyncResponseOptions();
        options.WorkerSubscriber.PrefetchCount = prefetchCount;
        options.WorkerSubscriber.MaxConcurrency = maxConcurrency;
        options.WorkerSubscriber.MaxWaitingJobs = maxWaitingJobs;

        Assert.Equal(TimeSpan.FromMinutes(minutes), new RabbitMqWorkerTransport(Options.Create(options)).MaxInFlightDuration);
    }

    // ---------------------------------------------------------------- helpers

    private static RabbitMqSubscriberRole RoleOf(bool response) => response ? RabbitMqSubscriberRole.ResponseIngress : RabbitMqSubscriberRole.Worker;

    private static bool IsLoss((LogLevel Level, string Message, Exception? Exception) entry)
        => entry.Level == LogLevel.Error && entry.Message.Contains("is lost", StringComparison.Ordinal);

    internal static WorkerJobEnvelope Envelope(string correlationId) => new()
    {
        CorrelationId = correlationId,
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Svc", MethodName = "Run", Params = [] }
    };

    internal static RabbitMqAsyncResponseOptions NewOptions()
    {
        var options = new RabbitMqAsyncResponseOptions();
        UseNames(options);
        return options;
    }

    private static void UseNames(RabbitMqAsyncResponseOptions options)
    {
        options.WorkerExchange = "worker.ex";
        options.WorkerQueue = "worker.q";
        options.WorkerRoutingKey = "worker.rk";
        options.ResponseExchange = "response.ex";
        options.ResponseQueue = "response.q";
        options.ResponseRoutingKey = "response.rk";
        options.DeclareTopology = false;
        options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1);
        options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5);
    }

    /// <summary>What the flow engine does with its place while a run waits that it executes.</summary>
    private static async Task WaitLikeAFlowAsync(Task until)
    {
        var slot = DeliverySlot.Current!;
        slot.ExecutesRun = true;
        slot.Leave();
        await until;
        await slot.ReturnAsync(CancellationToken.None);
    }

    /// <summary>Only a delivery that is held when a copy is sent counts as old, not that copy.</summary>
    private static void ReplacedOnceARun(WorkQueueBroker broker, RabbitMqAsyncResponseOptions options)
        => broker.OnPublish = _ =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30);
            return Task.CompletedTask;
        };

    /// <summary>
    /// Completes when <paramref name="isReplaced"/> holds, if a copy is due at all, and that copy waits for the run in this
    /// process: with one place the next job runs only when the copy in front of it has given that away.
    /// </summary>
    private static async Task WaitForItsCopyAsync(WorkQueueBroker broker, string next, Func<bool> isReplaced)
    {
        await KafkaTestData.WaitUntilAsync(isReplaced, HangGuard);
        broker.Send(next);
        await broker.WaitForAsync($"ack:{next}");
    }

    private static int Count(WorkQueueBroker broker, string verb) => broker.Events.Count(entry => entry.StartsWith(verb + ":", StringComparison.Ordinal));

    /// <summary>The connections of one process. When it dies the broker sees them close, and nothing that it still does arrives anywhere.</summary>
    private sealed class ProcessConnections(WorkQueueBroker broker) : IRabbitMqConnectionFactory
    {
        private readonly ConcurrentQueue<IRabbitMqConnection> _connections = new();
        private volatile bool _dead;

        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            if (_dead)
                await Task.Delay(Timeout.Infinite, cancellationToken);
            var connection = await broker.CreateConnectionAsync(cancellationToken);
            _connections.Enqueue(connection);
            return connection;
        }

        public async Task DieAsync()
        {
            _dead = true;
            foreach (var connection in _connections)
                await connection.CloseAsync(TimeSpan.Zero);
        }
    }

    /// <summary>The flow store as one process sees it: once that has died, none of its calls arrives any more.</summary>
    private sealed class ProcessStore(IFlowStateStore inner) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public volatile bool IsDead;

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => IsDead ? Never<FlowState?>() : base.LoadAsync(flowId, cancellationToken);

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
            => IsDead ? Never<FlowState?>() : base.LoadCurrentAsync(flowId, cancellationToken);

        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => IsDead ? Never<bool>() : base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => IsDead ? Never<bool>() : base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => IsDead ? Never<bool>() : base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => IsDead ? Never<bool>() : base.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

        private static Task<T> Never<T>() => new TaskCompletionSource<T>().Task;
    }

    /// <summary>A <c>consumer_timeout</c> that every delivery has already outlived: only the subscriber's own clock decides when it looks.</summary>
    private static void WithConsumerTimeoutPassed(RabbitMqAsyncResponseOptions options)
    {
        options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
    }

    /// <summary>Lets the clock run in small steps (a second), with time for what each of them sets off, until <paramref name="condition"/> holds.</summary>
    private static async Task AdvanceUntilAsync(VirtualTimeProvider clock, Func<bool> condition, TimeSpan? step = null)
    {
        using var guard = new CancellationTokenSource(4 * HangGuard); // hundreds of steps, on a slow machine as well
        while (!condition())
        {
            clock.Advance(step ?? TimeSpan.FromSeconds(1));
            await Task.Delay(5, guard.Token);
        }
    }

    private sealed class StoppingLifetime : IHostApplicationLifetime
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
    }

    /// <summary>One subscriber on <see cref="WorkQueueBroker"/>, with a function in place of the application.</summary>
    internal sealed class SubscriberHost(IHostedService subscriber) : IAsyncDisposable
    {
        private Task? _stopping;

        public static async Task<SubscriberHost> StartAsync(
            IRabbitMqConnectionFactory broker,
            RabbitMqSubscriberRole role,
            RabbitMqAsyncResponseOptions options,
            Func<string, Task> handle,
            LevelLogger? logger = null,
            TimeProvider? clock = null,
            IHostApplicationLifetime? lifetime = null)
        {
            var ingress = new Mock<IAsyncResponseIngress>();
            ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns<string>(async job => await handle(job));
            ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns<string, string?>(async (response, _) => await handle(response));
            logger ??= new LevelLogger();
            IHostedService subscriber = role is RabbitMqSubscriberRole.Worker
                ? new RabbitMqWorkerSubscriber(Options.Create(options), ingress.Object, logger.For<RabbitMqWorkerSubscriber>(), broker, lifetime) { Clock = clock ?? TimeProvider.System }
                : new RabbitMqResponseIngressSubscriber(Options.Create(options), ingress.Object, logger.For<RabbitMqResponseIngressSubscriber>(), broker) { Clock = clock ?? TimeProvider.System };
            await subscriber.StartAsync(CancellationToken.None);
            return new SubscriberHost(subscriber);
        }

        public Task StopAsync() => _stopping ??= subscriber.StopAsync(CancellationToken.None);

        public async ValueTask DisposeAsync() => await StopAsync().WaitAsync(HangGuard);
    }

    public sealed class Approval : IAsyncResponsePayload
    {
        public bool Granted { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public interface IPing
    {
        Task PingAsync(string name);
    }

    /// <summary>What the flows and jobs of one <see cref="FlowHost"/> have done.</summary>
    public sealed class Board : IPing
    {
        public ConcurrentQueue<(string Flow, string CorrelationId)> Requests { get; } = new();
        public ConcurrentQueue<string> Pings { get; } = new();

        public Task PingAsync(string name)
        {
            Pings.Enqueue(name);
            return Task.CompletedTask;
        }
    }

    public sealed class WaitingFlow(Board board) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            if (input == "nap")
            {
                await flow.DelayAsync("nap", TimeSpan.FromSeconds(1));
                return;
            }

            await flow.AwaitStepAsync<Approval>("approval", id =>
            {
                board.Requests.Enqueue((flow.FlowId, id));
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>One process with durable flows whose worker jobs go through <see cref="WorkQueueBroker"/>.</summary>
    private sealed class FlowHost(ServiceProvider services, RabbitMqWorkerSubscriber subscriber) : IAsyncDisposable
    {
        private readonly Board _board = services.GetRequiredService<Board>();

        public string[] Pings => [.. _board.Pings];
        public int Requests => _board.Requests.Count;

        /// <param name="broker">Where its connections lead.</param>
        /// <param name="configure">Changes the transport's options.</param>
        /// <param name="logger">Gets the lines of the subscriber.</param>
        /// <param name="clock">Runs the subscriber's rounds and pauses.</param>
        /// <param name="flowOptions">Changes the options of the flows.</param>
        /// <param name="store">A flow store shared with other hosts.</param>
        /// <param name="lifetime">The host's lifetime: stopping it hands the flows back.</param>
        /// <param name="engineClock">Runs the flow engine, its leases included.</param>
        public static async Task<FlowHost> StartAsync(
            IRabbitMqConnectionFactory broker,
            Action<RabbitMqAsyncResponseOptions>? configure = null,
            LevelLogger? logger = null,
            TimeProvider? clock = null,
            Action<DurableFlowOptions>? flowOptions = null,
            IFlowStateStore? store = null,
            IHostApplicationLifetime? lifetime = null,
            TimeProvider? engineClock = null)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            if (engineClock is not null)
                services.AddSingleton(engineClock);
            if (lifetime is not null)
                services.AddSingleton(lifetime);
            services.AddSingleton<Board>();
            services.AddSingleton<IPing>(provider => provider.GetRequiredService<Board>());
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithRabbitMqTransport(options =>
                {
                    UseNames(options);
                    configure?.Invoke(options);
                })
                .WithInMemoryDurableFlows(options => flowOptions?.Invoke(options))
                .WithDurableFlow<WaitingFlow, string>();
            services.Replace(ServiceDescriptor.Singleton<IWorkerTransport>(provider
                => new RabbitMqWorkerTransport(provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(), broker)));
            if (store is not null)
                services.Replace(ServiceDescriptor.Singleton(store));
            var provider = services.BuildServiceProvider();
            var subscriber = new RabbitMqWorkerSubscriber(
                provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(),
                provider.GetRequiredService<IAsyncResponseIngress>(),
                (logger ?? new LevelLogger()).For<RabbitMqWorkerSubscriber>(),
                broker,
                lifetime)
            {
                Clock = clock ?? TimeProvider.System
            };
            await subscriber.StartAsync(CancellationToken.None);
            return new FlowHost(provider, subscriber);
        }

        public Task<string> StartFlowAsync(string input) => services.GetRequiredService<IDurableFlows>().StartAsync<WaitingFlow, string>(input);

        public Task EnqueuePingAsync(string name)
            => services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IPing>(target => target.PingAsync(name));

        public async Task<string> WaitForRequestAsync(string flow)
        {
            await KafkaTestData.WaitUntilAsync(() => _board.Requests.Any(request => request.Flow == flow), HangGuard);
            return _board.Requests.First(request => request.Flow == flow).CorrelationId;
        }

        public Task AnswerAsync(string correlationId)
            => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Approval { Granted = true }, correlationId);

        public Task<FlowState?> StateAsync(string flow) => services.GetRequiredService<IFlowStateStore>().LoadAsync(flow);

        /// <summary>Answers until somebody is there to take it: in a new process the wait begins once the wake-up has arrived.</summary>
        public async Task AnswerUntilSuccessAsync(string flow, string correlationId, Action? meanwhile = null)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while ((await StateAsync(flow))?.Status is not FlowRunStatus.Succeeded)
            {
                await AnswerAsync(correlationId);
                meanwhile?.Invoke();
                await Task.Delay(10, guard.Token);
            }
        }

        public async Task WaitForSuccessAsync(string flow)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while ((await StateAsync(flow))?.Status is not FlowRunStatus.Succeeded)
                await Task.Delay(10, guard.Token);
        }

        public async ValueTask DisposeAsync()
        {
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromMinutes(1));
            await services.DisposeAsync();
        }
    }

    /// <summary>
    /// One work queue at the package's client seam, kept as RabbitMQ keeps it: no consumer holds more than its prefetch count,
    /// returned messages are handed out again first and in their order, a quorum queue counts returns and drops a message past
    /// its delivery limit without a word, and a channel that closes gives back everything unsettled. A delivery settled twice
    /// closes its channel, as it does on the real broker, and is noted in <see cref="Errors"/>.
    /// </summary>
    internal sealed class WorkQueueBroker : IRabbitMqConnectionFactory
    {
        private readonly object _gate = new();
        private readonly List<Message> _ready = [];
        private readonly List<Channel> _channels = [];
        private readonly ConcurrentDictionary<string, bool> _read = new(StringComparer.Ordinal);
        private bool _queueExists = true;
        private long _numbers;
        private int _consumers;
        private int _windows;
        private int _declares;

        /// <summary>A quorum queue; a classic one only marks a message it has handed out before.</summary>
        public bool CountsReturns { get; init; } = true;

        /// <summary>After how many returns the broker drops a message.</summary>
        public int? DeliveryLimit { get; init; }

        /// <summary>
        /// Whether a message that is rejected comes back, as through a dead-letter exchange and a queue with a TTL, and says in
        /// <c>x-death</c> how often that has happened.
        /// </summary>
        public bool BringsBackWhatIsRejected { get; init; }

        /// <summary>
        /// Whether the broker goes on counting from an <c>x-death</c> that a publisher has sent. RabbitMQ 3.13 does so; 4.0 and later
        /// begin a new list.
        /// </summary>
        public bool ReadsDeathsOfPublishers { get; init; }

        /// <summary>Another queue bound to the same exchange with the same key: it gets a copy of every publish.</summary>
        public string? SecondQueue { get; init; }

        /// <summary>What happens to a publish on its way to the broker; what it throws is what the publish fails with.</summary>
        public Func<IRabbitMqChannel, Task>? OnPublish { get; set; }

        /// <summary>What happens to its confirmation, when the message is in the queue already; what it throws is what the publish fails with.</summary>
        public Func<Task>? OnConfirm { get; set; }

        /// <summary>Whether an acknowledgement gets lost on its way to the broker.</summary>
        public Func<string, bool>? LosesAck { get; set; }

        /// <summary>What the subscribers, or the broker by itself, have done with each message, in order.</summary>
        public ConcurrentQueue<string> Events { get; } = new();

        /// <summary>Violations of the protocol.</summary>
        public ConcurrentQueue<string> Errors { get; } = new();

        /// <summary>What was published through a channel and accepted.</summary>
        public ConcurrentQueue<(string Exchange, string RoutingKey, BasicProperties Properties, string Body)> Published { get; } = new();

        /// <summary>How many consumers there have been.</summary>
        public int Consumers => Volatile.Read(ref _consumers);

        /// <summary>How often a consumer has begun a new prefetch window beside the deliveries it holds.</summary>
        public int Windows => Volatile.Read(ref _windows);

        /// <summary>How often the work queue has been declared.</summary>
        public int Declares => Volatile.Read(ref _declares);

        /// <summary>Messages handed out and not settled.</summary>
        public int Unsettled
        {
            get
            {
                lock (_gate)
                    return _channels.Sum(channel => channel.Unsettled.Count);
            }
        }

        /// <summary>Messages the broker still has, handed out or not.</summary>
        public int Left
        {
            get
            {
                lock (_gate)
                    return _ready.Count + _channels.Sum(channel => channel.Unsettled.Count);
            }
        }

        public Task WaitForAsync(string entry) => KafkaTestData.WaitUntilAsync(() => Events.Contains(entry), HangGuard);

        public void Send(string name, string? correlationId = null, int returns = 0, Dictionary<string, object?>? headers = null)
            => Add(name, new BasicProperties { MessageId = name, CorrelationId = correlationId, Headers = headers }, Encoding.UTF8.GetBytes(name), returns);

        /// <summary>What the messages are called that are left.</summary>
        public string[] NamesLeft
        {
            get
            {
                lock (_gate)
                    return [.. _ready.Concat(_channels.SelectMany(channel => channel.Unsettled.Values)).Select(message => message.Name)];
            }
        }

        /// <summary>Messages in one of two queues, handed out or not.</summary>
        public int LeftIn(string queue)
        {
            lock (_gate)
                return _ready.Count(message => message.Queue == queue) + _channels.Sum(channel => channel.Unsettled.Values.Count(message => message.Queue == queue));
        }

        private void Add(string name, BasicProperties properties, byte[] body, int returns = 0, string? queue = null)
        {
            lock (_gate)
            {
                _ready.Add(new Message(queue, ++_numbers, name, properties, body) { Returns = returns });
                HandOut();
            }
        }

        /// <summary>The network drops every connection.</summary>
        public void DropConnections()
        {
            Channel[] channels;
            lock (_gate)
                channels = [.. _channels];
            foreach (var channel in channels)
                channel.Connection.Drop();
        }

        /// <summary>The queue goes, and its messages with it. Consumers are told and keep what they have.</summary>
        public void DeleteQueue()
        {
            Channel[] channels;
            lock (_gate)
            {
                _queueExists = false;
                _ready.Clear();
                channels = [.. _channels];
                foreach (var channel in channels)
                {
                    foreach (var message in channel.Unsettled.Values)
                        message.Queueless = true;
                }
            }

            foreach (var channel in channels)
                channel.CancelByBroker();
        }

        public Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
            => Task.FromResult<IRabbitMqConnection>(new Connection(this));

        /// <summary>In turn to every consumer that has room. Under the lock.</summary>
        private void HandOut()
        {
            for (var given = true; given;)
            {
                given = false;
                foreach (var channel in _channels)
                {
                    var next = channel.HasRoom ? _ready.FindIndex(message => message.Queue is null || message.Queue == channel.Queue) : -1;
                    if (next < 0)
                        continue;

                    var message = _ready[next];
                    _ready.RemoveAt(next);
                    channel.Take(message);
                    given = true;
                }
            }
        }

        /// <summary>Under the lock.</summary>
        private void Return(Message message)
        {
            if (message.Queueless)
                return;

            message.Returns++;
            if (CountsReturns && message.Returns > DeliveryLimit)
            {
                Events.Enqueue($"drop:{message.Name}");
                return;
            }

            var place = _ready.FindIndex(other => other.Number > message.Number);
            _ready.Insert(place < 0 ? _ready.Count : place, message);
        }

        /// <summary>Under the lock.</summary>
        private void BringBack(Message message, string queue)
        {
            var headers = new Dictionary<string, object?>(message.Properties.Headers ?? new Dictionary<string, object?>());
            var sent = ReadsDeathsOfPublishers && headers.TryGetValue("x-death", out var list) ? ((List<object?>)list!).Cast<Dictionary<string, object?>>().Sum(entry => (long)entry["count"]!) : 0;
            var deaths = (message.Deaths ?? sent) + 1;
            headers["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = Encoding.UTF8.GetBytes(queue), ["reason"] = "rejected"u8.ToArray(), ["count"] = deaths } };
            _ready.Add(new Message(message.Queue, ++_numbers, message.Name, new BasicProperties(message.Properties) { Headers = headers }, message.Body) { Deaths = deaths });
        }

        private sealed record Message(string? Queue, long Number, string Name, BasicProperties Properties, byte[] Body)
        {
            public int Returns { get; set; }

            /// <summary>How often the broker has brought it back by itself.</summary>
            public long? Deaths { get; init; }
            public bool Queueless { get; set; }
        }

        private sealed class Connection(WorkQueueBroker broker) : IRabbitMqConnection
        {
            private readonly ConcurrentQueue<Channel> _own = new();
            private volatile bool _open = true;

            public bool IsOpen => _open;

            public Task<IRabbitMqChannel> CreateChannelAsync(bool publisherConfirmations = false, CancellationToken cancellationToken = default)
            {
                var channel = new Channel(broker, this);
                _own.Enqueue(channel);
                return Task.FromResult<IRabbitMqChannel>(channel);
            }

            public void Drop()
            {
                _open = false;
                foreach (var channel in _own)
                    channel.Close(320, "CONNECTION_FORCED");
            }

            public Task CloseAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
            {
                Drop();
                return Task.CompletedTask;
            }

            public Task AbortAsync() => CloseAsync(TimeSpan.Zero);

            public ValueTask DisposeAsync() => new(CloseAsync(TimeSpan.Zero));
        }

        private sealed class Channel(WorkQueueBroker broker, Connection connection) : IRabbitMqChannel
        {
            private readonly TaskCompletionSource<string> _terminated = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly HashSet<ulong> _window = []; // the unsettled deliveries that count against the prefetch count
            private RabbitMqDeliveryPump? _pump;
            private string _consumerTag = "tag";
            private ulong _tags;
            private int _prefetchCount;
            private bool _canceled;
            private volatile bool _open = true;

            public Connection Connection => connection;
            public Dictionary<ulong, Message> Unsettled { get; } = [];
            public bool IsOpen => _open;
            public bool HasRoom => _open && !_canceled && _window.Count < _prefetchCount;
            public string? Queue { get; private set; }

            /// <summary>Under the broker's lock.</summary>
            public void Take(Message message)
            {
                Unsettled[++_tags] = message;
                _window.Add(_tags);
                var properties = new BasicProperties(message.Properties);
                if (broker.CountsReturns && message.Returns > 0)
                    properties.Headers = new Dictionary<string, object?>(message.Properties.Headers ?? new Dictionary<string, object?>()) { ["x-delivery-count"] = (long)message.Returns };
                _pump!.Enqueue(new RabbitMqDelivery(_consumerTag, _tags, message.Returns > 0, "worker.ex", "worker.rk", properties, message.Body, _pump.Revoked)
                {
                    Source = _pump
                });
            }

            public Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default)
            {
                _prefetchCount = prefetchCount;
                return Task.CompletedTask;
            }

            public Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default)
            {
                _pump = new RabbitMqDeliveryPump(handler);
                Queue = queue;
                broker._read[queue] = true;
                lock (broker._gate)
                {
                    Interlocked.Increment(ref broker._consumers);
                    broker._channels.Add(this);
                    broker.HandOut();
                }

                return Task.FromResult(new RabbitMqConsumer("tag", _terminated.Task) { HandlersDone = _pump.Completion });
            }

            /// <summary>As the real adapter does it: the consumer is registered once more, and what it holds counts no longer.</summary>
            public Task<bool> RenewWindowAsync(ushort prefetchCount, CancellationToken cancellationToken = default)
            {
                lock (broker._gate)
                {
                    if (!_open || _canceled)
                        return Task.FromResult(false);

                    _consumerTag = $"tag-{Interlocked.Increment(ref broker._windows)}";
                    _pump!.Window = new RabbitMqWindow(_consumerTag, _prefetchCount = prefetchCount);
                    _window.Clear();
                    broker.HandOut();
                }

                return Task.FromResult(true);
            }

            public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
            {
                lock (broker._gate)
                    _canceled = true;
                _pump?.Complete();
                _terminated.TrySetResult("this process canceled the consumer");
                return Task.CompletedTask;
            }

            /// <summary>As the real adapter does when the broker cancels the consumer because its queue is gone.</summary>
            public void CancelByBroker()
            {
                lock (broker._gate)
                    _canceled = true;
                _pump!.CompleteWithOnlyCopies();
                _ = _pump.Completion.ContinueWith(_ => _terminated.TrySetResult("its queue was deleted"), TaskScheduler.Default);
            }

            public ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default) => Settle("ack", deliveryTag);

            public ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
                => Settle(requeue ? "requeue" : "reject", deliveryTag);

            private ValueTask Settle(string verb, ulong deliveryTag)
            {
                lock (broker._gate)
                {
                    if (!_open)
                        throw new InvalidOperationException("Already closed");
                    if (verb == "ack" && Unsettled.TryGetValue(deliveryTag, out var acknowledged) && broker.LosesAck?.Invoke(acknowledged.Name) == true)
                        return ValueTask.CompletedTask;
                    if (Unsettled.Remove(deliveryTag, out var message))
                    {
                        _window.Remove(deliveryTag);
                        broker.Events.Enqueue($"{verb}:{message.Name}");
                        if (verb == "requeue")
                            broker.Return(message);
                        else if (verb == "reject" && broker.BringsBackWhatIsRejected)
                            broker.BringBack(message, Queue!);
                        broker.HandOut();
                        return ValueTask.CompletedTask;
                    }
                }

                broker.Errors.Enqueue($"{verb} of unknown delivery tag {deliveryTag}");
                Close(406, "PRECONDITION_FAILED - unknown delivery tag");
                return ValueTask.CompletedTask;
            }

            public void Close(ushort replyCode, string replyText)
            {
                lock (broker._gate)
                {
                    if (!_open)
                        return;

                    _open = false;
                    broker._channels.Remove(this);
                    foreach (var message in Unsettled.Values)
                        broker.Return(message);
                    Unsettled.Clear();
                }

                _pump?.Revoke();
                _terminated.TrySetResult($"the channel shut down ({replyCode} {replyText})");
                lock (broker._gate)
                    broker.HandOut();
            }

            public async ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
            {
                if (!_open)
                    throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED"));
                if (broker.OnPublish is { } onPublish)
                {
                    await onPublish(this);
                    if (!_open)
                        throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED"));
                }

                if (exchange == "worker.ex")
                {
                    lock (broker._gate)
                    {
                        if (!broker._queueExists)
                            throw new PublishReturnException(1, $"312 NO_ROUTE Exchange: {exchange} Routing Key: {routingKey}", exchange, routingKey, 312, "NO_ROUTE");
                    }
                }

                broker.Published.Enqueue((exchange, routingKey, properties, Encoding.UTF8.GetString(body.Span)));

                // The default exchange leads to the queue with that name: here the one that is read, or one for dead messages.
                if (exchange.Length == 0 && broker._read.ContainsKey(routingKey))
                    broker.Add(properties.MessageId!, properties, body.ToArray(), queue: broker.SecondQueue is null ? null : routingKey);
                if (exchange == "worker.ex")
                {
                    broker.Add(properties.MessageId!, properties, body.ToArray(), queue: broker.SecondQueue is null ? null : "worker.q");
                    if (broker.SecondQueue is { } second)
                        broker.Add(properties.MessageId!, properties, body.ToArray(), queue: second);
                }

                if (broker.OnConfirm is { } onConfirm)
                    await onConfirm();
            }

            public Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default)
            {
                if (queue == "worker.q")
                {
                    lock (broker._gate)
                        broker._queueExists = true;
                    Interlocked.Increment(ref broker._declares);
                }

                return Task.CompletedTask;
            }

            public Task CloseAsync(CancellationToken cancellationToken = default)
            {
                Close(200, "closed by this side");
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => new(CloseAsync());

            public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }
}
