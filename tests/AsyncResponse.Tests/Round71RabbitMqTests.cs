using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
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
using Xunit;
using static AsyncResponse.Tests.Round69RabbitMqTests;
using static AsyncResponse.Tests.Round70RabbitMqTests;

namespace AsyncResponse.Tests;

/// <summary>
/// What a durable flow that waits costs on RabbitMQ: the jobs behind it nothing, and itself no delivery attempt, whatever ends its
/// process or its connection. And what a subscriber says: where a dead letter goes, whether it receives, and when it takes its first job.
/// </summary>
public sealed class Round71RabbitMqTests
{
    // ---------------------------------------------------------------- waits that hold the whole prefetch window

    [Theory]
    [InlineData(4, 256, 1, 14)]
    [InlineData(1, 256, 1, 5)]
    [InlineData(4, 2, 1, 14)] // more than are meant to wait
    [InlineData(4, 256, 3, 14)]
    public async Task FlowsThatWaitForJobsBehindThem_AllEnd_HoweverManyMoreThanThePrefetchCount(ushort prefetchCount, int maxWaitingJobs, int maxConcurrency, int flows)
    {
        // A nightly batch: all starts are in the queue before the first job that answers one of them.
        var world = new World();
        var unrelated = NewSignal();
        Process process = null!;
        await using var only = process = new Process(
            world,
            async (flow, _) => await flow.AwaitStepAsync<Approval>("ask", process.EnqueueAsync),
            async job =>
            {
                if (job == "unrelated")
                    unrelated.TrySetResult();
                else
                    await process.AnswerAsync(job);
            },
            options =>
            {
                options.WorkerSubscriber.PrefetchCount = prefetchCount;
                options.WorkerSubscriber.MaxWaitingJobs = maxWaitingJobs;
                options.WorkerSubscriber.MaxConcurrency = maxConcurrency;
            });
        for (var number = 0; number < flows; number++)
            await process.StartFlowAsync();
        await process.EnqueueAsync("unrelated");

        await process.ConsumeAsync();
        await world.RunAsync(() => process.Ended == flows && unrelated.Task.IsCompleted, () => $"{process.Ended} of {flows} flows have ended");

        await KafkaTestData.WaitUntilAsync(() => world.Broker.Left == 0, HangGuard);
        Assert.Empty(world.Broker.Errors);
        Assert.Equal(1, world.Broker.Consumers);
        Assert.DoesNotContain(world.Broker.Published, IsCopy); // nothing was sent round for that
    }

    [Theory]
    [InlineData(1, 0)] // the clock stands still
    [InlineData(4, 11)] // the last ones begin to wait when nothing comes in any more: that is seen a tenth of a second later
    public async Task BelowTheLimit_WaitsThatFillTheWindow_DoNotHoldUpTheJobsBehindThem(int maxConcurrency, int tenthsOfASecond)
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        (options.WorkerSubscriber.PrefetchCount, options.WorkerSubscriber.MaxConcurrency) = (4, maxConcurrency);
        var answered = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job == "the answer")
                    answered.TrySetResult();
                else
                    await WaitForAsync(answered.Task);
            },
            clock: clock);
        for (var number = 0; number < 41; number++)
            broker.Send($"flow-{number}");
        broker.Send("the answer");

        // On a busy machine a tenth can pass before the delivery that it is for has come, so there may be some more. A place that opens
        // once a second would take ten times as long.
        for (var tenth = 0; tenth < 3 * tenthsOfASecond && broker.Left > 0; tenth++)
        {
            await KafkaTestData.WaitUntilAsync(() => broker.Left == 0 || clock.NextTimerDueAt <= clock.GetUtcNow() + TimeSpan.FromMilliseconds(100), HangGuard);
            clock.Advance(TimeSpan.FromMilliseconds(100));
        }

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(10, broker.Windows); // each of the first ten has been full
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task PastTheLimit_AReplicaTakesInOneMoreASecond_AndSaysSo()
    {
        // The flow store is away, and each wake-up waits for it; or all flows wait for an approval. One replica is not to take in the whole queue.
        var world = new World();
        var logger = new LevelLogger();
        var states = new SubscriberStates(timeProvider: world.Clock);
        var (storeIsBack, goOn) = (NewSignal(), NewSignal());
        await using var process = new Process(
            world,
            WaitForApproval(world),
            job => job == "waits" ? WaitForAsync(storeIsBack.Task) : goOn.Task,
            options =>
            {
                options.WorkerSubscriber.PrefetchCount = 4;
                options.WorkerSubscriber.MaxWaitingJobs = 4;
                options.BrokerConsumerTimeout = null;
            },
            logger,
            states);
        for (var number = 0; number < 40; number++)
            await process.EnqueueAsync("waits");
        await process.ConsumeAsync();
        var began = world.Clock.GetUtcNow();

        await world.RunAsync(
            () =>
            {
                var seconds = (world.Clock.GetUtcNow() - began).TotalSeconds;
                Assert.True(world.Broker.Unsettled <= 5 + seconds, $"{world.Broker.Unsettled} wait after {seconds} s");
                return world.Broker.Unsettled == 14;
            },
            () => $"{world.Broker.Unsettled} wait, and no more are taken in"); // the queue goes on all the same

        var state = Assert.Single(states.All);
        await KafkaTestData.WaitUntilAsync(() => state.CountWaitingFlows!() == 14, HangGuard); // the last one has yet to begin
        Assert.Equal(4, state.WaitingLimit); // what the health check compares
        Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Warning && entry.Message.Contains("WorkerSubscriber.MaxWaitingJobs", StringComparison.Ordinal));

        // Once fewer wait again it prefetches as before.
        storeIsBack.TrySetResult();
        await world.RunAsync(() => world.Broker.Left == 0, () => $"{world.Broker.Left} are left");
        for (var number = 0; number < 6; number++)
            await process.EnqueueAsync("runs");
        await world.RunAsync(() => world.Broker.Unsettled >= 4, () => $"only {world.Broker.Unsettled} are prefetched");
        goOn.TrySetResult();
        await world.RunAsync(() => world.Broker.Left == 0, () => $"{world.Broker.Left} are left");
        Assert.Empty(world.Broker.Errors);
    }

    [Fact]
    public async Task PastTheLimit_TheSecondDeliveriesOfFlowsThatWaitHere_HoldUpNobody()
    {
        // After a lost connection all of them come once more, in front of everything else, and nothing more waits here by that.
        var world = new World();
        var jobs = new ConcurrentQueue<string>();
        await using var process = new Process(
            world,
            WaitForApproval(world),
            job =>
            {
                jobs.Enqueue(job);
                return Task.CompletedTask;
            },
            options =>
            {
                options.WorkerSubscriber.PrefetchCount = 2;
                options.WorkerSubscriber.MaxWaitingJobs = 4;
                options.BrokerConsumerTimeout = null;
            });
        await process.ConsumeAsync();
        for (var number = 0; number < 12; number++)
            await process.StartFlowAsync();
        await process.EnqueueAsync("behind them");
        await world.RunAsync(() => jobs.Contains("behind them"), () => $"{process.Waits} of 12 flows wait, and the job behind them was not received");

        // From here on the clock stands still.
        await process.LoseConnectionsAsync();
        await process.EnqueueAsync("behind them once more");
        await KafkaTestData.WaitUntilAsync(() => jobs.Contains("behind them once more"), HangGuard);
        Assert.Equal(12, process.Waits);
        Assert.Empty(world.Broker.Errors);
    }

    [Fact]
    public async Task AFlowThatWaits_CountsWhereItRuns_AndNotWhereItsWakeUpIsHeld()
    {
        // The broker has taken the wake-ups back with a connection, or copies have replaced them. Another replica keeps them for as long as
        // the runs are alive.
        var world = new World();
        var (statesOfTheFirst, statesOfTheSecond) = (new SubscriberStates(timeProvider: world.Clock), new SubscriberStates(timeProvider: world.Clock));
        var first = new Process(world, WaitForApproval(world), states: statesOfTheFirst);
        await first.ConsumeAsync();
        for (var number = 0; number < 3; number++)
            await first.StartFlowAsync();
        await world.RunAsync(() => first.Waits == 3, () => $"{first.Waits} of 3 flows wait");

        var logger = new LevelLogger();
        var (running, goOn) = (0, NewSignal());
        await using var second = new Process(
            world,
            WaitForApproval(world),
            _ =>
            {
                Interlocked.Increment(ref running);
                return goOn.Task;
            },
            options => (options.WorkerSubscriber.PrefetchCount, options.WorkerSubscriber.MaxWaitingJobs, options.WorkerSubscriber.MaxConcurrency) = (3, 1, 2),
            logger,
            statesOfTheSecond);
        await second.ConsumeAsync();
        await first.LoseConnectionsAsync();
        await world.RunAsync(
            () => logger.Entries.Count(entry => entry.Message.Contains("is still running, on this same job", StringComparison.Ordinal)) == 3,
            () => "the other replica does not hold the wake-ups");

        var (runHere, heldHere) = (Assert.Single(statesOfTheFirst.All).CountWaitingFlows!, Assert.Single(statesOfTheSecond.All).CountWaitingFlows!);
        Assert.Equal((3, 0), (runHere(), heldHere()));
        await world.RunAsync(() => Volatile.Read(ref running) == 2, () => $"{running} jobs run beside each other", meanwhile: () => second.EnqueueAsync("job"));
        goOn.TrySetResult();

        // Their process dies. Then the flows go on where the wake-ups are, and count there.
        await first.DieAsync();
        await world.RunAsync(() => second.Waits == 3, () => $"{second.Waits} of 3 flows have been taken up");
        await KafkaTestData.WaitUntilAsync(() => heldHere() == 3, HangGuard);
    }

    [Fact]
    public async Task WhileManyFlowsWait_NothingGoesToAndFro()
    {
        var world = new World();
        await using var process = new Process(world, WaitForApproval(world), configure: options =>
        {
            options.WorkerSubscriber.PrefetchCount = 4;
            options.BrokerConsumerTimeout = null;
        });
        await process.ConsumeAsync();
        for (var number = 0; number < 14; number++)
            await process.StartFlowAsync();
        await world.RunAsync(() => process.Waits == 14, () => $"{process.Waits} of 14 flows wait");
        var (published, windows) = (world.Broker.Published.Count, world.Broker.Windows);

        for (var step = 0; step < 120; step++)
            await world.PassAsync(TimeSpan.FromSeconds(10));

        Assert.Equal((published, windows), (world.Broker.Published.Count, world.Broker.Windows));
        Assert.Equal((14, 1), (world.Broker.Unsettled, world.Broker.Consumers));
    }

    [Fact]
    public async Task WhenTheQueueIsDeleted_TheWakeUpsOfEveryWindow_HaveACopyInTheNewOne()
    {
        // The broker tells only the registration that is there of it. What the consumer holds from before exists nowhere else either.
        var world = new World();
        await using var process = new Process(world, WaitForApproval(world), configure: options =>
        {
            options.WorkerSubscriber.PrefetchCount = 2;
            options.DeclareTopology = true;
        });
        await process.ConsumeAsync();
        for (var number = 0; number < 5; number++)
            await process.StartFlowAsync();
        await world.RunAsync(() => process.Waits == 5, () => $"{process.Waits} of 5 flows wait");

        world.Broker.DeleteQueue();
        await world.RunAsync(() => world.Broker.Consumers == 2 && world.Broker.Left == 5, () => $"{world.Broker.Left} of 5 wake-ups are left");
        foreach (var id in world.Requests)
            await process.AnswerAsync(id);

        await world.RunAsync(() => process.Ended == 5 && world.Broker.Left == 0, () => $"{process.Ended} of 5 flows have ended, {world.Broker.Left} messages are left");
        Assert.Empty(world.Broker.Errors);
    }

    [Theory]
    [InlineData(16, false)] // as many as there are places
    [InlineData(70, false)] // more than are prefetched
    [InlineData(70, true)] // the channel was away and has refused each of them once
    public async Task AResponse_StillGetsThrough_WhileManyCallbacksWait(int callbacks, bool afterAnOutage)
    {
        // A recovery callback may wait for the answer to the next request, which is behind it in this queue.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ResponseSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(20);
        var refused = new ConcurrentDictionary<string, bool>();
        var answered = NewSignal();
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.ResponseIngress, options, async response =>
        {
            if (response == "the answer")
            {
                answered.TrySetResult();
                return;
            }

            if (afterAnOutage && refused.TryAdd(response, true))
                throw new RecoveryStateUnconfirmedException(response, new IOException("the channel is away"));

            await WaitInACallbackAsync(response, answered.Task);
        });
        for (var number = 0; number < callbacks; number++)
            broker.Send($"callback-{number}", correlationId: $"c-{number}");
        broker.Send("the answer", correlationId: "another");

        await Task.WhenAny(answered.Task, Task.Delay(HangGuard));
        Assert.True(answered.Task.IsCompleted, $"{broker.Unsettled} callbacks wait, and what they wait for is not received");
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
        Assert.Equal((16, 64), (options.ResponseSubscriber.MaxConcurrency, options.ResponseSubscriber.PrefetchCount));
        Assert.Equal((1, 16), (options.WorkerSubscriber.MaxConcurrency, options.WorkerSubscriber.PrefetchCount));
    }

    [Fact]
    public async Task CallbacksPastTheLimit_StillGetTheirAnswer_AlsoWithAnotherResponseBehindOneOfThem()
    {
        // The second response to an id waits until the callback for the first has returned, and wants no place before.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        (options.ResponseSubscriber.PrefetchCount, options.ResponseSubscriber.MaxWaitingJobs) = (4, 2);
        var logger = new LevelLogger();
        var answered = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            response => response == "the answer" ? Task.Run(answered.SetResult) : WaitInACallbackAsync(response, answered.Task),
            logger,
            clock);
        broker.Send("callback-1", correlationId: "c-1");
        broker.Send("behind it", correlationId: "c-1");
        for (var number = 2; number < 6; number++)
            broker.Send($"callback-{number}", correlationId: $"c-{number}");
        broker.Send("the answer", correlationId: "another");

        await PassUntilAsync(clock, () => broker.Left == 0);
        Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Warning && entry.Message.Contains("ResponseSubscriber.MaxWaitingJobs", StringComparison.Ordinal));
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task ResponsesInDoubt_AreNeverMoreThanThePrefetchCount()
    {
        // The channel has just come back and cannot say yet whether anybody waits for them. Each asks it once a second.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        (options.ResponseSubscriber.PrefetchCount, options.ResponseSubscriber.MaxConcurrency) = (8, 4);
        var settled = NewSignal();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            async _ =>
            {
                await using var place = new PlaceDuringDoubt();
                place.GiveAway();
                await settled.Task;
            },
            clock: clock);
        for (var number = 0; number < 40; number++)
            broker.Send($"response-{number}", correlationId: $"c-{number}");

        await KafkaTestData.WaitUntilAsync(() => broker.Unsettled == 8, HangGuard);
        for (var second = 0; second < 20; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1);
        }

        Assert.Equal((8, 0), (broker.Unsettled, broker.Windows));
        settled.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
    }

    [Fact]
    public async Task JobsThatHaveFailed_KeepTheWindow_WhileTheyWaitForTheirNextAttempt()
    {
        // Something they depend on may be away: more jobs would fail as well.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.PrefetchCount = 4;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(1);
        var logger = new LevelLogger();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job => job == "healthy" ? Task.CompletedTask : throw new InvalidOperationException("the store is away"),
            logger,
            clock);
        for (var number = 0; number < 4; number++)
            broker.Send($"fails-{number}");
        broker.Send("healthy");
        for (var second = 0; second < 50; second++)
        {
            await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt <= clock.GetUtcNow() + TimeSpan.FromSeconds(1), HangGuard); // the full window is looked at
            clock.Advance(TimeSpan.FromSeconds(1));
        }

        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("receives nothing more for now", StringComparison.Ordinal)), HangGuard);
        Assert.Empty(broker.Events);
        Assert.Equal(0, broker.Windows);
    }

    [Fact]
    public async Task JobsThatFailBetweenFlowsThatWait_AreNeverManyAtOnce()
    {
        // Each new window for the flows would otherwise bring as many failing jobs again, and an outage would cost all of them their attempts.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.PrefetchCount = 4;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(1);
        options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromMilliseconds(50); // the flows still wait at the end
        var never = new TaskCompletionSource().Task;
        var failures = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job =>
            {
                if (job.StartsWith("flow", StringComparison.Ordinal))
                {
                    DeliverySlot.Current!.ExecutesRun = true;
                    DeliverySlot.Current.Leave();
                    return never;
                }

                Interlocked.Increment(ref failures);
                throw new InvalidOperationException("the store is away");
            },
            clock: clock);
        for (var number = 0; number < 12; number++)
        {
            broker.Send($"flow-{number}");
            broker.Send($"fails-{number}");
        }

        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref failures) >= 2, HangGuard); // the first window
        for (var second = 0; second < 50; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1);
        }

        Assert.InRange(failures, 2, 6); // half a window that was left, and a new one
    }

    [Theory]
    [InlineData(3, 6)]
    [InlineData(5, 7)] // the prefetch count is the smaller number, and does not keep the other one from being passed
    public async Task MoreFlowsThanAreMeantToWait_AreReported_AndCounted(int maxWaitingJobs, int flows)
    {
        var world = new World();
        var logger = new LevelLogger();
        var states = new SubscriberStates(timeProvider: world.Clock);
        await using var process = new Process(
            world,
            WaitForApproval(world),
            configure: options =>
            {
                options.WorkerSubscriber.PrefetchCount = 4;
                options.WorkerSubscriber.MaxWaitingJobs = maxWaitingJobs;
            },
            logger: logger,
            states: states);
        await process.ConsumeAsync();
        for (var number = 0; number < flows; number++)
            await process.StartFlowAsync();

        await world.RunAsync(() => process.Waits == flows && logger.Entries.Any(IsReport), () => $"{process.Waits} of {flows} flows wait");

        var report = Assert.Single(logger.Entries, IsReport);
        Assert.Equal(LogLevel.Warning, report.Level);
        Assert.Contains("still run", report.Message, StringComparison.Ordinal);
        var state = Assert.Single(states.All);
        await KafkaTestData.WaitUntilAsync(() => state.CountWaitingFlows!() == flows, HangGuard); // the last one has yet to give its place away
        Assert.Equal(maxWaitingJobs, state.WaitingLimit); // what the health check compares

        static bool IsReport((LogLevel Level, string Message, Exception? Exception) entry) => entry.Message.Contains("WorkerSubscriber.MaxWaitingJobs", StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- the attempts of a flow that waits

    [Theory]
    [InlineData("nothing", 0)]
    [InlineData("crash", 1)]
    [InlineData("crash", 2)]
    [InlineData("crash", 3)]
    [InlineData("crash before the wake-up was replaced", 2)]
    [InlineData("crash before the wake-up was replaced", 4)]
    [InlineData("lost connection", 2)]
    [InlineData("lost connection", 4)]
    [InlineData("lost connection before the wake-up was replaced", 4)]
    [InlineData("stop of the replica that holds the wake-up", 1)]
    [InlineData("stop of the replica that holds the wake-up", 2)]
    [InlineData("crash before the wake-up was replaced", 1, false, 2)] // a classic queue counts to two
    [InlineData("lost connection before the wake-up was replaced", 2, false, 2)]
    public async Task AFlowThatOnlyWaits_HasAllItsAttemptsLeft_WhateverHasHappenedMeanwhile(string what, int times, bool quorum = true, int expected = 5)
    {
        // An approval that takes days. When it is there the next step fails, each time.
        var world = new World { Broker = new WorkQueueBroker { CountsReturns = quorum } };
        var failures = 0;
        async Task Flow(IDurableFlowContext flow, string _)
        {
            await WaitForApproval(world)(flow, _);
            await flow.StepAsync("work", () =>
            {
                Interlocked.Increment(ref failures);
                return Task.FromException(new InvalidOperationException("the step fails"));
            });
        }

        var jobs = 0;
        async Task<Process> StartProcessAsync()
        {
            var started = new Process(
                world,
                Flow,
                job: _ =>
                {
                    Interlocked.Increment(ref jobs);
                    return Task.CompletedTask;
                },
                configure: WithFiveAttempts);
            await started.ConsumeAsync();
            return started;
        }

        var process = await StartProcessAsync();

        // A subscriber has one place here. So once a job behind the wake-up has run, the wake-up waits for the run of its flow.
        async Task UntilTheWakeUpWaitsAsync(string failure)
        {
            var ran = Volatile.Read(ref jobs);
            await process.EnqueueAsync("behind it");
            await world.RunAsync(() => Volatile.Read(ref jobs) > ran && world.Broker.Unsettled == 1, () => failure);
        }

        var replaced = !what.EndsWith("replaced", StringComparison.Ordinal);
        await process.StartFlowAsync();
        await world.RunAsync(() => process.Waits == 1, () => "the flow does not wait");
        if (replaced)
            await process.HaveTheWakeUpReplacedAsync();

        for (var time = 1; time <= times; time++)
        {
            switch (what.Split(' ')[0])
            {
                case "crash":
                    await process.DieAsync();
                    process = await StartProcessAsync();
                    await world.RunAsync(() => process.Waits == 1, () => $"nobody has taken the flow up after crash {time}");
                    break;
                case "lost":
                    world.Broker.DropConnections();
                    await UntilTheWakeUpWaitsAsync($"nobody holds the wake-up after lost connection {time}");
                    break;
                case "stop":
                    // The connection of the process that runs the flow is lost, so its wake-up goes to the other one.
                    await using (var holder = await StartProcessAsync())
                    {
                        await process.LoseConnectionsAsync();
                        await world.RunAsync(() => holder.HasLookedAtTheLease && world.Broker.Unsettled == 1, () => $"the other replica does not hold the wake-up at stop {time}");
                    }

                    await UntilTheWakeUpWaitsAsync($"nobody holds the wake-up after stop {time}");
                    break;
            }

            if (replaced && what[0] is not 's')
                await process.HaveTheWakeUpReplacedAsync();
        }

        var id = Assert.Single(world.Requests); // the request was sent once
        await world.RunAsync(() => Volatile.Read(ref failures) > 0, () => "the answer does not reach the flow", meanwhile: () => process.AnswerAsync(id));
        await world.RunAsync(() => Count(world, "reject") > 0, () => $"the step has failed {failures} times, and nothing was given up");

        Assert.Equal(expected, failures);
        Assert.Equal(0, world.Broker.Left);
        Assert.Empty(world.Broker.Errors);
        await process.DisposeAsync();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(6)]
    public async Task AFlowWhoseTimerEndsWhileItsProcessesDieOneAfterTheOther_HasAllItsAttemptsLeft(int crashes)
    {
        // Something kills each process faster than the lease of the first one ends. When one survives the timer is due, so the run goes on
        // at once, and its next step fails.
        var world = new World();
        var failures = 0;
        async Task Flow(IDurableFlowContext flow, string _)
        {
            await flow.DelayAsync("nap", TimeSpan.FromSeconds(30));
            await flow.StepAsync("work", () =>
            {
                Interlocked.Increment(ref failures);
                return Task.FromException(new InvalidOperationException("the step fails"));
            });
        }

        static void Configure(RabbitMqAsyncResponseOptions options)
        {
            WithFiveAttempts(options);
            options.BrokerConsumerTimeout = null; // the timer is not handed on from one wake-up to the next
        }

        var process = new Process(world, Flow, configure: Configure);
        await process.ConsumeAsync();
        await process.StartFlowAsync();
        await world.RunAsync(() => process.Waits == 1, () => "the flow does not sleep");
        await world.PassAsync(TimeSpan.FromSeconds(20));

        for (var crash = 1; crash <= crashes; crash++)
        {
            await process.DieAsync();
            process = new Process(world, Flow, configure: Configure);
            await process.ConsumeAsync();
            await KafkaTestData.WaitUntilAsync(() => process.HasLookedAtTheLease, HangGuard);
        }

        await world.RunAsync(() => Count(world, "reject") > 0, () => $"the step has failed {failures} times, and nothing was given up");

        Assert.Equal(5, failures);
        Assert.Equal(0, world.Broker.Left);
        await process.DisposeAsync();
    }

    [Theory]
    [InlineData(0, 4)]
    [InlineData(1, 4)]
    [InlineData(4, 4)] // each time its holder was stopped, or has lost its connection
    public async Task TheCopyOfAWakeUp_IsJudgedByWhatItSays_AndNotByItsReturns(int returns, int expected)
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ =>
        {
            DeliverySlot.Current!.ExecutesRun = true;
            Interlocked.Increment(ref runs);
            throw new InvalidOperationException("the step fails");
        });
        broker.Send("wake-up", returns: returns, headers: Copy(runs: 1, attempts: 1));

        await KafkaTestData.WaitUntilAsync(() => broker.Events.Any(IsRejected), HangGuard);

        Assert.Equal(expected, runs); // the one that goes on while the copy is made is the first
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)] // the broker does not answer any more
    public async Task AStop_GivesTheFailedCopyOfAWakeUpBack(bool confirms)
    {
        var broker = new WorkQueueBroker { OnPublish = _ => confirms ? Task.CompletedTask : new TaskCompletionSource().Task };
        var options = NewOptions();
        WithFiveAttempts(options);
        if (!confirms)
            options.ShutdownTimeout = TimeSpan.FromMilliseconds(100);
        var failed = NewSignal();
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ =>
        {
            failed.TrySetResult();
            throw new InvalidOperationException("the step fails");
        }, clock: new VirtualTimeProvider()); // never advanced
        broker.Send("wake-up", headers: Copy(runs: 1, attempts: 1));
        await failed.Task.WaitAsync(HangGuard);

        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal([confirms ? "ack:wake-up" : "requeue:wake-up"], broker.Events);
        Assert.Equal(1, broker.Left);
        Assert.Equal(confirms ? [2L] : [], broker.Published.Select(copy => copy.Properties.Headers!["AR-Earlier-Deliveries"]));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)] // a classic queue does not count returns at all
    public async Task ACopyThatCannotBePublishedAgain_StillComesToItsLastAttempt(bool countsReturns)
    {
        var broker = new WorkQueueBroker { CountsReturns = countsReturns, OnPublish = _ => throw new InvalidOperationException("403 ACCESS_REFUSED") };
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var logger = new LevelLogger();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("the step fails");
            },
            logger);
        broker.Send("wake-up", headers: Copy(runs: 1, attempts: 1));

        await KafkaTestData.WaitUntilAsync(() => broker.Events.Any(IsRejected), HangGuard);

        await host.StopAsync().WaitAsync(HangGuard);
        Assert.InRange(runs, 1, 4);
        var error = Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error);
        Assert.Contains("wake-up", error.Message, StringComparison.Ordinal);
        Assert.Contains("'dlx'", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("long", "quick", 0, 5)]
    [InlineData("quick", "long", 0, 5)]
    [InlineData("long", "long", 17, 1)] // none of the earlier ones is known to have failed, but it may not have more than 18 of these
    public async Task AFlowThatAlwaysFails_EndsAtTheCap_HoweverLongItsRunsTake(string first, string second, int earlierRuns, int expectedRuns)
    {
        // Under a run that takes long a copy takes the place of its wake-up. A quick one fails under the message it has come with.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithFiveAttempts(options);
        options.BrokerConsumerTimeout = TimeSpan.FromSeconds(40);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        broker.OnPublish = _ =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30); // one copy a run is enough
            return Task.CompletedTask;
        };
        var logger = new LevelLogger();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up")
                    return;

                var slot = DeliverySlot.Current!;
                slot.ExecutesRun = true;
                var run = Interlocked.Increment(ref runs);
                if ((run % 2 == 1 ? first : second) == "long")
                    await RunUntilACopyWaitsAsync(broker, options, run);
                throw new InvalidOperationException("the step fails");
            },
            logger,
            clock);
        broker.Send("wake-up", headers: earlierRuns == 0 ? null : Copy(earlierRuns, attempts: 0));

        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(expectedRuns, runs);
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);

        // About the last run, and not one more about the copy that stands for it.
        Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error);
    }

    [Theory]
    [InlineData(true)] // RabbitMQ 3.13
    [InlineData(false)] // 4.0 and later
    public async Task AFlowInARetryCycle_WhoseWakeUpHadToBeReplaced_KeepsTheAttemptsThatTheCycleHasCounted(bool readsDeathsOfPublishers)
    {
        // Red-on-old for 4.0 and later: the copy carried the header x-death along, where the broker does not look for what others have
        // counted. After the next rejection the flow had three attempts more.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { BringsBackWhatIsRejected = true, ReadsDeathsOfPublishers = readsDeathsOfPublishers };
        var options = NewOptions();
        (options.DeadLetterExchange, options.ParkQueue) = ("dlx", "parked");
        options.WorkerSubscriber.MaxDeliveryAttempts = 6;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        broker.OnPublish = _ =>
        {
            options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30); // one copy is enough
            return Task.CompletedTask;
        };
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up")
                    return;

                DeliverySlot.Current!.ExecutesRun = true;
                var run = Interlocked.Increment(ref runs);
                if (run == 5)
                    await RunUntilACopyWaitsAsync(broker, options, run);
                throw new InvalidOperationException("the step fails");
            },
            clock: clock);
        broker.Send("wake-up");

        await PassUntilAsync(clock, () => broker.Published.Any(publish => publish.RoutingKey == "parked"));
        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(7, runs); // the six, and the one before the cycle, which only that counts
        Assert.Equal(0, broker.Left);
        Assert.Empty(broker.Errors);
        var copy = Assert.Single(broker.Published, publish => IsCopy(publish) && publish.Exchange == "worker.ex").Properties.Headers!;
        Assert.Equal(new Dictionary<string, object?> { ["worker.q"] = 3L }, copy["AR-Earlier-Deaths"]);
        Assert.DoesNotContain("x-death", copy.Keys);
    }

    [Fact]
    public async Task WhatARetryCycleOfAnotherQueueHasCounted_IsNotHeldAgainstACopyHere()
    {
        // Two deployments with a queue each on one exchange: a copy goes to both. Here there is no cycle, and what is rejected is gone.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => Interlocked.Increment(ref runs) == 1 ? throw new InvalidOperationException("the step fails") : Task.CompletedTask);
        var headers = Copy(runs: 1, attempts: 1);
        headers["AR-Earlier-Deaths"] = new Dictionary<string, object?> { ["worker.q2"] = 3L };
        broker.Send("wake-up", headers: headers);

        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref runs) == 2 && broker.Left == 0 || broker.Events.Any(IsRejected), HangGuard);

        Assert.DoesNotContain(broker.Events, IsRejected);
        Assert.DoesNotContain("AR-Earlier-Deaths", Assert.Single(broker.Published).Properties.Headers!.Keys);
    }

    [Fact]
    public async Task AJobInARetryCycle_WhoseQueueIsDeletedUnderIt_KeepsItsAttemptsInTheCopyForTheExchange()
    {
        // The broker has nothing left that it could dead-letter, so the exchange gets a copy.
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        (options.DeadLetterExchange, options.ParkQueue) = ("dlx", "parked");
        options.WorkerSubscriber.MaxDeliveryAttempts = 6;
        var (started, fails) = (NewSignal(), NewSignal());
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async _ =>
            {
                started.TrySetResult();
                await fails.Task;
                throw new InvalidOperationException("the job fails");
            });
        broker.Send("job", headers: DeadLettered("worker.q", 3));
        await started.Task.WaitAsync(HangGuard);

        broker.DeleteQueue();
        fails.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => !broker.Published.IsEmpty, HangGuard);

        var copy = Assert.Single(broker.Published);
        Assert.Equal("dlx", copy.Exchange);
        Assert.Equal(new Dictionary<string, object?> { ["worker.q"] = 3L }, copy.Properties.Headers!["AR-Earlier-Deaths"]);
        Assert.DoesNotContain("x-death", copy.Properties.Headers.Keys);
    }

    [Theory]
    [InlineData("ends its process", 45)] // five under fresh messages, then ten times three returns and what is under way
    [InlineData("fails while it waits", 13)]
    public async Task ARunThatGetsNoFurther_ComesToItsEnd(string way, int executionsAtMost)
    {
        // Each time there is a wait that an execution before has begun, or a lease that it has left behind, like those of a flow that only waits.
        var world = new World();
        var executions = 0;
        Process process = null!;
        async Task Flow(IDurableFlowContext flow, string _)
        {
            Interlocked.Increment(ref executions);
            if (way == "ends its process")
            {
                await process.DieAsync();
                await new TaskCompletionSource().Task;
            }

            var wait = WaitForApproval(world)(flow, _);
            await Task.WhenAny(wait, Task.Delay(TimeSpan.FromSeconds(30), world.Clock));
            throw new IOException("something else has failed");
        }

        static void Configure(RabbitMqAsyncResponseOptions options)
        {
            WithFiveAttempts(options);
            options.WorkerSubscriber.PrefetchCount = 1; // ten returns end a crash loop then
        }

        process = new Process(world, Flow, configure: Configure);
        await process.StartFlowAsync();
        await process.ConsumeAsync();
        while (Count(world, "reject") == 0 && executions <= executionsAtMost)
        {
            var current = process;
            await world.RunAsync(() => current.IsDead || Count(world, "reject") > 0 || executions > executionsAtMost, () => "the flow is not executed any more", TimeSpan.FromSeconds(5));
            if (!current.IsDead)
                continue;

            process = new Process(world, Flow, configure: Configure);
            await process.ConsumeAsync();
        }

        Assert.InRange(executions, 5, executionsAtMost);
        Assert.Equal(1, Count(world, "reject"));
        await process.DisposeAsync();
    }

    // ---------------------------------------------------------------- a delivery that comes up twice

    [Theory]
    [InlineData("runs again")]
    [InlineData("is parked")]
    public async Task ACopyThatWasSetAside_IsNoSecondCopyOfItself(string next)
    {
        // The alarm that held a publish back is over before the failure reaches the dispatcher, so the delivery comes up again at once,
        // beside the handling that has set it aside and has not ended yet.
        var secondRoundIsOver = new ManualResetEventSlim();
        var logger = new CollectingLogger
        {
            OnMessage = message =>
            {
                if (message.Contains("memory or disk alarm", StringComparison.Ordinal))
                    Assert.True(secondRoundIsOver.Wait(HangGuard));
            }
        };
        var channel = new Mock<IRabbitMqChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);
        channel.Setup(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<CancellationToken>())).Callback(secondRoundIsOver.Set).Returns(ValueTask.CompletedTask);
        var copies = new ConcurrentQueue<string>();
        var publisher = new Mock<IRabbitMqCopyPublisher>();
        publisher
            .Setup(p => p.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<BasicProperties>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<RabbitMqPublishKind>(), It.IsAny<CancellationToken>()))
            .Returns((string _, string routingKey, BasicProperties _, ReadOnlyMemory<byte> _, RabbitMqPublishKind _, CancellationToken _) =>
            {
                copies.Enqueue(routingKey);
                return copies.Count == 1 ? Task.FromException(new RabbitMqBlockedException("held back", Task.CompletedTask)) : Task.CompletedTask;
            });
        var isParked = next == "is parked";
        var options = new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx", ParkQueue = "parked" };
        var runs = 0;
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            async (_, _) =>
            {
                if (Interlocked.Increment(ref runs) > 1)
                    return;

                await Task.Yield();
                throw new InvalidOperationException("starting the child flow failed", isParked ? null : new RabbitMqBlockedException("held back", Task.CompletedTask));
            },
            options,
            new RabbitMqSubscriberOptions { MaxConcurrency = 2, MaxDeliveryAttempts = 3, RedeliveryDelay = TimeSpan.Zero },
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: publisher.Object);
        var pump = new RabbitMqDeliveryPump(delivery => dispatcher.HandleAsync(delivery, channel.Object, CancellationToken.None));
        var headers = Copy(runs: 1, attempts: 1);
        if (isParked)
            headers["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = "worker.q"u8.ToArray(), ["reason"] = "rejected"u8.ToArray(), ["count"] = 1L } };

        pump.Enqueue(new RabbitMqDelivery("tag", 1, false, "worker.ex", "worker.rk", new BasicProperties { MessageId = "wake-up", Headers = headers }, "wake-up"u8.ToArray(), pump.Revoked) { Source = pump });

        await KafkaTestData.WaitUntilAsync(() => secondRoundIsOver.IsSet, HangGuard);
        Assert.Equal(isParked ? 1 : 2, runs);
        Assert.Equal(isParked ? ["parked", "parked"] : [], copies);
    }

    [Theory]
    [InlineData(true)] // the broker takes it when the alarm ends
    [InlineData(false)] // the connection goes down before that, and the copy with it
    public async Task AFailedWakeUp_WhoseCopyWentOutAsAnAlarmBegan_IsInTheQueueOnce(bool isTaken)
    {
        // The broker blocks a connection only after its first publish. That one stays on its way until the alarm is over.
        var sent = NewSignal();
        var publishes = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ => Interlocked.Increment(ref publishes) == 1
                ? Task.FromException(new RabbitMqBlockedException("held back", sent.Task, sent.Task))
                : Task.CompletedTask
        };
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ => Interlocked.Increment(ref runs) == 1 ? throw new InvalidOperationException("the step fails") : Task.CompletedTask);
        broker.Send("wake-up", headers: Copy(runs: 1, attempts: 1));
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref publishes) == 1, HangGuard);

        if (isTaken)
        {
            broker.Send("wake-up", headers: Copy(runs: 1, attempts: 2)); // and handled, here or on another replica, before the confirm is
            await broker.WaitForAsync("ack:wake-up");
            sent.TrySetResult();
        }
        else
        {
            sent.TrySetException(new IOException("the connection is down"));
        }

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Equal(2, runs);
        Assert.Equal(isTaken ? [] : [2L], broker.Published.Select(copy => copy.Properties.Headers!["AR-Earlier-Deliveries"]));
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AFlowThatFailsWhileTheCopyOfItsFirstWakeUpIsOnItsWay_HasOneWakeUpAfterwards()
    {
        // The queue would count the return of a first delivery by itself. But the broker takes the copy as well when the alarm is over.
        var clock = new VirtualTimeProvider();
        var sent = NewSignal();
        var publishes = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ => Interlocked.Increment(ref publishes) == 1
                ? Task.FromException(new RabbitMqBlockedException("held back", sent.Task, sent.Task))
                : Task.CompletedTask
        };
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        options.BrokerConsumerTimeout = TimeSpan.FromSeconds(40); // looked at every four seconds
        var logger = new LevelLogger();
        var (waits, answered) = (NewSignal(), NewSignal());
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async _ =>
            {
                if (Interlocked.Increment(ref runs) > 1)
                    return;

                DeliverySlot.Current!.ExecutesRun = true;
                waits.TrySetResult();
                await WaitForAsync(answered.Task);
                throw new InvalidOperationException("the next step fails");
            },
            logger,
            clock);
        broker.Send("wake-up");
        await waits.Task.WaitAsync(HangGuard);
        options.BrokerConsumerTimeout = TimeSpan.FromTicks(1); // it has been held for long
        await PassUntilAsync(clock, () => Volatile.Read(ref publishes) == 1);
        options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30);

        answered.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Exception?.Message == "the next step fails"), HangGuard);
        broker.Send("wake-up", headers: Copy(runs: 1, attempts: 1)); // the alarm is over
        sent.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);

        Assert.DoesNotContain("requeue:wake-up", broker.Events);
        Assert.Equal(2, runs);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AWakeUpWhoseCopyWentOutAsAnAlarmBegan_AlwaysHasAMessage_AlsoWhenThatCopyComesBackToItsOwnConsumer()
    {
        // A second copy of what is held here is acknowledged. The one that is held needs another copy then, before it goes itself.
        var clock = new VirtualTimeProvider();
        var sent = NewSignal();
        var publishes = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ => Interlocked.Increment(ref publishes) == 1
                ? Task.FromException(new RabbitMqBlockedException("held back", sent.Task, sent.Task))
                : Task.CompletedTask
        };
        var options = NewOptions();
        options.BrokerConsumerTimeout = TimeSpan.FromSeconds(40); // looked at every four seconds
        var (waits, answered) = (NewSignal(), NewSignal());
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                DeliverySlot.Current!.ExecutesRun = true;
                waits.TrySetResult();
                return WaitForAsync(answered.Task);
            },
            clock: clock);
        broker.Send("wake-up", headers: Copy(runs: 1, attempts: 1));
        await waits.Task.WaitAsync(HangGuard);

        options.BrokerConsumerTimeout = TimeSpan.FromTicks(1); // it has been held for long
        await PassUntilAsync(clock, () => Volatile.Read(ref publishes) == 1);
        options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30);
        broker.Send("wake-up", headers: Copy(runs: 2, attempts: 2)); // the alarm is over
        await broker.WaitForAsync("ack:wake-up");
        sent.TrySetResult();
        Assert.Equal(1, broker.Left);

        options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
        await PassUntilAsync(clock, () => broker.Events.Count(entry => entry == "ack:wake-up") == 2);
        options.BrokerConsumerTimeout = TimeSpan.FromMinutes(30);
        Assert.Equal(1, broker.Left);

        answered.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        Assert.Empty(broker.Errors);
    }

    // ---------------------------------------------------------------- the pause after a failure on a lost channel

    [Theory]
    [InlineData(false, false, "while it runs")]
    [InlineData(false, true, "while it runs")]
    [InlineData(true, false, "while it runs")]
    [InlineData(true, false, "during the pause")]
    [InlineData(false, true, "during the pause")]
    public async Task WhatFailsOnALostChannel_WaitsForItsNextAttemptAllTheSame(bool response, bool quorum, string lost)
    {
        // One network fault takes the connection to the broker and the database away. The clock stands still until it is moved.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { CountsReturns = quorum };
        var network = new Network(broker);
        var logger = new LevelLogger();
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.WorkerSubscriber.MaxDeliveryAttempts = options.ResponseSubscriber.MaxDeliveryAttempts = 5;
        options.ResponseSubscriber.MaxConcurrency = 1;
        var (began, release) = (NewSignal(), NewSignal());
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            network,
            response ? RabbitMqSubscriberRole.ResponseIngress : RabbitMqSubscriberRole.Worker,
            options,
            async message =>
            {
                if (message != "fails" || Interlocked.Increment(ref runs) > 1)
                    return;

                began.TrySetResult();
                await release.Task;
                throw new InvalidOperationException("the database refuses connections");
            },
            logger,
            clock);
        broker.Send("fails", correlationId: "a");
        await began.Task.WaitAsync(HangGuard);
        if (lost == "while it runs")
        {
            var isBack = NewSignal();
            network.IsUp = isBack.Task;
            broker.DropConnections();
            release.TrySetResult();
            await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Exception is InvalidOperationException), HangGuard); // before that it would only run a second time beside the first
            isBack.TrySetResult();
        }
        else
        {
            release.TrySetResult();
            broker.Send("before", correlationId: "b");
            await broker.WaitForAsync("ack:before"); // so its pause has begun
            clock.Advance(TimeSpan.FromSeconds(2));
            broker.DropConnections();
        }

        broker.Send("behind it", correlationId: "c");
        await broker.WaitForAsync("ack:behind it"); // the consumer has come past the failed one
        Assert.Equal(1, Volatile.Read(ref runs));

        clock.Advance(TimeSpan.FromSeconds(lost == "while it runs" ? 5 : 3) - TimeSpan.FromMilliseconds(1));
        broker.Send("still behind it", correlationId: "d");
        await broker.WaitForAsync("ack:still behind it");
        Assert.Equal(1, Volatile.Read(ref runs));
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await broker.WaitForAsync("ack:fails");

        Assert.Equal(2, runs);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task TheNextDeliveryOfAFailedMessage_WaitsForItsPause_AlsoWhenItIsHereBeforeTheFirstHasLeft()
    {
        // The broker delivers it again on the next channel. The pause of the first delivery may hear of the lost one a moment later.
        var clock = new VirtualTimeProvider();
        var channel = new Mock<IRabbitMqChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);
        var next = new Mock<IRabbitMqChannel>();
        next.SetupGet(c => c.IsOpen).Returns(true);
        var acknowledged = NewSignal();
        next.Setup(c => c.BasicAckAsync(2, It.IsAny<CancellationToken>())).Callback(() => acknowledged.TrySetResult()).Returns(ValueTask.CompletedTask);
        var runs = 0;
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) => Interlocked.Increment(ref runs) == 1 ? throw new InvalidOperationException("the database refuses connections") : Task.CompletedTask,
            NewOptions(),
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = 5 },
            new LevelLogger(),
            "response.q",
            RabbitMqSubscriberRole.ResponseIngress,
            clock: clock);
        var first = new RabbitMqDeliveryPump(delivery => dispatcher.HandleAsync(delivery, channel.Object, CancellationToken.None));
        var second = new RabbitMqDeliveryPump(delivery => dispatcher.HandleAsync(delivery, next.Object, CancellationToken.None));

        first.Enqueue(NewDelivery(first, 1, redelivered: false));
        var pauseEnds = clock.GetUtcNow() + TimeSpan.FromSeconds(5);
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt == pauseEnds, HangGuard);
        clock.Advance(TimeSpan.FromSeconds(2));
        second.Enqueue(NewDelivery(second, 2, redelivered: true));
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref runs) == 2 || clock.TimersDueAt(pauseEnds) == 2, HangGuard); // both wait for it
        first.Revoke();
        await KafkaTestData.WaitUntilAsync(() => first.Held == 0, HangGuard);
        clock.Advance(TimeSpan.FromSeconds(3) - TimeSpan.FromMilliseconds(1));
        Assert.Equal(1, Volatile.Read(ref runs));

        clock.Advance(TimeSpan.FromMilliseconds(1));
        await acknowledged.Task.WaitAsync(HangGuard);
        Assert.Equal(2, runs);

        static RabbitMqDelivery NewDelivery(RabbitMqDeliveryPump pump, ulong tag, bool redelivered)
            => new("tag", tag, redelivered, "response.ex", "response.rk", new BasicProperties { MessageId = "fails", CorrelationId = "a" }, "fails"u8.ToArray(), pump.Revoked) { Source = pump };
    }

    [Theory]
    [InlineData(false, 2)] // a classic queue counts to two
    [InlineData(true, 3)]
    public async Task AFailedJobWhoseConnectionIsLostAgainDuringItsPause_WaitsOn_AndLosesNoAttemptByThat(bool quorum, int expected)
    {
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { CountsReturns = quorum };
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.WorkerSubscriber.MaxDeliveryAttempts = 3;
        var (began, release) = (NewSignal(), NewSignal());
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "fails")
                    return;

                Interlocked.Increment(ref runs);
                began.TrySetResult();
                await release.Task;
                throw new InvalidOperationException("the database refuses connections");
            },
            clock: clock);
        broker.Send("fails");
        await began.Task.WaitAsync(HangGuard);
        broker.DropConnections();
        release.TrySetResult();
        broker.Send("after the first loss");
        await broker.WaitForAsync("ack:after the first loss"); // the failed one has been set aside

        clock.Advance(TimeSpan.FromSeconds(2));
        broker.DropConnections();
        broker.Send("after the second");
        await broker.WaitForAsync("ack:after the second");
        clock.Advance(TimeSpan.FromSeconds(3) - TimeSpan.FromMilliseconds(1));
        broker.Send("just before its time");
        await broker.WaitForAsync("ack:just before its time");
        Assert.Equal(1, Volatile.Read(ref runs));

        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        Assert.Equal(expected, runs);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task ARunThatFailsAfterItsConnectionWasLost_WaitsForItsNextAttemptAllTheSame()
    {
        // The second delivery of its wake-up is here already, and waits for the run to end.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker { CountsReturns = false };
        var options = NewOptions();
        WithFiveAttempts(options);
        var (waits, answer) = (NewSignal(), NewSignal());
        var logger = new LevelLogger();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up" || Interlocked.Increment(ref runs) > 1)
                    return;

                var slot = DeliverySlot.Current!;
                slot.ExecutesRun = true;
                slot.Leave();
                waits.TrySetResult();
                await answer.Task;
                await slot.ReturnAsync(CancellationToken.None);
                throw new InvalidOperationException("the database refuses connections");
            },
            logger,
            clock);
        broker.Send("wake-up");
        await waits.Task.WaitAsync(HangGuard);
        broker.DropConnections();
        broker.Send("next");
        await broker.WaitForAsync("ack:next"); // so the second delivery waits for the run

        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Exception?.Message == "the database refuses connections"), HangGuard);
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref runs) == 2 || clock.TimersDueAt(clock.GetUtcNow() + TimeSpan.FromSeconds(5)) > 0, HangGuard); // its pause has begun
        clock.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromMilliseconds(1));
        broker.Send("after");
        await broker.WaitForAsync("ack:after");
        Assert.Equal(1, Volatile.Read(ref runs));

        clock.Advance(TimeSpan.FromMilliseconds(1));
        await broker.WaitForAsync("ack:wake-up");
        Assert.Equal(2, runs);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData("before the run fails")]
    [InlineData("before the run fails", 0)]
    [InlineData("during the pause after the failure")]
    [InlineData("after the pause, when the next attempt waits for a place")]
    [InlineData("before the second run fails, which has waited as well")]
    public async Task AFlowThatFails_HasLostNoAttemptWhileItWaited_WheneverItsConnectionIsLostOnceMore(string when, int redeliveryDelay = 5)
    {
        // The queue counts each lost connection. The process in which the flow waits knows that they were no attempts.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var network = new Network(broker);
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(redeliveryDelay);
        var logger = new LevelLogger();
        var (isBusy, isFree) = (NewSignal(), NewSignal());
        TaskCompletionSource[] waits = [NewSignal(), NewSignal()];
        TaskCompletionSource[] answers = [NewSignal(), NewSignal()];
        var waitingRuns = when.Contains("second run", StringComparison.Ordinal) ? 2 : 1;
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            network,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job == "long")
                {
                    isBusy.TrySetResult();
                    await isFree.Task;
                }

                if (job != "wake-up")
                    return;

                var run = Interlocked.Increment(ref runs);
                if (run <= waitingRuns)
                {
                    DeliverySlot.Current!.ExecutesRun = true;
                    waits[run - 1].TrySetResult();
                    await WaitForAsync(answers[run - 1].Task);
                }

                throw new InvalidOperationException("the database refuses connections");
            },
            logger,
            clock);

        async Task LoseTheConnectionWhileItWaitsAsync(int run)
        {
            await PassUntilAsync(clock, () => waits[run - 1].Task.IsCompleted);
            broker.DropConnections();
            broker.Send($"behind run {run}");
            await broker.WaitForAsync($"ack:behind run {run}"); // so the wake-up is here again, and waits for the run
        }

        Task UntilFailedAsync(int times)
            => KafkaTestData.WaitUntilAsync(() => logger.Entries.Count(entry => entry.Exception?.Message == "the database refuses connections") >= times, HangGuard);

        broker.Send("wake-up");
        await LoseTheConnectionWhileItWaitsAsync(run: 1);
        switch (when)
        {
            case "during the pause after the failure":
                answers[0].TrySetResult();
                await UntilFailedAsync(times: 1);
                clock.Advance(TimeSpan.FromSeconds(2));
                broker.DropConnections();
                break;
            case "after the pause, when the next attempt waits for a place":
                answers[0].TrySetResult();
                await UntilFailedAsync(times: 1);
                broker.Send("long");
                await isBusy.Task.WaitAsync(HangGuard);
                clock.Advance(TimeSpan.FromSeconds(redeliveryDelay));
                broker.DropConnections();
                isFree.TrySetResult();
                break;
            default:
                if (waitingRuns == 2)
                {
                    answers[0].TrySetResult();
                    await LoseTheConnectionWhileItWaitsAsync(run: 2);
                }

                var isBack = NewSignal();
                network.IsUp = isBack.Task;
                broker.DropConnections();
                answers[waitingRuns - 1].TrySetResult();
                await UntilFailedAsync(waitingRuns);
                isBack.TrySetResult();
                break;
        }

        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        Assert.Equal(5, runs);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WhereEveryWaitHoldsUpTheQueue_AFlowThatFailsHasLostNoAttemptEither(bool isReplaced)
    {
        // What comes in while it waits is held until it goes on, its own wake-up as well. Held for long, that is replaced by a copy.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.MaxWaitingJobs = 0;
        var logger = new LevelLogger();
        var (waits, answer) = (NewSignal(), NewSignal());
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up")
                    return;

                if (Interlocked.Increment(ref runs) == 1)
                {
                    DeliverySlot.Current!.ExecutesRun = true;
                    waits.TrySetResult();
                    await WaitForAsync(answer.Task);
                }

                throw new InvalidOperationException("the database refuses connections");
            },
            logger,
            clock);
        broker.Send("wake-up");
        await waits.Task.WaitAsync(HangGuard);
        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Message.Contains("starts nothing more for now", StringComparison.Ordinal)), HangGuard);
        var consumers = broker.Consumers;
        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers > consumers && broker.Unsettled == 1, HangGuard);
        if (isReplaced)
        {
            options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
            await broker.WaitForAsync("ack:wake-up");
            options.BrokerConsumerTimeout = null;
        }

        answer.TrySetResult();
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(entry => entry.Exception?.Message == "the database refuses connections"), HangGuard);
        if (!isReplaced)
        {
            await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref runs) == 2 || clock.TimersDueAt(clock.GetUtcNow() + TimeSpan.FromSeconds(5)) > 0, HangGuard); // its pause has begun
            clock.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromMilliseconds(1));
            broker.Send("after");
            await broker.WaitForAsync("ack:after");
            Assert.Equal(1, Volatile.Read(ref runs)); // the next attempt waits for its time
        }

        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        Assert.Equal(5, runs);
        Assert.Empty(broker.Errors);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobThatFailsAfterItsConnectionWasLost_HasNoAttemptMoreByThat(bool nextOneRunsBesideIt)
    {
        // The subscriber does not wait for it for ever before it consumes again. Its next delivery is an attempt, unlike that of a flow.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithFiveAttempts(options);
        if (nextOneRunsBesideIt)
            options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.Zero;
        var logger = new LevelLogger();
        TaskCompletionSource[] begun = [NewSignal(), NewSignal()];
        TaskCompletionSource[] ends = [NewSignal(), NewSignal()];
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                var run = Interlocked.Increment(ref runs);
                if (run <= 2)
                {
                    begun[run - 1].TrySetResult();
                    await ends[run - 1].Task;
                }

                throw new InvalidOperationException("the database refuses connections");
            },
            logger,
            clock);
        broker.Send("job");
        await begun[0].Task.WaitAsync(HangGuard);
        broker.DropConnections();
        if (nextOneRunsBesideIt)
            await begun[1].Task.WaitAsync(HangGuard);
        else
            ends[1].TrySetResult();
        for (var run = 1; run <= (nextOneRunsBesideIt ? 2 : 1); run++)
        {
            ends[run - 1].TrySetResult();
            await KafkaTestData.WaitUntilAsync(() => logger.Entries.Count(entry => entry.Exception?.Message == "the database refuses connections") >= run, HangGuard);
        }

        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        Assert.Equal(5, runs);
        Assert.Empty(broker.Errors);
    }

    [Fact]
    public async Task AWakeUpThatFindsTheLeaseTakenByItsFirstDelivery_CountsOnFromThere()
    {
        // The first one had not come as far as the lease when its connection was lost.
        var clock = new VirtualTimeProvider();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        WithFiveAttempts(options);
        options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.Zero;
        var (begins, asks, hasLease, answer) = (NewSignal(), NewSignal(), NewSignal(), NewSignal());
        var (calls, failures) = (0, 0);
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            async job =>
            {
                if (job != "wake-up")
                    return;

                switch (Interlocked.Increment(ref calls))
                {
                    case 1:
                        begins.TrySetResult();
                        await asks.Task;
                        DeliverySlot.Current!.ExecutesRun = true;
                        hasLease.TrySetResult();
                        await answer.Task;
                        break;
                    case 2:
                        asks.TrySetResult();
                        await hasLease.Task;
                        throw new DurableFlowLeaseContendedException("flow", "the lease is held by a live execution of this same worker job") { IsHeldByOwnJob = true };
                }

                Interlocked.Increment(ref failures);
                throw new InvalidOperationException("the database refuses connections");
            },
            clock: clock);
        broker.Send("wake-up");
        await begins.Task.WaitAsync(HangGuard);
        broker.DropConnections();
        await hasLease.Task.WaitAsync(HangGuard);
        broker.Send("behind it");
        await broker.WaitForAsync("ack:behind it"); // so the second one waits for the first

        answer.TrySetResult();
        await PassUntilAsync(clock, () => broker.Events.Any(IsRejected));
        Assert.Equal(5, failures);
        Assert.Empty(broker.Errors);
    }

    // ---------------------------------------------------------------- where a dead letter goes

    [Theory]
    [InlineData("nothing", LogLevel.Error, "the broker drops it unless a policy supplies one", 2)]
    [InlineData("park queue", LogLevel.Error, "the broker drops it unless a policy supplies one", 2)]
    [InlineData("exchange", LogLevel.Warning, "drops it there unless you have bound a queue", 2)]
    [InlineData("exchange, declared elsewhere", LogLevel.Warning, "dead-letters it to 'dlx'", 2)]
    [InlineData("exchange and queue", LogLevel.Warning, "dead-letters it to 'dlx'", 2)]
    [InlineData("exchange and queue, quorum", LogLevel.Warning, "dead-letters it to 'dlx'", 5)]
    [InlineData("exchange, queue and park queue, quorum", LogLevel.Information, "retry cycle", 2)]
    public async Task TheLastAttemptInAQueue_IsReportedInEverySetup_WithWhatBecomesOfTheJob(string setup, LogLevel level, string outcome, int attempts)
    {
        var broker = new WorkQueueBroker { CountsReturns = setup.EndsWith("quorum", StringComparison.Ordinal) };
        var options = NewOptions();
        options.DeclareTopology = !setup.EndsWith("elsewhere", StringComparison.Ordinal);
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        options.DeadLetterExchange = setup.Contains("exchange", StringComparison.Ordinal) ? "dlx" : null;
        options.DeadLetterQueue = setup.Contains("and queue", StringComparison.Ordinal) || setup.Contains(", queue", StringComparison.Ordinal) ? "dead" : null;
        options.ParkQueue = setup.Contains("park", StringComparison.Ordinal) ? "parked" : null;
        var logger = new LevelLogger();
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => throw new InvalidOperationException("the job fails"), logger);
        broker.Send("job-7", correlationId: "c-7");

        await broker.WaitForAsync("reject:job-7");
        await KafkaTestData.WaitUntilAsync(() => logger.Entries.Any(IsLastAttempt), HangGuard);

        Assert.Equal(attempts - 1, broker.Events.Count(entry => entry == "requeue:job-7"));
        var line = Assert.Single(logger.Entries, IsLastAttempt);
        Assert.Equal(level, line.Level);
        Assert.Contains("c-7", line.Message, StringComparison.Ordinal);
        Assert.Contains(outcome, line.Message, StringComparison.Ordinal);

        static bool IsLastAttempt((LogLevel Level, string Message, Exception? Exception) entry)
            => entry.Message.Contains("job-7", StringComparison.Ordinal) && entry.Message.Contains("without requeue", StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARetryCycleThatAPolicyOfTheBrokerSupplies_IsKnownOnceAMessageHasComeBackThroughIt()
    {
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.ParkQueue = "parked";
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var logger = new LevelLogger();
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            job => job == "has come back" ? Task.CompletedTask : throw new InvalidOperationException("the job fails"),
            logger);

        broker.Send("first");
        await broker.WaitForAsync("reject:first");
        broker.Send("has come back", headers: new()
        {
            ["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = "worker.q"u8.ToArray(), ["reason"] = "rejected"u8.ToArray(), ["count"] = 1L } }
        });
        broker.Send("second");
        await broker.WaitForAsync("reject:second");
        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(LogLevel.Error, Assert.Single(logger.Entries, entry => IsOutcomeOf("first", entry)).Level);
        Assert.Equal(LogLevel.Information, Assert.Single(logger.Entries, entry => IsOutcomeOf("second", entry)).Level);

        static bool IsOutcomeOf(string job, (LogLevel Level, string Message, Exception? Exception) entry)
            => entry.Message.Contains($"message id {job},", StringComparison.Ordinal) && entry.Message.Contains("without requeue", StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(3, true, "", "Warning Warning Error")]
    [InlineData(3, false, "", "Warning Error")] // a classic queue counts to two
    [InlineData(1, true, "", "Error")]
    [InlineData(0, true, "", "Error Error Error Error")] // the default: no attempt is the last
    [InlineData(3, true, "retry cycle", "Warning Error")] // nothing shows yet that the exchange brings the message back
    [InlineData(3, true, "retry cycle, seen at work", "Warning Warning")]
    [InlineData(3, true, "replayed dead letter", "Error")] // without a cycle it goes back to where it was
    [InlineData(3, true, "stream", "Error")] // it takes nothing back
    [InlineData(3, true, "last attempt, held back by an alarm", "Warning Error")] // that one does not count, and runs again
    public async Task AFailedAttempt_IsAWarningOnlyWhenAnotherFollows_AndTheLastWillBeAnError(int cap, bool quorum, string situation, string levels)
    {
        var broker = new WorkQueueBroker { CountsReturns = quorum };
        var logger = new LevelLogger();
        var options = NewOptions();
        var isHeldBack = situation.StartsWith("last attempt", StringComparison.Ordinal);
        (options.DeadLetterExchange, options.DeadLetterQueue, options.ParkQueue) = ("dlx", "dead", situation.StartsWith("retry cycle", StringComparison.Ordinal) ? "parked" : null);
        options.ResponseSubscriber.MaxDeliveryAttempts = cap;
        options.ResponseSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var expected = levels.Split(' ');
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.ResponseIngress,
            options,
            response =>
            {
                var run = response == "has come back" ? int.MaxValue : Interlocked.Increment(ref runs);
                return run > expected.Length
                    ? Task.CompletedTask
                    : throw new InvalidOperationException("the response fails", isHeldBack && run == 1 ? new RabbitMqBlockedException("held back", Task.CompletedTask) : null);
            },
            logger);
        if (situation.EndsWith("seen at work", StringComparison.Ordinal))
            broker.Send("has come back", headers: DeadLettered("response.q", 1));
        broker.Send("response-7", correlationId: "c-7", returns: isHeldBack ? cap - 1 : 0, headers: situation switch
        {
            "replayed dead letter" => DeadLettered("response.q", 1),
            "stream" => new() { ["x-stream-offset"] = 7L },
            _ => null
        });

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0, HangGuard);
        await host.StopAsync().WaitAsync(HangGuard);

        var lines = logger.Entries.Where(entry => entry.Exception?.Message == "the response fails").ToArray();
        Assert.Equal(expected, lines.Select(line => line.Level.ToString()));
        Assert.All(lines, line => Assert.Contains("response-7", line.Message, StringComparison.Ordinal));
        Assert.All(lines, line => Assert.Contains("c-7", line.Message, StringComparison.Ordinal));
        Assert.All(lines.Where(line => line.Level == LogLevel.Warning), line => Assert.EndsWith("It runs again.", line.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task AFailedAttempt_AfterWhichTheQueueMayEndTheJobByItself_IsAnError()
    {
        // Whatever the cap is, a quorum queue of RabbitMQ 4.0 to 4.2 drops a message at its 21st return, without a word.
        var broker = new WorkQueueBroker { DeliveryLimit = 20 };
        var options = NewOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = 50;
        options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
        var logger = new LevelLogger();
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.Worker, options, _ => throw new InvalidOperationException("the job fails"), logger);
        broker.Send("job-7");

        await broker.WaitForAsync("drop:job-7");
        await host.StopAsync().WaitAsync(HangGuard);

        var lines = logger.Entries.Where(entry => entry.Exception?.Message == "the job fails").ToArray();
        Assert.Equal([.. Enumerable.Repeat(LogLevel.Warning, 20), LogLevel.Error], lines.Select(line => line.Level));
        Assert.Contains("delivery limit", lines[^1].Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    public async Task AJobThatIsGivenUp_HasOneError_AlsoWhenItsLastAttemptHasLeftNoLine(bool failsNow, bool inRetryCycle, bool duringAnAlarm)
    {
        // The failures before are Warnings. When the process dies in the last attempt, only the subscriber that gets the job next
        // can say that it is over.
        var alarmIsOver = NewSignal();
        var publishes = 0;
        var broker = new WorkQueueBroker
        {
            OnPublish = _ => Interlocked.Increment(ref publishes) == 1 && duringAnAlarm
                ? Task.FromException(new RabbitMqBlockedException("held back", alarmIsOver.Task))
                : Task.CompletedTask
        };
        var options = NewOptions();
        WithFiveAttempts(options);
        var logger = new LevelLogger();
        var runs = 0;
        await using var host = await SubscriberHost.StartAsync(
            broker,
            RabbitMqSubscriberRole.Worker,
            options,
            _ =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("the job fails");
            },
            logger);

        if (inRetryCycle)
            broker.Send("job-7", headers: DeadLettered("worker.q", failsNow ? 4 : 5));
        else
            broker.Send("job-7", returns: failsNow ? 4 : 18);
        if (duringAnAlarm)
            await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref publishes) == 1, HangGuard);
        alarmIsOver.TrySetResult();
        await broker.WaitForAsync(inRetryCycle ? "ack:job-7" : "reject:job-7");
        await host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(failsNow ? 1 : 0, runs);
        Assert.Equal(inRetryCycle ? ["dead"] : [], broker.Published.Select(copy => copy.RoutingKey));
        Assert.Contains("message id job-7", Assert.Single(logger.Entries, entry => entry.Level == LogLevel.Error).Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(5, null, null, "parked", true, "'parked'")]
    [InlineData(5, "dlx", null, null, true, "'dlx'")]
    [InlineData(5, "dlx", null, null, false, null)] // the queue behind it is somebody else's business
    [InlineData(5, "dlx", "dead", null, true, null)]
    [InlineData(5, "dlx", "dead", "parked", true, null)]
    [InlineData(5, null, null, null, true, null)]
    [InlineData(0, "dlx", "dead", null, true, "none is ever sent")] // with that cap no failed job ever gets there
    public async Task DeadLetterSettingsThatLeadNowhere_ArePointedOutAtStart(int cap, string? exchange, string? queue, string? parkQueue, bool declares, string? expected)
    {
        foreach (var role in new[] { RabbitMqSubscriberRole.Worker, RabbitMqSubscriberRole.ResponseIngress })
        {
            var logger = new LevelLogger();
            var options = NewOptions();
            (options.DeadLetterExchange, options.DeadLetterQueue, options.ParkQueue, options.DeclareTopology) = (exchange, queue, parkQueue, declares);
            options.WorkerSubscriber.MaxDeliveryAttempts = options.ResponseSubscriber.MaxDeliveryAttempts = cap;
            var broker = new WorkQueueBroker();
            await using var host = await SubscriberHost.StartAsync(broker, role, options, _ => Task.CompletedTask, logger);
            broker.Send("job");
            await broker.WaitForAsync("ack:job");

            var warnings = logger.Entries.Where(entry => entry.Level == LogLevel.Warning && !entry.Message.Contains("If that is a classic queue", StringComparison.Ordinal)).ToArray();
            if (expected is null)
            {
                Assert.Empty(warnings);
                continue;
            }

            var warning = Assert.Single(warnings);
            Assert.Contains(expected, warning.Message, StringComparison.Ordinal);
            Assert.Contains(role is RabbitMqSubscriberRole.Worker ? "worker.q" : "response.q", warning.Message, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData("rejected")]
    [InlineData("rejected unrun")]
    [InlineData("parked")]
    [InlineData("early ACK")]
    [InlineData("goes round the retry cycle")]
    public async Task EveryDeadLetter_IsCountedOnce(string how)
    {
        using var deadLetters = new DeadLetterCount();
        var broker = new WorkQueueBroker();
        var options = NewOptions();
        options.DeadLetterExchange = "dlx";
        options.DeadLetterQueue = "dead";
        options.ParkQueue = how is "parked" or "goes round the retry cycle" ? "parked" : null;
        options.ResponseSubscriber.MaxDeliveryAttempts = how == "goes round the retry cycle" ? 3 : 2;
        options.ResponseSubscriber.RedeliveryDelay = TimeSpan.Zero;
        if (how == "early ACK")
            options.ResponseSubscriber.UseAckAfterEnqueue(1, 8);
        await using var host = await SubscriberHost.StartAsync(broker, RabbitMqSubscriberRole.ResponseIngress, options, _ => throw new InvalidOperationException("the response fails"));
        broker.Send(
            "response",
            correlationId: "c",
            returns: how == "rejected unrun" ? 20 : 0,
            headers: how == "parked"
                ? new() { ["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = "response.q"u8.ToArray(), ["reason"] = "rejected"u8.ToArray(), ["count"] = 1L } } }
                : null);

        await KafkaTestData.WaitUntilAsync(() => broker.Left == 0 && (how != "early ACK" || !broker.Published.IsEmpty), HangGuard);
        await host.StopAsync().WaitAsync(HangGuard); // after everything it still does about that message

        Assert.Equal(how == "goes round the retry cycle" ? [] : ["response"], deadLetters.Roles);
    }

    // ---------------------------------------------------------------- what others learn of a subscriber

    [Fact]
    public async Task ASubscriber_ReceivesOnceTheBrokerHasItsConsumer_AndPausesWhenItsHostBeginsToStop()
    {
        var broker = new WorkQueueBroker();
        var refuses = true;
        var connections = new Mock<IRabbitMqConnectionFactory>();
        connections.Setup(factory => factory.CreateConnectionAsync(It.IsAny<CancellationToken>())).Returns((CancellationToken token)
            => Volatile.Read(ref refuses) ? Task.FromException<IRabbitMqConnection>(new IOException("ACCESS_REFUSED")) : broker.CreateConnectionAsync(token));
        using var lifetime = new DurableFlowContextTestSupport.StoppingHost();
        var states = new SubscriberStates();
        using var subscriber = new RabbitMqWorkerSubscriber(
            Options.Create(NewOptions()),
            Mock.Of<IAsyncResponseIngress>(),
            new LevelLogger().For<RabbitMqWorkerSubscriber>(),
            connections.Object,
            lifetime,
            states);

        await subscriber.StartAsync(CancellationToken.None);
        await KafkaTestData.WaitUntilAsync(() => states.All is [{ Condition: SubscriberCondition.Failing }], HangGuard);
        Volatile.Write(ref refuses, false);
        await KafkaTestData.WaitUntilAsync(() => states.All is [{ Condition: SubscriberCondition.Receiving }], HangGuard);
        Assert.Equal(1, broker.Consumers);

        broker.DropConnections();
        await KafkaTestData.WaitUntilAsync(() => broker.Consumers == 2 && states.All is [{ Condition: SubscriberCondition.Receiving }], HangGuard);
        lifetime.StopApplication();
        Assert.Equal(SubscriberCondition.Paused, Assert.Single(states.All).Condition);

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Empty(states.All);
    }

    [Fact]
    public async Task AJobFromBeforeTheStart_DoesNotRunWhileALaterServiceIsStillStarting()
    {
        // Should that service fail the process ends, in the middle of whatever was taken by then.
        var broker = new WorkQueueBroker();
        var later = new LaterService();
        var ran = NewSignal();
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(new Stage((_, _) => Task.CompletedTask, _ =>
        {
            ran.TrySetResult();
            return Task.CompletedTask;
        }));
        builder.Services.AddTransient<IStagedJob, StagedJob>();
        builder.Services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithRabbitMqTransport(UseWorkerNames);
        builder.Services.Replace(ServiceDescriptor.Singleton<IWorkerTransport>(provider
            => new RabbitMqWorkerTransport(provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(), broker)));
        foreach (var real in builder.Services.Where(service => service.ImplementationType == typeof(RabbitMqWorkerSubscriber) || service.ImplementationType == typeof(RabbitMqResponseIngressSubscriber)).ToArray())
            builder.Services.Remove(real);
        builder.Services.AddHostedService(provider => new RabbitMqWorkerSubscriber(
            provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(),
            provider.GetRequiredService<IAsyncResponseIngress>(),
            provider.GetRequiredService<ILogger<RabbitMqWorkerSubscriber>>(),
            broker,
            provider.GetRequiredService<IHostApplicationLifetime>(),
            provider.GetRequiredService<SubscriberStates>()));
        builder.Services.AddHostedService(_ => later);
        using var host = builder.Build();
        await host.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IStagedJob>(job => job.RunAsync("early"));

        var start = host.StartAsync();
        await later.Entered.Task.WaitAsync(HangGuard);
        var states = host.Services.GetRequiredService<SubscriberStates>();
        await KafkaTestData.WaitUntilAsync(() => states.All is [{ Condition: SubscriberCondition.Paused }], HangGuard); // it has come to the gate
        Assert.Equal((0, false), (broker.Consumers, ran.Task.IsCompleted));

        later.Release.TrySetResult();
        await start.WaitAsync(HangGuard);
        await ran.Task.WaitAsync(HangGuard);
        await host.StopAsync().WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- what the broker keeps over a restart

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EveryQueueAndExchangeThatIsDeclared_IsDurable(bool response)
    {
        var declared = new List<(string Name, bool Durable, bool AutoDelete)>();
        var channel = new Mock<IRabbitMqChannel>();
        channel
            .Setup(c => c.QueueDeclareAsync(It.IsAny<string>(), It.IsAny<bool>(), false, It.IsAny<bool>(), It.IsAny<IDictionary<string, object?>?>(), It.IsAny<CancellationToken>()))
            .Callback((string queue, bool durable, bool _, bool autoDelete, IDictionary<string, object?>? _, CancellationToken _) => declared.Add((queue, durable, autoDelete)))
            .Returns(Task.CompletedTask);
        channel
            .Setup(c => c.ExchangeDeclareAsync(It.IsAny<string>(), "direct", It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Callback((string exchange, string _, bool durable, bool autoDelete, CancellationToken _) => declared.Add((exchange, durable, autoDelete)))
            .Returns(Task.CompletedTask);
        var options = NewOptions();
        options.DeclareTopology = true;
        (options.DeadLetterExchange, options.DeadLetterQueue, options.ParkQueue) = ("dlx", "dead", "parked");

        await (response ? RabbitMqTopology.EnsureResponseAsync(channel.Object, options) : RabbitMqTopology.EnsureWorkerAsync(channel.Object, options));

        var own = response ? "response" : "worker";
        Assert.Equal(["dead", "dlx", "parked", $"{own}.ex", $"{own}.q"], declared.Select(item => item.Name).Order(StringComparer.Ordinal));
        Assert.All(declared, item => Assert.Equal((item.Name, true, false), item));
    }

    // ---------------------------------------------------------------- the client's channel

    [Fact]
    public async Task ARenewedWindow_IsAnotherRegistrationOfTheSameConsumer_AndTheOldOneIsCancelled()
    {
        var client = new ClientChannel();
        IRabbitMqChannel adapter = new RabbitMqChannelAdapter(client.Object);
        var handled = new ConcurrentQueue<RabbitMqDelivery>();
        var consumer = await adapter.BasicConsumeAsync("worker.q", delivery =>
        {
            delivery.Source!.Keep(delivery); // settled later
            handled.Enqueue(delivery);
            return Task.CompletedTask;
        });
        await client.DeliverAsync("tag-1", 1);
        await client.DeliverAsync("tag-1", 2);
        await KafkaTestData.WaitUntilAsync(() => handled.Count == 2, HangGuard);
        var pump = handled.First().Source!;
        Assert.Equal(2, pump.HeldInWindow);

        Assert.True(await adapter.RenewWindowAsync(1));

        // First the new registration, then the end of the old one: a queue that goes with its last consumer stays.
        Assert.Equal(["consume tag-1", "qos 1", "consume tag-2", "cancel tag-1"], client.Calls);
        Assert.False(consumer.Terminated.IsCompleted);
        Assert.Equal((0, false, true), (pump.HeldInWindow, pump.IsWindowFull(16), pump.IsWindowNarrow(16)));
        await client.DeliverAsync("tag-2", 3);
        await KafkaTestData.WaitUntilAsync(() => handled.Count == 3, HangGuard);
        Assert.Equal((1, 3L), (pump.HeldInWindow, pump.Received));
        Assert.True(pump.IsWindowFull(16));
        Assert.All(handled, delivery => Assert.False(delivery.CancellationToken.IsCancellationRequested));

        // The broker cancels the registration that is there: nothing of what the consumer holds has another copy.
        await client.CancelByBrokerAsync("tag-2");
        await consumer.Terminated.WaitAsync(HangGuard);
        Assert.All(handled, delivery => Assert.True(delivery.IsOnlyCopy));
    }

    [Fact]
    public async Task ADeliveryThatItsHandlerHasNotTakenNoteOf_IsHeld_AndSaidToBeOnItsWay()
    {
        // Until then nobody can tell whether it is going to run or only waits, and so whether waits have filled the window.
        var (arrived, takeNote, isNoted, end) = (NewSignal(), NewSignal(), NewSignal(), NewSignal());
        var pump = new RabbitMqDeliveryPump(async delivery =>
        {
            arrived.TrySetResult();
            await takeNote.Task;
            delivery.Source!.Keep(delivery);
            isNoted.TrySetResult();
            await end.Task;
        });

        pump.Enqueue(new RabbitMqDelivery("tag", 1, false, "worker.ex", "worker.rk", new BasicProperties(), "job"u8.ToArray(), pump.Revoked) { Source = pump });
        await arrived.Task.WaitAsync(HangGuard);
        Assert.Equal((1, true), (pump.Held, pump.IsHandingOver));
        takeNote.TrySetResult();
        await isNoted.Task.WaitAsync(HangGuard);
        Assert.Equal((1, false), (pump.Held, pump.IsHandingOver));
        end.TrySetResult();
        pump.Complete();
        await pump.Completion.WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AStop_CancelsTheRegistrationThatIsThere_AndNoWindowIsRenewedAfterIt()
    {
        var client = new ClientChannel { HoldConsume = NewSignal() };
        IRabbitMqChannel adapter = new RabbitMqChannelAdapter(client.Object);
        client.HoldConsume.SetResult();
        var consumer = await adapter.BasicConsumeAsync("worker.q", _ => Task.CompletedTask);
        client.HoldConsume = NewSignal();

        var renewing = adapter.RenewWindowAsync(16);
        var cancelling = adapter.BasicCancelAsync(consumer.ConsumerTag); // while the broker has not answered yet
        client.HoldConsume.SetResult();
        await Task.WhenAll(renewing, cancelling).WaitAsync(HangGuard);

        Assert.Equal(["consume tag-1", "qos 16", "consume tag-2", "cancel tag-1", "cancel tag-2"], client.Calls);
        await consumer.Terminated.WaitAsync(HangGuard);
        Assert.False(await adapter.RenewWindowAsync(16));
        Assert.Equal(5, client.Calls.Count);
    }

    [Fact]
    public async Task AWindowThatTheBrokerDoesNotRenew_EndsTheConsumer()
    {
        // The broker may register the consumer after the client has stopped waiting for that. Its deliveries would reach nobody.
        var client = new ClientChannel();
        IRabbitMqChannel adapter = new RabbitMqChannelAdapter(client.Object);
        var consumer = await adapter.BasicConsumeAsync("worker.q", _ => Task.CompletedTask);
        client.ConsumeFailure = new TimeoutException("no consume-ok");

        await Assert.ThrowsAsync<TimeoutException>(() => adapter.RenewWindowAsync(16));

        Assert.Contains("no consume-ok", await consumer.Terminated.WaitAsync(HangGuard), StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>The recommended set-up: five attempts, and a place for what has used them up. The queue of the fake broker counts returns.</summary>
    private static void WithFiveAttempts(RabbitMqAsyncResponseOptions options)
    {
        options.WorkerSubscriber.MaxDeliveryAttempts = 5;
        options.DeadLetterExchange = "dlx";
        options.DeadLetterQueue = "dead";
    }

    private static void UseWorkerNames(RabbitMqAsyncResponseOptions options)
    {
        var names = NewOptions();
        (options.WorkerExchange, options.WorkerQueue, options.WorkerRoutingKey) = (names.WorkerExchange, names.WorkerQueue, names.WorkerRoutingKey);
        (options.ResponseExchange, options.ResponseQueue, options.ResponseRoutingKey) = (names.ResponseExchange, names.ResponseQueue, names.ResponseRoutingKey);
        (options.SubscriberRetryBaseDelay, options.SubscriberRetryMaxDelay, options.DeclareTopology) = (names.SubscriberRetryBaseDelay, names.SubscriberRetryMaxDelay, false);
    }

    private static Dictionary<string, object?> Copy(long runs, long attempts) => new() { ["AR-Earlier-Runs"] = runs, ["AR-Earlier-Deliveries"] = attempts };

    /// <summary>
    /// What a message carries that <paramref name="queue"/> has rejected <paramref name="count"/> times and that has come back.
    /// </summary>
    private static Dictionary<string, object?> DeadLettered(string queue, long count) => new()
    {
        ["x-death"] = new List<object?> { new Dictionary<string, object?> { ["queue"] = Encoding.UTF8.GetBytes(queue), ["reason"] = "rejected"u8.ToArray(), ["count"] = count } }
    };

    private static bool IsCopy((string Exchange, string RoutingKey, BasicProperties Properties, string Body) publish) => publish.Properties.Headers?.ContainsKey("AR-Earlier-Runs") == true;

    private static bool IsRejected(string entry) => entry.StartsWith("reject:", StringComparison.Ordinal);

    private static int Count(World world, string verb) => world.Broker.Events.Count(entry => entry.StartsWith(verb + ":", StringComparison.Ordinal));

    /// <summary>
    /// What a run does that takes so long that a copy takes the place of its wake-up. When it goes on, that copy waits for it.
    /// </summary>
    private static async Task RunUntilACopyWaitsAsync(WorkQueueBroker broker, RabbitMqAsyncResponseOptions options, int run)
    {
        int CountReplaced() => broker.Events.Count(entry => entry == "ack:wake-up");
        var slot = DeliverySlot.Current!;
        var replaced = CountReplaced();
        options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
        slot.Leave();
        await KafkaTestData.WaitUntilAsync(() => CountReplaced() > replaced, HangGuard);
        broker.Send($"next-{run}");
        await broker.WaitForAsync($"ack:next-{run}");
        await slot.ReturnAsync(CancellationToken.None);
    }

    /// <summary>What a recovery callback does with its place while it waits for another response.</summary>
    private static async Task WaitInACallbackAsync(string response, Task until)
    {
        var callback = RecoveryCallbackScope.Enter(null!, null, response, new ReflectionInvocationDto { ServiceInterfaceFullName = "Svc", MethodName = "GoOn", Params = [] });
        callback.BeginWait("another");
        await until;
        await callback.EndWaitAsync();
        await callback.EndAsync();
    }

    /// <summary>What the flow engine does with its place while a flow waits.</summary>
    private static async Task WaitForAsync(Task until)
    {
        var slot = DeliverySlot.Current!;
        slot.Leave();
        await until;
        await slot.ReturnAsync(CancellationToken.None);
    }

    private static async Task PassUntilAsync(VirtualTimeProvider clock, Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(2 * HangGuard);
        while (!condition())
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(5, guard.Token);
        }
    }

    private static Func<IDurableFlowContext, string, Task> WaitForApproval(World world)
        => (flow, _) => flow.AwaitStepAsync<Approval>("approval", id =>
        {
            world.Requests.Enqueue(id);
            return Task.CompletedTask;
        });

    /// <summary>What outlives every process: the broker, the ledgers of the flows, and the time that all of them go by.</summary>
    private sealed class World
    {
        private readonly ConcurrentDictionary<string, (Process Holder, DateTimeOffset At)> _heartbeats = new();

        public World() => Ledgers = new InMemoryFlowStateStore(Clock);

        public WorkQueueBroker Broker { get; init; } = new();
        public VirtualTimeProvider Clock { get; } = new();
        public InMemoryFlowStateStore Ledgers { get; }

        /// <summary>The correlation ids of the requests that were sent.</summary>
        public ConcurrentQueue<string> Requests { get; } = new();

        public void Beat(string flow, Process holder) => _heartbeats[flow] = (holder, Clock.GetUtcNow());
        public void EndBeating(string flow) => _heartbeats.TryRemove(flow, out _);

        /// <summary>
        /// Time passes. Not ahead of a living process that has yet to renew a lease: on a slow machine that would look dead. But
        /// where such a machine has set the timer for that a few steps late, time has to go on for it to come. So the clock stands
        /// for good only once a third of the lease is all that is left.
        /// </summary>
        public async Task PassAsync(TimeSpan step)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            for (var looks = 0; looks < 50 && IsARenewalLate(TimeSpan.FromSeconds(20)); looks++)
                await Task.Delay(1, guard.Token);
            while (IsARenewalLate(TimeSpan.FromSeconds(40)))
                await Task.Delay(1, guard.Token);
            Clock.Advance(step);
            await Task.Delay(5);
        }

        /// <summary>Whether the last renewal of a lease that somebody alive holds was longer ago than that. They come every 20 s.</summary>
        private bool IsARenewalLate(TimeSpan ago) => _heartbeats.Values.Any(beat => !beat.Holder.IsDead && Clock.GetUtcNow() - beat.At > ago);

        /// <summary>
        /// Lets time pass until <paramref name="condition"/> holds; <paramref name="failure"/> says what there is when it does not, after
        /// many steps and, for a slow machine, enough real time as well.
        /// </summary>
        public async Task RunAsync(Func<bool> condition, Func<string> failure, TimeSpan? step = null, Func<Task>? meanwhile = null)
        {
            var began = Stopwatch.GetTimestamp();
            for (var passed = 0; !condition() && (passed < 400 || Stopwatch.GetElapsedTime(began) < HangGuard); passed++)
            {
                if (meanwhile is not null)
                    await meanwhile();
                await PassAsync(step ?? TimeSpan.FromSeconds(1));
            }

            Assert.True(condition(), failure());
        }
    }

    /// <summary>What the flows and jobs of one process do.</summary>
    public sealed class Stage(Func<IDurableFlowContext, string, Task> flow, Func<string, Task> job)
    {
        public Func<IDurableFlowContext, string, Task> Flow { get; } = flow;
        public Func<string, Task> Job { get; } = job;
    }

    public sealed class StagedFlow(Stage stage) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => stage.Flow(flow, input);
    }

    public interface IStagedJob
    {
        Task RunAsync(string job);
    }

    public sealed class StagedJob(Stage stage) : IStagedJob
    {
        public Task RunAsync(string job) => stage.Job(job);
    }

    /// <summary>
    /// One process with the real flow engine and worker subscriber. When it dies the broker sees its connections close, and nothing that
    /// it still does arrives anywhere.
    /// </summary>
    private sealed class Process : IRabbitMqConnectionFactory, IDurableFlowExecutionObserver, IAsyncDisposable
    {
        private readonly World _world;
        private readonly ConcurrentQueue<IRabbitMqConnection> _connections = new();
        private readonly DurableFlowContextTestSupport.StoppingHost _lifetime = new();
        private readonly ServiceProvider _services;
        private readonly RabbitMqWorkerSubscriber _subscriber;
        private readonly ConcurrentDictionary<string, bool> _ended = new();
        private volatile bool _isDead;
        private int _waits;

        public Process(
            World world,
            Func<IDurableFlowContext, string, Task> flow,
            Func<string, Task>? job = null,
            Action<RabbitMqAsyncResponseOptions>? configure = null,
            LevelLogger? logger = null,
            SubscriberStates? states = null)
        {
            _world = world;
            Store = new MortalStore(world, this);
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<TimeProvider>(world.Clock);
            services.AddSingleton<IHostApplicationLifetime>(_lifetime);
            services.AddSingleton<IDurableFlowExecutionObserver>(this);
            services.AddSingleton(new Stage(flow, job ?? (static _ => Task.CompletedTask)));
            services.AddTransient<IStagedJob, StagedJob>();
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithRabbitMqTransport(options =>
                {
                    UseWorkerNames(options);
                    options.BrokerConsumerTimeout = TimeSpan.FromSeconds(40); // looked at every four seconds of the clock, and by the time of day not over yet
                    options.WorkerSubscriber.BackgroundDrainTimeout = TimeSpan.FromSeconds(5);
                    configure?.Invoke(options);
                })
                .WithInMemoryDurableFlows()
                .WithDurableFlow<StagedFlow, string>();
            services.Replace(ServiceDescriptor.Singleton<IWorkerTransport>(provider => new RabbitMqWorkerTransport(provider.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(), this)));
            services.Replace(ServiceDescriptor.Singleton<IFlowStateStore>(Store));
            _services = services.BuildServiceProvider();
            Options = _services.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>().Value;
            _subscriber = new RabbitMqWorkerSubscriber(
                _services.GetRequiredService<IOptions<RabbitMqAsyncResponseOptions>>(),
                _services.GetRequiredService<IAsyncResponseIngress>(),
                (logger ?? new LevelLogger()).For<RabbitMqWorkerSubscriber>(),
                this,
                _lifetime,
                states)
            {
                Clock = world.Clock
            };
        }

        private MortalStore Store { get; }
        public RabbitMqAsyncResponseOptions Options { get; }
        public bool IsDead => _isDead;

        /// <summary>How often a step has begun to wait here.</summary>
        public int Waits => Volatile.Read(ref _waits);

        /// <summary>How many flows have ended here. (Another wake-up of one that has ended says so again.)</summary>
        public int Ended => _ended.Count;

        /// <summary>A wake-up here has found the lease of its flow taken.</summary>
        public bool HasLookedAtTheLease => Store.Looks > 0;

        /// <summary>Completes when the broker has its consumer: what another process loses from then on can come here.</summary>
        public async Task ConsumeAsync()
        {
            var consumers = _world.Broker.Consumers;
            await _subscriber.StartAsync(CancellationToken.None);
            await KafkaTestData.WaitUntilAsync(() => _world.Broker.Consumers > consumers, HangGuard);
        }

        public Task<string> StartFlowAsync() => _services.GetRequiredService<IDurableFlows>().StartAsync<StagedFlow, string>("input");

        public Task EnqueueAsync(string job) => _services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IStagedJob>(target => target.RunAsync(job));

        public Task AnswerAsync(string correlationId) => _services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Approval { Granted = true }, correlationId);

        /// <summary>The run has taken so long that a copy takes the place of its wake-up, and waits for the run where that goes on.</summary>
        public async Task HaveTheWakeUpReplacedAsync()
        {
            var (acknowledged, timeout) = (Count(_world, "ack"), Options.BrokerConsumerTimeout);
            Options.BrokerConsumerTimeout = TimeSpan.FromTicks(1);
            await _world.RunAsync(() => Count(_world, "ack") > acknowledged, () => "the wake-up was not replaced");
            Options.BrokerConsumerTimeout = timeout;
            await KafkaTestData.WaitUntilAsync(() => _world.Broker.Unsettled == 1, HangGuard);
        }

        public async Task LoseConnectionsAsync()
        {
            while (_connections.TryDequeue(out var connection))
                await connection.CloseAsync(TimeSpan.Zero);
        }

        public async Task DieAsync()
        {
            _isDead = true;
            await LoseConnectionsAsync();
        }

        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            if (_isDead)
                await Task.Delay(Timeout.Infinite, cancellationToken);
            var connection = await _world.Broker.CreateConnectionAsync(cancellationToken);
            _connections.Enqueue(connection);
            return connection;
        }

        ValueTask IDurableFlowExecutionObserver.OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            Interlocked.Increment(ref _waits);
            return default;
        }

        ValueTask IDurableFlowExecutionObserver.OnRunFinishedAsync(DurableFlowRunEvent run)
        {
            _ended[run.FlowId] = true;
            return default;
        }

        public async ValueTask DisposeAsync()
        {
            _lifetime.StopApplication();
            await _subscriber.StopAsync(CancellationToken.None).WaitAsync(2 * HangGuard);
            await _services.DisposeAsync();
        }
    }

    /// <summary>The flow store as one process sees it: once that has died, none of its calls comes back.</summary>
    private sealed class MortalStore(World world, Process process) : DurableFlowContextTestSupport.DelegatingFlowStateStore(world.Ledgers)
    {
        private int _looks;

        public int Looks => Volatile.Read(ref _looks);

        public override Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => process.IsDead ? Never<bool>() : base.TryCreateAsync(flowId, state, ttl, cancellationToken);

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => process.IsDead ? Never<FlowState?>() : base.LoadAsync(flowId, cancellationToken);

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
            => process.IsDead ? Never<FlowState?>() : base.LoadCurrentAsync(flowId, cancellationToken);

        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => process.IsDead ? Never<bool>() : base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

        public override async Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => await (process.IsDead ? Never<bool>() : BeatsAsync(flowId, base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken)));

        public override async Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => await (process.IsDead ? Never<bool>() : BeatsAsync(flowId, base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken)));

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        {
            if (process.IsDead)
                return Never<bool>();

            world.EndBeating(flowId);
            return base.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
        }

        public override Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (process.IsDead)
                return Never<FlowLeaseObservation?>();

            Interlocked.Increment(ref _looks);
            return base.ObserveLeaseAsync(flowId, cancellationToken);
        }

        private async Task<bool> BeatsAsync(string flowId, Task<bool> call)
        {
            if (!await call)
                return false;

            world.Beat(flowId, process);
            return true;
        }

        private static Task<T> Never<T>() => new TaskCompletionSource<T>().Task;
    }

    /// <summary>A hosted service whose start takes until it is released.</summary>
    private sealed class LaterService : IHostedService
    {
        public TaskCompletionSource Entered { get; } = NewSignal();
        public TaskCompletionSource Release { get; } = NewSignal();

        public Task StartAsync(CancellationToken cancellationToken)
        {
            Entered.TrySetResult();
            return Release.Task;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>
    /// The dead letters that this test has caused. The instrument is one for the process, and other tests run beside this one: what is
    /// counted here is counted in the context of the test, which goes along with everything it starts.
    /// </summary>
    internal sealed class DeadLetterCount : IDisposable
    {
        private static readonly AsyncLocal<DeadLetterCount?> _current = new();

        private readonly ConcurrentQueue<string?> _roles = new();
        private readonly MeterListener _listener = new();

        public DeadLetterCount()
        {
            _current.Value = this;
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (_current.Value != this)
                    return;

                string? transport = null, role = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == "transport")
                        transport = tag.Value as string;
                    if (tag.Key == "role")
                        role = tag.Value as string;
                }

                Assert.Equal("rabbitmq", transport);
                for (var i = 0; i < value; i++)
                    _roles.Enqueue(role);
            });
            _listener.Start();
        }

        /// <summary>The role of the subscriber, once for each dead letter.</summary>
        public string?[] Roles => [.. _roles];

        public void Dispose()
        {
            _listener.Dispose();
            _current.Value = null;
        }
    }

    /// <summary>The way to the broker, which can be interrupted.</summary>
    private sealed class Network(IRabbitMqConnectionFactory broker) : IRabbitMqConnectionFactory
    {
        /// <summary>What every new connection waits for.</summary>
        public Task IsUp { get; set; } = Task.CompletedTask;

        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            await IsUp.WaitAsync(cancellationToken);
            return await broker.CreateConnectionAsync(cancellationToken);
        }
    }

    /// <summary>The client's channel as far as the adapter's consumer needs it. The tags it gives are <c>tag-1</c>, <c>tag-2</c> and so on.</summary>
    private sealed class ClientChannel
    {
        private readonly Mock<IChannel> _channel = new();
        private AsyncEventingBasicConsumer? _consumer;
        private int _tags;

        public ClientChannel()
        {
            _channel.SetupGet(channel => channel.IsOpen).Returns(true);
            _channel
                .Setup(channel => channel.BasicQosAsync(0, It.IsAny<ushort>(), false, It.IsAny<CancellationToken>()))
                .Returns((uint _, ushort count, bool _, CancellationToken _) =>
                {
                    Calls.Enqueue($"qos {count}");
                    return Task.CompletedTask;
                });
            _channel
                .Setup(channel => channel.BasicConsumeAsync("worker.q", false, "", false, false, null, It.IsAny<IAsyncBasicConsumer>(), It.IsAny<CancellationToken>()))
                .Returns(async (string _, bool _, string _, bool _, bool _, IDictionary<string, object?>? _, IAsyncBasicConsumer consumer, CancellationToken _) =>
                {
                    var tag = $"tag-{Interlocked.Increment(ref _tags)}";
                    if (HoldConsume is { } held)
                        await held.Task;
                    if (ConsumeFailure is { } failure)
                        throw failure;

                    Calls.Enqueue($"consume {tag}");
                    _consumer = Assert.IsType<AsyncEventingBasicConsumer>(consumer);
                    await consumer.HandleBasicConsumeOkAsync(tag);
                    return tag;
                });
            _channel
                .Setup(channel => channel.BasicCancelAsync(It.IsAny<string>(), false, It.IsAny<CancellationToken>()))
                .Returns(async (string tag, bool _, CancellationToken _) =>
                {
                    Calls.Enqueue($"cancel {tag}");
                    await _consumer!.HandleBasicCancelOkAsync(tag);
                });
        }

        public IChannel Object => _channel.Object;
        public ConcurrentQueue<string> Calls { get; } = new();
        public TaskCompletionSource? HoldConsume { get; set; }
        public Exception? ConsumeFailure { get; set; }

        public Task DeliverAsync(string tag, ulong deliveryTag)
            => _consumer!.HandleBasicDeliverAsync(tag, deliveryTag, false, "worker.ex", "worker.rk", new BasicProperties(), Encoding.UTF8.GetBytes($"m{deliveryTag}"));

        public Task CancelByBrokerAsync(string tag) => _consumer!.HandleBasicCancelAsync(tag);
    }
}
