using System.Collections.Concurrent;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// A run and its place among the jobs of its subscriber, for every way a wait can end: flow code goes on only in
/// its turn, and what merely ends the delivery does not wait for one.
/// </summary>
public sealed class Round70FlowWaitSlotTests
{
    private const string FlowId = "r70-waiting";

    /// <summary>What an observer notes.</summary>
    private const string StepCompleted = "step completed";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>How long a wait may go on for its answer once the host has begun to stop.</summary>
    private static readonly TimeSpan Grace = TimeSpan.FromSeconds(5);

    /// <summary>How long a run waits for its turn.</summary>
    private static readonly TimeSpan TurnLimit = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The job that is running when the host stops may take until the end of the stop. The wake-up of the run that
    /// waits is out long before, and its delivery acknowledged.
    /// </summary>
    [Fact]
    public async Task AHostStop_HandsTheWaitOver_WhileAnotherJobHasThePlace()
    {
        await using var world = new World(static (flow, world) => flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        world.Host.StopApplication();
        world.Clock.Advance(Grace);

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(1, world.Broker.Count);
        Assert.False(other.HasEnded);
        await world.EndAsync(other);
    }

    /// <summary>
    /// The answer is stored, or the timer due, and the run waits for its turn behind a job that takes its time. Any
    /// number of runs may wait like that. Going on without a turn once the host stops, they would all run at once,
    /// beside that job, on a host that is about to end. So the next process goes on with them.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task AHostStop_HandsARunOver_WhoseTurnHasNotCome(string waitsFor)
    {
        await using var world = new World(async (flow, world) =>
        {
            await WaitAsync(flow, world);
            world.Seen.Enqueue("flow went on");
        });
        await world.DeliverAsync().WaitAsync(Guard);
        if (waitsFor == "a timer")
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await EndTheWaitAsync();

        world.Host.StopApplication();

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(1, world.Broker.Count);
        Assert.DoesNotContain("flow went on", world.Seen);
        Assert.False(other.HasEnded);
        Assert.Equal(FlowRunStatus.Running, (await world.LedgerAsync()).Status);
        await world.EndAsync(other);

        Task WaitAsync(IDurableFlowContext flow, World world) => waitsFor == "a timer"
            ? flow.DelayAsync("wait", TimeSpan.FromSeconds(5))
            : flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync);

        async Task EndTheWaitAsync()
        {
            if (waitsFor == "a timer")
            {
                world.Clock.Advance(TimeSpan.FromSeconds(5));
                return;
            }

            await world.AnswerAsync(await world.Asked.WaitAsync(Guard));
            await Eventually(async () => (await world.LedgerAsync()).Steps!["wait"].Completed);
        }
    }

    /// <summary>
    /// The answer is stored, or the timer due, and the job that has the place takes hours. The run is not kept here for
    /// that long: a fresh wake-up goes to whichever replica has a place, and nothing of this execution is left to
    /// hold the run, or whatever flow code holds.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task ARunWhoseTurnDoesNotCome_IsHandedOver(string waitsFor)
    {
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await (waitsFor == "a timer"
                    ? flow.DelayAsync("wait", TimeSpan.FromSeconds(5))
                    : flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync));
                world.Seen.Enqueue("flow went on");
            }
            finally
            {
                world.Seen.Enqueue("flow let go");
            }
        });
        await world.DeliverAsync().WaitAsync(Guard);
        if (waitsFor == "a timer")
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        if (waitsFor == "a timer")
            world.Clock.Advance(TimeSpan.FromSeconds(5));
        else
            await world.AnswerAndStoreAsync("wait");

        await world.TurnsLimitAsync(world.Ended);

        await world.Ended;
        Assert.Equal(1, world.Broker.Count);
        Assert.Equal(["flow let go"], world.SeenByJobs);
        Assert.False(other.HasEnded);
        Assert.True(await world.Store.TryAcquireLeaseAsync(FlowId, "another-replica", TimeSpan.FromMinutes(1)), "the run is still held here");
        Assert.Contains("'wait'", Assert.Single(world.Log.Messages, static message => message.Contains("for 00:05:", StringComparison.Ordinal)), StringComparison.Ordinal);

        // Whoever takes the wake-up goes on from there.
        await world.Store.ReleaseLeaseAsync(FlowId, "another-replica");
        await world.EndAsync(other);
        await world.WakeUp().WaitAsync(Guard);
        Assert.Equal(["flow let go", "other job ended", "flow went on", "flow let go"], world.SeenByJobs);
    }

    /// <summary>
    /// Two runs of a flow that holds a lock across an awaited step. The second one blocks on it in the only place, and
    /// the first one, whose answer is there, needs that place to let the lock go. Neither may stay like that.
    /// </summary>
    [Fact]
    public async Task ALockHeldAcrossAWait_DoesNotStopTheQueueForGood()
    {
        using var one = new SemaphoreSlim(1);
        var asked = new ConcurrentDictionary<string, string>();
        await using var world = new World(async (flow, _) =>
        {
            await one.WaitAsync();
            try
            {
                await flow.AwaitStepAsync<OperationResult>("import", id =>
                {
                    asked[flow.FlowId] = id;
                    return Task.CompletedTask;
                });
            }
            finally
            {
                one.Release();
            }
        });
        await world.CreateAsync("first");
        await world.CreateAsync("second");

        var first = world.WakeUp("first");
        await Eventually(() => Task.FromResult(asked.ContainsKey("first")));
        var second = world.WakeUp("second");
        await world.AnswerAndStoreAsync("import", "first", asked["first"]);
        await world.TurnsLimitAsync(first);
        await first;

        // The lock is free: the second one asks, and waits. The first one's wake-up comes back and blocks in its turn.
        await Eventually(() => Task.FromResult(asked.ContainsKey("second")));
        first = world.WakeUp("first");
        await world.AnswerAndStoreAsync("import", "second", asked["second"]);
        await world.TurnsLimitAsync(second);
        await second;

        await first.WaitAsync(Guard);
        await world.WakeUp("second").WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync("first")).Status);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync("second")).Status);
    }

    /// <summary>
    /// A step that has failed is no wait to be taken up again: a replay would send its request once more. So flow code
    /// hears of the failure after the same time, beside the job that is running, and somebody is told of that.
    /// </summary>
    [Fact]
    public async Task AFailedStepWhoseTurnDoesNotCome_GoesOnWithoutIt()
    {
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromMinutes(1));
            }
            catch (TimeoutException ex)
            {
                world.Seen.Enqueue("flow code hears of it");
                throw new DurableFlowFailedException("nobody has answered", ex);
            }
        });
        world.BeforeGoingOn = () =>
        {
            world.Seen.Enqueue("the delivery counts again");
            return Task.FromException(new IOException("the transport's to report"));
        };
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Clock.Advance(TimeSpan.FromMinutes(1));
        await Eventually(async () => (await world.LedgerAsync()).Steps!["ask"].Faulted);

        await world.TurnsLimitAsync(world.Ended);

        // Before it does: that code may end the process, and a delivery that is no attempt would never come to a limit.
        Assert.Equal(["the delivery counts again", "flow code hears of it"], world.Seen);

        await world.Ended;
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Failed, "nobody has answered"), (ledger.Status, ledger.LastMessage));
        Assert.False(other.HasEnded);
        Assert.Contains("'ask'", Assert.Single(world.Log.Messages, static message => message.Contains("without its turn", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    /// <summary>
    /// After that the run has no place until it has waited again. A short timer in the trigger of its next step is no such
    /// wait, and the run must not be taken for one whose turn has not come: it cannot be handed over from inside a trigger.
    /// </summary>
    [Fact]
    public async Task AFlowThatWentOnWithoutItsTurn_MayPauseInItsNextTrigger()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await Assert.ThrowsAsync<TimeoutException>(() => flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromMinutes(1)));
            await flow.AwaitStepAsync<OperationResult>("ask another", async _ =>
            {
                await flow.DelayAsync("pause", TimeSpan.FromSeconds(2));
                world.Seen.Enqueue("request sent");
            }, timeout: TimeSpan.FromDays(1));
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Clock.Advance(TimeSpan.FromMinutes(1));
        await Eventually(async () => (await world.LedgerAsync()).Steps!["ask"].Faulted);

        await world.PassTimeUntilAsync(() => world.Ended.IsCompleted || world.Seen.Contains("request sent"));

        Assert.False(world.Ended.IsCompleted, "the attempt has failed over the timer in the trigger");
        Assert.False(other.HasEnded);
        Assert.Equal(0, world.Broker.Count);
        await world.EndAsync(other);
    }

    /// <summary>
    /// The flow has limited its wait and returns, and the step it has left has its answer meanwhile, and waits for its
    /// turn. Nothing goes on that would need one: the run ends now, and not when the other job does.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task AFlowThatReturns_DoesNotWaitForTheTurnOfAStepItHasLeft(string waitsFor)
    {
        var timeIsUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var world = new World(async (flow, world) => await Task.WhenAny(
            timeIsUp.Task,
            waitsFor == "a timer"
                ? flow.DelayAsync("wait", TimeSpan.FromSeconds(5))
                : flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync)));
        await world.DeliverAsync().WaitAsync(Guard);
        if (waitsFor == "a timer")
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        if (waitsFor == "a timer")
            world.Clock.Advance(TimeSpan.FromSeconds(5));
        else
            await world.AnswerAndStoreAsync("wait");
        await world.WaitsForItsTurnAsync();

        timeIsUp.SetResult();

        await world.Ended.WaitAsync(Guard);
        Assert.False(other.HasEnded);
        Assert.Equal(0, world.Broker.Count);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
        await world.EndAsync(other);
    }

    /// <summary>
    /// The broker takes no wake-up at that moment. This is a failed attempt like any other: read as the stop of the host,
    /// it would make some subscribers stop for good.
    /// </summary>
    [Fact]
    public async Task AHandOverThatFails_IsAnOrdinaryFailure()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync);
            world.Seen.Enqueue("flow went on");
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.AnswerAndStoreAsync("ask");
        var outage = new IOException("the broker is down");
        world.Broker.FailPublishesWith = outage;

        await world.TurnsLimitAsync(world.Ended);

        Assert.Same(outage, await Record.ExceptionAsync(() => world.Ended));
        Assert.DoesNotContain("flow went on", world.Seen);
        world.Broker.FailPublishesWith = null;
        await world.EndAsync(other);
        await world.WakeUp().WaitAsync(Guard);
        Assert.Contains("flow went on", world.Seen);
    }

    /// <summary>
    /// Someone sets the run aside while it waits for its turn: an operator who sees a run that does not move, or a
    /// failure reported for it. Its lease does not know, and what the flow does next must not happen any more.
    /// </summary>
    [Theory]
    [InlineData(FlowRunStatus.Suspended, false)]
    [InlineData(FlowRunStatus.Failed, false)]
    [InlineData(FlowRunStatus.Suspended, true)]
    public async Task ARunSetAsideWhileItWaitsForItsTurn_DoesNotGoOn(FlowRunStatus status, bool stepFails)
    {
        await using var world = new World(ShipOnceAnsweredAsync);
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.EndTheWaitAsync("ask", stepFails);
        await world.WaitsForItsTurnAsync();

        Assert.True(await FlowStateConcurrency.MutateAsync(world.Store.Ledgers, FlowId, TimeSpan.FromDays(60), world.Clock, state =>
        {
            state.Status = status;
            return true;
        }));
        await world.EndAsync(other);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => world.Ended.WaitAsync(Guard));
        Assert.DoesNotContain("shipped", world.Seen);
        Assert.Equal(status, (await world.LedgerAsync()).Status);
        Assert.Equal(stepFails ? 0 : 1, world.Seen.Count(static entry => entry == StepCompleted));
    }

    /// <summary>
    /// The turn has come, and the flow store does not say whether the run is still this execution's. While it is away the next
    /// step waits for that, and the place is for others. When it answers with a failure of another kind, the step is left to
    /// the next delivery. Not so after a failed step: flow code has to hear of that, since a replay would send
    /// the request again, and it goes on from there as it would without the wait for a turn. What it does then is stored
    /// once the store is back.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task ARunThatCannotAskAfterItsTurn_DoesNotGoOnUnasked(bool stepFails, bool isOutage)
    {
        await using var world = new World(ShipOnceAnsweredAsync);
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.EndTheWaitAsync("ask", stepFails);
        await world.WaitsForItsTurnAsync();

        if (!isOutage)
            world.Store.DownWith = static () => new InvalidOperationException("no such column");
        world.Store.Down = true;
        other.End(); // the run gets the place

        if (stepFails)
        {
            await Eventually(() => Task.FromResult(world.Seen.Contains("shipped")));
            Assert.Contains("step failed", world.Seen);
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(1));
            world.Store.Down = false;
            world.Clock.Advance(TimeSpan.FromSeconds(1));
            await world.Ended.WaitAsync(Guard);
            Assert.True((await world.LedgerAsync()).Steps!["ship"].Completed);
            await world.EndAsync(other);
            return;
        }

        if (isOutage)
        {
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(1));
            var third = world.StartAnotherJob();
            await third.Runs.WaitAsync(Guard);
            Assert.DoesNotContain("shipped", world.Seen);
            third.End();
            await world.EndAsync(third);
            world.Store.Down = false;
            world.Clock.Advance(TimeSpan.FromSeconds(1));
            await world.Ended.WaitAsync(Guard);
            Assert.Contains("shipped", world.Seen);
            await world.EndAsync(other);
            return;
        }

        Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => world.Ended.WaitAsync(Guard)));
        Assert.DoesNotContain("shipped", world.Seen);
        await world.EndAsync(other);
        world.Store.Down = false;
        await world.WakeUp().WaitAsync(Guard);
        Assert.Contains("shipped", world.Seen);
    }

    /// <summary>
    /// The host stops while the run waits for its store after its turn. Nothing has failed, whatever flow code makes of it, so
    /// the delivery is handed back and costs no attempt. A step around the wait is not completed either: it has not got what it
    /// asked for.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatCannotAskAfterItsTurn_IsHandedBack_WhenTheHostStops(bool waitsInsideAStep)
    {
        await using var world = new World(async (flow, world) =>
        {
            if (waitsInsideAStep)
            {
                await flow.StepAsync("order", async () =>
                {
                    try
                    {
                        await ShipOnceAnsweredAsync(flow, world);
                    }
                    catch (Exception)
                    {
                        world.Store.Down = false;
                    }
                });
                return;
            }

            try
            {
                await ShipOnceAnsweredAsync(flow, world);
            }
            catch (Exception ex)
            {
                throw new InvalidOperationException("the order has failed", ex);
            }
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.EndTheWaitAsync("ask", timesOut: false);
        await world.WaitsForItsTurnAsync();
        world.Store.Down = true;
        other.End(); // the run gets the place
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(1)); // and waits for the store

        world.Host.StopApplication();

        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => world.Ended.WaitAsync(Guard)));
        Assert.DoesNotContain("shipped", world.Seen);
        var steps = (await world.LedgerAsync()).Steps!;
        Assert.True(steps["ask"].Completed);
        Assert.False(steps.GetValueOrDefault("order") is { Completed: true }, "the step around the wait counts as done, although its work is not");
    }

    private static async Task ShipOnceAnsweredAsync(IDurableFlowContext flow, World world)
    {
        try
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromMinutes(1));
        }
        catch (TimeoutException)
        {
            world.Seen.Enqueue("step failed");
        }

        await flow.StepAsync("ship", () =>
        {
            world.Seen.Enqueue("shipped");
            return Task.CompletedTask;
        });
    }

    /// <summary>
    /// The process has ended while the run was waiting in it, and the broker counts that. A run that only takes its wait
    /// up again goes on under a fresh message, with a count of its own: as many processes may end as like, and it never
    /// comes to the limit on attempts.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task AWaitThatAnEarlierExecutionBegan_GoesOnUnderAFreshMessage(string waitsFor)
    {
        await using var world = new World(LongWait(waitsFor));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.EndTheProcessAsync();

        await world.WakeUp(redelivered: true).WaitAsync(Guard);

        Assert.Equal((1, 1), (world.Broker.Count, world.Waits));
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Running, false), (ledger.Status, ledger.Steps!["wait"].Completed));
        Assert.True(await world.Store.TryAcquireLeaseAsync(FlowId, "another-replica", TimeSpan.FromMinutes(1)), "the run is still held here");
        await world.Store.ReleaseLeaseAsync(FlowId, "another-replica");

        // The fresh message waits, and nothing is sent again.
        var fresh = world.WakeUp();
        await Eventually(() => Task.FromResult(world.Waits == 2));
        await EndLongWaitAsync(world, waitsFor);
        await fresh.WaitAsync(Guard);
        Assert.Equal((1, 1), (world.Broker.Count, world.SeenByJobs.Count(static entry => entry == "flow went on")));
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// A wait that begins under a redelivery stays with it. A step that times out every time would never come to the limit
    /// on attempts otherwise.
    /// </summary>
    [Fact]
    public async Task AWaitThatBeginsUnderARedelivery_StaysWithIt()
    {
        var requests = 0;
        await using var world = new World((flow, _) => flow.AwaitStepAsync<OperationResult>("ask", _ =>
        {
            Interlocked.Increment(ref requests);
            return Task.CompletedTask;
        }, timeout: TimeSpan.FromMinutes(1)));
        await world.CreateAsync(FlowId);

        for (var delivery = 1; delivery <= 3; delivery++)
        {
            var ended = world.WakeUp(redelivered: true);
            await Eventually(() => Task.FromResult(world.Waits == delivery));
            world.Clock.Advance(TimeSpan.FromMinutes(1));
            await Assert.ThrowsAsync<TimeoutException>(() => ended.EndsAsync());
        }

        Assert.Equal((0, 3), (world.Broker.Count, requests));
    }

    /// <summary>
    /// Flow code takes a wait up again that this very execution began, after it has given it up by a token of its own. The
    /// run has asked for nothing before that delivery, so its message stays the same.
    /// </summary>
    [Fact]
    public async Task AWaitThatThisExecutionBegan_StaysWithItsDelivery()
    {
        using var patience = new CancellationTokenSource();
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, cancellationToken: patience.Token);
            }
            catch (OperationCanceledException)
            {
                await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync);
            }
        });
        await world.CreateAsync(FlowId);

        var delivery = world.WakeUp(redelivered: true);
        await Eventually(() => Task.FromResult(world.Waits == 1));
        await patience.CancelAsync();
        await Eventually(() => Task.FromResult(world.Waits == 2));
        await world.AnswerAsync(await world.Asked.WaitAsync(Guard));

        await delivery.WaitAsync(Guard);
        Assert.Equal(0, world.Broker.Count);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// An attempt that fails while the run waits is one of its own, however often the wait is taken up again: the ledger
    /// counts it, and after five the run keeps its message and comes to the limit.
    /// </summary>
    [Theory]
    [InlineData("an observer")]
    [InlineData("a token")]
    [InlineData("a limit")]
    [InlineData("a limit on a timer")]
    [InlineData("a predicate that waits")]
    public async Task AnAttemptThatFailsWhileItWaits_Counts_AndTheFifthKeepsItsMessage(string failsBy)
    {
        await using var world = new World(FailingWait(failsBy));
        if (failsBy == "an observer")
            world.OnStepWaiting = static _ => throw new IOException("the audit log is away");
        await world.CreateAsync(FlowId);

        for (var delivery = 1; delivery <= 5; delivery++)
        {
            await FailWhileWaitingAsync(world, failsBy, delivery, redelivered: false);
            Assert.Equal(delivery, (await world.LedgerAsync()).AttemptsWithoutProgress);
        }

        await FailWhileWaitingAsync(world, failsBy, delivery: 6, redelivered: true);

        Assert.Equal(0, world.Broker.Count);
        Assert.False((await world.LedgerAsync()).Steps!["wait"].Faulted);
    }

    /// <summary>Once such a wait has been taken up again, it is like any other: the end of a process costs nothing.</summary>
    [Theory]
    [InlineData("a limit")]
    [InlineData("a limit on a timer")]
    public async Task AWaitTakenUpAgainAfterAFailure_GoesOnUnderAFreshMessage_WhenTheProcessEnds(string failsBy)
    {
        await using var world = new World(FailingWait(failsBy));
        await world.CreateAsync(FlowId);
        await FailWhileWaitingAsync(world, failsBy, delivery: 1, redelivered: false);
        world.Patience = TimeSpan.FromDays(40);
        var second = world.WakeUp();
        await Eventually(() => Task.FromResult(world.Waits == 2));
        world.LoseTheLease();
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => second.WaitAsync(Guard));
        Assert.Equal((0, 1), (world.Broker.Count, (await world.LedgerAsync()).AttemptsWithoutProgress));

        await world.WakeUp(redelivered: true).WaitAsync(Guard);

        Assert.Equal((1, 2), (world.Broker.Count, world.Waits));
    }

    /// <summary>
    /// The place is free when the wait ends, and the transport takes a moment to count the delivery again. Nobody has waited
    /// for a turn, so nobody can have changed the run meanwhile, and the ledger is not read for that.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APlaceThatIsFree_CostsNoLookAtTheLedger(bool timesOut)
    {
        await using var world = new World(static async (flow, world) =>
        {
            await Record.ExceptionAsync(() => flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromMinutes(1)));
            world.Seen.Enqueue("flow went on");
        });
        var counting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var counts = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        world.BeforeGoingOn = () =>
        {
            counting.SetResult();
            return counts.Task;
        };
        await world.CreateAsync(FlowId);
        var delivery = world.WakeUp();
        await Eventually(() => Task.FromResult(world.Waits == 1));

        await world.EndTheWaitAsync("ask", timesOut);
        await counting.Task.WaitAsync(Guard);
        Assert.DoesNotContain("flow went on", world.Seen);
        var reads = world.Store.CurrentReads;
        counts.SetResult();
        await delivery.WaitAsync(Guard);

        Assert.Contains("flow went on", world.Seen);
        Assert.Equal(reads, world.Store.CurrentReads);
    }

    private static Func<IDurableFlowContext, World, Task> FailingWait(string failsBy) => failsBy switch
    {
        "a token" => static async (flow, world) =>
        {
            using var patience = new CancellationTokenSource(world.Patience, world.Clock);
            await flow.AwaitStepAsync<OperationResult>("wait", static _ => Task.CompletedTask, TimeSpan.FromDays(30), patience.Token);
        },
        "a predicate that waits" => static (flow, world) => flow.AwaitStepAsync<OperationResult>(
            "wait",
            world.AskedAsync,
            async _ =>
            {
                await flow.DelayAsync("pause", TimeSpan.FromSeconds(1));
                return true;
            },
            TimeSpan.FromDays(30)),
        _ => async (flow, world) =>
        {
            var limit = Task.Delay(world.Patience, world.Clock); // Before the wait, which is what the test looks out for.
            var wait = failsBy == "a limit on a timer"
                ? flow.DelayAsync("wait", TimeSpan.FromDays(30))
                : flow.AwaitStepAsync<OperationResult>("wait", static _ => Task.CompletedTask, TimeSpan.FromDays(30));
            if (await Task.WhenAny(wait, limit) != wait)
                throw new TimeoutException("nobody has answered in time");
            await wait;
        }
    };

    private static async Task FailWhileWaitingAsync(World world, string failsBy, int delivery, bool redelivered)
    {
        var ended = world.WakeUp(redelivered: redelivered);
        if (failsBy != "an observer")
        {
            await Eventually(() => Task.FromResult(world.Waits == delivery || ended.IsCompleted));
            if (failsBy == "a predicate that waits")
                await world.AnswerAsync(await world.Asked.WaitAsync(Guard));
            else
                world.Clock.Advance(world.Patience);
        }

        var failure = await Record.ExceptionAsync(() => ended.WaitAsync(Guard));
        Assert.True(
            failsBy switch
            {
                "an observer" => failure is IOException,
                "a token" => failure is OperationCanceledException,
                "a predicate that waits" => failure is InvalidOperationException,
                _ => failure is TimeoutException { Message: "nobody has answered in time" }
            },
            $"delivery {delivery} has ended with {failure}");
    }

    /// <summary>The broker takes no fresh message: the run waits under the one it has.</summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task ARedeliveryThatCannotBeTradedIn_WaitsAllTheSame(string waitsFor)
    {
        await using var world = new World(LongWait(waitsFor));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.EndTheProcessAsync();
        world.Broker.FailPublishesWith = new IOException("the broker is down");

        var delivery = world.WakeUp(redelivered: true);
        await Eventually(() => Task.FromResult(world.Waits == 2));
        Assert.Contains("'wait'", Assert.Single(world.Log.Messages, static message => message.Contains("fresh", StringComparison.Ordinal)), StringComparison.Ordinal);
        await EndLongWaitAsync(world, waitsFor);

        await delivery.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// The store does not answer the renewal that is under way, so the run can neither be parked nor be waited for: its
    /// lease would run out under the wait. The attempt fails, whatever flow code makes of it.
    /// </summary>
    [Fact]
    public async Task ARedeliveryWhoseLeaseCannotBeLetGo_Fails()
    {
        await using var world = new World(static async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync, timeout: TimeSpan.FromDays(40));
            }
            catch (InvalidOperationException)
            {
                await flow.StepAsync("ship", () =>
                {
                    world.Seen.Enqueue("shipped");
                    return Task.CompletedTask;
                });
            }
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await world.EndTheProcessAsync();
        world.OnStepStarting = async _ =>
        {
            world.OnStepStarting = null;
            world.Store.RenewalHangs = true;
            world.Clock.Advance(TimeSpan.FromDays(10));
            await world.Store.Renews.WaitAsync(Guard);
        };

        var delivery = world.WakeUp(redelivered: true);
        await world.TurnsLimitAsync(delivery);

        Assert.Contains("could not park", (await Assert.ThrowsAsync<InvalidOperationException>(() => delivery)).Message, StringComparison.Ordinal);
        Assert.DoesNotContain("shipped", world.Seen);
        Assert.Equal((0, 1), (world.Broker.Count, world.Waits));
    }

    /// <summary>
    /// The answer has been recovered since this execution read its ledger. The wake-up that came with it finds the run
    /// taken, so this execution goes on from the answer.
    /// </summary>
    [Fact]
    public async Task AnAnswerRecoveredMeanwhile_IsTaken_BeforeTheMessageIsTradedIn()
    {
        await using var world = new World(LongWait("an answer"));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.EndTheProcessAsync();
        var id = await world.Asked.WaitAsync(Guard);
        world.OnStepStarting = async _ =>
        {
            world.OnStepStarting = null;
            await world.AnswerAsync(id);
        };

        await world.WakeUp(redelivered: true).WaitAsync(Guard);

        Assert.Contains("flow went on", world.Seen);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
        Assert.Equal((1, 1), (world.Broker.Count, world.Waits)); // The wake-up of the recovery.
    }

    /// <summary>
    /// On a host that is stopping the wait is not taken up again: its delivery is handed back. A consumer that goes on
    /// taking jobs during the stop would get a fresh message straight back.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task ARedeliveryOnAStoppingHost_IsHandedBack(string waitsFor)
    {
        await using var world = new World(LongWait(waitsFor));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.EndTheProcessAsync();
        world.Host.StopApplication();

        await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => world.WakeUp(redelivered: true).WaitAsync(Guard));

        Assert.Equal((0, 1), (world.Broker.Count, world.Waits));
    }

    /// <summary>A flow that waits for longer than a process of these tests lives.</summary>
    private static Func<IDurableFlowContext, World, Task> LongWait(string waitsFor) => async (flow, world) =>
    {
        await (waitsFor == "a timer"
            ? flow.DelayAsync("wait", TimeSpan.FromDays(30))
            : flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync, timeout: TimeSpan.FromDays(30)));
        world.Seen.Enqueue("flow went on");
    };

    private static async Task EndLongWaitAsync(World world, string waitsFor)
    {
        if (waitsFor == "a timer")
            world.Clock.Advance(TimeSpan.FromDays(20));
        else
            await world.AnswerAsync(await world.Asked.WaitAsync(Guard));
    }

    /// <summary>The wake-up of a run whose turn does not come goes to the end of the transport's own queue.</summary>
    [Fact]
    public async Task OnTheInMemoryTransport_TheWakeUpIsQueued()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync);
            world.Seen.Enqueue("flow went on");
        }, inMemoryTransport: true);
        await world.DeliverAsync().WaitAsync(Guard);
        await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.AnswerAndStoreAsync("ask");

        await world.TurnsLimitAsync(world.Ended);

        await world.Ended;
        Assert.Equal(1, world.InMemoryTransport.OutstandingJobs);
        Assert.DoesNotContain("flow went on", world.Seen);
        await world.EndAsync(other);
    }

    /// <summary>
    /// The in-memory transport goes on with its jobs until the end of its drain, and a wake-up in its queue dies with
    /// the process. So the run waits for its turn as before, however long that takes.
    /// </summary>
    [Fact]
    public async Task OnTheInMemoryTransport_ARunWaitsForItsTurnThroughTheDrain()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync);
            world.Seen.Enqueue("flow went on");
        }, inMemoryTransport: true);
        await world.DeliverAsync().WaitAsync(Guard);
        var id = await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.AnswerAsync(id);
        await world.WaitsForItsTurnAsync();

        world.Host.StopApplication();
        var stopped = world.Clock.GetUtcNow();
        await world.PassTimeUntilAsync(() => world.Clock.GetUtcNow() - stopped >= TurnLimit);
        await world.EndAsync(other);

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(["other job ended", StepCompleted, "flow went on"], world.Seen);
        Assert.Equal(0, world.InMemoryTransport.OutstandingJobs);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// A step that has failed is no wait to be taken up again: a replay would send its request once more. So flow code
    /// hears of the failure here, and may still end the run, although its turn has not come.
    /// </summary>
    [Fact]
    public async Task AFailedStep_IsHeardOf_WhenTheHostStopsBeforeTheTurn()
    {
        await using var world = new World(static async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromMinutes(1));
            }
            catch (TimeoutException ex)
            {
                throw new DurableFlowFailedException("nobody has answered", ex);
            }
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Clock.Advance(TimeSpan.FromMinutes(1));
        await Eventually(async () => (await world.LedgerAsync()).Steps!["ask"].Faulted);

        world.Host.StopApplication();

        await world.Ended.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Failed, "nobody has answered"), (ledger.Status, ledger.LastMessage));
        await world.EndAsync(other);
    }

    [Fact]
    public async Task ALostLease_EndsTheDelivery_WhileAnotherJobHasThePlace()
    {
        await using var world = new World(static (flow, world) => flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromDays(40)));
        await world.DeliverAsync().WaitAsync(Guard);
        await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        world.LoseTheLease();

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => world.Ended.WaitAsync(Guard));
        Assert.False(other.HasEnded);
        await world.EndAsync(other);
    }

    /// <summary>
    /// A long timer ends its delivery in time for the broker's limit on how long one may stay open. The job that
    /// is running then may take longer than what is left of that.
    /// </summary>
    [Fact]
    public async Task ATimersHop_IsHandedOver_WhileAnotherJobHasThePlace()
    {
        var hop = TimeSpan.FromMinutes(15);
        await using var world = new World(static (flow, _) => flow.DelayAsync("nap", TimeSpan.FromHours(6)), new CeilingTransport(TimeSpan.FromMinutes(30)));
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, hop);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        world.Clock.Advance(hop);

        await Task.WhenAny(world.Ended, Task.Delay(Guard));
        Assert.True(world.Ended.IsCompleted, "the delivery is held past its hop, until the job that is running has ended");
        await world.Ended;
        Assert.Equal(1, world.Broker.Count);
        Assert.False(other.HasEnded);
        await world.EndAsync(other);
    }

    /// <summary>
    /// A run that hands itself over publishes its wake-up first and gives its lease back after that. A wake-up that is
    /// quicker goes on as soon as the lease is free, and not at its next look: nobody moves the virtual clock for that.
    /// </summary>
    [Fact]
    public async Task AWakeUpThatOutrunsTheRelease_GoesOnOnceTheLeaseIsFree()
    {
        var hop = TimeSpan.FromMinutes(15);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var world = new World(
            static (flow, world) =>
            {
                world.Seen.Enqueue("an execution");
                return flow.DelayAsync("nap", TimeSpan.FromHours(6));
            },
            new CeilingTransport(TimeSpan.FromMinutes(30)));
        world.Store.BeforeRelease = () => release.Task;
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, hop);
        world.Clock.Advance(hop);
        await Eventually(() => Task.FromResult(world.Broker.Count == 1));
        _ = world.WakeUp();
        await Eventually(() => Task.FromResult(world.LeaseContentionWaits == 1));
        Assert.Single(world.Seen);

        release.SetResult();

        await Eventually(() => Task.FromResult(world.Seen.Count == 2));
        Assert.Equal(0, world.LeaseContentionWaits);
        await world.Ended.WaitAsync(Guard);
    }

    /// <summary>Also not one that comes between the question for the lease and the sleep.</summary>
    [Fact]
    public async Task NoReleaseOfALease_IsMissed()
    {
        var releases = new FlowLeaseReleases();
        using var watch = releases.WatchFor("run");
        using var other = releases.WatchFor("another run");
        watch.Reset();
        releases.Announce("run");
        await watch.SleepAsync(new TaskCompletionSource().Task).WaitAsync(Guard);
        Assert.Equal(0, releases.Asleep);

        watch.Reset();
        var poll = new TaskCompletionSource();
        var sleeps = watch.SleepAsync(new TaskCompletionSource().Task);
        var sleepsToo = other.SleepAsync(poll.Task);
        Assert.Equal(2, releases.Asleep);
        releases.Announce("run");
        Assert.Equal(1, releases.Asleep); // the testing kit takes it for awake from here on
        await sleeps.WaitAsync(Guard);
        Assert.False(sleepsToo.IsCompleted);
        poll.SetResult();
        await sleepsToo.WaitAsync(Guard);
        Assert.Equal(0, releases.Asleep);
    }

    /// <summary>
    /// The step's time runs while its trigger does. A short timer in the trigger keeps the place: behind a long
    /// job the request would go out late, or after its own time-out.
    /// </summary>
    [Fact]
    public async Task ATimerInsideATrigger_KeepsThePlace()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", async id =>
            {
                await flow.DelayAsync("pause", TimeSpan.FromSeconds(5));
                world.Seen.Enqueue("request sent");
                await world.AskedAsync(id);
            });
            world.Seen.Enqueue("flow went on");
        });
        var delivery = world.DeliverAsync();
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        var other = world.StartAnotherJob();
        other.End();

        world.Clock.Advance(TimeSpan.FromSeconds(5));
        await delivery.WaitAsync(Guard);
        await other.Taken.WaitAsync(Guard);
        await world.AnswerAsync(await world.Asked.WaitAsync(Guard));

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(["request sent", "other job ended", "flow went on"], world.SeenByJobs);
    }

    /// <summary>An answer that came while the request was being sent is no wait, and costs the run no turn.</summary>
    [Fact]
    public async Task AnAnswerThatIsThereAlready_CostsNoPlace()
    {
        var answered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var world = new World(async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", async id =>
            {
                await world.AskedAsync(id);
                await answered.Task;
            });
            world.Seen.Enqueue("flow went on");
        });
        var delivery = world.DeliverAsync();
        await world.AnswerAsync(await world.Asked.WaitAsync(Guard));
        var other = world.StartAnotherJob();
        other.End();

        answered.SetResult();

        await Task.WhenAll(delivery, other.Taken, world.Ended).WaitAsync(Guard);
        Assert.Equal(["flow went on", "other job ended"], world.SeenByJobs);
    }

    /// <summary>A wait that ends without what it waited for: flow code that handles that waits for its turn as well.</summary>
    [Theory]
    [InlineData("the step times out")]
    [InlineData("the caller cancels a timer")]
    public async Task FlowCodeThatHandlesAFailedWait_GoesOnOnlyInItsTurn(string end)
    {
        using var caller = new CancellationTokenSource();
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                if (end == "the step times out")
                    await flow.AwaitStepAsync<OperationResult>("wait", world.AskedAsync, timeout: TimeSpan.FromMinutes(1));
                else
                    await flow.DelayAsync("wait", TimeSpan.FromHours(1), caller.Token);
            }
            catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
            {
                world.Seen.Enqueue("flow went on");
            }
        });
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromHours(1));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        if (end == "the step times out")
            world.Clock.Advance(TimeSpan.FromMinutes(1));
        else
            await caller.CancelAsync();
        await world.EndAsync(other);

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(["other job ended", "flow went on"], world.Seen);
    }

    /// <summary>
    /// The answer is stored, and the run waits for its turn behind a job that takes its time. Meanwhile it loses
    /// the run to another worker, which goes on from the stored answer. This one must not.
    /// </summary>
    [Fact]
    public async Task ARunTakenOverWhileItWaitsForItsTurn_DoesNotGoOn()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync, timeout: TimeSpan.FromDays(40));
            world.Seen.Enqueue("flow went on");
        });
        await world.DeliverAsync().WaitAsync(Guard);
        var id = await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.AnswerAsync(id);
        await Eventually(async () => (await world.LedgerAsync()).Steps!["ask"].Completed);

        world.LoseTheLease();

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => world.Ended.WaitAsync(Guard));
        Assert.DoesNotContain("flow went on", world.Seen);
        Assert.Single(world.Seen, StepCompleted);
        await world.EndAsync(other);
    }

    [Fact]
    public async Task ObserversHearOfTheCompletedStep_InTheRunsTurn()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("ask", world.AskedAsync);
            world.Seen.Enqueue("flow went on");
        });
        await world.DeliverAsync().WaitAsync(Guard);
        var id = await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        await world.AnswerAsync(id);
        await Eventually(async () => (await world.LedgerAsync()).Steps!["ask"].Completed);
        await world.EndAsync(other);

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(["other job ended", StepCompleted, "flow went on"], world.Seen);
    }

    [Fact]
    public async Task AWaitInsideAStepsBody_LetsTheNextJobRun_AndTheBodyGoesOnInItsTurn()
    {
        await using var world = new World(static (flow, world) => flow.StepAsync("outer", async () =>
        {
            await flow.DelayAsync("pause", TimeSpan.FromSeconds(5));
            world.Seen.Enqueue("body went on");
        }));
        await world.DeliverAsync().WaitAsync(Guard);
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        world.Clock.Advance(TimeSpan.FromSeconds(5));
        await world.EndAsync(other);

        await world.Ended.WaitAsync(Guard);
        Assert.Equal(["other job ended", StepCompleted, "body went on", StepCompleted], world.Seen);
    }

    /// <summary>
    /// The answer has come, and the flow store does not take it for as long as it is down. That is a wait like any
    /// other for the jobs behind it. Once the store has the answer, the flow goes on with it in its turn.
    /// </summary>
    [Fact]
    public async Task AResponseHeldForTheStore_HoldsUpNobody()
    {
        await using var world = new World(static (flow, world) => flow.AwaitStepAsync<OperationResult>("ask", async id =>
        {
            await world.AskedAsync(id);
            await world.AnswerAsync(id);
            world.Store.Down = true;
        }, timeout: TimeSpan.FromDays(7)));
        var delivery = world.DeliverAsync();
        await world.Asked.WaitAsync(Guard);
        var other = world.StartAnotherJob();

        await other.Runs.WaitAsync(Guard);
        Assert.False(world.Ended.IsCompleted);
        world.Store.Down = false;
        await Eventually(async () =>
        {
            if (world.Clock.NextTimerDueAt is { } due && due <= world.Clock.GetUtcNow() + TimeSpan.FromSeconds(10))
                world.Clock.AdvanceTo(due);
            return (await world.LedgerAsync()).Steps!["ask"].Completed;
        });

        Assert.False(world.Ended.IsCompleted);
        await world.EndAsync(other);
        await world.Ended.WaitAsync(Guard);
        await delivery.WaitAsync(Guard);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static async Task Eventually(Func<Task<bool>> condition)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (!await condition())
            await Task.Delay(1, guard.Token);
    }

    /// <summary>One subscriber with one place, and one run among its jobs.</summary>
    private sealed class World : IAsyncDisposable
    {
        private static readonly TimeSpan RenewInterval = TimeSpan.FromDays(10);

        private readonly TaskCompletionSource<string> _asked = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly DeliverySlots _slots = new(places: 1, waitingLimit: 10);
        private readonly List<Job> _jobs = [];
        private readonly ServiceProvider _services;
        private DeliverySlot? _first;
        private int _waits;

        public World(Func<IDurableFlowContext, World, Task> flow, RecordingTransport? broker = null, bool inMemoryTransport = false)
        {
            Broker = broker ?? new RecordingTransport();
            Store = new OutageStore(new InMemoryFlowStateStore(Clock));
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton(Log.For<DurableFlowExecutor>());
            services.AddSingleton<TimeProvider>(Clock);
            services.AddSingleton<IHostApplicationLifetime>(Host);
            services.AddSingleton(new Script(context => flow(context, this)));
            services.AddSingleton<IDurableFlowExecutionObserver>(new Observer(this));
            var builder = services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options =>
                {
                    options.ExecutionLeaseDuration = RenewInterval * 3;
                    options.ExecutionLeaseRenewInterval = RenewInterval;
                })
                .WithDurableFlow<ScriptedFlow, ParkInput>();
            if (inMemoryTransport)
                builder.WithInMemoryTransport();
            else
                services.AddSingleton<IWorkerTransport>(Broker);
            services.AddSingleton<IFlowStateStore>(Store);
            _services = services.BuildServiceProvider();
        }

        public VirtualTimeProvider Clock { get; } = new();

        public StoppingHost Host { get; } = new();

        public RecordingTransport Broker { get; }

        public InMemoryWorkerTransport InMemoryTransport => _services.GetRequiredService<InMemoryWorkerTransport>();

        public OutageStore Store { get; }

        public CollectingLogger Log { get; } = new();

        /// <summary>How often a delivery has given its place away to wait.</summary>
        public int Waits => Volatile.Read(ref _waits);

        /// <summary>How many deliveries sleep because the lease of their run is held.</summary>
        public int LeaseContentionWaits => ((DurableFlowExecutor)_services.GetRequiredService<IDurableFlowExecutor>()).LeaseContentionWaits;

        /// <summary>How long a flow of these tests waits before it fails its attempt.</summary>
        public TimeSpan Patience { get; set; } = TimeSpan.FromMinutes(1);

        /// <summary>What the transport does before the run goes on (<see cref="DeliverySlot.BeforeGoingOn"/>).</summary>
        public Func<Task>? BeforeGoingOn { get; set; }

        /// <summary>What an observer does when a step starts, or begins to wait.</summary>
        public Func<DurableFlowStepEvent, Task>? OnStepStarting { get; set; }

        public Func<DurableFlowStepEvent, Task>? OnStepWaiting { get; set; }

        /// <summary>What the jobs have done and what observers were told, in this order.</summary>
        public ConcurrentQueue<string> Seen { get; } = new();

        public IEnumerable<string> SeenByJobs => Seen.Where(static entry => entry != StepCompleted);

        /// <summary>The correlation id of the run's request, once that is out.</summary>
        public Task<string> Asked => _asked.Task;

        /// <summary>What the run's delivery has ended with.</summary>
        public Task Ended => _ended.Task;

        public Task AskedAsync(string correlationId)
        {
            _asked.SetResult(correlationId);
            return Task.CompletedTask;
        }

        public Task AnswerAsync(string correlationId)
            => _services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "yes" }, correlationId);

        /// <summary>The answer arrives and is stored; the run has yet to go on.</summary>
        public async Task AnswerAndStoreAsync(string step, string flowId = FlowId, string? correlationId = null)
        {
            await AnswerAsync(correlationId ?? await Asked.WaitAsync(Guard));
            await Eventually(async () => (await LedgerAsync(flowId)).Steps![step].Completed);
        }

        /// <summary>The step gets its answer, or its time is up.</summary>
        public async Task EndTheWaitAsync(string step, bool timesOut)
        {
            if (!timesOut)
            {
                await AnswerAndStoreAsync(step);
                return;
            }

            Clock.Advance(TimeSpan.FromMinutes(1));
            await Eventually(async () => (await LedgerAsync()).Steps![step].Faulted);
        }

        /// <summary>The run that was delivered first may go on, and has no place.</summary>
        public Task WaitsForItsTurnAsync() => Eventually(() => Task.FromResult(_first?.State is DeliverySlotState.Returning));

        /// <summary>The time a run has to wait for its turn passes, until its delivery has ended.</summary>
        public Task TurnsLimitAsync(Task delivery) => PassTimeUntilAsync(() => delivery.IsCompleted);

        /// <summary>
        /// Goes from timer to timer, among those that are due within the time a run has to wait for its turn. A limit that the
        /// engine has set itself gets a moment of real time first: what it limits may only be waiting for a slow machine.
        /// </summary>
        public Task PassTimeUntilAsync(Func<bool> done)
        {
            var (limit, looks) = (default(DateTimeOffset?), 0);
            return Eventually(() =>
            {
                if (!done() && Clock.NextTimerDueAt is { } due && due - Clock.GetUtcNow() <= TurnLimit)
                {
                    looks = limit == due ? looks + 1 : 0;
                    limit = due;
                    if (due != Clock.NextTimerDueAtFor(EngineGuardTimers.Owner) || looks == 100)
                        Clock.AdvanceTo(due);
                }

                return Task.FromResult(done());
            });
        }

        public async Task CreateAsync(string flowId)
        {
            var ledger = State(flowId);
            ledger.FlowTypeName = typeof(ScriptedFlow).FullName;
            Assert.True(await Store.TryCreateAsync(flowId, ledger, TimeSpan.FromDays(60)));
        }

        /// <summary>The subscriber takes the run's wake-up. Completes when it may take its next delivery.</summary>
        public async Task DeliverAsync()
        {
            await CreateAsync(FlowId);
            await _slots.RunAsync(() => HandleAsync(FlowId, _ended));
        }

        /// <summary>The subscriber takes another wake-up of a run. Ends with what that delivery ends with.</summary>
        public Task WakeUp(string flowId = FlowId, bool redelivered = false)
        {
            var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = _slots.RunAsync(() => HandleAsync(flowId, ended, redelivered));
            return ended.Task;
        }

        private async Task HandleAsync(string flowId, TaskCompletionSource ended, bool redelivered = false)
        {
            var slot = DeliverySlot.Current!;
            _first ??= slot;
            slot.IsRedelivery = redelivered;
            slot.BeginsToWait = () => Interlocked.Increment(ref _waits);
            slot.BeforeGoingOn = BeforeGoingOn;
            await DeliverySlot.TakeTurnAsync();
            try
            {
                await _services.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
                ended.SetResult();
            }
            catch (Exception ex)
            {
                ended.SetException(ex);
            }
        }

        /// <summary>The subscriber takes another job, which runs until the test ends it.</summary>
        public Job StartAnotherJob()
        {
            var job = new Job();
            _jobs.Add(job);
            job.Taken = _slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                await job.RunAsync();
                Seen.Enqueue("other job ended");
            });
            return job;
        }

        public async Task EndAsync(Job job)
        {
            job.End();
            await job.Taken.WaitAsync(Guard);
        }

        /// <summary>Another worker has the run: the next renewal finds the lease gone.</summary>
        public void LoseTheLease()
        {
            Store.Ledgers.ExpireAllLeases();
            Clock.Advance(RenewInterval);
        }

        /// <summary>The process of the first delivery ends while the run waits in it. Its message comes again.</summary>
        public async Task EndTheProcessAsync()
        {
            await Eventually(() => Task.FromResult(Waits == 1));
            LoseTheLease();
            await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => Ended.WaitAsync(Guard));
        }

        public async Task<FlowState> LedgerAsync(string flowId = FlowId)
            => await Store.Ledgers.LoadAsync(flowId) ?? throw new InvalidOperationException($"The ledger of '{flowId}' is gone.");

        public async ValueTask DisposeAsync()
        {
            _jobs.ForEach(static job => job.End());
            await _services.DisposeAsync();
            Host.Dispose();
        }
    }

    /// <summary>A plain job of the same subscriber.</summary>
    private sealed class Job
    {
        private readonly TaskCompletionSource _runs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ends = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Runs => _runs.Task;

        public bool HasEnded => _ends.Task.IsCompleted;

        /// <summary>Completes when the subscriber may take its next delivery.</summary>
        public Task Taken { get; set; } = Task.CompletedTask;

        public void End() => _ends.TrySetResult();

        public Task RunAsync()
        {
            _runs.SetResult();
            return _ends.Task;
        }
    }

    internal sealed class Script(Func<IDurableFlowContext, Task> flow)
    {
        public Task RunAsync(IDurableFlowContext context) => flow(context);
    }

    internal sealed class ScriptedFlow(Script script) : IDurableFlow<ParkInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ParkInput input) => script.RunAsync(flow);
    }

    private sealed class Observer(World world) : IDurableFlowExecutionObserver
    {
        public ValueTask OnStepStartingAsync(DurableFlowStepEvent step) => new(world.OnStepStarting?.Invoke(step) ?? Task.CompletedTask);

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step) => new(world.OnStepWaiting?.Invoke(step) ?? Task.CompletedTask);

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
        {
            world.Seen.Enqueue(StepCompleted);
            return default;
        }
    }

    /// <summary>A flow store that is down while the test says so.</summary>
    private sealed class OutageStore(InMemoryFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        public InMemoryFlowStateStore Ledgers => inner;

        public volatile bool Down;

        /// <summary>How often the ledger was read as it is now, and not as it may have been a moment ago.</summary>
        public int CurrentReads => Volatile.Read(ref _currentReads);

        private int _currentReads;

        /// <summary>The store takes a renewal and never says what has become of it.</summary>
        public volatile bool RenewalHangs;

        private readonly TaskCompletionSource _renews = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Renews => _renews.Task;

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            if (!RenewalHangs)
                return base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
            _renews.TrySetResult();
            return new TaskCompletionSource<bool>().Task;
        }

        /// <summary>Awaited before a lease is given back.</summary>
        public Func<Task>? BeforeRelease { get; set; }

        public override async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        {
            if (BeforeRelease is { } wait)
                await wait();
            await base.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
        }

        /// <summary>What the calls fail with while it is down: an outage, unless a test says otherwise.</summary>
        public Func<Exception> DownWith { get; set; } = static () => new IOException("the flow store is away");

        private Exception Outage() => DownWith();

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => Down ? Task.FromException<FlowState?>(Outage()) : base.LoadAsync(flowId, cancellationToken);

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _currentReads);
            return Down ? Task.FromException<FlowState?>(Outage()) : base.LoadCurrentAsync(flowId, cancellationToken);
        }

        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => Down ? Task.FromException<bool>(Outage()) : base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
    }
}
