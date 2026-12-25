using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// A durable flow that waits, and what it depends on meanwhile: the message that wakes it up when its process dies, the
/// channel that its answer comes by, a ledger that others may write, and the place it has given to the next job.
/// </summary>
public sealed class Round71FlowWaitTests
{
    private const string FlowId = "r71-waiting";
    private const string EarlierRequest = "r71-request-of-an-earlier-execution";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>For how long a message of these tests is good, or its transport keeps it in hand.</summary>
    private static readonly TimeSpan Life = TimeSpan.FromHours(4);

    /// <summary>How long the awaited steps of these tests may take: longer than any message lives.</summary>
    private static readonly TimeSpan StepTimeout = TimeSpan.FromDays(9);

    // ---------------------------------------------------------------------------------------------
    // A wait that outlasts the message of its delivery.

    /// <summary>
    /// A broker that drops its messages at some age takes the wake-up of a waiting flow away, and nobody is told. Should the
    /// process die after that, nothing continues the run. So the run goes on waiting under a fresh message in time, and
    /// neither the request nor the deadline of its step changes with that. That its last executions have led nowhere does not
    /// matter: this one has got as far as the wait goes.
    /// </summary>
    [Theory]
    [InlineData("the message has an end", "an answer")]
    [InlineData("the message has an end", "an answer", 6)]
    [InlineData("the transport has a ceiling", "an answer")]
    [InlineData("the message has an end", "a timer")]
    public async Task AWaitThatOutlastsItsMessage_GoesOnUnderAFreshOne(string because, string waitsFor, int ledNowhere = 0)
    {
        await using var world = new World(Wait(waitsFor, timer: Life * 0.75), because == "the transport has a ceiling" ? new CeilingTransport(Life) : null);
        var end = because == "the message has an end" ? Life : (TimeSpan?)null;
        await world.CreateAsync(ledger => ledger.AttemptsWithoutProgress = ledNowhere);
        var first = world.Deliver(end);
        var hop = await world.HopAsync();
        var before = (await world.LedgerAsync()).Steps!["wait"];

        world.Clock.Advance(hop);

        await first.WaitAsync(Guard);
        Assert.Null(Assert.Single(world.Broker.Jobs).NotBeforeUtc);
        var ledger = await world.LedgerAsync();
        var step = ledger.Steps!["wait"];
        Assert.Equal((FlowRunStatus.Running, false), (ledger.Status, step.Completed));
        Assert.Equal(ledNowhere + 1, ledger.AttemptsWithoutProgress);
        Assert.Equal((before.PendingCorrelationId, before.AwaitDeadlineUtc, before.WakeAtUtc), (step.PendingCorrelationId, step.AwaitDeadlineUtc, step.WakeAtUtc));
        Assert.Null((await world.Store.ObserveLeaseAsync(FlowId))!.LeaseId);

        // The fresh message waits like the first one, and nothing is sent again.
        var second = world.Deliver(end);
        if (waitsFor == "an answer")
        {
            await world.WaitsAsync(times: 2);
            await world.AnswerAsync();
        }
        else
        {
            await world.PassUntilAsync(() => second.IsCompleted, atMost: Life / 2);
        }

        await second.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, world.Broker.Count));
        Assert.Equal(waitsFor == "an answer" ? 1 : 0, world.Requests.Count);
    }

    /// <summary>
    /// An answer that lands between two executions goes through recovery, where a refusal ends the run without the flow's own
    /// handling of it. So the wait is not taken apart any sooner than the message needs it.
    /// </summary>
    [Fact]
    public async Task AWaitIsNotHandedOver_LongBeforeItsMessageEnds()
    {
        await using var world = new World(Wait("an answer"));
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        await world.WaitsAsync(times: 1);

        world.Clock.Advance(Life * 0.4);
        await world.AnswerAsync();

        await delivery.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 0), ((await world.LedgerAsync()).Status, world.Broker.Count));
    }

    /// <summary>
    /// The broker hands messages out and takes none in at that moment. The wait is not given up for that: its answer is still
    /// heard here, and the run tries again. Somebody is told of it, once.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABrokerThatRefusesTheFreshMessage_LeavesTheWaitWhereItIs(bool answered)
    {
        var refused = 0;
        var broker = new HookedTransport();
        await using var world = new World(Wait("an answer"), broker);
        broker.BeforePublish = () =>
        {
            refused++;
            return Task.FromException(new IOException("the broker is full"));
        };
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();

        world.Clock.Advance(hop);
        await world.PassUntilAsync(() => Volatile.Read(ref refused) >= 3, atMost: Life / 2);

        Assert.False(delivery.IsCompleted);
        Assert.Equal(1, world.Channel.Waits); // It has never stopped listening.
        Assert.Contains("'wait'", Assert.Single(world.Log.Entries, static entry => entry is (LogLevel.Warning, var message) && message.Contains("could not", StringComparison.Ordinal)).Message, StringComparison.Ordinal);
        if (answered)
        {
            await world.AnswerAsync();
            await delivery.WaitAsync(Guard);
            Assert.Equal((FlowRunStatus.Succeeded, 0), ((await world.LedgerAsync()).Status, world.Broker.Count));
            return;
        }

        broker.BeforePublish = static () => Task.CompletedTask;
        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: Life / 2);
        await delivery;
        Assert.Equal((FlowRunStatus.Running, 1), ((await world.LedgerAsync()).Status, world.Broker.Count));
    }

    /// <summary>The answer comes while the fresh message is on its way to the broker: it is heard here, and nothing is handed over any more.</summary>
    [Fact]
    public async Task AnAnswerThatComesMeanwhile_IsTakenHere()
    {
        var broker = new HookedTransport();
        await using var world = new World(Wait("an answer"), broker);
        broker.BeforePublish = world.AnswerAsync;
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();

        world.Clock.Advance(hop);

        await delivery.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, broker.Count));
        Assert.Equal(["flow went on"], world.Seen);

        // The message that was out by then finds the run over.
        await world.Deliver(Life).WaitAsync(Guard);
        Assert.Equal(["flow went on"], world.Seen);
    }

    /// <summary>
    /// A message can come in at its very end, after a long time in the queue. It is replaced soon, and the fresh one is good
    /// for its whole life. Where each one looks like that, because two clocks differ, the run does not go round without a pause.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(-3600)]
    public async Task AMessageAtItsVeryEnd_IsReplacedSoon_ButNotAtOnce(int secondsLeft)
    {
        await using var world = new World(Wait("an answer"));
        await world.CreateAsync();
        var delivery = world.Deliver(TimeSpan.FromSeconds(secondsLeft));
        Assert.True(await world.Clock.ArmsAsync(DurableFlowContext.ShortestHop, DurableFlowContext.ShortestHop), "the run waits under a message that is gone");
        Assert.False(delivery.IsCompleted);

        world.Clock.Advance(DurableFlowContext.ShortestHop);

        await delivery.WaitAsync(Guard);
        Assert.Equal(1, world.Broker.Count);
        var fresh = world.Deliver(Life);
        await world.WaitsAsync(times: 2);
        world.Clock.Advance(Life * 0.4);
        await world.AnswerAsync();
        await fresh.WaitAsync(Guard);
        Assert.Equal(1, world.Broker.Count);
    }

    /// <summary>
    /// The end of a wait gives a predicate only so much time for the message it has in hand. So the hand-over lets it finish
    /// first, and what it reports is stored.
    /// </summary>
    [Fact]
    public async Task AMessageInHand_IsJudged_BeforeTheWaitIsHandedOver()
    {
        var (judging, judged) = (Signal(), Signal());
        await using var world = new World(WaitWithProgress(judging, judged));
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();
        var answering = world.AnswerAsync("half way");
        await judging.Task.WaitAsync(Guard);
        var armed = world.Clock.Armed;

        world.Clock.Advance(hop);
        Assert.True(await world.Clock.ArmsAsync(DurableFlowContext.ShortestHop, DurableFlowContext.ShortestHop, armed), "the hand-over is not put off");
        Assert.Equal((false, 0), (delivery.IsCompleted, world.Broker.Count));
        judged.SetResult();
        await answering.WaitAsync(Guard);
        world.Clock.Advance(DurableFlowContext.ShortestHop);

        await delivery.WaitAsync(Guard);
        Assert.Equal((1, "half way there"), (world.Broker.Count, (await world.LedgerAsync()).LastMessage));
    }

    /// <summary>
    /// A message comes while the fresh wake-up is on its way. It is judged here as well, and what the predicate reports is
    /// stored behind the checkpoint of the hand-over, also where reports are held back as a rule.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(86400)]
    public async Task AReportThatComesMeanwhile_IsStored(int secondsBetweenReports)
    {
        var (judging, judged) = (Signal(), Signal());
        var broker = new HookedTransport();
        await using var world = new World(async (flow, world) =>
        {
            await flow.ReportProgressAsync("asking");
            await WaitWithProgress(judging, judged)(flow, world);
        }, broker, progressInterval: TimeSpan.FromSeconds(secondsBetweenReports));
        Task? answering = null;
        broker.BeforePublish = () =>
        {
            answering = world.AnswerAsync("half way");
            return judging.Task;
        };
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();

        world.Clock.Advance(hop);
        Assert.True(await HappensAsync(() => broker.Count == 1), "the wait is not handed over");
        Assert.False(delivery.IsCompleted);
        judged.SetResult();

        await delivery.WaitAsync(Guard);
        await answering!.WaitAsync(Guard);
        Assert.Equal("half way there", (await world.LedgerAsync()).LastMessage);
    }

    /// <summary>
    /// The fresh message is out, and with that the run is somebody else's. A last report that the store does not take any more is not
    /// worth waiting for: the delivery ends, and lets go of the run.
    /// </summary>
    [Fact]
    public async Task ALastReportThatTheStoreDoesNotTake_DoesNotHoldUpTheHandOver()
    {
        var (judging, judged) = (Signal(), Signal());
        var broker = new HookedTransport();
        await using var world = new World(async (flow, world) =>
        {
            await flow.ReportProgressAsync("asking");
            await WaitWithProgress(judging, judged)(flow, world);
        }, broker, progressInterval: TimeSpan.FromDays(1), lease: TimeSpan.FromMinutes(1));
        Task? answering = null;
        broker.BeforePublish = () =>
        {
            answering = world.AnswerAsync("half way");
            return judging.Task;
        };
        await world.CreateAsync();
        var delivery = world.Deliver(TimeSpan.FromMinutes(4));
        await world.PassUntilAsync(() => broker.Count == 1, atMost: TimeSpan.FromMinutes(3));
        world.Store.Down = true;
        judged.SetResult();
        await world.PassAsync(TimeSpan.FromMinutes(1));
        world.Store.Down = false;

        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: TimeSpan.FromMinutes(1));

        await delivery;
        await answering!.WaitAsync(Guard);
        Assert.Null((await world.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// The broker is full, and hours ago one renewal of the lease has got no answer. Nobody knows of such a call whether the store
    /// still carries it out, but not for ever. The wait stays where it is all the same, and is handed over when the broker takes messages in.
    /// </summary>
    [Fact]
    public async Task ARenewalThatFailedLongAgo_DoesNotEndAWaitThatTheBrokerRefuses()
    {
        var refused = 0;
        var broker = new HookedTransport();
        await using var world = new World(Wait("an answer"), broker, lease: TimeSpan.FromMinutes(30));
        broker.BeforePublish = () =>
        {
            refused++;
            return Task.FromException(new IOException("the broker is full"));
        };
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        await world.WaitsAsync(times: 1);
        world.Store.RenewalsToFail = 1;

        await world.PassUntilAsync(() => delivery.IsCompleted || Volatile.Read(ref refused) >= 2, atMost: Life);

        Assert.False(delivery.IsCompleted, $"the attempt has ended: {delivery.Exception?.InnerException?.Message}");
        Assert.Equal(0, world.Store.RenewalsToFail);
        broker.BeforePublish = static () => Task.CompletedTask;
        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: Life / 2);
        await delivery;
        Assert.Equal((FlowRunStatus.Running, 1), ((await world.LedgerAsync()).Status, world.Broker.Count));
    }

    /// <summary>
    /// The run is a child, and the hand-over sees to it that its parent's ledger lives as long as the wait. The store does not
    /// answer that one call. The wait stays where it is, and is handed over a little later.
    /// </summary>
    [Fact]
    public async Task AParentsLedgerThatCannotBeReadForAMoment_DoesNotEndTheWaitOfItsChild()
    {
        await using var world = new World(Wait("an answer"));
        var parent = State("parent");
        Assert.True(await world.Store.TryCreateAsync("parent", parent, TimeSpan.FromDays(60)));
        await world.CreateAsync(static ledger => (ledger.ParentFlowId, ledger.ParentStepName) = ("parent", "child"));
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();
        world.Store.FailsToReadOnce = "parent";

        world.Clock.Advance(hop);
        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: Life / 4);

        await delivery;
        Assert.Null(world.Store.FailsToReadOnce);
        Assert.Contains(world.Log.Entries, static entry => entry.Message.Contains("could not be handed over", StringComparison.Ordinal));
        Assert.Equal((FlowRunStatus.Running, 1), ((await world.LedgerAsync()).Status, world.Broker.Count));
    }

    /// <summary>
    /// A hand-over needs the flow store. While that is away the run keeps its wait, which needs nothing, and is handed over
    /// once the store is back.
    /// </summary>
    [Fact]
    public async Task WhileTheFlowStoreIsAway_TheWaitIsNotHandedOver()
    {
        await using var world = new World(Wait("an answer"));
        await world.CreateAsync();
        var delivery = world.Deliver(Life);
        var hop = await world.HopAsync();
        world.Store.Down = true;

        world.Clock.Advance(hop);
        await world.PassUntilAsync(() => world.Log.Entries.Count(static entry => entry.Message.Contains("could not be handed over", StringComparison.Ordinal)) >= 2, atMost: Life / 2);

        Assert.Equal((false, 0), (delivery.IsCompleted, world.Broker.Count));
        world.Store.Down = false;
        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: Life / 2);
        await delivery;
        Assert.Equal((FlowRunStatus.Running, 1), ((await world.LedgerAsync()).Status, world.Broker.Count));
    }

    /// <summary>
    /// Where the wait stays with its message, a warning says why: nothing would catch an answer in between, or hand-overs would
    /// follow each other closely at a ceiling where the broker only delivers the job again. A transport that replaces such
    /// messages itself needs neither.
    /// </summary>
    [Theory]
    [InlineData("a channel without recovery", "keeps nothing")]
    [InlineData("a low ceiling", "an hour")]
    [InlineData("a transport that looks after it", null)]
    public async Task AWaitThatStaysWithItsMessage_IsWarnedOf(string because, string? reason)
    {
        RecordingTransport? broker = because switch
        {
            "a low ceiling" => new CeilingTransport(TimeSpan.FromMinutes(30)),
            "a transport that looks after it" => new CaringTransport(),
            _ => null
        };
        await using var world = new World(Wait("an answer"), broker, recovers: because != "a channel without recovery");
        await world.CreateAsync();
        var delivery = world.Deliver(broker is null ? Life : null);
        await world.WaitsAsync(times: 1);

        world.Clock.Advance(Life - TimeSpan.FromMinutes(1));
        await world.AnswerAsync();

        await delivery.WaitAsync(Guard);
        Assert.Equal(0, world.Broker.Count);
        var warnings = world.Log.Entries.Where(static entry => entry.Message.Contains("in-process budget", StringComparison.Ordinal)).ToArray();
        if (reason is null)
        {
            Assert.Empty(warnings);
            return;
        }

        var (level, warning) = Assert.Single(warnings);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Contains("'wait'", warning, StringComparison.Ordinal);
        Assert.Contains(reason, warning, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // A message that comes again, and a wait that an earlier execution began.

    /// <summary>
    /// The step in front of the wait has failed, and flow code goes on without it: each execution begins it anew. The wait
    /// behind it is still one that an earlier execution began, so its redelivered message is traded in like any other.
    /// </summary>
    [Theory]
    [InlineData("an answer")]
    [InlineData("a timer")]
    public async Task AWaitBehindAStepThatFailsEachTime_GoesOnUnderAFreshMessage(string waitsFor)
    {
        await using var world = new World(async (flow, world) =>
        {
            await Assert.ThrowsAsync<TimeoutException>(() => flow.AwaitStepAsync<OperationResult>("best effort", static _ => Task.CompletedTask, TimeSpan.FromMinutes(1)));
            await Wait(waitsFor, timer: TimeSpan.FromDays(30))(flow, world);
        });
        await world.CreateAsync();
        var first = world.Deliver();
        await world.PassUntilAsync(() => world.Waits == 2, atMost: TimeSpan.FromHours(1));
        world.LoseTheLease();
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => first.WaitAsync(Guard));

        var second = world.Deliver(redelivered: true);
        await world.PassUntilAsync(() => second.IsCompleted || world.Waits == 4, atMost: TimeSpan.FromHours(1));

        Assert.True(second.IsCompleted, "the run waits under a message whose deliveries the broker counts");
        await second;
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Running, 1), (ledger.Status, world.Broker.Count));
        Assert.Equal(1, ledger.AttemptsWithoutProgress);
    }

    // ---------------------------------------------------------------------------------------------
    // A message that is delivered again while the run is held for its own job.

    /// <summary>
    /// The broker has not carried out the delete of a message whose copy is under way already. Every further look at it
    /// would make another copy, and each of those the same: so a message that a later copy has replaced is done with.
    /// </summary>
    [Theory]
    [InlineData("delays")]
    [InlineData("does not delay")]
    public async Task AMessageThatACopyHasReplaced_IsNotCopiedAgain(string broker)
    {
        await using var world = new World(Wait("an answer"), broker == "delays" ? new RecordingDelayedTransport() : null);
        await world.CreateAsync();
        var original = World.WakeUp();
        await world.HoldTheLeaseAsync(original);

        await world.LooksAtAsync(original);
        var copy = Assert.Single(world.Broker.Jobs);
        await world.LooksAtAsync(original);
        Assert.Equal(1, world.Broker.Count);

        await world.LooksAtAsync(copy);
        var second = Assert.Single(world.Broker.Jobs.Skip(1));
        await world.LooksAtAsync(copy);
        await world.LooksAtAsync(original);
        Assert.Equal(2, world.Broker.Count);
        Assert.Equal((original.JobId, original.JobId), (copy.JobId, second.JobId));

        // One that is as good as the latest is never dropped: it may be the only one left.
        await world.LooksAtAsync(second);
        Assert.Equal(3, world.Broker.Count);
    }

    /// <summary>A process remembers so many copies, the last ones. A message whose copy is forgotten is copied once more.</summary>
    [Fact]
    public void TheOldestCopyIsForgotten()
    {
        var copies = new JobCopies(capacity: 3);
        var stamp = DateTime.UnixEpoch;
        copies.Note("one", stamp);
        copies.Note("two", stamp);
        copies.Note("two", stamp.AddTicks(2));
        copies.Note("two", stamp.AddTicks(1)); // older than the one it knows
        Assert.True(copies.HasLater("one", null));

        copies.Note("three", stamp);
        Assert.False(copies.HasLater("one", null));
        copies.Note("four", stamp);

        Assert.True(copies.HasLater("two", stamp.AddTicks(1)));
        Assert.False(copies.HasLater("two", stamp.AddTicks(2)));
        Assert.True(copies.HasLater("three", null));
    }

    /// <summary>A copy that the broker has not taken replaces nothing, and another process does not know of this one's.</summary>
    [Fact]
    public async Task OnlyACopyThatIsKnownToBeUnderWay_ReplacesAMessage()
    {
        await using var world = new World(Wait("an answer"), new RecordingDelayedTransport());
        await using var peer = new World(Wait("an answer"), new RecordingDelayedTransport());
        await world.CreateAsync();
        await peer.CreateAsync();
        var original = World.WakeUp();
        await world.HoldTheLeaseAsync(original);
        await peer.HoldTheLeaseAsync(original);
        world.Broker.FailPublishesWith = new IOException("nobody knows whether the broker has taken it");
        Assert.IsType<IOException>(await Record.ExceptionAsync(() => world.LooksAtAsync(original)));
        world.Broker.FailPublishesWith = null;

        await world.LooksAtAsync(original);
        await peer.LooksAtAsync(original);

        Assert.Equal((1, 1), (world.Broker.Count, peer.Broker.Count));
    }

    /// <summary>
    /// The message of a dead process's run is published anew, and the broker has not carried out the acknowledgement. Its
    /// next delivery finds the copy under way.
    /// </summary>
    [Fact]
    public async Task AMessageBehindADeadHolder_IsPublishedAnewOnce()
    {
        await using var world = new World(Wait("an answer"));
        await world.CreateAsync();
        Assert.True(await world.Store.Ledgers.TryAcquireLeaseAsync(FlowId, "of-a-dead-process", TimeSpan.FromMinutes(1)));
        var original = World.WakeUp();

        await world.Deliver(redelivered: true, job: original).WaitAsync(Guard);
        await world.Deliver(redelivered: true, job: original).WaitAsync(Guard);

        Assert.Equal(original.JobId, Assert.Single(world.Broker.Jobs).JobId);
        Assert.Empty(world.Requests);
    }

    /// <summary>
    /// The run is set aside while an execution waits in it, and the broker delivers the message of that execution once more.
    /// Should its process end after the run was let go, that message is the only one to continue it. So it is kept, as for a
    /// run that nobody has touched. A message of another job is not: the one of the execution is still there.
    /// </summary>
    [Theory]
    [InlineData("its own", "delays", 1)]
    [InlineData("its own", "does not delay", 0)]
    [InlineData("another", "delays", 0)]
    [InlineData("another", "does not delay", 0)]
    public async Task TheMessageOfAWaitingExecution_IsKept_WhileItsRunIsSetAside(string job, string broker, int copies)
    {
        await using var world = new World(Wait("an answer"), broker == "delays" ? new RecordingDelayedTransport() : null);
        await world.CreateAsync(static ledger => ledger.Status = FlowRunStatus.Suspended);
        var held = World.WakeUp();
        await world.HoldTheLeaseAsync(held);

        var outcome = await Record.ExceptionAsync(() => world.LooksAtAsync(job == "its own" ? held : World.WakeUp(), earlierHoldIsGone: false));

        Assert.Equal(copies, world.Broker.Count);
        if (job == "its own" && copies == 0)
            Assert.True(Assert.IsType<DurableFlowLeaseContendedException>(outcome).IsHeldByOwnJob);
        else
            Assert.Null(outcome);

        // The run is let go by its execution, and still set aside: nothing is left to do for the message.
        await world.LetTheLeaseGoAsync();
        await world.LooksAtAsync(held, earlierHoldIsGone: false);
        Assert.Equal((copies, 0), (world.Broker.Count, world.Requests.Count));
    }

    // ---------------------------------------------------------------------------------------------
    // A ledger that somebody else has written.

    /// <summary>
    /// An operator sets the run aside for some minutes and lets it go on, between two looks of the execution that waits in
    /// it. What that execution stores would be refused from then on, so it gives the run up at its next look, and the
    /// registration of its wait stays for the answer.
    /// </summary>
    [Fact]
    public async Task ARunThatSomebodyElseHasWritten_IsGivenUpAtTheNextLook()
    {
        await using var world = new World(Wait("an answer"));
        await world.CreateAsync();
        var delivery = world.Deliver();
        Assert.True(await world.Clock.ArmsAsync(DurableFlowContext.FirstLedgerLook, DurableFlowContext.FirstLedgerLook));
        await world.WriteAsync(static ledger => ledger.Status = FlowRunStatus.Suspended);
        await world.WriteAsync(static ledger => ledger.Status = FlowRunStatus.Running);
        var armed = world.Clock.Armed;

        world.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        Assert.True(await HappensAsync(() => delivery.IsCompleted || world.Clock.HasArmed(2 * DurableFlowContext.FirstLedgerLook, 2 * DurableFlowContext.FirstLedgerLook, armed)));
        Assert.True(delivery.IsCompleted, "the execution goes on waiting for an answer that it could not store");
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => delivery);
        Assert.Single(await world.RegistrationsAsync());
        var second = world.Deliver();
        await world.WaitsAsync(times: 2);
        await world.AnswerAsync();
        await second.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, world.Requests.Count));
    }

    /// <summary>
    /// A progress report of its own that is on its way while the execution looks is nobody else's write. Nor is it when the store
    /// has taken it and the answer got lost, so that the execution does not know yet.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AReportOfItsOwn_IsNotTakenForSomebodyElses(bool itsAnswerIsLost)
    {
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, async answer =>
        {
            if (answer.Message != "half way")
                return true;
            await flow.ReportProgressAsync("half way there");
            return false;
        }, StepTimeout));
        await world.CreateAsync();
        var delivery = world.Deliver();
        Assert.True(await world.Clock.ArmsAsync(DurableFlowContext.FirstLedgerLook, DurableFlowContext.FirstLedgerLook));
        var write = world.Store.HoldTheNextWrite();
        var answering = world.AnswerAsync("half way");
        await write.Begun.WaitAsync(Guard);

        var reads = world.Store.CurrentReads;
        world.Clock.Advance(DurableFlowContext.FirstLedgerLook);
        Assert.True(await HappensAsync(() => world.Store.CurrentReads > reads), "the execution has not looked at its ledger");
        var armed = world.Clock.Armed;
        write.LetGo(losesItsAnswer: itsAnswerIsLost);
        if (itsAnswerIsLost)
        {
            // It is repeated after a moment, and found.
            Assert.True(await HappensAsync(() => delivery.IsCompleted || world.Clock.HasArmed(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(300), armed)));
            world.Clock.Advance(TimeSpan.FromSeconds(1));
        }

        await answering.WaitAsync(Guard);
        Assert.True(await HappensAsync(() => delivery.IsCompleted || world.Clock.HasArmed(2 * DurableFlowContext.FirstLedgerLook, 2 * DurableFlowContext.FirstLedgerLook)));
        Assert.False(delivery.IsCompleted, "the execution has given its own run up");

        await world.AnswerAsync();
        await delivery.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    // ---------------------------------------------------------------------------------------------
    // A channel that is out of reach when a step comes to its wait.

    /// <summary>
    /// The step has not failed, since its request has not been sent, and the run does not fail over it either, however long the
    /// outage. Other jobs run meanwhile, and the request goes out when the channel is back. The log says so, and not at
    /// every try.
    /// </summary>
    [Fact]
    public async Task AWaitThatTheChannelCannotTakeUp_FailsNothing_AndHoldsUpNobody()
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        other.End();

        await world.PassAsync(TimeSpan.FromMinutes(10));

        Assert.False(delivery.IsCompleted);
        Assert.Empty(world.Requests);
        Assert.InRange(world.Channel.Tries, 2, 200);
        Assert.InRange(world.Log.Entries.Count(static entry => entry.Level >= LogLevel.Warning), 1, 11);
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => world.Requests.Count == 1, atMost: TimeSpan.FromMinutes(1));
        await world.WaitsAsync(times: 2);
        await world.AnswerAsync();
        await delivery.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, 1, 0), (ledger.Status, ledger.Attempts, world.Broker.Count));
    }

    /// <summary>
    /// The channel is back, and another job has the place. The request is flow code's to send, so that waits for the run's
    /// turn, and the time of the step does not run before.
    /// </summary>
    [Fact]
    public async Task TheRequestGoesOutInTheRunsTurn_WithAllOfItsTime()
    {
        await using var world = new World(async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, TimeSpan.FromMinutes(1));
            world.Seen.Enqueue("flow went on");
        });
        world.Channel.IsAway = true;
        await world.CreateAsync();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => world.IsBehindAnotherJob, atMost: TimeSpan.FromMinutes(1));

        world.Clock.Advance(TimeSpan.FromMinutes(3));
        Assert.Empty(world.Requests);
        other.End();
        Assert.True(await HappensAsync(() => delivery.IsCompleted || world.Requests.Count == 1));
        Assert.Single(world.Requests);
        await world.WaitsAsync(times: 2);
        world.Clock.Advance(TimeSpan.FromSeconds(50));
        await world.AnswerAsync();

        await delivery.WaitAsync(Guard);
        Assert.Equal(["other job ended", "flow went on"], world.Seen);
    }

    /// <summary>The run does not wait for its place longer than after any other wait: another replica may have one.</summary>
    [Fact]
    public async Task ARunThatGetsNoPlaceOnceTheChannelIsBack_IsHandedOver()
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Channel.IsAway = false;

        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: 2 * DurableFlowContext.TurnLimit);

        await delivery;
        Assert.Equal((0, 1), (world.Requests.Count, world.Broker.Count));
        Assert.Null((await world.LedgerAsync()).Steps?.GetValueOrDefault("wait")?.PendingCorrelationId);
        Assert.Empty(world.Seen);
        other.End();
        var second = world.Deliver();
        await world.WaitsAsync(times: 2);
        await world.AnswerAsync();
        await second.WaitAsync(Guard);
        Assert.Equal(["other job ended", "flow went on"], world.Seen);
    }

    /// <summary>What ends the wait for the channel is what ends any other wait.</summary>
    [Theory]
    [InlineData("the host stops")]
    [InlineData("the lease is lost")]
    [InlineData("the caller gives up")]
    public async Task TheWaitForTheChannel_EndsLikeAnyOther(string end)
    {
        using var caller = new CancellationTokenSource();
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, StepTimeout, caller.Token);
            }
            catch (OperationCanceledException) when (caller.IsCancellationRequested)
            {
                world.Seen.Enqueue("flow has given up");
            }
        });
        world.Channel.IsAway = true;
        await world.CreateAsync();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        switch (end)
        {
            case "the host stops":
                // The step goes on elsewhere, which costs the message no attempt. Should this very process take the fresh one, that
                // is handed back: passed on again, it would go round for as long as the stop takes.
                world.Host.StopApplication();
                await delivery.WaitAsync(Guard);
                Assert.Equal(1, world.Broker.Count);
                other.End();
                await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => world.Deliver().WaitAsync(Guard));
                Assert.Equal(1, world.Broker.Count);
                break;
            case "the lease is lost":
                world.LoseTheLease();
                await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => delivery.WaitAsync(Guard));
                Assert.Equal(0, world.Broker.Count);
                break;
            default:
                await caller.CancelAsync();
                Assert.True(await HappensAsync(() => world.IsBehindAnotherJob), "flow code hears of it beside another job");
                other.End();
                await delivery.WaitAsync(Guard);
                Assert.Equal(["other job ended", "flow has given up"], world.Seen);
                Assert.Equal(0, world.Broker.Count);
                break;
        }

        Assert.Empty(world.Requests);
        Assert.Null((await world.LedgerAsync()).Steps?.GetValueOrDefault("wait")?.PendingCorrelationId);
    }

    /// <summary>
    /// A step whose request is out has a deadline, and that counts while the channel is away as well. An answer that another
    /// process has recovered by then is as good as one that arrived here. The deadline is no whole number of milliseconds, and timers are.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadlineThatPassesWhileTheChannelIsAway_EndsTheStep_UnlessItIsAnswered(bool answered)
    {
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, TimeSpan.FromMinutes(20));
                world.Seen.Enqueue("flow went on");
            }
            catch (TimeoutException)
            {
                world.Seen.Enqueue("nobody has answered");
            }
        });
        world.Channel.IsAway = true;
        await world.CreateAsync(world.AsksEarlier(TimeSpan.FromMinutes(20) + TimeSpan.FromMicroseconds(300)));
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        if (answered)
            await world.RecoverAsync(EarlierRequest);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);

        await world.PassUntilAsync(() => world.IsBehindAnotherJob, atMost: TimeSpan.FromMinutes(21));
        Assert.Empty(world.Seen);
        other.End();

        await delivery.WaitAsync(Guard);
        Assert.Equal(["other job ended", answered ? "flow went on" : "nobody has answered"], world.Seen);
        var step = (await world.LedgerAsync()).Steps!["wait"];
        Assert.Equal((answered, !answered, 0), (step.Completed, step.Faulted, world.Requests.Count));
    }

    /// <summary>
    /// A server may leave a call that is not allowed without an answer, and a missing permission looks like an outage then. Nobody
    /// brings that back, so the attempt fails after an hour and counts, and the log has named the possibility long before.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChannelThatNeverTakesTheWaitUp_EndsTheAttemptAfterAnHour(bool requestIsOut)
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync(requestIsOut ? world.AsksEarlier(TimeSpan.FromDays(1)) : null);
        var started = world.Clock.GetUtcNow();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);

        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: TimeSpan.FromMinutes(62), stride: TimeSpan.FromSeconds(50));

        Assert.InRange(world.Clock.GetUtcNow() - started, TimeSpan.FromMinutes(59), TimeSpan.FromMinutes(62));
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => delivery);
        Assert.Contains("permission", failure.Message, StringComparison.Ordinal);
        Assert.IsType<TimeoutException>(failure.InnerException);
        var warnings = world.Log.Entries.Where(static entry => entry.Level == LogLevel.Warning && entry.Message.Contains("out of reach", StringComparison.Ordinal)).ToArray();
        Assert.InRange(warnings.Length, 2, 6);
        Assert.DoesNotContain("permission", warnings[0].Message, StringComparison.Ordinal);
        Assert.Contains("permission", warnings[1].Message, StringComparison.Ordinal);
        Assert.Equal((0, 0), (world.Broker.Count, world.Seen.Count));
        Assert.Empty(world.Requests);
        Assert.Equal(1, (await world.LedgerAsync()).AttemptsWithoutProgress);
    }

    /// <summary>The wait for the channel is a wait like any other: the run is not to be left without a message that wakes it up.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitForTheChannelThatOutlastsItsMessage_GoesOnUnderAFreshOne(bool requestIsOut)
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync(requestIsOut ? world.AsksEarlier(TimeSpan.FromDays(1)) : null);
        var first = world.Deliver(TimeSpan.FromMinutes(40));
        await world.WaitsForTheChannelAsync(first);

        await world.PassUntilAsync(() => first.IsCompleted, atMost: TimeSpan.FromMinutes(39));

        await first;
        Assert.Null(Assert.Single(world.Broker.Jobs).NotBeforeUtc);
        Assert.Equal(FlowRunStatus.Running, (await world.LedgerAsync()).Status);
        Assert.Empty(world.Requests);

        world.Channel.IsAway = false;
        var second = world.Deliver(TimeSpan.FromMinutes(40));
        await world.WaitsAsync(times: 1);
        await world.AnswerAsync("yes", requestIsOut ? EarlierRequest : null);

        await second.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, requestIsOut ? 0 : 1), ((await world.LedgerAsync()).Status, world.Requests.Count));
    }

    /// <summary>
    /// One server often has the ledgers, too, and is away for longer than the lease of the run lasts. Nobody else can have taken
    /// the run over meanwhile, and it has only waited. So it goes on where it was, whichever of the two is back first.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task WhileTheFlowStoreIsAwayAsWell_TheRunWaitsForBoth(bool requestIsOut, bool storeIsBackFirst)
    {
        await using var world = new World(Wait("an answer"), lease: TimeSpan.FromMinutes(1));
        world.Channel.IsAway = true;
        await world.CreateAsync(requestIsOut ? world.AsksEarlier(TimeSpan.FromDays(1)) : null);
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        world.Store.Down = true;
        await world.PassAsync(TimeSpan.FromMinutes(3));

        world.Channel.IsAway = storeIsBackFirst;
        world.Store.Down = !storeIsBackFirst;
        await world.PassAsync(TimeSpan.FromMinutes(1));
        Assert.Empty(world.Requests);
        world.Channel.IsAway = world.Store.Down = false;
        await world.PassUntilAsync(() => delivery.IsCompleted || (world.Channel.Waits > 0 && (requestIsOut || !world.Requests.IsEmpty)), atMost: TimeSpan.FromMinutes(1));

        Assert.False(delivery.IsCompleted, $"the attempt has ended: {delivery.Exception?.InnerException?.Message}");
        await world.PassAsync(TimeSpan.FromMinutes(1));
        await world.AnswerAsync("yes", requestIsOut ? EarlierRequest : null);
        await delivery.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, 1), (ledger.Status, ledger.Attempts));
    }

    /// <summary>
    /// The time of a step is counted from its request. The channel is back and the run has its wait there, but the request has to
    /// wait for the flow store, for longer than the step may take.
    /// </summary>
    [Fact]
    public async Task AStepWhoseRequestHadToWaitForTheFlowStore_HasAllOfItsTime()
    {
        await using var world = new World(
            (flow, world) => flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, TimeSpan.FromMinutes(2)), lease: TimeSpan.FromMinutes(1));
        world.Channel.IsAway = true;
        await world.CreateAsync();
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        world.Store.Down = true;
        await world.PassAsync(TimeSpan.FromMinutes(2));
        world.Channel.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(3));
        world.Store.Down = false;
        await world.PassUntilAsync(() => delivery.IsCompleted || !world.Requests.IsEmpty, atMost: TimeSpan.FromMinutes(1));

        // Not all of the two minutes: on a busy machine some time goes by between the start of the wait and the request.
        await world.PassAsync(TimeSpan.FromMinutes(1));
        Assert.False(delivery.IsCompleted, $"the attempt has ended: {delivery.Exception?.InnerException?.Message}");
        await world.AnswerAsync();

        await delivery.WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, world.Requests.Count));
    }

    /// <summary>The request is out, so nothing of flow code is needed: the wait goes on as soon as the channel is back, whoever has the place.</summary>
    [Fact]
    public async Task AWaitWhoseRequestIsOut_GoesOnBesideOtherJobs_OnceTheChannelIsBack()
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync(world.AsksEarlier(TimeSpan.FromDays(1)));
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var other = world.StartAnotherJob();
        await other.Runs.WaitAsync(Guard);
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => world.Channel.Waits == 1, atMost: TimeSpan.FromMinutes(1));

        await world.AnswerAsync("yes", EarlierRequest);
        Assert.True(await HappensAsync(() => world.IsBehindAnotherJob), "the answer was not heard");
        other.End();

        await delivery.WaitAsync(Guard);
        Assert.Equal(["other job ended", "flow went on"], world.Seen);
        Assert.Empty(world.Requests);
        Assert.Equal(1, (await world.LedgerAsync()).Attempts);
    }

    /// <summary>
    /// The channel takes its time over a wait and cannot be told to stop. A host that stops does not wait for it. And what
    /// such a wait has received by the time it comes about the channel has handed out for good, so it is stored for the next process.
    /// One that is too large ends the run: the next process would send the request again, and get the same answer.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitThatComesAboutTooLate_IsTakenBack_AndItsAnswerIsStored(bool isTooLarge)
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.IsAway = true;
        await world.CreateAsync(world.AsksEarlier(TimeSpan.FromDays(1)));
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var (asked, answers) = (Signal(), Signal());
        world.Channel.BeforeAWaitIsThere = async () =>
        {
            asked.TrySetResult();
            await answers.Task;
            await (isTooLarge ? world.RefuseTooLargeAsync(EarlierRequest) : world.AnswerAsync("yes", EarlierRequest));
        };
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => asked.Task.IsCompleted, atMost: TimeSpan.FromMinutes(1));

        world.Host.StopApplication();
        await delivery.WaitAsync(Guard);
        Assert.Equal(1, world.Broker.Count);
        var untouched = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Running, false, false), (untouched.Status, untouched.Steps!["wait"].Completed, untouched.Steps["wait"].Faulted));
        answers.SetResult();

        Assert.True(
            await HappensAsync(async () => await world.LedgerAsync() is var ledger && (isTooLarge ? ledger.Status == FlowRunStatus.Failed : ledger.Steps!["wait"].Completed)),
            isTooLarge ? "the next process sends the request again" : "the answer is lost");
        Assert.Empty(world.Seen);
    }

    /// <summary>
    /// The channel hands the answer to a wait that it has not confirmed yet, and by the time it does the step has timed out. Flow
    /// code has heard of that and may have undone its work, so what the wait brings changes nothing any more. (Pins the limit;
    /// passes before.)
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitThatComesAboutAfterTheTimeout_DoesNotOverruleWhatTheFlowHasHeard(bool isTooLarge)
    {
        var (hears, goesOn) = (Signal(), Signal());
        await using var world = new World(async (flow, world) =>
        {
            await Assert.ThrowsAsync<TimeoutException>(() => flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, StepTimeout));
            hears.SetResult();
            await goesOn.Task;
            await flow.StepAsync("undo", () =>
            {
                world.Seen.Enqueue("undone");
                return Task.CompletedTask;
            });
        });
        world.Channel.IsAway = true;
        await world.CreateAsync(world.AsksEarlier(TimeSpan.FromMinutes(5)));
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var (answered, confirms) = (Signal(), Signal());
        world.Channel.BeforeAWaitIsThere = async () =>
        {
            await (isTooLarge ? world.RefuseTooLargeAsync(EarlierRequest) : world.AnswerAsync("yes", EarlierRequest));
            answered.TrySetResult();
            await confirms.Task;
        };
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => answered.Task.IsCompleted, atMost: TimeSpan.FromMinutes(1));
        await world.PassUntilAsync(() => hears.Task.IsCompleted, atMost: TimeSpan.FromMinutes(5));

        var logged = world.Log.Entries.Count;
        confirms.SetResult();
        Assert.True(
            await HappensAsync(() => world.Log.Entries.Skip(logged).Any(static entry => entry.Message.Contains(EarlierRequest, StringComparison.Ordinal))),
            "nobody has looked at what the wait has brought");
        goesOn.SetResult();
        await delivery.WaitAsync(Guard);

        Assert.Equal(["undone"], world.Seen);
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, false, true), (ledger.Status, ledger.Steps!["wait"].Completed, ledger.Steps["wait"].Faulted));
    }

    /// <summary>
    /// The flow has given the wait up by its own token and works on, in its place. The wait comes about after that, with the
    /// answer, and the store does not take it at once. That is not the flow's to wait for, so nobody gets its place. The same
    /// where the ledger has no room for the answer, and the store is away when it is to be told that.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitThatComesAboutTooLate_DoesNotGiveAwayThePlaceOfTheFlowAtWork(bool hasNoRoom)
    {
        using var patience = new CancellationTokenSource();
        var (works, done) = (Signal(), Signal());
        await using var world = new World(async (flow, world) =>
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, StepTimeout, patience.Token));
            works.SetResult();
            await done.Task;
            world.Seen.Enqueue("flow went on");
        });
        world.Channel.IsAway = true;
        await world.CreateAsync(world.AsksEarlier(TimeSpan.FromDays(1)));
        var delivery = world.Deliver();
        await world.WaitsForTheChannelAsync(delivery);
        var (asked, answers) = (Signal(), Signal());
        world.Channel.BeforeAWaitIsThere = async () =>
        {
            asked.TrySetResult();
            await answers.Task;
            await world.AnswerAsync("yes", EarlierRequest);
        };
        world.Channel.IsAway = false;
        await world.PassUntilAsync(() => asked.Task.IsCompleted, atMost: TimeSpan.FromMinutes(1));
        await patience.CancelAsync();
        await works.Task.WaitAsync(Guard);
        var other = world.StartAnotherJob();

        world.Store.HasNoRoomForAnswers = hasNoRoom;
        world.Store.Down = !hasNoRoom;
        var armed = world.Clock.Armed;
        answers.SetResult();

        Assert.True(await world.Clock.ArmsAsync(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(300), armed), "the answer is not offered again");
        Assert.True(world.HasItsPlace, "another job may start beside the flow");
        world.Store.Down = world.Store.HasNoRoomForAnswers = false;
        done.SetResult();
        await delivery.WaitAsync(Guard);
        await other.Runs.WaitAsync(Guard);
        other.End();
        Assert.Equal("flow went on", world.Seen.First());
    }

    /// <summary>Whatever else a channel refuses a wait for ends the attempt at once: waiting would not help.</summary>
    [Fact]
    public async Task AChannelThatRefusesAWait_EndsTheAttempt()
    {
        await using var world = new World(Wait("an answer"));
        world.Channel.RefusesWith = new InvalidOperationException("the connection pool is exhausted");
        await world.CreateAsync();

        var refusal = await Record.ExceptionAsync(() => world.Deliver().WaitAsync(Guard));

        Assert.Same(world.Channel.RefusesWith, refusal);
        Assert.Equal(1, world.Channel.Tries);
    }

    // ---------------------------------------------------------------------------------------------
    // A delivery that has waited for the store, and a message that is somebody else's by now.

    /// <summary>
    /// The flow store was away. Meanwhile the broker has given the message to another worker as well, as SQS does when its visibility
    /// timeout is over. That one was faster, has taken the run a step further and has settled the message. If the run went on here,
    /// nothing would wake it up after the end of this process, and a wake-up that comes meanwhile would leave it to this execution. So it
    /// goes on under a fresh message. Not where the run is as it was, nor after a moment.
    /// </summary>
    [Theory]
    [InlineData(120, true, true)]
    [InlineData(120, false, false)]
    [InlineData(1, true, false)]
    public async Task ARunThatHasGoneOnWhileItsDeliveryWaited_GoesOnUnderAFreshMessage(int seconds, bool hasGoneOn, bool isFresh)
    {
        await using var world = new World(static (_, world) =>
        {
            world.Seen.Enqueue("flow code");
            return Task.CompletedTask;
        });
        await world.CreateAsync();
        world.Store.Down = true;
        var delivery = world.Deliver();
        await world.PassAsync(TimeSpan.FromSeconds(seconds));
        if (hasGoneOn)
            await world.WriteAsync(static ledger => ledger.LastMessage = "a step further");
        world.Store.Down = false;

        await world.PassUntilAsync(() => delivery.IsCompleted, atMost: TimeSpan.FromMinutes(1));

        await delivery;
        Assert.Equal((isFresh ? 1 : 0, isFresh ? 0 : 1), (world.Broker.Count, world.Seen.Count));
        if (!isFresh)
            return;

        Assert.Equal((FlowRunStatus.Running, 0), ((await world.LedgerAsync()).Status, (await world.LedgerAsync()).Attempts));
        Assert.Null((await world.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
        await world.Deliver(job: world.Broker.Jobs[0]).WaitAsync(Guard);
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync()).Status, world.Seen.Count));
    }

    // ---------------------------------------------------------------------------------------------
    // A place that has gone to the next attempt.

    /// <summary>
    /// The first attempt of a flow has failed while its trigger hung, and the in-memory transport runs the next one in the same
    /// place. When the trigger returns after all, the place is not its step's to give away any more: with one worker a second
    /// job would run beside flow code.
    /// </summary>
    [Fact]
    public async Task ATriggerThatReturnsLate_DoesNotGiveAwayThePlaceOfTheNextAttempt()
    {
        var clock = new TellingClock();
        var (asked, letTheTriggerGo, works, letTheWorkEnd) = (Signal(), Signal(), Signal(), Signal());
        var late = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;
        var script = new Script(async flow =>
        {
            if (Interlocked.Increment(ref runs) == 1)
            {
                _ = AskAsync();
                await asked.Task;
                throw new IOException("the first attempt fails");
            }

            await flow.StepAsync("work", () =>
            {
                works.SetResult();
                return letTheWorkEnd.Task;
            });

            async Task AskAsync()
                => late.SetResult(await Record.ExceptionAsync(() => flow.AwaitStepAsync<OperationResult>("ask", _ =>
                {
                    asked.SetResult();
                    return letTheTriggerGo.Task;
                }, TimeSpan.FromHours(1))));
        });
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<TimeProvider>(clock).AddSingleton(script);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows(static options =>
        {
            options.ExecutionLeaseDuration = TimeSpan.FromDays(1);
            options.ExecutionLeaseRenewInterval = TimeSpan.FromHours(8);
        }).WithDurableFlow<ScriptedFlow, ParkInput>();
        await using var provider = services.BuildServiceProvider();
        var host = provider.GetServices<IHostedService>().OfType<InMemoryWorkerHost>().Single();
        await host.StartAsync(CancellationToken.None);
        await provider.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, ParkInput>(new ParkInput(7), FlowId);
        await asked.Task.WaitAsync(Guard);

        // A minute at a time at most: the step's own hour must not be over before.
        var end = clock.GetUtcNow() + TimeSpan.FromMinutes(50);
        while (!works.Task.IsCompleted && clock.GetUtcNow() < end)
            await clock.StepAsync(clock.GetUtcNow() + DurableFlowContext.TriggerLimit, () => works.Task.IsCompleted);
        Assert.True(works.Task.IsCompleted, "the second attempt never began");
        var places = provider.GetRequiredService<InMemoryWorkerTransport>().Slots;
        Assert.Equal((0, 0), (places.Waiting, places.Room));

        letTheTriggerGo.SetResult();
        Assert.NotNull(await late.Task.WaitAsync(Guard));

        // The flow is at work in the only place. Were it taken for one that only waits, the next job would run beside it.
        Assert.Equal((0, 0), (places.Waiting, places.Room));
        letTheWorkEnd.SetResult();
        Assert.True(await HappensAsync(() => places.Room == 1), "the second attempt never ended");
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>A flow with one long wait.</summary>
    private static Func<IDurableFlowContext, World, Task> Wait(string waitsFor, TimeSpan timer = default) => async (flow, world) =>
    {
        await (waitsFor == "a timer"
            ? flow.DelayAsync("wait", timer)
            : flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: StepTimeout));
        world.Seen.Enqueue("flow went on");
    };

    /// <summary>A flow with one long wait, whose predicate takes its time over the message "half way" and reports it.</summary>
    private static Func<IDurableFlowContext, World, Task> WaitWithProgress(TaskCompletionSource judging, TaskCompletionSource judged)
        => (flow, world) => flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, async answer =>
        {
            if (answer.Message != "half way")
                return true;
            judging.SetResult();
            await judged.Task;
            await flow.ReportProgressAsync("half way there");
            return false;
        }, StepTimeout);

    private static Task<bool> HappensAsync(Func<bool> condition) => HappensAsync(() => Task.FromResult(condition()));

    private static async Task<bool> HappensAsync(Func<Task<bool>> condition)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!await condition())
        {
            if (TimeProvider.System.GetElapsedTime(started) > Guard)
                return false;
            await Task.Delay(1);
        }

        return true;
    }

    /// <summary>The transport of a broker that replaces the messages of waiting flows itself.</summary>
    private sealed class CaringTransport : RecordingTransport, IWorkerTransportInFlightLimit, ILooksAfterWaitingFlows
    {
        public TimeSpan? MaxInFlightDuration => TimeSpan.FromHours(3);

        public bool LooksAfterWaitingFlows => true;
    }

    /// <summary>A transport that lets the test act right before a job is published.</summary>
    private sealed class HookedTransport : RecordingTransport, IWorkerTransport
    {
        public Func<Task> BeforePublish { get; set; } = static () => Task.CompletedTask;

        async Task IWorkerTransport.PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken)
        {
            await BeforePublish();
            await PublishAsync(job, cancellationToken);
        }
    }

    /// <summary>The virtual clock, which knows for how long each of its timers was armed.</summary>
    internal sealed class TellingClock : TimeProvider
    {
        private readonly VirtualTimeProvider _inner = new();
        private readonly List<TimeSpan> _armed = [];
        private readonly List<Timer> _live = [];

        public override DateTimeOffset GetUtcNow() => _inner.GetUtcNow();

        public override TimeZoneInfo LocalTimeZone => _inner.LocalTimeZone;

        public override long TimestampFrequency => _inner.TimestampFrequency;

        public override long GetTimestamp() => _inner.GetTimestamp();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new Timer(this, dueTime, IsPause(state));
            lock (_armed)
                _live.Add(timer);
            timer.Inner = _inner.CreateTimer(_ =>
            {
                timer.End();
                callback(state);
            }, null, dueTime, period);

            // Not before it runs: a test that waits for it moves the clock at once.
            lock (_armed)
                _armed.Add(dueTime);
            return timer;
        }

        /// <summary>How many timers there have been.</summary>
        public int Armed
        {
            get { lock (_armed) return _armed.Count; }
        }

        /// <summary>For how long one was armed, about so long and behind the first <paramref name="since"/> of them; <c>null</c> without one.</summary>
        public TimeSpan? Span(TimeSpan least, TimeSpan most, int since = 0)
        {
            lock (_armed)
                return _armed.Skip(since).Where(time => time >= least && time <= most).Select(static time => (TimeSpan?)time).FirstOrDefault();
        }

        public bool HasArmed(TimeSpan least, TimeSpan most, int since = 0) => Span(least, most, since) is not null;

        /// <summary>Waits until one is, for as long as that can take.</summary>
        public Task<bool> ArmsAsync(TimeSpan least, TimeSpan most, int since = 0) => HappensAsync(() => HasArmed(least, most, since));

        public void Advance(TimeSpan time) => _inner.Advance(time);

        /// <summary>
        /// Goes to the next timer, but no further than <paramref name="end"/>, and leaves whoever is woken a moment to arm the
        /// next one. Where that is not enough, more of the virtual time goes by than would have to. But never while a call
        /// to a store is under way: what the engine allows it at most is not the next thing to happen.
        /// </summary>
        /// <param name="end">Where to stop.</param>
        /// <param name="done">What ends the moment early.</param>
        /// <param name="atLeast">How far to go in any case, for a long time in which the same happens over and over.</param>
        public async Task StepAsync(DateTimeOffset end, Func<bool> done, TimeSpan atLeast = default)
        {
            Assert.True(await HappensAsync(() => done() || IsNoCallUnderWay()), "a store does not answer");

            // A run that waits looks at its ledger every quarter of an hour at least. Without a timer that soon it is still at work, as
            // a rule, and on a busy machine that takes a while. All of the time would be over in one leap then.
            for (var looks = 0; looks < 500 && !done() && !(_inner.NextTimerDueAt <= GetUtcNow() + DurableFlowContext.MaxLedgerLookGap); looks++)
                await Task.Delay(1);
            if (done())
                return;

            var armed = Armed;
            var least = GetUtcNow() + atLeast;
            var next = _inner.NextTimerDueAt ?? end;
            if (next < least)
                next = least;
            _inner.AdvanceTo(next < end ? next : end);
            for (var looks = 0; looks < 100 && Armed == armed && !done(); looks++)
                await Task.Delay(1);
            do
            {
                armed = Armed;
                await Task.Delay(2);
            }
            while (Armed != armed);
        }

        // By the limits that the engine sets such calls. A pause of the engine has an element of chance, and once in some
        // thousand times it is just as long.
        private bool IsNoCallUnderWay()
        {
            lock (_armed)
                return !_live.Exists(static timer => !timer.IsPause && (timer.Span == FlowExecutionLease.DisposeJoinLimit || timer.Span == TimeSpan.FromSeconds(10)));
        }

        /// <summary>Whether the timer is that of a <c>Task.Delay</c>, and not the limit of a call (<c>Task.WaitAsync</c>).</summary>
        private static bool IsPause(object? state) => state is Task && state.GetType().Name.Contains("Delay", StringComparison.Ordinal);

        private sealed class Timer(TellingClock clock, TimeSpan span, bool isPause) : ITimer
        {
            public TimeSpan Span => span;

            public bool IsPause => isPause;

            public ITimer? Inner { get; set; }

            public void End()
            {
                lock (clock._armed)
                    clock._live.Remove(this);
            }

            public bool Change(TimeSpan dueTime, TimeSpan period) => Inner!.Change(dueTime, period);

            public void Dispose()
            {
                End();
                Inner!.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    /// <summary>One subscriber with one place, and one run among its jobs.</summary>
    private sealed class World : IAsyncDisposable
    {
        private static readonly TimeSpan RenewInterval = TimeSpan.FromDays(1);

        private readonly DeliverySlots _slots = new(places: 1, waitingLimit: 10);
        private readonly List<Job> _jobs = [];
        private readonly ServiceProvider _services;
        private volatile DeliverySlot? _latest;
        private int _waits;
        private int _armedBefore;

        public World(Func<IDurableFlowContext, World, Task> flow, RecordingTransport? broker = null, bool recovers = true, TimeSpan progressInterval = default, TimeSpan? lease = null)
        {
            Broker = broker ?? new RecordingTransport();
            Store = new WatchedStore(new InMemoryFlowStateStore(Clock));
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<ILogger<DurableFlowExecutor>>(Log);
            services.AddSingleton<TimeProvider>(Clock);
            services.AddSingleton<IHostApplicationLifetime>(Host);
            services.AddSingleton(new Script(context => flow(context, this)));
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options =>
                {
                    options.ExecutionLeaseDuration = lease ?? RenewInterval * 3;
                    options.ExecutionLeaseRenewInterval = options.ExecutionLeaseDuration / 3;
                    options.ProgressPersistenceInterval = progressInterval;
                })
                .WithDurableFlow<ScriptedFlow, ParkInput>();
            services.AddSingleton<IWorkerTransport>(Broker);
            services.AddSingleton<IFlowStateStore>(Store);
            services.Replace(ServiceDescriptor.Singleton<IRecoverableAsyncResponseSubscriber>(
                provider => new FarChannel(provider.GetRequiredService<InMemoryAsyncResponseChannel>(), recovers)));
            _services = services.BuildServiceProvider();
            Channel = (FarChannel)_services.GetRequiredService<IRecoverableAsyncResponseSubscriber>();
        }

        public TellingClock Clock { get; } = new();

        public StoppingHost Host { get; } = new();

        public RecordingTransport Broker { get; }

        public WatchedStore Store { get; }

        public FarChannel Channel { get; }

        public CapturingLogger<DurableFlowExecutor> Log { get; } = new();

        /// <summary>How often a delivery has given its place away to wait.</summary>
        public int Waits => Volatile.Read(ref _waits);

        /// <summary>Whether the run has the one place there is, and does not only wait in it.</summary>
        public bool HasItsPlace => _latest?.State is DeliverySlotState.Running;

        /// <summary>Whether the run could go on, and another job has the place.</summary>
        public bool IsBehindAnotherJob => _latest?.State is DeliverySlotState.Returning;

        /// <summary>What the jobs have done, in this order.</summary>
        public ConcurrentQueue<string> Seen { get; } = new();

        /// <summary>The correlation ids of the requests that were sent.</summary>
        public ConcurrentQueue<string> Requests { get; } = new();

        public Task AskAsync(string correlationId)
        {
            Requests.Enqueue(correlationId);
            return Task.CompletedTask;
        }

        public Task AnswerAsync() => AnswerAsync("yes");

        public Task AnswerAsync(string message, string? request = null)
            => _services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = message }, request ?? Requests.Last());

        /// <summary>The ingress has refused the answer for its size, and says so in its place.</summary>
        public Task RefuseTooLargeAsync(string request)
            => _services.GetRequiredService<IAsyncResponsePublisher>().SetException(OversizedResponse.Mark(new InvalidDataException("the response is too large")), request);

        /// <summary>The answer to a request has arrived at another process, where nobody waits for it.</summary>
        public Task RecoverAsync(string correlationId)
            => _services.GetRequiredService<IDurableFlowExecutor>().RecoverAsync(FlowId, new OperationResult { Status = OperationStatus.Completed, Message = "yes" }, correlationId);

        public Task<IReadOnlyList<RecoveryState>> RegistrationsAsync()
            => _services.GetRequiredService<IRecoveryStateStore>().GetAllAsync(Requests.Last());

        public async Task CreateAsync(Action<FlowState>? change = null)
        {
            var ledger = State(FlowId);
            ledger.FlowTypeName = typeof(ScriptedFlow).FullName;
            change?.Invoke(ledger);
            Assert.True(await Store.TryCreateAsync(FlowId, ledger, TimeSpan.FromDays(60)));
        }

        /// <summary>For a ledger: an earlier execution has sent the request, and has died waiting.</summary>
        public Action<FlowState> AsksEarlier(TimeSpan left) => ledger => ledger.Steps = new()
        {
            ["wait"] = new() { PendingCorrelationId = EarlierRequest, AwaitDeadlineUtc = Clock.GetUtcNow().UtcDateTime + left }
        };

        /// <summary>Somebody else writes the ledger, without the lease of the run.</summary>
        public async Task WriteAsync(Action<FlowState> change)
            => Assert.True(await FlowStateConcurrency.MutateAsync(Store.Ledgers, FlowId, TimeSpan.FromDays(60), Clock, ledger =>
            {
                change(ledger);
                return true;
            }));

        /// <summary>The subscriber takes a wake-up of the run. Ends with what that delivery ends with.</summary>
        /// <param name="messageLeft">After how long the broker drops the message.</param>
        /// <param name="redelivered">Whether it has been delivered before.</param>
        /// <param name="job">What it carries; a job of its own if not given.</param>
        /// <param name="earlierHoldIsGone">Whether nobody can settle the earlier deliveries any more.</param>
        public Task Deliver(TimeSpan? messageLeft = null, bool redelivered = false, WorkerJobEnvelope? job = null, bool earlierHoldIsGone = false)
        {
            var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = _slots.RunAsync(async () =>
            {
                var slot = DeliverySlot.Current!;
                _latest = slot;
                slot.IsRedelivery = redelivered;
                slot.EarlierHoldIsGone = earlierHoldIsGone;
                slot.MessageEndsUtc = messageLeft is { } left ? Clock.GetUtcNow().UtcDateTime + left : null;
                slot.BeginsToWait = () =>
                {
                    Volatile.Write(ref _armedBefore, Clock.Armed);
                    Interlocked.Increment(ref _waits);
                };
                await DeliverySlot.TakeTurnAsync();
                try
                {
                    using var scope = WorkerJobScope.Enter(job ?? WakeUp());
                    await _services.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(FlowId);
                    ended.SetResult();
                }
                catch (Exception ex)
                {
                    ended.SetException(ex);
                }
            });
            return ended.Task;
        }

        /// <summary>A wake-up of the run, as a job of its own.</summary>
        public static WorkerJobEnvelope WakeUp() => new()
        {
            Call = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.ExecuteAsync(FlowId)),
            JobId = Guid.NewGuid().ToString("N")
        };

        private string? _heldLease;

        /// <summary>Another process executes the run for this job.</summary>
        public async Task HoldTheLeaseAsync(WorkerJobEnvelope job)
        {
            _heldLease = FlowLeaseContention.NewLeaseId(FlowLeaseContention.JobTag(job.JobId));
            Assert.True(await Store.Ledgers.TryAcquireLeaseAsync(FlowId, _heldLease, 3 * RenewInterval));
        }

        public Task LetTheLeaseGoAsync() => Store.Ledgers.ReleaseLeaseAsync(FlowId, _heldLease!);

        /// <summary>
        /// The message is delivered once more while another process may hold the run. Where one does, it renews its lease
        /// between two polls of this delivery.
        /// </summary>
        public async Task LooksAtAsync(WorkerJobEnvelope job, bool earlierHoldIsGone = true)
        {
            var poll = TimeSpan.FromSeconds(2);
            var armed = Clock.Armed;
            var look = Deliver(redelivered: true, job: job, earlierHoldIsGone: earlierHoldIsGone);
            for (var polls = 0; polls < 3; polls++)
            {
                Assert.True(await HappensAsync(() => look.IsCompleted || Clock.HasArmed(poll, poll, armed)), "the delivery neither ends nor waits");
                if (look.IsCompleted)
                    break;
                armed = Clock.Armed;
                Clock.Advance(TimeSpan.FromMilliseconds(1)); // a renewed lease ends later than the one before
                await Store.Ledgers.TryRenewLeaseAsync(FlowId, _heldLease!, 3 * RenewInterval);
                Clock.Advance(poll);
            }

            await look.WaitAsync(Guard);
        }

        /// <summary>The run waits, and this is how long it is going to do so before it takes a fresh message.</summary>
        public async Task<TimeSpan> HopAsync()
        {
            Assert.True(await Clock.ArmsAsync(Life * 0.4, Life / 2), "nothing is going to end this delivery before its message does");
            return Clock.Span(Life * 0.4, Life / 2)!.Value;
        }

        /// <summary>The run waits for an answer, for the so-manieth time that it waits at all, and is going to look at its ledger in a minute.</summary>
        public async Task WaitsAsync(int times)
        {
            Assert.True(await HappensAsync(() => Waits >= times), $"the run has waited only {Waits} times");
            Assert.True(await Clock.ArmsAsync(DurableFlowContext.FirstLedgerLook, DurableFlowContext.FirstLedgerLook, Volatile.Read(ref _armedBefore)));
        }

        /// <summary>The run has come to its wait, and the channel cannot take that up.</summary>
        public async Task WaitsForTheChannelAsync(Task delivery)
        {
            Assert.True(await HappensAsync(() => delivery.IsCompleted || Waits == 1), "the run holds its place while the channel is away");
            Assert.False(delivery.IsCompleted, $"the outage of the channel has ended the attempt: {delivery.Exception?.InnerException?.Message}");
        }

        /// <summary>So much time passes, from timer to timer.</summary>
        public async Task PassAsync(TimeSpan time)
        {
            var end = Clock.GetUtcNow() + time;
            while (Clock.GetUtcNow() < end)
                await Clock.StepAsync(end, static () => false);
        }

        public async Task PassUntilAsync(Func<bool> done, TimeSpan atMost, TimeSpan stride = default)
        {
            var end = Clock.GetUtcNow() + atMost;
            while (!done() && Clock.GetUtcNow() < end)
                await Clock.StepAsync(end, done, stride);
            Assert.True(await HappensAsync(done), $"it has not happened in {atMost}");
        }

        /// <summary>Another worker has the run: the next renewal finds the lease gone.</summary>
        public void LoseTheLease()
        {
            Store.Ledgers.ExpireAllLeases();
            Clock.Advance(RenewInterval);
        }

        /// <summary>The subscriber takes another job, which runs until the test ends it.</summary>
        public Job StartAnotherJob()
        {
            var job = new Job();
            _jobs.Add(job);
            _ = _slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                await job.RunAsync();
                Seen.Enqueue("other job ended");
            });
            return job;
        }

        public async Task<FlowState> LedgerAsync()
            => await Store.Ledgers.LoadAsync(FlowId) ?? throw new InvalidOperationException("The ledger is gone.");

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
        private readonly TaskCompletionSource _runs = Signal();
        private readonly TaskCompletionSource _ends = Signal();

        public Task Runs => _runs.Task;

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

    /// <summary>The in-memory channel behind a connection that the test can cut.</summary>
    /// <param name="inner">The channel.</param>
    /// <param name="recovers">Whether a wait can end and leave its registration for the answer.</param>
    private sealed class FarChannel(IRecoverableAsyncResponseSubscriber inner, bool recovers) : IRecoverableAsyncResponseSubscriber
    {
        private int _tries;
        private int _waits;

        public volatile bool IsAway;

        public volatile Exception? RefusesWith;

        /// <summary>What happens once a wait is registered, and before whoever asked for it is told.</summary>
        public Func<Task> BeforeAWaitIsThere { get; set; } = static () => Task.CompletedTask;

        /// <summary>How often a wait was to be registered, and how often it was.</summary>
        public int Tries => Volatile.Read(ref _tries);

        public int Waits => Volatile.Read(ref _waits);

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(
            string correlationId,
            Func<T, ValueTask<bool>>? completionPredicate = null,
            TimeSpan? timeout = null) where T : IAsyncResponsePayload
            => CreateRecoverableResponseWaiter(correlationId, null, null, completionPredicate, timeout);

        public async Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
            string correlationId,
            ReflectionCallDto? resumeCallback = null,
            ReflectionCallDto? failureCallback = null,
            Func<T, ValueTask<bool>>? completionPredicate = null,
            TimeSpan? timeout = null) where T : IAsyncResponsePayload
        {
            // Ends a loop that makes no pause, in which no time would pass either.
            if (Interlocked.Increment(ref _tries) > 10_000)
                throw new InvalidOperationException("the channel is asked again and again without a pause");
            if (RefusesWith is { } refusal)
                throw refusal;
            if (IsAway)
            {
                var outage = new TimeoutException("the channel has not answered");
                ChannelOutage.Mark(outage);
                throw outage;
            }

            var waiter = await inner.CreateRecoverableResponseWaiter(correlationId, resumeCallback, failureCallback, completionPredicate, timeout);
            await BeforeAWaitIsThere();
            Interlocked.Increment(ref _waits);
            return recovers ? waiter : new PlainWaiter<T>(waiter);
        }

        private sealed class PlainWaiter<T>(IAsyncResponseWaiter<T> waiter) : IAsyncResponseWaiter<T> where T : IAsyncResponsePayload
        {
            public Task<T> ResponseTask => waiter.ResponseTask;

            public ValueTask DisposeAsync() => waiter.DisposeAsync();
        }
    }

    /// <summary>The in-memory flow store, which can be away, or take its time over a write.</summary>
    private sealed class WatchedStore(InMemoryFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private HeldWrite? _held;
        private int _currentReads;

        public InMemoryFlowStateStore Ledgers => inner;

        public volatile bool Down;

        /// <summary>A write that stores an answer is refused, because the ledger would be too large, and every other one fails.</summary>
        public volatile bool HasNoRoomForAnswers;

        /// <summary>How many more renewals get no answer.</summary>
        public int RenewalsToFail;

        /// <summary>The run whose ledger cannot be read, the next time that somebody wants to.</summary>
        public volatile string? FailsToReadOnce;

        /// <summary>How often the ledger was read as it is now.</summary>
        public int CurrentReads => Volatile.Read(ref _currentReads);

        public HeldWrite HoldTheNextWrite() => _held = new HeldWrite();

        private static IOException Outage() => new("the flow store is away");

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            var fails = flowId == FailsToReadOnce;
            if (fails)
                FailsToReadOnce = null;
            return Down || fails ? Task.FromException<FlowState?>(Outage()) : base.LoadAsync(flowId, cancellationToken);
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _currentReads);
            return Down ? Task.FromException<FlowState?>(Outage()) : base.LoadCurrentAsync(flowId, cancellationToken);
        }

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Down ? Task.FromException<bool>(Outage()) : base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            if (RenewalsToFail > 0)
            {
                RenewalsToFail--;
                return Task.FromException<bool>(Outage());
            }

            return Down ? Task.FromException<bool>(Outage()) : base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
        }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (HasNoRoomForAnswers)
                throw state.Steps!["wait"].Completed ? new FlowStateTooLargeException(flowId, 2, 1, "test") : Outage();
            if (Down)
                throw Outage();
            var losesItsAnswer = Interlocked.Exchange(ref _held, null) is { } held && await held.WaitAsync();
            var written = await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
            return losesItsAnswer ? throw Outage() : written;
        }
    }

    private sealed class HeldWrite
    {
        private readonly TaskCompletionSource _begun = Signal();
        private readonly TaskCompletionSource<bool> _goesOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Begun => _begun.Task;

        public void LetGo(bool losesItsAnswer = false) => _goesOn.SetResult(losesItsAnswer);

        public Task<bool> WaitAsync()
        {
            _begun.SetResult();
            return _goesOn.Task;
        }
    }
}
