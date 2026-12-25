using System.Collections.Concurrent;
using System.Transactions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// Starting, setting aside and resuming runs, and the schedules that start them: an id that somebody else has chosen first costs
/// neither a parent its child nor a schedule its occurrence, an operator can stop a run without writing to the store by hand,
/// and an occurrence that nobody starts leaves its name in the log.
/// </summary>
public sealed class Round71FlowApiTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed record Order(string Id);

    public sealed record ParentInput(string Step, string Order);

    public sealed class ShippingFlow(StepRecorder recorder) : IDurableFlow<Order>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, Order input) => flow.StepAsync("ship", () =>
        {
            recorder.Record($"shipped {input.Id}");
            return Task.CompletedTask;
        });
    }

    public sealed class CallersFlow : IDurableFlow<Order>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, Order input) => flow.StepAsync("note", () => Task.CompletedTask);
    }

    /// <summary>Has one child, in a step whose name the test chooses, and leaves the child's id to the engine.</summary>
    public sealed class ParentFlow : IDurableFlow<ParentInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ParentInput input)
            => flow.AwaitChildFlowAsync<ShippingFlow, Order>(input.Step, new Order(input.Order));
    }

    // ---------------------------------------------------------------------------------------------
    // Ids that somebody else has.

    /// <summary>
    /// The id of an occurrence can be foreseen. A run that a caller had started under it would make the occurrence count as
    /// started, and nothing would run at six.
    /// </summary>
    [Fact]
    public async Task ACaller_CannotStartARunUnderTheIdOfAnOccurrence()
    {
        var recorder = new StepRecorder();
        await using var harness = await StartAsync(recorder, configure: builder => builder.WithScheduledFlow<NightlyReportFlow, ReportInput>(
            "nightly-report", "0 6 * * *", occurrence => new ReportInput(occurrence)));

        var refused = await Record.ExceptionAsync(() => harness.StartFlowAsync<CallersFlow, Order>(new Order("mallory"), "sched:nightly-report:20300101T060000Z"));
        await harness.AdvanceAsync(TimeSpan.FromHours(7));
        await harness.Engine.WaitForWorkerIdleAsync();

        Assert.Equal(["report:20300101T0600"], recorder.Entries);
        Assert.Contains("'sched:'", Assert.IsType<ArgumentException>(refused).Message, StringComparison.Ordinal);
    }

    /// <summary>The scheduler is the one that may, whatever the application has put around <see cref="IDurableFlows"/>.</summary>
    [Fact]
    public async Task AnOccurrence_IsStartedThroughADecoratorOfTheApplications()
    {
        var recorder = new StepRecorder();
        await using var harness = await StartAsync(
            recorder,
            configure: builder => builder.WithScheduledFlow<NightlyReportFlow, ReportInput>("nightly-report", "0 6 * * *", occurrence => new ReportInput(occurrence)),
            services: services => services.AddSingleton<IDurableFlows>(provider => new DecoratedFlows(ActivatorUtilities.CreateInstance<DurableFlowService>(provider))));

        await harness.AdvanceAsync(TimeSpan.FromHours(7));

        Assert.Equal(FlowRunStatus.Succeeded, await harness.Attach("sched:nightly-report:20300101T060000Z").WaitForFinishedAsync());
        Assert.Equal(["report:20300101T0600"], recorder.Entries);
        Assert.IsType<DecoratedFlows>(harness.Engine.Flows);
    }

    /// <summary>The engine has chosen the id, so it is not the parent that has done anything wrong. The child gets another.</summary>
    [Theory]
    [InlineData("a run of another flow", 1)]
    [InlineData("a run of the same flow with the same input", 2)]
    [InlineData("the child of another parent", 1)]
    public async Task AParentWhoseChildsIdIsTaken_GivesItsChildAnother(string taken, int shipped)
    {
        var recorder = new StepRecorder();
        var log = new CollectingLogger();
        await using var harness = await StartAsync(recorder, log);
        var first = taken switch
        {
            "a run of another flow" => await harness.StartFlowAsync<CallersFlow, Order>(new Order("mallory's"), "a:b:c"),
            "a run of the same flow with the same input" => await harness.StartFlowAsync<ShippingFlow, Order>(new Order("alice's"), "a:b:c"),
            _ => await harness.StartFlowAsync<ParentFlow, ParentInput>(new ParentInput("b:c", "bob's"), "a")
        };
        Assert.Equal(FlowRunStatus.Succeeded, await first.WaitForFinishedAsync());

        var run = await harness.StartFlowAsync<ParentFlow, ParentInput>(new ParentInput("c", "alice's"), "a:b");

        var status = await run.WaitForFinishedAsync();
        var parent = (await run.GetStateAsync())!;
        Assert.True(status == FlowRunStatus.Succeeded, parent.LastMessage);
        var childId = parent.Steps!["c"].ChildFlowId!;
        Assert.StartsWith("a:b:c~", childId, StringComparison.Ordinal);
        var child = (await harness.Attach(childId).GetStateAsync())!;
        Assert.Equal(("a:b", "c", FlowRunStatus.Succeeded), (child.ParentFlowId, child.ParentStepName, child.Status));
        Assert.Equal(shipped, recorder.Count("shipped alice's"));
        Assert.Contains(log.Messages, message => message.Contains(childId, StringComparison.Ordinal) && message.Contains("'a:b:c'", StringComparison.Ordinal));
    }

    /// <summary>
    /// The first execution ends between the two writes: the child is there, and the parent does not know its id yet. The next one
    /// finds that child instead of leaving it behind.
    /// </summary>
    [Fact]
    public async Task AnExecutionThatEndsBeforeItCouldStoreTheOtherId_LeavesTheChildForTheNext()
    {
        var parent = new Parent(new ScriptedStore(new InMemoryFlowStateStore()) { FailsOnTheFirstChildId = true });
        await parent.CreateAsync("order-17:shipping");
        await Assert.ThrowsAsync<NotSupportedException>(parent.ExecuteAsync);

        await Assert.ThrowsAnyAsync<DurableFlowInterruptedException>(parent.ExecuteAsync);

        var childId = Assert.Single(parent.Store.Created);
        Assert.Equal(childId, (await parent.LedgerAsync()).Steps!["shipping"].ChildFlowId);
        Assert.Equal([childId], parent.Woken());
    }

    /// <summary>
    /// Somebody is always a moment quicker, with the id that the parent goes on to as well: the way there is in the source, and
    /// a page that shows the ledger has everything else that is needed.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(5)]
    public async Task HoweverManyIdsSomebodyElseTakes_TheChildGetsOne(int taken)
    {
        var parent = new Parent(new ScriptedStore(new InMemoryFlowStateStore()) { TakenJustBefore = taken });

        await Assert.ThrowsAnyAsync<DurableFlowInterruptedException>(parent.ExecuteAsync);

        var childId = Assert.Single(parent.Store.Created);
        Assert.Equal(taken, parent.Store.Taken.Distinct().Count());
        Assert.DoesNotContain(childId, parent.Store.Taken);
        Assert.Equal(childId, (await parent.LedgerAsync()).Steps!["shipping"].ChildFlowId);
        Assert.Equal("order-17", (await parent.Store.LoadAsync(childId))!.ParentFlowId);
        Assert.Equal([childId], parent.Woken());
    }

    /// <summary>
    /// With the id in the parent's ledger there has been a child, and nobody can tell what it has done. So this one ends the parent,
    /// and says why, not that the id was a bad choice.
    /// </summary>
    [Fact]
    public async Task AParentWhoseChildIsGone_AndItsIdTakenSince_EndsWithThatReason()
    {
        var parent = new Parent(new ScriptedStore(new InMemoryFlowStateStore()));
        await parent.CreateAsync("order-17:shipping");
        await parent.MutateAsync(ledger => ledger.Steps = new() { ["shipping"] = new FlowStepState { ChildFlowId = "order-17:shipping" } });

        var failure = await Assert.ThrowsAsync<DurableFlowFailedException>(parent.ExecuteAsync);

        Assert.Contains("expired or deleted", failure.Message, StringComparison.Ordinal);
        Assert.Empty(parent.Store.Created);
    }

    /// <summary>
    /// The first choice may leave no room for a suffix: by its length, or by its size in UTF-8, which is what Cosmos DB counts. The id is
    /// shortened then, and never in the middle of a character.
    /// </summary>
    [Theory]
    [InlineData("p", 397)]
    [InlineData("\u8a9e", 338)]
    [InlineData("\U0001F600", 198)]
    [InlineData("\U0001F600", 100)]
    public void TheOtherId_IsPortable_HoweverLongTheFirstOneIs(string character, int count)
    {
        var parent = new FlowState { FlowId = string.Concat(Enumerable.Repeat(character, count)), CreatedAtUtc = VirtualTimeProvider.DefaultStartTime.UtcDateTime };
        Assert.Null(FlowStateConcurrency.FlowIdNotPortable(ChildFlowIds.FirstChoice(parent.FlowId, "s")));

        var ids = Enumerable.Range(1, ChildFlowIds.MaxChoices - 1).Select(taken => ChildFlowIds.NextChoice(parent, "s", taken)).ToArray();

        Assert.All(ids, id => Assert.Null(FlowStateConcurrency.FlowIdNotPortable(id)));
        Assert.Equal(ids.Length, ids.Append(ChildFlowIds.FirstChoice(parent.FlowId, "s")).Distinct().Count() - 1);
    }

    /// <summary>The second choice is the same in every execution, which reads the parent's ledger anew, and another for every other child.</summary>
    [Fact]
    public void TheSecondChoice_BelongsToOneStepOfOneRun()
    {
        var started = VirtualTimeProvider.DefaultStartTime.UtcDateTime;
        FlowState Run(string flowId, DateTime at) => FlowStateJson.Deserialize(FlowStateJson.Serialize(new FlowState { FlowId = flowId, CreatedAtUtc = at }), flowId);
        var id = ChildFlowIds.NextChoice(Run("a:b", started), "c", taken: 1);

        Assert.Equal(id, ChildFlowIds.NextChoice(Run("a:b", started), "c", taken: 1));
        Assert.StartsWith("a:b:c~", id, StringComparison.Ordinal);
        Assert.Equal(3, new[]
        {
            id,
            ChildFlowIds.NextChoice(Run("a", started), "b:c", taken: 1),
            ChildFlowIds.NextChoice(Run("a:b", started.AddTicks(1)), "c", taken: 1)
        }.Distinct().Count());
    }

    /// <summary>It is for one start of one occurrence, and does not reach the code that the start sets going.</summary>
    [Fact]
    public async Task TheSchedulersPermission_EndsWithTheStart()
    {
        const string id = "sched:nightly:20300101T060000Z";
        Assert.False(OccurrenceIds.MayStart(id));

        await OccurrenceIds.StartAsync(id, async () =>
        {
            Assert.False(await MayStartAsync("sched:other:20300101T060000Z"));
            await StartFlowAsync();
        });

        Assert.False(OccurrenceIds.MayStart(id));
        Assert.True(OccurrenceIds.MayStart("order-17"));

        async Task StartFlowAsync()
        {
            Assert.True(OccurrenceIds.MayStart(id));
            Assert.False(await MayStartAsync(id)); // what it publishes, handled in this process
        }

        static async Task<bool> MayStartAsync(string flowId)
        {
            await Task.Yield();
            return OccurrenceIds.MayStart(flowId);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Setting a run aside.

    /// <summary>Asks once, and ships what is paid.</summary>
    public sealed class PaidFlow(StepRecorder recorder) : IDurableFlow<Order>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, Order input)
        {
            await flow.AwaitStepAsync<OperationResult>("pay", _ =>
            {
                recorder.Record("asked");
                return Task.CompletedTask;
            });
            await flow.StepAsync("ship", () =>
            {
                recorder.Record("shipped");
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>What an operator wants of it: the answer comes, and nothing happens until the run is resumed.</summary>
    [Fact]
    public async Task ARunThatWaits_IsSetAside_AndGoesOnFromTheAnswerOnceItIsResumed()
    {
        var recorder = new StepRecorder();
        await using var harness = await StartAsync(recorder);
        var flows = harness.Engine.Flows;
        var run = await harness.StartFlowAsync<PaidFlow, Order>(new Order("1"), "order-1");
        var request = await run.WaitForAwaitingStepAsync("pay");

        // To the request itself: by the time the answer comes the run may have ended its wait, or not yet.
        Assert.True(await flows.SuspendAsync("order-1"));
        await harness.Engine.PublishAsync(new OperationResult { Status = OperationStatus.Completed }, request);
        await harness.AdvanceAsync(TimeSpan.FromMinutes(5)); // the attempt has failed, and its delivery comes again
        await harness.Engine.WaitForWorkerIdleAsync();

        var aside = (await run.GetStateAsync())!;
        Assert.Equal((FlowRunStatus.Suspended, true), (aside.Status, aside.Steps!["pay"].Completed));
        Assert.Equal(["asked"], recorder.Entries);

        await flows.ResumeAsync("order-1");

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(["asked", "shipped"], recorder.Entries);
    }

    /// <summary>Two steps; the first one is at work until the test lets it go.</summary>
    public sealed class TwoStepFlow(StepRecorder recorder, Gate gate) : IDurableFlow<Order>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, Order input)
        {
            await flow.StepAsync("first", async () =>
            {
                recorder.Record("first");
                gate.Entered.TrySetResult();
                await gate.Open.Task;
            });
            await flow.StepAsync("second", () =>
            {
                recorder.Record("second");
                return Task.CompletedTask;
            });
        }
    }

    public sealed class Gate
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Open { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>The step that is at work ends, and its checkpoint is refused. So the next one does not begin before the run is resumed.</summary>
    [Fact]
    public async Task ARunAtWork_StopsAtItsNextCheckpoint()
    {
        var recorder = new StepRecorder();
        var gate = new Gate();
        await using var harness = await StartAsync(recorder, services: services => services.AddSingleton(gate));
        var run = await harness.StartFlowAsync<TwoStepFlow, Order>(new Order("1"), "order-1");
        await gate.Entered.Task.WaitAsync(HangGuard);

        Assert.True(await harness.Engine.Flows.SuspendAsync("order-1"));
        gate.Open.SetResult();
        await harness.AdvanceAsync(TimeSpan.FromMinutes(5));
        await harness.Engine.WaitForWorkerIdleAsync();

        Assert.Equal(FlowRunStatus.Suspended, (await run.GetStateAsync())!.Status);
        Assert.Equal(["first"], recorder.Entries);

        await harness.Engine.Flows.ResumeAsync("order-1");

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(["first", "first", "second"], recorder.Entries);
    }

    /// <summary>
    /// The operator is quicker than the wait, which looks at its ledger now and then only. The run still does nothing twice and loses
    /// nothing.
    /// </summary>
    [Fact]
    public async Task ARunThatIsResumedBeforeItsWaitHasNoticed_GoesOnFromTheAnswer()
    {
        var recorder = new StepRecorder();
        await using var harness = await StartAsync(recorder);
        var run = await harness.StartFlowAsync<PaidFlow, Order>(new Order("1"), "order-1");
        await run.WaitForAwaitingStepAsync("pay");

        Assert.True(await harness.Engine.Flows.SuspendAsync("order-1"));
        await harness.Engine.Flows.ResumeAsync("order-1");
        await run.ReplyAsync(new OperationResult { Status = OperationStatus.Completed });
        await harness.AdvanceAsync(TimeSpan.FromMinutes(5));

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(["asked", "shipped"], recorder.Entries);
    }

    /// <summary>Sleeps for an hour.</summary>
    public sealed class SleepingFlow : IDurableFlow<Order>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, Order input) => flow.DelayAsync("nap", TimeSpan.FromHours(1));
    }

    /// <summary>The wake-up of the timer finds the run set aside, and is gone after that. The resume brings a new one.</summary>
    [Fact]
    public async Task ARunSetAsideWhileItSleeps_GoesOnOnceItIsResumed()
    {
        await using var harness = await StartAsync(new StepRecorder(), configure: builder => builder.WithDurableFlow<SleepingFlow, Order>());
        var run = await harness.StartFlowAsync<SleepingFlow, Order>(new Order("1"), "order-1");
        await run.WaitForTimerStepAsync("nap");

        Assert.True(await harness.Engine.Flows.SuspendAsync("order-1"));
        await harness.AdvanceAsync(TimeSpan.FromHours(2));
        await harness.Engine.WaitForWorkerIdleAsync();
        Assert.Equal(FlowRunStatus.Suspended, (await run.GetStateAsync())!.Status);

        await harness.Engine.Flows.ResumeAsync("order-1");

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>A decorator from before the method existed compiles, and says what is missing when it is called.</summary>
    [Fact]
    public async Task AnImplementationThatDoesNotForwardIt_SaysSo()
    {
        IDurableFlows flows = new ScheduledStarts();
        Assert.Contains(nameof(IDurableFlows.SuspendAsync), (await Assert.ThrowsAsync<NotSupportedException>(() => flows.SuspendAsync("order-1"))).Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, false, 0)]
    [InlineData(FlowRunStatus.Running, true, 5)]
    [InlineData(FlowRunStatus.Suspended, true, 4)]
    [InlineData(FlowRunStatus.Succeeded, false, 4)]
    [InlineData(FlowRunStatus.Failed, false, 4)]
    public async Task SuspendAsync_TellsWhetherTheRunIsSetAside(FlowRunStatus? status, bool suspended, long revision)
    {
        var world = new Operator();
        if (status is { } present)
            await world.CreateAsync("run-1", present, revision: 4);

        Assert.Equal(suspended, await world.Flows.SuspendAsync("run-1"));

        var ledger = await world.Store.LoadAsync("run-1");
        Assert.Equal((suspended ? FlowRunStatus.Suspended : status, revision), (ledger?.Status, ledger?.Revision ?? 0));
        Assert.Equal(0, world.Transport.Count);
    }

    /// <summary>A checkpoint of the run comes in between. It stays, and the run is set aside behind it.</summary>
    [Fact]
    public async Task ACheckpointThatIsQuicker_IsKept_AndTheRunIsSetAsideAllTheSame()
    {
        var world = new Operator();
        await world.CreateAsync("run-1", FlowRunStatus.Running);
        world.Store.BeforeTheNextWrite = async store =>
        {
            var ledger = (await store.LoadAsync("run-1"))!;
            ledger.Steps = new() { ["charge"] = new FlowStepState { Completed = true } };
            ledger.Revision++;
            Assert.True(await store.TryUpdateAsync("run-1", ledger, ledger.Revision - 1, TimeSpan.FromDays(14)));
        };

        Assert.True(await world.Flows.SuspendAsync("run-1"));

        var ledger = (await world.Store.LoadAsync("run-1"))!;
        Assert.Equal((FlowRunStatus.Suspended, 2L, true), (ledger.Status, ledger.Revision, ledger.Steps?["charge"].Completed));
    }

    /// <summary>
    /// A run that sleeps for a month keeps its ledger for longer than an idle one. The operator's write must not cut that short, or
    /// there would be nothing left to resume.
    /// </summary>
    [Fact]
    public async Task ARunSetAsideInALongSleep_KeepsItsLedgerForAsLong()
    {
        var world = new Operator();
        var wakesUp = world.Clock.GetUtcNow().UtcDateTime.AddDays(30);
        await world.CreateAsync("run-1", FlowRunStatus.Running, configure: ledger => ledger.RetainUntilUtc = wakesUp.AddDays(14));

        Assert.True(await world.Flows.SuspendAsync("run-1"));
        world.Clock.Advance(TimeSpan.FromDays(31));
        await world.Flows.ResumeAsync("run-1");
        world.Clock.Advance(TimeSpan.FromDays(10));

        Assert.Equal((FlowRunStatus.Running, wakesUp.AddDays(14)), ((await world.Store.LoadAsync("run-1"))?.Status, (await world.Store.LoadAsync("run-1"))?.RetainUntilUtc));
        Assert.Equal(1, world.Transport.Count);
    }

    /// <summary>
    /// The run was set aside through another process a moment ago, and a plain read still shows it running, as one may on Cosmos DB. A
    /// wake-up alone would find it suspended and be ignored, and the caller would believe that the run goes on.
    /// </summary>
    [Fact]
    public async Task AResume_ThatReadsACopyFromBeforeTheSuspension_LiftsItAllTheSame()
    {
        var world = new Operator();
        await world.CreateAsync("run-1", FlowRunStatus.Suspended);
        world.Store.PlainReadsShow = FlowRunStatus.Running;

        await world.Flows.ResumeAsync("run-1");

        Assert.Equal((FlowRunStatus.Running, 1), ((await world.Store.Ledgers.LoadAsync("run-1"))!.Status, world.Transport.Count));
    }

    /// <summary>
    /// The first call has lifted the suspension and could not wake the run. The caller has heard of it, and the second call does the
    /// rest.
    /// </summary>
    [Fact]
    public async Task AResumeThatCouldNotWakeTheRun_IsRepeated()
    {
        var world = new Operator();
        await world.CreateAsync("run-1", FlowRunStatus.Suspended);
        world.Transport.FailPublishesWith = new IOException("the broker is away");
        await Assert.ThrowsAnyAsync<IOException>(() => world.Flows.ResumeAsync("run-1"));
        Assert.Equal(FlowRunStatus.Running, (await world.Store.LoadAsync("run-1"))!.Status);

        world.Transport.FailPublishesWith = null;
        await world.Flows.ResumeAsync("run-1");

        Assert.Equal(1, world.Transport.Count);
    }

    /// <summary>
    /// What an operator does to a run is done, whatever becomes of a transaction around the call. Only the wake-up of a run that is not
    /// suspended goes with the transaction, like any other job.
    /// </summary>
    [Fact]
    public async Task SettingARunAsideAndLiftingThat_AreNoPartOfTheCallersTransaction()
    {
        var world = new Operator();
        await world.CreateAsync("run-1", FlowRunStatus.Running);

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            Assert.True(await world.Flows.SuspendAsync("run-1"));
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            await world.Flows.ResumeAsync("run-1");
        Assert.Equal([false], world.Transport.InATransaction);
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            await world.Flows.ResumeAsync("run-1");

        Assert.Equal([false, true], world.Transport.InATransaction);
        Assert.DoesNotContain(true, world.Store.InATransaction);
    }

    // ---------------------------------------------------------------------------------------------
    // Occurrences that nobody starts.

    /// <summary>
    /// The last word about them was that they would be started. Nothing is stored for them, so nobody else knows.
    /// </summary>
    [Theory]
    [InlineData(3, "sched:nightly:20300101T030000Z")]
    [InlineData(25, "5 more")]
    public async Task OccurrencesThatAStopLeavesUnpublished_AreNamed(int count, string last)
    {
        var clock = new VirtualTimeProvider();
        var log = new CapturingLogger<ScheduledFlowService>();
        var flows = new ScheduledStarts { OnStart = static (id, _) => Task.FromException(new DurableFlowNotDispatchedException(id, new IOException("the broker is away"))) };
        using var scheduler = Scheduler(flows, clock, log);
        await scheduler.StartAsync(CancellationToken.None);
        for (var hour = 1; hour <= count; hour++)
            await clock.AdvanceToTimerAsync(clock.GetUtcNow().AddHours(1), $"the schedule does not wait for hour {hour}");
        await UntilAsync(() => flows.Starts.Count == count, () => $"{flows.Starts.Count} starts");

        await scheduler.StopAsync(CancellationToken.None);

        var line = Assert.Single(log.Entries, entry => entry.Level == LogLevel.Warning && entry.Message.Contains("20300101T010000Z", StringComparison.Ordinal)).Message;
        Assert.Contains("sched:nightly:20300101T010000Z", line, StringComparison.Ordinal);
        Assert.Contains(last, line, StringComparison.Ordinal);
        Assert.Contains("by hand", line, StringComparison.Ordinal);
    }

    /// <summary>The stop comes while the job is being published. It may have been, or not, and nothing in this process will look.</summary>
    [Fact]
    public async Task AnOccurrenceWhoseStartTheStopCutsShort_IsNamed()
    {
        var clock = new VirtualTimeProvider();
        var log = new CapturingLogger<ScheduledFlowService>();
        var flows = new ScheduledStarts { OnStart = static (_, stopping) => Task.Delay(Timeout.Infinite, stopping) };
        using var scheduler = Scheduler(flows, clock, log);
        await scheduler.StartAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(clock.GetUtcNow().AddHours(1), "the schedule does not wait for its first occurrence");
        await UntilAsync(() => flows.Starts.Count == 1, "the first occurrence was not started");

        await scheduler.StopAsync(CancellationToken.None);

        Assert.Single(log.Entries, entry => entry.Level == LogLevel.Warning && entry.Message.Contains("sched:nightly:20300101T010000Z", StringComparison.Ordinal));
    }

    /// <summary>
    /// The start has found a run that was never executed and could not wake it either. The same line names it: it needs waking by hand, unless
    /// the next start is quick enough to find it once more.
    /// </summary>
    [Fact]
    public async Task ARunThatTheStartFoundAndCouldNotWake_IsNamedAtTheStop()
    {
        var clock = new VirtualTimeProvider(VirtualTimeProvider.DefaultStartTime.AddMinutes(30));
        var log = new CapturingLogger<ScheduledFlowService>();
        var flows = new ScheduledStarts { OnStart = static (id, _) => Task.FromException(new DurableFlowNotDispatchedException(id, new IOException("the broker is away"))) };
        flows.Runs["sched:nightly:20300101T000000Z"] = new FlowState { Status = FlowRunStatus.Running };
        using var scheduler = Scheduler(flows, clock, log);
        await scheduler.StartAsync(CancellationToken.None);
        await UntilAsync(() => clock.NextTimerDueAt is not null && flows.Starts.Count == 1, "the run was not woken");

        await scheduler.StopAsync(CancellationToken.None);

        var line = Assert.Single(log.Entries, entry => entry.Message.Contains("stops before", StringComparison.Ordinal)).Message;
        Assert.Contains("sched:nightly:20300101T000000Z", line, StringComparison.Ordinal);
        Assert.Contains("ResumeAsync", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AScheduleWithNothingOutstanding_StopsWithoutAWord()
    {
        var clock = new VirtualTimeProvider(VirtualTimeProvider.DefaultStartTime.AddMinutes(30));
        var log = new CapturingLogger<ScheduledFlowService>();
        var flows = new ScheduledStarts();
        flows.Runs["sched:nightly:20300101T000000Z"] = new FlowState { Status = FlowRunStatus.Succeeded, Attempts = 1 };
        using var scheduler = Scheduler(flows, clock, log);
        await scheduler.StartAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(clock.GetUtcNow().AddMinutes(30), "the schedule does not wait for its first occurrence");
        await UntilAsync(() => clock.NextTimerDueAt is not null && flows.Starts.Count == 1, "the first occurrence was not started");

        await scheduler.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(log.Entries, entry => entry.Level >= LogLevel.Warning);
    }

    /// <summary>A deploy of the only replica that takes half a minute, across six o'clock. That it is skipped is the rule; the log says so.</summary>
    [Fact]
    public async Task ARestartAcrossAnOccurrence_NamesTheOneThatNobodyHasStarted()
    {
        var clock = new VirtualTimeProvider(VirtualTimeProvider.DefaultStartTime.AddHours(6) - TimeSpan.FromSeconds(15));
        var ledgers = new ScheduledStarts();
        ledgers.Runs["sched:nightly:20300101T050000Z"] = new FlowState { Status = FlowRunStatus.Succeeded, Attempts = 1 };
        Assert.Empty(await WarningsOfOneProcessAsync());

        clock.Advance(TimeSpan.FromSeconds(30));

        Assert.Contains("sched:nightly:20300101T060000Z", Assert.Single(await WarningsOfOneProcessAsync()), StringComparison.Ordinal);
        Assert.Empty(ledgers.Starts);

        async Task<string[]> WarningsOfOneProcessAsync()
        {
            var log = new CapturingLogger<ScheduledFlowService>();
            using var scheduler = Scheduler(ledgers, clock, log);
            await scheduler.StartAsync(CancellationToken.None);
            await UntilAsync(() => clock.NextTimerDueAt is not null, "the schedule does not wait for its next occurrence");
            await scheduler.StopAsync(CancellationToken.None);
            return [.. log.Entries.Where(static entry => entry.Level >= LogLevel.Warning).Select(static entry => entry.Message)];
        }
    }

    /// <summary>
    /// Not one that has a run, nor one that falls due while the service starts, which the schedule starts itself, nor one so old that its
    /// ledger may have expired. And a flow store in memory cannot say what the process before this one has run.
    /// </summary>
    [Theory]
    [InlineData("it has run")]
    [InlineData("it falls due in the start")]
    [InlineData("its ledger may have expired")]
    [InlineData("the ledgers are in memory")]
    public async Task AnOccurrenceThatWasNotMissed_IsNotCalledSkipped(string why)
    {
        var atSix = VirtualTimeProvider.DefaultStartTime.AddHours(6);
        var clock = new VirtualTimeProvider(why == "it falls due in the start" ? atSix.AddTicks(-1) : atSix.AddMinutes(20));
        var log = new CapturingLogger<ScheduledFlowService>();
        var flows = new ScheduledStarts();
        if (why == "it has run")
            flows.Runs["sched:nightly:20300101T060000Z"] = new FlowState { Status = FlowRunStatus.Succeeded, Attempts = 1 };
        using var scheduler = Scheduler(
            flows,
            why == "it falls due in the start" ? new LateSecondLook(clock) : clock,
            log,
            new DurableFlowOptions { StateExpiry = why == "its ledger may have expired" ? TimeSpan.FromMinutes(15) : TimeSpan.FromDays(14) },
            why == "the ledgers are in memory" ? typeof(InMemoryFlowStateStore) : null);

        await scheduler.StartAsync(CancellationToken.None);
        await UntilAsync(() => clock.NextTimerDueAt is not null, "the schedule does not wait for its next occurrence");
        await scheduler.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(log.Entries, entry => entry.Level >= LogLevel.Warning);
        Assert.Equal(why == "it falls due in the start" ? ["sched:nightly:20300101T060000Z"] : [], flows.Starts);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static Task<FlowTestHarness> StartAsync(
        StepRecorder recorder,
        CollectingLogger? log = null,
        Action<AsyncResponseRegistrationBuilder>? configure = null,
        Action<IServiceCollection>? services = null)
        => FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureServices = collection =>
            {
                collection.AddSingleton(recorder);
                if (log is not null)
                    collection.AddSingleton(log.For<DurableFlowExecutor>());
                services?.Invoke(collection);
            };
            options.ConfigureAsyncResponse = builder =>
            {
                builder
                    .WithDurableFlow<ShippingFlow, Order>()
                    .WithDurableFlow<CallersFlow, Order>()
                    .WithDurableFlow<ParentFlow, ParentInput>()
                    .WithDurableFlow<PaidFlow, Order>()
                    .WithDurableFlow<TwoStepFlow, Order>();
                configure?.Invoke(builder);
            };
        });

    /// <summary>What an application may put around the service, for its audit trail for example.</summary>
    private sealed class DecoratedFlows(IDurableFlows inner) : IDurableFlows
    {
        public async Task<string> StartAsync<TFlow, TInput>(TInput input, string? flowId = null, CancellationToken cancellationToken = default)
            where TFlow : class, IDurableFlow<TInput>
        {
            await Task.Yield();
            return await inner.StartAsync<TFlow, TInput>(input, flowId, cancellationToken);
        }

        public Task ResumeAsync(string flowId, CancellationToken cancellationToken = default) => inner.ResumeAsync(flowId, cancellationToken);

        public Task<FlowState?> GetStateAsync(string flowId, CancellationToken cancellationToken = default) => inner.GetStateAsync(flowId, cancellationToken);
    }

    /// <summary>The run "order-17", whose step "shipping" has a child, executed once per call.</summary>
    private sealed class Parent(ScriptedStore store)
    {
        private readonly VirtualTimeProvider _clock = new();
        private readonly RecordingTransport _transport = new();

        public ScriptedStore Store => store;

        public async Task ExecuteAsync()
        {
            await using var provider = BuildProvider(_transport, _clock);
            _ = await store.LoadAsync("order-17") ?? await CreateAsync("order-17");
            await using var lease = await AcquireAsync(store, "order-17", Options(), _clock);
            var context = CreateContext(provider, await LedgerAsync(), store, lease, Options(), _clock, _transport);
            await context.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("shipping", new ParkInput(7));
        }

        public async Task<FlowState> CreateAsync(string flowId)
        {
            var state = State(flowId);
            Assert.True(await store.Ledgers.TryCreateAsync(flowId, state, TimeSpan.FromDays(14)));
            return state;
        }

        public Task MutateAsync(Action<FlowState> change)
            => CreateIfAbsentAsync().ContinueWith(_ => FlowStateConcurrency.MutateAsync(store.Ledgers, "order-17", TimeSpan.FromDays(14), _clock, ledger =>
            {
                change(ledger);
                return true;
            }), TaskScheduler.Default).Unwrap();

        private async Task CreateIfAbsentAsync()
        {
            if (await store.LoadAsync("order-17") is null)
                await CreateAsync("order-17");
        }

        public async Task<FlowState> LedgerAsync() => (await store.LoadAsync("order-17"))!;

        /// <summary>The runs that the published jobs wake.</summary>
        public string?[] Woken() => [.. _transport.Jobs.Select(static job => job.Call.Params![0].Value?.ToString())];
    }

    /// <summary>A store in which somebody else is quicker, or that fails at a chosen moment.</summary>
    private sealed class ScriptedStore(InMemoryFlowStateStore ledgers) : DelegatingFlowStateStore(ledgers)
    {
        public InMemoryFlowStateStore Ledgers => ledgers;

        /// <summary>How many of the ids that the parent asks for somebody else takes right before it can.</summary>
        public int TakenJustBefore { get; set; }

        /// <summary>
        /// Whether the first write fails that would store a child's id with its step, and with it the attempt. (An outage would not
        /// do for that: the engine repeats a write that meets one.)
        /// </summary>
        public bool FailsOnTheFirstChildId { get; set; }

        /// <summary>The ids of the children that came to be, and of the runs that were quicker.</summary>
        public ConcurrentQueue<string> Created { get; } = new();

        public ConcurrentQueue<string> Taken { get; } = new();

        /// <summary>What happens between the operator's read and the write that follows it.</summary>
        public Func<IFlowStateStore, Task>? BeforeTheNextWrite { get; set; }

        /// <summary>The status that a plain read reports, from a copy that lags behind. A current read tells the truth.</summary>
        public FlowRunStatus? PlainReadsShow { get; set; }

        /// <summary>For each call whether it would have joined a transaction.</summary>
        public ConcurrentQueue<bool> InATransaction { get; } = new();

        public override async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        {
            if (state.ParentFlowId is not null && TakenJustBefore > 0)
            {
                TakenJustBefore--;
                Taken.Enqueue(flowId);
                Assert.True(await base.TryCreateAsync(flowId, State(flowId), ttl, cancellationToken));
            }

            var created = await base.TryCreateAsync(flowId, state, ttl, cancellationToken);
            if (created && state.ParentFlowId is not null)
                Created.Enqueue(flowId);
            return created;
        }

        public override async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            InATransaction.Enqueue(Transaction.Current is not null);
            var state = await base.LoadAsync(flowId, cancellationToken);
            if (state is not null && PlainReadsShow is { } status)
                state.Status = status;
            return state;
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            InATransaction.Enqueue(Transaction.Current is not null);
            return base.LoadCurrentAsync(flowId, cancellationToken);
        }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            InATransaction.Enqueue(Transaction.Current is not null);
            if (FailsOnTheFirstChildId && state.Steps?.Values.Any(static step => step.ChildFlowId is not null) == true)
            {
                FailsOnTheFirstChildId = false;
                throw new NotSupportedException("the store does not take this");
            }

            if (BeforeTheNextWrite is { } first)
            {
                BeforeTheNextWrite = null;
                await first(ledgers);
            }

            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    /// <summary><see cref="IDurableFlows"/> as an operator's page uses it, with nothing that executes runs behind it.</summary>
    private sealed class Operator
    {
        public Operator()
        {
            Store = new ScriptedStore(new InMemoryFlowStateStore(Clock));
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<TimeProvider>(Clock);
            services.AddSingleton<IWorkerTransport>(Transport);
            services.AddSingleton(Store);
            services.AddAsyncResponse().WithInMemoryChannel().WithDurableFlows<ScriptedStore>();
            Flows = services.BuildServiceProvider().GetRequiredService<IDurableFlows>();
        }

        public VirtualTimeProvider Clock { get; } = new();

        public JoiningTransport Transport { get; } = new();

        public ScriptedStore Store { get; }

        public IDurableFlows Flows { get; }

        public async Task CreateAsync(string flowId, FlowRunStatus status, long revision = 0, Action<FlowState>? configure = null)
        {
            var ledger = State(flowId, status: status);
            configure?.Invoke(ledger);
            Assert.True(await Store.Ledgers.TryCreateAsync(flowId, ledger, TimeSpan.FromDays(14)));
            for (; ledger.Revision < revision;)
            {
                ledger.Revision++;
                Assert.True(await Store.Ledgers.TryUpdateAsync(flowId, ledger, ledger.Revision - 1, TimeSpan.FromDays(14)));
            }
        }
    }

    /// <summary>Notes for each job whether its publish would have joined a transaction.</summary>
    private sealed class JoiningTransport : IWorkerTransport
    {
        private readonly ConcurrentQueue<bool> _jobs = new();

        public Exception? FailPublishesWith { get; set; }

        public int Count => _jobs.Count;

        public IReadOnlyCollection<bool> InATransaction => _jobs;

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            if (FailPublishesWith is { } failure)
                return Task.FromException(failure);

            _jobs.Enqueue(Transaction.Current is not null);
            return Task.CompletedTask;
        }
    }

    private static ScheduledFlowService Scheduler(
        ScheduledStarts flows,
        TimeProvider clock,
        ILogger<ScheduledFlowService> log,
        DurableFlowOptions? options = null,
        Type? store = null)
        => new(
            flows,
            [
                new ScheduledFlowRegistration
                {
                    Name = "nightly",
                    CronExpression = "0 * * * *",
                    // Longer than any of these tests runs: only the occurrences themselves move the schedule.
                    Options = new ScheduledFlowOptions { RedriveInterval = TimeSpan.FromDays(40) },
                    StartOccurrenceAsync = static (flows, id, _, stopping) => flows.StartAsync<ParkNoopFlow, ParkInput>(new ParkInput(1), id, stopping)
                }
            ],
            log,
            clock,
            options ?? new DurableFlowOptions(),
            [new AsyncResponseDurableFlowStoreMarker(store ?? typeof(IFlowStateStore))]);

    /// <summary>Notes the starts that a schedule asks for, and knows the runs that the test gives it.</summary>
    private sealed class ScheduledStarts : IDurableFlows
    {
        public ConcurrentDictionary<string, FlowState> Runs { get; } = new(StringComparer.Ordinal);

        public ConcurrentQueue<string> Starts { get; } = new();

        public Func<string, CancellationToken, Task> OnStart { get; init; } = static (_, _) => Task.CompletedTask;

        public async Task<string> StartAsync<TFlow, TInput>(TInput input, string? flowId = null, CancellationToken cancellationToken = default)
            where TFlow : class, IDurableFlow<TInput>
        {
            Starts.Enqueue(flowId!);
            await OnStart(flowId!, cancellationToken);
            return flowId!;
        }

        public Task ResumeAsync(string flowId, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<FlowState?> GetStateAsync(string flowId, CancellationToken cancellationToken = default)
            => Task.FromResult(Runs.GetValueOrDefault(flowId));
    }

    /// <summary>A clock on which a second passes right after the first look at it, the one that the start of the service takes.</summary>
    private sealed class LateSecondLook(VirtualTimeProvider clock) : TimeProvider
    {
        private int _looks;

        public override DateTimeOffset GetUtcNow()
        {
            var now = clock.GetUtcNow();
            if (Interlocked.Increment(ref _looks) == 1)
                clock.Advance(TimeSpan.FromSeconds(1));
            return now;
        }

        public override long GetTimestamp() => clock.GetTimestamp();

        public override long TimestampFrequency => clock.TimestampFrequency;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => clock.CreateTimer(callback, state, dueTime, period);
    }
}
