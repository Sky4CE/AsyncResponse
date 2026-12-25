using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, the durable-flow context and the scheduler: ledger writes that overlap, the recovery
/// registration a lost lease leaves behind, progress reports that are held back, what a typed step
/// returns, what a child's waits cost its parent, what observers hear of a wait, and a scheduler whose
/// starts run long or whose clock is set back.
/// </summary>
public sealed class Round68FlowContextTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------------------------------------
    // Ledger writes that overlap.

    /// <summary>
    /// Two context calls that overlap share one ledger object. The second moved its revision while the
    /// store still held the first one's JSON, so the row was stored under a revision its JSON does not
    /// carry, and nothing could load the run again. Before, the first load throws
    /// <see cref="FlowStateUnreadableException"/>.
    /// </summary>
    [Theory]
    [InlineData("value")]
    [InlineData("progress")]
    public async Task OverlappingContextWrites_AreStoredOneAfterTheOther_AndTheLedgerStaysReadable(string second)
    {
        var store = new LiveRevisionStore();
        await using var run = await StartAsync(
            store,
            "r68-overlapping-writes",
            options: Options(o => o.ProgressPersistenceInterval = TimeSpan.Zero));

        var first = run.Context.SetValueAsync("job-id", "42");
        var overlapping = second == "value"
            ? run.Context.SetValueAsync("region", "eu")
            : run.Context.ReportProgressAsync("halfway");

        store.LetWritesThrough(1);
        await first.WaitAsync(Guard);
        Assert.Equal(1, (await run.PersistedAsync()).Revision);

        store.LetWritesThrough(1);
        await overlapping.WaitAsync(Guard);
        var persisted = await run.PersistedAsync();
        Assert.Equal(2, persisted.Revision);
        Assert.Equal("\"42\"", persisted.Values!["job-id"]);
        if (second == "value")
            Assert.Equal("\"eu\"", persisted.Values["region"]);
        else
            Assert.Equal("halfway", persisted.LastMessage);
        Assert.False(run.Lease.IsLost);
    }

    /// <summary>
    /// Parallel work inside one step's body, each branch recording what it did. Before, the overlapping
    /// writes cost the run its lease or its ledger, and the step failed after its work was done.
    /// </summary>
    [Fact]
    public async Task ParallelWorkInOneStepsBody_MaySetValuesAndReportProgress()
    {
        var store = new LiveRevisionStore();
        await using var run = await StartAsync(store, "r68-parallel-body");

        var import = run.Context.StepAsync("import", () => Task.WhenAll(Enumerable.Range(0, 20).Select(async file =>
        {
            await run.Context.SetValueAsync($"file-{file}", file);
            await run.Context.ReportProgressAsync($"imported {file}");
        })));
        store.LetWritesThrough(100);
        await import.WaitAsync(Guard);

        var persisted = await run.PersistedAsync();
        Assert.True(persisted.Steps!["import"].Completed);
        Assert.Equal(20, persisted.Values!.Count);
        Assert.False(run.Lease.IsLost);
    }

    /// <summary>
    /// Two reports find the interval over at the same moment and wait behind a write in flight. One more
    /// write stores the newer message; there is nothing left for the other. Before, both started a write
    /// of their own at once, and the reports failed.
    /// </summary>
    [Fact]
    public async Task ReportsThatOverlap_RewriteTheLedgerOnce_AndTheLastMessageWins()
    {
        var clock = new VirtualTimeProvider();
        var store = new LiveRevisionStore();
        await using var run = await StartAsync(store, "r68-overlapping-reports", clock);

        var value = run.Context.SetValueAsync("job-id", "42");
        clock.Advance(TimeSpan.FromSeconds(2));
        var first = run.Context.ReportProgressAsync("10%");
        var second = run.Context.ReportProgressAsync("20%");
        store.LetWritesThrough(10);
        await Task.WhenAll(value, first, second).WaitAsync(Guard);

        var persisted = await run.PersistedAsync();
        Assert.Equal("20%", persisted.LastMessage);
        Assert.Equal(2, persisted.Revision);
    }

    /// <summary>
    /// A re-attached step listens before it re-saves its ledger, so its <c>until</c> predicate can report
    /// progress while that save is in flight. Before, the two writes overlapped: the ledger became
    /// unreadable, or the run lost its lease and the delivery failed.
    /// </summary>
    [Fact]
    public async Task AProgressMessageDuringAReattach_IsStored_AndTheStepGoesOn()
    {
        const string correlationId = "r68-reattach-cid";
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var store = new LiveRevisionStore();
        await using var run = await StartAsync(
            store,
            "r68-reattach",
            clock,
            provider.GetRequiredService<IAsyncResponseSubscriber>(),
            options: Options(o => o.ProgressPersistenceInterval = TimeSpan.Zero),
            shape: state => state.Steps = new()
            {
                ["remote"] = new FlowStepState
                {
                    PendingCorrelationId = correlationId,
                    PendingPayloadTypeFullName = typeof(OperationResult).FullName,
                    AwaitDeadlineUtc = clock.GetUtcNow().UtcDateTime.AddHours(1)
                }
            });

        var awaiting = run.Context.AwaitStepAsync<OperationResult>(
            "remote",
            _ => throw new InvalidOperationException("a re-attach never sends again"),
            until: async response =>
            {
                if (response.Status != OperationStatus.Running)
                    return true;

                await run.Context.ReportProgressAsync(response.Message!);
                return false;
            });
        Assert.True(await store.WriteArrivedAsync(), "the re-attached step did not re-save its ledger");

        var progress = publisher.SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "50%" }, correlationId);
        store.LetWritesThrough(2);
        await progress.WaitAsync(Guard);
        Assert.Equal("50%", (await run.PersistedAsync()).LastMessage);

        var answer = publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "done" }, correlationId);
        store.LetWritesThrough(1);
        await answer.WaitAsync(Guard);
        Assert.Equal("done", (await awaiting.WaitAsync(Guard)).Message);
        Assert.False(run.Lease.IsLost);
    }

    // ---------------------------------------------------------------------------------------------
    // The recovery registration of a wait that ends with the lease.

    /// <summary>
    /// A wait that ends because the lease is lost leaves the step pending for the next execution, which
    /// re-attaches to the same correlation id. It deleted its recovery registration all the same, and a
    /// response landing before the re-attach was dropped. Before, the first two rows read "deleted". The
    /// others pin where the registration still goes, once that is stored: the wait has ended with a message in doubt, or the
    /// trigger has thrown, so nobody is asked under this id, the
    /// caller gave the wait up, the wait itself failed and the step restarts under a new id, or the answer is here.
    /// </summary>
    [Theory]
    [InlineData("lease lost while waiting", "kept")]
    [InlineData("lease lost while sending", "kept")]
    [InlineData("lease lost while waiting, with a message in doubt", "deleted")]
    [InlineData("lease lost while sending, which fails", "deleted")]
    [InlineData("caller cancelled", "deleted")]
    [InlineData("timed out", "deleted")]
    [InlineData("answered", "deleted")]
    public async Task TheRecoveryRegistration_OutlivesAWaitThatEndsWithTheLease(string end, string registration)
    {
        var clock = new VirtualTimeProvider();
        var options = new DurableFlowOptions();
        var waiter = new ScriptedWaiter();
        var channel = new ScriptedRecovery(waiter);
        using var caller = new CancellationTokenSource();
        await using var run = await StartAsync(
            new NoRenewalStore(new InMemoryFlowStateStore(clock)),
            "r68-registration",
            clock,
            recoverable: channel,
            options: options,
            recoveryStates: channel);

        var awaiting = run.Context.AwaitStepAsync<OperationResult>(
            "remote",
            _ =>
            {
                if (end.StartsWith("lease lost while sending", StringComparison.Ordinal))
                    clock.Advance(options.ExecutionLeaseDuration);
                return end.EndsWith("fails", StringComparison.Ordinal)
                    ? Task.FromException(new HttpRequestException("connection reset"))
                    : Task.CompletedTask;
            },
            timeout: TimeSpan.FromHours(1),
            cancellationToken: caller.Token);
        switch (end)
        {
            case "lease lost while waiting":
                // Another worker has the run, by the store's word. (Time alone does not end a wait.)
                run.Lease.MarkLost();
                break;
            case "lease lost while waiting, with a message in doubt":
                waiter.EndsInDoubt = true;
                run.Lease.MarkLost();
                break;
            case "caller cancelled":
                await caller.CancelAsync();
                break;
            case "timed out":
                waiter.Response.TrySetException(new TimeoutException("no answer in time"));
                break;
            case "answered":
                waiter.Response.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
                break;
        }

        var outcome = await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard));

        Assert.Equal(registration, waiter.Registration);
        if (end.StartsWith("lease lost", StringComparison.Ordinal))
        {
            Assert.IsType<DurableFlowLeaseLostException>(outcome);
            var step = (await run.PersistedAsync()).Steps!["remote"];
            Assert.NotNull(step.PendingCorrelationId);
            Assert.Equal(registration == "deleted", step.Faulted);
        }
    }

    /// <summary>
    /// The same on the real channel, from the response's side: the execution has lost the run, and the answer lands before
    /// anything re-attaches. Before, it found neither a
    /// waiter nor a registration, and the step stayed pending on an id that was never answered again.
    /// </summary>
    [Fact]
    public async Task AResponseThatLandsAfterTheLeaseIsLost_IsRecoveredIntoTheLedger()
    {
        var clock = new VirtualTimeProvider();
        var transport = new RecordingTransport();
        await using var provider = BuildProvider(transport, clock);
        var options = new DurableFlowOptions();
        await using var run = await StartAsync(
            provider.GetRequiredService<IFlowStateStore>(),
            "r68-late-response",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            options: options);
        var sent = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var awaiting = run.Context.AwaitStepAsync<OperationResult>(
            "remote",
            id =>
            {
                sent.TrySetResult(id);
                return Task.CompletedTask;
            },
            timeout: TimeSpan.FromHours(1));
        var correlationId = await sent.Task.WaitAsync(Guard);

        run.Lease.MarkLost();
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => awaiting.WaitAsync(Guard));
        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "landed in between" }, correlationId)
            .WaitAsync(Guard);

        var step = (await run.PersistedAsync()).Steps!["remote"];
        Assert.True(step.Completed, "the response was dropped");
        Assert.Contains("landed in between", step.ResultJson, StringComparison.Ordinal);
        Assert.Single(transport.Jobs);
    }

    /// <summary>
    /// An operator suspends a run that waits for its answer, and a progress message arrives before the
    /// execution has noticed. The predicate's report is refused, which costs the lease, and the
    /// predicate throws. The channel took that for a failed wait and deleted the registration, so the
    /// answer found nobody. Before, the step is still pending at the end, on e0b674e7 as well.
    /// </summary>
    [Fact]
    public async Task AReportRefusedInsideThePredicate_LeavesTheAnswerToRecovery()
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var options = Options(o => o.ProgressPersistenceInterval = TimeSpan.Zero);
        await using var run = await StartAsync(
            provider.GetRequiredService<IFlowStateStore>(),
            "r68-refused-report",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            options: options);
        var (awaiting, correlationId) = await AwaitReportingProgressAsync(run.Context);
        Assert.True(await FlowStateConcurrency.MutateAsync(run.Store, run.FlowId, options.StateExpiry, clock, state =>
        {
            state.Status = FlowRunStatus.Suspended;
            return true;
        }));

        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "50%" }, correlationId).WaitAsync(Guard);
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => awaiting.WaitAsync(Guard));
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "the answer" }, correlationId).WaitAsync(Guard);

        var persisted = await run.PersistedAsync();
        Assert.Equal(FlowRunStatus.Suspended, persisted.Status);
        var step = persisted.Steps!["remote"];
        Assert.True(step.Completed, "the answer was dropped");
        Assert.Contains("the answer", step.ResultJson, StringComparison.Ordinal);
    }

    /// <summary>
    /// The same refusal, but the run is over: someone failed it, or deleted it. No execution re-attaches
    /// to it, so a registration left behind is only reported as a stuck flow until it expires. Before, it
    /// is left behind. (e0b674e7 passes: the predicate's failure deletes it, over or not.)
    /// </summary>
    [Theory]
    [InlineData("failed")]
    [InlineData("deleted")]
    public async Task AReportRefusedInsideThePredicate_LeavesNoRegistration_WhenTheRunIsOver(string end)
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        var registrations = provider.GetRequiredService<IRecoveryStateStore>();
        var options = Options(o => o.ProgressPersistenceInterval = TimeSpan.Zero);
        await using var run = await StartAsync(
            provider.GetRequiredService<IFlowStateStore>(),
            "r68-refused-report-over",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            options: options);
        var (awaiting, correlationId) = await AwaitReportingProgressAsync(run.Context);
        Assert.Single(await registrations.GetAllAsync(correlationId));
        Assert.True(end == "deleted"
            ? await run.Store.TryDeleteAsync(run.FlowId)
            : await FlowStateConcurrency.MutateAsync(run.Store, run.FlowId, options.StateExpiry, clock, state =>
            {
                state.Status = FlowRunStatus.Failed;
                return true;
            }));

        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "50%" }, correlationId)
            .WaitAsync(Guard);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => awaiting.WaitAsync(Guard));
        Assert.Empty(await registrations.GetAllAsync(correlationId));
    }

    /// <summary>
    /// Whether the run is over is asked of a store that may be the very reason the lease is lost. The
    /// question is given up after its one limit, and at once when the store fails it, the answer arrives,
    /// the host stops or the caller gives up. The registration stays. (New surface: the tree before does
    /// not ask, and e0b674e7 deletes the registration in every row.)
    /// </summary>
    [Theory]
    [InlineData("the limit passes")]
    [InlineData("the store fails it")]
    [InlineData("the answer arrives")]
    [InlineData("the host stops")]
    [InlineData("the caller gives up")]
    public async Task AStoreThatDoesNotSayWhetherTheRunIsOver_HoldsUpNobody_AndTheRegistrationStays(string end)
    {
        var clock = new VirtualTimeProvider();
        var store = new HeldCurrentReadStore(new InMemoryFlowStateStore(clock));
        var waiter = new ScriptedWaiter();
        using var host = new CancellationTokenSource();
        using var caller = new CancellationTokenSource();
        await using var run = await StartAsync(
            store,
            "r68-held-question",
            clock,
            new ScriptedSubscriber(() => waiter),
            hostStopping: host.Token);
        var awaiting = run.Context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, cancellationToken: caller.Token);

        run.Lease.MarkLost();
        await store.Asked.Task.WaitAsync(Guard);
        switch (end)
        {
            case "the limit passes":
                await WaitForArmedTimerAsync(clock, FlowExecutionLease.DisposeJoinLimit);
                clock.Advance(FlowExecutionLease.DisposeJoinLimit);
                break;
            case "the store fails it":
                store.Answer.TrySetException(new IOException("the store is down"));
                break;
            case "the answer arrives":
                waiter.Response.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
                break;
            case "the host stops":
                await host.CancelAsync();
                break;
            case "the caller gives up":
                await caller.CancelAsync();
                break;
        }

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => awaiting.WaitAsync(Guard));
        Assert.Equal("kept", waiter.Registration);
        Assert.Equal(end == "the answer arrives", (await run.PersistedAsync()).Steps!["remote"].Completed);
    }

    /// <summary>
    /// A predicate that fails for a reason of its own has judged the message, lease held: the wait fails
    /// with it, and nothing is left waiting for another answer. (Pins the limit of the refused reports
    /// above; the tree before them and e0b674e7 pass.)
    /// </summary>
    [Fact]
    public async Task APredicateThatFailsForItsOwnReason_StillFailsTheWait()
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        await using var run = await StartAsync(
            provider.GetRequiredService<IFlowStateStore>(),
            "r68-failing-predicate",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>());
        var failure = new FormatException("the predicate cannot read this");
        var sent = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var awaiting = run.Context.AwaitStepAsync<OperationResult>(
            "remote",
            id =>
            {
                sent.TrySetResult(id);
                return Task.CompletedTask;
            },
            until: _ => Task.FromException<bool>(failure));
        var correlationId = await sent.Task.WaitAsync(Guard);

        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId)
            .WaitAsync(Guard);

        Assert.Same(failure, await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));
        Assert.True((await run.PersistedAsync()).Steps!["remote"].Faulted);
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(correlationId));
    }

    /// <summary>
    /// An observer fails after the request was sent. That ends the attempt and not the step, which the
    /// next execution re-attaches to, and the answer lands in between. Before, the failed attempt had
    /// deleted the registration and the answer was dropped, on e0b674e7 as well.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAnswerThatLandsAfterAnAttemptFailedOutsideTheWait_IsRecovered(bool asACancellation)
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        Exception failure = asACancellation
            ? new TaskCanceledException("the observer's own call timed out")
            : new InvalidOperationException("the observer failed");
        await using var run = await StartAsync(
            provider.GetRequiredService<IFlowStateStore>(),
            "r68-observer-failure",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            observer: new FailingWaitObserver(failure));
        var correlationId = "";
        var awaiting = run.Context.AwaitStepAsync<OperationResult>("remote", id =>
        {
            correlationId = id;
            return Task.CompletedTask;
        });

        Assert.Same(failure, await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));
        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "in between" }, correlationId)
            .WaitAsync(Guard);

        var step = (await run.PersistedAsync()).Steps!["remote"];
        Assert.True(step.Completed, "the answer was dropped");
        Assert.Contains("in between", step.ResultJson, StringComparison.Ordinal);
    }

    /// <summary>
    /// Flow code that bounds an optional step with a token of its own may catch exactly this type.
    /// Before, it gets the base type and does not. (e0b674e7 passes.)
    /// </summary>
    [Fact]
    public async Task ACallersCancellation_EndsAnAwaitedStepWithATaskCanceledException()
    {
        using var caller = new CancellationTokenSource();
        await using var run = await StartAsync(
            new InMemoryFlowStateStore(),
            "r68-caller-cancels",
            subscriber: new ScriptedSubscriber(() => new ScriptedWaiter()));
        var awaiting = run.Context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, cancellationToken: caller.Token);

        await caller.CancelAsync();

        await Assert.ThrowsAsync<TaskCanceledException>(() => awaiting.WaitAsync(Guard));
    }

    /// <summary>
    /// A breadcrumb save that fails loses the lease too, but before anything was sent. Nobody will ever
    /// answer that correlation id, so its registration must not stay behind and be reported as stale.
    /// (Pins the limit of the two tests above: kept on every lost lease, one registration is left.)
    /// </summary>
    [Fact]
    public async Task ABreadcrumbSaveThatFails_LeavesNoRecoveryRegistration()
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(new RecordingTransport(), clock);
        var registrations = provider.GetRequiredService<IRecoveryStateStore>();
        var starting = new CorrelationIdObserver();
        var registeredAtTheSave = 0;
        var store = new RefusingUpdateStore(
            provider.GetRequiredService<IFlowStateStore>(),
            async () => registeredAtTheSave = (await registrations.GetAllAsync(starting.CorrelationId!)).Count);
        await using var run = await StartAsync(
            store,
            "r68-refused-breadcrumb",
            clock,
            recoverable: provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            observer: starting);

        var sent = false;
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => run.Context.AwaitStepAsync<OperationResult>("remote", _ =>
        {
            sent = true;
            return Task.CompletedTask;
        }));

        Assert.False(sent);
        Assert.Equal(1, registeredAtTheSave);
        Assert.Empty(await registrations.GetAllAsync(starting.CorrelationId!));
    }

    /// <summary>
    /// The lease was checked when a local step is entered, and never again before its body, although the
    /// observers in between take as long as they like. One that saw the lease out was followed by the
    /// side effect, beside the replica that had taken the run over, and only the checkpoint was refused.
    /// Before, the body runs.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnObserverThatOutlastsTheLease_IsNotFollowedByTheStepsBody(bool typed)
    {
        var clock = new VirtualTimeProvider();
        var options = new DurableFlowOptions();
        await using var run = await StartAsync(
            new NoRenewalStore(new InMemoryFlowStateStore(clock)),
            "r68-slow-starting-observer",
            clock,
            options: options,
            observer: new SlowStartingObserver(clock, options.ExecutionLeaseDuration));
        var bodies = 0;

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => typed
            ? run.Context.StepAsync("charge", () => Task.FromResult(++bodies))
            : run.Context.StepAsync("charge", () =>
            {
                bodies++;
                return Task.CompletedTask;
            }));

        Assert.Equal(0, bodies);
    }

    // ---------------------------------------------------------------------------------------------
    // Progress reports that are held back.

    /// <summary>
    /// A report made right after a checkpoint is held back, and a local step writes nothing until its
    /// body returns — then a message of its own. Operators read the previous step's message for as long
    /// as the body ran. Before, the body sees "Step 'prepare' completed.".
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AHeldBackReport_IsStoredBeforeTheNextLocalStepsBodyRuns(bool typed)
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-held-back-report");
        await run.Context.StepAsync("prepare", () => Task.CompletedTask);
        await run.Context.ReportProgressAsync("Importing 4M rows");

        string? duringTheBody = null;
        async Task<int> ImportAsync()
        {
            duringTheBody = (await run.PersistedAsync()).LastMessage;
            return 4_000_000;
        }

        if (typed)
            Assert.Equal(4_000_000, await run.Context.StepAsync("import", () => ImportAsync()));
        else
            await run.Context.StepAsync("import", async () => { await ImportAsync(); });

        Assert.Equal("Importing 4M rows", duringTheBody);
        var persisted = await run.PersistedAsync();
        Assert.Equal("Step 'import' completed.", persisted.LastMessage);
        // "prepare", the report, "import" — and nothing more.
        Assert.Equal(3, persisted.Revision);
    }

    /// <summary>
    /// The interval is elapsed time. Measured on the wall clock, "now minus the last write" stayed under
    /// a second for an hour once the clock was set back an hour, and no report was stored. Before, the
    /// ledger has no message at the end. (The report held back earlier must not come out in place of the
    /// newer one either.)
    /// </summary>
    [Fact]
    public async Task Reports_KeepBeingStored_AfterTheWallClockIsSetBack()
    {
        var clock = new SteppedWallClock(VirtualTimeProvider.DefaultStartTime);
        await using var run = await StartAsync(new InMemoryFlowStateStore(clock.Virtual), "r68-report-clock", clock);
        await run.Context.SetValueAsync("job-id", "42");
        await run.Context.ReportProgressAsync("10%");
        Assert.Null((await run.PersistedAsync()).LastMessage);

        clock.SetBackBy = TimeSpan.FromHours(1);
        clock.Virtual.Advance(TimeSpan.FromSeconds(2));
        await run.Context.ReportProgressAsync("20%");

        Assert.Equal("20%", (await run.PersistedAsync()).LastMessage);
    }

    // ---------------------------------------------------------------------------------------------
    // What a typed step returns.

    /// <summary>
    /// The one result that comes back from the ledger on the first run too. This lazy sequence makes up
    /// new ids each time it is read, so a flow that got the body's own object worked with ids that are
    /// not in its ledger, and a replay did the work again under the stored ones. Before (e0b674e7), the
    /// two lists differ.
    /// </summary>
    [Fact]
    public async Task ATypedStep_ReturnsWhatAReplayReturns()
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-typed-result");

        var minted = await run.Context.StepAsync("mint-ids", () => Task.FromResult(Enumerable.Range(0, 3).Select(_ => Guid.NewGuid())));
        var firstRun = minted.ToArray();

        var replay = await run.ReplayAsync();
        var replayed = await replay.StepAsync<IEnumerable<Guid>>("mint-ids", () => throw new InvalidOperationException("a completed step does not run again"));
        Assert.Equal(replayed.ToArray(), firstRun);
    }

    /// <summary>
    /// A value tuple keeps its items in fields, which the serializer skips unless told otherwise: it was
    /// stored as <c>{}</c>. Before, the first run already gets <c>(null, 0)</c>; on e0b674e7 the replay
    /// does.
    /// </summary>
    [Fact]
    public async Task ATupleResult_ComesBackWhole_FromTheFirstRunAndFromAReplay()
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-tuple-result");

        Assert.Equal(("ws-1", 3), await run.Context.StepAsync("create", () => Task.FromResult(("ws-1", 3))));

        var replay = await run.ReplayAsync();
        Assert.Equal(("ws-1", 3), await replay.StepAsync<(string, int)>("create", () => throw new InvalidOperationException("a completed step does not run again")));
    }

    /// <summary>A ledger from an earlier version holds no items for its tuples. (A pin: it always loaded.)</summary>
    [Fact]
    public async Task ATupleStoredWithoutItsItems_StillLoads()
    {
        await using var run = await StartAsync(
            new InMemoryFlowStateStore(),
            "r68-old-tuple",
            shape: state => state.Steps = new() { ["create"] = new FlowStepState { Completed = true, ResultJson = "{}" } });

        Assert.Equal(((string?)null, 0), await run.Context.StepAsync<(string?, int)>("create", () => throw new InvalidOperationException("a completed step does not run again")));
    }

    /// <summary>
    /// The execution that ran the body goes on with the body's own object: here a set whose comparer JSON
    /// does not carry, and a member it is told to skip. Before, both are lost on the first run already.
    /// (e0b674e7 passes.)
    /// </summary>
    [Fact]
    public async Task ATypedStep_ReturnsTheBodysOwnObject_ToTheExecutionThatRanIt()
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-own-object");
        var regions = new HashSet<string>(["EU"], StringComparer.OrdinalIgnoreCase);
        var ticket = new Ticket("t-1") { Session = "not stored" };

        Assert.Same(regions, await run.Context.StepAsync("regions", () => Task.FromResult(regions)));
        Assert.Same(ticket, await run.Context.StepAsync("ticket", () => Task.FromResult(ticket)));

        var replay = await run.ReplayAsync();
        var replayed = await replay.StepAsync<Ticket>("ticket", () => throw new InvalidOperationException("a completed step does not run again"));
        Assert.Equal("t-1", replayed.Id);
        Assert.Null(replayed.Session);
    }

    /// <summary>
    /// Public fields that were skipped before must not cost a step its result now. Each of these types has
    /// one that the serializer cannot write, cannot read, or cannot tell from a property; the rest is
    /// stored and read as it always was, and the first run says what is missing. Before, it says nothing,
    /// on e0b674e7 as well. (The values pin the fallback, and are right on both.)
    /// </summary>
    [Fact]
    public async Task AFieldTheSerializerCannotHandle_CostsTheFields_NotTheResult_AndIsReported()
    {
        Assert.Equal(5, (await StoreAndReplayAsync(new TwinNames { total = 7, Total = 5 })).Total);
        Assert.Equal("a-1", (await StoreAndReplayAsync(new WithCallback { Id = "a-1", OnDone = () => { } })).Id);
        Assert.Equal(4, (await StoreAndReplayAsync(new WithNaN { Raw = double.NaN, Count = 4 })).Count);
        Assert.Equal("s-1", (await StoreAndReplayAsync(new WithInterface { Id = "s-1", Shipment = new Shipment("x") })).Id);
        var node = new SelfReferring { Id = "n-1" };
        node.Self = node;
        Assert.Equal("n-1", (await StoreAndReplayAsync(node)).Id);
    }

    /// <summary>
    /// A tuple is nothing but fields, so an item that JSON cannot write leaves <c>{}</c> in the ledger. The
    /// step has run and is not failed for it, but its author hears of it now, and not from a re-run that
    /// goes on with zeros. Before, and on e0b674e7, nothing is logged.
    /// </summary>
    [Fact]
    public async Task ATupleWithAnItemThatCannotBeWritten_IsReportedOnTheFirstRun()
    {
        var logger = new CollectingLogger();
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-unwritable-item", logger: logger);

        Assert.Equal((4, double.NaN), await run.Context.StepAsync("measure", () => Task.FromResult((4, double.NaN))));

        var warning = Assert.Single(logger.Messages, SaysTheFieldsAreLost);
        Assert.Contains("Flow r68-unwritable-item step 'measure'", warning, StringComparison.Ordinal);
        Assert.Contains(nameof(ArgumentException), warning, StringComparison.Ordinal);
        var replay = await run.ReplayAsync();
        Assert.Equal((0, 0d), await replay.StepAsync<(int, double)>("measure", () => throw new InvalidOperationException("a completed step does not run again")));
    }

    /// <summary>
    /// An item that JSON can write but not read back. Read without its fields the tuple is empty, so it is
    /// not read that way: the re-run fails at the step, like for any result that cannot be read back, and
    /// the first run says so. Before, and on e0b674e7, the re-run goes on with <c>(null, 0)</c>, and
    /// nothing is logged.
    /// </summary>
    [Fact]
    public async Task ATupleWithAnItemThatCannotBeReadBack_FailsTheReplay_AndIsReportedOnTheFirstRun()
    {
        var logger = new CollectingLogger();
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-unreadable-item", logger: logger);

        var (shipment, parcels) = await run.Context.StepAsync("ship", () => Task.FromResult(((IShipment)new Shipment("s-1"), 3)));

        Assert.Equal("s-1", shipment.Id);
        Assert.Equal(3, parcels);
        var warning = Assert.Single(logger.Messages, message => message.Contains("cannot be read back", StringComparison.Ordinal));
        Assert.Contains("Flow r68-unreadable-item step 'ship'", warning, StringComparison.Ordinal);
        var replay = await run.ReplayAsync();
        await Assert.ThrowsAsync<InvalidDataException>(
            () => replay.StepAsync<(IShipment, int)>("ship", () => throw new InvalidOperationException("a completed step does not run again")));
    }

    /// <summary>
    /// A flow value goes through the same JSON as a step's result. Before, and on e0b674e7, the tuple is
    /// <c>(null, 0)</c> already in the execution that set it.
    /// </summary>
    [Fact]
    public async Task ATupleAsAFlowValue_ComesBackWhole()
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-tuple-value");

        await run.Context.SetValueAsync("workspace", ("ws-1", 3));

        Assert.Equal(("ws-1", 3), run.Context.GetValue<(string, int)>("workspace"));
        var replay = await run.ReplayAsync();
        Assert.Equal(("ws-1", 3), replay.GetValue<(string, int)>("workspace"));
    }

    /// <summary>
    /// A flow value JSON cannot carry whole is reported when it is set, or refused when it is read. Before,
    /// and on e0b674e7, both tuples come back empty, and nothing is logged.
    /// </summary>
    [Fact]
    public async Task ATupleAsAFlowValue_WithAnItemJsonCannotCarry_IsNotLostInSilence()
    {
        var logger = new CollectingLogger();
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-lost-value", logger: logger);

        await run.Context.SetValueAsync("ratio", (4, double.NaN));
        await run.Context.SetValueAsync("shipped", ((IShipment)new Shipment("s-1"), 3));

        Assert.Contains("'ratio'", Assert.Single(logger.Messages, SaysTheFieldsAreLost), StringComparison.Ordinal);
        Assert.Throws<InvalidDataException>(() => run.Context.GetValue<(IShipment, int)>("shipped"));
    }

    /// <summary>
    /// A result that can be written but not read back does not fail the execution that ran the body: the
    /// flow may never look at it. The author is told, once, what a re-run will run into. Before, the
    /// first run fails after its side effect; e0b674e7 finishes it without a word.
    /// </summary>
    [Fact]
    public async Task ATypedStepWhoseResultCannotBeReadBack_LetsTheRunGoOn_AndSaysSo()
    {
        var logger = new CollectingLogger();
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-unreadable-result", logger: logger);
        var shipped = 0;
        Task<IShipment> ShipAsync()
        {
            shipped++;
            return Task.FromResult<IShipment>(new Shipment("s-1"));
        }

        Assert.Equal("s-1", (await run.Context.StepAsync("ship", () => ShipAsync())).Id);

        Assert.True((await run.PersistedAsync()).Steps!["ship"].Completed);
        var warning = Assert.Single(logger.Entries, entry => entry.Message.Contains("cannot be read back", StringComparison.Ordinal));
        Assert.Contains("Flow r68-unreadable-result step 'ship'", warning.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(IShipment), warning.Message, StringComparison.Ordinal);
        Assert.Contains("async () => { await ...; }", warning.Message, StringComparison.Ordinal);

        var replay = await run.ReplayAsync();
        await Assert.ThrowsAsync<InvalidDataException>(() => replay.StepAsync("ship", () => ShipAsync()));
        Assert.Equal(1, shipped);
    }

    // ---------------------------------------------------------------------------------------------
    // What a child's waits cost its parent.

    /// <summary>
    /// Each step of a child ends its wait a little later than the one before, and the parent's retention
    /// was raised to exactly what one wait needs, so every step rewrote the parent's whole ledger.
    /// Before, ten steps make ten writes.
    /// </summary>
    [Fact]
    public async Task AChildsAwaitedSteps_ExtendTheParentsLedgerOnce_NotOncePerStep()
    {
        const string parentId = "r68-parent";
        var clock = new VirtualTimeProvider();
        var options = Options();
        var timeout = TimeSpan.FromMinutes(5);
        var store = new CountingStore(new InMemoryFlowStateStore(clock));
        Assert.True(await store.TryCreateAsync(parentId, State(parentId), options.StateExpiry));
        await using var run = await StartAsync(
            store,
            "r68-parent:child",
            clock,
            new ScriptedSubscriber(ScriptedWaiter.Answered),
            options: options,
            shape: state => state.ParentFlowId = parentId);

        var lastWaitEnds = default(DateTime);
        for (var step = 0; step < 10; step++)
        {
            lastWaitEnds = clock.GetUtcNow().UtcDateTime + timeout;
            await run.Context.AwaitStepAsync<OperationResult>($"call-{step}", _ => Task.CompletedTask, timeout);
            clock.Advance(TimeSpan.FromSeconds(1));
        }

        Assert.Equal(1, store.WritesTo(parentId));
        Assert.True((await store.LoadAsync(parentId))!.RetainUntilUtc >= lastWaitEnds + options.StateExpiry, "the last wait is not covered");
    }

    // ---------------------------------------------------------------------------------------------
    // What observers hear of a wait.

    /// <summary>
    /// The test harness counts an execution as parked from a step's Waiting event on. Nothing told it
    /// that a wait ended with a failure the flow caught, and a success only after its checkpoint, so it
    /// moved the clock under code that was running again. Before, no row has a "wait ended".
    /// </summary>
    [Theory]
    [InlineData("answered", "write|waiting|wait ended|write|completed")]
    [InlineData("faulted", "write|waiting|wait ended|write")]
    [InlineData("cancelled", "write|waiting|wait ended")]
    public async Task TheEndOfAnAwaitedStepsWait_IsReportedOnEveryExit_BeforeTheCheckpoint(string end, string expected)
    {
        var diary = new ConcurrentQueue<string>();
        var waiter = new ScriptedWaiter();
        using var caller = new CancellationTokenSource();
        await using var run = await StartAsync(
            new DiaryStore(new InMemoryFlowStateStore(), diary),
            "r68-wait-ended",
            subscriber: new ScriptedSubscriber(() => waiter),
            observer: new DiaryObserver(diary));

        var awaiting = run.Context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, cancellationToken: caller.Token);
        switch (end)
        {
            case "answered":
                waiter.Response.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
                break;
            case "faulted":
                waiter.Response.TrySetException(new InvalidOperationException("the remote system failed"));
                break;
            case "cancelled":
                await caller.CancelAsync();
                break;
        }

        await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard));

        Assert.Equal(expected, string.Join("|", diary.ToArray()));
    }

    /// <summary>
    /// An observer that takes three seconds over the Waiting event made a ten-second sleep end after
    /// thirteen, and the park was reported before its timer existed, so a harness that moved the clock on
    /// that news made it later still. Before, the timer is due three seconds late.
    /// </summary>
    [Fact]
    public async Task AnInProcessTimer_EndsOnTime_HoweverLongItsObserversTake_AndIsReportedOnceItsTimerExists()
    {
        var clock = new VirtualTimeProvider();
        var observer = new SlowWaitingObserver(clock, TimeSpan.FromSeconds(3));
        await using var run = await StartAsync(new InMemoryFlowStateStore(clock), "r68-slow-observer", clock, observer: observer);
        var dueAt = clock.GetUtcNow() + TimeSpan.FromSeconds(10);

        var sleeping = run.Context.DelayAsync("pause", TimeSpan.FromSeconds(10));
        await WaitForArmedTimerAsync(clock, TimeSpan.FromSeconds(10));

        Assert.Equal(dueAt, clock.NextTimerDueAt);
        Assert.Equal(dueAt.UtcDateTime, observer.ReportedEndUtc);
        Assert.Equal(dueAt, observer.ArmedWhenReported);
        // The park was reported; the timer behind it is not a wait some job began on its own.
        Assert.Null(clock.NextWaitDueAt);

        clock.AdvanceTo(dueAt);
        await sleeping.WaitAsync(Guard);
    }

    // ---------------------------------------------------------------------------------------------
    // Messages.

    /// <summary>
    /// A step's failure message goes into the ledger as well, and one that alone exceeds the store's
    /// limit made the write that records the failure the write the store refuses. Before, the step keeps
    /// all 400 000 characters.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailureTooLongForTheLedger_IsCutInTheStepsMessage(bool observerFails)
    {
        var failure = new InvalidOperationException(new string('x', 400_000));
        var waiter = new ScriptedWaiter();
        if (!observerFails)
            waiter.Response.TrySetException(failure);
        await using var run = await StartAsync(
            new InMemoryFlowStateStore(),
            "r68-long-failure",
            subscriber: new ScriptedSubscriber(() => waiter),
            observer: observerFails ? new FailingWaitObserver(failure) : null);

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(
            () => run.Context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask));

        Assert.Same(failure, thrown);
        var step = (await run.PersistedAsync()).Steps!["remote"];
        Assert.Equal(!observerFails, step.Faulted);
        Assert.Equal(FlowLedgerText.MaxMessageLength, step.Message!.Length);
        Assert.EndsWith(FlowLedgerText.TruncationMarker, step.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Child flows are steps and park the parent one at a time, so starting them side by side fails with
    /// this very error. Before, the error recommends exactly that.
    /// </summary>
    [Fact]
    public async Task AStepStartedNextToAnother_IsNotToldToUseChildFlowsInstead()
    {
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-parallel-steps");
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = run.Context.StepAsync("first", () => gate.Task);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => run.Context.StepAsync("second", () => Task.CompletedTask));
        gate.SetResult();
        await running.WaitAsync(Guard);

        Assert.DoesNotContain("start child flows", refused.Message, StringComparison.Ordinal);
        Assert.Contains("child flows and timers are steps too", refused.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // The scheduler.

    private static readonly DateTimeOffset HalfAMinutePastNoon = new(2030, 1, 1, 12, 0, 30, TimeSpan.Zero);

    /// <summary>
    /// The 12:01 start takes 65 seconds, and 12:02 falls due while it runs. Nothing after 12:02 is due
    /// yet, so 12:02 is late, not missed. Before, the loop went back to sleep until 12:03.
    /// </summary>
    [Fact]
    public async Task AnOccurrenceThatFallsDueDuringASlowStart_IsStartedNext()
    {
        var clock = new VirtualTimeProvider(HalfAMinutePastNoon);
        var started = new ConcurrentQueue<string>();
        var registration = PerMinute(flowId =>
        {
            started.Enqueue(flowId);
            if (started.Count == 1)
                clock.Advance(TimeSpan.FromSeconds(65));
            return Task.CompletedTask;
        });

        using var scheduler = new ScheduledFlowService(Mock.Of<IDurableFlows>(), [registration], NullLogger<ScheduledFlowService>.Instance, clock);
        await scheduler.StartAsync(CancellationToken.None);
        try
        {
            await LoopAsleepAsync(clock);
            clock.Advance(TimeSpan.FromSeconds(30));
            await LoopAsleepAsync(clock);

            Assert.Equal(["sched:per-minute:20300101T120100Z", "sched:per-minute:20300101T120200Z"], started.ToArray());
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// The host booted an hour ahead, and the clock is corrected while the loop sleeps toward 12:01. The
    /// occurrence of the corrected minute is started, and the loop goes on from there. Before, it sleeps
    /// until the clock has caught up: nothing is started for an hour.
    /// </summary>
    [Fact]
    public async Task AClockSetBack_DoesNotSilenceTheSchedule()
    {
        var clock = new SteppedWallClock(HalfAMinutePastNoon);
        var started = new ConcurrentQueue<string>();
        var logger = new CollectingLogger();
        var registration = PerMinute(flowId =>
        {
            started.Enqueue(flowId);
            return Task.CompletedTask;
        });

        using var scheduler = new ScheduledFlowService(Mock.Of<IDurableFlows>(), [registration], logger.For<ScheduledFlowService>(), clock);
        await scheduler.StartAsync(CancellationToken.None);
        try
        {
            await LoopAsleepAsync(clock.Virtual);
            clock.SetBackBy = TimeSpan.FromHours(1);
            clock.Virtual.Advance(TimeSpan.FromSeconds(30));
            await LoopAsleepAsync(clock.Virtual);

            Assert.Equal(["sched:per-minute:20300101T110100Z"], started.ToArray());
            Assert.Equal(clock.Virtual.GetUtcNow() + TimeSpan.FromMinutes(1), clock.Virtual.NextTimerDueAt);
            Assert.Single(logger.Messages, message => message.Contains("was set back", StringComparison.Ordinal));
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// An occurrence whose start job could not be published waits for its re-drive, at an instant read
    /// off the old clock. Before, the re-drive waits out the hour the clock was set back by as well.
    /// </summary>
    [Fact]
    public async Task AClockSetBack_DoesNotHoldUpAnOccurrenceWaitingForItsRedrive()
    {
        var clock = new SteppedWallClock(HalfAMinutePastNoon);
        var started = new ConcurrentQueue<string>();
        var registration = PerMinute(flowId =>
        {
            started.Enqueue(flowId);
            return started.Count == 1
                ? Task.FromException(new DurableFlowNotDispatchedException(flowId, new TimeoutException("broker down")))
                : Task.CompletedTask;
        });

        using var scheduler = new ScheduledFlowService(Mock.Of<IDurableFlows>(), [registration], NullLogger<ScheduledFlowService>.Instance, clock);
        await scheduler.StartAsync(CancellationToken.None);
        try
        {
            // 12:01 fails to publish; its re-drive is due 30 seconds later.
            await LoopAsleepAsync(clock.Virtual);
            clock.Virtual.Advance(TimeSpan.FromSeconds(30));
            await LoopAsleepAsync(clock.Virtual);

            // The loop finds the clock set back at 11:01:30, and re-drives half a minute later.
            clock.SetBackBy = TimeSpan.FromHours(1);
            clock.Virtual.Advance(TimeSpan.FromSeconds(30));
            await LoopAsleepAsync(clock.Virtual);
            clock.Virtual.Advance(TimeSpan.FromSeconds(30));
            await LoopAsleepAsync(clock.Virtual);

            Assert.Equal(
                ["sched:per-minute:20300101T120100Z", "sched:per-minute:20300101T110200Z", "sched:per-minute:20300101T120100Z"],
                started.ToArray());
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    public interface IShipment
    {
        string Id { get; }
    }

    private sealed record Shipment(string Id) : IShipment;

    private sealed record Ticket(string Id)
    {
        [JsonIgnore]
        public string? Session { get; init; }
    }

    private sealed class TwinNames
    {
        public int total;

        public int Total { get; set; }
    }

    private sealed class WithCallback
    {
        public Action? OnDone;

        public string? Id { get; set; }
    }

    private struct WithNaN
    {
        public double Raw;

        public int Count { get; set; }
    }

    private sealed class WithInterface
    {
        public IShipment? Shipment;

        public string? Id { get; set; }
    }

    private sealed class SelfReferring
    {
        public SelfReferring? Self;

        public string? Id { get; set; }
    }

    private static bool SaysTheFieldsAreLost(string message) => message.Contains("without its public fields", StringComparison.Ordinal);

    /// <summary>
    /// What a re-run gets for <paramref name="result"/>, once a first execution has stored it without its
    /// public fields, and said so.
    /// </summary>
    private static async Task<T> StoreAndReplayAsync<T>(T result)
    {
        var logger = new CollectingLogger();
        await using var run = await StartAsync(new InMemoryFlowStateStore(), "r68-stored-result", logger: logger);
        await run.Context.StepAsync("produce", () => Task.FromResult(result));
        Assert.Single(logger.Messages, SaysTheFieldsAreLost);

        var replay = await run.ReplayAsync();
        return await replay.StepAsync<T>("produce", () => throw new InvalidOperationException("a completed step does not run again"));
    }

    /// <summary>
    /// A step that waits for its answer and reports the progress it is sent, up to the point where its
    /// request is out.
    /// </summary>
    private static async Task<(Task<OperationResult> Awaiting, string CorrelationId)> AwaitReportingProgressAsync(DurableFlowContext flow)
    {
        var sent = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "remote",
            id =>
            {
                sent.TrySetResult(id);
                return Task.CompletedTask;
            },
            until: async response =>
            {
                if (response.Status != OperationStatus.Running)
                    return true;

                await flow.ReportProgressAsync(response.Message!);
                return false;
            });
        return (awaiting, await sent.Task.WaitAsync(Guard));
    }

    /// <summary>One execution driven directly, and what it takes to replay it.</summary>
    private sealed record Run(
        IFlowStateStore Store,
        string FlowId,
        FlowExecutionLease Lease,
        Func<FlowState, DurableFlowContext> ContextOver,
        DurableFlowContext Context) : IAsyncDisposable
    {
        public async Task<FlowState> PersistedAsync()
            => await Store.LoadAsync(FlowId) ?? throw new InvalidOperationException($"The ledger of '{FlowId}' is gone.");

        /// <summary>A second execution, over the ledger as it is stored now.</summary>
        public async Task<DurableFlowContext> ReplayAsync() => ContextOver(await PersistedAsync());

        public ValueTask DisposeAsync() => Lease.DisposeAsync();
    }

    private static async Task<Run> StartAsync(
        IFlowStateStore store,
        string flowId,
        TimeProvider? clock = null,
        IAsyncResponseSubscriber? subscriber = null,
        IRecoverableAsyncResponseSubscriber? recoverable = null,
        DurableFlowOptions? options = null,
        Action<FlowState>? shape = null,
        IDurableFlowExecutionObserver? observer = null,
        ILogger? logger = null,
        CancellationToken hostStopping = default,
        IRecoveryStateStore? recoveryStates = null)
    {
        TimeProvider time = clock ?? new VirtualTimeProvider();
        DurableFlowOptions settings = options ?? Options();
        IAsyncResponseSubscriber channel = subscriber ?? Mock.Of<IAsyncResponseSubscriber>();
        IDurableFlowExecutionObserver[] observers = observer is null ? [] : [observer];

        var state = State(flowId);
        shape?.Invoke(state);
        Assert.True(await store.TryCreateAsync(flowId, state, settings.StateExpiry));
        var lease = await AcquireAsync(store, flowId, settings, time);
        Func<FlowState, DurableFlowContext> contextOver = ledger => new DurableFlowContext(
            ledger,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            settings,
            channel,
            recoverable,
            logger ?? NullLogger.Instance,
            lease,
            time,
            hostStopping: hostStopping,
            observers: observers,
            recoveryStates: () => recoveryStates);

        return new Run(store, flowId, lease, contextOver, contextOver(state));
    }

    private static ScheduledFlowRegistration PerMinute(Func<string, Task> start) => new()
    {
        Name = "per-minute",
        CronExpression = "* * * * *",
        Options = new ScheduledFlowOptions { StartupRedriveWindow = TimeSpan.Zero },
        StartOccurrenceAsync = (_, flowId, _, _) => start(flowId)
    };

    /// <summary>Waits until the schedule's loop sleeps, however long: it has then finished its turn.</summary>
    private static Task LoopAsleepAsync(VirtualTimeProvider clock) => WaitForArmedTimerAsync(clock, TimeSpan.FromHours(2));

    /// <summary>Virtual time whose wall clock can be set back while the monotonic clock and the timers run on.</summary>
    private sealed class SteppedWallClock(DateTimeOffset start) : TimeProvider
    {
        public VirtualTimeProvider Virtual { get; } = new(start);

        public TimeSpan SetBackBy { get; set; }

        public override DateTimeOffset GetUtcNow() => Virtual.GetUtcNow() - SetBackBy;

        public override long GetTimestamp() => Virtual.GetTimestamp();

        public override long TimestampFrequency => Virtual.TimestampFrequency;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => Virtual.CreateTimer(callback, state, dueTime, period);
    }

    /// <summary>
    /// One ledger, written the way the relational stores write it: the state is serialized, a connection
    /// is opened — here, when the test lets the write through — and only then the state's live revision
    /// is read for the revision column. A row whose two revisions disagree cannot be loaded.
    /// </summary>
    private sealed class LiveRevisionStore() : DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        private readonly SemaphoreSlim _arrived = new(0);
        private readonly SemaphoreSlim _connections = new(0);
        private string _json = "";
        private long _revision;

        public void LetWritesThrough(int count) => _connections.Release(count);

        /// <summary>Waits for a write to reach the store; <c>false</c> when none does.</summary>
        public Task<bool> WriteArrivedAsync() => _arrived.WaitAsync(Guard);

        public override Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        {
            _json = FlowStateJson.Serialize(state);
            _revision = state.Revision;
            return base.TryCreateAsync(flowId, state, ttl, cancellationToken);
        }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            var json = FlowStateJson.Serialize(state);
            _arrived.Release();
            await _connections.WaitAsync(cancellationToken);
            if (_revision != expectedRevision)
                return false;

            _json = json;
            _revision = state.Revision;
            return true;
        }

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            var state = FlowStateJson.Deserialize(_json, flowId);
            return state.Revision == _revision
                ? Task.FromResult<FlowState?>(state)
                : Task.FromException<FlowState?>(new FlowStateUnreadableException(
                    flowId,
                    $"its stored revision is {_revision} but the revision inside its JSON is {state.Revision}"));
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
            => LoadAsync(flowId, cancellationToken);
    }

    /// <summary>A store that answers everything but lease renewals.</summary>
    private sealed class NoRenewalStore(IFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromException<bool>(new TimeoutException("the store does not answer"));
    }

    /// <summary>A store whose first current read is answered by the test, if at all.</summary>
    private sealed class HeldCurrentReadStore(IFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private int _reads;

        public TaskCompletionSource Asked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<FlowState?> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _reads) != 1)
                return base.LoadCurrentAsync(flowId, cancellationToken);

            Asked.TrySetResult();
            return Answer.Task;
        }
    }

    /// <summary>A store that fails every checkpoint, after letting the test look around.</summary>
    private sealed class RefusingUpdateStore(IFlowStateStore inner, Func<Task> beforeItFails) : DelegatingFlowStateStore(inner)
    {
        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            await beforeItFails();
            throw new InvalidOperationException("the store refuses the save"); // no outage, which would be repeated
        }
    }

    /// <summary>Counts the checkpoints of each ledger.</summary>
    private sealed class CountingStore(IFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private readonly ConcurrentDictionary<string, int> _writes = new(StringComparer.Ordinal);

        public int WritesTo(string flowId) => _writes.TryGetValue(flowId, out var count) ? count : 0;

        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            _writes.AddOrUpdate(flowId, 1, static (_, count) => count + 1);
            return base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    /// <summary>Writes every checkpoint down next to what <see cref="DiaryObserver"/> hears.</summary>
    private sealed class DiaryStore(IFlowStateStore inner, ConcurrentQueue<string> diary) : DelegatingFlowStateStore(inner)
    {
        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            diary.Enqueue("write");
            return base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    private sealed class DiaryObserver(ConcurrentQueue<string> diary) : IDurableFlowExecutionObserver, IInProcessTimerParkObserver
    {
        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            diary.Enqueue("waiting");
            return default;
        }

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
        {
            diary.Enqueue("completed");
            return default;
        }

        public void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc) => diary.Enqueue("parked");

        public void OnAwaitedStepWaitEnded(string flowId, string stepName) => diary.Enqueue("wait ended");
    }

    /// <summary>Takes its time over the Waiting event, and looks at the clock when the park is reported.</summary>
    private sealed class SlowWaitingObserver(VirtualTimeProvider clock, TimeSpan takes) : IDurableFlowExecutionObserver, IInProcessTimerParkObserver
    {
        public DateTime? ReportedEndUtc { get; private set; }

        public DateTimeOffset? ArmedWhenReported { get; private set; }

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            clock.Advance(takes);
            return default;
        }

        public void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
        {
            ReportedEndUtc = waitEndsAtUtc;
            ArmedWhenReported = clock.NextTimerDueAt;
        }
    }

    /// <summary>Takes its time over the Starting event.</summary>
    private sealed class SlowStartingObserver(VirtualTimeProvider clock, TimeSpan takes) : IDurableFlowExecutionObserver
    {
        public ValueTask OnStepStartingAsync(DurableFlowStepEvent step)
        {
            clock.Advance(takes);
            return default;
        }
    }

    /// <summary>Remembers the correlation id of the step that is starting.</summary>
    private sealed class CorrelationIdObserver : IDurableFlowExecutionObserver
    {
        public string? CorrelationId { get; private set; }

        public ValueTask OnStepStartingAsync(DurableFlowStepEvent step)
        {
            CorrelationId = step.CorrelationId;
            return default;
        }
    }

    private sealed class FailingWaitObserver(Exception failure) : IDurableFlowExecutionObserver
    {
        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step) => ValueTask.FromException(failure);
    }

    /// <summary>A channel whose waits the test settles by hand.</summary>
    private sealed class ScriptedSubscriber(Func<ScriptedWaiter> next) : IAsyncResponseSubscriber
    {
        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
            => Task.FromResult((IAsyncResponseWaiter<T>)(object)next());
    }

    /// <summary>
    /// A channel whose one wait is registered for recovery, and the store with that registration, where the engine can take it
    /// away once the wait has left it behind.
    /// </summary>
    private sealed class ScriptedRecovery(ScriptedWaiter waiter) : IRecoverableAsyncResponseSubscriber, IRecoveryStateStore
    {
        private ReflectionCallDto? _resumeCallback;

        public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
            string correlationId,
            ReflectionCallDto? resumeCallback = null,
            ReflectionCallDto? failureCallback = null,
            Func<T, ValueTask<bool>>? completionPredicate = null,
            TimeSpan? timeout = null) where T : IAsyncResponsePayload
        {
            _resumeCallback = resumeCallback;
            return Task.FromResult((IAsyncResponseWaiter<T>)(object)waiter);
        }

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult<IReadOnlyList<RecoveryState>>(waiter.Registration == "deleted"
                ? []
                : [new RecoveryState { CorrelationId = correlationId, RegistrationId = Guid.NewGuid(), ResumeCallback = _resumeCallback }]);
        }

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            waiter.LoseRegistration();
            return Task.FromResult(true);
        }

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
            => throw new NotSupportedException();
    }

    private sealed class ScriptedWaiter : IAsyncResponseWaiter<OperationResult>, IRecoveryRetainingWaiter
    {
        public static ScriptedWaiter Answered()
        {
            var waiter = new ScriptedWaiter();
            waiter.Response.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
            return waiter;
        }

        public TaskCompletionSource<OperationResult> Response { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>What became of the wait's recovery registration. The first disposal decides, as on the channels.</summary>
        public string? Registration { get; private set; }

        public Task<OperationResult> ResponseTask => Response.Task;

        public ValueTask DisposeAsync() => End("deleted");

        public ValueTask DisposeKeepingRecoveryAsync() => End("kept");

        /// <summary>Somebody has deleted it in the store.</summary>
        public void LoseRegistration() => Registration = "deleted";

        /// <summary>Whether a delivery is still at work when the wait ends, so that nobody can tell what it has got.</summary>
        public bool EndsInDoubt { get; set; }

        private ValueTask End(string registration)
        {
            Registration ??= registration;
            if (EndsInDoubt)
                Response.TrySetException(new AsyncResponseIndeterminateDeliveryException("r68-in-doubt", TimeSpan.FromSeconds(30)));
            Response.TrySetCanceled();
            return ValueTask.CompletedTask;
        }
    }
}
