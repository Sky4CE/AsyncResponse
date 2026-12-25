using System.Text.Json;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, durable-flow engine: the execution lease's clocks and its ledger gate, what the
/// executor records of a failure, and what it reports to observers and operators.
/// </summary>
public sealed class Round68FlowEngineTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan Ttl = TimeSpan.FromHours(1);

    private const string FlowId = "r68-flow";

    // ---------------------------------------------------------------------------------------------
    // The lease term, measured on both clocks.

    /// <summary>
    /// A machine that slept, or a VM that was paused, resumes with its wall clock stepped forward and
    /// a monotonic clock that did not count the pause. Judged by the monotonic clock alone the lease
    /// read as held for the rest of its term, although the database had expired it minutes ago.
    /// </summary>
    [Fact]
    public async Task ExecutionLease_IsLost_WhenTheHostWasSuspendedPastItsTerm()
    {
        var clock = new SuspendableClock();
        await using var lease = new FlowExecutionLease(new GatedUpdateStore(), FlowId, "lease", new DurableFlowOptions(), NullLogger.Instance, clock);
        clock.Suspend(TimeSpan.FromSeconds(30));
        Assert.False(lease.IsLost, "half the term is left");

        clock.Suspend(TimeSpan.FromSeconds(31));

        Assert.True(lease.IsLost, "61 s of a 60 s term have passed, most of them while the host was suspended");
        Assert.Throws<DurableFlowLeaseLostException>(() => lease.ThrowIfLost());
        Assert.True(lease.LostToken.IsCancellationRequested);
    }

    /// <summary>
    /// A renewal starts a new term on both clocks at once. With one of the two anchors left behind,
    /// the wall-clock steps before and after it (35 s + 35 s) would add up past the 60 s term. (Pins
    /// the clock pair; the old code had one clock and passes.)
    /// </summary>
    [Fact]
    public async Task ExecutionLease_ARenewalReanchorsBothClocks()
    {
        var clock = new SuspendableClock();
        var store = new GatedUpdateStore();
        await using var lease = new FlowExecutionLease(store, FlowId, "lease", new DurableFlowOptions(), NullLogger.Instance, clock);

        clock.Suspend(TimeSpan.FromSeconds(35));
        clock.Running.Advance(TimeSpan.FromSeconds(20));
        // The loop arms its next 20 s wait only after it has recorded the renewed term; until then the
        // earliest timer is the deadline watcher's, 40 s away.
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock.Running, TimeSpan.FromSeconds(20));
        Assert.Equal(1, store.Renewals);
        clock.Suspend(TimeSpan.FromSeconds(35));

        Assert.False(lease.IsLost, "the renewal 35 s ago started a new term");
        lease.ThrowIfLost();
    }

    /// <summary>
    /// The guard is what keeps a resumed host from running the next step body beside — or, as here,
    /// long after — the replica that took the run over. Before, "charge" ran and only its checkpoint
    /// was refused.
    /// </summary>
    [Fact]
    public async Task AHostSuspendedBetweenTwoSteps_DoesNotRunTheNextStepBody()
    {
        var clock = new SuspendableClock();
        var store = new InMemoryFlowStateStore(clock);
        var flow = new TwoStepFlow();
        await using var provider = Provider(store, services => services.AddSingleton(flow));
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<TwoStepFlow>(), TimeSpan.FromDays(1)));
        var executor = Executor(provider, timeProvider: clock);

        var run = executor.ExecuteAsync(FlowId);
        await flow.BetweenTheSteps.Task.WaitAsync(Guard);
        clock.Suspend(TimeSpan.FromMinutes(10));
        flow.Continue.TrySetResult();

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => run.WaitAsync(Guard));
        Assert.Equal(["reserve"], flow.Bodies);
    }

    // ---------------------------------------------------------------------------------------------
    // The ledger gate: one write of an execution at a time.

    /// <summary>
    /// Two overlapping saves share one ledger object. The second used to move its revision while the
    /// store still held the first one's JSON, so either a write was refused and the run abandoned, or
    /// — with the second in flight when the first bound its revision column — the stored revision and
    /// the one inside the JSON disagreed and the ledger never loaded again. Before, the second save
    /// fails at once.
    /// </summary>
    [Fact]
    public async Task OverlappingSaves_AreWrittenOneAfterTheOther_AndTheLedgerStillLoads()
    {
        var store = new GatedUpdateStore();
        await using var lease = Lease(store);
        var state = new FlowState { FlowId = FlowId };

        Task first = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        Task second = lease.SaveAsync(state, Ttl);
        Assert.False(second.IsCompleted, "the second save did not wait for the write in flight");
        Assert.Equal(1, store.Updates);
        store.ReleaseFirstUpdate.TrySetResult();

        await first.WaitAsync(Guard);
        await second.WaitAsync(Guard);
        Assert.Equal(2, state.Revision);
        Assert.Equal(2, (await store.LoadAsync(FlowId))!.Revision);
        Assert.False(lease.IsLost);
    }

    /// <summary>
    /// A caller that gives up while it waits has written nothing, so there is nothing to settle later
    /// and the lease is untouched. (New surface: before, no save waited.)
    /// </summary>
    [Fact]
    public async Task ASaveCancelledWhileItWaits_WritesNothing_AndLeavesNothingToSettle()
    {
        var store = new GatedUpdateStore();
        await using var lease = Lease(store);
        var state = new FlowState { FlowId = FlowId };
        using var cancel = new CancellationTokenSource();

        var first = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        var waiting = lease.SaveAsync(state, Ttl, cancel.Token);
        await cancel.CancelAsync();

        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(Guard));
        Assert.Equal(cancel.Token, cancelled.CancellationToken);
        Assert.False(lease.IsLost);

        store.ReleaseFirstUpdate.TrySetResult();
        Assert.True(await first.WaitAsync(Guard));
        await lease.ResolveUncertainSaveAsync(state);
        Assert.True(await lease.SaveAsync(state, Ttl));
        Assert.Equal(2, store.Updates);
        Assert.Equal(0, store.CurrentLoads);
        Assert.Equal(2, state.Revision);
    }

    /// <summary>
    /// A store call that never answers must not hold the writes behind it past the lease: another
    /// worker owns the run by then. The loss is reported even though the caller cancelled as well,
    /// and it carries the failure the save was recording. (New surface.)
    /// </summary>
    [Fact]
    public async Task ASaveWaitingBehindAWedgedOne_EndsWhenTheLeaseIsLost()
    {
        var clock = new VirtualTimeProvider();
        var store = new GatedUpdateStore { RenewalAnswer = false };
        await using var lease = Lease(store, clock);
        var state = new FlowState { FlowId = FlowId };
        var cause = new InvalidOperationException("the attempt's own failure");
        using var cancel = new CancellationTokenSource();
        var leaseLost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = lease.LostToken.Register(() => leaseLost.TrySetResult());

        var wedged = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        var waiting = lease.SaveAsync(state, Ttl, cancel.Token, cause);
        clock.Advance(TimeSpan.FromSeconds(20)); // the renewal is refused: the run was taken over
        await leaseLost.Task.WaitAsync(Guard);
        await cancel.CancelAsync();

        var lost = await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => waiting.WaitAsync(Guard));
        Assert.Same(cause, lost.InnerException);
        Assert.Equal(1, store.Updates);

        store.ReleaseFirstUpdate.TrySetResult();
        await wedged.WaitAsync(Guard);
    }

    /// <summary>
    /// <c>prepare</c> applies the caller's changes with the gate held — never while another write is
    /// being serialized — and decides whether there is anything to write. A throw writes nothing, and
    /// leaves the lease and the gate usable. (New surface.)
    /// </summary>
    [Fact]
    public async Task Prepare_RunsWithTheGateHeld_AndDecidesWhetherAnythingIsWritten()
    {
        var store = new GatedUpdateStore();
        await using var lease = Lease(store);
        var state = new FlowState { FlowId = FlowId, LastMessage = "first" };
        var prepared = false;

        var first = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        var declined = lease.SaveAsync(state, Ttl, prepare: () =>
        {
            prepared = true;
            return false;
        });
        Assert.False(prepared, "prepare ran while another write was in flight");
        store.ReleaseFirstUpdate.TrySetResult();

        Assert.True(await first.WaitAsync(Guard));
        Assert.False(await declined.WaitAsync(Guard));
        Assert.True(prepared);
        Assert.Equal(1, store.Updates);
        Assert.Equal(1, state.Revision);

        var boom = new InvalidOperationException("prepare failed");
        Assert.Same(boom, await Assert.ThrowsAsync<InvalidOperationException>(() => lease.SaveAsync(state, Ttl, prepare: () => throw boom)));
        Assert.False(lease.IsLost);
        Assert.Equal(1, state.Revision);

        Assert.True(await lease.SaveAsync(state, Ttl, prepare: () =>
        {
            state.LastMessage = "applied";
            return true;
        }).WaitAsync(Guard));
        var persisted = (await store.LoadAsync(FlowId))!;
        Assert.Equal(2, persisted.Revision);
        Assert.Equal("applied", persisted.LastMessage);
    }

    /// <summary>
    /// Reading the ledger back and adopting its revision takes the same gate: read beside a write in
    /// flight, the adopted revision is the one that write is about to replace. A failed read leaves
    /// the gate free. (New surface.)
    /// </summary>
    [Fact]
    public async Task WithLedger_WaitsForAWriteInFlight_AndWritesNothingItself()
    {
        var store = new GatedUpdateStore();
        await using var lease = Lease(store);
        var state = new FlowState { FlowId = FlowId };

        var first = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        var adopted = lease.WithLedgerAsync(async () =>
        {
            state.Revision = (await store.LoadAsync(FlowId))!.Revision;
            return state.Revision;
        });
        Assert.False(adopted.IsCompleted, "the ledger was read beside a write in flight");
        store.ReleaseFirstUpdate.TrySetResult();

        Assert.True(await first.WaitAsync(Guard));
        Assert.Equal(1, await adopted.WaitAsync(Guard));
        Assert.Equal(1, store.Updates);

        await Assert.ThrowsAsync<TimeoutException>(() => lease.WithLedgerAsync<bool>(() => throw new TimeoutException("the read failed")));
        Assert.True(await lease.SaveAsync(state, Ttl).WaitAsync(Guard));
        Assert.Equal(2, state.Revision);
    }

    /// <summary>
    /// Ending a lease — a committed park, or disposal — does not queue behind a write in flight: a
    /// store call that never answers would hold a finished delivery. A write still waiting behind it is
    /// told at once that the lease is gone. (New surface: before, no save waited.)
    /// </summary>
    [Fact]
    public async Task EndingTheLease_DoesNotWaitForAWriteInFlight()
    {
        var store = new GatedUpdateStore();
        var lease = Lease(store);
        var state = new FlowState { FlowId = FlowId };

        var wedged = lease.SaveAsync(state, Ttl);
        await store.FirstUpdateStarted.Task.WaitAsync(Guard);
        var waiting = lease.SaveAsync(state, Ttl);

        await lease.EndForParkAsync().WaitAsync(Guard);
        await lease.DisposeAsync().AsTask().WaitAsync(Guard);
        Assert.Equal(1, store.Releases);
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => waiting.WaitAsync(Guard));
        Assert.False(wedged.IsCompleted);
        Assert.Equal(1, store.Updates);

        store.ReleaseFirstUpdate.TrySetResult();
        await wedged.WaitAsync(Guard);
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => lease.SaveAsync(state, Ttl));
    }

    /// <summary>
    /// Progress reports that flow code did not await are still being written when its body ends. The
    /// outcome's own write comes after them and must carry the outcome's text. Before, the second
    /// report was refused and took the lease with it, so the run's outcome was not recorded at all.
    /// </summary>
    [Theory]
    [InlineData(null, FlowRunStatus.Succeeded, "Flow completed.")]
    [InlineData(true, FlowRunStatus.Failed, "card declined")]
    [InlineData(false, FlowRunStatus.Running, "card declined")]
    public async Task ReportsStillBeingWrittenWhenTheRunEnds_DoNotReplaceItsOutcome(bool? failsTerminally, FlowRunStatus status, string message)
    {
        Exception? failure = failsTerminally switch
        {
            null => null,
            true => new DurableFlowFailedException("card declined"),
            false => new InvalidOperationException("card declined")
        };
        var inner = new InMemoryFlowStateStore();
        var store = new HeldUpdateStore(inner, static state => state.LastMessage == "10%");
        var flow = new UnawaitedReportsFlow(failure);
        await using var provider = Provider(store, services => services.AddSingleton(flow));
        Assert.True(await inner.TryCreateAsync(FlowId, Ledger<UnawaitedReportsFlow>(), TimeSpan.FromDays(1)));
        var executor = Executor(provider, options: new DurableFlowOptions { ProgressPersistenceInterval = TimeSpan.Zero });

        var run = executor.ExecuteAsync(FlowId);
        await store.Held.Task.WaitAsync(Guard);
        store.Release.TrySetResult();

        var propagated = await Record.ExceptionAsync(() => run.WaitAsync(Guard));
        Assert.Same(failsTerminally is false ? failure : null, propagated);
        await Task.WhenAll(flow.Reports).WaitAsync(Guard);
        var persisted = (await inner.LoadAsync(FlowId))!;
        Assert.Equal(status, persisted.Status);
        Assert.Equal(message, persisted.LastMessage);
    }

    /// <summary>
    /// A flow fails while its background report is being written, and cancels the report on the way out.
    /// The report had reached the store, so the save that records the failure first has to recognise it
    /// as this execution's own write. (Pins that check to what was written: read off the ledger object
    /// afterwards, the report already bore the failure's message, was taken for someone else's write,
    /// and the failure went unrecorded. The old code had no turns to wait for and passes.)
    /// </summary>
    [Fact]
    public async Task AReportCancelledAsTheFlowFails_DoesNotCostTheFailureItsRecord()
    {
        using var reporting = new CancellationTokenSource();
        var inner = new InMemoryFlowStateStore();
        var store = new CommitThenHangStore(inner, static state => state.LastMessage == "50%");
        var flow = new CancellableReportFlow(reporting.Token);
        await using var provider = Provider(store, services => services.AddSingleton(flow));
        Assert.True(await inner.TryCreateAsync(FlowId, Ledger<CancellableReportFlow>(), TimeSpan.FromDays(1)));

        // Everything here answers synchronously, so this returns with the failure's save waiting its turn.
        var run = Executor(provider, options: new DurableFlowOptions { ProgressPersistenceInterval = TimeSpan.Zero }).ExecuteAsync(FlowId);
        await store.Committed.Task.WaitAsync(Guard);
        await reporting.CancelAsync();

        Assert.Same(flow.Failure, await Record.ExceptionAsync(() => run.WaitAsync(Guard)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flow.Report!.WaitAsync(Guard));
        var persisted = (await inner.LoadAsync(FlowId))!;
        Assert.Equal("card declined", persisted.LastMessage);
        Assert.Equal(3, persisted.Revision); // the attempt, the report, the failure
    }

    // ---------------------------------------------------------------------------------------------
    // What the ledger records of a failure.

    /// <summary>
    /// The store refuses a ledger over 350 000 bytes (DynamoDB's default) and the failure's own text is
    /// longer. Before, the save that marks the run Failed was the one refused, on every delivery, so
    /// the run stayed Running for good.
    /// </summary>
    [Fact]
    public async Task ATerminalFailureWithAHugeMessage_StillFailsTheRun()
    {
        var store = new InMemoryFlowStateStore { MaxStateBytes = 350_000 };
        await using var provider = Provider(store, services => services.AddSingleton(new ThrowingFlow(new DurableFlowFailedException(HugeMessage))));
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<ThrowingFlow>(), TimeSpan.FromDays(1)));

        await Executor(provider).ExecuteAsync(FlowId);

        var persisted = (await store.LoadAsync(FlowId))!;
        Assert.Equal(FlowRunStatus.Failed, persisted.Status);
        AssertCut(persisted.LastMessage);
    }

    /// <summary>
    /// The same for an ordinary exception: the delivery fails with the flow's own exception. Before, it
    /// failed with the store's size rejection instead, and the ledger kept no trace of the failure.
    /// </summary>
    [Fact]
    public async Task ARetriableFailureWithAHugeMessage_IsRecorded_AndPropagatesAsItself()
    {
        var failure = new InvalidOperationException(HugeMessage);
        var store = new InMemoryFlowStateStore { MaxStateBytes = 350_000 };
        await using var provider = Provider(store, services => services.AddSingleton(new ThrowingFlow(failure)));
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<ThrowingFlow>(), TimeSpan.FromDays(1)));

        Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => Executor(provider).ExecuteAsync(FlowId)));

        var persisted = (await store.LoadAsync(FlowId))!;
        Assert.Equal(FlowRunStatus.Running, persisted.Status);
        AssertCut(persisted.LastMessage);
    }

    /// <summary>
    /// The lost-subscriber route: a remote failure whose message does not fit. Before, the callback
    /// threw on every attempt, the message was redelivered without end, and the run stayed Running.
    /// </summary>
    [Fact]
    public async Task ALostSubscriberFailureWithAHugeMessage_StillFailsTheRun()
    {
        var store = new InMemoryFlowStateStore { MaxStateBytes = 350_000 };
        await using var provider = Provider(store);
        var ledger = Ledger<ThrowingFlow>();
        ledger.Steps = new Dictionary<string, FlowStepState>(StringComparer.Ordinal)
        {
            ["remote"] = new() { PendingCorrelationId = "cid" }
        };
        Assert.True(await store.TryCreateAsync(FlowId, ledger, TimeSpan.FromDays(1)));

        await Executor(provider).FailAsync(FlowId, new InvalidOperationException(HugeMessage), "cid");

        var persisted = (await store.LoadAsync(FlowId))!;
        Assert.Equal(FlowRunStatus.Failed, persisted.Status);
        AssertCut(persisted.LastMessage);
    }

    /// <summary>The cap itself. (New surface.)</summary>
    [Fact]
    public void LedgerText_IsCutWellFormed_Once_AndOnlyWhenTooLong()
    {
        const int limit = FlowLedgerText.MaxMessageLength;
        var fits = new string('x', limit);
        Assert.Same(fits, FlowLedgerText.Cap(fits));
        Assert.Null(FlowLedgerText.Cap(null));

        var cut = FlowLedgerText.Cap(fits + "x");
        AssertCut(cut);
        Assert.Same(cut, FlowLedgerText.Cap(cut));

        // A surrogate pair straddling the cut is dropped whole, not halved.
        var kept = limit - FlowLedgerText.TruncationMarker.Length - 1;
        var before = new string('x', kept);
        Assert.Equal(before + FlowLedgerText.TruncationMarker, FlowLedgerText.Cap(before + "\U0001F600" + fits));

        // Half a pair that was broken before it got here becomes U+FFFD, in a short message and at the
        // cut alike, so the text that is stored reads back as the same text.
        foreach (var half in new[] { "\uD83D", "\uDE00" })
        {
            Assert.Equal("card \uFFFD declined", FlowLedgerText.Cap("card " + half + " declined"));

            var repaired = FlowLedgerText.Cap(before + half + fits);
            Assert.Equal(before + "\uFFFD" + FlowLedgerText.TruncationMarker, repaired);
            Assert.Same(repaired, FlowLedgerText.Cap(repaired));
            var ledger = FlowStateJson.Serialize(new FlowState { FlowId = FlowId, LastMessage = repaired });
            Assert.Equal(repaired, FlowStateJson.Deserialize(ledger, FlowId).LastMessage);
        }
    }

    /// <summary>
    /// An exception whose <c>Message</c> getter throws is recorded by its type name. Before, the
    /// getter's exception escaped from the executor's own catch, in place of the flow's.
    /// </summary>
    [Fact]
    public async Task AFailureWhoseMessageGetterThrows_IsRecordedByItsTypeName()
    {
        var failure = new UnreadableMessageException();
        var store = new InMemoryFlowStateStore();
        await using var provider = Provider(store, services => services.AddSingleton(new ThrowingFlow(failure)));
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<ThrowingFlow>(), TimeSpan.FromDays(1)));

        // Caught by hand: Assert.ThrowsAsync reads the exception's Message itself.
        Exception? thrown = null;
        try
        {
            await Executor(provider).ExecuteAsync(FlowId);
        }
        catch (Exception ex)
        {
            thrown = ex;
        }

        Assert.True(ReferenceEquals(failure, thrown), "the flow's own exception did not reach the transport");
        Assert.Equal(nameof(UnreadableMessageException), (await store.LoadAsync(FlowId))!.LastMessage);
    }

    // ---------------------------------------------------------------------------------------------
    // What observers and operators are told.

    /// <summary>
    /// The body finished but the store refused the save that says so: the run is still Running, and
    /// the attempt-failed event must not call it Succeeded. Before, it did, with "Flow completed.".
    /// </summary>
    [Fact]
    public async Task ASucceededRunTheStoreRefusesToRecord_IsReportedAsARunningAttemptThatFailed()
    {
        var inner = new InMemoryFlowStateStore();
        var store = new RefusingUpdateStore(inner, static state => state.Status == FlowRunStatus.Succeeded);
        await using var provider = Provider(store, services => services.AddSingleton<OneStepFlow>());
        Assert.True(await inner.TryCreateAsync(FlowId, Ledger<OneStepFlow>(), TimeSpan.FromDays(1)));
        var observer = new RunRecorder();

        await Assert.ThrowsAsync<InvalidOperationException>(() => Executor(provider, observer).ExecuteAsync(FlowId));

        var failed = Assert.Single(observer.AttemptFailed);
        Assert.Equal(FlowRunStatus.Running, failed.Status);
        Assert.Equal("Step 'only' completed.", failed.Message);
        Assert.Empty(observer.Finished);
        Assert.Equal(FlowRunStatus.Running, (await inner.LoadAsync(FlowId))!.Status);
    }

    /// <summary>
    /// A one-line lambda returns a client's response object that nobody looks at, and JSON cannot read it
    /// back: it has a member of an abstract type. Before, the run fails after the step's side effect, on
    /// every delivery. e0b674e7 finishes it, but says nothing.
    /// </summary>
    [Fact]
    public async Task AResultNobodyCanReadBack_LetsTheRunFinish_WithAWarning()
    {
        var log = new CollectingLogger();
        var store = new InMemoryFlowStateStore();
        await using var provider = Provider(store, services => services.AddSingleton<IgnoredResultFlow>());
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<IgnoredResultFlow>(), TimeSpan.FromDays(1)));

        await Executor(provider, logger: log.For<DurableFlowExecutor>()).ExecuteAsync(FlowId);

        Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync(FlowId))!.Status);
        Assert.Contains("step 'notify'", Assert.Single(log.Messages, message => message.Contains("cannot be read back", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    /// <summary>
    /// The flow is registered; something it needs is not. Before, the ledger said the flow itself was
    /// "not registered in DI" and told the operator to do what they had already done.
    /// </summary>
    [Fact]
    public async Task ARegisteredFlowWithAMissingDependency_NamesTheDependency()
    {
        var store = new InMemoryFlowStateStore();
        await using var provider = Provider(store, services => services.AddScoped<NeedyFlow>());
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<NeedyFlow>(), TimeSpan.FromDays(1)));

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => Executor(provider).ExecuteAsync(FlowId));

        Assert.Contains(nameof(IUnregisteredDependency), failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("not registered in DI", failure.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(IUnregisteredDependency), (await store.LoadAsync(FlowId))!.LastMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// The exception is also thrown when a live holder WAS proven — one executing this very job.
    /// Before, its message said the opposite of the reason inside it.
    /// </summary>
    [Fact]
    public void TheContendedExceptionsMessage_DoesNotDenyTheHolderItsReasonProves()
    {
        var contended = new DurableFlowLeaseContendedException(FlowId, "the lease 'x' is held by a live execution of this same worker job");

        Assert.Contains("cannot be acknowledged as a duplicate (the lease 'x' is held by a live execution", contended.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("cannot prove", contended.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // The lease-contention poll under the test kit's clock.

    /// <summary>
    /// The harness counts a delivery polling for another execution's lease on its own. Before, the
    /// poll's timer also read as "a job just began a virtual-time wait", which let the harness move the
    /// clock under another flow that was still running code.
    /// </summary>
    [Fact]
    public async Task TheLeaseContentionPoll_IsNotCountedAsAWaitAJobBegan_AndStillRunsOnTheClock()
    {
        var clock = new VirtualTimeProvider();
        var store = new InMemoryFlowStateStore(clock);
        await using var provider = Provider(store, services => services.AddSingleton<OneStepFlow>());
        Assert.True(await store.TryCreateAsync(FlowId, Ledger<OneStepFlow>(), TimeSpan.FromDays(1)));
        Assert.True(await store.TryAcquireLeaseAsync(FlowId, "a-worker-that-died", TimeSpan.FromMinutes(1)));
        var executor = Executor(provider, timeProvider: clock);

        // The in-memory store answers synchronously, so this returns parked on the first poll.
        var delivery = executor.ExecuteAsync(FlowId);

        Assert.Equal(1, executor.LeaseContentionWaits);
        Assert.Equal(clock.GetUtcNow() + TimeSpan.FromSeconds(2), clock.NextTimerDueAt);
        Assert.Null(clock.NextWaitDueAt);

        // The clock moves only while the delivery is asleep in the poll, so the run it then starts keeps
        // the lease it has just taken.
        var guard = Task.Delay(Guard);
        while (!delivery.IsCompleted)
        {
            Assert.False(guard.IsCompleted, "the poll no longer follows the clock");
            if (executor.LeaseContentionWaits == 1)
                clock.Advance(TimeSpan.FromSeconds(2));
            await Task.WhenAny(delivery, Task.Delay(1));
        }

        await delivery;
        Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync(FlowId))!.Status);
    }

    // ---------------------------------------------------------------------------------------------
    // An awaited step looks at its own ledger while it waits.

    /// <summary>
    /// Another process recovered the response, and its wake-up is acknowledged as a duplicate of this
    /// very execution. Before, nothing ended the wait until the step's timeout, a day away. A progress
    /// report still held back must not get in the way: written first, it would be refused (recovery
    /// moved the revision) and would cost the lease.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseRecoveredElsewhere_ReachesTheExecutionStillWaitingForIt(bool reportHeldBack)
    {
        await using var parked = await ParkAsync();
        if (reportHeldBack)
            await parked.Flow.Context!.ReportProgressAsync("halfway");
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        await parked.Run.WaitAsync(Guard);
        Assert.Equal("recovered", parked.Flow.Result?.Message);
        Assert.Equal(1, parked.Flow.Sent);
        Assert.Equal(1, parked.Flow.After);
        Assert.Equal(["remote", "after"], parked.Observer.CompletedSteps);
        Assert.Equal(FlowRunStatus.Succeeded, (await parked.Ledger.LoadAsync(FlowId))!.Status);
    }

    /// <summary>
    /// Another worker has the run (the store let the lease go early) and completed the step. The
    /// execution still waiting has not heard of it, and taking the result over writes nothing that would
    /// tell it before the next step's side effect, so the store is asked first. (New surface; without
    /// the question "after" runs here as well as at the new holder.)
    /// </summary>
    [Fact]
    public async Task ADeposedExecution_DoesNotGoOnFromTheNewHoldersCheckpoint()
    {
        await using var parked = await ParkAsync();
        parked.Ledger.ExpireAllLeases();
        Assert.True(await parked.Ledger.TryAcquireLeaseAsync(FlowId, "the-new-holder", TimeSpan.FromDays(1)));
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => parked.Run.WaitAsync(Guard));
        Assert.Null(parked.Flow.Result);
        Assert.Equal(0, parked.Flow.After);
    }

    /// <summary>
    /// One current read per look, after 1 minute and then at doubling gaps of up to 15, and no look's
    /// timer reads as a wait the job has just begun. (New surface.)
    /// </summary>
    [Fact]
    public async Task TheLooks_CostOneReadEach_AndSpreadOut()
    {
        LookStore? store = null;
        await using var parked = await ParkAsync(ledger => store = new LookStore(ledger));

        var looks = 0;
        foreach (var minutes in new[] { 1, 2, 4, 8, 15, 15 })
        {
            Assert.Equal(parked.Clock.GetUtcNow() + TimeSpan.FromMinutes(minutes), parked.Clock.NextTimerDueAt);
            Assert.Null(parked.Clock.NextWaitDueAt);
            parked.Clock.Advance(TimeSpan.FromMinutes(minutes));
            await DurableFlowContextTestSupport.WaitForArmedTimerAsync(parked.Clock, DurableFlowContext.MaxLedgerLookGap);
            Assert.Equal(++looks, store!.Looks);
        }

        parked.Channel.Respond(Answer("live"));
        await parked.Run.WaitAsync(Guard);
        Assert.Equal("live", parked.Flow.Result?.Message);
    }

    /// <summary>
    /// To the test kit a step that looks at its ledger is still parked: two looks into the wait the
    /// harness has not waited for the job to come to rest, and the reply still finds the step. (Pins the
    /// wait-ended event to the real end of the wait; the old code had no looks and passes.)
    /// </summary>
    [Fact]
    public async Task TheHarness_CountsAStepAsParked_WhileItLooksAtItsLedger()
    {
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<AwaitingFlow, TestFlowInput>();
        });
        var run = await harness.StartFlowAsync<AwaitingFlow, TestFlowInput>(new TestFlowInput(1));
        await run.WaitForAwaitingStepAsync("remote");

        await harness.AdvanceAsync(TimeSpan.FromMinutes(4));

        // Taken for running from the first look on, the job would have used up the real-time grace at
        // each of the nine lease renewals that follow. One or two lapses are a stalled machine.
        Assert.InRange(harness.Engine.SettleBudgetLapses, 0, 2);
        await run.ReplyAsync(Answer("live"));
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// A look the store fails is logged and skipped, without costing the lease although a progress
    /// report is waiting to be stored, and the next look finds the response. (New surface.)
    /// </summary>
    [Fact]
    public async Task AFailedLook_IsSkipped_AndTheNextOneStillFindsTheResponse()
    {
        var failed = false;
        await using var parked = await ParkAsync(ledger => new LookStore(ledger)
        {
            Look = read =>
            {
                if (failed)
                    return read();
                failed = true;
                return Task.FromException<FlowState?>(new IOException("the store is down"));
            }
        });
        await parked.Flow.Context!.ReportProgressAsync("halfway");
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(TimeSpan.FromMinutes(1));
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(parked.Clock, TimeSpan.FromMinutes(2));
        Assert.False(parked.Run.IsCompleted);
        Assert.IsType<IOException>(Assert.Single(parked.Log.Entries, LookFailure).Exception);
        parked.Clock.Advance(TimeSpan.FromMinutes(2));

        await parked.Run.WaitAsync(Guard);
        Assert.Equal("recovered", parked.Flow.Result?.Message);
    }

    /// <summary>
    /// The store hangs on a look, and the response arrives the normal way: the look is left behind, not
    /// waited for. (New surface.)
    /// </summary>
    [Fact]
    public async Task AResponseArrivingDuringAHungLook_IsTakenAtOnce()
    {
        var looking = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var parked = await ParkAsync(ledger => new LookStore(ledger)
        {
            Look = _ =>
            {
                looking.TrySetResult();
                return new TaskCompletionSource<FlowState?>().Task;
            }
        });

        parked.Clock.Advance(TimeSpan.FromMinutes(1));
        await looking.Task.WaitAsync(Guard);
        parked.Channel.Respond(Answer("live"));

        await parked.Run.WaitAsync(Guard);
        Assert.Equal("live", parked.Flow.Result?.Message);
        Assert.Equal(FlowRunStatus.Succeeded, (await parked.Ledger.LoadAsync(FlowId))!.Status);
    }

    /// <summary>
    /// The store answers the look and then hangs on the read that adopts its answer. That read holds the
    /// ledger gate, so whatever ends the wait has to get past it: here the response, which the channel
    /// delivers after all. The save that follows is refused, because recovery got there first, and the
    /// redelivery goes on from what recovery stored. Before, the execution hangs. (New surface on
    /// e0b674e7.)
    /// </summary>
    [Fact]
    public async Task AResponseArrivingWhileTheAdoptingReadHangs_EndsTheWait()
    {
        var hanging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        await using var parked = await ParkAsync(ledger => new LookStore(ledger)
        {
            Look = read =>
            {
                if (++reads != 2)
                    return read();
                hanging.TrySetResult();
                return new TaskCompletionSource<FlowState?>().Task;
            }
        });
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);
        await hanging.Task.WaitAsync(Guard);
        parked.Channel.Respond(Answer("live"));

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => parked.Run.WaitAsync(Guard));
        var step = (await parked.Ledger.LoadAsync(FlowId))!.Steps!["remote"];
        Assert.True(step.Completed);
        Assert.Contains("recovered", step.ResultJson, StringComparison.Ordinal);
    }

    /// <summary>
    /// The same with nothing else to end the wait: the read is given up after its limit, and the next
    /// look takes the answer. Before, the execution hangs. (New surface on e0b674e7.)
    /// </summary>
    [Fact]
    public async Task AnAdoptingReadThatHangs_IsGivenUp_AndTheNextLookTakesTheAnswer()
    {
        var reads = 0;
        await using var parked = await ParkAsync(ledger => new LookStore(ledger)
        {
            Look = read => ++reads == 2 ? new TaskCompletionSource<FlowState?>().Task : read()
        });
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(TimeSpan.FromMinutes(1));
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(parked.Clock, FlowExecutionLease.DisposeJoinLimit);
        parked.Clock.Advance(FlowExecutionLease.DisposeJoinLimit);
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(parked.Clock, TimeSpan.FromMinutes(2));
        Assert.False(parked.Run.IsCompleted);
        parked.Clock.Advance(TimeSpan.FromMinutes(2));

        await parked.Run.WaitAsync(Guard);
        Assert.Equal("recovered", parked.Flow.Result?.Message);
        Assert.Equal(1, parked.Flow.After);
    }

    /// <summary>
    /// The channel speaks up while the recovered answer is being taken over. A response still wins, and
    /// is what the ledger ends up with. The step's timeout does not, since the answer is there. (New
    /// surface.)
    /// </summary>
    [Theory]
    [InlineData(true, "live")]
    [InlineData(false, "recovered")]
    public async Task AResponseArrivingDuringTheAdoption_Wins_AndATimeoutDoesNot(bool responds, string expected)
    {
        var channel = new RetainingChannel();
        var reads = 0;
        await using var parked = await ParkAsync(ledger => new LookStore(ledger)
        {
            Look = read =>
            {
                // The second read of the look is the one that adopts.
                if (++reads == 2 && responds)
                    channel.Respond(Answer("live"));
                else if (reads == 2)
                    channel.Fail(new TimeoutException("the step timed out"));
                return read();
            }
        }, channel);
        await RecoverElsewhereAsync(parked);

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        await parked.Run.WaitAsync(Guard);
        Assert.Equal(expected, parked.Flow.Result?.Message);
        var persisted = (await parked.Ledger.LoadAsync(FlowId))!;
        Assert.Equal(FlowRunStatus.Succeeded, persisted.Status);
        Assert.Contains(expected, persisted.Steps!["remote"].ResultJson, StringComparison.Ordinal);
    }

    /// <summary>
    /// A run someone else ended or suspended frees the worker slot of the execution still waiting in it.
    /// On e0b674e7 the execution holds the slot until the step's timeout. A suspended run still takes the
    /// response, so the step's recovery registration stays; of a run that is over nothing re-attaches,
    /// and a registration left behind would be reported as a stuck flow for days. (The tree before the
    /// fix keeps it in every row, so the first two fail there.)
    /// </summary>
    [Theory]
    [InlineData(FlowRunStatus.Failed, false)]
    [InlineData(FlowRunStatus.Succeeded, false)]
    [InlineData(FlowRunStatus.Suspended, true)]
    public async Task ARunEndedElsewhere_EndsTheExecutionStillWaitingInIt(FlowRunStatus status, bool keepsRecovery)
    {
        var channel = new RetainingChannel();
        await using var parked = await ParkAsync(channel: channel);
        await SetStatusAsync(parked, status);

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => parked.Run.WaitAsync(Guard));
        Assert.Equal(keepsRecovery, channel.KeptRecovery);
        Assert.True(channel.ResponseTask.IsCanceled, "the wait was not ended");
        Assert.Equal(status, (await parked.Ledger.LoadAsync(FlowId))!.Status);
    }

    /// <summary>
    /// A channel whose registration goes with the waiter: giving up the wait of a suspended run would
    /// drop the response, so the execution stays and checkpoints it. (New surface: pins the exception to
    /// the test above.)
    /// </summary>
    [Fact]
    public async Task ASuspendedRun_KeepsWaiting_WhereNothingElseWouldCatchTheResponse()
    {
        LookStore? store = null;
        await using var parked = await ParkAsync(ledger => store = new LookStore(ledger), new ScriptedChannel());
        await SetStatusAsync(parked, FlowRunStatus.Suspended);

        parked.Clock.Advance(TimeSpan.FromMinutes(1));
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(parked.Clock, TimeSpan.FromMinutes(2));
        Assert.Equal(1, store!.Looks);
        Assert.False(parked.Run.IsCompleted);
        parked.Channel.Respond(Answer("late"));

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => parked.Run.WaitAsync(Guard));
        var persisted = (await parked.Ledger.LoadAsync(FlowId))!;
        Assert.Equal(FlowRunStatus.Suspended, persisted.Status);
        Assert.True(persisted.Steps!["remote"].Completed);
    }

    /// <summary>
    /// A report made within a second of the last write is held back, and a long wait writes nothing
    /// else. Before, operators read the older message until the response came.
    /// </summary>
    [Fact]
    public async Task AReportHeldBackDuringALongWait_IsStoredAtTheNextLook()
    {
        await using var parked = await ParkAsync();
        await parked.Flow.Context!.ReportProgressAsync("halfway");
        Assert.NotEqual("halfway", (await parked.Ledger.LoadAsync(FlowId))!.LastMessage);

        parked.Clock.Advance(TimeSpan.FromMinutes(1));

        var guard = Task.Delay(Guard);
        while ((await parked.Ledger.LoadAsync(FlowId))!.LastMessage != "halfway")
        {
            Assert.False(guard.IsCompleted, "the report was not stored");
            await Task.Delay(1);
        }

        Assert.False(parked.Run.IsCompleted);
        parked.Channel.Respond(Answer("live"));
        await parked.Run.WaitAsync(Guard);
    }

    /// <summary>
    /// The store fails that write. It is logged, and costs the lease like every failed save, so the
    /// execution ends with the registration left behind and no failure recorded. (New surface.)
    /// </summary>
    [Fact]
    public async Task AReportTheStoreRefusesDuringALongWait_EndsTheExecutionLikeAnyFailedSave()
    {
        var channel = new RetainingChannel();
        await using var parked = await ParkAsync(ledger => new RefusingUpdateStore(ledger, static state => state.LastMessage == "halfway"), channel);
        await parked.Flow.Context!.ReportProgressAsync("halfway");

        parked.Clock.Advance(DurableFlowContext.FirstLedgerLook);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => parked.Run.WaitAsync(Guard));
        Assert.IsType<InvalidOperationException>(Assert.Single(parked.Log.Entries, LookFailure).Exception);
        Assert.True(channel.KeptRecovery);
        var step = (await parked.Ledger.LoadAsync(FlowId))!.Steps!["remote"];
        Assert.Equal(parked.Flow.CorrelationId, step.PendingCorrelationId);
        Assert.False(step.Faulted);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static readonly Predicate<(string Message, Exception? Exception)> LookFailure =
        static entry => entry.Message.Contains("could not look at its ledger", StringComparison.Ordinal);

    private static OperationResult Answer(string message) => new() { Status = OperationStatus.Completed, Message = message };

    /// <summary>What lost-subscriber recovery does in another process: checkpoint the answer and wake the run.</summary>
    private static Task RecoverElsewhereAsync(Parked parked)
        => Executor(parked.Provider, timeProvider: parked.Clock).RecoverAsync(FlowId, Answer("recovered"), parked.Flow.CorrelationId!);

    private static async Task SetStatusAsync(Parked parked, FlowRunStatus status)
        => Assert.True(await FlowStateConcurrency.MutateAsync(parked.Ledger, FlowId, TimeSpan.FromDays(10), parked.Clock, state =>
        {
            state.Status = status;
            return true;
        }));

    /// <summary>
    /// Starts <see cref="AwaitingFlow"/> and returns once it is parked on its response. The lease
    /// outlasts the test, so no renewal competes with the looks for the clock.
    /// </summary>
    private static async Task<Parked> ParkAsync(Func<IFlowStateStore, IFlowStateStore>? wrap = null, ScriptedChannel? channel = null)
    {
        var clock = new VirtualTimeProvider();
        var ledger = new InMemoryFlowStateStore(clock);
        var flow = new AwaitingFlow();
        var observer = new RunRecorder();
        var log = new CollectingLogger();
        channel ??= new RetainingChannel();
        var provider = Provider(wrap?.Invoke(ledger) ?? ledger, services => services.AddSingleton(flow));
        Assert.True(await ledger.TryCreateAsync(FlowId, Ledger<AwaitingFlow>(), TimeSpan.FromDays(10)));

        // Everything up to the wait answers synchronously, so the call returns with the step parked.
        var run = Executor(provider, observer, clock, DurableFlowContextTestSupport.Options(), channel, log.For<DurableFlowExecutor>()).ExecuteAsync(FlowId);
        Assert.False(run.IsCompleted, "the flow is not waiting for its response");
        Assert.Equal(1, flow.Sent);
        return new Parked(provider, ledger, clock, flow, channel, observer, log, run);
    }

    private sealed record Parked(
        ServiceProvider Provider,
        InMemoryFlowStateStore Ledger,
        VirtualTimeProvider Clock,
        AwaitingFlow Flow,
        ScriptedChannel Channel,
        RunRecorder Observer,
        CollectingLogger Log,
        Task Run) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => Provider.DisposeAsync();
    }

    /// <summary>A channel that is its own only waiter, answered by the test.</summary>
    private class ScriptedChannel : IAsyncResponseSubscriber, IAsyncResponseWaiter<OperationResult>
    {
        private readonly TaskCompletionSource<OperationResult> _response = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<OperationResult> ResponseTask => _response.Task;

        public void Respond(OperationResult response) => _response.TrySetResult(response);

        public void Fail(Exception failure) => _response.TrySetException(failure);

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
            => Task.FromResult((IAsyncResponseWaiter<T>)(object)this);

        public ValueTask DisposeAsync()
        {
            _response.TrySetCanceled();
            return default;
        }
    }

    /// <summary>The same with a recovery registration that can outlive the wait, like every built-in channel's.</summary>
    private sealed class RetainingChannel : ScriptedChannel, IRecoveryRetainingWaiter
    {
        public bool KeptRecovery { get; private set; }

        public ValueTask DisposeKeepingRecoveryAsync()
        {
            KeptRecovery = true;
            return DisposeAsync();
        }
    }

    /// <summary>Counts the current reads, and lets the test answer them.</summary>
    private sealed class LookStore(IFlowStateStore inner) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        private int _looks;

        public int Looks => Volatile.Read(ref _looks);

        public Func<Func<Task<FlowState?>>, Task<FlowState?>> Look { get; init; } = static read => read();

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _looks);
            return Look(() => base.LoadCurrentAsync(flowId, cancellationToken));
        }
    }

    private static readonly string HugeMessage = new('x', 400_000);

    private static void AssertCut(string? message)
    {
        Assert.NotNull(message);
        Assert.Equal(FlowLedgerText.MaxMessageLength, message.Length);
        Assert.EndsWith(FlowLedgerText.TruncationMarker, message, StringComparison.Ordinal);
    }

    private static FlowExecutionLease Lease(IFlowStateStore store, VirtualTimeProvider? clock = null)
        => new(store, FlowId, "lease", new DurableFlowOptions(), NullLogger.Instance, clock ?? new VirtualTimeProvider());

    private static FlowState Ledger<TFlow>() => new()
    {
        FlowId = FlowId,
        FlowTypeName = typeof(TFlow).FullName,
        InputTypeName = typeof(TestFlowInput).FullName,
        InputJson = JsonSerializer.Serialize(new TestFlowInput(1)),
        Status = FlowRunStatus.Running
    };

    private static ServiceProvider Provider(IFlowStateStore store, Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(store);
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static DurableFlowExecutor Executor(
        ServiceProvider provider,
        IDurableFlowExecutionObserver? observer = null,
        TimeProvider? timeProvider = null,
        DurableFlowOptions? options = null,
        IAsyncResponseSubscriber? subscriber = null,
        ILogger<DurableFlowExecutor>? logger = null)
        => new(
            provider.GetRequiredService<IServiceScopeFactory>(),
            Mock.Of<IAsyncResponseBuilder>(),
            subscriber ?? Mock.Of<IAsyncResponseSubscriber>(),
            recoverableSubscriber: null,
            new AsyncResponseContextPropagation([]),
            options ?? new DurableFlowOptions(),
            logger ?? NullLogger<DurableFlowExecutor>.Instance,
            timeProvider: timeProvider,
            observers: observer is null ? null : [observer]);

    /// <summary>Virtual time that can be suspended: the wall clock moves on, the monotonic clock and its timers stand still.</summary>
    private sealed class SuspendableClock : TimeProvider
    {
        private long _suspendedTicks;

        public VirtualTimeProvider Running { get; } = new();

        public void Suspend(TimeSpan duration) => Interlocked.Add(ref _suspendedTicks, duration.Ticks);

        public override DateTimeOffset GetUtcNow() => Running.GetUtcNow() + TimeSpan.FromTicks(Interlocked.Read(ref _suspendedTicks));

        public override long GetTimestamp() => Running.GetTimestamp();

        public override long TimestampFrequency => Running.TimestampFrequency;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => Running.CreateTimer(callback, state, dueTime, period);
    }

    /// <summary>
    /// One ledger, written the way the relational stores write it: the state is serialized first, and
    /// its live revision is read again for the revision column once the connection is open. The first
    /// update stops between the two until the test releases it.
    /// </summary>
    private sealed class GatedUpdateStore() : DurableFlowContextTestSupport.DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        private string? _json;
        private long _revision;
        private int _updates;

        public TaskCompletionSource FirstUpdateStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseFirstUpdate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool RenewalAnswer { get; init; } = true;

        public int Updates => Volatile.Read(ref _updates);

        public int CurrentLoads { get; private set; }

        public int Renewals { get; private set; }

        public int Releases { get; private set; }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            var json = FlowStateJson.Serialize(state);
            if (Interlocked.Increment(ref _updates) == 1)
            {
                FirstUpdateStarted.TrySetResult();
                await ReleaseFirstUpdate.Task;
            }

            if (_revision != expectedRevision)
                return false;

            _json = json;
            _revision = state.Revision;
            return true;
        }

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (_json is null)
                return Task.FromResult<FlowState?>(null);

            var state = FlowStateJson.Deserialize(_json, flowId);
            return state.Revision == _revision
                ? Task.FromResult<FlowState?>(state)
                : throw new FlowStateUnreadableException(flowId, $"its stored revision is {_revision} but the revision inside its JSON is {state.Revision}");
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            CurrentLoads++;
            return LoadAsync(flowId, cancellationToken);
        }

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            Renewals++;
            return Task.FromResult(RenewalAnswer);
        }

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        {
            Releases++;
            return Task.CompletedTask;
        }
    }

    /// <summary>Holds the update the test picks until the test releases it.</summary>
    private sealed class HeldUpdateStore(IFlowStateStore inner, Func<FlowState, bool> hold) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public TaskCompletionSource Held { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (hold(state))
            {
                Held.TrySetResult();
                await Release.Task;
            }

            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    /// <summary>Takes the update the test picks, and then does not answer until its caller gives up.</summary>
    private sealed class CommitThenHangStore(IFlowStateStore inner, Func<FlowState, bool> hang) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public TaskCompletionSource Committed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            var hangs = hang(state);
            var written = await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, CancellationToken.None);
            if (hangs)
            {
                Committed.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            return written;
        }
    }

    /// <summary>Fails the updates the test picks.</summary>
    private sealed class RefusingUpdateStore(IFlowStateStore inner, Func<FlowState, bool> refuse) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => refuse(state)
                ? Task.FromException<bool>(new InvalidOperationException("the store refused the save")) // no outage, which would be repeated
                : base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
    }

    private sealed class RunRecorder : IDurableFlowExecutionObserver
    {
        public List<DurableFlowRunEvent> AttemptFailed { get; } = [];

        public List<DurableFlowRunEvent> Finished { get; } = [];

        public List<string> CompletedSteps { get; } = [];

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
        {
            CompletedSteps.Add(step.StepName);
            return default;
        }

        public ValueTask OnRunAttemptFailedAsync(DurableFlowRunEvent run)
        {
            AttemptFailed.Add(run);
            return default;
        }

        public ValueTask OnRunFinishedAsync(DurableFlowRunEvent run)
        {
            Finished.Add(run);
            return default;
        }
    }

    public sealed class UnreadableMessageException : Exception
    {
        public override string Message => throw new InvalidOperationException("the message getter failed");
    }

    /// <summary>Two steps with plain code between them, where the test holds the execution.</summary>
    public sealed class TwoStepFlow : IDurableFlow<TestFlowInput>
    {
        public TaskCompletionSource BetweenTheSteps { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Continue { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> Bodies { get; } = [];

        public async Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
        {
            await flow.StepAsync("reserve", () =>
            {
                Bodies.Add("reserve");
                return Task.CompletedTask;
            });
            BetweenTheSteps.TrySetResult();
            await Continue.Task;
            await flow.StepAsync("charge", () =>
            {
                Bodies.Add("charge");
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>An awaited step, then a local one.</summary>
    public sealed class AwaitingFlow : IDurableFlow<TestFlowInput>
    {
        public IDurableFlowContext? Context { get; private set; }

        public string? CorrelationId { get; private set; }

        public int Sent { get; private set; }

        public int After { get; private set; }

        public OperationResult? Result { get; private set; }

        public async Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
        {
            Context = flow;
            Result = await flow.AwaitStepAsync<OperationResult>(
                "remote",
                id =>
                {
                    CorrelationId = id;
                    Sent++;
                    return Task.CompletedTask;
                },
                timeout: TimeSpan.FromDays(1));
            await flow.StepAsync("after", () =>
            {
                After++;
                return Task.CompletedTask;
            });
        }
    }

    public sealed class ThrowingFlow(Exception failure) : IDurableFlow<TestFlowInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input) => throw failure;
    }

    /// <summary>Reports progress twice without awaiting either report, then ends as told.</summary>
    public sealed class UnawaitedReportsFlow(Exception? failure) : IDurableFlow<TestFlowInput>
    {
        public List<Task> Reports { get; } = [];

        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
        {
            Reports.Add(flow.ReportProgressAsync("10%"));
            Reports.Add(flow.ReportProgressAsync("20%"));
            return failure is null ? Task.CompletedTask : Task.FromException(failure);
        }
    }

    /// <summary>Fails while a progress report it can cancel is still being written.</summary>
    public sealed class CancellableReportFlow(CancellationToken reporting) : IDurableFlow<TestFlowInput>
    {
        public Task? Report { get; private set; }

        public Exception Failure { get; } = new InvalidOperationException("card declined");

        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
        {
            Report = flow.ReportProgressAsync("50%", reporting);
            return Task.FromException(Failure);
        }
    }

    public sealed class OneStepFlow : IDurableFlow<TestFlowInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input) => flow.StepAsync("only", () => Task.CompletedTask);
    }

    public abstract class ResponseBody
    {
        public string? MediaType { get; set; }
    }

    public sealed class TextBody : ResponseBody;

    public sealed class ClientResponse
    {
        public int StatusCode { get; set; }

        public ResponseBody? Body { get; set; }
    }

    public sealed class IgnoredResultFlow : IDurableFlow<TestFlowInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
            => flow.StepAsync("notify", () => Task.FromResult(new ClientResponse { StatusCode = 202, Body = new TextBody { MediaType = "text/plain" } }));
    }

    public interface IUnregisteredDependency;

    public sealed class NeedyFlow(IUnregisteredDependency dependency) : IDurableFlow<TestFlowInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input) => Task.FromResult(dependency);
    }
}
