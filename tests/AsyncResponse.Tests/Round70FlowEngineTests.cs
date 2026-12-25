using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Text;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;
using IScriptedJob = AsyncResponse.Tests.Round68HarnessTests.IScriptedJob;
using ScriptedJob = AsyncResponse.Tests.Round68HarnessTests.ScriptedJob;

namespace AsyncResponse.Tests;

/// <summary>
/// The flow engine where something has run out: a store that leaves a lease renewal without an answer, a ledger
/// with no room for one more sentence, a host that stops before a wake-up has had its turn. And what a replica
/// makes of a run whose flow, or whose time zone, it knows in another version.
/// </summary>
public sealed class Round70FlowEngineTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private const string FlowId = "r70-run";
    private const string ParentId = "r70-parent";
    private const string CorrelationId = "r70-question";

    // ---------------------------------------------------------------------------------------------
    // A lease renewal without an answer.

    /// <summary>The in-memory store, some of whose renewals get no answer, or a late one.</summary>
    private sealed class SilentStore(VirtualTimeProvider clock) : DelegatingFlowStateStore(new InMemoryFlowStateStore(clock))
    {
        private readonly ConcurrentQueue<TimeSpan> _asked = new();
        private TaskCompletionSource? _held;
        private int _silent;

        /// <summary>So many renewals from here on get no answer.</summary>
        public int Silent { set => Volatile.Write(ref _silent, value); }

        /// <summary>Whether the store's client stops waiting for an answer when its token trips.</summary>
        public bool HonoursTokens { get; init; } = true;

        public Exception? FailReleasesWith { get; set; }

        /// <summary>When each renewal was sent, counted from the clock's start.</summary>
        public IReadOnlyList<TimeSpan> Asked => [.. _asked];

        /// <summary>Holds the answer to the next renewal back until the result is completed.</summary>
        public TaskCompletionSource HoldNextAnswer()
            => _held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            _asked.Enqueue(clock.GetUtcNow() - VirtualTimeProvider.DefaultStartTime);
            if (Interlocked.Decrement(ref _silent) >= 0)
                await new TaskCompletionSource().Task.WaitAsync(HonoursTokens ? cancellationToken : CancellationToken.None);
            if (Interlocked.Exchange(ref _held, null) is { } held)
                await held.Task;

            return await Inner.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
        }

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => FailReleasesWith is { } failure ? Task.FromException(failure) : Inner.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
    }

    private static async Task<FlowExecutionLease> LeaseAsync(SilentStore store, VirtualTimeProvider clock, DurableFlowOptions? options = null, ILogger? logger = null)
    {
        Assert.True(await store.TryCreateAsync(FlowId, State(FlowId), TimeSpan.FromDays(3000)));
        return await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(store, FlowId, options ?? new DurableFlowOptions(), logger ?? NullLogger.Instance, clock)
            ?? throw new InvalidOperationException("The lease was not acquired.");
    }

    /// <summary>Ends an execution with the clock running, for the case that it waits for something. Nothing is said about how it ends.</summary>
    private sealed class Ending(FlowExecutionLease lease, VirtualTimeProvider clock) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await DriveAsync(clock, lease.DisposeAsync().AsTask());
    }

    /// <summary>Moves the clock from timer to timer until <paramref name="work"/> has ended.</summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Task work)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!work.IsCompleted)
        {
            if (clock.NextTimerDueAt is { } due && due <= clock.GetUtcNow() + TimeSpan.FromMinutes(1))
                clock.AdvanceTo(due);
            await Task.Delay(1, guard.Token);
        }
    }

    /// <summary>
    /// Waits for <paramref name="work"/>, which is to end while the clock stands still: moved, it could reach a limit
    /// before the threads that do the work have had their turn. Only work that hangs is ended by moving it, so that
    /// the test can say what it ended with.
    /// </summary>
    /// <returns>Whether it ended by itself.</returns>
    private static async Task<bool> EndsByItselfAsync(VirtualTimeProvider clock, Task work)
    {
        var byItself = await Task.WhenAny(work, Task.Delay(HangGuard)) == work;
        await DriveAsync(clock, work);
        return byItself;
    }

    /// <summary>
    /// A firewall has dropped the connection that one renewal is sent on. Every other call would get through, so the
    /// renewal has to be given up in time for another one.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARenewalThatGetsNoAnswer_DoesNotCostTheLease(bool clientHonoursItsToken)
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock) { Silent = 1, HonoursTokens = clientHonoursItsToken };
        var lease = await LeaseAsync(store, clock);
        await using var ending = new Ending(lease, clock);

        clock.Advance(TimeSpan.FromSeconds(70)); // the lease acquired at 0 s lasts 60 s

        Assert.False(lease.LostToken.IsCancellationRequested, $"the lease was lost; renewals were sent after {string.Join(", ", store.Asked)}");
        lease.ThrowIfLost();
        Assert.True((await store.ObserveLeaseAsync(FlowId))!.ExpiresAtUtc > clock.GetUtcNow().UtcDateTime);
    }

    /// <summary>
    /// While none gets an answer, they come closer together: the last one still has a chance to save the lease. Its
    /// end is where it always was.
    /// </summary>
    [Fact]
    public async Task RenewalsWithoutAnswers_AreRepeatedUntilTheLeaseIsOver()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock) { Silent = int.MaxValue };
        var lease = await LeaseAsync(store, clock);
        await using var ending = new Ending(lease, clock);

        clock.Advance(TimeSpan.FromSeconds(59));

        Assert.False(lease.IsLost);
        Assert.InRange(store.Asked.Count, 4, 12);
        Assert.InRange(store.Asked[^1], TimeSpan.FromSeconds(55), TimeSpan.FromSeconds(59));

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.True(lease.LostToken.IsCancellationRequested);
    }

    /// <summary>
    /// A renew interval close to the lease leaves little time, and a healthy store can need most of it: a fresh
    /// connection, another region. That renewal is not cut short for the sake of one after it.
    /// </summary>
    [Fact]
    public async Task ARenewalThatTakesItsTime_IsWaitedFor_CloseToTheEndOfTheLease()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock);
        var options = new DurableFlowOptions { ExecutionLeaseDuration = TimeSpan.FromSeconds(10), ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(9) };
        var lease = await LeaseAsync(store, clock, options);
        await using var ending = new Ending(lease, clock);
        var answer = store.HoldNextAnswer();
        clock.Advance(TimeSpan.FromSeconds(9.8)); // sent after 9 s

        var armed = clock.ArmSequence;
        answer.SetResult();
        using var guard = new CancellationTokenSource(HangGuard);
        while (clock.ArmSequence == armed) // until the loop has the answer, and waits for its next turn
            await Task.Delay(1, guard.Token);
        clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Single(store.Asked);
        Assert.False(lease.IsLost, "a renewal that was answered after 0.8 s came to nothing");
    }

    /// <summary>A third of a lease of many months is longer than a .NET timer runs.</summary>
    [Fact]
    public async Task TheLimitOfARenewal_IsOneThatATimerCanKeep()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock);
        var log = new CollectingLogger();
        var options = new DurableFlowOptions { ExecutionLeaseDuration = TimeSpan.FromDays(300), ExecutionLeaseRenewInterval = TimeSpan.FromDays(40) };
        var lease = await LeaseAsync(store, clock, options, log);
        await using var ending = new Ending(lease, clock);
        var answer = store.HoldNextAnswer();

        clock.Advance(TimeSpan.FromDays(40));

        Assert.Single(store.Asked);
        Assert.Empty(log.Messages); // one that cannot be armed fails the renewal at once
        answer.SetResult();
    }

    /// <summary>
    /// The answer to one renewal can come after the answer to one that was sent later. The lease then runs from the
    /// later one: read off the older, a lease renewed a moment ago is over.
    /// </summary>
    [Fact]
    public async Task ARenewalAnsweredLate_DoesNotSetTheLeaseBack()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock);
        var lease = await LeaseAsync(store, clock);
        await using var ending = new Ending(lease, clock);
        clock.Advance(TimeSpan.FromSeconds(1));
        var answer = store.HoldNextAnswer();
        var confirming = lease.ConfirmAsync();

        clock.Advance(TimeSpan.FromSeconds(64)); // renewed after 20, 40 and 60 s
        answer.SetResult();
        await confirming.WaitAsync(HangGuard);

        Assert.False(lease.IsLost, "the lease renewed 5 s ago counts as over");
    }

    /// <summary>
    /// The execution is over, and its lease is given back at once: a renewal that nobody answers has no say in that,
    /// whether or not its client listens to its token.
    /// </summary>
    [Fact]
    public async Task TheEndOfAnExecution_GivesTheLeaseBack_WithoutWaitingForARenewal()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock) { Silent = int.MaxValue, HonoursTokens = false };
        var lease = await LeaseAsync(store, clock);
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Single(store.Asked);

        var byItself = await EndsByItselfAsync(clock, lease.DisposeAsync().AsTask());

        Assert.True(byItself, "the end of the execution waited for the renewal");
        Assert.Null((await store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// A store that blocks the very thread it is called on cannot be given up on like that. The end of the execution
    /// waits for its limit then, and does not ask the same store for the release.
    /// </summary>
    [Fact]
    public async Task TheEndOfAnExecution_LeavesARenewalThatBlocksItsThread_AfterALimit()
    {
        var clock = new VirtualTimeProvider();
        var store = new SilentStore(clock);
        var log = new CollectingLogger();
        var lease = await LeaseAsync(store, clock, logger: log);
        var renewal = typeof(FlowExecutionLease).GetField("_renewal", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        renewal.SetValue(lease, new TaskCompletionSource().Task);

        var ended = lease.DisposeAsync().AsTask();
        await WaitForArmedTimerAsync(clock, FlowExecutionLease.DisposeJoinLimit);
        Assert.False(ended.IsCompleted);
        clock.Advance(FlowExecutionLease.DisposeJoinLimit);
        await ended.WaitAsync(HangGuard);

        Assert.Contains(log.Messages, message => message.Contains("did not stop within", StringComparison.Ordinal));
        Assert.NotNull((await store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>A transport with delayed delivery that lets the test look around right before a job is published.</summary>
    private sealed class HookedTransport : RecordingTransport, IDelayedWorkerTransport
    {
        public Func<Task> BeforePublish { get; set; } = () => Task.CompletedTask;

        public TimeSpan MaxPublishDelay => TimeSpan.FromDays(30);

        public new async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            await BeforePublish();
            await base.PublishAsync(job, cancellationToken);
        }

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => PublishAsync(job, cancellationToken);
    }

    /// <summary>An execution of 45 s, long enough for the first renewal to be given up on and the next to be answered.</summary>
    private sealed class LongExecution : IAsyncDisposable
    {
        private ServiceProvider _provider = null!;

        public VirtualTimeProvider Clock { get; } = new();

        public HookedTransport Transport { get; } = new();

        public SilentStore Store { get; private set; } = null!;

        public FlowExecutionLease Lease { get; private set; } = null!;

        public DurableFlowContext Context { get; private set; } = null!;

        public static async Task<LongExecution> StartAsync(bool renewalWithoutAnswer)
        {
            var run = new LongExecution();
            run._provider = BuildProvider(run.Transport, run.Clock);
            run.Store = new SilentStore(run.Clock) { Silent = renewalWithoutAnswer ? 1 : 0 };
            run.Lease = await LeaseAsync(run.Store, run.Clock);
            run.Context = CreateContext(run._provider, (await run.Store.LoadAsync(FlowId))!, run.Store, run.Lease, new DurableFlowOptions(), run.Clock, run.Transport);
            run.Clock.Advance(TimeSpan.FromSeconds(45));
            return run;
        }

        /// <summary>Parks the run on a long timer, and returns what that ended with.</summary>
        public async Task<Exception?> ParkAsync()
        {
            var parking = Context.DelayAsync("nap", TimeSpan.FromHours(6));
            await EndsByItselfAsync(Clock, parking);
            return await Record.ExceptionAsync(() => parking);
        }

        public async ValueTask DisposeAsync()
        {
            await new Ending(Lease, Clock).DisposeAsync();
            await _provider.DisposeAsync();
        }
    }

    /// <summary>
    /// The wake-up of a park takes a lease that changes for that of another live execution, and acknowledges itself. A
    /// store may still carry out a renewal long after its caller has given up on it, so with one of those about the
    /// lease has to be gone before the wake-up exists. Otherwise it goes right after, as ever.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWakeUpIsPublished_OnlyWhenNoRenewalCanChangeTheLeaseAnyMore(bool renewalWithoutAnswer)
    {
        await using var run = await LongExecution.StartAsync(renewalWithoutAnswer);
        FlowLeaseObservation? atPublish = null;
        run.Transport.BeforePublish = async () => atPublish = await run.Store.ObserveLeaseAsync(FlowId);

        Assert.IsType<DurableFlowSuspendedException>(await run.ParkAsync());

        Assert.Equal(1, run.Transport.Count);
        Assert.Equal(renewalWithoutAnswer, atPublish!.LeaseId is null);
        Assert.Null((await run.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>A lease that cannot be given back stays within reach of the renewal, so nothing is published. The delivery comes again.</summary>
    [Fact]
    public async Task AParkThatCannotGiveItsLeaseBack_WhileARenewalMayStillLand_PublishesNothing()
    {
        await using var run = await LongExecution.StartAsync(renewalWithoutAnswer: true);
        run.Store.FailReleasesWith = new IOException("the store is down");

        var outcome = await run.ParkAsync();

        Assert.Contains("could not park", Assert.IsType<InvalidOperationException>(outcome).Message, StringComparison.Ordinal);
        Assert.Equal(0, run.Transport.Count);
        Assert.False(run.Context.IsSuspended);
        Assert.True(run.Lease.LostToken.IsCancellationRequested, "the executor would try to record the failure, and report the refusal of that instead");
    }

    /// <summary>
    /// With the lease given back early there is nothing to go on with when the publish then fails. The attempt ends
    /// like one that has lost the run, with the failure that ended it.
    /// </summary>
    [Fact]
    public async Task AParkWhosePublishFails_AfterItsLeaseWasGivenBack_FailsWithThePublishesOwnError()
    {
        await using var run = await LongExecution.StartAsync(renewalWithoutAnswer: true);
        var failure = new IOException("the broker is down");
        run.Transport.FailPublishesWith = failure;

        Assert.Same(failure, await run.ParkAsync());

        Assert.False(run.Context.IsSuspended);
        Assert.True(run.Lease.LostToken.IsCancellationRequested);
    }

    // ---------------------------------------------------------------------------------------------
    // A ledger without room.

    public sealed class Script
    {
        public required Func<IDurableFlowContext, Task> Body { get; set; }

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

    /// <summary>
    /// A child run with a store that takes only so many bytes more than its ledger has. Its next write needs ten of
    /// them for itself: the revision and the attempts get a second digit, the time stamp gets fractions.
    /// </summary>
    private sealed class FullRun : IAsyncDisposable
    {
        private const int Revision = 9;
        private readonly ServiceProvider _provider;
        private readonly InMemoryFlowStateStore _store;
        private readonly RecordingTransport _transport;

        private FullRun(ServiceProvider provider, InMemoryFlowStateStore store, RecordingTransport transport, Script script, int size)
            => (_provider, _store, _transport, Script, SizeAtFirst) = (provider, store, transport, script, size);

        public Script Script { get; }

        /// <summary>The size of the ledger before anything is written to it.</summary>
        public int SizeAtFirst { get; }

        public static int SizeOf(FlowState ledger) => Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(ledger));

        public IDurableFlowExecutor Executor => _provider.GetRequiredService<IDurableFlowExecutor>();

        public int WakeUpsOf(string flowId) => _transport.Jobs.Count(job => job.Call.Params![0]!.Value as string == flowId);

        public async Task<FlowState> LedgerAsync() => (await _store.LoadAsync(FlowId))!;

        public static async Task<FullRun> StartAsync(int room, Func<IDurableFlowContext, Task>? flow = null, string lastMessage = "Step 'create-workspace' completed.")
        {
            var started = VirtualTimeProvider.DefaultStartTime.UtcDateTime;
            var state = new FlowState
            {
                FlowId = FlowId,
                FlowTypeName = typeof(ScriptedFlow).FullName,
                InputTypeName = typeof(string).FullName,
                InputJson = "\"input\"",
                LastMessage = lastMessage,
                CreatedAtUtc = started,
                UpdatedAtUtc = started,
                Attempts = 9,
                Revision = Revision,
                ParentFlowId = ParentId,
                ParentStepName = "child",
                Steps = new()
                {
                    ["create-workspace"] = new() { Completed = true, ResultJson = $"\"{new string('w', 16 * 1024)}\"", CompletedAtUtc = started },
                    ["remote"] = new() { PendingCorrelationId = CorrelationId, PendingPayloadTypeFullName = typeof(OperationResult).FullName, AwaitDeadlineUtc = started.AddDays(7) }
                }
            };
            var clock = new VirtualTimeProvider(VirtualTimeProvider.DefaultStartTime.AddTicks(1234567));
            var size = SizeOf(state);
            var store = new InMemoryFlowStateStore(clock) { MaxStateBytes = size + room };
            state.Revision = 0;
            Assert.True(await store.TryCreateAsync(FlowId, state, TimeSpan.FromDays(14)));
            while (state.Revision < Revision)
            {
                state.Revision++;
                Assert.True(await store.TryUpdateAsync(FlowId, state, state.Revision - 1, TimeSpan.FromDays(14)));
            }

            var transport = new RecordingTransport();
            var script = new Script { Body = flow ?? (_ => Task.CompletedTask) };
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<TimeProvider>(clock).AddSingleton(script);
            services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
            services.AddSingleton<IFlowStateStore>(store).AddSingleton<IWorkerTransport>(transport);
            return new FullRun(services.BuildServiceProvider(), store, transport, script, size);
        }

        public ValueTask DisposeAsync() => _provider.DisposeAsync();
    }

    private static readonly string Reason = "The payment provider refuses the order, and says why: " + new string('r', 900);

    /// <summary>The ways to end a run as failed: an answer its ledger cannot take, a signal, an operator, and the flow itself.</summary>
    private static async Task FailAsync(FullRun run, string way)
    {
        switch (way)
        {
            case "an answer too large":
                await run.Executor.RecoverAsync(FlowId, new OperationResult { Status = OperationStatus.Completed, Message = new string('a', 1024) }, CorrelationId);
                break;
            case "a failure signal":
                await run.Executor.FailAsync(FlowId, new InvalidOperationException(Reason), CorrelationId);
                break;
            case "an operator":
                await run.Executor.FailAsync(FlowId, new InvalidOperationException(Reason));
                break;
            case "the flow":
                run.Script.Body = _ => throw new DurableFlowFailedException(Reason);
                await run.Executor.ExecuteAsync(FlowId);
                break;
            case "a step of the flow":
                // The step is in the execution's copy of the ledger by then, and not in the stored one.
                run.Script.Body = flow => flow.StepAsync("check-the-order-against-the-credit-limit-of-the-customer", () => throw new DurableFlowFailedException(Reason));
                await run.Executor.ExecuteAsync(FlowId);
                break;
        }
    }

    public static TheoryData<string, int> WaysToFail
    {
        get
        {
            var rows = new TheoryData<string, int>();
            foreach (var way in new[] { "an answer too large", "a failure signal", "an operator", "the flow", "a step of the flow" })
            {
                foreach (var room in new[] { 300, 20, 0 })
                    rows.Add(way, room);
            }

            return rows;
        }
    }

    /// <summary>
    /// A run can be ended whatever room its ledger has left, with as much of the reason as fits. Refused for the size
    /// of its own text, the record would be refused at every delivery: the run would go on, and its parent never hear of it.
    /// </summary>
    [Theory]
    [MemberData(nameof(WaysToFail))]
    public async Task ARunCanBeEndedAsFailed_HoweverFullItsLedgerIs(string way, int room)
    {
        await using var run = await FullRun.StartAsync(room);

        var outcome = await Record.ExceptionAsync(() => FailAsync(run, way));

        Assert.Null(outcome);
        var ledger = await run.LedgerAsync();
        Assert.Equal(FlowRunStatus.Failed, ledger.Status);
        Assert.Equal(1, run.WakeUpsOf(ParentId));
        var reason = way == "an answer too large" ? "Step 'remote' has received a response that can never be stored." : Reason;
        if (room >= 300)
            Assert.StartsWith(reason[..50], ledger.LastMessage, StringComparison.Ordinal);
        else if (ledger.LastMessage is { } text)
            Assert.StartsWith(text.TrimEnd('.'), reason, StringComparison.Ordinal);
    }

    /// <summary>
    /// An answer that fits is stored, also where that leaves no room for the sentence that goes with it. To end the run
    /// instead would throw the result of a remote operation away that has succeeded.
    /// </summary>
    [Fact]
    public async Task ARecoveredAnswerThatJustFits_IsStored_WithoutTheSentenceAboutIt()
    {
        var answer = new OperationResult { Status = OperationStatus.Completed, Message = new string('a', 256) };
        int needed;
        await using (var roomy = await FullRun.StartAsync(room: 10_000))
        {
            await roomy.Executor.RecoverAsync(FlowId, answer, CorrelationId);
            needed = FullRun.SizeOf(await roomy.LedgerAsync()) - roomy.SizeAtFirst;
        }

        await using var run = await FullRun.StartAsync(room: needed - 1);
        await run.Executor.RecoverAsync(FlowId, answer, CorrelationId);

        var ledger = await run.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        Assert.True(ledger.Steps!["remote"].Completed);
        Assert.Contains(answer.Message, ledger.Steps["remote"].ResultJson, StringComparison.Ordinal);
        Assert.Equal(1, run.WakeUpsOf(FlowId));
        Assert.Equal(0, run.WakeUpsOf(ParentId));
    }

    /// <summary>
    /// The same for a run that has done its work. "Flow completed." is longer than the progress report it replaces, and
    /// a delivery that finds no room for it would run the flow again, and again.
    /// </summary>
    [Fact]
    public async Task ARunCanSucceed_HoweverFullItsLedgerIs()
    {
        await using var run = await FullRun.StartAsync(room: 11, lastMessage: "50%");

        await run.Executor.ExecuteAsync(FlowId);

        Assert.Equal(FlowRunStatus.Succeeded, (await run.LedgerAsync()).Status);
        Assert.Equal(1, run.WakeUpsOf(ParentId));
    }

    /// <summary>
    /// Counting an attempt takes a few bytes. Without them no attempt would ever begin, and a flow that has nothing left
    /// to do but return could not.
    /// </summary>
    [Fact]
    public async Task ARunIsStillExecuted_WhenItsLedgerIsFullToTheLastByte()
    {
        await using var run = await FullRun.StartAsync(room: 0);

        await run.Executor.ExecuteAsync(FlowId);

        Assert.Equal(1, run.Script.Runs);
        Assert.Equal(FlowRunStatus.Succeeded, (await run.LedgerAsync()).Status);
    }

    /// <summary>What a ledger gives up for its last records, and that it comes to an end.</summary>
    [Fact]
    public void ALedgerGivesUpItsMessage_ThenTheStepsThatHoldNothing_AndNothingElse()
    {
        var ledger = State(FlowId);
        ledger.LastMessage = new string('m', 35) + "\U0001F600" + new string('m', 42); // the first cut would go through the pair
        ledger.Steps = new()
        {
            ["entered"] = new(),
            ["done"] = new() { Completed = true },
            ["failed"] = new() { Faulted = true },
            ["asked"] = new() { PendingCorrelationId = CorrelationId },
            ["asleep"] = new() { WakeAtUtc = DateTime.UnixEpoch },
            ["child"] = new() { ChildFlowId = "child" }
        };
        var steps = ledger.Steps;
        var messages = new List<string?>();

        while (FlowStateConcurrency.MakeRoom(ledger))
        {
            messages.Add(ledger.LastMessage);
            Assert.InRange(messages.Count, 1, 10);
        }

        Assert.Equal([new string('m', 35) + "...", new string('m', 16) + "...", null, null], messages);
        Assert.Equal(["asked", "asleep", "child", "done", "failed"], ledger.Steps.Keys.Order());
        Assert.True(steps.ContainsKey("entered"), "a dictionary that is read elsewhere was changed in place");

        ledger = new FlowState { LastMessage = string.Empty };
        Assert.True(FlowStateConcurrency.MakeRoom(ledger));
        Assert.Null(ledger.LastMessage);
        Assert.False(FlowStateConcurrency.MakeRoom(ledger));
    }

    /// <summary>A store that carries a write out, and whose caller cancels it before the answer is back.</summary>
    private sealed class StoreWhoseCallerIsImpatient(InMemoryFlowStateStore inner, CancellationTokenSource caller) : DelegatingFlowStateStore(inner)
    {
        public override async Task<bool> TryUpdateAsync(
            string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            Assert.True(await Inner.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, CancellationToken.None));
            await caller.CancelAsync();
            throw new OperationCanceledException(caller.Token);
        }
    }

    /// <summary>
    /// A write that made room for itself is recognised in the store by the message it has written, not by the one it was
    /// to write. Taken for somebody else's, it would cost a healthy execution its lease.
    /// </summary>
    [Fact]
    public async Task AWriteThatMadeRoom_AndWasCancelledByItsCaller_IsStillRecognised()
    {
        var clock = new VirtualTimeProvider();
        var ledgers = new InMemoryFlowStateStore(clock) { MaxStateBytes = 1024 };
        Assert.True(await ledgers.TryCreateAsync(FlowId, State(FlowId), TimeSpan.FromDays(14)));
        using var caller = new CancellationTokenSource();
        var store = new StoreWhoseCallerIsImpatient(ledgers, caller);
        await using var lease = await AcquireAsync(store, FlowId, new DurableFlowOptions(), clock);
        var state = (await store.LoadAsync(FlowId))!;
        state.LastMessage = new string('m', 4096);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => lease.SaveAsync(state, TimeSpan.FromDays(14), caller.Token, makeRoom: FlowStateConcurrency.MakeRoom));
        await lease.ResolveUncertainSaveAsync(state);

        Assert.False(lease.IsLost);
        var stored = (await store.LoadAsync(FlowId))!;
        Assert.InRange(stored.LastMessage!.Length, 16, 1024);
        Assert.Equal(stored.Revision, state.Revision);
    }

    /// <summary>
    /// A failure that is retried reaches the transport as itself, not as a ledger that is too large. What the ledger
    /// says of it must not cost the run the room that its next attempt needs.
    /// </summary>
    [Fact]
    public async Task AFailureThatIsRetried_IsReportedAsItself_AndLeavesTheRunItsRoom()
    {
        var failure = new InvalidOperationException(Reason);
        await using var run = await FullRun.StartAsync(room: 300, _ => Task.FromException(failure));

        Assert.Same(failure, await Record.ExceptionAsync(() => run.Executor.ExecuteAsync(FlowId)));
        var ledger = await run.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        Assert.StartsWith("The payment", ledger.LastMessage, StringComparison.Ordinal);

        run.Script.Body = flow => flow.SetValueAsync("note", new string('n', 120)); // leaves the message as it is, like a request that goes out
        await run.Executor.ExecuteAsync(FlowId);

        ledger = await run.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Contains("note", ledger.Values!.Keys);
    }

    /// <summary>
    /// A step whose result does not fit has run, and nothing records it. So the attempt is over: no step after it runs,
    /// a compensation least of all, and flow code cannot end the run over it either. The delivery comes again, and in the
    /// end the dead-letter queue says so.
    /// </summary>
    [Theory]
    [InlineData("compensates in a step")]
    [InlineData("fails the run")]
    public async Task AStepWhoseResultDoesNotFit_EndsTheAttempt_WhateverFlowCodeMakesOfIt(string reaction)
    {
        var refunded = false;
        await using var run = await FullRun.StartAsync(room: 1000, async flow =>
        {
            try
            {
                await flow.StepAsync("charge", () => Task.FromResult(new string('c', 4096)));
            }
            catch (Exception ex) when (ex is not (OperationCanceledException or DurableFlowLeaseLostException))
            {
                Assert.IsType<FlowStateTooLargeException>(ex);
                if (reaction == "compensates in a step")
                {
                    await flow.StepAsync("refund", () =>
                    {
                        refunded = true;
                        return Task.CompletedTask;
                    });
                }

                throw new DurableFlowFailedException("The charge failed.", ex);
            }
        });

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => run.Executor.ExecuteAsync(FlowId)));

        Assert.False(refunded, "a charge that went through was refunded");
        var ledger = await run.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        Assert.False(ledger.Steps!.ContainsKey("charge"));
        Assert.Equal(0, run.WakeUpsOf(ParentId));
    }

    // ---------------------------------------------------------------------------------------------
    // The time between the lease and the turn of a wake-up that had to wait for the lease.

    /// <summary>The in-memory store at the moment when one execution of the run gives its lease back: the first who asks for it is refused, the next gets it.</summary>
    private sealed class StoreWhoseLeaseIsAboutToBeFree(VirtualTimeProvider clock) : DelegatingFlowStateStore(new InMemoryFlowStateStore(clock))
    {
        private int _asked;

        public int Asked => Volatile.Read(ref _asked);

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Interlocked.Increment(ref _asked) == 1 ? Task.FromResult(false) : Inner.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
    }

    /// <summary>A subscriber with one place, and a run whose wake-up it takes.</summary>
    private sealed class OnePlace : IAsyncDisposable
    {
        private readonly TaskCompletionSource _otherEnds = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<Exception?> _wakeUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly DeliverySlots _slots = new(places: 1, waitingLimit: 10);
        private DeliverySlot? _slot;
        private ServiceProvider _provider = null!;
        private IDurableFlowExecutor _executor = null!;

        public StoppingHost Host { get; } = new();

        public VirtualTimeProvider Clock { get; } = new();

        public Script Script { get; } = new() { Body = _ => Task.CompletedTask };

        public CapturingLogger<DurableFlowExecutor> Log { get; } = new();

        /// <summary>Takes what the engine publishes, unless that goes to the in-memory transport.</summary>
        public HookedTransport Broker { get; } = new();

        /// <summary>What was published after the start of the run.</summary>
        public WorkerJobEnvelope[] Published => [.. Broker.Jobs.Skip(1)];

        public IFlowStateStore Store { get; private set; } = null!;

        public static async Task<OnePlace> StartAsync(Func<VirtualTimeProvider, IFlowStateStore>? store = null, bool onTheInMemoryTransport = false)
        {
            var scene = new OnePlace();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<ILogger<DurableFlowExecutor>>(scene.Log);
            services.AddSingleton<TimeProvider>(scene.Clock).AddSingleton<IHostApplicationLifetime>(scene.Host).AddSingleton(scene.Script);
            var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
            if (onTheInMemoryTransport)
                builder.WithInMemoryTransport();
            else
                services.AddSingleton<IWorkerTransport>(scene.Broker);
            if (store is not null)
                services.AddSingleton(store(scene.Clock));
            scene._provider = services.BuildServiceProvider();
            scene.Store = scene._provider.GetRequiredService<IFlowStateStore>();
            scene._executor = scene._provider.GetRequiredService<IDurableFlowExecutor>();
            await scene._provider.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", FlowId); // its job stays where it is: no host runs here
            return scene;
        }

        /// <summary>Takes the wake-up into the place, and completes once it has left that again: over, or waiting.</summary>
        public Task TakeTheWakeUpAsync(bool isRedelivery = false) => _slots.RunAsync(async () =>
        {
            _slot = DeliverySlot.Current!;
            _slot.IsRedelivery = isRedelivery;
            await DeliverySlot.TakeTurnAsync();
            _wakeUp.SetResult(await Record.ExceptionAsync(() => _executor.ExecuteAsync(FlowId)));
        }).WaitAsync(HangGuard);

        public IDurableFlowExecutor Executor => _executor;

        /// <summary>The job that started the run, as the broker has it.</summary>
        public WorkerJobEnvelope StartJob => Broker.Jobs[0];

        /// <summary>The subscriber takes <paramref name="job"/> from the broker. Completes once that has left its place: over, or waiting.</summary>
        public Task TakeAsync(WorkerJobEnvelope job, bool isRedelivery) => _slots.RunAsync(async () =>
        {
            DeliverySlot.Current!.IsRedelivery = isRedelivery;
            await DeliverySlot.TakeTurnAsync();
            var worker = new WorkerJobExecutor(_provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance, Broker, Clock);
            _wakeUp.SetResult(await Record.ExceptionAsync(() => worker.ExecuteAsync(job)));
        }).WaitAsync(HangGuard);

        /// <summary>Whether the job that was taken still has its place.</summary>
        public bool HasItsPlace => _slots.Room == 0;

        public async Task ChangeTheLedgerAsync(Action<FlowState> change)
        {
            var ledger = (await Store.LoadAsync(FlowId))!;
            change(ledger);
            Assert.True(await Store.TryUpdateAsync(FlowId, ledger, ledger.Revision++, TimeSpan.FromDays(14)));
        }

        /// <summary>The wake-up has to wait for the lease of its run, and when it gets that, another job has the place.</summary>
        public async Task GiveTheWakeUpItsLeaseButNotItsTurnAsync()
        {
            Assert.True(await Store.TryAcquireLeaseAsync(FlowId, "someone-else", TimeSpan.FromMinutes(5)));
            await TakeTheWakeUpAsync();
            var otherRuns = new TaskCompletionSource();
            _ = _slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                otherRuns.SetResult();
                await _otherEnds.Task;
            });
            await otherRuns.Task.WaitAsync(HangGuard);

            await Store.ReleaseLeaseAsync(FlowId, "someone-else");
            await WaitForArmedTimerAsync(Clock, TimeSpan.FromSeconds(2)); // the next look at the lease
            Clock.Advance(TimeSpan.FromSeconds(2));
            await WaitForArmedTimerAsync(Clock, new DurableFlowOptions().ExecutionLeaseRenewInterval); // the lease is held, and renewed
            Assert.NotNull((await Store.ObserveLeaseAsync(FlowId))!.LeaseId);
        }

        /// <summary>
        /// Lets so much time go by, or as much as the wake-up's delivery needs to end. Never faster than the run renews its
        /// lease: on a busy machine it would lose that otherwise.
        /// </summary>
        public async Task PassAsync(TimeSpan time)
        {
            var end = Clock.GetUtcNow() + time;
            using var guard = new CancellationTokenSource(HangGuard);
            while (Clock.GetUtcNow() < end && !_wakeUp.Task.IsCompleted)
            {
                var renewalDue = (await Store.ObserveLeaseAsync(FlowId))?.ExpiresAtUtc - new DurableFlowOptions().ExecutionLeaseRenewInterval;
                if (Clock.NextTimerDueAt is { } next && !(next.UtcDateTime > renewalDue))
                {
                    var isTheEngines = next != Clock.NextWaitDueAt;
                    Clock.AdvanceTo(next < end ? next : end);
                    if (!isTheEngines)
                        await GoesOnAsync(() => !_slot!.OnlyWaits || _wakeUp.Task.IsCompleted);
                }

                await Task.Delay(1, guard.Token);
            }
        }

        /// <summary>The job that has the place ends.</summary>
        public void EndTheOtherJob() => _otherEnds.TrySetResult();

        /// <summary>What the wake-up's delivery ended with.</summary>
        public async Task<Exception?> OutcomeAsync()
        {
            Assert.True(await Task.WhenAny(_wakeUp.Task, Task.Delay(HangGuard)) == _wakeUp.Task, "the wake-up's delivery is still open");
            return await _wakeUp.Task;
        }

        public async ValueTask DisposeAsync()
        {
            Host.StopApplication(); // a wake-up may still wait for a lease that nobody gives back
            EndTheOtherJob();
            await _slots.WhenAllEndedAsync().WaitAsync(HangGuard);
            await _provider.DisposeAsync();
            Host.Dispose();
        }
    }

    /// <summary>
    /// The host stops before the wake-up has had its turn. No job is started any more then, and nothing of the run has
    /// begun: the delivery is handed back like one that still waits for the lease, and the lease with it.
    /// </summary>
    [Fact]
    public async Task AWakeUpThatHasItsLeaseButNotItsTurn_WhenTheHostStops_IsHandedBack()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();

        scene.Host.StopApplication();

        Assert.IsType<DurableFlowInterruptedException>(await scene.OutcomeAsync());
        Assert.Equal(0, scene.Script.Runs);
        Assert.Equal(0, (await scene.Store.LoadAsync(FlowId))!.Attempts);
        Assert.Null((await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// A wake-up that still has its place when it gets the lease runs, also while the host stops: a park publishes it a
    /// moment before it gives the lease back. The in-memory transport runs what it has accepted before it stops, and a
    /// job that is handed back to it is gone.
    /// </summary>
    [Fact]
    public async Task AWakeUpThatGetsItsLeaseInItsPlace_RunsWhileTheHostStops()
    {
        StoreWhoseLeaseIsAboutToBeFree store = null!;
        await using var scene = await OnePlace.StartAsync(clock => store = new StoreWhoseLeaseIsAboutToBeFree(clock), onTheInMemoryTransport: true);
        scene.Host.StopApplication();

        await scene.TakeTheWakeUpAsync();

        Assert.Null(await scene.OutcomeAsync());
        Assert.Equal(2, store.Asked);
        Assert.Equal(1, scene.Script.Runs);
        Assert.Equal(FlowRunStatus.Succeeded, (await scene.Store.LoadAsync(FlowId))!.Status);
    }

    /// <summary>The run is taken over while the wake-up waits for its turn: nothing of it runs here.</summary>
    [Fact]
    public async Task AWakeUpThatLosesItsLeaseBeforeItsTurn_RunsNothing()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();
        var lease = (await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId!;
        await scene.Store.ReleaseLeaseAsync(FlowId, lease);
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, "someone-else", TimeSpan.FromMinutes(5)));

        scene.Clock.Advance(new DurableFlowOptions().ExecutionLeaseRenewInterval);

        Assert.IsType<DurableFlowLeaseLostException>(await scene.OutcomeAsync());
        Assert.Equal(0, scene.Script.Runs);
        Assert.Equal("someone-else", (await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// The job in the place can take hours, and with the lease held here no other replica can go on with the run. So the
    /// delivery does not wait for ever: a fresh wake-up takes over from it, and costs the run no attempt.
    /// </summary>
    [Fact]
    public async Task AWakeUpWhoseTurnDoesNotCome_IsHandedOver()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();

        scene.Clock.Advance(DurableFlowContext.TurnLimit);

        Assert.Null(await scene.OutcomeAsync());
        var wakeUp = Assert.Single(scene.Published).Call;
        Assert.Equal((nameof(IDurableFlowExecutor.ExecuteAsync), FlowId), (wakeUp.MethodName, wakeUp.Params![0]!.Value as string));
        Assert.Null((await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
        Assert.Equal(0, scene.Script.Runs);
        Assert.Equal(0, (await scene.Store.LoadAsync(FlowId))!.Attempts);
        var line = Assert.Single(scene.Log.Entries, entry => entry.Level >= LogLevel.Warning).Message;
        Assert.Contains(FlowId, line, StringComparison.Ordinal);
        Assert.Contains("00:05:00", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// The broker does not take the fresh wake-up. That fails the attempt like anything else. It must not look like a host
    /// that stops: some subscribers take no further job after the first of those.
    /// </summary>
    [Fact]
    public async Task AWakeUpThatCannotBeHandedOver_FailsItsAttempt()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();
        var failure = new IOException("the broker is down");
        scene.Broker.FailPublishesWith = failure;

        scene.Clock.Advance(DurableFlowContext.TurnLimit);

        Assert.Same(failure, await scene.OutcomeAsync());
        Assert.Equal(0, scene.Script.Runs);
        Assert.Null((await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>The same while the host has begun to stop: then it is no failure of the job, and handed back.</summary>
    [Fact]
    public async Task AHandOverThatFailsBecauseTheHostStops_IsHandedBack()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();
        var failure = new IOException("the connection is closed");
        scene.Broker.BeforePublish = () =>
        {
            scene.Host.StopApplication();
            return Task.FromException(failure);
        };

        scene.Clock.Advance(DurableFlowContext.TurnLimit);

        Assert.Same(failure, Assert.IsType<DurableFlowInterruptedException>(await scene.OutcomeAsync()).InnerException);
        Assert.Empty(scene.Published);
        Assert.Null((await scene.Store.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// The fresh wake-up takes a lease that changes for that of another live execution, and acknowledges itself. So with a
    /// renewal still without an answer, the lease has to be gone before the wake-up exists; and a store that does not
    /// confirm that gets the delivery again.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWakeUpIsHandedOver_OnlyWhenNoRenewalCanChangeTheLeaseAnyMore(bool theStoreConfirmsTheRelease)
    {
        SilentStore store = null!;
        await using var scene = await OnePlace.StartAsync(clock => store = new SilentStore(clock));
        await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();
        store.Silent = 1;
        if (!theStoreConfirmsTheRelease)
            store.FailReleasesWith = new IOException("the store is down");
        FlowLeaseObservation? atPublish = null;
        scene.Broker.BeforePublish = async () => atPublish = await store.ObserveLeaseAsync(FlowId);

        scene.Clock.Advance(DurableFlowContext.TurnLimit);

        var outcome = await scene.OutcomeAsync();
        if (theStoreConfirmsTheRelease)
        {
            Assert.Null(outcome);
            Assert.Null(atPublish!.LeaseId);
            Assert.Single(scene.Published);
        }
        else
        {
            Assert.Contains("could not be handed over", Assert.IsType<InvalidOperationException>(outcome).Message, StringComparison.Ordinal);
            Assert.Empty(scene.Published);
        }
    }

    /// <summary>
    /// Something else happens at the very moment the limit is reached. The run goes on here, is handed over or is handed
    /// back: one of them, and never none.
    /// </summary>
    [Theory]
    [InlineData("the other job ends")]
    [InlineData("the host stops")]
    public async Task AtTheLimit_OneThingHappensToTheRun(string meanwhile)
    {
        for (var round = 0; round < 50; round++)
        {
            await using var scene = await OnePlace.StartAsync();
            await scene.GiveTheWakeUpItsLeaseButNotItsTurnAsync();
            scene.Clock.Advance(DurableFlowContext.TurnLimit - TimeSpan.FromMilliseconds(1));

            await Task.WhenAll(
                Task.Run(meanwhile == "the host stops" ? scene.Host.StopApplication : scene.EndTheOtherJob),
                Task.Run(() => scene.Clock.Advance(TimeSpan.FromMilliseconds(1)))).WaitAsync(HangGuard);

            var handedBack = await scene.OutcomeAsync();
            if (handedBack is not null)
                Assert.Equal((true, typeof(DurableFlowInterruptedException)), (meanwhile == "the host stops", handedBack.GetType()));
            Assert.Equal(1, scene.Script.Runs + scene.Published.Length + (handedBack is null ? 0 : 1));
        }
    }

    // ----- on the in-memory transport -----

    private static async Task UntilAsync(Func<Task<bool>> condition, string otherwise)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!await condition())
        {
            Assert.True(TimeProvider.System.GetElapsedTime(started) < HangGuard, otherwise);
            await Task.Delay(1);
        }
    }

    private static Task UntilAsync(Func<bool> condition, string otherwise) => UntilAsync(() => Task.FromResult(condition()), otherwise);

    /// <summary>
    /// This transport runs what it has accepted before it stops, and a job that is handed back to it is gone. So the
    /// wake-up waits for its turn through the drain; and handed over, during the drain as well, it goes to the end of the
    /// queue, behind a job that came later.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task TheInMemoryTransport_LosesNoWakeUpThatWaitsForItsTurn(bool theHostStops, bool theLimitIsReached)
    {
        var order = new ConcurrentQueue<string>();
        var working = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workIsDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var jobs = 0;
        var clock = new VirtualTimeProvider();
        using var host = new StoppingHost();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(clock).AddSingleton<IHostApplicationLifetime>(host);
        services.AddSingleton(new Script
        {
            Body = _ =>
            {
                order.Enqueue("the flow");
                return Task.CompletedTask;
            }
        });
        services.AddScoped<IScriptedJob>(provider => new ScriptedJob(
            async _ =>
            {
                var number = Interlocked.Increment(ref jobs);
                if (number == 1)
                {
                    working.SetResult();
                    await workIsDone.Task;
                }

                order.Enqueue($"job {number}");
            },
            provider));
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
        await using var app = services.BuildServiceProvider();
        var transport = app.GetRequiredService<InMemoryWorkerTransport>();
        transport.WatchPlaces();
        var executor = (DurableFlowExecutor)app.GetRequiredService<IDurableFlowExecutor>();
        var store = app.GetRequiredService<IFlowStateStore>();
        var builder = app.GetRequiredService<IAsyncResponseBuilder>();
        var workers = app.GetServices<IHostedService>().OfType<InMemoryWorkerHost>().Single();

        await app.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", FlowId);
        Assert.True(await store.TryAcquireLeaseAsync(FlowId, "someone-else", TimeSpan.FromMinutes(5)));
        await workers.StartAsync(CancellationToken.None);
        await UntilAsync(() => executor.LeaseContentionWaits == 1, "the wake-up never waited for the lease");
        await builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        await working.Task.WaitAsync(HangGuard);
        await store.ReleaseLeaseAsync(FlowId, "someone-else");
        clock.Advance(TimeSpan.FromSeconds(2));
        await UntilAsync(() => transport.CountPlaces().Wanted == 1, "the wake-up never waited for its turn");
        await builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());

        var stop = Task.CompletedTask;
        if (theHostStops)
        {
            host.StopApplication();
            stop = workers.StopAsync(CancellationToken.None);
        }

        if (theLimitIsReached)
        {
            clock.Advance(DurableFlowContext.TurnLimit);
            await UntilAsync(() => transport is { ExecutingJobs: 1, OutstandingJobs: 3 }, "the wake-up never went back into the queue");
        }

        workIsDone.SetResult();
        await UntilAsync(async () => (await store.LoadAsync(FlowId))!.Status == FlowRunStatus.Succeeded, "the run is lost");
        await UntilAsync(() => transport.OutstandingJobs == 0, "a job is left over");
        await stop.WaitAsync(HangGuard);
        string[] expected = theLimitIsReached ? ["job 1", "job 2", "the flow"] : ["job 1", "the flow", "job 2"];
        Assert.Equal(expected, order);
        await workers.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    // ----- in the testing kit -----

    /// <summary>A harness with a run that sleeps for an hour and then does its work, and one worker.</summary>
    private static Task<FlowTestHarness> StartHarnessAsync(Func<int, Task> job, Action countWork, Action<AsyncResponseTestHarnessOptions> configure)
    {
        var jobs = 0;
        return FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureAsyncResponse = builder =>
            {
                builder.Services.AddSingleton(new Script
                {
                    Body = async flow =>
                    {
                        await flow.DelayAsync("nap", TimeSpan.FromHours(1));
                        await flow.StepAsync("work", () =>
                        {
                            countWork();
                            return Task.CompletedTask;
                        });
                    }
                });
                builder.Services.AddScoped<IScriptedJob>(services => new ScriptedJob(_ => job(Interlocked.Increment(ref jobs)), services));
                builder.WithDurableFlow<ScriptedFlow, string>();
            };
            configure(options);
        });
    }

    /// <summary>One more wake-up of the sleeping run has its lease, and waits for its turn while a job has the only worker.</summary>
    private static async Task<FlowRunHandle> LetAWakeUpWaitForItsTurnAsync(FlowTestHarness harness, Func<InMemoryWorkerTransport, bool> theJobHasTheWorker)
    {
        var run = await harness.StartFlowAsync<ScriptedFlow, string>("input", FlowId);
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        var store = harness.Engine.Services.GetRequiredService<IFlowStateStore>();
        await UntilAsync(() => transport is { DelayedJobsHeld: 1, OutstandingJobs: 0 }, "the run never went to sleep");
        Assert.True(await store.TryAcquireLeaseAsync(FlowId, "someone-else", TimeSpan.FromMinutes(5)));
        await run.ResumeAsync();
        await UntilAsync(() => harness.Engine.LeaseContended, "the wake-up never waited for the lease");
        await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        await UntilAsync(() => theJobHasTheWorker(transport), "the job never got the worker");
        await store.ReleaseLeaseAsync(FlowId, "someone-else");
        await harness.AdvanceAsync(TimeSpan.FromSeconds(2));
        await UntilAsync(() => transport.CountPlaces().Wanted == 1, "the wake-up never waited for its turn");
        return run;
    }

    /// <summary>
    /// The only worker sleeps in a retry backoff for longer than the wake-up waits for its turn. Neither the one that waits
    /// nor the one that is back in the queue runs any code, so the kit moves its clock without waiting for them.
    /// </summary>
    [Fact]
    public async Task InTheTestingKit_AWakeUpThatIsHandedOver_DoesNotHoldTheClock()
    {
        var worked = 0;
        await using var harness = await StartHarnessAsync(
            attempt => attempt == 1 ? throw new InvalidOperationException("the first attempt fails") : Task.CompletedTask,
            () => Interlocked.Increment(ref worked),
            options => options.Transport = transport => transport.RetryBaseDelay = transport.RetryMaxDelay = 2 * DurableFlowContext.TurnLimit);
        var run = await LetAWakeUpWaitForItsTurnAsync(harness, transport => transport.BackingOffJobs == 1);
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        var lapses = harness.Engine.SettleBudgetLapses;
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(10); // no stall of this machine is to be taken for a job that runs

        await harness.AdvanceAsync(DurableFlowContext.TurnLimit);

        Assert.Equal((1, 2, 0), (transport.ExecutingJobs, transport.OutstandingJobs, transport.CountPlaces().Wanted));
        await harness.AdvanceAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(lapses, harness.Engine.SettleBudgetLapses);
        await harness.AdvanceAsync(TimeSpan.FromHours(1));
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, worked);
    }

    /// <summary>
    /// A simulated restart leaves a wake-up behind that waits for its turn, and breaks its lease. With the wide lease that
    /// the kit's guide advises it learns that late, and its limit comes first. What it hands over must not run beside the new
    /// incarnation.
    /// </summary>
    [Fact]
    public async Task ARestart_LeavesAWakeUpBehind_ThatWaitsForItsTurn()
    {
        var worked = 0;
        var working = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workFails = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var harness = await StartHarnessAsync(
            async attempt =>
            {
                if (attempt > 1)
                    return;

                working.SetResult();
                await workFails.Task;
                throw new InvalidOperationException("the first attempt fails");
            },
            () => Interlocked.Increment(ref worked),
            options =>
            {
                options.Transport = transport => transport.RetryBaseDelay = transport.RetryMaxDelay = 2 * DurableFlowContext.TurnLimit;
                options.DurableFlows = flows =>
                {
                    flows.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                    flows.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
                };
            });
        var run = await LetAWakeUpWaitForItsTurnAsync(harness, _ => working.Task.IsCompleted);
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        var draining = typeof(InMemoryWorkerTransport).GetField("_draining", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

        var restart = harness.Engine.SimulateRestartAsync();
        await UntilAsync(() => (bool)draining.GetValue(transport)!, "the stop never began");
        workFails.SetResult(); // the job now sleeps in a backoff that only the clock ends
        await restart.WaitAsync(HangGuard);
        await run.ResumeAsync();
        await harness.AdvanceAsync(TimeSpan.FromHours(2));

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, worked);
    }

    // ---------------------------------------------------------------------------------------------
    // A broker that counts every delivery, and a wake-up that has to wait for the lease of its run.

    /// <summary>
    /// Such a wake-up is published anew and ends, still in its place: the next job may be the one that kills the process.
    /// But that may also be its own run, so not for one whose last executions have led nowhere: its deliveries count. A step
    /// that is pending in the ledger says nothing about that. It may be weeks old, and the code in front of it new. Nor does
    /// the number of all attempts: a ledger that an earlier version has written has no other.
    /// </summary>
    [Theory]
    [InlineData(null, false, true)]
    [InlineData(4, false, true)]
    [InlineData(5, false, false)]
    [InlineData(5, true, false)]
    public async Task ARedeliveredWakeUp_IsPublishedAnew_UnlessItsRunGetsNoFurther(int? attemptsWithoutProgress, bool isAtAWait, bool anew)
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.ChangeTheLedgerAsync(ledger =>
        {
            ledger.Attempts = 37;
            ledger.AttemptsWithoutProgress = attemptsWithoutProgress;
            ledger.Steps = new() { ["asked"] = new() { PendingCorrelationId = CorrelationId, Faulted = !isAtAWait } };
        });
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, "of-a-dead-process", TimeSpan.FromMinutes(1)));
        scene.Clock.Advance(TimeSpan.FromSeconds(30)); // until the broker delivers again; a living holder would have renewed by now
        bool? inItsPlace = null;
        scene.Broker.BeforePublish = () =>
        {
            inItsPlace = scene.HasItsPlace;
            return Task.CompletedTask;
        };

        await scene.TakeAsync(scene.StartJob, isRedelivery: true);

        if (!anew)
        {
            Assert.Empty(scene.Published);
            Assert.False(scene.HasItsPlace);
            return;
        }

        Assert.Null(await scene.OutcomeAsync());
        Assert.Equal(scene.StartJob.JobId, Assert.Single(scene.Published).JobId);
        Assert.True(inItsPlace, "another job could start before the wake-up was published anew");
        Assert.Equal(0, scene.Script.Runs);
    }

    /// <summary>
    /// The holder may live. Its lease was renewed within the last interval; or it is one of ten minutes, issued by a host with
    /// another configuration, of which this one cannot tell. So no copy is made. But it may have died right after that:
    /// once an interval has passed without a renewal, the wake-up is published anew all the same.
    /// </summary>
    [Theory]
    [InlineData(60, 5)]
    [InlineData(600, 0)]
    [InlineData(600, 300)]
    public async Task ALeaseThatLooksAlive_IsWatchedForAnInterval_BeforeTheWakeUpIsPublishedAnew(int leaseSeconds, int ageSeconds)
    {
        await using var scene = await OnePlace.StartAsync();
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, "of-a-dead-process", TimeSpan.FromSeconds(leaseSeconds)));
        scene.Clock.Advance(TimeSpan.FromSeconds(ageSeconds));

        await scene.TakeAsync(scene.StartJob, isRedelivery: true);
        scene.Clock.Advance(TimeSpan.FromSeconds(14));

        Assert.False(scene.HasItsPlace);
        Assert.Empty(scene.Published);

        scene.Clock.Advance(TimeSpan.FromSeconds(10));

        Assert.Null(await scene.OutcomeAsync());
        Assert.Single(scene.Published);
        Assert.Equal(0, scene.Script.Runs);
    }

    /// <summary>
    /// The lease is held for this very job, and the transport can delay: the wake-up goes back at the first look, to come
    /// back after the lease, whoever holds it. Not for a run that gets no further: a copy would begin with a count of one
    /// every time. Its delivery waits, and counts.
    /// </summary>
    [Theory]
    [InlineData(null, 5, true)]
    [InlineData(4, 5, true)]
    [InlineData(4, 30, true)]
    [InlineData(5, 5, false)]
    [InlineData(5, 30, false)]
    public async Task ALeaseHeldForThisVeryJob_IsNotWatched_UnlessTheRunGetsNoFurther(int? attemptsWithoutProgress, int leaseAge, bool putOff)
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.ChangeTheLedgerAsync(ledger => (ledger.Attempts, ledger.AttemptsWithoutProgress) = (37, attemptsWithoutProgress));
        var job = scene.StartJob;
        var lease = FlowLeaseContention.NewLeaseId(FlowLeaseContention.JobTag(job.JobId));
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, lease, TimeSpan.FromMinutes(1)));
        var expires = scene.Clock.GetUtcNow().UtcDateTime + TimeSpan.FromMinutes(1);
        scene.Clock.Advance(TimeSpan.FromSeconds(leaseAge));

        await scene.TakeAsync(job, isRedelivery: false);

        if (putOff)
        {
            Assert.Null(await scene.OutcomeAsync());
            var copy = Assert.Single(scene.Published);
            Assert.Equal((job.JobId, expires + new DurableFlowOptions().ExecutionLeaseRenewInterval), (copy.JobId, copy.NotBeforeUtc));
            return;
        }

        // Its holder proves to live: still no copy, and the delivery counts.
        Assert.False(scene.HasItsPlace);
        scene.Clock.Advance(TimeSpan.FromSeconds(10));
        Assert.True(await scene.Store.TryRenewLeaseAsync(FlowId, lease, TimeSpan.FromMinutes(1)));
        scene.Clock.Advance(TimeSpan.FromSeconds(2));
        Assert.False(Assert.IsType<DurableFlowLeaseContendedException>(await scene.OutcomeAsync()).IsHeldByOwnJob);
        Assert.Empty(scene.Published);
    }

    /// <summary>
    /// The store says that the lease ends in three hours, or that it ended ten minutes ago, and holds on to it: a clock is
    /// wrong. Copies would come back to that lease for ever. The delivery waits in hand, and says at the end what is the
    /// matter. A lease that ends within the time a wake-up waits, or a moment ago, is an ordinary one.
    /// </summary>
    [Theory]
    [InlineData(3 * 60 * 60, 60 * 60)]
    [InlineData(-10 * 60, 80)]
    [InlineData(60 * 60, null)]
    [InlineData(-10, null)]
    public async Task ALeaseWhoseEndCannotBeRight_IsReported_InsteadOfLookedAtForEver(int secondsLeft, int? givesUpAfterSeconds)
    {
        StoreThatHoldsOnToALease? store = null;
        await using var scene = await OnePlace.StartAsync(clock => store = new StoreThatHoldsOnToALease(clock));
        store!.Lease = new FlowLeaseObservation(
            FlowLeaseContention.NewLeaseId(FlowLeaseContention.JobTag(scene.StartJob.JobId)),
            scene.Clock.GetUtcNow().UtcDateTime.AddSeconds(secondsLeft));

        await scene.TakeAsync(scene.StartJob, isRedelivery: false);

        if (givesUpAfterSeconds is not { } seconds)
        {
            Assert.Null(await scene.OutcomeAsync());
            Assert.Single(scene.Published);
            return;
        }

        Assert.Empty(scene.Published);
        scene.Clock.Advance(TimeSpan.FromSeconds(seconds));
        var outcome = Assert.IsType<DurableFlowLeaseContendedException>(await scene.OutcomeAsync());
        Assert.False(outcome.IsHeldByOwnJob);
        Assert.Contains("clock skew", outcome.Reason, StringComparison.Ordinal);
        Assert.Empty(scene.Published);
    }

    /// <summary>Hands nothing over while it holds a lease, whatever the time.</summary>
    private sealed class StoreThatHoldsOnToALease(VirtualTimeProvider clock) : DelegatingFlowStateStore(new InMemoryFlowStateStore(clock))
    {
        public FlowLeaseObservation? Lease { get; set; }

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Lease is null ? base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken) : Task.FromResult(false);

        public override Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
            => Lease is null ? base.ObserveLeaseAsync(flowId, cancellationToken) : Task.FromResult<FlowLeaseObservation?>(Lease);
    }

    /// <summary>
    /// The broker hands jobs out and takes none in. A copy that cannot be published costs nothing: the delivery waits for
    /// the lease itself, as on any other broker. As a failed attempt it would be back within seconds, and dead-lettered
    /// before a dead process's lease is over.
    /// </summary>
    [Theory]
    [InlineData(false, true, 1)]
    [InlineData(true, false, 1)]
    [InlineData(true, true, 2)]
    public async Task AWakeUpThatCannotBePublishedAnew_WaitsForTheLease(bool isHeldForThisJob, bool isRedelivery, int tries)
    {
        await using var scene = await OnePlace.StartAsync();
        var lease = isHeldForThisJob ? FlowLeaseContention.NewLeaseId(FlowLeaseContention.JobTag(scene.StartJob.JobId)) : "of-a-dead-process";
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, lease, TimeSpan.FromMinutes(1)));
        var asked = 0;
        scene.Broker.BeforePublish = () =>
        {
            asked++;
            return Task.FromException(new IOException("the broker is down"));
        };

        await scene.TakeAsync(scene.StartJob, isRedelivery);
        scene.Clock.Advance(TimeSpan.FromMinutes(1) + TimeSpan.FromSeconds(2));

        Assert.Null(await scene.OutcomeAsync());
        Assert.Equal((tries, 1), (asked, scene.Script.Runs));
    }

    /// <summary>
    /// The first delivery of a message has a count of one and is not traded in, or it would never end. Nor is a job of the
    /// application that wakes a run by hand: published anew, the rest of it would run twice.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task OnlyARedeliveredWakeUp_IsPublishedAnew(bool isRedelivery, bool isTheEnginesOwn)
    {
        await using var scene = await OnePlace.StartAsync();
        Assert.True(await scene.Store.TryAcquireLeaseAsync(FlowId, "of-a-dead-process", TimeSpan.FromMinutes(1)));
        scene.Clock.Advance(TimeSpan.FromSeconds(30));

        if (isTheEnginesOwn)
        {
            await scene.TakeAsync(scene.StartJob, isRedelivery);
        }
        else
        {
            using var _ = WorkerJobScope.Enter(new WorkerJobEnvelope { Call = CallbackExpressionConverter.ToReflectionCall<IScriptedJob>(job => job.RunAsync()), JobId = "a-job-of-the-application" });
            await scene.TakeTheWakeUpAsync(isRedelivery);
        }

        Assert.Empty(scene.Published);
        Assert.False(scene.HasItsPlace);
    }

    /// <summary>A copy of a job is the same job. A property that is added to it later has to be added to the copy too.</summary>
    [Fact]
    public void ACopyOfAJob_HasAllOfIt()
    {
        var job = new WorkerJobEnvelope
        {
            Call = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.ExecuteAsync(FlowId)),
            CorrelationId = CorrelationId,
            ReplyTarget = new AsyncResponseReplyTarget { Name = "responses", Transport = "test", Address = "queue" },
            Context = new() { ["tenant"] = "7" },
            NotBeforeUtc = DateTime.UnixEpoch,
            LastRedelayRemaining = TimeSpan.FromSeconds(3),
            RedelayStallCount = 1,
            JobId = "job",
            TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            TraceState = "vendor=1"
        };

        var copy = DurableFlowExecutor.CopyOf(job);

        Assert.NotSame(job, copy);
        foreach (var property in typeof(WorkerJobEnvelope).GetProperties())
        {
            Assert.NotNull(property.GetValue(job));
            Assert.Equal(property.GetValue(job), property.GetValue(copy));
        }
    }

    /// <summary>
    /// A flow store as one process sees it. Once that is dead, nothing it had begun goes on. Only for its lease it gets a
    /// "no": the renewal loop of a run that waits would otherwise ask for as long as the test's clock moves.
    /// </summary>
    private sealed class MortalStore(IFlowStateStore inner, VirtualTimeProvider clock) : DelegatingFlowStateStore(inner)
    {
        private volatile bool _dead;

        /// <summary>By when the lease that this process holds has to have been renewed; <c>null</c> while it holds none.</summary>
        public DateTimeOffset? RenewalDue { get; private set; }

        public void Die() => _dead = true;

        private Task<T> WhileAlive<T>(Func<Task<T>> call) => _dead ? new TaskCompletionSource<T>().Task : call();

        private async Task<bool> HoldAsync(Func<Task<bool>> lease)
        {
            var asked = clock.GetUtcNow();
            var held = await lease();
            if (held)
                RenewalDue = asked + 2 * new DurableFlowOptions().ExecutionLeaseRenewInterval;
            return held;
        }

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => WhileAlive(() => Inner.LoadAsync(flowId, cancellationToken));

        public override Task<bool> TryUpdateAsync(
            string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => WhileAlive(() => Inner.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken));

        public override Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _dead ? Task.FromResult(false) : HoldAsync(() => Inner.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _dead ? Task.FromResult(false) : HoldAsync(() => Inner.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
        {
            if (_dead)
                return new TaskCompletionSource().Task;
            RenewalDue = null;
            return Inner.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
        }
    }

    /// <summary>
    /// The time of a wait is up. The clock stands still until the run has noticed, unless that was the wait of a process that
    /// is long dead.
    /// </summary>
    private static async Task GoesOnAsync(Func<bool> hasNoticed)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!hasNoticed() && TimeProvider.System.GetElapsedTime(started) < TimeSpan.FromSeconds(1))
            await Task.Delay(1);
    }

    /// <summary>
    /// A broker that counts every delivery of its only message, and one process after the other that takes it and dies: when
    /// the flow kills it, or after a while. An attempt that fails is delivered again after a pause. After five deliveries the
    /// message goes to the dead letters.
    /// <para>
    /// The engine runs beside this clock, and on a busy machine behind it. So time passes only while the delivery waits, and
    /// a process that nobody kills ends only there.
    /// </para>
    /// </summary>
    private sealed class CrashLoop : IAsyncDisposable
    {
        private const int DeliveryLimit = 5;

        private readonly List<ServiceProvider> _processes = [];
        private readonly bool _tellsRedeliveries, _canDelay;
        private WorkerJobEnvelope _message = null!;
        private int _deliveries;
        private volatile bool _killed;
        private volatile bool _comesToItsLastWait = true;

        public VirtualTimeProvider Clock { get; } = new();

        public InMemoryFlowStateStore Ledgers { get; }

        public Script Script { get; } = new() { Body = _ => Task.CompletedTask };

        /// <summary>The highest count a delivery has come with.</summary>
        public int MostDeliveries { get; private set; }

        public bool IsDeadLettered { get; private set; }

        /// <summary>The request that is answered as soon as the run waits for that.</summary>
        public string? AnswerTo { get; set; }

        /// <summary>For the flow: what comes next is its last wait. A process that has begun to execute it lives until then.</summary>
        public bool ComesToItsLastWait { get => _comesToItsLastWait; set => _comesToItsLastWait = value; }

        private CrashLoop(bool tellsRedeliveries, bool canDelay)
            => (_tellsRedeliveries, _canDelay, Ledgers) = (tellsRedeliveries, canDelay, new InMemoryFlowStateStore(Clock));

        private RecordingTransport NewConnection() => _canDelay ? new HookedTransport() : new RecordingTransport();

        /// <summary>For the flow: what it does next ends the process.</summary>
        public Task KillTheProcess()
        {
            _killed = true;
            return new TaskCompletionSource().Task;
        }

        /// <summary>
        /// NATS tells a redelivery and cannot delay, SQS and Service Bus do both, and a database transport can only delay.
        /// </summary>
        public static async Task<CrashLoop> StartAsync(bool tellsRedeliveries, bool canDelay)
        {
            var loop = new CrashLoop(tellsRedeliveries, canDelay);
            var broker = loop.NewConnection();
            await loop.NewProcess(new MortalStore(loop.Ledgers, loop.Clock), broker).GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", FlowId);
            loop._message = broker.Jobs[0];
            return loop;
        }

        private ServiceProvider NewProcess(IFlowStateStore store, IWorkerTransport broker)
        {
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<TimeProvider>(Clock).AddSingleton(Script);
            services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
            services.AddSingleton(store).AddSingleton(broker);
            _processes.Add(services.BuildServiceProvider());
            return _processes[^1];
        }

        public async Task<FlowState> LedgerAsync() => (await Ledgers.LoadAsync(FlowId))!;

        /// <summary>One process. Returns whether the message is gone: acknowledged for good, or with the dead letters.</summary>
        public async Task<bool> LiveAndDieAsync(TimeSpan atMost)
        {
            var store = new MortalStore(Ledgers, Clock);
            var broker = NewConnection();
            var process = NewProcess(store, broker);
            var worker = new WorkerJobExecutor(process.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance, broker, Clock);
            var slots = new DeliverySlots(places: 1, waitingLimit: 10);
            var end = Clock.GetUtcNow() + atMost;
            _killed = false;
            using var guard = new CancellationTokenSource(HangGuard);
            while (true)
            {
                if (_message.NotBeforeUtc is { } due && due > Clock.GetUtcNow().UtcDateTime)
                {
                    Clock.AdvanceTo(due < end.UtcDateTime ? new DateTimeOffset(due) : end);
                    if (due > Clock.GetUtcNow().UtcDateTime)
                        break;
                }

                if (_deliveries == DeliveryLimit)
                {
                    IsDeadLettered = true;
                    store.Die();
                    return true;
                }

                MostDeliveries = Math.Max(MostDeliveries, ++_deliveries);
                var published = broker.Count;
                var waits = false;
                var waitsBegun = 0;
                var answered = false;
                DeliverySlot? delivery = null;
                var handled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var job = JsonSafety.SafeDeserialize<WorkerJobEnvelope>(AsyncResponseJson.Serialize(_message))!; // as it comes off the wire
                _ = slots.RunAsync(async () =>
                {
                    var slot = DeliverySlot.Current!;
                    slot.IsRedelivery = _tellsRedeliveries && _deliveries > 1;
                    slot.BeginsToWait = () =>
                    {
                        Volatile.Write(ref waits, slot.ExecutesRun);
                        Interlocked.Increment(ref waitsBegun);
                    };
                    Volatile.Write(ref delivery, slot);
                    await DeliverySlot.TakeTurnAsync();
                    handled.SetResult(await Record.ExceptionAsync(() => worker.ExecuteAsync(job)) is null);
                });
                while (!handled.Task.IsCompleted && !_killed)
                {
                    if (!answered && Volatile.Read(ref delivery) is { OnlyWaits: true } waiting)
                    {
                        var lives = Clock.GetUtcNow() < end;
                        if (!lives && (ComesToItsLastWait || !waiting.ExecutesRun))
                            break;

                        // Not past a renewal that has yet to come: this thread would have overtaken the heartbeat then.
                        if (Clock.NextTimerDueAt is { } next && !(next > store.RenewalDue))
                        {
                            var isTheEngines = next != Clock.NextWaitDueAt; // a heartbeat, or a look at a lease
                            var begun = Volatile.Read(ref waitsBegun);
                            Clock.AdvanceTo(lives && next > end ? end : next);
                            if (!isTheEngines)
                                await GoesOnAsync(() => !waiting.OnlyWaits || Volatile.Read(ref waitsBegun) != begun || handled.Task.IsCompleted || _killed);
                        }
                    }

                    if (Volatile.Read(ref waits) && AnswerTo is { } request)
                    {
                        AnswerTo = null;
                        answered = true;
                        await process.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, request);
                    }

                    await Task.Delay(1, guard.Token);
                }

                if (!handled.Task.IsCompleted)
                    break;

                var ended = await handled.Task;
                if (broker.Count > published)
                {
                    Assert.True(ended, "the wake-up was published anew, and its delivery has failed as well");
                    (_message, _deliveries) = (broker.Jobs[^1], 0);
                }
                else if (ended)
                {
                    return true;
                }
                else
                {
                    Clock.Advance(TimeSpan.FromSeconds(5));
                }
            }

            store.Die();
            return false;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var process in _processes)
                await process.DisposeAsync();
        }
    }

    /// <summary>
    /// Something kills one process after the other, faster than the lease of the first one runs out, which was issued for
    /// longer than these processes issue theirs. The run that waits for that lease has nothing to do with it, and keeps its attempts.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatWaitsForADeadProcesssLease_LosesNoAttempt_ToThoseThatDieMeanwhile(bool canDelay)
    {
        await using var loop = await CrashLoop.StartAsync(tellsRedeliveries: true, canDelay);
        Assert.True(await loop.Ledgers.TryAcquireLeaseAsync(FlowId, "of-a-dead-process", TimeSpan.FromMinutes(10)));

        for (var process = 0; process < 10; process++)
            Assert.False(await loop.LiveAndDieAsync(TimeSpan.FromSeconds(30)));

        Assert.InRange(loop.MostDeliveries, 1, 2);
        Assert.True(await loop.LiveAndDieAsync(TimeSpan.FromMinutes(10)));
        Assert.Equal(1, loop.Script.Runs);
        Assert.Equal(FlowRunStatus.Succeeded, (await loop.Ledgers.LoadAsync(FlowId))!.Status);
    }

    /// <summary>
    /// The processes that end have nothing to do with the run: it only waits in them, for its answer or, when they end
    /// sooner, for the lease of the one before. However many there are, its message never comes a third time, and it goes on
    /// once the answer is there.
    /// </summary>
    [Theory]
    [InlineData(true, false, false, 0)]
    [InlineData(true, true, false, 0)]
    [InlineData(false, true, false, 0)]
    [InlineData(true, false, true, 0)] // its code has caught the failure of a step before, which each execution begins anew
    [InlineData(true, true, true, 0)]
    [InlineData(false, true, true, 0)]
    [InlineData(true, false, false, 120)] // the next process comes when the lease of the last one is over
    [InlineData(true, true, false, 120)]
    [InlineData(true, false, true, 120)]
    [InlineData(true, true, true, 120)]
    public async Task AFlowThatOnlyWaits_OutlivesTwentyProcesses(bool tellsRedeliveries, bool canDelay, bool afterAFailedStep, int secondsBetween)
    {
        await using var loop = await CrashLoop.StartAsync(tellsRedeliveries, canDelay);
        var requests = new ConcurrentQueue<string>();
        loop.Script.Body = async flow =>
        {
            loop.ComesToItsLastWait = false;
            if (afterAFailedStep)
                await Assert.ThrowsAsync<TimeoutException>(() => flow.AwaitStepAsync<OperationResult>("best effort", static _ => Task.CompletedTask, TimeSpan.FromMinutes(1)));
            loop.ComesToItsLastWait = true;
            await flow.AwaitStepAsync<OperationResult>("ask", request =>
            {
                requests.Enqueue(request);
                return Task.CompletedTask;
            }, timeout: TimeSpan.FromDays(30));
        };

        for (var process = 0; process < 20; process++)
        {
            Assert.False(await loop.LiveAndDieAsync(process % 3 == 2 && !afterAFailedStep ? TimeSpan.FromSeconds(30) : TimeSpan.FromMinutes(5)));
            loop.Clock.Advance(TimeSpan.FromSeconds(secondsBetween));
        }

        Assert.InRange(loop.MostDeliveries, 1, 2);
        Assert.True(loop.Script.Runs > 10, $"the flow was entered only {loop.Script.Runs} times");
        Assert.Equal(1, (await loop.LedgerAsync()).AttemptsWithoutProgress); // the execution that has begun the wait

        afterAFailedStep = false; // the answer goes to the first wait of the next process
        loop.AnswerTo = Assert.Single(requests);
        Assert.True(await loop.LiveAndDieAsync(TimeSpan.FromMinutes(5)));

        var ledger = await loop.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, false, null), (ledger.Status, loop.IsDeadLettered, ledger.AttemptsWithoutProgress));
        Assert.Single(requests);
    }

    /// <summary>
    /// Runs that get no further, each in its own way, and how often each is executed at most before its message is with the
    /// dead letters. Five executions may have a fresh message, and the last of those is delivered five times. A way that takes
    /// up a wait and fails there alternates with another one that begins it, which makes some of them fewer or more.
    /// </summary>
    public static TheoryData<string, bool, bool, int> RunsThatGetNoFurther()
    {
        var rows = new TheoryData<string, bool, bool, int>();
        foreach (var (tellsRedeliveries, canDelay) in new[] { (true, false), (true, true), (false, true) })
        {
            rows.Add("kills its process at once", tellsRedeliveries, canDelay, 9);
            rows.Add("kills its process before the wait it had come to", tellsRedeliveries, canDelay, 9);
            rows.Add("kills its process in the trigger", tellsRedeliveries, canDelay, 8);
            rows.Add("gives its wait up and kills its process", tellsRedeliveries, canDelay, 9);
            rows.Add("fails while it waits", tellsRedeliveries, canDelay, 13);
            rows.Add("gets no answer in time", tellsRedeliveries, canDelay, 9); // 5, unless a renewal comes too late for the clock of this test
        }

        return rows;
    }

    /// <summary>
    /// Each of them comes to the limit of its broker. Nothing else would ever end it: the delivery after such an execution
    /// waits for the lease that it has left behind, or finds a step pending, just like one of a run that only waits.
    /// </summary>
    [Theory]
    [MemberData(nameof(RunsThatGetNoFurther))]
    public async Task ARunThatGetsNoFurther_ReachesTheLimitOfItsBroker(string way, bool tellsRedeliveries, bool canDelay, int executionsAtMost)
    {
        await using var loop = await CrashLoop.StartAsync(tellsRedeliveries, canDelay);
        var timeout = TimeSpan.FromMinutes(10);
        loop.Script.Body = way switch
        {
            "kills its process in the trigger" => flow => flow.AwaitStepAsync<OperationResult>("ask", _ => loop.KillTheProcess(), timeout),
            "gives its wait up and kills its process" => async flow =>
            {
                using var patience = new CancellationTokenSource(TimeSpan.FromMinutes(1), loop.Clock);
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask, TimeSpan.FromDays(30), patience.Token));
                await loop.KillTheProcess();
            },
            "fails while it waits" => async flow =>
            {
                var wait = flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask, TimeSpan.FromDays(30));
                await Task.WhenAny(wait, Task.Delay(TimeSpan.FromMinutes(1), loop.Clock));
                throw new IOException("something else has failed");
            },
            "gets no answer in time" => flow => flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask, timeout),
            _ => _ => loop.KillTheProcess()
        };
        if (way == "kills its process before the wait it had come to")
        {
            var ledger = await loop.LedgerAsync();
            ledger.Steps = new() { ["ask"] = new() { PendingCorrelationId = CorrelationId, AwaitDeadlineUtc = loop.Clock.GetUtcNow().UtcDateTime.AddDays(30) } };
            Assert.True(await loop.Ledgers.TryUpdateAsync(FlowId, ledger, ledger.Revision++, TimeSpan.FromDays(60)));
        }

        for (var process = 0; process < 20 && !loop.IsDeadLettered; process++)
            await loop.LiveAndDieAsync(TimeSpan.FromHours(5));

        Assert.True(loop.IsDeadLettered, $"after {loop.Script.Runs} executions no delivery has come with a count above {loop.MostDeliveries}");
        Assert.InRange(loop.Script.Runs, 5, executionsAtMost);
    }

    /// <summary>What was entered and what came of it, for the number that all of this goes by. There were three before.</summary>
    [Theory]
    [InlineData("nothing", 4)]
    [InlineData("completes a step", null)]
    [InlineData("completes a timer", null)]
    [InlineData("stores a new value", null)]
    [InlineData("stores a value once more", 4)]
    [InlineData("begins to wait", 4)]
    [InlineData("waits again", 3)]
    [InlineData("waits again for a timer", 3)]
    [InlineData("waits again until its time is up", 4)]
    [InlineData("waits again and gives up", 4)]
    [InlineData("waits again and fails", 4)]
    [InlineData("ends", null)]
    public async Task AnExecutionCounts_UnlessItGetsFurther_OrOnlyWaitsWhereAnotherDid(string what, int? expected)
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.ChangeTheLedgerAsync(ledger =>
        {
            ledger.AttemptsWithoutProgress = 3;
            ledger.Values = new() { ["known"] = "1" };
            ledger.Steps = new()
            {
                ["asked"] = new() { PendingCorrelationId = CorrelationId, AwaitDeadlineUtc = scene.Clock.GetUtcNow().UtcDateTime.AddMinutes(10) },
                ["naps"] = new() { WakeAtUtc = scene.Clock.GetUtcNow().UtcDateTime.AddSeconds(5) }
            };
        });
        var goesOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var letGo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.Script.Body = async flow =>
        {
            switch (what)
            {
                case "completes a step": await flow.StepAsync("new", static () => Task.CompletedTask); break;
                case "completes a timer": await flow.DelayAsync("new", TimeSpan.Zero); break;
                case "stores a new value": await flow.SetValueAsync("new", 1); break;
                case "stores a value once more": await flow.SetValueAsync("known", 2); break;
                case "begins to wait": await flow.AwaitStepAsync<OperationResult>("new", static _ => Task.CompletedTask, TimeSpan.FromMinutes(10)); break;
                case "waits again":
                case "waits again until its time is up": await flow.AwaitStepAsync<OperationResult>("asked", static _ => Task.CompletedTask); break;
                case "waits again for a timer": await flow.DelayAsync("naps", TimeSpan.FromSeconds(5)); break;
                case "waits again and gives up":
                    using (var patience = new CancellationTokenSource(TimeSpan.FromMinutes(1), scene.Clock))
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(
                            () => flow.AwaitStepAsync<OperationResult>("asked", static _ => Task.CompletedTask, cancellationToken: patience.Token));
                    goesOn.SetResult(); // the run's own code, which may do anything from here on
                    await letGo.Task;
                    break;
                case "waits again and fails":
                    var limit = Task.Delay(TimeSpan.FromMinutes(1), scene.Clock);
                    await Task.WhenAny(flow.AwaitStepAsync<OperationResult>("asked", static _ => Task.CompletedTask), limit);
                    break;
                case "ends": return;
            }

            throw new IOException("the attempt fails");
        };

        await scene.TakeTheWakeUpAsync();
        switch (what)
        {
            case "begins to wait" or "waits again" or "waits again for a timer":
                break;
            case "waits again and gives up":
                await scene.PassAsync(TimeSpan.FromMinutes(1));
                await goesOn.Task.WaitAsync(HangGuard);
                break;
            default:
                if (what.StartsWith("waits again", StringComparison.Ordinal))
                    await scene.PassAsync(TimeSpan.FromMinutes(20)); // 10 until its time is up
                Assert.Equal(what == "ends", await scene.OutcomeAsync() is null);
                break;
        }

        Assert.Equal(expected, (await scene.Store.LoadAsync(FlowId))!.AttemptsWithoutProgress);
        letGo.SetResult();
        await scene.PassAsync(TimeSpan.FromMinutes(20));
        await scene.OutcomeAsync();
    }

    /// <summary>An answer that arrives while no process waits for it takes the run further as well.</summary>
    [Fact]
    public async Task ARecoveredAnswer_IsProgress()
    {
        await using var scene = await OnePlace.StartAsync();
        await scene.ChangeTheLedgerAsync(static ledger =>
        {
            ledger.AttemptsWithoutProgress = 7;
            ledger.Steps = new() { ["asked"] = new() { PendingCorrelationId = CorrelationId } };
        });

        await scene.Executor.RecoverAsync(FlowId, new OperationResult { Status = OperationStatus.Completed }, CorrelationId);

        var ledger = (await scene.Store.LoadAsync(FlowId))!;
        Assert.Equal((true, null), (ledger.Steps!["asked"].Completed, ledger.AttemptsWithoutProgress));
    }

    /// <summary>What was reported stays known while there is room, and the oldest makes room for the newest.</summary>
    [Fact]
    public void AKeyIsNewOnce_UntilManyOthersHaveComeUp()
    {
        var once = new OncePerKey(capacity: 2);

        Assert.True(once.IsFirst("a"));
        Assert.True(once.IsFirst("b"));
        Assert.False(once.IsFirst("a"));
        Assert.True(once.IsFirst("c"));

        Assert.False(once.IsFirst("b"));
        Assert.False(once.IsFirst("c"));
        Assert.True(once.IsFirst("a"));
    }

    // ---------------------------------------------------------------------------------------------
    // Replicas that differ.

    /// <summary>
    /// New replicas start a flow that old ones do not have yet, and those fail its job until its attempts are used up.
    /// What they say is all an operator has to go by.
    /// </summary>
    [Fact]
    public void AReplicaThatDoesNotHaveTheFlow_SaysToDeployItFirst()
    {
        var failure = Assert.Throws<InvalidOperationException>(() => ReflectedFlowContract.Resolve("Shop.Flows.RefundFlow", "Shop.Flows.RefundInput"));

        Assert.StartsWith("Cannot resolve flow type 'Shop.Flows.RefundFlow'.", failure.Message, StringComparison.Ordinal);
        Assert.Contains("deploy it to every replica that reads this worker queue before anything starts the flow", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Why docs/timers-and-scheduling.md asks for the same time-zone data on every replica: an occurrence is named by
    /// its UTC instant, and that is what two versions of a zone's rules disagree about.
    /// </summary>
    [Fact]
    public void TwoVersionsOfAZonesRules_GiveOneOccurrenceTwoIds()
    {
        static string IdOn(TimeSpan offset)
        {
            var zone = TimeZoneInfo.CreateCustomTimeZone("Test/Zone", offset, "Test/Zone", "Test/Zone");
            var occurrence = CronSchedule.Parse("0 6 * * *", zone).GetNextOccurrence(new DateTimeOffset(2030, 1, 15, 12, 0, 0, TimeSpan.Zero));
            return ScheduledFlowService.OccurrenceFlowId("nightly", occurrence!.Value);
        }

        Assert.Equal("sched:nightly:20300116T040000Z", IdOn(TimeSpan.FromHours(2)));
        Assert.Equal("sched:nightly:20300116T030000Z", IdOn(TimeSpan.FromHours(3)));
    }
}
