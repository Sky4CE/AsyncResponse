using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;
using World = AsyncResponse.Tests.Round71FlowOutageTests.World;

namespace AsyncResponse.Tests;

/// <summary>
/// What an execution has to record while its flow store is away: a finished step, a report, an answer or a refusal of the
/// remote system, and that a request was never sent.
/// </summary>
public sealed class Round71FlowCheckpointTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------------------------------------
    // Checkpoints.

    /// <summary>
    /// The step has done its work, and the store is away for a moment when that is to be stored. The write is repeated, and
    /// the step does not run again.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(30)]
    public async Task ACheckpointThatMeetsAnOutage_IsRepeated(int outageSeconds)
    {
        var charged = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.StepAsync("charge", () =>
            {
                charged++;
                world.Host.Store.IsAway = charged == 1;
                return Task.CompletedTask;
            });
            await world.ShipAsync(flow);
        });
        await world.CreateAsync();

        var wakeUp = await world.Host.WakeUpAsync();
        await world.UntilAsync(() => Task.FromResult(world.Host.Store.IsAway));
        await world.PassAsync(TimeSpan.FromSeconds(outageSeconds));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        Assert.Equal(1, charged);
    }

    /// <summary>The store has written the checkpoint, and its answer gets lost. The execution finds its own write and goes on from it.</summary>
    [Fact]
    public async Task ACheckpointWhoseAnswerIsLost_IsFound_AndNotWrittenAgain()
    {
        var charged = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.StepAsync("charge", () =>
            {
                charged++;
                world.Host.Store.LoseReplies = 1;
                return Task.CompletedTask;
            });
            await world.ShipAsync(flow);
        });
        await world.CreateAsync();

        var wakeUp = await world.Host.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        Assert.Equal(1, charged);
        // The attempt, two steps and the end of the run.
        Assert.Equal(4, world.Host.Store.Writes);
        Assert.Equal(4, (await world.LedgerAsync()).Revision);
    }

    /// <summary>
    /// Flow code is at work, so past the end of its lease somebody else may be, too. The attempt fails then with what the
    /// store said, and the next delivery waits for the store.
    /// </summary>
    [Fact]
    public async Task ACheckpoint_IsGivenUpWithTheLease()
    {
        var charged = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.StepAsync("charge", () =>
            {
                charged++;
                world.Host.Store.IsAway = charged == 1;
                return Task.CompletedTask;
            });
            await world.ShipAsync(flow);
        });
        await world.CreateAsync();

        var wakeUp = await world.Host.WakeUpAsync();
        await world.UntilAsync(() => Task.FromResult(world.Host.Store.IsAway));
        await world.PassAsync(TimeSpan.FromSeconds(30));
        Assert.True(wakeUp.Failures.IsEmpty, $"the checkpoint was given up at once: {wakeUp}");
        await world.PassAsync(TimeSpan.FromMinutes(3));
        Assert.IsType<IOException>(Assert.Single(wakeUp.Failures));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 2);
        Assert.Equal(2, charged);
    }

    // ---------------------------------------------------------------------------------------------
    // A predicate with the answer in hand.

    /// <summary>
    /// The predicate stores something of its own, a step or a report, while it has the answer in hand, and the store is away
    /// at that moment. The channel gives the answer once, so it must not go down with that write.
    /// </summary>
    [Theory]
    [InlineData("a step", 0)]
    [InlineData("a report", 0)]
    [InlineData("a step", 120)]
    [InlineData("a report", 120)]
    public async Task AnOutageInsideAPredicate_DoesNotCostTheAnswer(string stores, int outageSeconds)
    {
        var announced = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, until: async message =>
            {
                if (stores == "a step")
                {
                    await flow.StepAsync("announce", () =>
                    {
                        announced++;
                        GoAway();
                        return Task.CompletedTask;
                    });
                }
                else
                {
                    GoAway();
                    await flow.ReportProgressAsync(message.Message!);
                }

                return message.Status != OperationStatus.Running;

                void GoAway()
                {
                    if (outageSeconds > 0)
                        world.Host.Store.IsAway = true;
                    else
                        world.Host.Store.RefuseWrites = 1;
                }
            }, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        }, configure: static options => options.ProgressPersistenceInterval = TimeSpan.Zero);
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();

        var answering = Task.Run(() => world.Host.AnswerAsync(world.Requests.Single()));
        await world.PassAsync(TimeSpan.FromSeconds(outageSeconds));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(5), until: () => wakeUp.IsSettled);

        await world.AssertShippedOnceAsync(wakeUp, deliveries: 1);
        await answering.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Single(world.Requests);
        Assert.Equal(stores == "a step" ? 1 : 0, announced);
    }

    // ---------------------------------------------------------------------------------------------
    // A request that was never sent.

    /// <summary>
    /// The network of the host goes away, and with it both the call that sends the request and the store. Nobody will answer a
    /// request that was not sent, so the next execution must not wait for that. The step's timeout is a week.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(20)]
    [InlineData(180)]
    public async Task ATriggerThatFailsDuringAnOutage_SendsItsRequestWithTheNextDelivery(int outageSeconds)
    {
        var tries = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", id =>
            {
                if (++tries > 1)
                    return world.AskAsync(id);

                if (outageSeconds > 0)
                    world.Host.Store.IsAway = true;
                else
                    world.Host.Store.RefuseWrites = 1;
                throw new HttpRequestException("Network is unreachable");
            }, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        });

        await AssertAskedOnceTheStoreIsBackAsync(world, outageSeconds, () => tries > 0, deliveries: 2);
        Assert.Equal(2, tries);
    }

    /// <summary>
    /// The trigger stores something before it sends its request, and that write meets the outage. A short one goes unnoticed.
    /// After a long one the request has not been sent, and the next execution sends it.
    /// </summary>
    [Theory]
    [InlineData("a step", 0)]
    [InlineData("a report", 0)]
    [InlineData("a step", 180)]
    [InlineData("a report", 180)]
    public async Task ATriggerWhoseOwnWriteMeetsAnOutage_StillSendsItsRequest(string stores, int outageSeconds)
    {
        var tries = 0;
        await using var world = new World(async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", async id =>
            {
                if (++tries == 1)
                {
                    if (outageSeconds > 0)
                        world.Host.Store.IsAway = true;
                    else
                        world.Host.Store.RefuseWrites = 1;
                }

                if (stores == "a step")
                    await flow.StepAsync("audit", () => Task.CompletedTask);
                else
                    await flow.ReportProgressAsync("sending the request");
                await world.AskAsync(id);
            }, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        }, configure: static options => options.ProgressPersistenceInterval = TimeSpan.Zero);

        await AssertAskedOnceTheStoreIsBackAsync(world, outageSeconds, () => tries > 0, deliveries: outageSeconds > 0 ? 2 : 1);
    }

    /// <summary>
    /// The store has marked the step as waiting, and its answer to that write gets lost, so the request is not sent. The store
    /// may be away for longer after that. Whoever finds the mark must not wait for an answer to that request.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(180)]
    public async Task AStepMarkedAsWaitingByAWriteWithoutAnAnswer_StillSendsItsRequest(int outageSeconds)
    {
        var reached = false;
        await using var world = new World(async (flow, world) =>
        {
            await flow.StepAsync("before", () =>
            {
                // This step's own checkpoint first, then the mark.
                reached = true;
                world.Host.Store.LosesReplyTo = "wait";
                world.Host.Store.IsAwayAfterwards = outageSeconds > 0;
                return Task.CompletedTask;
            });
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        });

        await AssertAskedOnceTheStoreIsBackAsync(world, outageSeconds, () => reached, deliveries: outageSeconds > 0 ? 2 : 1);
    }

    /// <summary>The store is away for so long from the moment the test names; soon after that the request is out, once, and its answer ends the run.</summary>
    private static async Task AssertAskedOnceTheStoreIsBackAsync(World world, int outageSeconds, Func<bool> hasBegun, int deliveries)
    {
        var wakeUp = await world.StartAsync();
        await world.UntilAsync(() => Task.FromResult(hasBegun()));
        await world.PassAsync(TimeSpan.FromSeconds(outageSeconds));
        world.Host.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(3), until: () => !world.Requests.IsEmpty);

        var step = (await world.LedgerAsync()).Steps!["wait"];
        Assert.True(
            world.Requests.Count == 1,
            $"{world.Requests.Count} requests were sent; the step is {(step.PendingCorrelationId is null || step.Faulted ? "not waiting" : $"waiting for an answer until {step.AwaitDeadlineUtc:O}")}; its wake-up: {wakeUp}");
        await world.WaitsAsync();
        await world.Host.AnswerAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => wakeUp.IsSettled);
        await world.AssertShippedOnceAsync(wakeUp, deliveries);
    }

    // ---------------------------------------------------------------------------------------------
    // A refusal of the remote system.

    /// <summary>
    /// An operator sets the run aside for a moment while it waits, and the remote system refuses the request after that. The
    /// ledger is not the one the execution knows, but nobody else has executed the run, and nobody else will get that refusal:
    /// it is recorded, and the next execution does not wait for it.
    /// </summary>
    [Fact]
    public async Task ARefusal_IsRecorded_AlthoughSomebodyHasWrittenTheLedger()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        });
        var wakeUp = await world.StartAsync();
        await world.WaitsAsync();
        await world.ChangeAsync(static state => state.Status = FlowRunStatus.Suspended);
        await world.ChangeAsync(static state => state.Status = FlowRunStatus.Running);

        await world.Host.RefuseAsync(world.Requests.Single());
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => world.Requests.Count == 2);

        Assert.True(world.Requests.Count == 2, $"the step waits for an answer that has been given; its wake-up: {wakeUp}");
        await world.WaitsAsync(2);
        await world.Host.AnswerAsync(world.Requests.Last());
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => wakeUp.IsSettled);
        await world.AssertShippedOnceAsync(wakeUp, deliveries: 2);
    }

    /// <summary>
    /// A worker is cut off from the store with a refusal in hand, and another one has taken the run over and waits for that
    /// very answer. It will not come a second time, so the refusal is recorded all the same, and the other wait ends with it.
    /// </summary>
    [Fact]
    public async Task ARefusalInTheHandsOfAWorkerThatHasLostTheRun_EndsTheWaitOfTheOneThatHasIt()
    {
        await using var world = new World(static async (flow, world) =>
        {
            await flow.AwaitStepAsync<OperationResult>("wait", world.AskAsync, timeout: TimeSpan.FromDays(7));
            await world.ShipAsync(flow);
        }, hosts: 2);
        var (alone, other) = (world.Hosts[0], world.Hosts[1]);
        await world.StartAsync();
        await world.WaitsAsync();
        alone.Store.IsAway = true;
        world.Receiver = other;
        await world.PassAsync(TimeSpan.FromSeconds(90));
        await alone.RefuseAsync(world.Requests.Single());
        await other.WakeUpAsync();
        await world.PassAsync(TimeSpan.FromMinutes(1), until: () => world.Waits >= 2);

        alone.Store.IsAway = false;
        await world.PassAsync(TimeSpan.FromMinutes(20), until: () => world.Requests.Count == 2);

        Assert.True(world.Requests.Count == 2, "the run waits for an answer that somebody else has taken");
        await world.WaitsAsync(3);
        await other.AnswerAsync(world.Requests.Last());
        await world.UntilAsync(async () => (await world.LedgerAsync()).Status is FlowRunStatus.Succeeded);
        Assert.Equal(1, world.Shipped);
    }

    // ---------------------------------------------------------------------------------------------
    // A clock that does not keep its word.

    /// <summary>
    /// The clock jumps a day ahead while a checkpoint is repeated, under a lease that lasts as long. All the pauses of that
    /// day are over in the same moment then, and must not become a loop that takes a processor and never yields it.
    /// </summary>
    [Fact]
    public async Task ARepeatedCheckpoint_DoesNotRunThroughADay_ThatPassesAtOnce()
    {
        var clock = new VirtualTimeProvider();
        var store = new CountingOutage();
        var options = new DurableFlowOptions { ExecutionLeaseDuration = TimeSpan.FromDays(1), ExecutionLeaseRenewInterval = TimeSpan.FromHours(8) };
        await using var lease = new FlowExecutionLease(store, "run", "lease", options, NullLogger.Instance, clock);
        var saving = lease.SaveAsync(State("run"), TimeSpan.FromDays(2));
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), clock.GetUtcNow() + TimeSpan.FromSeconds(1), "the write is not repeated");

        clock.Advance(options.ExecutionLeaseDuration);

        Assert.IsType<IOException>(await Record.ExceptionAsync(() => saving.WaitAsync(Guard)));
        Assert.InRange(store.Calls, 2, 20);
    }

    /// <summary>
    /// On this clock no pause takes any time, so a limit in time is never reached. The repetition ends all the same, after
    /// as many tries as fit into that limit.
    /// </summary>
    [Theory]
    [InlineData("a checkpoint")]
    [InlineData("the first call of a delivery")]
    public async Task ARepetitionEnds_AlsoWhereItsPausesTakeNoTime(string repeated)
    {
        var clock = new ClockWithoutPauses();
        var store = new CountingOutage();
        var options = new DurableFlowOptions { MaxLeaseContentionWait = TimeSpan.FromMinutes(1) };
        await using var lease = new FlowExecutionLease(store, "run", "lease", options, NullLogger.Instance, clock);

        Task repeating = repeated == "a checkpoint"
            ? lease.SaveAsync(State("run"), TimeSpan.FromDays(1))
            : new PatientFlowStateStore(store, "run", options, slot: null, new DeliveriesWithoutStore(NullLogger.Instance, clock), clock, CancellationToken.None).LoadAsync("run");

        Assert.IsType<IOException>(await Record.ExceptionAsync(() => repeating.WaitAsync(Guard)));
        Assert.InRange(store.Calls, 10, 50);
    }

    /// <summary>
    /// A timer leaves out what is less than a millisecond. The watcher of a lease that ends between two of them must not ask the
    /// clock over and over until that has moved: a test's clock never does meanwhile.
    /// </summary>
    [Fact]
    public async Task ALeaseThatEndsBetweenTwoMilliseconds_DoesNotKeepItsWatcherGoingRound()
    {
        var clock = new CountingClock();
        var options = new DurableFlowOptions { ExecutionLeaseDuration = TimeSpan.FromMinutes(1), ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(59) };
        var acquired = LeaseTermStart.Now(clock);
        clock.Advance(TimeSpan.FromMilliseconds(0.6));
        await using var lease = new FlowExecutionLease(new NoRenewals(), "run", "lease", options, NullLogger.Instance, clock, acquired);

        clock.Advance(options.ExecutionLeaseDuration - TimeSpan.FromMilliseconds(1));

        Assert.InRange(clock.Asked, 1, 100);
        Assert.False(lease.LostToken.IsCancellationRequested);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        Assert.True(lease.LostToken.IsCancellationRequested);
    }

    /// <summary>A store that is away and counts the calls it gets. After ten thousand it ends the loop that would never end.</summary>
    private sealed class CountingOutage : DelegatingFlowStateStore
    {
        private int _calls;

        public CountingOutage() : base(new InMemoryFlowStateStore())
        {
        }

        public int Calls => Volatile.Read(ref _calls);

        private Task<T> Fail<T>() => Task.FromException<T>(
            Interlocked.Increment(ref _calls) < 10_000 ? new IOException("the flow store is away") : new NotSupportedException("called ten thousand times"));

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default) => Fail<FlowState?>();

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default) => Fail<FlowState?>();

        public override Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => Fail<bool>();

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromResult(true);

        public override Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    /// <summary>Every renewal fails.</summary>
    private sealed class NoRenewals : DelegatingFlowStateStore
    {
        public NoRenewals() : base(new InMemoryFlowStateStore())
        {
        }

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromException<bool>(new IOException("the flow store is away"));
    }

    /// <summary>Counts how often it is asked for the time. After ten thousand times it ends the loop that would never end.</summary>
    private sealed class CountingClock : TimeProvider
    {
        private readonly VirtualTimeProvider _time = new();
        private int _asked;

        public int Asked => Volatile.Read(ref _asked);

        public void Advance(TimeSpan time) => _time.Advance(time);

        public override long TimestampFrequency => _time.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() => _time.GetUtcNow();

        public override long GetTimestamp()
            => Interlocked.Increment(ref _asked) < 10_000 ? _time.GetTimestamp() : throw new NotSupportedException("asked ten thousand times");

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => _time.CreateTimer(callback, state, dueTime, period);
    }

    /// <summary>Stands still. A pause of up to a quarter of a minute is over at once, and a longer timer never fires.</summary>
    private sealed class ClockWithoutPauses : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddYears(60);

        public override long GetTimestamp() => 1;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (dueTime <= TimeSpan.FromSeconds(15) && dueTime >= TimeSpan.Zero)
                ThreadPool.QueueUserWorkItem(_ => callback(state));
            return new NoTimer();
        }

        private sealed class NoTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => default;
        }
    }

    // ---------------------------------------------------------------------------------------------
    // The first renewal.

    /// <summary>
    /// The lease counts from before it was asked for. A store that takes its time over the answer has used up some of it, and the
    /// first renewal comes earlier by that much.
    /// </summary>
    [Theory]
    [InlineData(1, 60, 20)]
    [InlineData(39, 60, 20)]
    [InlineData(45, 60, 20)]
    [InlineData(11, 30, 20)]
    public async Task ALeaseWhoseAcquireTookLong_IsRenewedBeforeItEnds(int acquireSeconds, int leaseSeconds, int intervalSeconds)
    {
        var clock = new VirtualTimeProvider();
        var ledgers = new InMemoryFlowStateStore(clock);
        Assert.True(await ledgers.TryCreateAsync("run", State("run"), TimeSpan.FromDays(1)));
        var store = new SlowAcquireStore(ledgers);
        var options = new DurableFlowOptions
        {
            ExecutionLeaseDuration = TimeSpan.FromSeconds(leaseSeconds),
            ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(intervalSeconds)
        };
        var asked = clock.GetUtcNow();
        var acquiring = FlowStateConcurrency.TryAcquireExecutionLeaseAsync(store, "run", options, NullLogger.Instance, clock);
        clock.Advance(TimeSpan.FromSeconds(acquireSeconds));
        store.Answer.SetResult();
        await using var lease = await acquiring ?? throw new InvalidOperationException("The lease is held.");

        // Whatever is due at once has been done before the lease was handed out.
        if (store.Renewals == 0)
            await clock.AdvanceToTimerAsync(asked, asked + options.ExecutionLeaseDuration, "nothing is due any more");
        await VirtualClockSteps.UntilAsync(() => store.Renewals == 1 || lease.IsLost, "the lease was neither renewed nor lost");
        Assert.Equal(TimeSpan.FromSeconds(Math.Max(acquireSeconds, intervalSeconds)), clock.GetUtcNow() - asked);
        Assert.False(lease.IsLost);
    }

    private sealed class SlowAcquireStore(IFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private int _renewals;

        public TaskCompletionSource Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Renewals => Volatile.Read(ref _renewals);

        public override async Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            await Answer.Task;
            return await base.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
        }

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _renewals);
            return base.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);
        }
    }
}
