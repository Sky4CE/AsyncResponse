using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, a host that stops while a flow waits for a remote response: the wait is handed over to a
/// fresh delivery like a timer's, and the step's recovery registration stays for an answer that lands
/// before the next process has taken the wait up again.
/// </summary>
public sealed class Round69FlowHostStopTests
{
    private const string FlowId = "r69-approval";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan StepTimeout = TimeSpan.FromDays(7);

    /// <summary>How long a wait may go on for its answer once the host has begun to stop, on the default budget.</summary>
    private static readonly TimeSpan Grace = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Before, only the response or the channel's own shutdown ended the wait. The process died with the
    /// delivery unsettled, and every broker that counts attempts counted a failed one.
    /// </summary>
    [Fact]
    public async Task AHostStopDuringAnAwaitedStep_HandsTheWaitOver_LikeATimer()
    {
        var world = await World.StartAsync();
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        var waiting = await world.WaitingStepAsync();

        process.StopAndLetTheMomentPass();

        // Returns normally, so the transport acknowledges it; one immediate wake-up takes its place.
        await EndsAsync(delivery);
        await delivery;
        var wakeUp = Assert.Single(world.Broker.Jobs);
        Assert.Null(wakeUp.NotBeforeUtc);
        Assert.Equal(nameof(IDurableFlowExecutor.ExecuteAsync), wakeUp.Call.MethodName);
        Assert.Equal(0, world.Observer.FailedAttempts);

        // The next process finds the step as it was: waiting for the same answer until the same time.
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        var parked = ledger.Steps!["approval"];
        Assert.Equal(waiting.PendingCorrelationId, parked.PendingCorrelationId);
        Assert.Equal(waiting.AwaitDeadlineUtc, parked.AwaitDeadlineUtc);
        Assert.False(parked.Faulted);
        Assert.Equal(ApprovalFlow.Progress, ledger.LastMessage);
        Assert.Single(await world.RegistrationsAsync(parked));
        Assert.Null((await world.Ledgers.ObserveLeaseAsync(FlowId))!.LeaseId);
    }

    /// <summary>
    /// The answer comes a moment after the stop. It still reaches the flow, which knows what to do with a
    /// refusal. Before, nobody was waiting any more, and recovery ended the run for it.
    /// </summary>
    [Theory]
    [InlineData("approved")]
    [InlineData("declined")]
    [InlineData("failed")]
    public async Task AnAnswerRightAfterTheStop_StillReachesTheFlow(string answer)
    {
        var world = await World.StartAsync();
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.Stop();
        await Task.WhenAny(delivery, WaitForArmedTimerAsync(world.Clock, Grace));
        await (answer == "failed"
            ? process.FailAsync("no such approver")
            : process.AnswerAsync("kim", status: answer == "approved" ? OperationStatus.Completed : OperationStatus.Failed));

        await delivery.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.True(ledger.Status == FlowRunStatus.Succeeded, $"the answer went past the flow, and the run is {ledger.Status}: {ledger.LastMessage}");
        Assert.Equal(answer switch { "approved" => "\"kim\"", "declined" => "\"declined by kim\"", _ => "\"failed: no such approver\"" }, ledger.Values!["outcome"]);
        Assert.Equal(0, world.Broker.Count);
        Assert.Equal(1, world.Script.Sent);
    }

    /// <summary>
    /// That moment is a sixth of the stop budget the transport was told, half of what its stop waits for a
    /// running handler, and five seconds at most, so that the hand-over has the rest. It counts from the stop,
    /// not from the wait.
    /// </summary>
    [Theory]
    [InlineData(null, null, 5)]
    [InlineData(300, null, 5)]
    [InlineData(6, null, 1)]
    [InlineData(null, 20, 5)]
    [InlineData(null, 4, 2)]
    public async Task TheMomentBeforeAHandOver_FitsTheStopBudget(int? hostShutdownSeconds, int? handlerStopWaitSeconds, int graceSeconds)
    {
        var world = await World.StartAsync();
        world.HostShutdownTimeout = hostShutdownSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
        world.HandlerStopWait = handlerStopWaitSeconds is { } wait ? TimeSpan.FromSeconds(wait) : null;
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.Stop();
        await WaitForArmedTimerAsync(world.Clock, Grace);
        Assert.Equal(world.Clock.GetUtcNow() + TimeSpan.FromSeconds(graceSeconds), world.Clock.NextTimerDueAt);
        Assert.False(delivery.IsCompleted);
        world.Clock.Advance(TimeSpan.FromSeconds(graceSeconds));
        await EndsAsync(delivery);
        await delivery;
        Assert.Equal(1, world.Broker.Count);

        // A step that is reached later has no moment left.
        await using var last = world.Deploy();
        last.StopAndLetTheMomentPass();
        await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => last.DeliverAsync().WaitAsync(Guard));
    }

    /// <summary>
    /// A transport that does not wait for a running handler at all closes at once, and a wait that went on for
    /// a moment was never handed over: the delivery came back with one more attempt, as if nobody had done
    /// anything. So there is no moment then. The clock stands still here.
    /// </summary>
    [Fact]
    public async Task ATransportThatDoesNotWaitForHandlers_LeavesNoMoment()
    {
        var world = await World.StartAsync();
        world.HandlerStopWait = TimeSpan.Zero;
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.Stop();

        await EndsAsync(delivery);
        await delivery;
        Assert.Equal(1, world.Broker.Count);
    }

    /// <summary>
    /// Flow code that swallows the stop gets it again from its next call, in the same words, and nothing
    /// it does after that reaches the ledger. (New surface: before, the stop did not end the wait.)
    /// </summary>
    [Fact]
    public async Task FlowCodeThatSwallowsTheHandOver_GetsItAgain()
    {
        var world = await World.StartAsync();
        world.Script.SwallowsTheStop = true;
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.StopAndLetTheMomentPass();
        await EndsAsync(delivery);
        await delivery;

        Assert.Equal(1, world.Broker.Count);
        Assert.Contains("handed over", world.Script.Swallowed, StringComparison.Ordinal);
        Assert.Equal(world.Script.Swallowed, world.Script.ThrownAgain);
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        Assert.Null(ledger.Values);
    }

    /// <summary>
    /// "Reject when nobody has answered within seven days", with a deploy every day. Before, the first
    /// delivery is still held after the first stop; on a transport with the default cap of five attempts
    /// the sixth process never gets it, and nobody rejects anything.
    /// </summary>
    [Fact]
    public async Task AStepThatOutlivesSixDeploys_StillTimesOut_AtItsOriginalDeadline()
    {
        var world = await World.StartAsync();
        var deadline = world.Clock.GetUtcNow().UtcDateTime + StepTimeout;
        for (var deploy = 1; deploy <= 6; deploy++)
        {
            await using var process = world.Deploy();
            var delivery = process.DeliverAsync();
            var waiting = await world.WaitingStepAsync();
            Assert.Equal(deadline, waiting.AwaitDeadlineUtc);
            Assert.Single(await world.RegistrationsAsync(waiting));

            world.Clock.Advance(TimeSpan.FromDays(1));
            process.StopAndLetTheMomentPass();

            await EndsAsync(delivery);
            await delivery;
            Assert.Equal(deploy, world.Broker.Count);
        }

        await using var last = world.Deploy();
        var final = last.DeliverAsync();
        var step = await world.WaitingStepAsync();
        world.Clock.AdvanceTo(deadline);
        await final.WaitAsync(Guard);

        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal("\"rejected: nobody has answered\"", ledger.Values!["outcome"]);
        Assert.Equal(1, world.Script.Sent);
        Assert.Empty(await world.RegistrationsAsync(step));
    }

    /// <summary>
    /// The answer lands while nobody waits. It is recovered into the step, and of the two wake-ups the
    /// run has now, the first finishes it and the second finds nothing to do.
    /// </summary>
    [Fact]
    public async Task AnAnswerThatLandsBetweenTwoProcesses_IsRecovered()
    {
        var world = await World.StartAsync();
        FlowStepState waiting;
        await using (var stopping = world.Deploy())
        {
            var delivery = stopping.DeliverAsync();
            waiting = await world.WaitingStepAsync();
            stopping.StopAndLetTheMomentPass();
            await EndsAsync(delivery);
            await delivery;
        }

        await using var next = world.Deploy();
        await next.AnswerAsync("approved");
        Assert.True((await world.LedgerAsync()).Steps!["approval"].Completed, "the answer was dropped");
        Assert.Equal(2, world.Broker.Count);

        await next.DeliverAsync().WaitAsync(Guard);
        await next.DeliverAsync().WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal("\"approved\"", ledger.Values!["outcome"]);
        Assert.Equal(1, world.Script.Sent);
        Assert.Empty(await world.RegistrationsAsync(waiting));
    }

    /// <summary>
    /// Without a wake-up the delivery must not be acknowledged. It is handed back as the interruption it
    /// is, the registration stays, and the redelivery takes the wait up again.
    /// </summary>
    [Fact]
    public async Task AWaitThatCannotBeHandedOver_IsHandedBack()
    {
        var world = await World.StartAsync();
        await using (var process = world.Deploy())
        {
            var delivery = process.DeliverAsync();
            await world.WaitingStepAsync();
            world.Broker.FailPublishesWith = new IOException("the broker is down");
            process.StopAndLetTheMomentPass();

            await EndsAsync(delivery);
            var interrupted = await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => delivery);
            Assert.Contains("Host is stopping", interrupted.Message, StringComparison.Ordinal);
            Assert.Equal(1, world.Observer.FailedAttempts);
            world.Broker.FailPublishesWith = null;
        }

        Assert.Equal(0, world.Broker.Count);
        var parked = (await world.LedgerAsync()).Steps!["approval"];
        Assert.False(parked.Faulted);
        Assert.Single(await world.RegistrationsAsync(parked));

        await using var next = world.Deploy();
        var redelivery = next.DeliverAsync();
        await world.WaitingStepAsync();
        await next.AnswerAsync("approved");
        await redelivery.WaitAsync(Guard);
        Assert.Equal("\"approved\"", (await world.LedgerAsync()).Values!["outcome"]);
        Assert.Equal(1, world.Script.Sent);
    }

    /// <summary>
    /// A transport may hand the wake-up straight back to the host that published it. Handed over again,
    /// it would go round for as long as the shutdown takes, so it is handed back, and nothing is
    /// registered for a wait that does not begin.
    /// </summary>
    [Fact]
    public async Task AWaitTakenUpAgainOnTheStoppingHost_IsHandedBack_NotHandedOver()
    {
        var world = await World.StartAsync();
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        var waiting = await world.WaitingStepAsync();
        process.StopAndLetTheMomentPass();
        await EndsAsync(delivery);
        await delivery;
        var registration = Assert.Single(await world.RegistrationsAsync(waiting));

        await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => process.DeliverAsync().WaitAsync(Guard));

        Assert.Equal(1, world.Broker.Count);
        Assert.Equal(registration.RegistrationId, Assert.Single(await world.RegistrationsAsync(waiting)).RegistrationId);
        Assert.False((await world.LedgerAsync()).Steps!["approval"].Faulted);
    }

    /// <summary>
    /// A flow that comes to the step when nobody can wait for the answer any more leaves it to the next
    /// process, which costs the delivery nothing, whether it was running when the host began to stop or was
    /// started during the stop. There the answer finds somebody listening, and a refusal reaches the flow.
    /// Before, the request went out from the stopping host, and a quick refusal ended the run.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepFirstReachedWhenNobodyCanListen_IsLeftToTheNextProcess(bool startedDuringTheStop)
    {
        var world = await World.StartAsync();
        await using (var process = world.Deploy())
        {
            var preparing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            world.Script.Prepare = () => preparing.Task;
            var delivery = startedDuringTheStop ? null : process.DeliverAsync();
            process.StopAndLetTheMomentPass();
            preparing.SetResult();
            delivery ??= process.DeliverAsync();

            await EndsAsync(delivery);
            Assert.True(world.Script.Sent == 0, "the request went out from a host on which nobody waits for the answer");
            await delivery;
            Assert.Equal(1, world.Broker.Count);
        }

        await using var next = world.Deploy();
        var wokenUp = next.DeliverAsync();
        await world.WaitingStepAsync();
        await next.AnswerAsync("kim", status: OperationStatus.Failed);
        await wokenUp.WaitAsync(Guard);

        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal("\"declined by kim\"", ledger.Values!["outcome"]);
        Assert.Equal(1, world.Script.Sent);
    }

    /// <summary>
    /// Where a consumer goes on taking jobs during the stop, that wake-up comes straight back. Left again, it
    /// would go round for as long as the stop takes, so the second time it is handed back.
    /// </summary>
    [Fact]
    public async Task AStepLeftToTheNextProcess_IsHandedBack_WhereItComesStraightBack()
    {
        var world = await World.StartAsync();
        await using var process = world.Deploy();
        process.StopAndLetTheMomentPass();
        await process.DeliverAsync().WaitAsync(Guard);

        await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => process.DeliverAsync().WaitAsync(Guard));

        Assert.Equal(1, world.Broker.Count);
        Assert.Equal(0, world.Script.Sent);
        Assert.False((await world.LedgerAsync()).Steps!["approval"].Faulted);
    }

    /// <summary>
    /// The answer is with the step's predicate when the host stops: it is the step's result, and no
    /// wake-up is needed. (Pins the order; passes before.)
    /// </summary>
    [Fact]
    public async Task AnAnswerBeingJudgedAsTheHostStops_CompletesTheStep()
    {
        var world = await World.StartAsync();
        var judging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var verdict = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        world.Script.Until = _ =>
        {
            judging.TrySetResult();
            return verdict.Task;
        };
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();
        var answering = process.AnswerAsync("approved");
        await judging.Task.WaitAsync(Guard);

        process.StopAndLetTheMomentPass();
        verdict.SetResult(true);

        await answering.WaitAsync(Guard);
        await delivery.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal("\"approved\"", ledger.Values!["outcome"]);
        Assert.Equal(0, world.Broker.Count);
    }

    /// <summary>
    /// The predicate still has a message in hand when the channel gives up on it. Nobody knows whether that
    /// was the answer, so the step starts over in the next execution. The delivery is handed back for the
    /// stop, not failed for the step. (New surface: before, the stop did not end the wait.)
    /// </summary>
    [Fact]
    public async Task APredicateThatOutlastsTheDrain_FaultsTheStep_AndTheDeliveryIsHandedBack()
    {
        var world = await World.StartAsync();
        var judging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        world.Script.Until = _ =>
        {
            judging.TrySetResult();
            return new TaskCompletionSource<bool>().Task;
        };
        await using var process = world.Deploy();
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();
        _ = process.AnswerAsync("approved");
        await judging.Task.WaitAsync(Guard);

        process.StopAndLetTheMomentPass();
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(30));
        world.Clock.Advance(TimeSpan.FromSeconds(30));

        await Assert.ThrowsAsync<DurableFlowInterruptedException>(() => delivery.WaitAsync(Guard));
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Running, ledger.Status);
        Assert.True(ledger.Steps!["approval"].Faulted);
        Assert.Equal(0, world.Broker.Count);
        // The step will not wait for this id again.
        Assert.Empty(await world.RegistrationsAsync(ledger.Steps["approval"]));
    }

    /// <summary>
    /// A wait inside the trigger is not handed over: the next execution would find the outer step waiting
    /// for the answer to a request that has yet to be sent. The delivery is handed back, and the next
    /// execution waits the rest out and sends the request. Before, it waited until the outer step's timeout.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitInsideATrigger_IsHandedBack_AndTheTriggerRunsAgain(bool forAnAnswer)
    {
        var world = await World.StartAsync();
        world.Script.BeforeSending = forAnAnswer
            ? static flow => flow.AwaitStepAsync<OperationResult>("clearance", _ => Task.CompletedTask, timeout: StepTimeout)
            : static flow => flow.DelayAsync("cooling-off", TimeSpan.FromDays(1));
        await using (var process = world.Deploy())
        {
            var delivery = process.DeliverAsync();
            await world.WaitingStepAsync();
            process.StopAndLetTheMomentPass();
            await EndsAsync(delivery);
            Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => delivery));
        }

        Assert.Equal(0, world.Broker.Count);
        Assert.Equal(0, world.Script.Sent);
        await using var next = world.Deploy();
        var redelivery = next.DeliverAsync();
        await world.WaitingStepAsync();
        if (forAnAnswer)
            await next.AnswerAsync("cleared", "clearance");
        else
            world.Clock.Advance(TimeSpan.FromDays(1));
        await world.WaitingStepAsync();
        Assert.Equal(1, world.Script.Sent);
        await next.AnswerAsync("approved");
        await redelivery.WaitAsync(Guard);
        Assert.Equal("\"approved\"", (await world.LedgerAsync()).Values!["outcome"]);
    }

    /// <summary>
    /// The in-memory transport's queue dies with the process, so a wake-up in it helps nobody, while the
    /// answer can still come before the drain ends. The step goes on waiting. (Pins the exception; passes
    /// before.)
    /// </summary>
    [Fact]
    public async Task OnTheInMemoryTransport_TheStepWaitsOnThroughTheDrain()
    {
        var world = await World.StartAsync();
        await using var process = world.Deploy(inMemoryTransport: true);
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.StopAndLetTheMomentPass();
        Assert.False(delivery.IsCompleted);
        await process.AnswerAsync("approved");

        await delivery.WaitAsync(Guard);
        var ledger = await world.LedgerAsync();
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal(1, ledger.Attempts);
    }

    /// <summary>
    /// The flow passes the host's own stopping token to the step. That is the host stopping, not the
    /// caller giving the answer up. Before, the registration was deleted at every deploy, and an answer
    /// that landed before the restart was dropped.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepGivenTheHostsStoppingToken_KeepsItsRegistration(bool inMemoryTransport)
    {
        var world = await World.StartAsync();
        world.Script.WaitsOnTheHostsToken = true;
        await using var process = world.Deploy(inMemoryTransport);
        var delivery = process.DeliverAsync();
        await world.WaitingStepAsync();

        process.Stop();

        var outcome = await Record.ExceptionAsync(() => delivery.WaitAsync(Guard));
        await process.AnswerAsync("approved");
        Assert.True((await world.LedgerAsync()).Steps!["approval"].Completed, "the answer was dropped");

        // Handed over where a wake-up outlives the process, handed back where it does not; no failed step either way.
        if (inMemoryTransport)
            Assert.IsType<DurableFlowInterruptedException>(outcome);
        else
            Assert.Null(outcome);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    /// <summary>The delivery ends because the host stops; before the fix nothing but the answer ended it.</summary>
    private static async Task EndsAsync(Task delivery)
    {
        await Task.WhenAny(delivery, Task.Delay(Guard));
        Assert.True(delivery.IsCompleted, "the host is stopping and the delivery is still held; the next process gets it as one more failed attempt");
    }

    /// <summary>What outlives a process: the clock, the broker, the ledgers and the recovery registrations.</summary>
    private sealed class World
    {
        private World()
        {
            Ledgers = new InMemoryFlowStateStore(Clock);
            Registrations = new InMemoryRecoveryStateStore(Clock);
        }

        public VirtualTimeProvider Clock { get; } = new();

        public RecordingTransport Broker { get; } = new();

        public InMemoryFlowStateStore Ledgers { get; }

        public InMemoryRecoveryStateStore Registrations { get; }

        public ApprovalScript Script { get; } = new();

        public StepObserver Observer { get; } = new();

        /// <summary>The stop budget that the transport was told.</summary>
        public TimeSpan? HostShutdownTimeout { get; set; }

        /// <summary>How long the transport's stop waits for a running handler, where it does not wait for the host.</summary>
        public TimeSpan? HandlerStopWait { get; set; }

        public static async Task<World> StartAsync()
        {
            var world = new World();
            var ledger = State(FlowId);
            ledger.FlowTypeName = typeof(ApprovalFlow).FullName;
            Assert.True(await world.Ledgers.TryCreateAsync(FlowId, ledger, TimeSpan.FromDays(14)));
            return world;
        }

        public Process Deploy(bool inMemoryTransport = false) => new(this, inMemoryTransport);

        public async Task<FlowState> LedgerAsync()
            => await Ledgers.LoadAsync(FlowId) ?? throw new InvalidOperationException("The ledger is gone.");

        public Task<IReadOnlyList<RecoveryState>> RegistrationsAsync(FlowStepState step)
            => Registrations.GetAllAsync(step.PendingCorrelationId ?? throw new InvalidOperationException("The step is not waiting."));

        /// <summary>The step's checkpoint, once an execution waits in it.</summary>
        public async Task<FlowStepState> WaitingStepAsync()
        {
            Assert.True(await Observer.Waiting.WaitAsync(Guard), "no execution came to wait for the approval");
            return (await LedgerAsync()).Steps!["approval"];
        }
    }

    /// <summary>One process of the application, from its start to its stop.</summary>
    private sealed class Process : IAsyncDisposable
    {
        private readonly World _world;
        private readonly StoppingHost _host = new();
        private readonly ServiceProvider _services;

        public Process(World world, bool inMemoryTransport)
        {
            _world = world;
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<TimeProvider>(world.Clock);
            services.AddSingleton<IHostApplicationLifetime>(_host);
            services.AddSingleton(world.Ledgers);
            services.AddSingleton(world.Registrations);
            services.AddSingleton(world.Script);
            services.AddSingleton<IDurableFlowExecutionObserver>(world.Observer);
            var builder = services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options =>
                {
                    // Longer than a test's virtual days, so that no renewal competes for the clock.
                    options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                    options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
                })
                .WithDurableFlow<ApprovalFlow, ParkInput>();
            if (inMemoryTransport)
            {
                builder.WithInMemoryTransport();
            }
            else
            {
                services.AddSingleton<IWorkerTransport>(world.Broker);
                // Only the transport that is registered last counts.
                services.AddSingleton(new AsyncResponseTransportMarker("Replaced") { HostShutdownTimeout = TimeSpan.FromSeconds(1), WorkerHandlerStopWait = TimeSpan.FromSeconds(1) });
                services.AddSingleton(new AsyncResponseTransportMarker("Test") { HostShutdownTimeout = world.HostShutdownTimeout, WorkerHandlerStopWait = world.HandlerStopWait });
            }
            _services = services.BuildServiceProvider();
        }

        /// <summary>The worker transport delivers a wake-up of the run.</summary>
        public Task DeliverAsync() => _services.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(FlowId);

        /// <summary>The host begins to stop.</summary>
        public void Stop() => _host.StopApplication();

        /// <summary>The host begins to stop, and the moment passes in which a wait may still get its answer.</summary>
        public void StopAndLetTheMomentPass()
        {
            // The engine exists before the host stops, as in a process with consumers, and counts from the stop.
            _services.GetRequiredService<IDurableFlowExecutor>();
            Stop();
            _world.Clock.Advance(Grace);
        }

        /// <summary>The remote system answers, through this process.</summary>
        public async Task AnswerAsync(string message, string step = "approval", OperationStatus status = OperationStatus.Completed)
            => await _services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(
                new OperationResult { Status = status, Message = message },
                (await _world.LedgerAsync()).Steps![step].PendingCorrelationId!);

        /// <summary>The remote system reports a failure.</summary>
        public async Task FailAsync(string message)
            => await _services.GetRequiredService<IAsyncResponsePublisher>().SetException(
                new InvalidOperationException(message),
                (await _world.LedgerAsync()).Steps!["approval"].PendingCorrelationId!);

        public async ValueTask DisposeAsync()
        {
            await _services.DisposeAsync();
            _host.Dispose();
        }
    }

    /// <summary>What the flow does in its step, the same in every process.</summary>
    internal sealed class ApprovalScript
    {
        private int _sent;

        public int Sent => Volatile.Read(ref _sent);

        public bool WaitsOnTheHostsToken { get; set; }

        public bool SwallowsTheStop { get; set; }

        /// <summary>What the step threw at the flow when the host stopped, and what the next call threw.</summary>
        public string? Swallowed { get; set; }

        public string? ThrownAgain { get; set; }

        public Func<OperationResult, Task<bool>> Until { get; set; } = static _ => Task.FromResult(true);

        /// <summary>The work of the step before.</summary>
        public Func<Task> Prepare { get; set; } = static () => Task.CompletedTask;

        /// <summary>What the trigger waits for before it sends the request.</summary>
        public Func<IDurableFlowContext, Task> BeforeSending { get; set; } = static _ => Task.CompletedTask;

        public Task SendAsync(string correlationId)
        {
            Interlocked.Increment(ref _sent);
            return Task.CompletedTask;
        }
    }

    /// <summary>Asks for an approval, and rejects by itself when none comes in time.</summary>
    internal sealed class ApprovalFlow(ApprovalScript script, IHostApplicationLifetime host) : IDurableFlow<ParkInput>
    {
        public const string Progress = "Waiting for an approval.";

        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            await flow.StepAsync("prepare", script.Prepare);
            await flow.ReportProgressAsync(Progress);
            string outcome;
            try
            {
                var answer = await flow.AwaitStepAsync<OperationResult>(
                    "approval",
                    async correlationId =>
                    {
                        await script.BeforeSending(flow);
                        await script.SendAsync(correlationId);
                    },
                    until: script.Until,
                    timeout: StepTimeout,
                    cancellationToken: script.WaitsOnTheHostsToken ? host.ApplicationStopping : CancellationToken.None);
                outcome = answer.Status == OperationStatus.Completed ? answer.Message! : $"declined by {answer.Message}";
            }
            catch (TimeoutException)
            {
                outcome = "rejected: nobody has answered";
            }
            catch (OperationCanceledException stop) when (script.SwallowsTheStop)
            {
                outcome = "went on regardless";
                script.Swallowed = stop.Message;
            }
            catch (Exception failure) when (failure is not (OperationCanceledException or DurableFlowLeaseLostException))
            {
                outcome = $"failed: {failure.Message}";
            }

            try
            {
                await flow.SetValueAsync("outcome", outcome);
            }
            catch (OperationCanceledException stop) when (script.SwallowsTheStop)
            {
                script.ThrownAgain = stop.Message;
                throw;
            }
        }
    }

    internal sealed class StepObserver : IDurableFlowExecutionObserver
    {
        private int _failedAttempts;

        /// <summary>Released each time an execution comes to wait.</summary>
        public SemaphoreSlim Waiting { get; } = new(0);

        public int FailedAttempts => Volatile.Read(ref _failedAttempts);

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            Waiting.Release();
            return default;
        }

        public ValueTask OnRunAttemptFailedAsync(DurableFlowRunEvent run)
        {
            Interlocked.Increment(ref _failedAttempts);
            return default;
        }
    }
}
