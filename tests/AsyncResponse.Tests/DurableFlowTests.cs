using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using System.Linq.Expressions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>Cross-execution observation point for the test flows (singleton in DI).</summary>
public sealed class FlowProbe
{
    private int _computeRuns, _notifyRuns, _triggerRuns;

    public int ComputeRuns => Volatile.Read(ref _computeRuns);
    public int NotifyRuns => Volatile.Read(ref _notifyRuns);
    public int TriggerRuns => Volatile.Read(ref _triggerRuns);
    public volatile bool ThrowAfterCompute;
    public TaskCompletionSource<string> TriggerFired { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int BumpCompute() => Interlocked.Increment(ref _computeRuns);
    public void BumpNotify() => Interlocked.Increment(ref _notifyRuns);

    public Task RecordTrigger(string correlationId)
    {
        Interlocked.Increment(ref _triggerRuns);
        TriggerFired.TrySetResult(correlationId);
        return Task.CompletedTask;
    }

    public void ResetTriggerSignal()
        => TriggerFired = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
}

public sealed record TestFlowInput(int TenantId);

/// <summary>Local step (memoized) → awaited remote step (progress-aware) → value bag → local step.</summary>
public sealed class TestOnboardingFlow(FlowProbe _probe) : IDurableFlow<TestFlowInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
    {
        var stamp = await flow.StepAsync("compute-stamp", () => Task.FromResult(_probe.BumpCompute() * 100 + input.TenantId));

        if (_probe.ThrowAfterCompute)
            throw new InvalidOperationException("transient failure after compute");

        var result = await flow.AwaitStepAsync<OperationResult>(
            "remote-op",
            trigger: _probe.RecordTrigger,
            until: r => r.Status != OperationStatus.Running,
            timeout: TimeSpan.FromSeconds(10));

        await flow.SetValueAsync("stamp", stamp);
        await flow.SetValueAsync("final-status", result.Status);
        await flow.StepAsync("notify", () =>
        {
            _probe.BumpNotify();
            return Task.CompletedTask;
        });
    }
}

/// <summary>Declares itself terminally failed — must not be retried by the transport.</summary>
public sealed class TestTerminallyFailingFlow : IDurableFlow<TestFlowInput>
{
    public Task ExecuteAsync(IDurableFlowContext flow, TestFlowInput input)
        => throw new DurableFlowFailedException("business rule says no");
}

public class DurableFlowTests
{
    private static ServiceProvider CreateProvider(Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<FlowProbe>();
        services.AddScoped<TestOnboardingFlow>();
        services.AddScoped<TestTerminallyFailingFlow>();
        services.AddAsyncResponse()
            .WithInMemoryChannel(options =>
            {
                options.DefaultTimeout = TimeSpan.FromSeconds(10);
                options.RecoveryStateExpiry = TimeSpan.FromMinutes(5);
            })
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows();
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    [Theory]
    [InlineData(nameof(DurableFlowOptions.StateExpiry), false)]
    [InlineData(nameof(DurableFlowOptions.StateExpiry), true)]
    [InlineData(nameof(DurableFlowOptions.DefaultStepTimeout), false)]
    [InlineData(nameof(DurableFlowOptions.DefaultStepTimeout), true)]
    [InlineData(nameof(DurableFlowOptions.ExecutionLeaseDuration), false)]
    [InlineData(nameof(DurableFlowOptions.ExecutionLeaseDuration), true)]
    [InlineData(nameof(DurableFlowOptions.ExecutionLeaseRenewInterval), false)]
    [InlineData(nameof(DurableFlowOptions.ExecutionLeaseRenewInterval), true)]
    [InlineData(nameof(DurableFlowOptions.ProgressPersistenceInterval), false)]
    public void DurableFlowOptions_InvalidValuesAreRejected(string propertyName, bool beyondCeiling)
    {
        // beyondCeiling exercises each knob's UPPER bound at its actual sink: the persistence
        // bound for "now + value" stamps (StateExpiry, ExecutionLeaseDuration), the .NET timer
        // ceiling for timer-armed knobs (DefaultStepTimeout, ExecutionLeaseRenewInterval).
        // ProgressPersistenceInterval has no upper bound — it only gates elapsed-time
        // comparisons — so its only invalid value is negative.
        var options = new DurableFlowOptions();
        switch (propertyName, beyondCeiling)
        {
            case (nameof(DurableFlowOptions.StateExpiry), false):
                options.StateExpiry = TimeSpan.Zero;
                break;
            case (nameof(DurableFlowOptions.StateExpiry), true):
                options.StateExpiry = TimeSpan.MaxValue;
                break;
            case (nameof(DurableFlowOptions.DefaultStepTimeout), false):
                options.DefaultStepTimeout = TimeSpan.Zero;
                break;
            case (nameof(DurableFlowOptions.DefaultStepTimeout), true):
                options.DefaultStepTimeout = TimeSpan.FromDays(60);
                break;
            case (nameof(DurableFlowOptions.ExecutionLeaseDuration), false):
                options.ExecutionLeaseDuration = TimeSpan.Zero;
                break;
            case (nameof(DurableFlowOptions.ExecutionLeaseDuration), true):
                options.ExecutionLeaseDuration = TimeSpan.FromDays(4000);
                break;
            case (nameof(DurableFlowOptions.ExecutionLeaseRenewInterval), false):
                options.ExecutionLeaseRenewInterval = options.ExecutionLeaseDuration;
                break;
            case (nameof(DurableFlowOptions.ExecutionLeaseRenewInterval), true):
                options.ExecutionLeaseDuration = TimeSpan.FromDays(120);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(60);
                break;
            case (nameof(DurableFlowOptions.ProgressPersistenceInterval), false):
                options.ProgressPersistenceInterval = TimeSpan.FromTicks(-1);
                break;
        }

        var exception = Assert.Throws<InvalidOperationException>(() => FlowStateConcurrency.ValidateOptions(options));

        Assert.Contains(propertyName, exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void DurableFlowOptions_LongLeaseAndProgressIntervalsAreValid()
    {
        // Regression: these were briefly misclassified as timer-backed and a valid 60-day lease
        // failed startup. The lease duration is a persisted "now + lease" deadline (the timers are
        // the renew interval and a capped poll), and the progress interval is compare-only.
        FlowStateConcurrency.ValidateOptions(new DurableFlowOptions
        {
            ExecutionLeaseDuration = TimeSpan.FromDays(60),
            ExecutionLeaseRenewInterval = TimeSpan.FromDays(1),
            ProgressPersistenceInterval = TimeSpan.FromDays(60),
        });

        // The defaults remain valid.
        FlowStateConcurrency.ValidateOptions(new DurableFlowOptions());
    }

    [Fact]
    public void WithInMemoryDurableFlows_ConfiguresCommonOptionsInItsOwnCallback()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows(options =>
            {
                options.StateExpiry = TimeSpan.FromDays(14);
                options.ExecutionLeaseDuration = TimeSpan.FromMinutes(2);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(30);
                options.ProgressPersistenceInterval = TimeSpan.FromSeconds(2);
            });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<DurableFlowOptions>();

        Assert.Same(
            provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<DurableFlowOptions>>().Value,
            options);
        Assert.Equal(TimeSpan.FromDays(14), options.StateExpiry);
        Assert.Equal(TimeSpan.FromMinutes(2), options.ExecutionLeaseDuration);
        Assert.Equal(TimeSpan.FromSeconds(30), options.ExecutionLeaseRenewInterval);
        Assert.Equal(TimeSpan.FromSeconds(2), options.ProgressPersistenceInterval);
    }

    [Fact]
    public async Task Flow_RunsSteps_AwaitsResponse_MemoizesAndSucceeds()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var probe = provider.GetRequiredService<FlowProbe>();

        var flowId = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7));

        // Drive the executor directly (the in-memory worker host is not running in unit tests).
        var run = executor.ExecuteAsync(flowId);
        var correlationId = await probe.TriggerFired.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "halfway" }, correlationId);
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId);
        await run.WaitAsync(TimeSpan.FromSeconds(5));

        var state = await flows.GetStateAsync(flowId);
        Assert.NotNull(state);
        Assert.Equal(FlowRunStatus.Succeeded, state!.Status);
        Assert.True(state.Steps!["compute-stamp"].Completed);
        Assert.True(state.Steps["remote-op"].Completed);
        Assert.Null(state.Steps["remote-op"].PendingCorrelationId);
        Assert.True(state.Steps["notify"].Completed);
        Assert.Equal(1, probe.ComputeRuns);
        Assert.Equal(1, probe.TriggerRuns);
        Assert.Equal(1, probe.NotifyRuns);

        // The memoized step result and the value bag survived in the persisted state.
        Assert.Contains("107", state.Steps["compute-stamp"].ResultJson);
        Assert.Contains("stamp", state.Values!.Keys);
    }

    [Fact]
    public async Task WithDurableFlows_UsesScopedCustomStore()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddScoped<ScopedStoreDependency>();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithDurableFlows<ScopedNullFlowStateStore>();

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        Assert.Null(await flows.GetStateAsync("missing-flow"));
        await executor.ResumeAsync("missing-flow");
    }

    [Fact]
    public async Task StartAsync_SameIdRequiresSameFlowAndSemanticallyIdenticalInput()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        const string flowId = "idempotent-flow";

        Assert.Equal(flowId, await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new(7), flowId));
        Assert.Equal(flowId, await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new(7), flowId));

        // The DEDICATED conflict type (derived from InvalidOperationException for compatibility):
        // deterministic-id racers key the benign "someone else already started it" reading off it,
        // so a plain InvalidOperationException here would be a contract break, not a detail.
        var differentInput = await Assert.ThrowsAsync<DurableFlowIdConflictException>(
            () => flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new(8), flowId));
        Assert.Contains("different flow type or input", differentInput.Message, StringComparison.Ordinal);

        var differentFlow = await Assert.ThrowsAsync<DurableFlowIdConflictException>(
            () => flows.StartAsync<TestTerminallyFailingFlow, TestFlowInput>(new(7), flowId));
        Assert.Contains("different flow type or input", differentFlow.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public async Task StartAsync_ExplicitEmptyFlowIdIsRejected(string flowId)
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();

        await Assert.ThrowsAsync<ArgumentException>(
            () => flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new(7), flowId));
    }

    [Fact]
    public async Task Flow_RetriableFailure_KeepsRunning_AndSecondRunSkipsCompletedSteps()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var probe = provider.GetRequiredService<FlowProbe>();

        probe.ThrowAfterCompute = true;
        var flowId = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7));

        // Retriable exceptions propagate (that's what makes the transport redeliver the run).
        await Assert.ThrowsAsync<InvalidOperationException>(() => executor.ExecuteAsync(flowId));

        var state = await flows.GetStateAsync(flowId);
        Assert.Equal(FlowRunStatus.Running, state!.Status);
        Assert.True(state.Steps!["compute-stamp"].Completed);
        Assert.Contains("transient", state.LastMessage);

        // "Redelivery": run again — the completed step must be skipped (memoized), not re-executed.
        probe.ThrowAfterCompute = false;
        var run = executor.ExecuteAsync(flowId);
        var correlationId = await probe.TriggerFired.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, correlationId);
        await run.WaitAsync(TimeSpan.FromSeconds(5));

        state = await flows.GetStateAsync(flowId);
        Assert.Equal(FlowRunStatus.Succeeded, state!.Status);
        Assert.Equal(1, probe.ComputeRuns);
        Assert.Equal(2, state.Attempts);
    }

    [Fact]
    public async Task Flow_WithPendingBreadcrumb_ReattachesInsteadOfRetriggering()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var store = provider.GetRequiredService<IFlowStateStore>();
        var probe = provider.GetRequiredService<FlowProbe>();

        var flowId = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7));

        // Simulate a previous process that completed the first step, triggered the remote
        // operation, persisted the breadcrumb, and died while awaiting.
        Assert.True(await FlowStateConcurrency.MutateAsync(
            store,
            flowId,
            TimeSpan.FromMinutes(5),
            timeProvider: null,
            state =>
            {
                state.Steps = new Dictionary<string, FlowStepState>(StringComparer.Ordinal)
                {
                    ["compute-stamp"] = new() { Completed = true, ResultJson = "707" },
                    ["remote-op"] = new() { PendingCorrelationId = "pre-baked-cid" }
                };
                return true;
            }));

        var run = executor.ExecuteAsync(flowId);

        // Give the re-attached waiter a moment to register, then answer the ORIGINAL correlation id.
        await Task.Delay(50);
        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "pre-baked-cid");
        await run.WaitAsync(TimeSpan.FromSeconds(5));

        var final = await flows.GetStateAsync(flowId);
        Assert.Equal(FlowRunStatus.Succeeded, final!.Status);
        Assert.Equal(0, probe.TriggerRuns);      // re-attach must NOT re-send the request
        Assert.Equal(0, probe.ComputeRuns);      // completed step skipped
        Assert.Equal(1, probe.NotifyRuns);       // flow continued past the awaited step
    }

    [Fact]
    public async Task Flow_TerminalFailure_MarksFailed_WithoutRethrow_AndBecomesNoOp()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        var flowId = await flows.StartAsync<TestTerminallyFailingFlow, TestFlowInput>(new TestFlowInput(1));

        // DurableFlowFailedException is terminal: no rethrow, so the transport acks the job.
        await executor.ExecuteAsync(flowId);

        var state = await flows.GetStateAsync(flowId);
        Assert.Equal(FlowRunStatus.Failed, state!.Status);
        Assert.Equal("business rule says no", state.LastMessage);

        // Terminal runs are idempotent no-ops for execute and resume alike.
        await executor.ExecuteAsync(flowId);
        await executor.ResumeAsync(flowId);
        Assert.Equal(FlowRunStatus.Failed, (await flows.GetStateAsync(flowId))!.Status);
    }

    [Fact]
    public async Task FailAsync_MarksRunFailed_AndExecuteBecomesNoOp()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var probe = provider.GetRequiredService<FlowProbe>();

        var flowId = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7));

        await executor.FailAsync(flowId, new ApplicationException("remote step failed while nobody was listening"));

        var state = await flows.GetStateAsync(flowId);
        Assert.Equal(FlowRunStatus.Failed, state!.Status);
        Assert.Contains("nobody was listening", state.LastMessage);

        await executor.ExecuteAsync(flowId);
        Assert.Equal(0, probe.ComputeRuns);
    }

    [Fact]
    public async Task RecoverAsync_CheckpointsTerminalPayloadBeforeResuming()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var store = provider.GetRequiredService<IFlowStateStore>();
        var probe = provider.GetRequiredService<FlowProbe>();

        var flowId = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7));
        Assert.True(await FlowStateConcurrency.MutateAsync(
            store,
            flowId,
            TimeSpan.FromMinutes(5),
            timeProvider: null,
            state =>
            {
                state.Steps = new Dictionary<string, FlowStepState>(StringComparer.Ordinal)
                {
                    ["compute-stamp"] = new() { Completed = true, ResultJson = "707" },
                    ["remote-op"] = new() { PendingCorrelationId = "lost-correlation" }
                };
                return true;
            }));

        await executor.RecoverAsync(
            flowId,
            new OperationResult { Status = OperationStatus.Completed, Message = "recovered-result" },
            "lost-correlation");

        var recovered = await store.LoadAsync(flowId);
        var checkpoint = recovered!.Steps!["remote-op"];
        Assert.True(checkpoint.Completed);
        Assert.Null(checkpoint.PendingCorrelationId);
        Assert.Contains("recovered-result", checkpoint.ResultJson);

        await executor.ExecuteAsync(flowId).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync(flowId))!.Status);
        Assert.Equal(0, probe.TriggerRuns);
        Assert.Equal(1, probe.NotifyRuns);
    }

    [Fact]
    public async Task AwaitStep_CancellationCancelsTheActualResponseWait()
    {
        var response = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = new Mock<IAsyncResponseWaiter<OperationResult>>();
        waiter.SetupGet(instance => instance.ResponseTask).Returns(response.Task);
        waiter.Setup(instance => instance.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var subscriber = new Mock<IAsyncResponseSubscriber>();
        subscriber.Setup(instance => instance.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(waiter.Object);

        var state = new FlowState { FlowId = "cancel-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            subscriber.Object,
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.AwaitStepAsync<OperationResult>(
            "remote",
            _ => Task.CompletedTask,
            timeout: TimeSpan.FromMinutes(1),
            cancellationToken: cancellation.Token));

        // Cancellation is not a step verdict: the remote operation is still in flight, so the
        // breadcrumb survives and the redelivered execution re-attaches instead of re-sending.
        Assert.False(state.Steps!["remote"].Faulted);
        Assert.NotNull(state.Steps!["remote"].PendingCorrelationId);
        // At least once, not exactly once: the cancellation catch disposes to SETTLE the handoff
        // before deciding, and the finally disposes again — a no-op behind the channels'
        // cleanup-once latch. Idempotent disposal is the contract, not a single call.
        waiter.Verify(instance => instance.DisposeAsync(), Times.AtLeastOnce);
    }

    [Fact]
    public async Task AwaitStep_CancellationDuringCompletionSave_StillCheckpointsTheReceivedResponse()
    {
        // The completion checkpoint runs with CancellationToken.None: once the response is
        // claimed from the channel it exists nowhere else, so a token firing mid-save must not
        // leave `pending` set with the response already consumed — the redelivered execution
        // would re-attach to a correlation id nothing can answer.
        using var cancellation = new CancellationTokenSource();
        var store = new CancelOnNthUpdateStore(cancellation, 2);
        var state = new FlowState { FlowId = "cancel-mid-save-flow" };
        await using var lease = await CreateLeaseAsync(store, state);

        var completed = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        completed.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            SubscriberReturning(completed.Task, []),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        var result = await context.AwaitStepAsync<OperationResult>(
            "external-step",
            _ => Task.CompletedTask,
            cancellationToken: cancellation.Token);

        Assert.Equal(OperationStatus.Completed, result.Status);
        Assert.True(cancellation.IsCancellationRequested);
        var step = state.Steps!["external-step"];
        Assert.True(step.Completed);
        Assert.Null(step.PendingCorrelationId);
        Assert.False(step.Faulted);

        // The in-memory state is necessary but not sufficient — assert the PERSISTED ledger too,
        // since that is what a redelivered execution actually reloads.
        var persisted = await store.LoadAsync("cancel-mid-save-flow");
        Assert.NotNull(persisted);
        var persistedStep = persisted!.Steps!["external-step"];
        Assert.True(persistedStep.Completed);
        Assert.Null(persistedStep.PendingCorrelationId);
    }

    [Fact]
    public async Task LocalStep_CancellationDuringCompletionSave_StillCheckpointsTheSideEffect()
    {
        // Regression: StepAsync persisted its completion checkpoint under the CALLER's token —
        // the awaited-step path deliberately uses CancellationToken.None for the same reason. A
        // token firing after the step body had run (money moved) lost the checkpoint, so the
        // redelivered execution re-ran the side effect, and the store's cancellation tripped
        // MarkLost on a lease whose row was intact. A local step's FIRST store update is the
        // completion save (no breadcrumb precedes it), so ordinal 1 cancels mid-save.
        using var cancellation = new CancellationTokenSource();
        var store = new CancelOnNthUpdateStore(cancellation, 1);
        var state = new FlowState { FlowId = "local-cancel-mid-save-flow" };
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            Mock.Of<IAsyncResponseSubscriber>(),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        var sideEffects = 0;
        var result = await context.StepAsync(
            "charge",
            () =>
            {
                sideEffects++;
                return Task.FromResult(42);
            },
            cancellation.Token);

        Assert.Equal(42, result);
        Assert.Equal(1, sideEffects);
        Assert.True(cancellation.IsCancellationRequested);
        Assert.True(state.Steps!["charge"].Completed);
        // The PERSISTED ledger is what a redelivered execution reloads.
        var persisted = await store.LoadAsync("local-cancel-mid-save-flow");
        Assert.True(persisted!.Steps!["charge"].Completed);
        // And the fence was never marked lost: the row is intact and still this run's.
        lease.ThrowIfLost();
    }

    [Theory]
    [InlineData("value")]
    [InlineData("progress")]
    [InlineData("await")]
    public async Task ACallerCancelledSave_IsACancellation_NotALostLease(string call)
    {
        // Fixpoint r1 (S1#14): the round-32 rule (a caller's token never marks the lease lost)
        // covered step completions only. SetValueAsync, ReportProgressAsync and an awaited step's
        // breadcrumb still saved under the caller's token, and the store's cancellation tripped
        // MarkLost on a lease whose row was intact: every later context call then failed with
        // "lost its execution lease", and an awaited step's fault checkpoint replaced the
        // cancellation with that misdiagnosis.
        var store = new InMemoryFlowStateStore();
        var state = new FlowState { FlowId = $"caller-cancelled-{call}" };
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions { ProgressPersistenceInterval = TimeSpan.Zero },
            SubscriberReturning(new TaskCompletionSource<OperationResult>().Task, []),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        Func<Task> cancelledCall = call switch
        {
            "value" => () => context.SetValueAsync("key", 1, cancelled.Token),
            "progress" => () => context.ReportProgressAsync("working", cancelled.Token),
            _ => () => context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, cancellationToken: cancelled.Token)
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(cancelledCall);

        Assert.False(lease.IsLost);
        // The execution carries on under its intact lease.
        Assert.Equal(7, await context.StepAsync("after", () => Task.FromResult(7)));
        Assert.True((await store.LoadAsync(state.FlowId!))!.Steps!["after"].Completed);
    }

    [Theory]
    [InlineData("value")]
    [InlineData("progress")]
    [InlineData("await")]
    public async Task ACheckpointCancelledMidCommand_ReportedAsTheDriversOwnException_IsACancellation_NotALostLease(string call)
    {
        // Fixpoint r2 (S10#1): round 43 recognised a caller-cancelled save by the exception's TYPE.
        // SqlClient and ODP.NET report a cancellation that interrupts a running command as their own
        // exception ("Operation cancelled by user", ORA-01013) — only one raised before the command
        // ran is an OperationCanceledException — so on SQL Server and Oracle (and EF Core over them)
        // such a save still marked the lease lost, and every later context call failed as a
        // misdiagnosed takeover. The caller's TOKEN decides now.
        using var caller = new CancellationTokenSource();
        var store = new CancelMidWriteStore(caller, commit: false, () => new InvalidOperationException("Operation cancelled by user."));
        var state = new FlowState { FlowId = $"cancelled-mid-command-{call}" };
        await using var lease = await CreateLeaseAsync(store, state);
        var context = ContextOver(store, state, lease);

        Func<Task> cancelledCall = call switch
        {
            "value" => () => context.SetValueAsync("key", 1, caller.Token),
            "progress" => () => context.ReportProgressAsync("working", caller.Token),
            _ => () => context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, cancellationToken: caller.Token)
        };

        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(cancelledCall);
        Assert.Equal("Operation cancelled by user.", cancelled.InnerException?.Message);
        Assert.False(lease.IsLost);
        Assert.Equal(7, await context.StepAsync("after", () => Task.FromResult(7)));
        Assert.True((await store.LoadAsync(state.FlowId!))!.Steps!["after"].Completed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACheckpointCancelledMidWrite_IsSettledBeforeTheNextStepBodyRuns(bool committed)
    {
        // Fixpoint r2 (S1#5): since round 43 a caller-cancelled checkpoint no longer marks the lease
        // lost — but it was taken as NOT written. Had it committed (the cancellation reaching the
        // server after the write: an attention behind the autocommit UPDATE, an HTTP request the
        // store already held), flow code that caught the cancellation carried on, the next step's
        // side effect ran, and only then did its checkpoint's compare-and-swap fail — blaming "a
        // recovery, failure signal, or operator status change" — so the redelivery ran the side
        // effect again. The outcome is now unknown until one current read settles it, BEFORE the
        // next step body: our own write is adopted, anyone else's abandons the execution first.
        using var caller = new CancellationTokenSource();
        var store = new CancelMidWriteStore(caller, commit: committed, () => new OperationCanceledException(caller.Token));
        var state = new FlowState { FlowId = $"cancelled-mid-write-{committed}" };
        await using var lease = await CreateLeaseAsync(store, state);
        var context = ContextOver(store, state, lease);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.SetValueAsync("key", 1, caller.Token));
        if (!committed)
        {
            // The write did not land, and a lease-less writer (an operator, say) took the revision it expected.
            Assert.True(await FlowStateConcurrency.MutateAsync(store, state.FlowId!, TimeSpan.FromMinutes(5), timeProvider: null, ledger =>
            {
                ledger.LastMessage = "Touched by an operator.";
                return true;
            }));
        }

        var sideEffects = 0;
        var charge = context.StepAsync("charge", () =>
        {
            sideEffects++;
            return Task.FromResult(7);
        });

        if (committed)
        {
            Assert.Equal(7, await charge);
            Assert.Equal(1, sideEffects);
            Assert.False(lease.IsLost);
            var persisted = (await store.LoadAsync(state.FlowId!))!;
            Assert.True(persisted.Steps!["charge"].Completed);
            Assert.Equal("1", persisted.Values!["key"]);
        }
        else
        {
            var abandoned = await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => charge);
            Assert.Contains("cancelled mid-write", abandoned.Message, StringComparison.Ordinal);
            Assert.Equal(0, sideEffects);
            Assert.True(lease.IsLost);
        }
    }

    [Fact]
    public async Task ACheckpointWhoseSettleReadFails_MarksTheLeaseLost_SoNoFailurePathSavePersistsTheTerminalStatus()
    {
        // Pre-commit r2 (A3): every checkpoint that throws marks the lease lost, so the executor
        // takes its lost-lease path and writes nothing more. The settle read a caller-cancelled
        // checkpoint leaves for the next one was the exception: when THAT read failed, the lease
        // stayed live — flow code had caught the cancellation and returned, the executor's
        // Succeeded save failed in the settle read, and its generic catch saved again with the
        // store error as the message: that save settled on a retry and persisted Succeeded with an
        // error, as a failed attempt no parent was ever told about.
        using var caller = new CancellationTokenSource();
        var store = new SettleReadFailsOnceStore(caller);
        var state = new FlowState { FlowId = "settle-read-fails" };
        await using var lease = await CreateLeaseAsync(store, state);
        var context = ContextOver(store, state, lease);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.SetValueAsync("key", 1, caller.Token));
        Assert.False(lease.IsLost);

        state.Status = FlowRunStatus.Succeeded;
        state.LastMessage = "Flow completed.";
        var failed = await Assert.ThrowsAsync<InvalidOperationException>(() => lease.SaveAsync(state, TimeSpan.FromMinutes(5)));
        Assert.True(lease.IsLost);
        Assert.Equal(1, store.CurrentLoads);

        // The executor's failure-path save after it is refused before it can settle and write.
        state.LastMessage = failed.Message;
        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => lease.SaveAsync(state, TimeSpan.FromMinutes(5), cause: failed));
        Assert.Equal(1, store.CurrentLoads);
        var persisted = (await store.LoadAsync(state.FlowId!))!;
        Assert.Equal(FlowRunStatus.Running, persisted.Status);
        Assert.NotEqual(failed.Message, persisted.LastMessage);
    }

    [Fact]
    public async Task ASettleReadThatNeverAnswers_IsCancelledWhenTheLeaseIsLost()
    {
        // Pre-commit r2 (A-res): the settle read ran on CancellationToken.None, so a wedged store
        // pinned the checkpoint — and the step behind it — past the moment the lease was lost,
        // when nothing on this execution's account may run any more. It runs on the lease's token.
        var clock = new AsyncResponse.Testing.VirtualTimeProvider();
        using var caller = new CancellationTokenSource();
        var store = new WedgedSettleReadStore(caller);
        var state = new FlowState { FlowId = "settle-read-wedged" };
        Assert.True(await store.TryCreateAsync(state.FlowId!, state, TimeSpan.FromMinutes(5)));
        await using var lease = Assert.IsType<FlowExecutionLease>(await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
            store, state.FlowId!, new DurableFlowOptions(), NullLogger.Instance, clock));
        var context = ContextOver(store, state, lease);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.SetValueAsync("key", 1, caller.Token));

        var save = lease.SaveAsync(state, TimeSpan.FromMinutes(5));
        await store.SettleReadEntered.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.False(save.IsCompleted);

        // The first renewal is refused: the lease is lost, and the read waiting on it lets go.
        clock.Advance(new DurableFlowOptions().ExecutionLeaseRenewInterval);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => save.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.True(lease.IsLost);
    }

    /// <summary>
    /// The first value checkpoint is cancelled by its caller mid-write; the current read that
    /// settles it then waits until its token fires, and every lease renewal is refused.
    /// </summary>
    private sealed class WedgedSettleReadStore(CancellationTokenSource caller)
        : DurableFlowContextTestSupport.DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        private readonly TaskCompletionSource _settleReadEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _cancelledWrites;

        public Task SettleReadEntered => _settleReadEntered.Task;

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (state.Values?.ContainsKey("key") != true || Interlocked.Increment(ref _cancelledWrites) != 1)
                return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

            await caller.CancelAsync();
            throw new OperationCanceledException(caller.Token);
        }

        public override async Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            _settleReadEntered.TrySetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new InvalidOperationException("Unreachable.");
        }

        public override Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromResult(false);
    }

    /// <summary>
    /// The first checkpoint that records a value is cancelled by its caller mid-write, after the
    /// write landed; the first current read that settles it then fails.
    /// </summary>
    private sealed class SettleReadFailsOnceStore(CancellationTokenSource caller)
        : DurableFlowContextTestSupport.DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        private int _cancelledWrites;
        private int _currentLoads;

        public int CurrentLoads => Volatile.Read(ref _currentLoads);

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (state.Values?.ContainsKey("key") != true || Interlocked.Increment(ref _cancelledWrites) != 1)
                return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

            Assert.True(await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, CancellationToken.None));
            await caller.CancelAsync();
            throw new OperationCanceledException(caller.Token);
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
            => Interlocked.Increment(ref _currentLoads) == 1
                ? Task.FromException<FlowState?>(new InvalidOperationException("The settle read failed.")) // no outage, which would be repeated
                : base.LoadCurrentAsync(flowId, cancellationToken);
    }

    private static DurableFlowContext ContextOver(IFlowStateStore store, FlowState state, FlowExecutionLease lease)
        => new(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions { ProgressPersistenceInterval = TimeSpan.Zero },
            SubscriberReturning(new TaskCompletionSource<OperationResult>().Task, []),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

    /// <summary>
    /// The first state update cancels the caller's token mid-write, then fails the way the driver
    /// reports it — after applying the write when <c>commit</c> is set, as a server does that got
    /// the request before the cancellation.
    /// </summary>
    private sealed class CancelMidWriteStore(CancellationTokenSource caller, bool commit, Func<Exception> failWith)
        : DurableFlowContextTestSupport.DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        private int _updates;

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _updates) != 1)
                return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

            if (commit)
                Assert.True(await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, CancellationToken.None));
            await caller.CancelAsync();
            throw failWith();
        }
    }

    [Fact]
    public async Task AwaitStep_ResponseWinningTheDisposalSettlement_IsCheckpointedNotStranded()
    {
        // The race a point-in-time check missed: cancellation throws, the completed-successfully
        // check would see a pending task, and the response lands DURING disposal. With
        // settle-then-decide, the mock's DisposeAsync completing the task (delivery winning the
        // settlement) must yield the response and a completed ledger — never a preserved
        // breadcrumb for a consumed correlation id.
        var response = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = new Mock<IAsyncResponseWaiter<OperationResult>>();
        waiter.SetupGet(instance => instance.ResponseTask).Returns(response.Task);
        waiter.Setup(instance => instance.DisposeAsync()).Returns(() =>
        {
            response.TrySetResult(new OperationResult { Status = OperationStatus.Completed });
            return ValueTask.CompletedTask;
        });
        var subscriber = new Mock<IAsyncResponseSubscriber>();
        subscriber.Setup(instance => instance.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(waiter.Object);

        using var cancellation = new CancellationTokenSource();
        var state = new FlowState { FlowId = "settlement-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            subscriber.Object,
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        // Cancel inside the trigger — after the breadcrumb save, before the wait — so the wait
        // throws deterministically while the response task is still pending.
        var result = await context.AwaitStepAsync<OperationResult>(
            "external-step",
            _ =>
            {
                cancellation.Cancel();
                return Task.CompletedTask;
            },
            cancellationToken: cancellation.Token);

        Assert.Equal(OperationStatus.Completed, result.Status);
        var persisted = await store.LoadAsync("settlement-flow");
        Assert.NotNull(persisted);
        var step = persisted!.Steps!["external-step"];
        Assert.True(step.Completed);
        Assert.Null(step.PendingCorrelationId);
        // Cleared centrally on every settlement path (the FlowState contract): this
        // response-winning settlement used to leave the declared-type breadcrumb stale.
        Assert.Null(step.PendingPayloadTypeFullName);
    }

    [Fact]
    public async Task AwaitStep_CancellationTearingTheBreadcrumbSave_EndsInAFreshRestart()
    {
        // The one interleave a since-deleted 200-iteration scheduler lottery kept surfacing, now
        // pinned deterministically (the other two legal outcomes of cancellation-vs-response have
        // their own deterministic facts above): the token fires INSIDE the breadcrumb write
        // itself. The trigger never ran — nothing was sent — so the redelivered execution starting
        // the step FRESH is contract-correct, and nothing may be persisted that would make it
        // re-attach instead. The caller's cancellation is surfaced as itself and leaves the lease
        // intact (fixpoint r1, S1#14): it used to be read as a lost lease. Whether the store
        // applied the torn write stays unknowable — had it, the fault checkpoint's
        // compare-and-swap is refused and diagnoses it, exactly as a lost lease used to.
        using var cancellation = new CancellationTokenSource();
        var store = new CancelOnNthUpdateStore(cancellation, 1);
        var state = new FlowState { FlowId = "torn-breadcrumb-flow" };
        await using var lease = await CreateLeaseAsync(store, state);

        var response = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = new Mock<IAsyncResponseWaiter<OperationResult>>();
        waiter.SetupGet(instance => instance.ResponseTask).Returns(response.Task);
        waiter.Setup(instance => instance.DisposeAsync()).Returns(() =>
        {
            response.TrySetCanceled();
            return ValueTask.CompletedTask;
        });
        var subscriber = new Mock<IAsyncResponseSubscriber>();
        subscriber.Setup(instance => instance.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(waiter.Object);

        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            subscriber.Object,
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        var triggerRan = false;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.AwaitStepAsync<OperationResult>(
            "torn-step",
            _ =>
            {
                triggerRan = true;
                return Task.CompletedTask;
            },
            cancellationToken: cancellation.Token));

        // The breadcrumb save precedes the send, so the torn write cannot have double-sent.
        Assert.False(triggerRan);
        Assert.False(lease.IsLost);

        // Fresh-restart shape: no live breadcrumb to re-attach to — the step is recorded as
        // faulted, which makes the next execution mint a fresh correlation id.
        var persisted = await store.LoadAsync("torn-breadcrumb-flow");
        Assert.NotNull(persisted);
        Assert.True(
            persisted!.Steps is null
            || !persisted.Steps.TryGetValue("torn-step", out var torn)
            || torn.Faulted || torn.PendingCorrelationId is null);
    }


    /// <summary>
    /// Cancels the provided source when the Nth state update starts, then honours whatever token
    /// that update carries. Update #1 is the breadcrumb save (it carries the caller's token, so
    /// ordinal 1 tears the breadcrumb write itself); update #2 is the completion save (it runs
    /// under <see cref="CancellationToken.None"/>, so ordinal 2 proves the completion checkpoint
    /// is uninterruptible). Lease operations pass through untouched.
    /// </summary>
    private sealed class CancelOnNthUpdateStore(CancellationTokenSource _cancellation, int _updateOrdinal) : IFlowStateStore
    {
        private readonly InMemoryFlowStateStore _inner = new();
        private int _updates;

        public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => _inner.TryCreateAsync(flowId, state, ttl, cancellationToken);

        public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => _inner.LoadAsync(flowId, cancellationToken);

        public Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _updates) == _updateOrdinal)
            {
                _cancellation.Cancel();
                cancellationToken.ThrowIfCancellationRequested();
            }

            return _inner.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }

        public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _inner.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _inner.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => _inner.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

        public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
            => _inner.TryDeleteAsync(flowId, cancellationToken);
    }

    [Fact]
    public async Task AwaitStep_TriggerThrowsCancellation_FaultsTheStepForFreshRestart()
    {
        // An HttpClient timeout inside the trigger surfaces as TaskCanceledException. The request
        // may never have left the process, so this must NOT preserve the re-attach breadcrumb —
        // redelivery would park the run on a correlation id nobody answers until the step timeout.
        var pendingWait = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var state = new FlowState { FlowId = "trigger-cancel-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            SubscriberReturning(pendingWait.Task, []),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.AwaitStepAsync<OperationResult>(
            "external-step",
            _ => throw new TaskCanceledException("simulated HttpClient timeout")));

        Assert.True(state.Steps!["external-step"].Faulted);
    }

    [Fact]
    public async Task AwaitStep_ResponseWaitFaultedWithCancellation_FaultsTheStepForFreshRestart()
    {
        // A wait that FAULTED with a cancellation (e.g. a throwing Until predicate) consumed its
        // message; re-attaching to that correlation id could never complete. Restart fresh.
        var faultedWait = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        faultedWait.TrySetException(new OperationCanceledException("predicate threw"));
        var state = new FlowState { FlowId = "faulted-wait-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            SubscriberReturning(faultedWait.Task, []),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.AwaitStepAsync<OperationResult>(
            "external-step",
            _ => Task.CompletedTask));

        Assert.True(state.Steps!["external-step"].Faulted);
    }

    [Fact]
    public async Task AwaitStep_WaiterCanceledByShutdown_ReattachesOnRedeliveryWithoutResending()
    {
        // Execution 1: the channel is disposed at host shutdown, which cancels the in-flight
        // waiter's ResponseTask. The step must NOT be marked faulted — the trigger already ran.
        var canceledWait = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        canceledWait.TrySetCanceled();
        var requestedCorrelationIds = new List<string>();
        var triggeredCorrelationIds = new List<string>();

        var state = new FlowState { FlowId = "shutdown-flow" };
        var store = new InMemoryFlowStateStore();

        await using (var lease = await CreateLeaseAsync(store, state))
        {
            var context = new DurableFlowContext(
                state,
                store,
                Mock.Of<IAsyncResponseBuilder>(),
                new AsyncResponseContextPropagation([]),
                new DurableFlowOptions(),
                SubscriberReturning(canceledWait.Task, requestedCorrelationIds),
                recoverableSubscriber: null,
                NullLogger.Instance,
                lease);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => context.AwaitStepAsync<OperationResult>(
                "external-step",
                correlationId => { triggeredCorrelationIds.Add(correlationId); return Task.CompletedTask; }));
        }

        var step = state.Steps!["external-step"];
        Assert.False(step.Faulted);
        Assert.NotNull(step.PendingCorrelationId);

        // Execution 2 (redelivery after restart): re-attaches to the SAME correlation id and does
        // not run the trigger again — no duplicate remote request.
        var completedWait = new TaskCompletionSource<OperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        completedWait.TrySetResult(new OperationResult { Status = OperationStatus.Completed });

        await using (var lease = await AcquireExistingLeaseAsync(store, state))
        {
            var context = new DurableFlowContext(
                state,
                store,
                Mock.Of<IAsyncResponseBuilder>(),
                new AsyncResponseContextPropagation([]),
                new DurableFlowOptions(),
                SubscriberReturning(completedWait.Task, requestedCorrelationIds),
                recoverableSubscriber: null,
                NullLogger.Instance,
                lease);

            var result = await context.AwaitStepAsync<OperationResult>(
                "external-step",
                correlationId => { triggeredCorrelationIds.Add(correlationId); return Task.CompletedTask; });

            Assert.Equal(OperationStatus.Completed, result.Status);
        }

        var triggered = Assert.Single(triggeredCorrelationIds);
        Assert.Equal(2, requestedCorrelationIds.Count);
        Assert.Equal(triggered, requestedCorrelationIds[0]);
        Assert.Equal(triggered, requestedCorrelationIds[1]);
    }

    private static IAsyncResponseSubscriber SubscriberReturning(
        Task<OperationResult> responseTask,
        List<string> requestedCorrelationIds)
    {
        var waiter = new Mock<IAsyncResponseWaiter<OperationResult>>();
        waiter.SetupGet(instance => instance.ResponseTask).Returns(responseTask);
        waiter.Setup(instance => instance.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var subscriber = new Mock<IAsyncResponseSubscriber>();
        subscriber.Setup(instance => instance.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .Callback<string, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (correlationId, _, _) => requestedCorrelationIds.Add(correlationId))
            .ReturnsAsync(waiter.Object);
        return subscriber.Object;
    }

    /// <summary>Re-acquires a lease on an existing ledger (the state already exists in the store).</summary>
    private static async Task<FlowExecutionLease> AcquireExistingLeaseAsync(IFlowStateStore store, FlowState state)
    {
        var lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
            store,
            state.FlowId!,
            new DurableFlowOptions(),
            NullLogger.Instance);
        return Assert.IsType<FlowExecutionLease>(lease);
    }

    [Fact]
    public async Task ReportProgress_CoalescesPersistence_IntoTheNextCheckpoint_NotAFlushTheOutcomeOverwrites()
    {
        // The body's end used to flush a throttled report with a whole-ledger write, which the
        // executor's terminal save (Status + its own LastMessage) overwrote the next moment — one
        // wasted store write per run (fixpoint r1, GS1#7). The coalesced value rides the next
        // checkpoint instead.
        var state = new FlowState { FlowId = "progress-flow" };
        var store = new RecordingFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions { ProgressPersistenceInterval = TimeSpan.FromHours(1) },
            Mock.Of<IAsyncResponseSubscriber>(),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        await context.ReportProgressAsync("one");
        await context.ReportProgressAsync("two");
        await context.ReportProgressAsync("three");
        await context.FlushProgressAsync();

        Assert.Equal(["one"], store.PersistedMessages);

        await context.SetValueAsync("key", 1);
        Assert.Equal(["one", "three"], store.PersistedMessages);
    }

    [Fact]
    public async Task StepsRunInParallelInsideAStepBody_AreRefused_WhileSequentialNestingAtAnyDepthStillWorks()
    {
        // Fixpoint r1 (GS1#6): being inside SOME running step used to admit a call as "nested",
        // so Task.WhenAll over two context calls inside one step's body let both run concurrently
        // — interleaving one ledger and one revision counter, the very race the guard exists for.
        var state = new FlowState { FlowId = "parallel-in-a-step" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);
        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            Mock.Of<IAsyncResponseSubscriber>(),
            recoverableSubscriber: null,
            NullLogger.Instance,
            lease);

        Exception? second = null;
        var ranB = false;
        await context.StepAsync("outer", async () =>
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var a = context.StepAsync("inner-a", async () => await gate.Task);
            second = await Record.ExceptionAsync(() => context.StepAsync("inner-b", () =>
            {
                ranB = true;
                return Task.CompletedTask;
            }));
            gate.SetResult();
            await a;
        });

        var refused = Assert.IsType<InvalidOperationException>(second);
        Assert.Contains("while another step", refused.Message, StringComparison.Ordinal);
        Assert.False(ranB);

        // Sequential nesting stays allowed at any depth, and so do sequential siblings inside a body.
        await context.StepAsync("level-1", async () =>
        {
            await context.StepAsync("level-2", async () =>
            {
                await context.StepAsync("level-3a", () => Task.CompletedTask);
                await context.StepAsync("level-3b", () => Task.CompletedTask);
            });
            await context.StepAsync("level-2b", () => Task.CompletedTask);
        });
        await context.StepAsync("after", () => Task.CompletedTask);

        var persisted = (await store.LoadAsync(state.FlowId!))!.Steps!;
        Assert.All(new[] { "outer", "inner-a", "level-1", "level-2", "level-3a", "level-3b", "level-2b", "after" },
            step => Assert.True(persisted[step].Completed, step));
        Assert.False(persisted.ContainsKey("inner-b"));
    }

    [Fact]
    public async Task StartAsync_WithExistingFlowId_IsIdempotent()
    {
        await using var provider = CreateProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();

        var first = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7), flowId: "run-42");
        var created = (await flows.GetStateAsync("run-42"))!.CreatedAtUtc;

        var second = await flows.StartAsync<TestOnboardingFlow, TestFlowInput>(new TestFlowInput(7), flowId: "run-42");

        Assert.Equal("run-42", first);
        Assert.Equal("run-42", second);
        var state = await flows.GetStateAsync("run-42");
        Assert.Equal(created, state!.CreatedAtUtc);
        Assert.Contains("7", state.InputJson);   // an idempotent retry never overwrites the ledger
    }

    [Fact]
    public async Task AwaitStep_WithRecoverableChannel_RegistersExecutorCallbacks()
    {
        ReflectionCallDto? resume = null, failure = null;
        var waiter = new Mock<IAsyncResponseWaiter<OperationResult>>();
        waiter.SetupGet(w => w.ResponseTask).Returns(Task.FromResult(new OperationResult { Status = OperationStatus.Completed }));
        waiter.Setup(w => w.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var recoverable = new Mock<IRecoverableAsyncResponseSubscriber>();
        recoverable
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, r, f, _, _) => { resume = r; failure = f; })
            .ReturnsAsync(waiter.Object);

        var state = new FlowState { FlowId = "flow-x" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);

        var context = new DurableFlowContext(
            state,
            store,
            Mock.Of<IAsyncResponseBuilder>(),
            new AsyncResponseContextPropagation([]),
            new DurableFlowOptions(),
            Mock.Of<IAsyncResponseSubscriber>(),
            recoverable.Object,
            NullLogger.Instance,
            lease);

        var result = await context.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);

        Assert.Equal(OperationStatus.Completed, result.Status);
        Assert.NotNull(resume);
        Assert.Equal(typeof(IDurableFlowExecutor).FullName, resume!.ServiceInterfaceFullName);
        Assert.Equal(nameof(IDurableFlowExecutor.RecoverAsync), resume.MethodName);
        Assert.Collection(
            resume.Params,
            parameter => Assert.Equal("flow-x", parameter.Value?.ToString()),
            parameter => Assert.Equal(PlaceholderType.Payload, parameter.Placeholder),
            parameter => Assert.Equal(PlaceholderType.CorrelationId, parameter.Placeholder));
        Assert.NotNull(failure);
        Assert.Equal(typeof(IDurableFlowExecutor).FullName, failure!.ServiceInterfaceFullName);
        Assert.Equal(nameof(IDurableFlowExecutor.FailAsync), failure.MethodName);
    }

    [Fact]
    public async Task FlowExecutorCallbacks_AreAuthorizedByDefault_WithAnOtherwiseEmptyAllowlist()
    {
        // The allowlist admits the executor by default (AllowDurableFlowExecutor = true), so users
        // never have to allowlist a library-internal type to keep flow recovery working. A CUSTOM
        // authorizer gets no such implicit entry — that contract is pinned in
        // CallbackAuthorizationTests.CustomAuthorizer_GatesDurableFlowExecutorTargets.
        await using var provider = CreateProvider(services => services.AddSingleton(
            new AsyncResponseCallbackAllowList().Build()));

        Expression<Func<IDurableFlowExecutor, Task>> resume = executor => executor.ResumeAsync("missing-flow");
        var dto = CallbackExpressionConverter.ToReflectionCall(resume);
        var invocation = ReflectionExtensions.ResolveCallback(dto, payload: null, exception: null, correlationId: "missing-flow");
        await provider.InvokeAsync(invocation); // no-op for an unknown flow, but must not be blocked

        // Control: any other target is still subject to the allowlist.
        Expression<Func<FlowProbe, Task>> other = probe => probe.RecordTrigger("x");
        var otherDto = CallbackExpressionConverter.ToReflectionCall(other);
        var otherInvocation = ReflectionExtensions.ResolveCallback(otherDto, payload: null, exception: null, correlationId: "x");
        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => provider.InvokeAsync(otherInvocation));
    }

    private sealed class ScopedStoreDependency;

    private sealed class ScopedNullFlowStateStore : IFlowStateStore
    {
        public ScopedNullFlowStateStore(ScopedStoreDependency dependency)
            => ArgumentNullException.ThrowIfNull(dependency);

        public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => Task.FromResult(false);

        public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => Task.FromResult<FlowState?>(null);

        public Task<bool> TryUpdateAsync(
            string flowId,
            FlowState state,
            long expectedRevision,
            TimeSpan ttl,
            string? leaseId = null,
            CancellationToken cancellationToken = default)
            => Task.FromResult(false);

        public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromResult(false);

        public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => Task.FromResult(false);

        public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
            => Task.FromResult(false);
    }

    private static async Task<FlowExecutionLease> CreateLeaseAsync(IFlowStateStore store, FlowState state)
    {
        Assert.True(await store.TryCreateAsync(state.FlowId!, state, TimeSpan.FromMinutes(5)));
        var lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
            store,
            state.FlowId!,
            new DurableFlowOptions(),
            NullLogger.Instance);
        return Assert.IsType<FlowExecutionLease>(lease);
    }

    [Fact]
    public void StateExpiryDefault_ComfortablyExceedsTheDefaultStepTimeoutChain()
    {
        // The default step-timeout chain (DefaultStepTimeout -> channel DefaultTimeout ->
        // RecoveryStateExpiry) bottoms out at 7 days. The ledger TTL must not tie it: equal
        // defaults let a step that silently waits out the full timeout race its own state expiry,
        // and a TTL win makes the run unrecoverable.
        var flowDefaults = new DurableFlowOptions();
        var channelDefaults = new PlainChannelOptions();

        Assert.Equal(TimeSpan.FromDays(14), flowDefaults.StateExpiry);
        Assert.Null(flowDefaults.DefaultStepTimeout);
        Assert.Null(channelDefaults.DefaultTimeout);
        Assert.True(flowDefaults.StateExpiry >= channelDefaults.RecoveryStateExpiry * 2);
    }

    private sealed class PlainChannelOptions : AsyncResponseChannelOptions;

    [Fact]
    public async Task LeaseSave_AfterLedgerDeleted_ReportsStateGone()
    {
        var state = new FlowState { FlowId = "gone-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);

        Assert.True(await store.TryDeleteAsync("gone-flow"));

        var ex = await Assert.ThrowsAsync<DurableFlowLeaseLostException>(
            () => lease.SaveAsync(state, TimeSpan.FromMinutes(5)));

        Assert.Contains("gone", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("lost its execution lease", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task LeaseSave_RejectedByConcurrentWrite_ReportsRevisionConflictWithCause()
    {
        // A rejected checkpoint used to be reported unconditionally as "lost its execution lease";
        // a revision conflict from a lease-bypassing writer (RecoverAsync, FailAsync, operator
        // parking) must be diagnosed as such, with the failure that triggered the save attached.
        var state = new FlowState { FlowId = "conflict-flow" };
        var store = new InMemoryFlowStateStore();
        await using var lease = await CreateLeaseAsync(store, state);

        var concurrent = await store.LoadAsync("conflict-flow");
        Assert.NotNull(concurrent);
        var concurrentRevision = concurrent.Revision;
        concurrent.Revision = concurrentRevision + 1;
        Assert.True(await store.TryUpdateAsync("conflict-flow", concurrent, concurrentRevision, TimeSpan.FromMinutes(5)));

        var cause = new TimeoutException("step wait failed");
        var ex = await Assert.ThrowsAsync<DurableFlowLeaseLostException>(
            () => lease.SaveAsync(state, TimeSpan.FromMinutes(5), cause: cause));

        Assert.Contains("concurrent write advanced the ledger", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("lost its execution lease", ex.Message, StringComparison.Ordinal);
        Assert.Same(cause, ex.InnerException);
        Assert.True(lease.LostToken.IsCancellationRequested);
    }

    private sealed class RecordingFlowStateStore : IFlowStateStore
    {
        private readonly InMemoryFlowStateStore _inner = new();

        public List<string?> PersistedMessages { get; } = [];

        public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => _inner.TryCreateAsync(flowId, state, ttl, cancellationToken);

        public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => _inner.LoadAsync(flowId, cancellationToken);

        public async Task<bool> TryUpdateAsync(
            string flowId,
            FlowState state,
            long expectedRevision,
            TimeSpan ttl,
            string? leaseId = null,
            CancellationToken cancellationToken = default)
        {
            var message = state.LastMessage;
            var updated = await _inner.TryUpdateAsync(
                flowId,
                state,
                expectedRevision,
                ttl,
                leaseId,
                cancellationToken);
            if (updated)
                PersistedMessages.Add(message);
            return updated;
        }

        public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _inner.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => _inner.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => _inner.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

        public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
            => _inner.TryDeleteAsync(flowId, cancellationToken);
    }
}
