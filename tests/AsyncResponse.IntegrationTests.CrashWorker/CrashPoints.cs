using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.ExceptionServices;

namespace AsyncResponse.IntegrationTests.CrashWorker;

/// <summary>The abrupt death itself.</summary>
internal static class ProcessCrash
{
    /// <summary>
    /// Kills this process the way an OOM-killer or a pulled plug does: SIGKILL on Unix,
    /// TerminateProcess on Windows. No <c>finally</c> block runs, the host never stops, the
    /// execution lease is not released, the queue claim is not settled, and no connection says
    /// goodbye — deliberately NOT <c>Environment.Exit</c> (runs shutdown handlers) and not
    /// <c>Environment.FailFast</c> (same outcome, but drags in the platform crash reporter).
    /// </summary>
    [DoesNotReturn]
    public static void Die(string crashPoint, string flowId)
    {
        // The marker is the suite's proof that the process died where the scenario says it did,
        // rather than of a startup failure that merely also exits non-zero.
        Console.Out.WriteLine($"{CrashWorkerContract.CrashMarker} {crashPoint} flow={flowId}");
        Console.Out.Flush();

        Process.GetCurrentProcess().Kill();
        Thread.Sleep(Timeout.Infinite);
        throw new UnreachableException();
    }
}

/// <summary>
/// The crash points in the middle of a wait. Where a wait begins the run does not only wait yet: a message that was
/// delivered before may first be traded in for a fresh one, which ends this execution and begins another, and the
/// PostgreSQL transport takes a delivery out of its count a second later. So the process dies at the first renewal of the
/// lease after that.
/// </summary>
internal sealed class WaitCrash(CrashWorkerSettings settings)
{
    private static readonly TimeSpan IntoTheWait = TimeSpan.FromSeconds(1.5);

    private long _began;

    /// <summary>An execution has come to one of its steps, and waits no longer if it did.</summary>
    public void StepBegins() => Volatile.Write(ref _began, 0);

    /// <summary>The run waits from here on.</summary>
    public void WaitBegins(DurableFlowStepEvent step)
    {
        var crashPoint = step.Kind switch
        {
            DurableFlowStepKind.Awaited => CrashWorkerContract.CrashPoints.WhileAwaiting,
            DurableFlowStepKind.Timer => CrashWorkerContract.CrashPoints.WhileSleeping,
            _ => null
        };
        if (crashPoint is null)
            return;

        Console.Out.WriteLine($"{CrashWorkerContract.WaitingMarker} step={step.StepName} flow={step.FlowId}");
        if (settings.IsArmedFor(crashPoint, step.FlowId))
            Volatile.Write(ref _began, Stopwatch.GetTimestamp());
    }

    /// <summary>The store has renewed the lease of a run.</summary>
    public void LeaseRenewed(string flowId)
    {
        if (Volatile.Read(ref _began) is > 0 and var began && Stopwatch.GetElapsedTime(began) >= IntoTheWait)
            ProcessCrash.Die(settings.CrashPoint, flowId);
    }
}

/// <summary>
/// The step-boundary crash points, on the engine's own observer seam. Observers run synchronously on
/// the execution path, and <see cref="OnStepCompletedAsync"/> fires only after the step's checkpoint
/// write returned — so dying here is dying between a persisted checkpoint and the next step.
/// </summary>
internal sealed class CrashPointObserver(CrashWorkerSettings settings, WaitCrash wait) : IDurableFlowExecutionObserver
{
    public ValueTask OnStepStartingAsync(DurableFlowStepEvent step)
    {
        wait.StepBegins();
        return default;
    }

    public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
    {
        if (step.StepName == CrashWorkerContract.Steps.First
            && settings.IsArmedFor(CrashWorkerContract.CrashPoints.AfterStepCheckpoint, step.FlowId))
        {
            ProcessCrash.Die(settings.CrashPoint, step.FlowId);
        }

        return default;
    }

    public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
    {
        // For a child-flow step this fires after the child ledger was created and the parent's
        // breadcrumb checkpoint was saved, immediately before the parent suspends and publishes
        // the job that executes the child.
        if (step.Kind == DurableFlowStepKind.ChildFlow
            && step.StepName == CrashWorkerContract.Steps.Child
            && settings.IsArmedFor(CrashWorkerContract.CrashPoints.AfterChildCheckpointBeforePublish, step.FlowId))
        {
            ProcessCrash.Die(settings.CrashPoint, step.FlowId);
        }

        wait.WaitBegins(step);
        return default;
    }
}

/// <summary>
/// Wraps the real flow-state store to journal every execution-lease acquisition and, when armed, to
/// die the instant the store has granted one — after the lease row is committed, before the executor
/// has loaded the ledger, bumped <c>Attempts</c>, or started its renewal loop. It also tells
/// <see cref="WaitCrash"/> of every renewal.
/// <para>
/// A <see cref="DispatchProxy"/> rather than a hand-written decorator, on purpose. A decorator that
/// forgets a member with a default interface implementation still compiles, and silently answers
/// with the DEFAULT instead of the wrapped store's override — for
/// <c>IFlowStateStore.ObserveLeaseAsync</c> that would mean "this store cannot report leases" and
/// change the very takeover behavior this suite exists to pin. The proxy forwards every member the
/// interface has, including ones added after this file was written.
/// </para>
/// </summary>
internal class CrashingFlowStateStore : DispatchProxy
{
    private IFlowStateStore _inner = null!;
    private CrashSuiteJournal _journal = null!;
    private CrashWorkerSettings _settings = null!;
    private WaitCrash _wait = null!;

    public static IFlowStateStore Wrap(IFlowStateStore inner, CrashSuiteJournal journal, CrashWorkerSettings settings, WaitCrash wait)
    {
        var proxy = Create<IFlowStateStore, CrashingFlowStateStore>();
        var self = (CrashingFlowStateStore)(object)proxy;
        self._inner = inner;
        self._journal = journal;
        self._settings = settings;
        self._wait = wait;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);

        object? result;
        try
        {
            result = targetMethod.Invoke(_inner, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            // Synchronous argument validation in the store: rethrow what the caller would have seen.
            ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
            throw;
        }

        if (targetMethod.Name == nameof(IFlowStateStore.TryAcquireLeaseAsync)
            && result is Task<bool> acquiring
            && args is [string flowId, ..])
        {
            return ObserveAcquireAsync(acquiring, flowId);
        }

        if (targetMethod.Name == nameof(IFlowStateStore.TryRenewLeaseAsync)
            && result is Task<bool> renewing
            && args is [string renewed, ..])
        {
            return ObserveRenewalAsync(renewing, renewed);
        }

        return result;
    }

    private async Task<bool> ObserveRenewalAsync(Task<bool> renewing, string flowId)
    {
        var renewed = await renewing.ConfigureAwait(false);
        if (renewed)
            _wait.LeaseRenewed(flowId);
        return renewed;
    }

    private async Task<bool> ObserveAcquireAsync(Task<bool> acquiring, string flowId)
    {
        var acquired = await acquiring.ConfigureAwait(false);
        await _journal.RecordLeaseAttemptAsync(flowId, acquired).ConfigureAwait(false);

        if (acquired && _settings.IsArmedFor(CrashWorkerContract.CrashPoints.AfterLeaseAcquired, flowId))
            ProcessCrash.Die(_settings.CrashPoint, flowId);

        return acquired;
    }
}
