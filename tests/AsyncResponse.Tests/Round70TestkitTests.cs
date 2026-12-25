using System.Reflection;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using FlowBodies = AsyncResponse.Tests.Round68HarnessTests.FlowBodies;
using IScriptedJob = AsyncResponse.Tests.Round68HarnessTests.IScriptedJob;
using RunInput = AsyncResponse.Tests.Round68HarnessTests.RunInput;
using ScriptedFlow = AsyncResponse.Tests.Round68HarnessTests.ScriptedFlow;
using ScriptedJob = AsyncResponse.Tests.Round68HarnessTests.ScriptedJob;

namespace AsyncResponse.Tests;

/// <summary>
/// The testing package: a run that waits keeps no other from its worker, and what the harness must see before
/// it moves the clock or restarts, whoever drives the run.
/// </summary>
public sealed class Round70TestkitTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>The real-time guard of a harness whose wait is meant to time out.</summary>
    private static readonly TimeSpan ShortGuard = TimeSpan.FromMilliseconds(200);

    // ----- runs that wait, and the workers -----

    [Fact]
    public async Task ARunThatWaits_DoesNotKeepAnotherFromTheOnlyWorker()
    {
        await using var harness = await StartAsync(WaitsForTheRemote());
        var first = await RunAsync(harness, "waits");
        await first.WaitForAwaitingStepAsync("remote");

        var second = await RunAsync(harness, "waits");
        await second.WaitForAwaitingStepAsync("remote");
        await second.ReplyAsync(Done());
        Assert.Equal(FlowRunStatus.Succeeded, await second.WaitForFinishedAsync());

        await first.ReplyAsync(Done());
        Assert.Equal(FlowRunStatus.Succeeded, await first.WaitForFinishedAsync());
    }

    /// <summary>
    /// The run has its answer and wants to go on, but the only worker sleeps in the retry backoff of another job.
    /// Only the clock ends that, so the harness has nothing to wait for before it moves it. Nor when one step of the
    /// test takes it past the five minutes that a run waits for its turn, and the run is back in the queue.
    /// </summary>
    [Theory]
    [InlineData(0.1, 0.01, true)]
    [InlineData(600, 400, false)]
    public async Task ARunThatWaitsForAWorkerAsleepInItsBackoff_DoesNotHoldTheClock(double backoffSeconds, double stepSeconds, bool stillWaits)
    {
        var attempts = 0;
        var shipped = 0;
        await using var harness = await StartAsync(
            WaitsForTheRemote(ship: () => Interlocked.Increment(ref shipped)),
            options => options.Transport = transport => transport.RetryBaseDelay = transport.RetryMaxDelay = TimeSpan.FromSeconds(backoffSeconds),
            job: _ => Interlocked.Increment(ref attempts) == 1 ? throw new InvalidOperationException("the first attempt fails") : Task.CompletedTask);
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(10); // no stall of this machine is to be taken for a job that runs
        var run = await RunAsync(harness, "waits");
        await run.WaitForAwaitingStepAsync("remote");
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        await WaitUntilAsync(() => transport.BackingOffJobs == 1, "the job never reached its retry backoff");

        await run.ReplyAsync(Done());
        await WaitUntilAsync(() => transport.CountPlaces().Wanted == 1, "the run never wanted to go on");
        await harness.AdvanceAsync(TimeSpan.FromSeconds(stepSeconds)); // short of the backoff

        Assert.Equal(0, harness.Engine.SettleBudgetLapses);
        Assert.Equal((stillWaits ? 1 : 0, 0), (transport.CountPlaces().Wanted, shipped));
        Assert.Equal(FlowRunStatus.Running, (await run.GetStateAsync())!.Status);

        await harness.AdvanceAsync(TimeSpan.FromSeconds(backoffSeconds));
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal((2, 1, 1), (attempts, run.StepExecutions("remote"), shipped));
    }

    /// <summary>
    /// The same during the stop of a restart: the job failed once the stop had begun, and the clock stands still
    /// while the test awaits the restart. The run's answer is stored, so the next execution goes on from there, and
    /// the old one does not, although the worker it waited for becomes free.
    /// </summary>
    [Fact]
    public async Task ARestart_LeavesBehindARun_ThatWaitsForAWorkerAsleepInItsBackoff()
    {
        var working = new Gate();
        var attempts = 0;
        var shipped = 0;
        await using var harness = await StartAsync(WaitsForTheRemote(ship: () => Interlocked.Increment(ref shipped)), job: async _ =>
        {
            if (Interlocked.Increment(ref attempts) > 1)
                return;

            await working.PassAsync();
            throw new InvalidOperationException("the first attempt fails");
        });
        var run = await RunAsync(harness, "waits");
        await run.WaitForAwaitingStepAsync("remote");
        await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        await working.Entered;
        await run.ReplyAsync(Done());
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await WaitUntilAsync(() => transport.CountPlaces().Wanted == 1, "the run never wanted to go on");
        var draining = typeof(InMemoryWorkerTransport).GetField("_draining", BindingFlags.Instance | BindingFlags.NonPublic)!;

        var restart = harness.Engine.SimulateRestartAsync();
        await WaitUntilAsync(() => (bool)draining.GetValue(transport)!, "the stop never began");
        working.Open();
        await restart.WaitAsync(Guard);

        await LetTheOldWorkerBecomeFreeAsync(harness, transport);
        Assert.Equal(0, shipped);
        await run.ResumeAsync();
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, run.StepExecutions("remote"));
        Assert.Equal(1, shipped);
    }

    /// <summary>
    /// A timer inside the trigger of a step keeps the only worker, since the step's own time is running already.
    /// Only the clock ends it. So the harness has nothing to wait for before it moves the clock, whoever waits
    /// for that worker: a queued job, or a run that has its answer.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATimerInsideATrigger_DoesNotHoldTheClock(bool aRunWaitsForTheWorker)
    {
        var ran = 0;
        await using var harness = await StartAsync(WaitsForTheRemote(), job: _ => { Interlocked.Increment(ref ran); return Task.CompletedTask; });
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(10); // no stall of this machine is to be taken for a job that runs
        var answered = await RunAsync(harness, "waits");
        await answered.WaitForAwaitingStepAsync("remote");
        var pausing = await RunAsync(harness, "pauses first");
        await pausing.WaitForTimerStepAsync("pause");
        if (aRunWaitsForTheWorker)
        {
            await answered.ReplyAsync(Done());
            await WaitForARunThatWantsAWorkerAsync(harness);
        }
        else
        {
            await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        }

        await harness.AdvanceAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(0, harness.Engine.SettleBudgetLapses);

        await harness.AdvanceAsync(TimeSpan.FromSeconds(4)); // the request goes out, and the run gives its worker away
        if (aRunWaitsForTheWorker)
            Assert.Equal(FlowRunStatus.Succeeded, await answered.WaitForFinishedAsync());
        else
            await WaitUntilAsync(() => ran == 1, "the queued job never ran");
        await pausing.ReplyAsync(Done());
        Assert.Equal(FlowRunStatus.Succeeded, await pausing.WaitForFinishedAsync());
    }

    /// <summary>
    /// A restart does not wait for that timer either: the clock stands still while the test awaits it. The job
    /// behind it never started, so the new incarnation has it.
    /// </summary>
    [Fact]
    public async Task ATimerInsideATrigger_DoesNotHoldUpARestart()
    {
        var ran = 0;
        await using var harness = await StartAsync(
            WaitsForTheRemote(),
            options => options.RealTimeGuard = 2 * Guard, // what the restart would use up
            job: _ => { Interlocked.Increment(ref ran); return Task.CompletedTask; });
        var pausing = await RunAsync(harness, "pauses first");
        await pausing.WaitForTimerStepAsync("pause");
        await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());

        await harness.Engine.SimulateRestartAsync().WaitAsync(Guard);

        await WaitUntilAsync(() => ran == 1, "the queued job was not carried over");
    }

    /// <summary>
    /// Nor is it refused for a run that has its answer and waits for that worker: no code of it is running, and none
    /// does in the old incarnation later, when the timer has ended there.
    /// </summary>
    [Fact]
    public async Task ARestart_LeavesBehindARun_ThatWaitsForAWorkerWithATimerInItsTrigger()
    {
        var shipped = 0;
        await using var harness = await StartAsync(WaitsForTheRemote(ship: () => Interlocked.Increment(ref shipped)));
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        var answered = await RunAsync(harness, "waits");
        await answered.WaitForAwaitingStepAsync("remote");
        var pausing = await RunAsync(harness, "pauses first");
        await pausing.WaitForTimerStepAsync("pause");
        await answered.ReplyAsync(Done());
        await WaitForARunThatWantsAWorkerAsync(harness);

        await harness.Engine.SimulateRestartAsync().WaitAsync(Guard);

        await LetTheOldWorkerBecomeFreeAsync(harness, transport);
        Assert.Equal(0, shipped);
        await answered.ResumeAsync();
        Assert.Equal(FlowRunStatus.Succeeded, await answered.WaitForFinishedAsync());
        Assert.Equal(1, answered.StepExecutions("remote"));
        Assert.Equal(1, shipped);
    }

    /// <summary>
    /// Somebody waits for a run that cannot start. The message names what keeps the worker, and not the run that
    /// merely waits: that one keeps nothing.
    /// </summary>
    [Theory]
    [InlineData(false, "Let a running job go on")]
    [InlineData(true, "only wait(s) for the clock, in a retry backoff")]
    public async Task ATimedOutWait_SaysWhatKeepsTheWorker(bool backingOff, string expected)
    {
        var working = new Gate();
        await using var harness = await StartAsync(
            WaitsForTheRemote(),
            options => options.RealTimeGuard = ShortGuard,
            job: _ => backingOff ? throw new InvalidOperationException("it always fails") : working.PassAsync());
        await RunAsync(harness, "waits", "merely waits");
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await WaitUntilAsync(() => transport.ExecutingJobs == 1 && transport.Slots.Room == 1, "the run never waited");
        await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        await WaitUntilAsync(() => transport.ExecutingJobs == 2 && transport.BackingOffJobs == (backingOff ? 1 : 0), "the job never started");
        try
        {
            var queued = await RunAsync(harness, "waits", "queued");
            var wait = await Assert.ThrowsAsync<TimeoutException>(() => queued.WaitForAwaitingStepAsync("remote"));

            Assert.Contains("1 job(s) cannot start or go on", wait.Message, StringComparison.Ordinal);
            Assert.Contains(expected, wait.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("merely waits", wait.Message, StringComparison.Ordinal);
        }
        finally
        {
            working.Open();
        }
    }

    // ----- runs that the test drives through the executor -----

    /// <summary>
    /// The harness refuses to restart while the code of a run goes on, because that code would go on beside the
    /// new incarnation. That must not depend on how the test drives the run.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARestart_IsRefused_WhileARunThatTheTestDrivesIsWorking(bool throughTheHandle)
    {
        var working = new Gate();
        await using var harness = await StartWithAnAttemptOutOfTheWayAsync(working);
        var run = await StartRunAsync(harness);
        var attempt = throughTheHandle ? run.ExecuteDirectAsync() : harness.Engine.FlowExecutor.ExecuteAsync(run.FlowId);
        try
        {
            await working.Entered;

            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => harness.Engine.SimulateRestartAsync());
            Assert.Contains("1 execution(s)", refused.Message, StringComparison.Ordinal);
        }
        finally
        {
            working.Open();
            await Task.WhenAny(attempt, Task.Delay(Guard)); // how it ends is not what this is about
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheClock_WaitsForARunThatTheTestDrives(bool throughTheHandle)
    {
        var working = new Gate();
        await using var harness = await StartWithAnAttemptOutOfTheWayAsync(working);
        var run = await StartRunAsync(harness);
        var attempt = throughTheHandle ? run.ExecuteDirectAsync() : harness.Engine.FlowExecutor.ExecuteAsync(run.FlowId);
        var start = harness.Clock.GetUtcNow();
        Task? advance = null;
        try
        {
            await working.Entered;
            advance = harness.AdvanceAsync(TimeSpan.FromMilliseconds(50));

            await WaitUntilAsync(
                () => harness.Clock.GetUtcNow() != start || harness.Engine.SettleBudgetLapses > 0,
                "the clock neither moved nor did the harness give up on the run");
            Assert.True(harness.Engine.SettleBudgetLapses > 0, "the clock moved under a run that was working");
        }
        finally
        {
            working.Open();
            await attempt.WaitAsync(Guard);
            if (advance is not null)
                await advance.WaitAsync(Guard);
        }

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    // ----- what a broker does with a job before its context is in force -----

    /// <summary>
    /// The job brings the tenant along that it wants to run under. The rule is asked before that is in force, on a
    /// broker, or the message itself would answer it.
    /// </summary>
    [Fact]
    public async Task WithoutTheAmbientContext_TheAuthorizerIsAsked_BeforeTheJobsOwnContextIsRestored()
    {
        var ran = 0;
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.DropAmbientContext = true;
            options.ConfigureServices = services => services
                .AddSingleton<IScriptedJob>(provider => new ScriptedJob(_ => { Interlocked.Increment(ref ran); return Task.CompletedTask; }, provider))
                .AddSingleton<IAsyncResponseCallbackAuthorizer, OnlyForATenant>();
            options.ConfigureAsyncResponse = builder => builder.WithContextPropagator<TenantPropagator>();
        });
        Tenant.Value = "acme";
        await harness.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        Tenant.Value = null;

        await harness.AdvanceAsync(TimeSpan.FromMinutes(1)); // through the backoffs of a job that is refused
        await harness.WaitForWorkerIdleAsync();
        Assert.Equal(0, ran);

        // The same job from a broker.
        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => harness.Services.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(
            AsyncResponseJson.Serialize(new WorkerJobEnvelope
            {
                Call = new ReflectionCallDto { ServiceInterfaceFullName = typeof(IScriptedJob).FullName!, MethodName = nameof(IScriptedJob.RunAsync), Params = [] },
                Context = new Dictionary<string, string> { [TenantPropagator.Key] = "acme" }
            })));
        Assert.Equal(0, ran);
    }

    // ----- helpers -----

    private static readonly AsyncLocal<string?> Tenant = new();

    private sealed class OnlyForATenant : IAsyncResponseCallbackAuthorizer
    {
        public bool IsAllowed(string serviceInterfaceFullName, string methodName) => Tenant.Value is not null;
    }

    private sealed class TenantPropagator : IAsyncResponseContextPropagator
    {
        public const string Key = "round70.tenant";

        public void Capture(IDictionary<string, string> carrier)
        {
            if (Tenant.Value is { } tenant)
                carrier[Key] = tenant;
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            var previous = Tenant.Value;
            Tenant.Value = carrier.GetValueOrDefault(Key);
            return new Previous(previous);
        }

        private sealed class Previous(string? tenant) : IDisposable
        {
            public void Dispose() => Tenant.Value = tenant;
        }
    }

    private static FlowBodies WaitsForTheRemote(Action? ship = null) => new()
    {
        ["waits"] = async (flow, _) =>
        {
            await flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
            await flow.StepAsync("ship", () =>
            {
                ship?.Invoke();
                return Task.CompletedTask;
            });
        },
        ["pauses first"] = (flow, _) => flow.AwaitStepAsync<OperationResult>("remote", _ => flow.DelayAsync("pause", TimeSpan.FromSeconds(5)))
    };

    /// <summary>
    /// Moves the clock until the job that kept the worker of the old incarnation has used up its attempts there. That
    /// is well before the lease of the run it kept waiting is renewed, and found to be gone.
    /// </summary>
    private static async Task LetTheOldWorkerBecomeFreeAsync(FlowTestHarness harness, InMemoryWorkerTransport old)
    {
        // Its timer may be set only now, and the harness no longer waits for this incarnation.
        var started = TimeProvider.System.GetTimestamp();
        do
        {
            await harness.AdvanceAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(1);
        }
        while (old.ExecutingJobs > 1 && TimeProvider.System.GetElapsedTime(started) < Guard);

        await WaitUntilAsync(() => old.ExecutingJobs <= 1, "the job of the old incarnation never ended");
    }

    private static Task WaitForARunThatWantsAWorkerAsync(FlowTestHarness harness)
    {
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        return WaitUntilAsync(() => transport.CountPlaces().Wanted == 1, "the run never wanted to go on");
    }

    /// <summary>A flow whose first attempt fails, so that the worker lets go of the run, and whose next one works until the gate opens.</summary>
    private static Task<FlowTestHarness> StartWithAnAttemptOutOfTheWayAsync(Gate working)
    {
        var attempts = 0;
        return StartAsync(new FlowBodies
        {
            ["charges"] = (flow, _) => flow.StepAsync("charge", () =>
                Interlocked.Increment(ref attempts) == 1 ? throw new InvalidOperationException("the first attempt fails") : working.PassAsync())
        });
    }

    /// <summary>Starts it, and waits until the worker's attempt sleeps in its backoff on the virtual clock.</summary>
    private static async Task<FlowRunHandle> StartRunAsync(FlowTestHarness harness)
    {
        var run = await RunAsync(harness, "charges");
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await WaitUntilAsync(() => transport.BackingOffJobs == 1, "the worker's attempt never failed");
        return run;
    }

    private static OperationResult Done() => new() { Status = OperationStatus.Completed };

    private static Task<FlowTestHarness> StartAsync(
        FlowBodies flows,
        Action<AsyncResponseTestHarnessOptions>? configure = null,
        Func<IServiceProvider, Task>? job = null)
        => FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureAsyncResponse = builder =>
            {
                builder.Services.AddSingleton(flows);
                if (job is not null)
                    builder.Services.AddSingleton<IScriptedJob>(services => new ScriptedJob(job, services));
                builder.WithDurableFlow<ScriptedFlow, RunInput>();
            };
            configure?.Invoke(options);
        });

    private static Task<FlowRunHandle> RunAsync(FlowTestHarness harness, string body, string? flowId = null)
        => harness.StartFlowAsync<ScriptedFlow, RunInput>(new RunInput(body), flowId);

    /// <summary>A place where the code under test reports in, and waits until the test lets it go on.</summary>
    private sealed class Gate
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task.WaitAsync(Guard);

        public void Open() => _open.TrySetResult();

        public Task PassAsync()
        {
            _entered.TrySetResult();
            return _open.Task;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string failure)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!condition())
        {
            Assert.True(TimeProvider.System.GetElapsedTime(started) < Guard, failure);
            await Task.Delay(1);
        }
    }
}
