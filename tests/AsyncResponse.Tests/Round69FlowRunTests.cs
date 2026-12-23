using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;
using WireTransport = AsyncResponse.Tests.Round69FlowStartTests.WireTransport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 regressions of running and scheduling flows: whose context a run has, the store the lease is
/// renewed through, occurrences reached too late, flows registered for one of several inputs, ids off
/// the worker stream in the log, and an authorizer that refuses the engine its own methods.
/// </summary>
public sealed class Round69FlowRunTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed record RunInput(int Value);

    private static ServiceCollection Services(IWorkerTransport transport, CollectingLogger? log = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        if (log is not null)
        {
            services.AddSingleton(log.For<DurableFlowExecutor>());
            services.AddSingleton(log.For<ScheduledFlowService>());
        }

        services.AddSingleton(transport);
        return services;
    }

    private static Task DeliverAsync(IServiceProvider provider, string job)
        => provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(job).WaitAsync(HangGuard);

    // -----------------------------------------------------------------------------------------
    // The context a run executes under.
    // -----------------------------------------------------------------------------------------

    /// <summary>The tenant each execution of a flow, each step event and each finished-run event saw.</summary>
    public sealed class Tenants : IDurableFlowExecutionObserver
    {
        public ConcurrentQueue<string> OfExecutions { get; } = new();

        public ConcurrentQueue<string> OfStepEvents { get; } = new();

        public ConcurrentQueue<string> OfFinishedEvents { get; } = new();

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
        {
            OfStepEvents.Enqueue(TenantPropagator.Current ?? "(none)");
            return default;
        }

        public ValueTask OnRunFinishedAsync(DurableFlowRunEvent run)
        {
            OfFinishedEvents.Enqueue(TenantPropagator.Current ?? "(none)");
            return default;
        }
    }

    public sealed class QuietChildFlow : IDurableFlow<RunInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, RunInput input) => Task.CompletedTask;
    }

    /// <summary>Fails its first delivery, as a run does that an operator later resumes, and then starts a child.</summary>
    public sealed class ResumedFlow(Tenants tenants) : IDurableFlow<RunInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
        {
            tenants.OfExecutions.Enqueue(TenantPropagator.Current ?? "(none)");
            if (tenants.OfExecutions.Count == 1)
                throw new InvalidOperationException("the first delivery fails");

            await flow.AwaitChildFlowAsync<QuietChildFlow, RunInput>("child", input);
        }
    }

    /// <summary>Takes its tenant from its input, as an application without a propagated one does.</summary>
    public sealed class TenantFromInputFlow(Tenants tenants) : IDurableFlow<RunInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
        {
            tenants.OfExecutions.Enqueue(TenantPropagator.Current ?? "(none)");
            TenantPropagator.Set($"tenant-{input.Value}");
            await flow.AwaitChildFlowAsync<QuietChildFlow, RunInput>("child", input);
        }
    }

    private static ServiceProvider BuildWithTenants(WireTransport transport)
    {
        var services = Services(transport);
        services.AddSingleton<Tenants>();
        services.AddSingleton<IDurableFlowExecutionObserver>(provider => provider.GetRequiredService<Tenants>());
        services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithDurableFlow<ResumedFlow, RunInput>()
            .WithDurableFlow<TenantFromInputFlow, RunInput>()
            .WithDurableFlow<QuietChildFlow, RunInput>()
            .WithContextPropagator<TenantPropagator>();
        return services.BuildServiceProvider();
    }

    /// <summary>
    /// A schedule starts a run without a tenant. Whoever woke it up later — an operator's resume, a second
    /// start of the same id, a webhook whose response was recovered, a wake-up an earlier version had
    /// queued — gave it a tenant, which the run kept and handed to its child flows.
    /// </summary>
    [Theory]
    [InlineData("resume")]
    [InlineData("second start")]
    [InlineData("recovered response")]
    [InlineData("wake-up of an earlier version")]
    public async Task ARunStartedWithoutATenant_StaysWithoutOne_WhoeverWakesIt(string wakeUp)
    {
        TenantPropagator.Set(null);
        var transport = new WireTransport();
        await using var provider = BuildWithTenants(transport);
        var flows = provider.GetRequiredService<IDurableFlows>();
        await flows.StartAsync<ResumedFlow, RunInput>(new RunInput(1), "system-run");
        await Assert.ThrowsAsync<InvalidOperationException>(() => DeliverAsync(provider, transport.Take()));

        TenantPropagator.Set("tenant-b");
        switch (wakeUp)
        {
            case "second start":
                await flows.StartAsync<ResumedFlow, RunInput>(new RunInput(1), "system-run");
                break;
            case "recovered response":
                await provider.GetRequiredService<IDurableFlowExecutor>().RecoverAsync("system-run", new OperationResult(), "an-id-nobody-waits-for");
                break;
            default:
                await flows.ResumeAsync("system-run");
                break;
        }

        TenantPropagator.Set(null);
        var wake = transport.Take();
        // The job does name the tenant of its publisher: for finding the run, not for running it.
        Assert.Equal("tenant-b", ContextOf(wake)![TenantPropagator.Key]);
        await DeliverAsync(provider, wake);
        while (transport.Waiting > 0)
        {
            var next = transport.Take();
            Assert.Null(ContextOf(next));
            await DeliverAsync(provider, next);
        }

        // Finds the run finished, and repeats its event.
        await DeliverAsync(provider, wake);

        var tenants = provider.GetRequiredService<Tenants>();
        Assert.Equal(["(none)", "(none)", "(none)"], tenants.OfExecutions.ToArray());
        Assert.Equal(["(none)", "(none)", "(none)"], tenants.OfFinishedEvents.ToArray());
        Assert.Null((await flows.GetStateAsync("system-run:child"))!.Context);
    }

    private static Dictionary<string, string>? ContextOf(string job) => JsonSafety.SafeDeserialize<WorkerJobEnvelope>(job)!.Context;

    /// <summary>
    /// The context captured at the start is the run's for good: for every execution, its child, and an
    /// event repeated because a finished run was delivered once more.
    /// </summary>
    [Fact]
    public async Task ARunStartedUnderATenant_KeepsIt()
    {
        TenantPropagator.Set("tenant-a");
        var transport = new WireTransport();
        await using var provider = BuildWithTenants(transport);
        var flows = provider.GetRequiredService<IDurableFlows>();
        await flows.StartAsync<ResumedFlow, RunInput>(new RunInput(1), "tenant-run");
        TenantPropagator.Set("tenant-b");
        var start = transport.Take();
        await Assert.ThrowsAsync<InvalidOperationException>(() => DeliverAsync(provider, start));

        await flows.ResumeAsync("tenant-run");
        TenantPropagator.Set(null);
        while (transport.Waiting > 0)
            await DeliverAsync(provider, transport.Take());
        await DeliverAsync(provider, start);

        Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync("tenant-run"))!.Status);
        Assert.Equal("tenant-a", (await flows.GetStateAsync("tenant-run:child"))!.Context![TenantPropagator.Key]);
        var tenants = provider.GetRequiredService<Tenants>();
        Assert.All(tenants.OfExecutions, tenant => Assert.Equal("tenant-a", tenant));
        // The child, the run, and the run again for its repeated start job.
        Assert.Equal(["tenant-a", "tenant-a", "tenant-a"], tenants.OfFinishedEvents.ToArray());
    }

    /// <summary>Waits an hour, so that somebody can resume it meanwhile.</summary>
    public sealed class PatientFlow(Tenants tenants) : IDurableFlow<RunInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
        {
            tenants.OfExecutions.Enqueue(TenantPropagator.Current ?? "(none)");
            await flow.DelayAsync("window", TimeSpan.FromHours(1));
        }
    }

    /// <summary>
    /// The testing kit without ambient state stands in for a broker. It put the context of whoever resumed the run
    /// around the whole job, so a flow that needs a tenant its run never had passed there and fails in production.
    /// </summary>
    [Fact]
    public async Task TheTestingKitThatStandsInForABroker_RunsAFlowUnderItsOwnContextOnly()
    {
        TenantPropagator.Set(null);
        var tenants = new Tenants();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.DropAmbientContext = true;
            options.ConfigureServices = services => services.AddSingleton(tenants);
            options.ConfigureAsyncResponse = builder => builder
                .WithDurableFlow<PatientFlow, RunInput>()
                .WithContextPropagator<TenantPropagator>();
        });
        await harness.Flows.StartAsync<PatientFlow, RunInput>(new RunInput(1), "system-run");
        await harness.WaitForWorkerIdleAsync();

        TenantPropagator.Set("tenant-b");
        await harness.Flows.ResumeAsync("system-run");
        TenantPropagator.Set(null);
        await harness.WaitForWorkerIdleAsync();
        await harness.AdvanceAsync(TimeSpan.FromHours(1));
        await harness.WaitForWorkerIdleAsync();

        Assert.Equal(FlowRunStatus.Succeeded, (await harness.Flows.GetStateAsync("system-run"))!.Status);
        Assert.True(tenants.OfExecutions.Count >= 3, "the start, the resume and the timer each execute the run");
        Assert.All(tenants.OfExecutions, tenant => Assert.Equal("(none)", tenant));
    }

    /// <summary>
    /// A step that a recovered response completes, and a run that a failure signal ends, are reported like those
    /// that end by themselves: the events reach the observers under the run's tenant, also when they are repeated.
    /// </summary>
    [Fact]
    public async Task ARunMovedOnFromOutside_IsReportedUnderItsOwnTenant()
    {
        await using var provider = BuildWithTenants(new WireTransport());
        Assert.True(await provider.GetRequiredService<InMemoryFlowStateStore>().TryCreateAsync("waiting-run", WaitingRun("waiting-run", new() { [TenantPropagator.Key] = "tenant-a" }), TimeSpan.FromDays(1)));
        TenantPropagator.Set("tenant-b");
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        await executor.RecoverAsync("waiting-run", new OperationResult(), "question-1");
        await executor.FailAsync("waiting-run", new InvalidOperationException("cancelled by an operator"));
        await executor.FailAsync("waiting-run", new InvalidOperationException("cancelled by an operator"));

        var tenants = provider.GetRequiredService<Tenants>();
        Assert.Equal(["tenant-a"], tenants.OfStepEvents.ToArray());
        Assert.Equal(["tenant-a", "tenant-a"], tenants.OfFinishedEvents.ToArray());
    }

    /// <summary>A run that waits for the response to <c>question-1</c>.</summary>
    private static FlowState WaitingRun(string flowId, Dictionary<string, string>? context) => new()
    {
        FlowId = flowId,
        FlowTypeName = typeof(QuietChildFlow).FullName,
        InputTypeName = typeof(RunInput).FullName,
        InputJson = """{"Value":1}""",
        Status = FlowRunStatus.Running,
        Steps = new() { ["question"] = new() { PendingCorrelationId = "question-1" } },
        Context = context
    };

    /// <summary>
    /// A tenant the flow sets for itself goes to its child. The finished child used to hand it back with the
    /// wake-up, so the parent began its second execution under a tenant its first one had not started with.
    /// </summary>
    [Fact]
    public async Task ATenantSetByFlowCode_GoesToTheChild_AndDoesNotComeBackWithItsWakeUp()
    {
        TenantPropagator.Set(null);
        var transport = new WireTransport();
        await using var provider = BuildWithTenants(transport);
        var flows = provider.GetRequiredService<IDurableFlows>();
        await flows.StartAsync<TenantFromInputFlow, RunInput>(new RunInput(7), "input-run");

        while (transport.Waiting > 0)
            await DeliverAsync(provider, transport.Take());

        Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync("input-run"))!.Status);
        Assert.Equal("tenant-7", (await flows.GetStateAsync("input-run:child"))!.Context![TenantPropagator.Key]);
        Assert.Equal(["(none)", "(none)"], provider.GetRequiredService<Tenants>().OfExecutions.ToArray());
    }

    // -----------------------------------------------------------------------------------------
    // A store that keeps the runs of each tenant in the tenant's own database.
    // -----------------------------------------------------------------------------------------

    /// <summary>
    /// An ambient tenant that is gone when its scope ends, also for work that still runs under an execution
    /// context captured inside it. ASP.NET Core empties its <c>HttpContext</c> the same way.
    /// </summary>
    public sealed class TenantScope : IAsyncResponseContextPropagator
    {
        public const string Key = "test.tenant-scope";

        private static readonly AsyncLocal<StrongBox<string?>?> Ambient = new();

        public static string? Tenant => Ambient.Value?.Value;

        public static IDisposable Enter(string tenant) => new Scope(tenant);

        public void Capture(IDictionary<string, string> carrier)
        {
            if (Tenant is { } tenant)
                carrier[Key] = tenant;
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => Enter(carrier[Key]);

        private sealed class Scope : IDisposable
        {
            private readonly StrongBox<string?>? _outer = Ambient.Value;
            private readonly StrongBox<string?> _own;

            public Scope(string tenant) => Ambient.Value = _own = new StrongBox<string?>(tenant);

            public void Dispose()
            {
                _own.Value = null;
                Ambient.Value = _outer;
            }
        }
    }

    /// <summary>One database per tenant. Without an ambient tenant there is none to choose, and the call fails.</summary>
    public sealed class TenantDatabases(TimeProvider clock)
    {
        internal InMemoryFlowStateStore TenantA { get; } = new(clock);

        internal InMemoryFlowStateStore TenantB { get; } = new(clock);

        /// <summary>Whether a store chooses once, as one on a scoped <c>DbContext</c> does, or at each call, as one with a context factory.</summary>
        public bool ChosenOnce { get; init; }

        /// <summary>What was asked for without a tenant.</summary>
        public ConcurrentQueue<string> Refused { get; } = new();

        internal InMemoryFlowStateStore Choose(string member)
        {
            switch (TenantScope.Tenant)
            {
                case "tenant-a":
                    return TenantA;
                case "tenant-b":
                    return TenantB;
                default:
                    Refused.Enqueue(member);
                    throw new InvalidOperationException("no tenant is ambient, so there is no database to choose");
            }
        }
    }

    /// <summary>A flow store in the ambient tenant's database, as one on a <c>DbContext</c> whose connection string follows the tenant.</summary>
    public sealed class TenantStore(TenantDatabases databases) : IFlowStateStore
    {
        private readonly InMemoryFlowStateStore? _chosen = databases.ChosenOnce ? databases.Choose("(resolved)") : null;

        private InMemoryFlowStateStore Database([CallerMemberName] string member = "") => _chosen ?? databases.Choose(member);

        public async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => await Database().TryCreateAsync(flowId, state, ttl, cancellationToken);

        public async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => await Database().LoadAsync(flowId, cancellationToken);

        public async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => await Database().TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);

        public async Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => await Database().TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public async Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => await Database().TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken);

        public async Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => await Database().ReleaseLeaseAsync(flowId, leaseId, cancellationToken);

        public async Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
            => await Database().ObserveLeaseAsync(flowId, cancellationToken);

        public async Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
            => await Database().TryDeleteAsync(flowId, cancellationToken);
    }

    /// <summary>A broker with delayed delivery, so that a timer ends the execution and wakes the run later.</summary>
    private sealed class DelayingWireTransport : WireTransport, IDelayedWorkerTransport
    {
        public TimeSpan MaxPublishDelay => TimeSpan.FromDays(30);

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => PublishAsync(job, cancellationToken);
    }

    /// <summary>What the steps of a tenant's run have done, and for whom.</summary>
    public sealed class TenantSteps
    {
        public bool FailsFirst { get; init; }

        public ConcurrentQueue<string> Done { get; } = new();
    }

    /// <summary>Two steps, a timer and a child: every wake-up a run publishes, and every write it makes.</summary>
    public sealed class TenantOrderFlow(VirtualTimeProvider clock, TenantSteps steps) : IDurableFlow<RunInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
        {
            await flow.StepAsync("reserve", () =>
            {
                if (steps.FailsFirst && steps.Done.IsEmpty)
                {
                    steps.Done.Enqueue("failed");
                    throw new InvalidOperationException("the first delivery fails");
                }

                // Five leases long, so the lease is renewed many times.
                clock.Advance(TimeSpan.FromMinutes(5));
                steps.Done.Enqueue($"reserved for {TenantScope.Tenant}");
                return Task.CompletedTask;
            });
            await flow.DelayAsync("cool-down", TimeSpan.FromHours(1));
            await flow.AwaitChildFlowAsync<QuietChildFlow, RunInput>("child", input);
            await flow.StepAsync("confirm", () =>
            {
                steps.Done.Enqueue($"confirmed for {TenantScope.Tenant}");
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>
    /// Answers what a run of tenant B waits for, the way recovery calls back when that run's waiter is gone:
    /// in the process of whoever answers, under the context the waiting run had registered.
    /// </summary>
    public sealed class AnsweringFlow(IDurableFlowExecutor executor) : IDurableFlow<RunInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
            => flow.StepAsync("answer", async () =>
            {
                using (TenantScope.Enter("tenant-b"))
                    await executor.RecoverAsync("waiting", new OperationResult(), "question-1");
            });
    }

    private sealed record TenantApp(ServiceProvider Provider, DelayingWireTransport Transport, VirtualTimeProvider Clock) : IAsyncDisposable
    {
        public TenantDatabases Databases => Provider.GetRequiredService<TenantDatabases>();

        public IDurableFlows Flows => Provider.GetRequiredService<IDurableFlows>();

        /// <summary>Delivers what is queued, and what that queues, on a worker without any ambient tenant.</summary>
        public async Task DeliverAllAsync()
        {
            while (Transport.Waiting > 0)
            {
                // By then the wake-up of the timer is due.
                Clock.Advance(TimeSpan.FromHours(1));
                await DeliverAsync(Provider, Transport.Take());
            }
        }

        public ValueTask DisposeAsync() => Provider.DisposeAsync();
    }

    private static TenantApp BuildTenantApp(bool chosenOnce, bool failsFirst = false)
    {
        var clock = new VirtualTimeProvider();
        var transport = new DelayingWireTransport();
        var services = Services(transport);
        services.AddSingleton(clock);
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton(new TenantDatabases(clock) { ChosenOnce = chosenOnce });
        services.AddSingleton(new TenantSteps { FailsFirst = failsFirst });
        services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithDurableFlows<TenantStore>()
            .WithDurableFlow<TenantOrderFlow, RunInput>()
            .WithDurableFlow<QuietChildFlow, RunInput>()
            .WithDurableFlow<AnsweringFlow, RunInput>()
            .WithContextPropagator<TenantScope>();
        return new TenantApp(services.BuildServiceProvider(validateScopes: true), transport, clock);
    }

    /// <summary>Everything the run left behind is in tenant A's database, finished and let go of, and no call was made without a tenant.</summary>
    private static async Task AssertFinishedForTenantAAsync(TenantApp app)
    {
        Assert.Empty(app.Databases.Refused);
        foreach (var flowId in new[] { "order", "order:child" })
        {
            Assert.Equal(FlowRunStatus.Succeeded, (await app.Databases.TenantA.LoadAsync(flowId))?.Status);
            Assert.Null((await app.Databases.TenantA.ObserveLeaseAsync(flowId))!.LeaseId);
            Assert.Null(await app.Databases.TenantB.LoadAsync(flowId));
        }
    }

    /// <summary>
    /// A store may keep each tenant's runs in the tenant's own database. The worker has no tenant when a job
    /// arrives, and the ledger that names it is in that database: the run is found under the context its
    /// job brought along. So are its lease's renewals, and its own later wake-ups.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunInItsTenantsDatabase_IsFoundByEveryWakeUp(bool chosenOnce)
    {
        await using var app = BuildTenantApp(chosenOnce);
        using (TenantScope.Enter("tenant-a"))
            await app.Flows.StartAsync<TenantOrderFlow, RunInput>(new RunInput(1), "order");

        await app.DeliverAllAsync();

        await AssertFinishedForTenantAAsync(app);
        Assert.Equal(["reserved for tenant-a", "confirmed for tenant-a"], app.Provider.GetRequiredService<TenantSteps>().Done.ToArray());
    }

    /// <summary>The same for a run whose delivery was lost, and that an operator of the tenant resumes.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunInItsTenantsDatabase_GoesOnWhenAnOperatorOfTheTenantResumesIt(bool chosenOnce)
    {
        await using var app = BuildTenantApp(chosenOnce, failsFirst: true);
        using (TenantScope.Enter("tenant-a"))
            await app.Flows.StartAsync<TenantOrderFlow, RunInput>(new RunInput(1), "order");
        var failure = await Record.ExceptionAsync(() => DeliverAsync(app.Provider, app.Transport.Take()));
        Assert.Equal("the first delivery fails", failure?.Message);
        Assert.Equal(0, app.Transport.Waiting);

        using (TenantScope.Enter("tenant-a"))
            await app.Flows.ResumeAsync("order");
        await app.DeliverAllAsync();

        await AssertFinishedForTenantAAsync(app);
        Assert.Equal(["failed", "reserved for tenant-a", "confirmed for tenant-a"], app.Provider.GetRequiredService<TenantSteps>().Done.ToArray());
    }

    /// <summary>
    /// The context of a job finds the run the job is for. A recovery that happens to run inside that job is for
    /// another run, in another tenant's database, and must be looked up under its own context.
    /// </summary>
    [Fact]
    public async Task AResponseRecoveredInsideAnotherTenantsRun_IsLookedUpUnderItsOwnContext()
    {
        await using var app = BuildTenantApp(chosenOnce: false);
        Assert.True(await app.Databases.TenantB.TryCreateAsync("waiting", WaitingRun("waiting", new() { [TenantScope.Key] = "tenant-b" }), TimeSpan.FromDays(1)));
        using (TenantScope.Enter("tenant-a"))
            await app.Flows.StartAsync<AnsweringFlow, RunInput>(new RunInput(1), "answering");

        await DeliverAsync(app.Provider, app.Transport.Take());

        Assert.Empty(app.Databases.Refused);
        Assert.Equal(FlowRunStatus.Succeeded, (await app.Databases.TenantA.LoadAsync("answering"))!.Status);
        Assert.True((await app.Databases.TenantB.LoadAsync("waiting"))!.Steps!["question"].Completed);
        Assert.Equal("tenant-b", ContextOf(app.Transport.Take())![TenantScope.Key]);
    }

    // -----------------------------------------------------------------------------------------
    // The lease renewal and an application-owned store.
    // -----------------------------------------------------------------------------------------

    /// <summary>The application's scoped unit of work. Like a <c>DbContext</c>, it refuses a second operation while one is running.</summary>
    public sealed class UnitOfWork
    {
        private int _busy;

        public IDisposable Begin()
        {
            if (Interlocked.Exchange(ref _busy, 1) != 0)
                throw new InvalidOperationException("A second operation was started on this context instance before a previous operation completed.");
            return new Operation(this);
        }

        private sealed class Operation(UnitOfWork owner) : IDisposable
        {
            public void Dispose() => Volatile.Write(ref owner._busy, 0);
        }
    }

    /// <summary>Where the ledgers live, whichever scope asks.</summary>
    public sealed class Ledgers(TimeProvider clock)
    {
        internal InMemoryFlowStateStore Rows { get; } = new(clock);

        public ConcurrentQueue<string> RenewalFailures { get; } = new();
    }

    /// <summary>The documented custom store: scoped, on the application's unit of work.</summary>
    public sealed class UnitOfWorkStore(UnitOfWork work, Ledgers ledgers) : IFlowStateStore
    {
        private async Task<T> InWorkAsync<T>(Func<InMemoryFlowStateStore, Task<T>> operation)
        {
            using (work.Begin())
                return await operation(ledgers.Rows);
        }

        public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.TryCreateAsync(flowId, state, ttl, cancellationToken));

        public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.LoadAsync(flowId, cancellationToken));

        public Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken));

        public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.TryAcquireLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));

        public async Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            try
            {
                return await InWorkAsync(rows => rows.TryRenewLeaseAsync(flowId, leaseId, leaseDuration, cancellationToken));
            }
            catch (InvalidOperationException ex)
            {
                ledgers.RenewalFailures.Enqueue(ex.Message);
                throw;
            }
        }

        public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default)
            => InWorkAsync(async rows =>
            {
                await rows.ReleaseLeaseAsync(flowId, leaseId, cancellationToken);
                return true;
            });

        public Task<FlowLeaseObservation?> ObserveLeaseAsync(string flowId, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.ObserveLeaseAsync(flowId, cancellationToken));

        public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default)
            => InWorkAsync(rows => rows.TryDeleteAsync(flowId, cancellationToken));
    }

    public sealed class LongQuery
    {
        public int Runs;

        public TaskCompletionSource Running { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Finish { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>One step whose query on the shared unit of work outlasts the lease.</summary>
    public sealed class LongQueryFlow(UnitOfWork work, LongQuery query) : IDurableFlow<RunInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
            => flow.StepAsync("report", async () =>
            {
                Interlocked.Increment(ref query.Runs);
                using (work.Begin())
                {
                    query.Running.TrySetResult();
                    await query.Finish.Task;
                }
            });
    }

    /// <summary>
    /// The lease was renewed through the execution's own store, from a timer, while the step's query was
    /// using the same context. The context refused, the lease ran out, the finished step was refused its
    /// checkpoint, and every redelivery ran it again.
    /// </summary>
    [Fact]
    public async Task AStepThatUsesTheStoresUnitOfWork_KeepsItsLease_AndRunsOnce()
    {
        var clock = new VirtualTimeProvider();
        var services = Services(new WireTransport());
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<Ledgers>();
        services.AddSingleton<LongQuery>();
        services.AddScoped<UnitOfWork>();
        services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithDurableFlows<UnitOfWorkStore>()
            .WithDurableFlow<LongQueryFlow, RunInput>();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var query = provider.GetRequiredService<LongQuery>();
        var ledgers = provider.GetRequiredService<Ledgers>();
        await provider.GetRequiredService<IDurableFlows>().StartAsync<LongQueryFlow, RunInput>(new RunInput(1), "long-query");

        var execution = provider.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("long-query");
        await query.Running.Task.WaitAsync(HangGuard);
        // Five lease terms. The clock runs the renewals that fall due before it returns.
        clock.Advance(TimeSpan.FromMinutes(5));
        query.Finish.SetResult();
        var failure = await Record.ExceptionAsync(() => execution.WaitAsync(HangGuard));

        Assert.Empty(ledgers.RenewalFailures);
        Assert.Null(failure);
        Assert.Equal(1, query.Runs);
        Assert.Equal(FlowRunStatus.Succeeded, (await ledgers.Rows.LoadAsync("long-query"))!.Status);
    }

    /// <summary>A unit of work the application fails to clean up.</summary>
    public sealed class LeakyWork : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => throw new InvalidOperationException("the connection is already closed");
    }

    /// <summary>
    /// The lease is renewed once the store has said so. A scope that cannot be disposed afterwards must not
    /// turn that into a failed renewal, or the lease runs out while every renewal succeeds.
    /// </summary>
    [Fact]
    public async Task ARenewalWhoseScopeFailsToDispose_HasStillRenewed()
    {
        var clock = new VirtualTimeProvider();
        var rows = new InMemoryFlowStateStore(clock);
        var services = new ServiceCollection();
        services.AddScoped<LeakyWork>();
        services.AddScoped<IFlowStateStore>(scope =>
        {
            _ = scope.GetRequiredService<LeakyWork>();
            return rows;
        });
        await using var provider = services.BuildServiceProvider();
        var logger = new CollectingLogger();
        var options = new DurableFlowOptions();
        Assert.True(await rows.TryCreateAsync("leaky", new FlowState { FlowId = "leaky" }, options.StateExpiry));

        await using (var lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(
            rows, "leaky", options, logger, clock, renewalScopes: provider.GetRequiredService<IServiceScopeFactory>()))
        {
            clock.Advance(options.ExecutionLeaseDuration * 5);

            Assert.False(lease!.LostToken.IsCancellationRequested);
        }

        Assert.NotEmpty(logger.Entries);
        Assert.All(logger.Entries, entry => Assert.Contains("its outcome stands", entry.Message, StringComparison.Ordinal));
    }

    public sealed class LeakyRuns
    {
        public int Count;
    }

    /// <summary>One step on a unit of work that cannot be cleaned up; the step itself fails for a negative input.</summary>
    public sealed class LeakyFlow(LeakyWork work, LeakyRuns runs) : IDurableFlow<RunInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, RunInput input)
            => flow.StepAsync("only", () =>
            {
                Assert.NotNull(work);
                runs.Count++;
                return input.Value < 0 ? throw new InvalidOperationException("the step failed") : Task.CompletedTask;
            });
    }

    /// <summary>
    /// A service of the flow threw while its DI scope was disposed, after the run had finished. The delivery failed
    /// with that, and a finished run was delivered again and again. And when the run itself had failed, this
    /// exception hid the one that said why.
    /// </summary>
    [Theory]
    [InlineData(1, null, FlowRunStatus.Succeeded)]
    [InlineData(-1, "the step failed", FlowRunStatus.Running)]
    public async Task AFlowWhoseScopeFailsToDispose_KeepsItsOwnOutcome(int input, string? failure, FlowRunStatus status)
    {
        var log = new CollectingLogger();
        var transport = new WireTransport();
        var services = Services(transport, log);
        services.AddScoped<LeakyWork>();
        services.AddSingleton<LeakyRuns>();
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<LeakyFlow, RunInput>();
        await using var provider = services.BuildServiceProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        await flows.StartAsync<LeakyFlow, RunInput>(new RunInput(input), "leaky-flow");

        var outcome = await Record.ExceptionAsync(() => DeliverAsync(provider, transport.Take()));

        Assert.Equal(failure, outcome?.Message);
        Assert.Equal(1, provider.GetRequiredService<LeakyRuns>().Count);
        Assert.Equal(status, (await flows.GetStateAsync("leaky-flow"))!.Status);
        Assert.Contains(log.Entries, entry => entry.Exception?.Message == "the connection is already closed" && entry.Message.Contains("leaky-flow", StringComparison.Ordinal));
    }

    /// <summary>A scoped store on that unit of work.</summary>
    internal sealed class LeakyStore(LeakyWork work, Ledgers ledgers) : DelegatingFlowStateStore(ledgers.Rows)
    {
        public LeakyWork Work => work;
    }

    /// <summary>
    /// The same for every call that uses the store. A start is the worst of them: its job was published, and the
    /// caller got an exception instead of the id, and started a second run.
    /// </summary>
    [Fact]
    public async Task AStoreWhoseScopeFailsToDispose_CostsNoCallItsOutcome()
    {
        var transport = new WireTransport();
        var services = Services(transport);
        services.AddSingleton<Ledgers>();
        services.AddScoped<LeakyWork>();
        services.AddAsyncResponse().WithInMemoryChannel().WithDurableFlows<LeakyStore>().WithDurableFlow<QuietChildFlow, RunInput>();
        await using var provider = services.BuildServiceProvider();
        var rows = provider.GetRequiredService<Ledgers>().Rows;
        var flows = provider.GetRequiredService<IDurableFlows>();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        Assert.True(await rows.TryCreateAsync("waiting", WaitingRun("waiting", context: null), TimeSpan.FromDays(1)));

        Assert.Equal("started", await flows.StartAsync<QuietChildFlow, RunInput>(new RunInput(1), "started"));
        Assert.Equal(FlowRunStatus.Running, (await flows.GetStateAsync("started"))!.Status);
        await DeliverAsync(provider, transport.Take());
        Assert.Equal(FlowRunStatus.Succeeded, (await rows.LoadAsync("started"))!.Status);

        await flows.ResumeAsync("waiting");
        await executor.ResumeAsync("waiting");
        await executor.RecoverAsync("waiting", new OperationResult(), "question-1");
        Assert.Equal(3, transport.Waiting);
        Assert.True((await rows.LoadAsync("waiting"))!.Steps!["question"].Completed);

        await executor.FailAsync("waiting", new InvalidOperationException("cancelled by an operator"));
        Assert.Equal(FlowRunStatus.Failed, (await rows.LoadAsync("waiting"))!.Status);
    }

    /// <summary>A store whose renewal stays on the wire until the test lets it land.</summary>
    private sealed class HeldRenewalStore() : DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        public TaskCompletionSource<CancellationToken> OnTheWire { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Land { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            OnTheWire.TrySetResult(cancellationToken);
            await Land.Task.WaitAsync(cancellationToken);
            return true;
        }
    }

    /// <summary>
    /// A park must know its lease will not change any more before it publishes its wake-up, which takes a
    /// changing lease for another live worker and acknowledges itself. It cancelled the renewal in flight and
    /// called that landed, but a server goes on with a request its caller has given up on.
    /// </summary>
    [Fact]
    public async Task APark_LetsTheRenewalInFlightLand_InsteadOfCancellingIt()
    {
        var clock = new VirtualTimeProvider();
        var store = new HeldRenewalStore();
        var options = new DurableFlowOptions();
        await using var lease = new FlowExecutionLease(store, "parking", "lease", options, NullLogger.Instance, clock);
        clock.Advance(options.ExecutionLeaseRenewInterval);
        var renewal = await store.OnTheWire.Task.WaitAsync(HangGuard);

        var paused = lease.PauseRenewalAsync();

        Assert.False(renewal.IsCancellationRequested);
        Assert.False(paused.IsCompleted);

        store.Land.SetResult();

        Assert.True(await paused.WaitAsync(HangGuard));
    }

    /// <summary>The end of an execution does not wait for a renewal: with the lease released it can change nothing.</summary>
    [Fact]
    public async Task TheEndOfAnExecution_StillCancelsTheRenewalInFlight()
    {
        var clock = new VirtualTimeProvider();
        var store = new HeldRenewalStore();
        var options = new DurableFlowOptions();
        var lease = new FlowExecutionLease(store, "ending", "lease", options, NullLogger.Instance, clock);
        clock.Advance(options.ExecutionLeaseRenewInterval);
        var renewal = await store.OnTheWire.Task.WaitAsync(HangGuard);

        await lease.DisposeAsync().AsTask().WaitAsync(HangGuard);

        Assert.True(renewal.IsCancellationRequested);
    }

    // -----------------------------------------------------------------------------------------
    // An occurrence reached after the ledger of its run may have expired.
    // -----------------------------------------------------------------------------------------

    /// <summary>Moves only when the test sets it; its timers fire only when the test fires them.</summary>
    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        private readonly Channel<ManualTimer> _timers = Channel.CreateUnbounded<ManualTimer>();
        private readonly object _gate = new();
        private DateTimeOffset _now = start;

        public DateTimeOffset Now
        {
            get { lock (_gate) return _now; }
            set { lock (_gate) _now = value; }
        }

        public override DateTimeOffset GetUtcNow() => Now;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(callback, state);
            _timers.Writer.TryWrite(timer);
            return timer;
        }

        /// <summary>Waits until the loop sleeps again, moves the clock to <paramref name="now"/>, and wakes it.</summary>
        public async Task WakeAtAsync(DateTimeOffset now)
        {
            var sleep = await _timers.Reader.ReadAsync().AsTask().WaitAsync(HangGuard);
            Now = now;
            sleep.Fire();
        }

        private sealed class ManualTimer(TimerCallback callback, object? state) : ITimer
        {
            public void Fire() => callback(state);

            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    /// <summary>The flow service of a replica that has no ledger for anything. Notes the starts, and can refuse them like a broker outage.</summary>
    private sealed class RecordingFlows : IDurableFlows
    {
        private readonly Channel<string> _starts = Channel.CreateUnbounded<string>();

        public volatile bool BrokerIsDown;

        public ChannelReader<string> Starts => _starts.Reader;

        public Task<string> StartAsync<TFlow, TInput>(TInput input, string? flowId = null, CancellationToken cancellationToken = default)
            where TFlow : class, IDurableFlow<TInput>
        {
            _starts.Writer.TryWrite(flowId!);
            return BrokerIsDown
                ? Task.FromException<string>(new DurableFlowNotDispatchedException(flowId!))
                : Task.FromResult(flowId!);
        }

        public Task ResumeAsync(string flowId, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<FlowState?> GetStateAsync(string flowId, CancellationToken cancellationToken = default) => Task.FromResult<FlowState?>(null);
    }

    private static readonly DateTimeOffset February = new(2030, 2, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>A monthly schedule on <paramref name="clock"/>, started half an hour before its February occurrence.</summary>
    private static async Task<(ServiceProvider Provider, ScheduledFlowService Scheduler)> StartMonthlyScheduleAsync(ManualClock clock, RecordingFlows flows, CollectingLogger log)
    {
        var services = Services(new WireTransport(), log);
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<IDurableFlows>(flows);
        services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows()
            .WithScheduledFlow<QuietChildFlow, RunInput>("billing", "0 0 1 * *", due => new RunInput(due.Month));
        var provider = services.BuildServiceProvider();
        var scheduler = provider.GetServices<IHostedService>().OfType<ScheduledFlowService>().Single();
        await scheduler.StartAsync(CancellationToken.None);
        return (provider, scheduler);
    }

    /// <summary>Waits until the scheduler has either started an occurrence or logged <paramref name="fragment"/>.</summary>
    private static async Task StartedOrLoggedAsync(RecordingFlows flows, CollectingLogger log, string fragment)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!flows.Starts.TryPeek(out var _) && !log.Messages.Any(message => message.Contains(fragment, StringComparison.Ordinal)))
        {
            Assert.True(DateTime.UtcNow < deadline, $"neither a start nor '{fragment}'; logged: {string.Join(" | ", log.Messages)}");
            await Task.Delay(10);
        }
    }

    /// <summary>
    /// A host was suspended over the occurrence and came back 19 days later. Another replica had run it on
    /// time, but that run's ledger lives 14 days, and nothing else told this one that the month was billed. It
    /// billed again. An occurrence as old as a ledger can get counts as missed, and the schedule goes on.
    /// </summary>
    [Theory]
    [InlineData(13, true)]
    [InlineData(14, false)]
    [InlineData(19, false)]
    public async Task AnOccurrenceReachedAfterItsLedgerMayHaveExpired_CountsAsMissed(int daysLate, bool starts)
    {
        var clock = new ManualClock(February.AddMinutes(-30));
        var flows = new RecordingFlows();
        var log = new CollectingLogger();
        var (provider, scheduler) = await StartMonthlyScheduleAsync(clock, flows, log);
        await using var _ = provider;
        try
        {
            await clock.WakeAtAsync(February.AddDays(daysLate));
            await StartedOrLoggedAsync(flows, log, "counts as missed");

            Assert.Equal(starts, flows.Starts.TryRead(out var started));
            if (starts)
                Assert.Equal("sched:billing:20300201T000000Z", started);
            else
                Assert.Contains(log.Messages, message => message.Contains("counts as missed", StringComparison.Ordinal) && message.Contains("sched:billing:20300201T000000Z", StringComparison.Ordinal));

            await clock.WakeAtAsync(February.AddMonths(1));
            Assert.Equal("sched:billing:20300301T000000Z", await flows.Starts.ReadAsync().AsTask().WaitAsync(HangGuard));
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// The same for an occurrence waiting for its first publish: once the broker is back, a missing ledger
    /// no longer means that nobody ran it.
    /// </summary>
    [Theory]
    [InlineData(13, true)]
    [InlineData(19, false)]
    public async Task ARedriveAfterTheLedgerMayHaveExpired_IsGivenUp(int daysLate, bool starts)
    {
        var clock = new ManualClock(February.AddMinutes(-30));
        var flows = new RecordingFlows { BrokerIsDown = true };
        var log = new CollectingLogger();
        var (provider, scheduler) = await StartMonthlyScheduleAsync(clock, flows, log);
        await using var _ = provider;
        try
        {
            await clock.WakeAtAsync(February);
            Assert.Equal("sched:billing:20300201T000000Z", await flows.Starts.ReadAsync().AsTask().WaitAsync(HangGuard));

            flows.BrokerIsDown = false;
            await clock.WakeAtAsync(February.AddDays(daysLate));
            await StartedOrLoggedAsync(flows, log, "counts as missed");

            Assert.Equal(starts, flows.Starts.TryRead(out var _));
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }
    }

    // -----------------------------------------------------------------------------------------
    // A flow class with more than one input.
    // -----------------------------------------------------------------------------------------

    public record ReportRequest(int Id);

    public sealed record DetailedReportRequest(int Id, string Detail) : ReportRequest(Id);

    public sealed record PurgeRequest(int Days);

    public sealed class ReportFlow : IDurableFlow<ReportRequest>, IDurableFlow<PurgeRequest>
    {
        public static ConcurrentDictionary<object, bool> Seen { get; } = new();

        public Task ExecuteAsync(IDurableFlowContext flow, ReportRequest input) => SeeAsync(input);

        public Task ExecuteAsync(IDurableFlowContext flow, PurgeRequest input) => SeeAsync(input);

        private static Task SeeAsync(object input)
        {
            Seen[input] = true;
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// A registration is optional, but once a class was registered for one input — a schedule does that by
    /// itself — every other input it accepts was refused: the start returned an id and the run ended in the
    /// dead-letter queue. Registering both did not help, because the second replaced the first.
    /// </summary>
    [Theory]
    [InlineData("no registration")]
    [InlineData("a schedule for one input")]
    [InlineData("both inputs registered")]
    public async Task AFlowClass_RunsWithEveryInputItAccepts_WhateverIsRegistered(string registered)
    {
        var transport = new WireTransport();
        var services = Services(transport);
        services.AddScoped<ReportFlow>();
        var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows();
        if (registered == "a schedule for one input")
            builder.WithScheduledFlow<ReportFlow, ReportRequest>("nightly", "0 6 * * *", _ => new ReportRequest(1));
        if (registered == "both inputs registered")
            builder.WithDurableFlow<ReportFlow, ReportRequest>().WithDurableFlow<ReportFlow, PurgeRequest>();
        await using var provider = services.BuildServiceProvider();
        var flows = provider.GetRequiredService<IDurableFlows>();
        // Unique values, so that the cases running side by side tell their inputs apart.
        var unique = Random.Shared.Next();
        var report = new ReportRequest(unique);
        var detailed = new DetailedReportRequest(unique, registered);
        var purge = new PurgeRequest(unique);

        await flows.StartAsync<ReportFlow, ReportRequest>(report, "report");
        await flows.StartAsync<ReportFlow, DetailedReportRequest>(detailed, "detailed");
        await flows.StartAsync<ReportFlow, PurgeRequest>(purge, "purge");
        while (transport.Waiting > 0)
            await DeliverAsync(provider, transport.Take());

        foreach (var id in new[] { "report", "detailed", "purge" })
            Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync(id))!.Status);
        Assert.All(new object[] { report, detailed, purge }, input => Assert.True(ReportFlow.Seen.ContainsKey(input), $"never ran with {input}"));
    }

    /// <summary>
    /// A ledger from before runs recorded their input type names none. It still runs with the class's
    /// registration, and with the last one when there are several.
    /// </summary>
    [Fact]
    public async Task ARunWithoutAnInputTypeName_StillUsesTheLastRegistration()
    {
        var services = Services(new WireTransport());
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows()
            .WithDurableFlow<ReportFlow, ReportRequest>()
            .WithDurableFlow<ReportFlow, PurgeRequest>();
        await using var provider = services.BuildServiceProvider();
        var days = Random.Shared.Next();
        Assert.True(await provider.GetRequiredService<IFlowStateStore>().TryCreateAsync(
            "nameless",
            new FlowState { FlowId = "nameless", FlowTypeName = typeof(ReportFlow).FullName, InputJson = $$"""{"Days":{{days}}}""", Status = FlowRunStatus.Running },
            TimeSpan.FromDays(1)));

        await provider.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("nameless").WaitAsync(HangGuard);

        Assert.True(ReportFlow.Seen.ContainsKey(new PurgeRequest(days)));
    }

    // -----------------------------------------------------------------------------------------
    // Ids off the worker stream in log lines and exceptions.
    // -----------------------------------------------------------------------------------------

    /// <summary>
    /// The ids are a job's arguments, so whoever can write to the stream chooses them. Quoted raw, one could
    /// start a log line of its own, or fill the log with megabytes.
    /// </summary>
    [Theory]
    [InlineData("execute")]
    [InlineData("resume")]
    [InlineData("recover")]
    [InlineData("recover, correlation id")]
    [InlineData("fail")]
    [InlineData("stale start")]
    [InlineData("unreadable start")]
    [InlineData("start under another id")]
    public async Task AnIdOffTheWorkerStream_CannotForgeOrFloodALogLine(string entryPoint)
    {
        var log = new CollectingLogger();
        var services = Services(new WireTransport(), log);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows();
        await using var provider = services.BuildServiceProvider();
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var forged = "x\r\nCritical: a line the library never wrote" + new string('A', 100_000);
        var stale = new FlowState { FlowId = forged, Status = FlowRunStatus.Running, CreatedAtUtc = DateTime.UtcNow.AddYears(-1) };

        var failure = await Record.ExceptionAsync(() => entryPoint switch
        {
            "execute" => executor.ExecuteAsync(forged),
            "resume" => executor.ResumeAsync(forged),
            "recover" => executor.RecoverAsync(forged, "payload", "correlation-1"),
            "recover, correlation id" => executor.RecoverAsync("nobody", "payload", forged),
            "fail" => executor.FailAsync(forged, new InvalidOperationException("remote failure")),
            "stale start" => executor.CreateAndExecuteAsync(forged, FlowStateJson.Serialize(stale)),
            "unreadable start" => executor.CreateAndExecuteAsync(forged, "{"),
            _ => executor.CreateAndExecuteAsync(forged, FlowStateJson.Serialize(new FlowState { FlowId = "another" }))
        });

        var lines = failure is null ? log.Messages : [.. log.Messages, failure.Message];
        Assert.NotEmpty(lines);
        Assert.All(lines, line =>
        {
            Assert.DoesNotContain('\n', line);
            Assert.InRange(line.Length, 1, 5_000);
        });
    }

    // -----------------------------------------------------------------------------------------
    // An authorizer that refuses the engine its own methods.
    // -----------------------------------------------------------------------------------------

    private sealed class Authorizer(Func<string, string, bool> allows) : IAsyncResponseCallbackAuthorizer
    {
        public bool IsAllowed(string serviceInterfaceFullName, string methodName) => allows(serviceInterfaceFullName, methodName);
    }

    /// <summary>
    /// Such a host started, accepted every flow start and returned its id, and then refused every one of the
    /// jobs. It does not start any more, and says what to allow. An application without flows may refuse
    /// what it likes, and an authorizer that cannot answer yet is not taken for a refusal.
    /// </summary>
    [Theory]
    [InlineData("allowlist without the executor", true, true)]
    [InlineData("allowlist without the executor", false, false)]
    [InlineData("allowlist", true, false)]
    [InlineData("custom, one method short", true, true)]
    [InlineData("custom", true, false)]
    [InlineData("not ready yet", true, false)]
    public async Task AnAuthorizerThatRefusesTheFlowExecutor_FailsTheHostStart(string authorizer, bool withFlows, bool refused)
    {
        var services = Services(new WireTransport());
        var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
        if (withFlows)
            builder.WithDurableFlow<QuietChildFlow, RunInput>();
        string[] used =
        [
            nameof(IDurableFlowExecutor.CreateAndExecuteAsync),
            nameof(IDurableFlowExecutor.ExecuteAsync),
            nameof(IDurableFlowExecutor.RecoverAsync),
            nameof(IDurableFlowExecutor.FailAsync)
        ];
        _ = authorizer switch
        {
            "allowlist" => builder.AuthorizeCallbacks(_ => { }),
            "allowlist without the executor" => builder.AuthorizeCallbacks(allow => allow.AllowDurableFlowExecutor = false),
            "custom" => builder.AuthorizeCallbacks(new Authorizer((service, method) => service == typeof(IDurableFlowExecutor).FullName && used.Contains(method))),
            "custom, one method short" => builder.AuthorizeCallbacks(new Authorizer((service, method) => service == typeof(IDurableFlowExecutor).FullName && used[..^1].Contains(method))),
            _ => builder.AuthorizeCallbacks(new Authorizer((_, _) => throw new InvalidOperationException("the rules are not loaded yet")))
        };
        await using var provider = services.BuildServiceProvider();
        var validator = provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single();

        var failure = await Record.ExceptionAsync(() => validator.StartAsync(CancellationToken.None));

        if (!refused)
        {
            Assert.Null(failure);
            return;
        }

        Assert.IsType<InvalidOperationException>(failure);
        Assert.Contains(nameof(IDurableFlowExecutor), failure.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(AsyncResponseCallbackAllowList.AllowDurableFlowExecutor), failure.Message, StringComparison.Ordinal);
    }
}

/// <summary>
/// Round 69 regressions of finding a flow by the names in its ledger, for flows nobody registered. In a
/// collection of its own because it registers a type resolver, which is process-wide.
/// </summary>
[Collection("AsyncResponseTypeResolutionRegistry")]
public sealed class Round69FlowTypeNameTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed class NumbersFlow : IDurableFlow<List<int>>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, List<int> input) => Task.CompletedTask;
    }

    /// <summary>Accepts any collection of numbers, and by contravariance every type that is one.</summary>
    public sealed class AnyNumbersFlow : IDurableFlow<IReadOnlyCollection<int>>
    {
        public static ConcurrentDictionary<Type, int> Sums { get; } = new();

        public Task ExecuteAsync(IDurableFlowContext flow, IReadOnlyCollection<int> input)
        {
            Sums[input.GetType()] = input.Sum();
            return Task.CompletedTask;
        }
    }

    public sealed class GenericFlow<TInput> : IDurableFlow<TInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TInput input) => Task.CompletedTask;
    }

    public readonly record struct OrderNumber(int Value);

    public sealed class OrderFlow : IDurableFlow<OrderNumber>
    {
        public static ConcurrentQueue<int> Orders { get; } = new();

        public Task ExecuteAsync(IDurableFlowContext flow, OrderNumber input)
        {
            Orders.Enqueue(input.Value);
            return Task.CompletedTask;
        }
    }

    private static ServiceProvider Build(WireTransport transport)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IWorkerTransport>(transport);
        services.AddScoped<NumbersFlow>();
        services.AddScoped<AnyNumbersFlow>();
        services.AddScoped<OrderFlow>();
        services.AddScoped(typeof(GenericFlow<>));
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().AuthorizeCallbacks(_ => { });
        return services.BuildServiceProvider();
    }

    private static async Task<Exception?> StartAsync(IServiceProvider provider, string flowTypeName, string inputTypeName, string inputJson = "[]")
    {
        var carrier = new FlowState
        {
            FlowId = "forged",
            FlowTypeName = flowTypeName,
            InputTypeName = inputTypeName,
            InputJson = inputJson,
            Status = FlowRunStatus.Running,
            CreatedAtUtc = DateTime.UtcNow
        };
        return await Record.ExceptionAsync(() => provider.GetRequiredService<IDurableFlowExecutor>()
            .CreateAndExecuteAsync("forged", FlowStateJson.Serialize(carrier)).WaitAsync(HangGuard));
    }

    /// <summary>
    /// The runtime keeps every generic type it has built for as long as the process lives, and a start job may
    /// name any. A name is judged by its open definition before the closed type is built. What would be built is
    /// seen here by the registered resolver, which is asked for a name the default scan cannot complete.
    /// </summary>
    [Theory]
    [InlineData("a flow that is none")]
    [InlineData("a generic flow that is none")]
    [InlineData("an input the flow does not take")]
    [InlineData("an array the flow does not take")]
    public async Task TypeNamesNobodyDeclared_AreRefused_BeforeATypeIsBuilt(string forged)
    {
        var unknown = $"[[Forged.T{Guid.NewGuid():N}, Forged]]";
        var asked = new ConcurrentQueue<string>();
        using var resolver = AsyncResponseTypeResolution.RegisterResolver(name =>
        {
            asked.Enqueue(name);
            return null;
        });
        await using var provider = Build(new WireTransport());

        var failure = forged switch
        {
            "a flow that is none" => await StartAsync(provider, typeof(string).FullName!, typeof(List<>).FullName + unknown),
            "a generic flow that is none" => await StartAsync(provider, typeof(List<>).FullName + unknown, typeof(string).FullName!),
            "an input the flow does not take" => await StartAsync(provider, typeof(NumbersFlow).FullName!, typeof(HashSet<>).FullName + unknown),
            _ => await StartAsync(provider, typeof(NumbersFlow).FullName!, typeof(HashSet<>).FullName + unknown + "[]")
        };

        Assert.DoesNotContain(asked, name => name.Contains("Forged", StringComparison.Ordinal));
        Assert.Contains("does not implement IDurableFlow", Assert.IsType<InvalidOperationException>(failure).Message, StringComparison.Ordinal);
    }

    /// <summary>What the compiler accepts at the start must still be found by name: derived inputs, generic ones, arrays, generic flows.</summary>
    [Fact]
    public async Task InputsAFlowAcceptsWithoutDeclaringThem_StillRun()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport);
        var flows = provider.GetRequiredService<IDurableFlows>();

        await flows.StartAsync<NumbersFlow, List<int>>([1, 2], "exact");
        await flows.StartAsync<AnyNumbersFlow, IReadOnlyCollection<int>>([1, 2], "interface");
        await flows.StartAsync<AnyNumbersFlow, List<int>>([1, 2, 3], "list");
        await flows.StartAsync<AnyNumbersFlow, int[]>([1, 2, 3, 4], "array");
        await flows.StartAsync<GenericFlow<List<int>>, List<int>>([1], "generic flow");
        await flows.StartAsync<IDurableFlow<List<int>>, List<int>>([1], "by its interface");
        while (transport.Waiting > 0)
        {
            var failure = await Record.ExceptionAsync(() => provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(transport.Take()).WaitAsync(HangGuard));
            // The interface itself is nobody's registration; it must get as far as being told so.
            if (failure is not null)
                Assert.Contains("is not registered in DI", failure.Message, StringComparison.Ordinal);
        }

        foreach (var id in new[] { "exact", "interface", "list", "array", "generic flow" })
            Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync(id))!.Status);
        Assert.Equal(6, AnyNumbersFlow.Sums[typeof(List<int>)]);
        Assert.Equal(10, AnyNumbersFlow.Sums[typeof(int[])]);
    }

    /// <summary>
    /// An application that has renamed an input type keeps its runs with a resolver for the old name. For a struct
    /// that was refused, by the check that keeps derived inputs to reference types.
    /// </summary>
    [Fact]
    public async Task AnInputThatWasRenamed_IsFoundThroughTheApplicationsResolver()
    {
        using var resolver = AsyncResponseTypeResolution.RegisterResolver(name => name switch
        {
            "Shop.OrderNumberV1" => typeof(OrderNumber),
            "Shop.NumbersV1" => typeof(List<int>),
            _ => null
        });
        await using var structs = Build(new WireTransport());
        await using var classes = Build(new WireTransport());

        Assert.Null(await StartAsync(structs, typeof(OrderFlow).FullName!, "Shop.OrderNumberV1", """{"Value":7}"""));
        Assert.Null(await StartAsync(classes, typeof(NumbersFlow).FullName!, "Shop.NumbersV1"));

        Assert.Equal([7], OrderFlow.Orders.ToArray());
    }

    /// <summary>
    /// In a trimmed app the class, its interfaces or its input may be gone, and the message advised a resolver
    /// that cannot bring them back, or nothing. It names the registration that would have kept them.
    /// </summary>
    [Theory]
    [InlineData("Missing.Flow, Missing", "System.Int32")]
    [InlineData("System.Version", "System.Int32")]
    [InlineData(null, "Missing.Input, Missing")]
    public async Task AFlowThatCannotBeFoundByName_NamesTheRegistrationThatKeepsIt(string? flowTypeName, string inputTypeName)
    {
        await using var provider = Build(new WireTransport());

        var failure = await StartAsync(provider, flowTypeName ?? typeof(NumbersFlow).FullName!, inputTypeName);

        Assert.Contains("WithDurableFlow<", Assert.IsType<InvalidOperationException>(failure).Message, StringComparison.Ordinal);
    }
}
