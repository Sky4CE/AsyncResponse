using System.Transactions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, flow code that holds a <see cref="TransactionScope"/> around a wait. The exception that
/// suspends the run leaves the scope without completing it, and what has joined the scope is rolled back.
/// The transport here takes part in transactions, like those of PostgreSQL and SQL Server.
/// </summary>
public sealed class Round69FlowTransactionTests
{
    private const string FlowId = "r69-scope";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The delivery is acknowledged, so the wake-up has to be there. Before, it was rolled back with the
    /// scope, and nothing ever woke the run again. What flow code itself publishes in a step still goes with
    /// the scope. (The row "this thread" passes before: a wait has mostly left that thread by the time it
    /// publishes. For the wake-ups that stay on it see below.)
    /// </summary>
    [Theory]
    [InlineData("timer", "async flow")]
    [InlineData("timer", "this thread")]
    [InlineData("timer", "complete already")]
    [InlineData("timer in hops", "async flow")]
    [InlineData("child flow", "async flow")]
    [InlineData("timer at host stop", "async flow")]
    [InlineData("answer at host stop", "async flow")]
    public async Task ARunSuspendedInsideAScope_IsWokenAgain(string wait, string scope)
    {
        var clock = new VirtualTimeProvider();
        var queue = new JoiningQueue(delays: wait == "timer");
        using var host = new StoppingHost();
        var script = new Script(wait, scope);
        var waiting = new WaitObserver();
        await using var provider = Build(clock, queue, services => services
            .AddSingleton<IHostApplicationLifetime>(host)
            .AddSingleton(script)
            .AddSingleton<IDurableFlowExecutionObserver>(waiting));
        var ledgers = provider.GetRequiredService<IFlowStateStore>();
        await CreateAsync(ledgers, FlowId);
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        var delivery = scope == "this thread"
            ? OnAThreadOfItsOwnAsync(() => executor.ExecuteAsync(FlowId))
            : executor.ExecuteAsync(FlowId);
        if (wait.EndsWith("at host stop", StringComparison.Ordinal))
        {
            Assert.True(await waiting.Waits.WaitAsync(Guard), "the flow never came to wait");
            host.StopApplication();
            // The moment passes in which a wait may still get its answer.
            clock.Advance(TimeSpan.FromSeconds(5));
        }
        else if (wait == "timer in hops")
        {
            await WaitForArmedTimerAsync(clock, TimeSpan.FromMinutes(15));
            clock.Advance(TimeSpan.FromMinutes(15));
        }

        await delivery.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Running, (await ledgers.LoadAsync(FlowId))!.Status);
        Assert.True(queue.Jobs.Contains(nameof(IDurableFlowExecutor.ExecuteAsync)), "the delivery is acknowledged, and nothing is queued that would wake the run again");
        Assert.Equal(scope == "complete already", queue.Jobs.Contains(nameof(INotifier.NotifyAsync)));
    }

    /// <summary>
    /// What an execution can only record once it has lost its lease, it records right before an exception ends
    /// the attempt. So that is no part of the scope either, whatever the store does about transactions.
    /// Before, a store that joins them forgot the response, or that the request was never sent.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARecordMadeWithoutTheLease_IsNoPartOfTheScope(bool neverSent)
    {
        var clock = new VirtualTimeProvider();
        var queue = new JoiningQueue(delays: true);
        await using var provider = Build(clock, queue);
        var store = new NotingStore(new InMemoryFlowStateStore(clock)) { AppliesTheBreadcrumbAndThrows = neverSent };
        var state = await CreateAsync(store, FlowId);
        await using var lease = await AcquireAsync(store, FlowId, Options(), clock);
        var flow = CreateContext(provider, state, store, lease, Options(), clock, queue);
        string? correlationId = null;

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var awaiting = flow.AwaitStepAsync<OperationResult>("remote", id =>
            {
                correlationId = id;
                store.RefusesFencedWrites = true;
                return Task.CompletedTask;
            }, timeout: TimeSpan.FromDays(7));
            if (!neverSent)
                await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "the answer" }, correlationId!);
            await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => awaiting.WaitAsync(Guard));
        }

        var step = (await store.LoadAsync(FlowId))!.Steps!["remote"];
        Assert.True(neverSent ? step.Faulted : step.Completed);
        Assert.Equal([false], store.JoinedWithoutALease);
    }

    /// <summary>
    /// The engine's other wake-ups, called for inside a transaction that is rolled back. The ledger keeps what
    /// was recorded there, so the run it concerns has to be woken as well. Before, a parent waited for good
    /// for a child that had failed.
    /// </summary>
    [Theory]
    [InlineData("a child is failed", true)]
    [InlineData("a child is failed", false)]
    [InlineData("a response is recovered", true)]
    [InlineData("a response is recovered", false)]
    [InlineData("a response is recovered twice", true)]
    public async Task AWakeUpAskedForInsideAScope_StaysWhenThatIsRolledBack(string call, bool asyncFlow)
    {
        var clock = new VirtualTimeProvider();
        var queue = new JoiningQueue(delays: true);
        await using var provider = Build(clock, queue);
        var ledgers = provider.GetRequiredService<IFlowStateStore>();
        await CreateAsync(ledgers, FlowId, state => state.Steps = new()
        {
            ["remote"] = new FlowStepState
            {
                Completed = call.EndsWith("twice", StringComparison.Ordinal),
                PendingCorrelationId = call.EndsWith("twice", StringComparison.Ordinal) ? null : "cid-remote",
                PendingPayloadTypeFullName = typeof(OperationResult).FullName
            }
        });
        await CreateAsync(ledgers, $"{FlowId}:child", state => state.ParentFlowId = FlowId);
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        Task CallAsync() => call == "a child is failed"
            ? executor.FailAsync($"{FlowId}:child", new InvalidOperationException("given up by an operator"))
            : executor.RecoverAsync(FlowId, new OperationResult { Status = OperationStatus.Completed }, "cid-remote");

        if (asyncFlow)
        {
            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
                await CallAsync();
        }
        else
        {
            await OnAThreadOfItsOwnAsync(() =>
            {
                using var scope = new TransactionScope();
                var callers = Transaction.Current;
                CallAsync().GetAwaiter().GetResult();
                Assert.Equal(callers, Transaction.Current);
                return Task.CompletedTask;
            });
        }

        Assert.Equal([nameof(IDurableFlowExecutor.ExecuteAsync)], queue.Jobs);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static ServiceProvider Build(TimeProvider clock, IWorkerTransport transport, Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(clock);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options =>
            {
                options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
            })
            .WithDurableFlow<ScopedFlow, ParkInput>()
            .WithDurableFlow<ParkNoopFlow, ParkInput>();
        services.AddSingleton(transport);
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static async Task<FlowState> CreateAsync(IFlowStateStore store, string flowId, Action<FlowState>? shape = null)
    {
        var state = State(flowId);
        state.FlowTypeName = typeof(ScopedFlow).FullName;
        shape?.Invoke(state);
        Assert.True(await store.TryCreateAsync(flowId, state, TimeSpan.FromDays(14)));
        return state;
    }

    /// <summary>
    /// A scope without async flow belongs to the thread that opens it. One of its own, because that thread keeps
    /// the transaction when the scope is disposed on another.
    /// </summary>
    private static Task OnAThreadOfItsOwnAsync(Func<Task> work)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        new Thread(() =>
        {
            try
            {
                work().GetAwaiter().GetResult();
                done.SetResult();
            }
            catch (Exception ex)
            {
                done.SetException(ex);
            }
        }) { IsBackground = true }.Start();
        return done.Task;
    }

    internal sealed record Script(string Wait, string Scope);

    internal interface INotifier
    {
        Task NotifyAsync();
    }

    /// <summary>Holds a scope around its own work and around a wait.</summary>
    internal sealed class ScopedFlow(Script script, IAsyncResponseBuilder builder) : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            using var scope = new TransactionScope(script.Scope == "this thread" ? TransactionScopeAsyncFlowOption.Suppress : TransactionScopeAsyncFlowOption.Enabled);
            await flow.StepAsync("notify", () => builder.EnqueueWorkerAsync<INotifier>(notifier => notifier.NotifyAsync()));
            if (script.Scope == "complete already")
                scope.Complete();

            await (script.Wait switch
            {
                "child flow" => flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("child", input),
                "answer at host stop" => flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7)),
                _ => flow.DelayAsync("pause", TimeSpan.FromDays(3))
            });
        }
    }

    internal sealed class WaitObserver : IDurableFlowExecutionObserver
    {
        public SemaphoreSlim Waits { get; } = new(0);

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            Waits.Release();
            return default;
        }
    }

    /// <summary>A queue whose publishes join the transaction that is ambient, and are gone when it rolls back.</summary>
    private sealed class JoiningQueue(bool delays) : IDelayedWorkerTransport, IWorkerTransportInFlightLimit
    {
        private readonly List<string> _jobs = [];

        /// <summary>The methods that the queued jobs call.</summary>
        public IReadOnlyList<string> Jobs
        {
            get { lock (_jobs) return [.. _jobs]; }
        }

        public TimeSpan MaxPublishDelay => delays ? TimeSpan.FromDays(30) : TimeSpan.Zero;

        public TimeSpan? MaxInFlightDuration => delays ? null : TimeSpan.FromMinutes(30);

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => PublishAsync(job, cancellationToken);

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            // Reading it throws while a scope is complete and not disposed yet, as it does in the drivers.
            if (Transaction.Current is { } transaction)
                transaction.EnlistVolatile(new Row(this, job.Call.MethodName!), EnlistmentOptions.None);
            else
                Add(job.Call.MethodName!);
            return Task.CompletedTask;
        }

        private void Add(string method)
        {
            lock (_jobs)
                _jobs.Add(method);
        }

        private sealed class Row(JoiningQueue queue, string method) : IEnlistmentNotification
        {
            public void Prepare(PreparingEnlistment preparingEnlistment) => preparingEnlistment.Prepared();

            public void Commit(Enlistment enlistment)
            {
                queue.Add(method);
                enlistment.Done();
            }

            public void Rollback(Enlistment enlistment) => enlistment.Done();

            public void InDoubt(Enlistment enlistment) => enlistment.Done();
        }
    }

    /// <summary>Costs an execution its lease, and notes for each write without one whether it would join a transaction.</summary>
    private sealed class NotingStore(IFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        public bool AppliesTheBreadcrumbAndThrows { get; init; }

        public volatile bool RefusesFencedWrites;

        public List<bool> JoinedWithoutALease { get; } = [];

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (leaseId is null)
                JoinedWithoutALease.Add(Transaction.Current is not null);
            else if (RefusesFencedWrites)
                throw new InvalidOperationException("the flow store refuses the write"); // no outage, which would be repeated

            var written = await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
            if (leaseId is not null && AppliesTheBreadcrumbAndThrows)
                throw new InvalidOperationException("the flow store refuses the write");
            return written;
        }
    }
}
