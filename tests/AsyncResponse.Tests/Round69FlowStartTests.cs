using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using System.Transactions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69 regressions of how work gets into the flow engine: a start inside the caller's transaction,
/// inputs and arguments JSON cannot carry, and start jobs that claim progress nobody made.
/// </summary>
public sealed class Round69FlowStartTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed record OrderInput(int Order);

    /// <summary>What the flows of this file have done.</summary>
    public sealed class Effects
    {
        public int Runs;
        public int Authorizations;
        public int Shipments;
        public int FraudChecks;
        public int Payouts;
    }

    public sealed class ShipFlow(Effects effects) : IDurableFlow<OrderInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
        {
            Interlocked.Increment(ref effects.Runs);
            return Task.CompletedTask;
        }
    }

    /// <summary>A broker: keeps the wire form only. Notes the transaction each publish runs in, and can refuse publishes.</summary>
    internal class WireTransport : IWorkerTransport
    {
        private readonly ConcurrentQueue<string> _wire = new();
        private int _attempts;

        /// <summary>How many publishes fail before the first one that does not.</summary>
        public int Failures { get; init; }

        public Exception Failure { get; } = new InvalidOperationException("chosen as the deadlock victim");

        public int Attempts => Volatile.Read(ref _attempts);

        /// <summary>The ambient transaction of the last publish.</summary>
        public string? Transaction { get; private set; }

        public int Waiting => _wire.Count;

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            Transaction = AmbientTransaction();
            if (Interlocked.Increment(ref _attempts) <= Failures)
                return Task.FromException(Failure);

            _wire.Enqueue(AsyncResponseJson.Serialize(job));
            return Task.CompletedTask;
        }

        public string Take()
        {
            Assert.True(_wire.TryDequeue(out var job), "nothing was published");
            return job!;
        }
    }

    /// <summary>Notes the transaction each call runs in, and answers from another thread, as a store with I/O does.</summary>
    internal sealed class ObservedStore() : DelegatingFlowStateStore(new InMemoryFlowStateStore())
    {
        public ConcurrentQueue<(string Member, string? Transaction)> Calls { get; } = new();

        private async Task NoteAsync(string member)
        {
            Calls.Enqueue((member, AmbientTransaction()));
            await Task.Yield();
        }

        public override async Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        {
            await NoteAsync(nameof(TryCreateAsync));
            return await base.TryCreateAsync(flowId, state, ttl, cancellationToken);
        }

        public override async Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            await NoteAsync(nameof(LoadAsync));
            return await base.LoadAsync(flowId, cancellationToken);
        }

        public override async Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            await NoteAsync(nameof(LoadCurrentAsync));
            return await base.LoadCurrentAsync(flowId, cancellationToken);
        }
    }

    private static string? AmbientTransaction() => Transaction.Current?.TransactionInformation.LocalIdentifier;

    private static ServiceProvider Build(
        IWorkerTransport transport,
        ObservedStore? store = null,
        Action<AsyncResponseRegistrationBuilder>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<Effects>();
        services.AddSingleton(transport);
        services.AddSingleton(store ?? new ObservedStore());
        var builder = services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithDurableFlows<ObservedStore>()
            .WithDurableFlow<ShipFlow, OrderInput>();
        configure?.Invoke(builder);
        return services.BuildServiceProvider();
    }

    private static Task DeliverAsync(IServiceProvider provider, string job)
        => provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(job).WaitAsync(HangGuard);

    // -----------------------------------------------------------------------------------------
    // A start inside the caller's transaction.
    // -----------------------------------------------------------------------------------------

    /// <summary>What one start in a scope came to: the caller's transaction, and what the start threw.</summary>
    private sealed record ScopedStart(string Transaction, Exception? Failure, TransactionStatus StatusAfterwards);

    /// <summary>
    /// Starts a flow in a scope and commits it. A scope without async flow is current on its own thread
    /// only, so the caller blocks there, and the start goes on elsewhere once its first store call returns.
    /// </summary>
    private static async Task<ScopedStart> StartInAScopeAsync(IDurableFlows flows, bool asyncFlow, int order, string flowId)
    {
        if (!asyncFlow)
            return await Task.Run(() => StartInAScopeOfThisThread(flows, order, flowId)).WaitAsync(HangGuard);

        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        var transaction = AmbientTransaction()!;
        var failure = await Record.ExceptionAsync(() => flows.StartAsync<ShipFlow, OrderInput>(new OrderInput(order), flowId).WaitAsync(HangGuard));
        var status = Transaction.Current!.TransactionInformation.Status;
        scope.Complete();
        return new ScopedStart(transaction, failure, status);
    }

    private static ScopedStart StartInAScopeOfThisThread(IDurableFlows flows, int order, string flowId)
    {
        using var scope = new TransactionScope();
        var transaction = AmbientTransaction()!;
        Exception? failure = null;
        try
        {
            flows.StartAsync<ShipFlow, OrderInput>(new OrderInput(order), flowId).GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            failure = ex;
        }

        var status = Transaction.Current!.TransactionInformation.Status;
        scope.Complete();
        return new ScopedStart(transaction, failure, status);
    }

    /// <summary>
    /// The starter wrote the ledger itself, inside the caller's transaction: when a worker had been faster,
    /// PostgreSQL aborted that transaction, the failure was logged away, and the caller's own writes were
    /// gone without an exception. Now the job alone decides: it joins the transaction, on whichever
    /// thread the start has got to, and the worker creates the run.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStartInsideATransaction_LeavesTheRunToItsJob_AndTheStoreOutOfTheTransaction(bool asyncFlow)
    {
        var store = new ObservedStore();
        var transport = new WireTransport();
        await using var provider = Build(transport, store);
        var flows = provider.GetRequiredService<IDurableFlows>();

        var start = await StartInAScopeAsync(flows, asyncFlow, order: 1, "ship-1");

        Assert.Null(start.Failure);
        Assert.Equal(start.Transaction, transport.Transaction);
        Assert.DoesNotContain(store.Calls, call => call.Member == nameof(IFlowStateStore.TryCreateAsync));
        Assert.All(store.Calls, call => Assert.Null(call.Transaction));
        Assert.Null(await flows.GetStateAsync("ship-1"));

        await DeliverAsync(provider, transport.Take());

        Assert.Equal(1, provider.GetRequiredService<Effects>().Runs);
        Assert.Equal(FlowRunStatus.Succeeded, (await flows.GetStateAsync("ship-1"))!.Status);
    }

    /// <summary>
    /// The start repeated a failed publish up to four times. SQL Server has rolled the whole transaction back
    /// when it picks a deadlock victim, so the second attempt committed the job by itself. Inside a
    /// transaction the unit to repeat is the caller's: one attempt, its error, and the transaction left alone.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APublishThatFailsInsideATransaction_IsNotRepeated_AndTheCallerHearsWhy(bool asyncFlow)
    {
        var transport = new WireTransport { Failures = 3 };
        await using var provider = Build(transport);

        var start = await StartInAScopeAsync(provider.GetRequiredService<IDurableFlows>(), asyncFlow, order: 1, "ship-1");

        Assert.Equal(1, transport.Attempts);
        Assert.Equal(0, transport.Waiting);
        var failure = Assert.IsType<DurableFlowNotDispatchedException>(start.Failure);
        Assert.Equal("ship-1", failure.FlowId);
        Assert.Same(transport.Failure, failure.InnerException);
        Assert.Equal(TransactionStatus.Active, start.StatusAfterwards);
    }

    /// <summary>
    /// A start behind <c>Complete()</c> is too late for the scope, and reading the ambient transaction throws there.
    /// It is still the caller's transaction: the start reports what the transport says, once.
    /// </summary>
    [Fact]
    public async Task AStartAfterTheScopeWasCompleted_IsRefusedAsOneInATransaction()
    {
        await using var provider = Build(new WireTransport());
        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        scope.Complete();

        var failure = await Record.ExceptionAsync(
            () => provider.GetRequiredService<IDurableFlows>().StartAsync<ShipFlow, OrderInput>(new OrderInput(1), "ship-1").WaitAsync(HangGuard));

        Assert.Contains("roll it back", Assert.IsType<DurableFlowNotDispatchedException>(failure).Message, StringComparison.Ordinal);
    }

    /// <summary>Without a transaction a publish that blinks is still repeated, and the starter still writes the ledger.</summary>
    [Fact]
    public async Task AStartOutsideATransaction_StillRepeatsItsPublish_AndCreatesTheLedger()
    {
        var store = new ObservedStore();
        var transport = new WireTransport { Failures = 1 };
        await using var provider = Build(transport, store);
        var flows = provider.GetRequiredService<IDurableFlows>();

        await flows.StartAsync<ShipFlow, OrderInput>(new OrderInput(1), "ship-1").WaitAsync(HangGuard);

        Assert.Equal(2, transport.Attempts);
        Assert.Contains(store.Calls, call => call.Member == nameof(IFlowStateStore.TryCreateAsync));
        Assert.Equal(FlowRunStatus.Running, (await flows.GetStateAsync("ship-1"))!.Status);
    }

    /// <summary>
    /// A second start of an id means the same inside a transaction as outside: the same work goes to the
    /// existing run, other work is refused before anything is published.
    /// </summary>
    [Fact]
    public async Task ASecondStartInsideATransaction_IsJudgedAgainstTheExistingRun()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport);
        var flows = provider.GetRequiredService<IDurableFlows>();
        await flows.StartAsync<ShipFlow, OrderInput>(new OrderInput(1), "ship-1");
        transport.Take();

        var other = await StartInAScopeAsync(flows, asyncFlow: true, order: 2, "ship-1");

        Assert.IsType<DurableFlowIdConflictException>(other.Failure);
        Assert.Equal(0, transport.Waiting);

        var same = await StartInAScopeAsync(flows, asyncFlow: true, order: 1, "ship-1");

        Assert.Null(same.Failure);
        await DeliverAsync(provider, transport.Take());
        Assert.Equal(1, provider.GetRequiredService<Effects>().Runs);
    }

    // -----------------------------------------------------------------------------------------
    // Value tuples, which JSON writes as {}.
    // -----------------------------------------------------------------------------------------

    public sealed record LinesInput(string Customer, List<(string Sku, int Quantity)> Lines);

    public sealed record BasketInput(string Customer, LinesInput[] Orders);

    /// <summary>Has no setters: JSON reads it through its constructor, which .NET 8 does not show in the metadata.</summary>
    public sealed class BoundInput(string customer, List<(string Sku, int Quantity)> lines)
    {
        public string Customer { get; } = customer;

        public List<(string Sku, int Quantity)> Lines { get; } = lines;
    }

    public sealed class AnyInputFlow<TInput>(Effects effects) : IDurableFlow<TInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, TInput input)
        {
            Interlocked.Increment(ref effects.Runs);
            return Task.CompletedTask;
        }
    }

    private static async Task<(Exception? Failure, int Published)> StartWithAsync<TInput>(TInput input)
    {
        var transport = new WireTransport();
        await using var provider = Build(transport, configure: builder => builder.WithDurableFlow<AnyInputFlow<TInput>, TInput>());
        var failure = await Record.ExceptionAsync(
            () => provider.GetRequiredService<IDurableFlows>().StartAsync<AnyInputFlow<TInput>, TInput>(input, "tuple-start").WaitAsync(HangGuard));
        return (failure, transport.Waiting);
    }

    /// <summary>
    /// The input was stored as <c>{}</c>, and the flow ran with <c>(0, null)</c> to a successful end. So did
    /// tuples in a collection, and in a member of the caller's own type.
    /// </summary>
    [Theory]
    [InlineData("itself")]
    [InlineData("optional")]
    [InlineData("list")]
    [InlineData("array")]
    [InlineData("dictionary")]
    [InlineData("member")]
    [InlineData("member of a member")]
    [InlineData("member read through the constructor")]
    public async Task AFlowInputWithAValueTuple_IsRefused_BeforeAnythingIsPublished(string shape)
    {
        var (failure, published) = shape switch
        {
            "itself" => await StartWithAsync((TenantId: 42, Plan: "pro")),
            "optional" => await StartWithAsync<(int, string)?>((42, "pro")),
            "list" => await StartWithAsync(new List<(string, int)> { ("A-1", 3) }),
            "array" => await StartWithAsync<(string, int)[]>([("A-1", 3)]),
            "dictionary" => await StartWithAsync(new Dictionary<string, (string, int)> { ["a"] = ("A-1", 3) }),
            "member" => await StartWithAsync(new LinesInput("acme", [("A-1", 3)])),
            "member read through the constructor" => await StartWithAsync(new BoundInput("acme", [("A-1", 3)])),
            _ => await StartWithAsync(new BasketInput("acme", [new LinesInput("acme", [("A-1", 3)])]))
        };

        var refusal = Assert.IsType<ArgumentException>(failure);
        Assert.Contains("value tuple", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("record with named properties", refusal.Message, StringComparison.Ordinal);
        Assert.Equal(0, published);
    }

    public interface IReservations
    {
        Task ReserveAsync(IEnumerable<object> lines);

        Task ReserveTuplesAsync(List<(string Sku, int Quantity)> lines);

        Task ReserveOneAsync((string Sku, int Quantity) line, string correlationId);
    }

    /// <summary>
    /// A handler got the right number of lines, each of them <c>(null, 0)</c>. A recovery callback lost
    /// its literal arguments the same way, days after it was registered.
    /// </summary>
    [Fact]
    public async Task AJobOrCallbackArgumentWithAValueTuple_IsRefused()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport);
        var builder = provider.GetRequiredService<IRecoverableAsyncResponseBuilder>();
        var lines = new List<(string Sku, int Quantity)> { ("A-1", 3) };
        var line = lines[0];

        var job = await Record.ExceptionAsync(() => builder.EnqueueWorkerAsync<IReservations>(r => r.ReserveTuplesAsync(lines)));
        var resume = Record.Exception(() => builder.For<OperationResult>().OnLostSubscriberResume<IReservations>(r => r.ReserveOneAsync(line, Placeholder.CorrelationId())));
        var failure = Record.Exception(() => builder.For<OperationResult>().OnLostSubscriberFailure<IReservations>(r => r.ReserveOneAsync(line, Placeholder.CorrelationId())));

        Assert.Equal(0, transport.Waiting);
        Assert.All([job, resume, failure], refused =>
            Assert.Contains("record with named properties", Assert.IsType<ArgumentException>(refused).Message, StringComparison.Ordinal));
    }

    /// <summary>Holds a tuple only where JSON never carried one: computed from other members, or left out on purpose.</summary>
    public sealed record RangeInput(int From, int To)
    {
        public (int From, int To) Both => (From, To);

        [JsonIgnore]
        public (int, int) Scratch { get; set; }
    }

    /// <summary>What JSON does carry must not be refused with the tuples it does not.</summary>
    [Fact]
    public async Task InputsAndArgumentsThatOnlyLookLikeValueTuples_AreAccepted()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        // Built from tuples, but its items are records.
        var fromTuples = new List<(string, int)> { ("A-1", 3) }.Select(line => new OrderInput(line.Item2));

        await builder.EnqueueWorkerAsync<IReservations>(r => r.ReserveAsync(fromTuples));

        Assert.Equal(1, transport.Waiting);
        Assert.Equal((null, 1), await StartWithAsync(new RangeInput(1, 2)));
        Assert.Equal((null, 1), await StartWithAsync(Tuple.Create("A-1", 3)));
        Assert.Equal((null, 1), await StartWithAsync(new Dictionary<string, KeyValuePair<string, int>> { ["a"] = new("A-1", 3) }));
        Assert.Equal((null, 1), await StartWithAsync(42));
    }

    /// <summary>A step whose child takes a value tuple.</summary>
    public sealed class TupleParentFlow : IDurableFlow<OrderInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
            => await flow.AwaitChildFlowAsync<AnyInputFlow<(int, string)>, (int, string)>("child", (input.Order, "pro"));
    }

    /// <summary>
    /// A child is refused where it would be created. A parent already past that step, or waiting on a child an
    /// earlier version started, must not fail on its next replay.
    /// </summary>
    [Theory]
    [InlineData("new")]
    [InlineData("finished")]
    [InlineData("memoized")]
    public async Task AChildInputWithAValueTuple_IsRefused_OnlyWhereTheChildWouldBeCreated(string child)
    {
        var store = new ObservedStore();
        await using var provider = Build(new WireTransport(), store, builder => builder.WithDurableFlow<TupleParentFlow, OrderInput>());
        var finished = new FlowState
        {
            FlowId = "parent:child",
            FlowTypeName = typeof(AnyInputFlow<(int, string)>).FullName,
            InputTypeName = typeof((int, string)).FullName,
            InputJson = "{}",
            Status = FlowRunStatus.Succeeded,
            ParentFlowId = "parent",
            ParentStepName = "child"
        };
        var parent = new FlowState
        {
            FlowId = "parent",
            FlowTypeName = typeof(TupleParentFlow).FullName,
            InputTypeName = typeof(OrderInput).FullName,
            InputJson = """{"Order":1}""",
            Status = FlowRunStatus.Running
        };
        if (child == "finished")
            Assert.True(await store.TryCreateAsync("parent:child", finished, TimeSpan.FromDays(1)));
        if (child == "memoized")
        {
            parent.Steps = new Dictionary<string, FlowStepState>
            {
                ["child"] = new() { Completed = true, ChildFlowId = "parent:child", ResultJson = FlowStateJson.SerializeSnapshot(finished) }
            };
        }

        Assert.True(await store.TryCreateAsync("parent", parent, TimeSpan.FromDays(1)));

        var failure = await Record.ExceptionAsync(() => provider.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("parent").WaitAsync(HangGuard));

        if (child == "new")
        {
            Assert.Contains("record with named properties", Assert.IsType<ArgumentException>(failure).Message, StringComparison.Ordinal);
            Assert.Null(await store.LoadAsync("parent:child"));
        }
        else
        {
            Assert.Null(failure);
            Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync("parent"))!.Status);
        }
    }

    /// <summary>
    /// Nobody calls <c>StartAsync</c> for a schedule, so nobody would see the refusal until the first
    /// occurrence is missing. The host does not start instead.
    /// </summary>
    [Fact]
    public async Task AScheduleWhoseInputIsAValueTuple_FailsTheHostStart()
    {
        await using var provider = Build(
            new WireTransport(),
            configure: builder => builder
                .WithInMemoryTransport()
                .WithScheduledFlow<AnyInputFlow<(int, string)>, (int, string)>("nightly-plan", "0 6 * * *", _ => (1, "pro")));
        var validator = provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single();

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => validator.StartAsync(CancellationToken.None));

        Assert.Contains("nightly-plan", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("record with named properties", refusal.Message, StringComparison.Ordinal);
    }

    // -----------------------------------------------------------------------------------------
    // A start job that carries more than a start.
    // -----------------------------------------------------------------------------------------

    public sealed class PaymentFlow(Effects effects) : IDurableFlow<OrderInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
        {
            var approved = await flow.StepAsync("authorize-payment", () =>
            {
                effects.Authorizations++;
                return Task.FromResult(false);
            });
            if (!approved)
                throw new DurableFlowFailedException("payment declined");

            await flow.StepAsync("ship", () =>
            {
                effects.Shipments++;
                return Task.CompletedTask;
            });
        }
    }

    public sealed class FraudCheckFlow(Effects effects) : IDurableFlow<OrderInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
        {
            effects.FraudChecks++;
            throw new DurableFlowFailedException("fraud");
        }
    }

    public sealed class PayoutFlow(Effects effects) : IDurableFlow<OrderInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, OrderInput input)
        {
            await flow.AwaitChildFlowAsync<FraudCheckFlow, OrderInput>("fraud-check", input);
            await flow.StepAsync("pay-out", () =>
            {
                effects.Payouts++;
                return Task.CompletedTask;
            });
        }
    }

    private const string Secret = "iban-DE02120300000000202051";

    private static FlowState Carrier<TFlow>(string flowId) => new()
    {
        FlowId = flowId,
        FlowTypeName = typeof(TFlow).FullName,
        InputTypeName = typeof(OrderInput).FullName,
        InputJson = """{"Order":1}""",
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow
    };

    private static string StartJob(FlowState carrier) => AsyncResponseJson.Serialize(new WorkerJobEnvelope
    {
        Call = new ReflectionCallDto
        {
            ServiceInterfaceFullName = typeof(IDurableFlowExecutor).FullName!,
            MethodName = nameof(IDurableFlowExecutor.CreateAndExecuteAsync),
            Params = [CallbackParam.ForValue(carrier.FlowId), CallbackParam.ForValue(FlowStateJson.Serialize(carrier))]
        }
    });

    /// <summary>
    /// The ledger in a start job was stored as it came, so whoever could write one message started a payment
    /// flow whose authorization was already done, under an allowlist that allows nothing. The message is
    /// refused, nothing is stored, and the refusal repeats none of its content.
    /// </summary>
    [Theory]
    [InlineData("completed step")]
    [InlineData("pending step")]
    [InlineData("value")]
    [InlineData("attempts")]
    [InlineData("status")]
    [InlineData("parent")]
    [InlineData("parent step")]
    [InlineData("retention")]
    public async Task AStartJobThatIsNotAFreshStart_IsRefused(string claim)
    {
        var store = new ObservedStore();
        await using var provider = Build(
            new WireTransport(),
            store,
            builder => builder.WithDurableFlow<PaymentFlow, OrderInput>().AuthorizeCallbacks(_ => { }));
        var carrier = Carrier<PaymentFlow>("order-1");
        switch (claim)
        {
            case "completed step":
                carrier.Steps = new() { ["authorize-payment"] = new() { Completed = true, ResultJson = "true", Message = Secret } };
                break;
            case "pending step":
                carrier.Steps = new() { ["authorize-payment"] = new() { PendingCorrelationId = Secret } };
                break;
            case "value":
                carrier.Values = new() { [Secret] = "true" };
                break;
            case "attempts":
                carrier.Attempts = 1;
                break;
            case "status":
                carrier.Status = FlowRunStatus.Suspended;
                break;
            case "parent":
                carrier.ParentFlowId = Secret;
                break;
            case "parent step":
                carrier.ParentStepName = Secret;
                break;
            default:
                carrier.RetainUntilUtc = DateTime.UtcNow.AddYears(5);
                break;
        }

        var refusal = await Record.ExceptionAsync(() => DeliverAsync(provider, StartJob(carrier)));

        var effects = provider.GetRequiredService<Effects>();
        Assert.Equal((0, 0), (effects.Shipments, effects.Authorizations));
        Assert.Null(await store.LoadAsync("order-1"));
        Assert.Contains("order-1", Assert.IsType<InvalidOperationException>(refusal, exactMatch: false).Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, refusal!.ToString(), StringComparison.Ordinal);
    }

    /// <summary>The same with a child the parent will find finished: the payout went out without a fraud check.</summary>
    [Fact]
    public async Task AStartJob_CannotPlantAFinishedChildForItsParentToFind()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport, configure: builder => builder
            .WithDurableFlow<PayoutFlow, OrderInput>()
            .WithDurableFlow<FraudCheckFlow, OrderInput>()
            .AuthorizeCallbacks(_ => { }));
        var planted = Carrier<FraudCheckFlow>("payout-1:fraud-check");
        planted.Status = FlowRunStatus.Succeeded;
        planted.ParentFlowId = "payout-1";
        planted.ParentStepName = "fraud-check";
        _ = await Record.ExceptionAsync(() => DeliverAsync(provider, StartJob(planted)));

        await provider.GetRequiredService<IDurableFlows>().StartAsync<PayoutFlow, OrderInput>(new OrderInput(1), "payout-1");
        while (transport.Waiting > 0)
            await DeliverAsync(provider, transport.Take());

        var effects = provider.GetRequiredService<Effects>();
        Assert.Equal((1, 0), (effects.FraudChecks, effects.Payouts));
    }

    /// <summary>
    /// Everything the library itself writes into a start job must stay acceptable: a plain start, a
    /// scheduled one, and a job of an earlier version, whose ledger spells its empty members out.
    /// </summary>
    [Fact]
    public async Task EveryStartTheLibraryWrites_IsAFreshOne()
    {
        var transport = new WireTransport();
        await using var provider = Build(transport, configure: builder => builder.WithScheduledFlow<ShipFlow, OrderInput>("nightly", "0 6 * * *", _ => new OrderInput(7)));
        var registration = provider.GetRequiredService<ScheduledFlowRegistration>();
        await provider.GetRequiredService<IDurableFlows>().StartAsync<ShipFlow, OrderInput>(new OrderInput(1));
        await registration.StartOccurrenceAsync(provider.GetRequiredService<IDurableFlows>(), "sched:nightly:20300101T060000Z", VirtualTimeProvider.DefaultStartTime, CancellationToken.None);
        var earlier = Carrier<ShipFlow>("ship-earlier");
        earlier.Steps = new();
        earlier.Values = new();

        // On a worker whose store has not heard of any of them: the job is all there is.
        await using var worker = Build(new WireTransport());
        foreach (var job in new[] { transport.Take(), transport.Take(), StartJob(earlier) })
            await DeliverAsync(worker, job);

        Assert.Equal(3, worker.GetRequiredService<Effects>().Runs);
    }
}
