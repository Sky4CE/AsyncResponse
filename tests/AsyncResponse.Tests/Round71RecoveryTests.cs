using System.Collections.Concurrent;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.Redis;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver;
using Moq;
using NATS.Client.Core;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A response that nobody waits for any more, and what its callbacks meet: a process that cannot read it, their own publish
/// to the id they are called for, something that their own code lacks, a payload that is a struct. And a wait whose trigger
/// fails although its answer is there.
/// </summary>
public sealed class Round71RecoveryTests
{
    private const string Id = "round71-recovery";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed class Resumes : IAsyncResponsePayload
    {
        public int N { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public struct StructResult : IAsyncResponsePayload
    {
        public int N { get; set; }

        public readonly RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public interface ICallbacks
    {
        Task ResumeAsync(string correlationId);

        Task FailAsync(Exception exception, string correlationId);

        Task FailStructAsync(StructResult payload, Exception exception, string correlationId);

        Task FailClassAsync(Resumes payload, Exception exception, string correlationId);

        Task TakeSpanAsync(ReadOnlySpan<char> text);
    }

    private sealed class Callbacks : ICallbacks
    {
        public ConcurrentQueue<string> Calls { get; } = new();

        public ConcurrentQueue<Exception> Failures { get; } = new();

        public Func<string, Task> OnResume { get; set; } = static _ => Task.CompletedTask;

        public Func<Exception, string, Task> OnFail { get; set; } = static (_, _) => Task.CompletedTask;

        public Task ResumeAsync(string correlationId)
        {
            Calls.Enqueue($"resume {correlationId}");
            return OnResume(correlationId);
        }

        public Task FailAsync(Exception exception, string correlationId)
        {
            Calls.Enqueue($"fail {correlationId}");
            Failures.Enqueue(exception);
            return OnFail(exception, correlationId);
        }

        public Task FailStructAsync(StructResult payload, Exception exception, string correlationId)
        {
            Calls.Enqueue($"fail with a struct of {payload.N}, {exception.GetType().Name}");
            return Task.CompletedTask;
        }

        public Task FailClassAsync(Resumes payload, Exception exception, string correlationId)
        {
            Calls.Enqueue($"fail with {(payload is null ? "no payload" : "a payload")}, {exception.GetType().Name}");
            return Task.CompletedTask;
        }

        public Task TakeSpanAsync(ReadOnlySpan<char> text)
        {
            Calls.Enqueue("took a span");
            return Task.CompletedTask;
        }
    }

    private static ServiceProvider Build(Callbacks callbacks, Action<IServiceCollection>? configure = null, Action<AsyncResponseRegistrationBuilder>? register = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<ICallbacks>(callbacks);
        configure?.Invoke(services);
        var builder = services.AddAsyncResponse().WithInMemoryChannel();
        register?.Invoke(builder);
        return services.BuildServiceProvider();
    }

    private static readonly ReflectionCallDto Resume = CallbackExpressionConverter.ToReflectionCall<ICallbacks>(c => c.ResumeAsync(Placeholder.CorrelationId()));

    private static readonly ReflectionCallDto Fail = CallbackExpressionConverter.ToReflectionCall<ICallbacks>(c => c.FailAsync(Placeholder.Exception(), Placeholder.CorrelationId()));

    private static ReflectionCallDto Call(string service, string method, params CallbackParam[] parameters)
        => new() { ServiceInterfaceFullName = service, MethodName = method, Params = parameters };

    /// <summary>What a wait whose process has died leaves behind.</summary>
    private static async Task RegisterAsync(IServiceProvider provider, string payloadType, ReflectionCallDto? resume, ReflectionCallDto? failure, string id = Id)
        => await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            id,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = id,
                PayloadTypeFullName = payloadType,
                RegisteredAtUtc = DateTime.UtcNow,
                ResumeCallback = resume,
                FailureCallback = failure
            },
            TimeSpan.FromHours(1));

    private static Task RegisterAsync<TPayload>(IServiceProvider provider, ReflectionCallDto? resume, ReflectionCallDto? failure, string id = Id)
        => RegisterAsync(provider, typeof(TPayload).FullName!, resume, failure, id);

    private static async Task<IReadOnlyList<RecoveryState>> RegisteredAsync(IServiceProvider provider, string id = Id)
        => await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(id);

    /// <summary>Lets each pause between two tries run out on the virtual clock, and hands on how the work has ended.</summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Task work)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!work.IsCompleted && DateTime.UtcNow < giveUp)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        await work.WaitAsync(HangGuard);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < giveUp, "nothing has happened within the hang guard");
            await Task.Delay(1);
        }
    }

    // ----- a response that this process cannot read -----

    public sealed class Shipment : IAsyncResponsePayload
    {
        public string? Tracking { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class Approval : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class ShippingFlow : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
            => await flow.AwaitStepAsync<Shipment>("ship", trigger: _ => Task.CompletedTask);
    }

    /// <summary>One delivery of the answer. The harness's clock runs, or the pauses between the ingress's tries would never end.</summary>
    private static async Task DeliverAsync(FlowTestHarness harness, string messageJson, string correlationId)
    {
        var delivery = harness.Engine.Services.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(messageJson, correlationId);
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!delivery.IsCompleted && DateTime.UtcNow < giveUp)
        {
            await harness.AdvanceAsync(TimeSpan.FromMilliseconds(250));
            await Task.Delay(1);
        }

        await delivery.WaitAsync(HangGuard);
    }

    /// <summary>
    /// A newer version awaits a payload type that this build does not have, its replica goes away, and this one gets the
    /// answer. The remote system has shipped, so the run must not end as failed: a replica that has the type takes it.
    /// </summary>
    [Fact]
    public async Task ASuccessWhoseTypeThisBuildLacks_IsHandedBack_AndDoesNotEndTheRun()
    {
        await using var harness = await FlowTestHarness.StartAsync(options => options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<ShippingFlow, string>());
        var run = await harness.StartFlowAsync<ShippingFlow, string>("order-1", "round71-new-type");
        var correlationId = await run.WaitForAwaitingStepAsync("ship");
        await harness.Engine.SimulateRestartAsync(); // the replica that waited is gone, its registration stays
        var registration = Assert.Single(await RegisteredAsync(harness.Engine.Services, correlationId));
        registration.PayloadTypeFullName = "Shop.Contracts.V2.Shipment"; // as a replica of the previous version reads it

        var refusal = await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => DeliverAsync(harness, """{"Tracking":"1Z"}""", correlationId));

        Assert.Contains("Shop.Contracts.V2.Shipment", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(correlationId, refusal.Message, StringComparison.Ordinal);
        Assert.Equal(FlowRunStatus.Running, (await run.GetStateAsync())!.Status);
        Assert.Single(await RegisteredAsync(harness.Engine.Services, correlationId));

        registration.PayloadTypeFullName = typeof(Shipment).FullName; // the next delivery comes to a replica that has the type
        await DeliverAsync(harness, """{"Tracking":"1Z"}""", correlationId);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    public sealed class EditedFlow : IDurableFlow<string>
    {
        /// <summary>Set by the test when it deploys the next version, which has dropped the first step and its payload type.</summary>
        public static readonly ConcurrentDictionary<string, bool> Edited = new();

        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            if (!Edited.ContainsKey(input))
                await flow.AwaitStepAsync<Shipment>("ship", trigger: _ => Task.CompletedTask);
            await flow.AwaitStepAsync<Approval>("approve", trigger: _ => Task.CompletedTask);
        }
    }

    /// <summary>The late answer to a step that the flow does not have any more is nothing that the run could fail over.</summary>
    [Fact]
    public async Task TheLateSuccessOfADroppedStep_DoesNotEndTheRun()
    {
        const string input = "round71-dropped-step";
        await using var harness = await FlowTestHarness.StartAsync(options => options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<EditedFlow, string>());
        var run = await harness.StartFlowAsync<EditedFlow, string>(input, input);
        var shipId = await run.WaitForAwaitingStepAsync("ship");
        await harness.Engine.SimulateRestartAsync(); // the deploy
        EditedFlow.Edited[input] = true;
        await run.ResumeAsync();
        var approveId = await run.WaitForAwaitingStepAsync("approve");
        Assert.Single(await RegisteredAsync(harness.Engine.Services, shipId)).PayloadTypeFullName = "Shop.Contracts.Shipment"; // gone from this build

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => DeliverAsync(harness, """{"Tracking":"1Z"}""", shipId));

        Assert.Equal(FlowRunStatus.Running, (await run.GetStateAsync())!.Status);
        await harness.Engine.PublishAsync(new Approval(), approveId);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// Handed back for ever, the late answers to a step that a deploy has dropped would hold up the queue that they come from. Only the
    /// ledger can tell that nobody needs one any more.
    /// </summary>
    [Theory]
    [InlineData("ended")]
    [InlineData("deleted")]
    [InlineData("goes on without it")]
    [InlineData("suspended without it")]
    public async Task AResponseThatThisBuildCannotRead_IsDoneWith_OnceItsRunHasNoUseForIt(string run)
    {
        var log = new CollectingLogger();
        var input = $"round71-no-use-{run.Replace(' ', '-')}";
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureServices = services => services.AddSingleton(log.For<DurableFlowExecutor>());
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<ShippingFlow, string>();
        });
        var flow = await harness.StartFlowAsync<ShippingFlow, string>(input, input);
        var awaited = await flow.WaitForAwaitingStepAsync("ship");
        await harness.Engine.SimulateRestartAsync();
        var registration = Assert.Single(await RegisteredAsync(harness.Engine.Services, awaited));
        const string former = "former-id"; // the step has waited for that before it timed out, say
        await RegisterAsync(harness.Engine.Services, "Shop.Contracts.V2.Shipment", registration.ResumeCallback, registration.FailureCallback, former);
        switch (run)
        {
            case "ended":
                await DeliverAsync(harness, """{"Tracking":"1Z"}""", awaited);
                Assert.Equal(FlowRunStatus.Succeeded, await flow.WaitForFinishedAsync());
                break;
            case "deleted":
                await harness.Engine.Services.GetRequiredService<IFlowStateStore>().TryDeleteAsync(input);
                break;
            case "suspended without it":
                Assert.True(await harness.Engine.Services.GetRequiredService<IDurableFlows>().SuspendAsync(input));
                break;
        }

        await DeliverAsync(harness, """{"Tracking":"1Z"}""", former); // acknowledged

        Assert.Empty(await RegisteredAsync(harness.Engine.Services, former));
        var said = Assert.Single(log.Messages, static message => message.Contains(former, StringComparison.Ordinal) && message.Contains("has no use for the response", StringComparison.Ordinal));
        Assert.Contains(input, said, StringComparison.Ordinal);
        if (run is not ("goes on without it" or "suspended without it"))
            return;

        // The run itself has not heard of it.
        if (run is "suspended without it")
            await flow.ResumeAsync();
        await DeliverAsync(harness, """{"Tracking":"1Z"}""", awaited);
        var finished = flow.WaitForFinishedAsync();
        while (!finished.IsCompleted)
        {
            await harness.AdvanceAsync(TimeSpan.FromSeconds(1)); // the execution before the restart may still have the lease
            await Task.Delay(1);
        }

        Assert.Equal(FlowRunStatus.Succeeded, await finished);
    }

    /// <summary>An operator has taken the run in hand. The answer that its step waits for is stored for later, and this process cannot do that.</summary>
    [Fact]
    public async Task AResponseThatThisBuildCannotRead_IsHandedBack_WhileASuspendedRunWaitsForIt()
    {
        const string input = "round71-suspended";
        await using var harness = await FlowTestHarness.StartAsync(options => options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<ShippingFlow, string>());
        var flow = await harness.StartFlowAsync<ShippingFlow, string>(input, input);
        var id = await flow.WaitForAwaitingStepAsync("ship");
        await harness.Engine.SimulateRestartAsync();
        Assert.True(await harness.Engine.Services.GetRequiredService<IDurableFlows>().SuspendAsync(input));
        var registration = Assert.Single(await RegisteredAsync(harness.Engine.Services, id));
        registration.PayloadTypeFullName = "Shop.Contracts.V2.Shipment";

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => DeliverAsync(harness, """{"Tracking":"1Z"}""", id));

        Assert.Single(await RegisteredAsync(harness.Engine.Services, id));
    }

    /// <summary>A store whose plain reads show what the test says. A current read shows the ledger as it is.</summary>
    private sealed class ReadsAs(IFlowStateStore inner, Func<FlowState?> read) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default) => Task.Run(read, cancellationToken);
    }

    private static FlowState Ledger(FlowRunStatus status, string? waitsFor) => new()
    {
        FlowId = "order-1",
        FlowTypeName = "Shop.ShippingFlow",
        Status = status,
        Steps = waitsFor is null ? [] : new Dictionary<string, FlowStepState> { ["ship"] = new() { PendingCorrelationId = waitsFor } }
    };

    /// <summary>A flow engine over <paramref name="store"/>, and the registration of a step that waits for a type of the next version.</summary>
    private static async Task<ServiceProvider> BuildWithLedgerAsync(ReadsAs store, IWorkerTransport transport)
    {
        var provider = Build(
            new Callbacks(),
            services => services.AddSingleton(store).AddSingleton(transport),
            builder => builder.WithDurableFlows<ReadsAs>());
        await RegisterAsync(
            provider,
            "Shop.Contracts.V2.Shipment",
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.RecoverAsync("order-1", Placeholder.Payload<Resumes>()!, Placeholder.CorrelationId())),
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.FailAsync("order-1", Placeholder.Exception(), Placeholder.CorrelationId())));
        return provider;
    }

    /// <summary>
    /// A copy that lags behind may not have the step yet, or show the run that had the id before. Taken for the truth, it would cost the run
    /// its answer. And while nobody can tell, somebody may wait.
    /// </summary>
    [Theory]
    [InlineData("no ledger")]
    [InlineData("no step")]
    [InlineData("the run before it")]
    [InlineData("a store that is away")]
    public async Task WhereTheLedgerIsInDoubt_AResponseThatThisBuildCannotRead_IsHandedBack(string firstRead)
    {
        var ledgers = new InMemoryFlowStateStore();
        Assert.True(await ledgers.TryCreateAsync("order-1", Ledger(FlowRunStatus.Running, waitsFor: Id), TimeSpan.FromHours(1)));
        var transport = new DurableFlowContextTestSupport.RecordingTransport();
        await using var provider = await BuildWithLedgerAsync(
            new ReadsAs(ledgers, () => firstRead switch
            {
                "no ledger" => null,
                "no step" => Ledger(FlowRunStatus.Running, waitsFor: null),
                "the run before it" => Ledger(FlowRunStatus.Succeeded, waitsFor: null),
                _ => throw new TimeoutException("the store does not answer")
            }),
            transport);

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => PublishAsync(provider, exception: false).WaitAsync(HangGuard));

        Assert.Single(await RegisteredAsync(provider));
        Assert.Empty(transport.Jobs);
    }

    /// <summary>
    /// Another replica may have stored this very response and died before it woke the run. Then this delivery is the only wake-up that is
    /// left, as for a response that can be read. A run that has ended needs none.
    /// </summary>
    [Theory]
    [InlineData(FlowRunStatus.Running, 1)]
    [InlineData(FlowRunStatus.Suspended, 0)]
    [InlineData(FlowRunStatus.Succeeded, 0)]
    public async Task AResponseThatNoStepWaitsFor_WakesARunThatGoesOn(FlowRunStatus status, int wakeUps)
    {
        var ledgers = new InMemoryFlowStateStore();
        Assert.True(await ledgers.TryCreateAsync("order-1", Ledger(status, waitsFor: null), TimeSpan.FromHours(1)));
        var transport = new DurableFlowContextTestSupport.RecordingTransport();
        await using var provider = await BuildWithLedgerAsync(new ReadsAs(ledgers, () => Ledger(status, waitsFor: null)), transport);

        await PublishAsync(provider, exception: false).WaitAsync(HangGuard);

        Assert.Empty(await RegisteredAsync(provider));
        Assert.Equal(wakeUps, transport.Count);
        Assert.All(transport.Jobs, static job => Assert.Equal(nameof(IDurableFlowExecutor.ExecuteAsync), job.Call.MethodName));
    }

    /// <summary>
    /// No pause of a second or two brings a type into the process. The ingress has none for it, and on Kafka the responses behind it
    /// would wait along.
    /// </summary>
    [Fact]
    public async Task AResponseWhoseTypeThisBuildLacks_IsNotTriedAgainWithinItsDelivery()
    {
        var clock = new VirtualTimeProvider(); // never advanced
        var log = new CollectingLogger();
        await using var provider = Build(new Callbacks(), services => services.AddSingleton<TimeProvider>(clock).AddSingleton(log.For<InMemoryAsyncResponseChannel>()));
        await RegisterAsync(
            provider,
            "Shop.Contracts.V2.Shipment",
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.RecoverAsync("order-1", Placeholder.Payload<Resumes>()!, Placeholder.CorrelationId())),
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.FailAsync("order-1", Placeholder.Exception(), Placeholder.CorrelationId())));

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id);
        await WaitUntilAsync(() => delivery.IsCompleted || clock.NextTimerDueAt is not null);

        Assert.True(delivery.IsCompleted, "the ingress pauses before it tries again");
        var refusal = await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => delivery);
        Assert.Contains("AsyncResponseTypeResolution", refusal.Message, StringComparison.Ordinal); // the type may only need a resolver
    }

    /// <summary>Whoever shares the id with such a registration, and can be served here, is served here, and only once.</summary>
    [Fact]
    public async Task ARegistrationThatCannotBeReadHere_DoesNotHoldUpTheOthersOfItsId()
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks, services => services.AddSingleton<TimeProvider>(clock));
        await RegisterAsync<Resumes>(provider, Resume, Fail);
        await RegisterAsync(
            provider,
            "Shop.Contracts.V2.Shipment",
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.RecoverAsync("order-1", Placeholder.Payload<Resumes>()!, Placeholder.CorrelationId())),
            CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(executor => executor.FailAsync("order-1", Placeholder.Exception(), Placeholder.CorrelationId())));

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id);

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => DriveAsync(clock, delivery));
        Assert.Equal([$"resume {Id}"], callbacks.Calls);
        Assert.Equal("Shop.Contracts.V2.Shipment", Assert.Single(await RegisteredAsync(provider)).PayloadTypeFullName);
    }

    /// <summary>Its reader, or its verdict, runs into what the test says.</summary>
    [JsonConverter(typeof(ShakyConverter))]
    public sealed class Shaky : IAsyncResponsePayload
    {
        public static readonly AsyncLocal<Func<Exception?>?> Reading = new();

        public static readonly AsyncLocal<Func<Exception?>?> Deciding = new();

        [MethodImpl(MethodImplOptions.NoInlining)]
        public RecoveryAction OnRecovery() => Deciding.Value?.Invoke() is { } fault ? throw fault : RecoveryAction.Resume;
    }

    public sealed class ShakyConverter : JsonConverter<Shaky>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override Shaky Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            reader.Skip();
            return Shaky.Reading.Value?.Invoke() is { } fault ? throw fault : new Shaky();
        }

        public override void Write(Utf8JsonWriter writer, Shaky value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    /// <summary>What a static constructor runs into has nothing to do with the message that happened to be read first.</summary>
    private static class Rates
    {
        public static readonly string All;

        static Rates() => All = Environment.GetEnvironmentVariable("ROUND71_RATES_THAT_NOBODY_HAS_SET") ?? throw new InvalidOperationException("no rates are configured");
    }

    private const string AnAssembly = "Shop.Contracts, Version=2.0.0.0, Culture=neutral, PublicKeyToken=null";

    /// <summary>The runtime raises these for the method that uses what is missing.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Use(string what) => throw (what switch
    {
        "memory" => new OutOfMemoryException(),
        "assembly" or "cause" => new FileNotFoundException($"Could not load file or assembly '{AnAssembly}'.", AnAssembly),
        "version" => new FileLoadException($"Could not load file or assembly '{AnAssembly}'. The located assembly's manifest definition does not match the assembly reference.", AnAssembly),
        "image" => new BadImageFormatException($"Could not load file or assembly '{AnAssembly}'."),
        "type" => new TypeLoadException($"Could not load type 'Shop.Money' from assembly '{AnAssembly}'."),
        "member" => new MissingMethodException("Method not found: 'Void Shop.Money..ctor(System.Decimal)'."),
        _ => new InvalidOperationException(Rates.All)
    });

    private static Exception Lacks(string what)
    {
        try
        {
            Use(what);
            throw new InvalidOperationException("nothing is missing");
        }
        catch (Exception ex)
        {
            return what is "cause" ? new InvalidOperationException("the price cannot be read", ex) : ex;
        }
    }

    public static TheoryData<string> WhatAProcessCanLack => ["memory", "assembly", "version", "image", "type", "member", "cause", "configuration"];

    /// <summary>
    /// The response is a success, and says so to every process that can read it. This one hands it back after the usual
    /// pauses, and runs no callback: also not the application's own.
    /// </summary>
    [Theory]
    [MemberData(nameof(WhatAProcessCanLack))]
    public async Task WhatTheReadingProcessLacks_IsNotHeldAgainstTheResponse(string what)
    {
        foreach (var deciding in new[] { false, true })
        {
            var clock = new VirtualTimeProvider();
            var callbacks = new Callbacks();
            await using var provider = Build(callbacks, services => services.AddSingleton<TimeProvider>(clock));
            await RegisterAsync<Shaky>(provider, Resume, Fail);
            var tries = 0;
            (deciding ? Shaky.Deciding : Shaky.Reading).Value = () =>
            {
                Interlocked.Increment(ref tries);
                return Lacks(what);
            };

            var refusal = await Assert.ThrowsAsync<RecoveryStateUnreadableException>(
                () => DriveAsync(clock, provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id)));

            (Shaky.Deciding.Value, Shaky.Reading.Value) = (null, null);
            Assert.Contains(typeof(Shaky).FullName!, refusal.Message, StringComparison.Ordinal);
            Assert.NotNull(refusal.InnerException);
            if (what is "assembly" or "version" or "image" or "type" or "member")
                Assert.Contains("Shop.", refusal.InnerException.Message, StringComparison.Ordinal); // what to deploy
            Assert.Equal(4, tries); // the pauses between them pace a broker that delivers again at once
            Assert.Empty(callbacks.Calls);
            Assert.Single(await RegisteredAsync(provider));
        }
    }

    /// <summary>What a reader looks up by a name that it has read is the body's doing, and would fail the same way for ever.</summary>
    [Theory]
    [InlineData("a type")]
    [InlineData("a file")]
    [InlineData("a template")]
    public async Task ANameInTheBodyThatStandsForNothing_StaysAFailureOfTheResponse(string what)
    {
        const string name = "Shop.NoSuchThing";
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        await RegisterAsync<Shaky>(provider, Resume, Fail);
        Shaky.Reading.Value = () =>
        {
            _ = what switch
            {
                "a type" => (object?)Type.GetType(name, throwOnError: true),
                "a file" => File.ReadAllText(name),
                _ => null
            };
            return new FileNotFoundException($"There is no template '{name}'.", name);
        };

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id).WaitAsync(HangGuard);

        Shaky.Reading.Value = null;
        Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(callbacks.Failures));
        Assert.Empty(await RegisteredAsync(provider));
    }

    [Fact]
    public async Task AShortageOfMemoryThatPasses_CostsTheResponseNothing()
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks, services => services.AddSingleton<TimeProvider>(clock));
        await RegisterAsync<Shaky>(provider, Resume, Fail);
        var tries = 0;
        Shaky.Reading.Value = () => Interlocked.Increment(ref tries) == 1 ? new OutOfMemoryException() : null;

        await DriveAsync(clock, provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id));

        Shaky.Reading.Value = null;
        Assert.Equal([$"resume {Id}"], callbacks.Calls);
        Assert.Empty(await RegisteredAsync(provider));
    }

    public interface IShakyArgument
    {
        Task RunAsync(Shaky argument);
    }

    [JsonConverter(typeof(HeavyConverter))]
    public sealed class Heavy : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class HeavyConverter : JsonConverter<Heavy>
    {
        /// <summary>How often a payload has been written on this flow.</summary>
        public static readonly AsyncLocal<StrongBox<int>?> Written = new();

        public override Heavy Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            reader.Skip();
            return new Heavy();
        }

        public override void Write(Utf8JsonWriter writer, Heavy value, JsonSerializerOptions options)
        {
            if (Written.Value is { } written && ++written.Value > 1)
                throw new OutOfMemoryException("no room for a second copy");
            writer.WriteStartObject();
            writer.WriteEndObject();
        }
    }

    /// <summary>
    /// A typed publish that finds nobody writes the payload once more, for the callbacks. Without the memory for that it has not found out
    /// what the response means, and says so to whoever published it.
    /// </summary>
    [Fact]
    public async Task AShortageOfMemoryWhileAPublishedPayloadIsWritten_GoesBackToThePublisher()
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        await RegisterAsync<Heavy>(provider, Resume, Fail);

        HeavyConverter.Written.Value = new StrongBox<int>();
        await Assert.ThrowsAsync<OutOfMemoryException>(() => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Heavy(), Id).WaitAsync(HangGuard));

        Assert.Empty(callbacks.Calls);
        Assert.Single(await RegisteredAsync(provider));
    }

    private sealed class ShakyArgument(Callbacks callbacks) : IShakyArgument
    {
        public Task RunAsync(Shaky argument)
        {
            callbacks.Calls.Enqueue("ran");
            return Task.CompletedTask;
        }
    }

    /// <summary>The same shortage while a stored argument of the callback is read: the callback can be called, only not right now.</summary>
    [Fact]
    public async Task AShortageOfMemoryWhileAnArgumentIsRead_IsNoWiringFault()
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks, services => services.AddSingleton<TimeProvider>(clock).AddSingleton<IShakyArgument>(new ShakyArgument(callbacks)));
        await RegisterAsync<Resumes>(
            provider,
            Call(typeof(IShakyArgument).FullName!, nameof(IShakyArgument.RunAsync), CallbackParam.ForValue(JsonDocument.Parse("{}").RootElement)),
            Fail);
        var tries = 0;
        Shaky.Reading.Value = () => Interlocked.Increment(ref tries) == 1 ? new OutOfMemoryException() : null;

        await DriveAsync(clock, provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", Id));

        Shaky.Reading.Value = null;
        Assert.Equal(["ran"], callbacks.Calls);
    }

    // ----- a callback that publishes to the id it was called for -----

    /// <summary>Always finds something on the publisher's flow, so that a registration without a context runs apart from it.</summary>
    private sealed class ShowsThrough : IAsyncResponseContextPropagator
    {
        public void Capture(IDictionary<string, string> carrier) => carrier["tenant"] = "publisher";

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => Mock.Of<IDisposable>();
    }

    private static Task PublishAsync(IServiceProvider provider, bool exception, string id = Id)
    {
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        return exception
            ? publisher.SetException(new InvalidOperationException("remote failure"), id)
            : publisher.SetResponse(new Resumes(), id);
    }

    /// <summary>"For whoever waits by now." Nobody does, and what the publish finds is the registration that the callback runs for.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ACallbackThatPublishesToItsOwnId_IsCalledOnce(bool exception, bool apart)
    {
        var callbacks = new Callbacks();
        var log = new CollectingLogger();
        await using var provider = Build(
            callbacks,
            services => services.AddSingleton(log.For<InMemoryAsyncResponseChannel>()),
            builder => _ = apart ? builder.WithContextPropagator<ShowsThrough>() : builder);
        callbacks.OnResume = id => PassOnAsync(null, id);
        callbacks.OnFail = PassOnAsync;
        await RegisterAsync<Resumes>(provider, Resume, Fail);

        await PublishAsync(provider, exception).WaitAsync(HangGuard);

        Assert.Equal([$"{(exception ? "fail" : "resume")} {Id}"], callbacks.Calls);
        Assert.Empty(await RegisteredAsync(provider));
        var line = Assert.Single(log.Messages, message => message.Contains("called for", StringComparison.Ordinal));
        Assert.Contains(Id, line, StringComparison.Ordinal);
        Assert.Contains(nameof(ICallbacks), line, StringComparison.Ordinal);

        async Task PassOnAsync(Exception? failure, string id)
        {
            await Task.Yield();
            if (callbacks.Calls.Count < 20) // where nothing else ends it
                await PublishAsync(provider, failure is not null, id);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CallbacksThatPublishToEachOthersIds_AreCalledOnceEach(bool apart)
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks, register: builder => _ = apart ? builder.WithContextPropagator<ShowsThrough>() : builder);
        callbacks.OnResume = async id =>
        {
            await Task.Yield();
            if (callbacks.Calls.Count < 20)
                await PublishAsync(provider, exception: false, id == "a" ? "b" : "a");
        };
        await RegisterAsync<Resumes>(provider, Resume, Fail, "a");
        await RegisterAsync<Resumes>(provider, Resume, Fail, "b");

        await PublishAsync(provider, exception: false, "a").WaitAsync(HangGuard);

        Assert.Equal(["resume a", "resume b"], callbacks.Calls);
    }

    [Fact]
    public async Task WhoeverWaitsByNow_GetsWhatTheCallbackPublishesToItsOwnId()
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        Task<Resumes>? waiting = null;
        callbacks.OnResume = async id =>
        {
            var waiter = await provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter<Resumes>(id, timeout: TimeSpan.FromMinutes(5));
            waiting = waiter.ResponseTask;
            await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Resumes { N = 7 }, id);
        };
        await RegisterAsync<Resumes>(provider, Resume, Fail);

        await PublishAsync(provider, exception: false).WaitAsync(HangGuard);

        Assert.Equal(7, (await waiting!.WaitAsync(HangGuard)).N);
        Assert.Single(callbacks.Calls);
    }

    // ----- what the body of a callback throws -----

    /// <summary>A native library that is missing in one image, a package older than the one compiled against: another replica has them.</summary>
    [Theory]
    [InlineData("member", false)]
    [InlineData("type", false)]
    [InlineData("library", false)]
    [InlineData("member", true)]
    [InlineData("type", true)]
    [InlineData("library", true)]
    public async Task WhatTheBodyOfACallbackThrows_IsNeverTakenForAWiringFault(string lacks, bool failureRoute)
    {
        var clock = new VirtualTimeProvider();
        var callbacks = new Callbacks();
        callbacks.OnResume = _ => ThrowAsync();
        callbacks.OnFail = (_, _) => ThrowAsync();
        await using var provider = Build(callbacks, services => services.AddSingleton<TimeProvider>(clock));
        await RegisterAsync<Resumes>(provider, Resume, Fail);

        var failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => DriveAsync(clock, PublishAsync(provider, failureRoute)));

        Assert.Equal(failureRoute ? LostSubscriberCallbackDispatcher.FailureCallbackAttempts : 1, failure.Attempts);
        Assert.Equal(Enumerable.Repeat($"{(failureRoute ? "fail" : "resume")} {Id}", failure.Attempts), callbacks.Calls);
        Assert.Single(await RegisteredAsync(provider));

        async Task ThrowAsync()
        {
            await Task.Yield(); // part of the work is done by now
            throw lacks switch
            {
                "member" => new MissingMethodException("Method not found: 'Void Shop.Pdf.Render()'."),
                "type" => new TypeLoadException("Could not load type 'Shop.Pdf'."),
                _ => new DllNotFoundException("Unable to load shared library 'libpdf'.")
            };
        }
    }

    /// <summary>A class of this application with a method that takes a type which only another version has.</summary>
    private static Type AServiceWithAnUnknownParameterType(out object instance)
    {
        var name = $"Round71.Shop{Guid.NewGuid():N}";
        var module = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(name), AssemblyBuilderAccess.Run).DefineDynamicModule(name);
        var neverCreated = module.DefineType($"{name}.Money", TypeAttributes.Public);
        var service = module.DefineType($"{name}.Handler", TypeAttributes.Public);
        var method = service.DefineMethod("HandleAsync", MethodAttributes.Public, typeof(Task), [neverCreated]).GetILGenerator();
        method.Emit(OpCodes.Ldnull);
        method.Emit(OpCodes.Ret);
        var type = service.CreateType();
        instance = Activator.CreateInstance(type)!;
        return type;
    }

    /// <summary>
    /// Nothing of the application's has run by then, and the call cannot be made here however often it is tried. A resume that ends so
    /// goes to its own failure callback, a failure callback is left to the watchdog.
    /// </summary>
    [Theory]
    [InlineData("a span", false)]
    [InlineData("a span", true)]
    [InlineData("an unknown type", false)]
    [InlineData("an unknown type", true)]
    public async Task ACallThatCannotBeBound_IsAWiringFault(string parameter, bool failureRoute)
    {
        var callbacks = new Callbacks();
        var unbindable = Call(typeof(ICallbacks).FullName!, nameof(ICallbacks.TakeSpanAsync), CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId));
        await using var provider = Build(callbacks, services =>
        {
            if (parameter is not "an unknown type")
                return;

            var service = AServiceWithAnUnknownParameterType(out var instance);
            services.AddSingleton(service, instance);
            unbindable = Call(service.FullName!, "HandleAsync", CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId));
        });
        await RegisterAsync<Resumes>(provider, failureRoute ? Resume : unbindable, failureRoute ? unbindable : Fail);

        await PublishAsync(provider, exception: failureRoute).WaitAsync(HangGuard);

        if (failureRoute)
        {
            Assert.Empty(callbacks.Calls);
            Assert.Single(await RegisteredAsync(provider));
        }
        else
        {
            Assert.Equal([$"fail {Id}"], callbacks.Calls);
            Assert.Contains(unbindable.MethodName, Assert.Single(callbacks.Failures).Message, StringComparison.Ordinal);
            Assert.Empty(await RegisteredAsync(provider));
        }
    }

    /// <summary>A service whose methods cannot be looked at here.</summary>
    private sealed class Lacking(Exception why) : TypeDelegator(typeof(ICallbacks))
    {
        public override MethodInfo[] GetMethods(BindingFlags bindingAttr) => throw why;
    }

    /// <summary>
    /// Another replica may have the assembly that a parameter's type is in, or its right version. A callback that is given up here would
    /// not be called there.
    /// </summary>
    [Theory]
    [InlineData("missing")]
    [InlineData("another version")]
    [InlineData("damaged")]
    public void ACallThatNeedsAnAssemblyWhichThisProcessLacks_IsNoWiringFault(string assembly)
    {
        const string name = "Shop.Contracts, Version=2.0.0.0, Culture=neutral, PublicKeyToken=null";
        Exception lacks = assembly switch
        {
            "missing" => new FileNotFoundException("Could not load file or assembly.", name),
            "another version" => new FileLoadException("The located assembly's manifest definition does not match the assembly reference.", name),
            _ => new BadImageFormatException("Bad IL format.", name)
        };

        var failure = Assert.ThrowsAny<Exception>(() => ReflectionExtensions.EnsureBindable(new Lacking(lacks), nameof(ICallbacks.ResumeAsync), 1));

        Assert.Same(lacks, failure);
        Assert.False(LostSubscriberCallbackDispatcher.IsPermanentCallbackFailure(failure));
    }

    // ----- a payload that is a struct, where there is no payload -----

    [Theory]
    [InlineData("exception", nameof(InvalidDataException), true)]
    [InlineData("not json", nameof(InvalidDataException), true)]
    [InlineData("null", nameof(AsyncResponseDomainFailureException), true)]
    [InlineData("exception", nameof(InvalidDataException), false)]
    [InlineData("not json", nameof(InvalidDataException), false)]
    [InlineData("null", nameof(AsyncResponseDomainFailureException), false)]
    public async Task ATechnicalFailure_ReachesAFailureCallbackThatAlsoTakesThePayload(string signal, string exception, bool isStruct)
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        if (isStruct)
        {
            await RegisterAsync<StructResult>(provider, null, CallbackExpressionConverter.ToReflectionCall<ICallbacks>(
                c => c.FailStructAsync(Placeholder.Payload<StructResult>(), Placeholder.Exception(), Placeholder.CorrelationId())));
        }
        else
        {
            await RegisterAsync<Resumes>(provider, null, CallbackExpressionConverter.ToReflectionCall<ICallbacks>(
                c => c.FailClassAsync(Placeholder.Payload<Resumes>()!, Placeholder.Exception(), Placeholder.CorrelationId())));
        }

        await (signal is "exception"
            ? provider.GetRequiredService<IAsyncResponsePublisher>().SetException(new InvalidDataException("the remote system refused"), Id)
            : provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(signal, Id)).WaitAsync(HangGuard);

        Assert.Equal([$"fail with {(isStruct ? "a struct of 0" : "no payload")}, {exception}"], callbacks.Calls);
        Assert.Empty(await RegisteredAsync(provider));
    }

    /// <summary>A stored <c>null</c> for a number is another matter: the callback was registered with it, and no build can pass it.</summary>
    [Fact]
    public async Task AStoredNullForAValueType_StaysAWiringFault()
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        await RegisterAsync<StructResult>(provider, null, Call(
            typeof(ICallbacks).FullName!,
            nameof(ICallbacks.FailStructAsync),
            CallbackParam.ForValue(null),
            CallbackParam.ForPlaceholder(PlaceholderType.Exception),
            CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)));

        await PublishAsync(provider, exception: true).WaitAsync(HangGuard);

        Assert.Empty(callbacks.Calls);
        Assert.Single(await RegisteredAsync(provider));
    }

    // ----- the store that the watchdog scans -----

    /// <summary>A store of the application's own, in another database than the channel's.</summary>
    private class OwnStore : IRecoveryStateStore
    {
        private readonly InMemoryRecoveryStateStore _inner = new();

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default) => _inner.SaveAsync(correlationId, state, ttl, cancellationToken);

        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default) => _inner.GetAllAsync(correlationId, cancellationToken);

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default) => _inner.TryDeleteAsync(correlationId, registrationId, cancellationToken);

        public IAsyncEnumerable<RecoveryState> ScanAsync(CancellationToken cancellationToken = default) => _inner.ScanAsync(cancellationToken);
    }

    private sealed class OwnScannableStore : OwnStore, IRecoveryStateScanner;

    public static TheoryData<string> Channels => ["in-memory", "Redis", "NATS", "PostgreSQL", "SQL Server", "MongoDB"];

    private static ServiceProvider BuildWithChannel(string channel, Func<IServiceProvider, IRecoveryStateStore>? store)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        var builder = services.AddAsyncResponse();
        _ = channel switch
        {
            "Redis" => builder.WithRedisChannel(),
            "NATS" => builder.WithNatsChannel(),
            "PostgreSQL" => builder.WithPostgreSqlChannel(),
            "SQL Server" => builder.WithSqlServerChannel(options => options.ConnectionString = "Server=127.0.0.1,1;User Id=x;Password=x"),
            "MongoDB" => builder.WithMongoDbChannel(),
            _ => builder.WithInMemoryChannel()
        };
        services.AddSingleton(Mock.Of<IConnectionMultiplexer>());
        services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://127.0.0.1:1" }));
        services.AddSingleton(_ => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x"));
        services.AddSingleton(_ => new MongoClient("mongodb://127.0.0.1:1").GetDatabase("round71"));
        if (store is not null)
            services.AddSingleton(store);
        return services.BuildServiceProvider();
    }

    /// <summary>Bound to the channel's own store beside another one, the watchdog looks at an empty table for ever and reports that all is well.</summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public async Task TheWatchdogScansTheStoreThatTheChannelWritesTo(string channel)
    {
        await using (var asRegistered = BuildWithChannel(channel, store: null))
            Assert.Same(asRegistered.GetRequiredService<IRecoveryStateStore>(), asRegistered.GetRequiredService<IRecoveryStateScanner>());

        await using (var own = BuildWithChannel(channel, _ => new OwnScannableStore()))
            Assert.Same(own.GetRequiredService<IRecoveryStateStore>(), own.GetRequiredService<IRecoveryStateScanner>());

        // One that cannot be scanned switches the watchdog off, and the health check says so.
        await using var unscannable = BuildWithChannel(channel, _ => new OwnStore());
        Assert.IsType<AsyncResponseWatchdog.NonScanningRecoveryStateScanner>(unscannable.GetRequiredService<IRecoveryStateScanner>());
    }

    // ----- a trigger that fails although the answer is there -----

    private static HttpRequestException TheReplyIsLost() => new("the reply to the call is lost");

    [Fact]
    public async Task AnAnswerThatCameBeforeItsTriggerFailed_IsReturned_AndTheLogHasWhatTheTriggerThrew()
    {
        var log = new CollectingLogger();
        await using var provider = Build(new Callbacks(), services => services.AddSingleton<ILoggerFactory>(new Factory(log)).AddSingleton(typeof(ILogger<>), typeof(Logger<>)));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        string? id = null;

        // The remote system does the work within the call that asks for it, and answers.
        var answer = await provider.GetRequiredService<IRecoverableAsyncResponseBuilder>().For<Resumes>().WithTimeout(TimeSpan.FromMinutes(5)).WaitAsync(async context =>
        {
            id = context.CorrelationId;
            await publisher.SetResponse(new Resumes { N = 7 }, id);
            throw TheReplyIsLost();
        }).WaitAsync(HangGuard);

        Assert.Equal(7, answer.N);
        Assert.Empty(await RegisteredAsync(provider, id!));
        var line = Assert.Single(log.Entries, entry => entry.Exception is HttpRequestException);
        Assert.Contains(id!, line.Message, StringComparison.Ordinal);
    }

    /// <summary>One terminal outcome wins the wait, and the caller hears of its own call. What the remote system said is in the log, and nowhere unobserved.</summary>
    [Theory]
    [InlineData("card declined")]
    [InlineData("Timed out waiting for response")]
    public async Task AWaitThatHasFailedBeforeItsTrigger_IsLogged_AndTheTriggersExceptionIsThrown(string reason)
    {
        var unobserved = new ConcurrentQueue<string>(); // of the whole process: this wait's name its id
        void Unobserved(object? sender, UnobservedTaskExceptionEventArgs args) => unobserved.Enqueue(args.Exception.ToString());
        bool IsUnobserved(string id) => unobserved.Any(exception => exception.Contains(id, StringComparison.Ordinal));
        var log = new CollectingLogger();
        string id;
        TaskScheduler.UnobservedTaskException += Unobserved;
        try
        {
            await using var provider = Build(new Callbacks(), services => services.AddSingleton<ILoggerFactory>(new Factory(log)).AddSingleton(typeof(ILogger<>), typeof(Logger<>)));
            id = await FailAsync(provider, reason);
            for (var i = 0; i < 10 && !IsUnobserved(id); i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                await Task.Delay(20);
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Unobserved;
        }

        Assert.False(IsUnobserved(id), "nobody has looked at what ended the wait");
        var line = Assert.Single(log.Entries, entry => entry.Exception is not null && entry.Message.Contains(id, StringComparison.Ordinal));
        Assert.Contains(reason, $"{line.Message} {line.Exception}", StringComparison.Ordinal);
        Assert.Contains(TheReplyIsLost().Message, $"{line.Message} {line.Exception}", StringComparison.Ordinal);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task<string> FailAsync(IServiceProvider provider, string reason)
        {
            var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
            var subscriber = provider.GetRequiredService<IActiveSubscriberProbe>();
            var isTimeout = reason != "card declined";
            string? id = null;
            await Assert.ThrowsAsync<HttpRequestException>(() => provider.GetRequiredService<IAsyncResponseBuilder>()
                .For<Resumes>()
                .WithTimeout(isTimeout ? TimeSpan.FromMilliseconds(30) : TimeSpan.FromMinutes(5))
                .WaitAsync(async context =>
                {
                    id = context.CorrelationId;
                    if (!isTimeout)
                        await publisher.SetException(new InvalidOperationException($"{reason} for {id}"), id);
                    while (await subscriber.CountActiveSubscribersAsync(id) > 0) // until the wait has ended
                        await Task.Delay(5);
                    throw TheReplyIsLost();
                })).WaitAsync(HangGuard);
            return id!;
        }
    }

    private sealed class Factory(CollectingLogger log) : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName) => log;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public void Dispose()
        {
        }
    }
}
