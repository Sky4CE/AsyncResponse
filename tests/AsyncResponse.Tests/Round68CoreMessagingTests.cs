using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 core regressions: what the lost-subscriber failure route says about a response that did
/// not decline, the in-memory registration of a wait longer than <c>RecoveryStateExpiry</c>, a
/// waiter that ends without giving up its registration, a worker envelope of a newer shape, and
/// two diagnostics that could replace the outcome they describe. The rules every channel shares are
/// facts of <c>ChannelConformanceSuite</c>; the payload type of a process that has only just
/// started is in <see cref="Round68ColdStartTests"/>.
/// </summary>
public sealed class Round68CoreMessagingTests
{
    private const string CorrelationId = "round68-core";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private interface IFlowCallbacks
    {
        Task ResumeAsync(OperationResult result);

        Task FailAsync(Exception exception);

        Task RunAsync();
    }

    private sealed class FlowCallbacks : IFlowCallbacks
    {
        public List<OperationResult> Resumed { get; } = [];

        public List<Exception> Failed { get; } = [];

        public int Runs { get; private set; }

        public Task ResumeAsync(OperationResult result)
        {
            Resumed.Add(result);
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception exception)
        {
            Failed.Add(exception);
            return Task.CompletedTask;
        }

        public Task RunAsync()
        {
            Runs++;
            return Task.CompletedTask;
        }
    }

    /// <summary>Records every line behind the real logging pipeline, which rethrows what a provider throws.</summary>
    private sealed class LogSink : ILoggerProvider, ILogger
    {
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        public bool ThrowOnError { get; init; }

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get
            {
                lock (_entries)
                    return [.. _entries];
            }
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_entries)
                _entries.Add((logLevel, formatter(state, exception)));

            if (ThrowOnError && logLevel >= LogLevel.Error)
                throw new InvalidOperationException("log sink failed");
        }

        public void Dispose()
        {
        }
    }

    private static ServiceProvider BuildProvider(
        FlowCallbacks flow,
        LogSink? logs = null,
        IAsyncResponseContextPropagator? propagator = null,
        TimeProvider? clock = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.ClearProviders().SetMinimumLevel(LogLevel.Debug);
            if (logs is not null)
                logging.AddProvider(logs);
        });
        services.AddSingleton<IFlowCallbacks>(flow);
        if (propagator is not null)
            services.AddSingleton(propagator);
        if (clock is not null)
            services.AddSingleton(clock);
        services.AddAsyncResponse().WithInMemoryChannel();
        return services.BuildServiceProvider();
    }

    private static ReflectionCallDto Callback(string method, params CallbackParam[] parameters)
        => new() { ServiceInterfaceFullName = typeof(IFlowCallbacks).FullName!, MethodName = method, Params = parameters };

    private static ReflectionCallDto ResumeCallback()
        => Callback(nameof(IFlowCallbacks.ResumeAsync), CallbackParam.ForPlaceholder(PlaceholderType.Payload));

    private static ReflectionCallDto FailureCallback()
        => Callback(nameof(IFlowCallbacks.FailAsync), CallbackParam.ForPlaceholder(PlaceholderType.Exception));

    private static Task SaveRegistrationAsync(IServiceProvider provider, string payloadTypeName, ReflectionCallDto? resume)
        => provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            CorrelationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = CorrelationId,
                PayloadTypeFullName = payloadTypeName,
                RegisteredAtUtc = DateTime.UtcNow,
                ResumeCallback = resume,
                FailureCallback = FailureCallback()
            },
            TimeSpan.FromHours(1));

    // ----- the failure route says why -----

    /// <summary>
    /// Red before: the type name was never logged, and the log line and the exception both said
    /// that the response, which reported success, had "declined to resume".
    /// </summary>
    [Fact]
    public async Task AnUnresolvablePayloadType_IsLoggedAsAnError_AndThePayloadIsNotBlamed()
    {
        var flow = new FlowCallbacks();
        var logs = new LogSink();
        await using var provider = BuildProvider(flow, logs);
        await SaveRegistrationAsync(provider, "Round68.Contracts.RenamedResult", ResumeCallback());

        await provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleResponseMessageAsync("""{"Status":2,"Message":"order-4711"}""", CorrelationId);

        Assert.Empty(flow.Resumed);
        var failure = Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(flow.Failed));
        Assert.Contains("could not be classified (its payload type does not resolve in this process)", failure.Message, StringComparison.Ordinal);
        Assert.Contains("'Round68.Contracts.RenamedResult'", failure.Message, StringComparison.Ordinal);
        Assert.Contains("order-4711", failure.PayloadJson, StringComparison.Ordinal);
        Assert.Contains(logs.Entries, entry => entry.Level == LogLevel.Error
            && entry.Message.Contains("names a payload type that is not resolved: Round68.Contracts.RenamedResult", StringComparison.Ordinal));
        Assert.DoesNotContain(logs.Entries, entry => entry.Message.Contains("declined", StringComparison.Ordinal));
        Assert.DoesNotContain(logs.Entries, entry => entry.Message.Contains("order-4711", StringComparison.Ordinal));
    }

    /// <summary>Red before: a response that asked to resume was reported as having "declined to resume the flow".</summary>
    [Fact]
    public async Task AResumableResponseWithoutAResumeCallback_TellsTheFailureCallbackWhatIsMissing()
    {
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(flow);
        await SaveRegistrationAsync(provider, typeof(OperationResult).FullName!, resume: null);

        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed }, CorrelationId);

        var failure = Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(flow.Failed));
        Assert.Contains("asked to resume, but no resume callback is registered", failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("declined", failure.Message, StringComparison.Ordinal);
    }

    // ----- the in-memory registration lives as long as its wait -----

    /// <summary>
    /// Red before: the registration was saved with <c>RecoveryStateExpiry</c> (30 minutes) whatever
    /// the wait's own timeout, so a restart after that left the late response nothing to route to.
    /// </summary>
    [Fact]
    public async Task InMemory_AWaitLongerThanTheRecoveryExpiry_KeepsItsRegistrationForTheWholeWait()
    {
        var flow = new FlowCallbacks();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
            options.ConfigureServices = services => services.AddSingleton<IFlowCallbacks>(flow));
        await using var waiter = await harness.Services.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
            .CreateRecoverableResponseWaiter<OperationResult>(CorrelationId, ResumeCallback(), timeout: TimeSpan.FromHours(2));

        await harness.AdvanceAsync(TimeSpan.FromMinutes(31));
        await harness.SimulateRestartAsync();
        await harness.PublishAsync(new OperationResult { Status = OperationStatus.Completed, Message = "late" }, CorrelationId);

        Assert.Equal("late", Assert.Single(flow.Resumed).Message);
    }

    // ----- a wait that ends without giving up its registration -----

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(
        IServiceProvider provider,
        Func<OperationResult, ValueTask<bool>>? until = null)
        => provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
            .CreateRecoverableResponseWaiter(CorrelationId, ResumeCallback(), FailureCallback(), until, TimeSpan.FromMinutes(5));

    private static Task DisposeKeepingRecoveryAsync(IAsyncResponseWaiter<OperationResult> waiter)
        => Assert.IsAssignableFrom<IRecoveryRetainingWaiter>(waiter).DisposeKeepingRecoveryAsync().AsTask();

    /// <summary>Red before: the only dispose there was deleted the registration, so the late response was dropped.</summary>
    [Fact]
    public async Task InMemory_DisposeKeepingRecovery_LeavesTheRegistration_AndALaterDisposeDoesNotDeleteIt()
    {
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(flow);
        var store = provider.GetRequiredService<IRecoveryStateStore>();
        var waiter = await CreateWaiterAsync(provider);

        await DisposeKeepingRecoveryAsync(waiter);

        Assert.True(waiter.ResponseTask.IsCanceled);
        await waiter.DisposeAsync();
        await DisposeKeepingRecoveryAsync(waiter);
        Assert.Single(await store.GetAllAsync(CorrelationId));

        await provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "late" }, CorrelationId);

        Assert.Equal("late", Assert.Single(flow.Resumed).Message);
        Assert.Empty(await store.GetAllAsync(CorrelationId));
    }

    /// <summary>
    /// The other half of the contract: a response the drain still delivered has settled the wait,
    /// and a registration kept beside it would let a duplicate resume the same flow again.
    /// </summary>
    [Fact]
    public async Task InMemory_DisposeKeepingRecovery_DeletesTheRegistrationOfAResponseTheDrainDelivered()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var provider = BuildProvider(new FlowCallbacks());
        var waiter = await CreateWaiterAsync(provider, async _ =>
        {
            entered.TrySetResult();
            await release.Task;
            return true;
        });

        var publish = provider.GetRequiredService<IAsyncResponsePublisher>()
            .SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "won" }, CorrelationId);
        await entered.Task.WaitAsync(HangGuard);
        var disposal = DisposeKeepingRecoveryAsync(waiter);
        Assert.False(disposal.IsCompleted, "the dispose did not wait for the delivery it found in flight");

        release.SetResult();
        await disposal.WaitAsync(HangGuard);
        await publish.WaitAsync(HangGuard);

        Assert.Equal("won", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(CorrelationId));
    }

    /// <summary>
    /// The registration that stays is there for the next response, also for one that arrives while
    /// the ending wait still drains: queued behind the slow predicate it would be dropped with it.
    /// </summary>
    [Fact]
    public async Task InMemory_AResponsePublishedWhileAKeepingDisposeDrains_GoesToRecovery()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(flow);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var waiter = await CreateWaiterAsync(provider, async result =>
        {
            entered.TrySetResult();
            await release.Task;
            return result.Status == OperationStatus.Completed;
        });

        var progress = publisher.SetResponse(new OperationResult { Status = OperationStatus.Running }, CorrelationId);
        await entered.Task.WaitAsync(HangGuard);
        var disposal = DisposeKeepingRecoveryAsync(waiter);

        await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "terminal" }, CorrelationId).WaitAsync(HangGuard);
        Assert.Equal("terminal", Assert.Single(flow.Resumed).Message);

        release.SetResult();
        await disposal.WaitAsync(HangGuard);
        await progress.WaitAsync(HangGuard);
        Assert.True(waiter.ResponseTask.IsCanceled);
    }

    /// <summary>A clock whose timers never fire, and whose asynchronous timer disposal waits for the test.</summary>
    private sealed class HeldTimerClock : TimeProvider
    {
        public TaskCompletionSource DisposalStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseDisposal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => new HeldTimer(this);

        private sealed class HeldTimer(HeldTimerClock owner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public async ValueTask DisposeAsync()
            {
                owner.DisposalStarted.TrySetResult();
                await owner.ReleaseDisposal.Task;
            }
        }
    }

    /// <summary>
    /// Red before: a simulated restart marked the waiter's cleanup as done, waited for its timer to
    /// go away, and only then cancelled the task, so a dispose in between returned at once and left
    /// its caller reading a response task that was still pending.
    /// </summary>
    [Fact]
    public async Task InMemory_ADisposeWhileARestartAbandonsTheWaiter_ReturnsWithTheResponseTaskSettled()
    {
        var clock = new HeldTimerClock();
        await using var provider = BuildProvider(new FlowCallbacks(), clock: clock);
        var waiter = await CreateWaiterAsync(provider);

        var abandon = provider.GetRequiredService<InMemoryAsyncResponseChannel>().AbandonAllAsync().AsTask();
        await clock.DisposalStarted.Task.WaitAsync(HangGuard);
        await waiter.DisposeAsync();

        Assert.True(waiter.ResponseTask.IsCanceled, $"the disposed waiter's task is {waiter.ResponseTask.Status}");
        clock.ReleaseDisposal.SetResult();
        await abandon.WaitAsync(HangGuard);
    }

    // ----- the ingress and a worker envelope it cannot parse -----

    /// <summary>
    /// Red before: an envelope of a newer schema that no longer has this build's shape failed the
    /// parse before anyone looked at its version, was taken for one no build can read, and was
    /// acknowledged — the job was lost in a rolling deploy.
    /// </summary>
    [Theory]
    [InlineData("""{"SchemaVersion":2,"Invocation":{"Service":"X"}}""")]
    [InlineData("""{"Call":"X.Y","schemaVersion":2}""")]
    public async Task AWorkerEnvelopeOfANewerSchema_IsThrownForRedelivery_WhateverItsShape(string envelope)
    {
        await using var provider = BuildProvider(new FlowCallbacks());
        var ingress = provider.GetRequiredService<IAsyncResponseIngress>();

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => ingress.HandleWorkerMessageAsync(envelope));

        Assert.Contains("schema version 2 is not supported", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>The guard beside it: what no build can read is still acknowledged, or it is redelivered forever.</summary>
    [Theory]
    [InlineData("""{"SchemaVersion":1,"Call":null}""")]
    [InlineData("""{"Invocation":{"Service":"X"}}""")]
    [InlineData("""{"SchemaVersion":2,"Invocation":{""")]
    [InlineData("""{"\ud800":1,"SchemaVersion":2}""")]
    [InlineData("[2]")]
    public async Task AWorkerEnvelopeNoBuildCanRead_IsStillAcknowledged(string envelope)
    {
        await using var provider = BuildProvider(new FlowCallbacks());

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(envelope);
    }

    // ----- diagnostics that must not replace the outcome -----

    private sealed class UnreadableJsonException : JsonException
    {
        public override string Message => throw new InvalidOperationException("the message getter is broken");
    }

    private sealed class FailingPublisher(Exception onResponse, Exception onException) : IRawAsyncResponsePublisher, IAsyncResponsePublisher
    {
        public Task SetRawResponseJson(string responseJson, string correlationId, CancellationToken cancellationToken = default)
            => Task.FromException(onResponse);

        public Task SetResponse<T>(T response, string correlationId, CancellationToken cancellationToken = default) where T : IAsyncResponsePayload
            => Task.FromException(onResponse);

        public Task SetException(Exception exception, string correlationId, CancellationToken cancellationToken = default)
            => Task.FromException(onException);
    }

    /// <summary>Red before: the original error's throwing <c>Message</c> getter, read for the log line, replaced the failure that has to reach the transport.</summary>
    [Fact]
    public async Task Ingress_WhenTheEscalationFailsToo_PropagatesThatFailure_WhateverTheOriginalErrorsGettersDo()
    {
        var brokerDown = new InvalidOperationException("the broker is down");
        var publisher = new FailingPublisher(new UnreadableJsonException(), brokerDown);
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var ingress = new AsyncResponseIngress(
            publisher,
            publisher,
            new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
            new AsyncResponseContextPropagation([]),
            NullLogger<AsyncResponseIngress>.Instance);

        var propagated = await Assert.ThrowsAsync<InvalidOperationException>(
            () => ingress.HandleResponseMessageAsync("""{"Status":2}""", CorrelationId));

        Assert.Same(brokerDown, propagated);
    }

    /// <summary>
    /// Red before: the propagator's failed cleanup was logged unguarded, so a logging provider that
    /// throws failed a job that had already run, and the transport ran it again.
    /// </summary>
    [Fact]
    public async Task APropagatorThatFailsToCleanUp_UnderAThrowingLogger_DoesNotFailTheFinishedJob()
    {
        var flow = new FlowCallbacks();
        var logs = new LogSink { ThrowOnError = true };
        await using var provider = BuildProvider(flow, logs, new ThrowingScopePropagator("tenant", "t-1"));
        var job = new WorkerJobEnvelope
        {
            Call = Callback(nameof(IFlowCallbacks.RunAsync)),
            Context = new Dictionary<string, string> { ["tenant"] = "t-1" }
        };

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(AsyncResponseJson.Serialize(job));

        Assert.Equal(1, flow.Runs);
        Assert.Contains(logs.Entries, entry => entry.Message.Contains("failed to dispose", StringComparison.Ordinal));
    }

    // ----- the contract of a payload held as the marker interface -----

    [JsonPolymorphic(TypeDiscriminatorPropertyName = "$event")]
    [JsonDerivedType(typeof(ParcelShipped), "shipped")]
    public interface IParcelEvent : IAsyncResponsePayload
    {
        string? Parcel { get; }
    }

    public sealed class ParcelShipped : IParcelEvent
    {
        public string? Parcel { get; set; }
    }

    /// <summary>
    /// The contract that names the payload's type as a derived one is the one its waiter reads it by,
    /// wherever it is declared: on a base class, on an interface, or by the application's resolver on
    /// the marker itself, where the code before this round found it too. Without one the payload is
    /// written as what it is. (Red before for all but the first row: always the runtime type.)
    /// </summary>
    [Theory]
    [InlineData(typeof(OperationResult), false, typeof(OperationResult))]
    [InlineData(typeof(ConformancePolyResult), false, typeof(ConformancePolyBase))]
    [InlineData(typeof(ParcelShipped), false, typeof(IParcelEvent))]
    [InlineData(typeof(OperationResult), true, typeof(IAsyncResponsePayload))]
    [InlineData(typeof(ParcelShipped), true, typeof(IParcelEvent))]
    public void APayloadHeldAsTheMarker_IsWrittenByTheContractThatNamesItsType(Type payload, bool markerNamesOperationResult, Type expected)
    {
        var resolver = new DefaultJsonTypeInfoResolver();
        if (markerNamesOperationResult)
        {
            resolver.Modifiers.Add(static contract =>
            {
                if (contract.Type == typeof(IAsyncResponsePayload))
                    contract.PolymorphismOptions = new JsonPolymorphismOptions { DerivedTypes = { new JsonDerivedType(typeof(OperationResult), "operation") } };
            });
        }

        Assert.Equal(expected, PayloadWireType.OfHeldAsMarker(payload, new JsonSerializerOptions { TypeInfoResolver = resolver }));
    }

    /// <summary>The same through a channel. Red before: the waiter faults on the missing discriminator.</summary>
    [Fact]
    public async Task APayloadHeldAsTheMarker_ReachesAWaiterDeclaredForTheInterfaceThatNamesIt()
    {
        await using var provider = BuildProvider(new FlowCallbacks());
        await using var waiter = await provider.GetRequiredService<IAsyncResponseSubscriber>()
            .CreateResponseWaiter<IParcelEvent>(CorrelationId, timeout: TimeSpan.FromMinutes(1));
        IAsyncResponsePayload held = new ParcelShipped { Parcel = "p-1" };

        await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(held, CorrelationId);

        Assert.Equal("p-1", Assert.IsType<ParcelShipped>(await waiter.ResponseTask.WaitAsync(HangGuard)).Parcel);
    }
}
