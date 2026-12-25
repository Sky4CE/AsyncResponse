using System.Collections;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Transactions;
using AsyncResponse.Transports.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Persisted callbacks and worker jobs between the name in a message and the method that runs: which
/// service a rule is asked about, which types a name may build, which methods can be a target at all,
/// and what counts as done once one has run.
/// </summary>
public sealed class Round69CoreCallbackTests
{
    private const string CorrelationId = "round69-callback";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Records every line with its level and exception, behind the real logging pipeline.</summary>
    private sealed class LogSink : ILoggerProvider, ILogger
    {
        private readonly List<(LogLevel Level, string Message, Exception? Error)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message, Exception? Error)> Entries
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
                _entries.Add((logLevel, formatter(state, exception), exception));
        }

        public void Dispose()
        {
        }
    }

    /// <summary>The outcomes the worker-job counter got from this test's own flow.</summary>
    private sealed class WorkerOutcomes : IDisposable
    {
        private readonly AsyncLocal<bool> _thisFlow = new() { Value = true };
        private readonly List<string?> _seen = [];
        private readonly MeterListener _listener;

        public WorkerOutcomes()
        {
            _listener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.worker.jobs")
                        listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
            {
                if (!_thisFlow.Value)
                    return;

                foreach (var tag in tags)
                {
                    if (tag.Key != "outcome")
                        continue;

                    lock (_seen)
                        _seen.Add(tag.Value as string);
                }
            });
            _listener.Start();
        }

        public IReadOnlyList<string?> Seen
        {
            get
            {
                lock (_seen)
                    return [.. _seen];
            }
        }

        public void Dispose() => _listener.Dispose();
    }

    private static ServiceProvider BuildProvider(
        Action<IServiceCollection> configure,
        Action<AsyncResponseRegistrationBuilder>? register = null,
        LogSink? logs = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.ClearProviders().SetMinimumLevel(LogLevel.Debug);
            if (logs is not null)
                logging.AddProvider(logs);
        });
        configure(services);
        var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();
        register?.Invoke(builder);
        return services.BuildServiceProvider();
    }

    private static ReflectionCallDto Call(string service, string method, params CallbackParam[] parameters)
        => new() { ServiceInterfaceFullName = service, MethodName = method, Params = parameters };

    private static Task RunJobAsync(IServiceProvider provider, ReflectionCallDto call, Dictionary<string, string>? context = null)
        => provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleWorkerMessageAsync(AsyncResponseJson.Serialize(new WorkerJobEnvelope { Call = call, Context = context }));

    private static Task RegisterAsync(IServiceProvider provider, ReflectionCallDto? resume, ReflectionCallDto? failure, Dictionary<string, string>? context = null)
        => provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            CorrelationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = CorrelationId,
                PayloadTypeFullName = typeof(OperationResult).FullName,
                RegisteredAtUtc = DateTime.UtcNow,
                Context = context,
                ResumeCallback = resume,
                FailureCallback = failure
            },
            TimeSpan.FromHours(1));

    private static async Task<int> RegistrationsLeftAsync(IServiceProvider provider)
        => (await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(CorrelationId)).Count;

    private static Task PublishCompletedAsync(IServiceProvider provider)
        => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, CorrelationId);

    public interface IFlowCallbacks
    {
        Task ResumeAsync();

        Task FailAsync(Exception exception);
    }

    private sealed class FlowCallbacks : IFlowCallbacks
    {
        public int Resumed { get; private set; }

        public List<Exception> Failed { get; } = [];

        public Task ResumeAsync()
        {
            Resumed++;
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception exception)
        {
            Failed.Add(exception);
            return Task.CompletedTask;
        }
    }

    private static ReflectionCallDto ResumeCallback()
        => Call(typeof(IFlowCallbacks).FullName!, nameof(IFlowCallbacks.ResumeAsync));

    private static ReflectionCallDto FailureCallback()
        => Call(typeof(IFlowCallbacks).FullName!, nameof(IFlowCallbacks.FailAsync), CallbackParam.ForPlaceholder(PlaceholderType.Exception));

    // ----- a callback rule judges the service, whatever the message calls it -----

    public interface IAdminJobs
    {
        Task WipeAsync();
    }

    public interface IOrderJobs
    {
        Task RunAsync();
    }

    public interface ITenantJobs<T>
    {
        Task RunAsync();
    }

    public sealed class Secret;

    private sealed class Jobs : IAdminJobs, IOrderJobs, ITenantJobs<Secret>
    {
        public int Wipes { get; private set; }

        public int Runs { get; private set; }

        public Task WipeAsync()
        {
            Wipes++;
            return Task.CompletedTask;
        }

        public Task RunAsync()
        {
            Runs++;
            return Task.CompletedTask;
        }
    }

    private static void AddJobs(IServiceCollection services, Jobs jobs)
        => services.AddSingleton<IAdminJobs>(jobs).AddSingleton<IOrderJobs>(jobs).AddSingleton<ITenantJobs<Secret>>(jobs);

    /// <summary>Everything of this application except the admin service, and for a generic one except its secret form.</summary>
    private static bool EverythingButAdmin(string service, string method)
        => service.StartsWith("AsyncResponse.Tests.", StringComparison.Ordinal)
           && service != typeof(IAdminJobs).FullName
           && service != typeof(ITenantJobs<Secret>).FullName;

    private sealed class CustomAuthorizer(Func<string, string, bool> isAllowed) : IAsyncResponseCallbackAuthorizer
    {
        public bool IsAllowed(string serviceInterfaceFullName, string methodName) => isAllowed(serviceInterfaceFullName, methodName);
    }

    private static Action<AsyncResponseRegistrationBuilder> Authorize(bool custom, Func<string, string, bool> rule)
        => builder => _ = custom
            ? builder.AuthorizeCallbacks(new CustomAuthorizer(rule))
            : builder.AuthorizeCallbacks(allow => allow.Allow(rule).Allow<IFlowCallbacks>());

    private static readonly string ThisAssembly = typeof(Round69CoreCallbackTests).Assembly.GetName().Name!;

    public static TheoryData<string, string> SpellingsOfAnExcludedService => new()
    {
        { typeof(IAdminJobs).FullName!, nameof(IAdminJobs.WipeAsync) },
        { $"{typeof(IAdminJobs).FullName}, {ThisAssembly}", nameof(IAdminJobs.WipeAsync) },
        { typeof(IAdminJobs).AssemblyQualifiedName!, nameof(IAdminJobs.WipeAsync) },
        { typeof(ITenantJobs<Secret>).FullName!, nameof(ITenantJobs<Secret>.RunAsync) },
        { $"{typeof(ITenantJobs<>).FullName}[[{typeof(Secret).FullName}, {ThisAssembly}]]", nameof(ITenantJobs<Secret>.RunAsync) },
        { $"{typeof(ITenantJobs<>).FullName}[[{typeof(Secret).FullName}, {ThisAssembly}]], {ThisAssembly}", nameof(ITenantJobs<Secret>.RunAsync) }
    };

    [Theory]
    [MemberData(nameof(SpellingsOfAnExcludedService))]
    public async Task AServiceARuleExcludes_IsRefused_HoweverTheMessageSpellsIt(string service, string method)
    {
        foreach (var custom in new[] { false, true })
        {
            var jobs = new Jobs();
            var flow = new FlowCallbacks();
            await using var provider = BuildProvider(
                services => AddJobs(services.AddSingleton<IFlowCallbacks>(flow), jobs),
                Authorize(custom, EverythingButAdmin));

            var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => RunJobAsync(provider, Call(service, method)));
            Assert.Contains("not authorized", refusal.Message, StringComparison.Ordinal);

            await RegisterAsync(provider, resume: Call(service, method), FailureCallback());
            await PublishCompletedAsync(provider);
            Assert.Contains("not authorized", Assert.Single(flow.Failed).Message, StringComparison.Ordinal);

            Assert.Equal((0, 0), (jobs.Wipes, jobs.Runs));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServiceARuleAllows_RunsUnderItsQualifiedNameToo(bool custom)
    {
        var jobs = new Jobs();
        await using var provider = BuildProvider(services => AddJobs(services, jobs), Authorize(custom, EverythingButAdmin));

        await RunJobAsync(provider, Call(typeof(IOrderJobs).FullName!, nameof(IOrderJobs.RunAsync)));
        await RunJobAsync(provider, Call(typeof(IOrderJobs).AssemblyQualifiedName!, nameof(IOrderJobs.RunAsync)));

        Assert.Equal(2, jobs.Runs);
    }

    /// <summary>A name on the list is an answer about that very name: nothing else has to be on it.</summary>
    [Fact]
    public async Task AQualifiedNameThatIsOnTheListItself_Runs()
    {
        var jobs = new Jobs();
        var qualified = $"{typeof(IOrderJobs).FullName}, {ThisAssembly}";
        await using var provider = BuildProvider(services => AddJobs(services, jobs), builder => builder.AuthorizeCallbacks(allow => allow.Allow(qualified)));

        await RunJobAsync(provider, Call(qualified, nameof(IOrderJobs.RunAsync)));

        Assert.Equal(1, jobs.Runs);
    }

    private sealed class TenantPropagator : IAsyncResponseContextPropagator
    {
        public static readonly AsyncLocal<string?> Tenant = new();

        public void Capture(IDictionary<string, string> carrier)
        {
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            Tenant.Value = carrier.GetValueOrDefault("tenant");
            return new Scope();
        }

        private sealed class Scope : IDisposable
        {
            public void Dispose() => Tenant.Value = null;
        }
    }

    /// <summary>
    /// A rule may look at the ambient tenant, and a message carries a tenant of its own. The question
    /// about the resolved service is asked before that one is in force, like the question about the name.
    /// </summary>
    [Theory]
    [InlineData("worker job")]
    [InlineData("resume callback")]
    [InlineData("failure callback")]
    public async Task ARuleThatReadsTheAmbientTenant_IsNotAnsweredByTheTenantTheMessageBrings(string target)
    {
        var jobs = new Jobs();
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(
            services => AddJobs(services.AddSingleton<IFlowCallbacks>(flow), jobs),
            builder => builder
                .WithContextPropagator<TenantPropagator>()
                .AuthorizeCallbacks(new CustomAuthorizer((service, _) => service != typeof(IAdminJobs).FullName || TenantPropagator.Tenant.Value == "root")));
        var call = Call($"{typeof(IAdminJobs).FullName}, {ThisAssembly}", nameof(IAdminJobs.WipeAsync));
        var context = new Dictionary<string, string> { ["tenant"] = "root" };

        switch (target)
        {
            case "worker job":
                await Assert.ThrowsAnyAsync<InvalidOperationException>(() => RunJobAsync(provider, call, context));
                break;
            case "resume callback":
                await RegisterAsync(provider, resume: call, FailureCallback(), context);
                await PublishCompletedAsync(provider);
                Assert.Contains("not authorized", Assert.Single(flow.Failed).Message, StringComparison.Ordinal);
                break;
            default:
                await RegisterAsync(provider, resume: null, failure: call, context);
                await provider.GetRequiredService<IAsyncResponsePublisher>().SetException(new TimeoutException(), CorrelationId);
                Assert.Equal(1, await RegistrationsLeftAsync(provider));
                break;
        }

        Assert.Equal(0, jobs.Wipes);
    }

    // ----- a generic service name builds a type only for a service that is registered -----

    public sealed class UnknownKey;

    private static readonly string UnregisteredGeneric =
        $"{typeof(Dictionary<,>).FullName}[[{typeof(UnknownKey).AssemblyQualifiedName}],[{typeof(Version).AssemblyQualifiedName}]]";

    [Fact]
    public async Task AGenericServiceNobodyRegistered_IsRefused_BeforeItsTypeIsBuilt()
    {
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(services => services
            .AddSingleton<IFlowCallbacks>(flow)
            .AddSingleton<IHostApplicationLifetime, HostLifetime>());
        var call = Call(UnregisteredGeneric, "Add", CallbackParam.ForValue(1), CallbackParam.ForValue(2));

        var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => RunJobAsync(provider, call));
        Assert.Contains("is not registered", refusal.Message, StringComparison.Ordinal);

        await RegisterAsync(provider, resume: call, FailureCallback());
        await PublishCompletedAsync(provider);
        Assert.Contains("is not registered", Assert.Single(flow.Failed).Message, StringComparison.Ordinal);

        Assert.False(ResolvedServiceNames.Contains(UnregisteredGeneric), "the message's name built a type that stays for the life of the process");
    }

    public interface IHandler<T>
    {
        Task HandleAsync(string value);
    }

    public sealed class HandledCalls
    {
        public List<string> Seen { get; } = [];
    }

    private sealed class Handler<T>(HandledCalls calls) : IHandler<T>
    {
        public Task HandleAsync(string value)
        {
            calls.Seen.Add($"{typeof(T).Name}:{value}");
            return Task.CompletedTask;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARegisteredGenericService_Runs_AlsoWhenItIsRegisteredAfterTheLibrary(bool open)
    {
        var calls = new HandledCalls();
        await using var provider = BuildProvider(
            services => services.AddSingleton(calls),
            builder => _ = open
                ? builder.Services.AddScoped(typeof(IHandler<>), typeof(Handler<>))
                : builder.Services.AddScoped<IHandler<Secret>, Handler<Secret>>());

        await RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IHandler<Secret>>(handler => handler.HandleAsync("a")));
        await RunJobAsync(provider, Call($"{typeof(IHandler<>).FullName}[[{typeof(Secret).FullName}, {ThisAssembly}]]", nameof(IHandler<Secret>.HandleAsync), CallbackParam.ForValue("b")));

        Assert.Equal(["Secret:a", "Secret:b"], calls.Seen);
    }

    /// <summary>A container of another make: its registrations need not be in the service collection.</summary>
    private sealed class ForeignContainer : IServiceProvider
    {
        public object? GetService(Type serviceType) => null;
    }

    [Fact]
    public async Task TheRegistrations_ExcludeOnlyWhatTheyCanJudge()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IHostApplicationLifetime, HostLifetime>();
        await using var provider = services.BuildServiceProvider();
        var registrations = new GenericServiceRegistrations(services, provider);
        services.AddSingleton(typeof(IHandler<>), typeof(Handler<>));

        Assert.True(registrations.Excludes(UnregisteredGeneric));
        Assert.True(registrations.Excludes(UnregisteredGeneric), "the verdict is kept");
        Assert.True(registrations.Excludes($"{typeof(IOrderJobs).FullName}[]"), "an array is no service");
        Assert.True(registrations.Excludes($"{typeof(IHandler<Secret>).FullName}[]"), "nor is an array of a registered one");

        Assert.False(registrations.Excludes(typeof(IHandler<Secret>).FullName!));
        Assert.False(registrations.Excludes(typeof(IOrderJobs).FullName!), "a plain name builds nothing");
        Assert.False(registrations.Excludes("Nowhere.Loaded`1[[System.String]]"), "left to the resolvers");
        Assert.False(registrations.Excludes("N.T`1[[" + new string('x', AsyncResponseTypeResolution.MaxTypeNameLength) + "]]"), "left to the resolver's own limits");
        Assert.False(new GenericServiceRegistrations(services, new ForeignContainer()).Excludes(UnregisteredGeneric));
    }

    /// <summary>Counts how often it is asked for the registrations, which may walk every loaded assembly for an answer.</summary>
    private sealed class CountingProvider(IServiceProvider inner) : IServiceProvider
    {
        public int Asked { get; set; }

        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(GenericServiceRegistrations))
                Asked++;
            return inner.GetService(serviceType);
        }
    }

    /// <summary>
    /// A service that was renamed or removed fails on every delivery. The first one looks for it in every
    /// loaded assembly, and the others know.
    /// </summary>
    [Fact]
    public async Task AGenericServiceThatDoesNotExist_IsLookedForOnce()
    {
        const string Name = "Nowhere.Defined`1[[System.String]]";
        await using var provider = BuildProvider(services => services.AddSingleton<IHostApplicationLifetime, HostLifetime>());
        var counting = new CountingProvider(provider);
        Task FailAsync() => Assert.ThrowsAnyAsync<InvalidOperationException>(
            () => counting.InvokeAsync(new ReflectionInvocationDto { ServiceInterfaceFullName = Name, MethodName = "RunAsync", Params = [] }));

        for (var attempt = 0; attempt < 100; attempt++)
        {
            await FailAsync();
            counting.Asked = 0;
            if (!UnresolvableTypeNames.IsKnownMiss(Name))
                continue;

            await FailAsync();

            // Another test may load an assembly at any time, which makes every such name worth a new look.
            if (!UnresolvableTypeNames.IsKnownMiss(Name))
                continue;

            Assert.Equal(0, counting.Asked);
            return;
        }

        Assert.Fail("the name was never remembered");
    }

    /// <summary>Each is named by one test case only: a name that has been resolved once is not judged again.</summary>
    public sealed class HostsOwn;

    public sealed class ConsolesOwn;

    private sealed class HostLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication()
        {
        }
    }

    /// <summary>
    /// A module that fills a collection of its own, which the application copies into its own: the library
    /// was added to the module's and cannot see what the application has registered. Where there is a host,
    /// its services give that away; a console tool or a function has none.
    /// </summary>
    [Fact]
    public async Task AGenericServiceOfTheApplication_Runs_WhenTheLibraryWasAddedToAModulesCollection()
    {
        await RunAsync<HostsOwn>(application => application.AddSingleton<IHostApplicationLifetime, HostLifetime>());
        await RunAsync<ConsolesOwn>(_ => { });

        static async Task RunAsync<T>(Action<IServiceCollection> configure)
        {
            var calls = new HandledCalls();
            var module = new ServiceCollection();
            module.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();

            IServiceCollection application = new ServiceCollection();
            configure(application);
            application.AddLogging().AddSingleton(calls).AddSingleton<IHandler<T>, Handler<T>>();
            foreach (var descriptor in module)
                application.Add(descriptor);
            await using var provider = application.BuildServiceProvider();

            await RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IHandler<T>>(handler => handler.HandleAsync("a")));

            Assert.Equal([$"{typeof(T).Name}:a"], calls.Seen);
        }
    }

    // ----- a response that cannot be read says why -----

    public sealed class UndecidedResult : IAsyncResponsePayload
    {
        public string? Message { get; set; }

        public RecoveryAction OnRecovery() => throw new InvalidOperationException("this result knows no recovery");
    }

    /// <summary>A successful remote operation ends as a failed flow here, so the reason has to be on record.</summary>
    [Theory]
    [InlineData("{\"Status\":\"order-4711\"}", "byte position")]
    [InlineData("null", "materialized to null")]
    public async Task AResponseThatDoesNotFitItsType_LeavesTheReasonInTheLogAndInTheFailure(string body, string reason)
    {
        var flow = new FlowCallbacks();
        var logs = new LogSink();
        await using var provider = BuildProvider(services => services.AddSingleton<IFlowCallbacks>(flow), logs: logs);
        await RegisterAsync(provider, resume: Call(typeof(IFlowCallbacks).FullName!, nameof(IFlowCallbacks.ResumeAsync)), FailureCallback());

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(body, CorrelationId);

        var failure = Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(flow.Failed));
        Assert.Contains("could not be classified (it cannot be read as its payload type)", failure.Message, StringComparison.Ordinal);
        Assert.Contains(reason, Assert.IsType<InvalidDataException>(failure.InnerException).Message, StringComparison.Ordinal);
        var line = Assert.Single(logs.Entries, entry => entry.Message.Contains("could not be classified", StringComparison.Ordinal));
        Assert.Same(failure.InnerException, line.Error);
        // The body stays on PayloadJson, as everywhere else.
        Assert.Equal(body, failure.PayloadJson);
        Assert.DoesNotContain(logs.Entries, entry => $"{entry.Message} {entry.Error}".Contains("order-4711", StringComparison.Ordinal));
        Assert.Equal(0, flow.Resumed);
    }

    [Fact]
    public async Task APayloadWhoseRecoveryVerdictThrows_LeavesThatExceptionInTheLogAndInTheFailure()
    {
        var flow = new FlowCallbacks();
        var logs = new LogSink();
        await using var provider = BuildProvider(services => services.AddSingleton<IFlowCallbacks>(flow), logs: logs);
        await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            CorrelationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = CorrelationId,
                PayloadTypeFullName = typeof(UndecidedResult).FullName,
                RegisteredAtUtc = DateTime.UtcNow,
                FailureCallback = FailureCallback()
            },
            TimeSpan.FromHours(1));

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", CorrelationId);

        var failure = Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(flow.Failed));
        Assert.Contains($"could not be classified (its {nameof(IAsyncResponsePayload.OnRecovery)} threw)", failure.Message, StringComparison.Ordinal);
        Assert.Equal("this result knows no recovery", failure.InnerException?.Message);
        Assert.Contains(logs.Entries, entry => ReferenceEquals(entry.Error, failure.InnerException));
    }

    // ----- a callback runs under what its registration captured, not under what its publisher has -----

    /// <summary>One ambient value, carried as the interface asks: captured when there is one, restored when the carrier has it.</summary>
    private sealed class ValuePropagator(string key) : IAsyncResponseContextPropagator
    {
        private readonly AsyncLocal<string?> _value = new();

        public string? Value
        {
            get => _value.Value;
            set => _value.Value = value;
        }

        public void Capture(IDictionary<string, string> carrier)
        {
            if (Value is { } value)
                carrier[key] = value;
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            var previous = Value;
            if (carrier.TryGetValue(key, out var value))
                Value = value;
            return new Restored(this, previous);
        }

        private sealed class Restored(ValuePropagator owner, string? previous) : IDisposable
        {
            public void Dispose() => owner.Value = previous;
        }
    }

    /// <summary>Notes what is ambient where a callback starts, and where it goes on.</summary>
    private sealed class WitnessCallbacks(Func<string> look) : IFlowCallbacks
    {
        public List<string> Seen { get; } = [];

        public Task ResumeAsync() => LookTwiceAsync();

        public Task FailAsync(Exception exception) => LookTwiceAsync();

        private async Task LookTwiceAsync()
        {
            Seen.Add(look());
            await Task.Yield();
            Seen.Add(look());
        }
    }

    public enum LostSignal
    {
        Completed,
        Declined,
        Exception
    }

    /// <summary>
    /// A wait that was armed without a tenant is answered by the webhook of tenant b, and nobody is
    /// listening any more. A propagator can restore a value but not take one away, so the callback did its
    /// work as tenant b.
    /// </summary>
    [Theory]
    [InlineData(LostSignal.Completed, null, null)]
    [InlineData(LostSignal.Declined, null, null)]
    [InlineData(LostSignal.Exception, null, null)]
    [InlineData(LostSignal.Completed, null, "trace-a")]
    [InlineData(LostSignal.Exception, null, "trace-a")]
    [InlineData(LostSignal.Completed, "tenant-a", "trace-a")]
    public async Task ACallback_RunsUnderWhatItsRegistrationCaptured_AndNothingOfItsPublishers(LostSignal signal, string? tenant, string? trace)
    {
        var tenants = new ValuePropagator("tenant");
        var traces = new ValuePropagator("trace");
        var callbacks = new WitnessCallbacks(() => $"{tenants.Value ?? "no tenant"}, {traces.Value ?? "no trace"}");
        await using var provider = BuildProvider(services => services
            .AddSingleton<IFlowCallbacks>(callbacks)
            .AddSingleton<IAsyncResponseContextPropagator>(tenants)
            .AddSingleton<IAsyncResponseContextPropagator>(traces));
        var context = new Dictionary<string, string>();
        if (tenant is not null)
            context["tenant"] = tenant;
        if (trace is not null)
            context["trace"] = trace;
        await RegisterAsync(provider, ResumeCallback(), FailureCallback(), context.Count == 0 ? null : context);

        tenants.Value = "tenant-b";
        traces.Value = "trace-b";
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        await (signal switch
        {
            LostSignal.Exception => publisher.SetException(new InvalidOperationException("remote"), CorrelationId),
            LostSignal.Declined => publisher.SetResponse(new OperationResult { Status = OperationStatus.Failed }, CorrelationId),
            _ => PublishCompletedAsync(provider)
        });

        var expected = $"{tenant ?? "no tenant"}, {trace ?? "no trace"}";
        Assert.Equal([expected, expected], callbacks.Seen);
        Assert.Equal(("tenant-b", "trace-b"), (tenants.Value, traces.Value));
    }

    /// <summary>Fails when it is asked what is ambient, as one does that reads a request that has ended.</summary>
    private sealed class BrokenPropagator : IAsyncResponseContextPropagator
    {
        public void Capture(IDictionary<string, string> carrier) => throw new ObjectDisposedException("request");

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => throw new NotSupportedException();
    }

    /// <summary>What the publisher has cannot be found out, or its flow is suppressed: the callback runs all the same, and apart.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallback_RunsApart_AlsoWhereThePublishersFlowIsOutOfOrder(bool suppressed)
    {
        var tenants = new ValuePropagator("tenant");
        var callbacks = new WitnessCallbacks(() => tenants.Value ?? "no tenant");
        await using var provider = BuildProvider(services =>
        {
            services.AddSingleton<IFlowCallbacks>(callbacks).AddSingleton<IAsyncResponseContextPropagator>(tenants);
            if (!suppressed)
                services.AddSingleton<IAsyncResponseContextPropagator, BrokenPropagator>();
        });
        await RegisterAsync(provider, ResumeCallback(), FailureCallback());

        tenants.Value = "tenant-b";
        Task publish;
        if (suppressed)
        {
            using (ExecutionContext.SuppressFlow())
                publish = PublishCompletedAsync(provider);
        }
        else
        {
            publish = PublishCompletedAsync(provider);
        }

        await publish;

        Assert.Equal(["no tenant", "no tenant"], callbacks.Seen);
    }

    /// <summary>
    /// What the library itself keeps ambient goes along: the trace, the ids that a follow-up job is stamped
    /// with, and that this is a worker's flow, which must not wait for room in the queue.
    /// </summary>
    [Fact]
    public async Task ACallbackThatRunsApart_KeepsTheTraceTheIdsAndTheWorkersMark()
    {
        var tenants = new ValuePropagator("tenant");
        var callbacks = new WitnessCallbacks(() =>
            $"{Activity.Current?.TraceId}, {AsyncResponseContext.CorrelationId}, {InMemoryWorkerTransport.InJobScope.IsActive}, {tenants.Value ?? "no tenant"}");
        await using var provider = BuildProvider(services => services
            .AddSingleton<IFlowCallbacks>(callbacks)
            .AddSingleton<IAsyncResponseContextPropagator>(tenants));
        await RegisterAsync(provider, ResumeCallback(), FailureCallback());

        using var webhook = new Activity("webhook").Start();
        AsyncResponseContext.SetCorrelationId("publishers-id");
        InMemoryWorkerTransport.InJobScope.MarkActive();
        tenants.Value = "tenant-b";
        await PublishCompletedAsync(provider);

        var expected = $"{webhook.TraceId}, publishers-id, True, no tenant";
        Assert.Equal([expected, expected], callbacks.Seen);
    }

    /// <summary>Nothing changes for a callback that would see nothing of its publisher's that a propagator carries.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallback_StaysOnItsPublishersFlow_WhereNothingShowsThrough(bool propagated)
    {
        var plain = new AsyncLocal<string?>();
        var tenants = new ValuePropagator("tenant");
        var callbacks = new WitnessCallbacks(() => $"{plain.Value}, {tenants.Value}");
        await using var provider = BuildProvider(services =>
        {
            services.AddSingleton<IFlowCallbacks>(callbacks);
            if (propagated)
                services.AddSingleton<IAsyncResponseContextPropagator>(tenants);
        });
        await RegisterAsync(provider, ResumeCallback(), FailureCallback(), propagated ? new() { ["tenant"] = "tenant-a" } : null);

        plain.Value = "the publisher's";
        tenants.Value = "tenant-b";
        await PublishCompletedAsync(provider);

        var expected = propagated ? "the publisher's, tenant-a" : "the publisher's, tenant-b";
        Assert.Equal([expected, expected], callbacks.Seen);
    }

    /// <summary>
    /// The flow engine's callbacks publish the wake-up of a run. A transport that joins the ambient
    /// transaction would make it the publisher's to roll back, while the registration is consumed for good:
    /// nothing would ever wake the run again.
    /// </summary>
    [Fact]
    public async Task ACallbackOfTheFlowEngine_TakesNoPartInItsPublishersTransaction()
    {
        var seen = new List<string?>();
        var engine = new Mock<IDurableFlowExecutor>();
        engine.Setup(flows => flows.ResumeAsync("flow-1")).Returns(async () =>
        {
            seen.Add(Transaction.Current?.TransactionInformation.LocalIdentifier);
            await Task.Yield();
            seen.Add(Transaction.Current?.TransactionInformation.LocalIdentifier);
        });
        await using var provider = BuildProvider(_ => { }, builder => builder.Services.AddSingleton(engine.Object));
        await RegisterAsync(
            provider,
            resume: Call(typeof(IDurableFlowExecutor).FullName!, nameof(IDurableFlowExecutor.ResumeAsync), CallbackParam.ForValue("flow-1")),
            failure: null);

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await PublishCompletedAsync(provider);
            Assert.NotNull(Transaction.Current);
        }

        Assert.Equal([null, null], seen);
    }

    /// <summary>
    /// A transport may keep room for what a running job enqueues, and knows it by the ambient job. The
    /// callback is part of that job. But it is not the job: the flow engine goes by a job's id when it meets
    /// a run that is busy, and by its context when it looks a run up, and neither is this callback's.
    /// </summary>
    [Fact]
    public async Task ACallbackThatRunsApart_IsPartOfTheRunningJob_AndNotTakenForIt()
    {
        var seen = new List<WorkerJobEnvelope?>();
        var engine = new Mock<IDurableFlowExecutor>();
        engine.Setup(flows => flows.ResumeAsync("flow-1")).Returns(() =>
        {
            seen.Add(WorkerJobScope.Current);
            return Task.CompletedTask;
        });
        await using var provider = BuildProvider(_ => { }, builder => builder.Services.AddSingleton(engine.Object));
        var resume = Call(typeof(IDurableFlowExecutor).FullName!, nameof(IDurableFlowExecutor.ResumeAsync), CallbackParam.ForValue("flow-1"));
        var job = new WorkerJobEnvelope
        {
            Call = Call(typeof(IDurableFlowExecutor).FullName!, nameof(IDurableFlowExecutor.ExecuteAsync), CallbackParam.ForValue("flow-1")),
            JobId = "job-1",
            Context = new Dictionary<string, string> { ["tenant"] = "tenant-b" }
        };

        await RegisterAsync(provider, resume, failure: null);
        using (WorkerJobScope.Enter(job))
        {
            await PublishCompletedAsync(provider);
            Assert.Same(job, WorkerJobScope.Current);
        }

        await RegisterAsync(provider, resume, failure: null);
        await PublishCompletedAsync(provider);

        Assert.Equal(2, seen.Count);
        Assert.NotNull(seen[0]);
        Assert.Null(seen[0]!.JobId);
        Assert.Null(seen[0]!.Context);
        Assert.DoesNotContain("flow-1", JsonSerializer.Serialize(seen[0]!.Call), StringComparison.Ordinal);
        Assert.Null(seen[1]);
    }

    /// <summary>
    /// The room for a running job's follow-ups is there for the wake-up of a flow that the job's response
    /// has recovered, too. Refused, it fails the job, which runs again until it is dead-lettered.
    /// </summary>
    [Fact]
    public async Task AWakeUpPublishedByARecoveryCallback_GetsTheRoomOfTheJobItIsPartOf()
    {
        var database = new RedisTransportTests.FakeRedisStreamDatabase();
        var transport = new RedisWorkerTransport(Options.Create(new RedisAsyncResponseTransportOptions { StreamMaxLength = 3 }), database);
        await using var provider = BuildProvider(
            services => services.AddSingleton<IWorkerTransport>(transport),
            builder => builder.WithInMemoryDurableFlows());
        await provider.GetRequiredService<IFlowStateStore>().TryCreateAsync(
            "flow-1", new FlowState { FlowId = "flow-1", Status = FlowRunStatus.Running }, TimeSpan.FromHours(1));
        await RegisterAsync(
            provider,
            resume: Call(typeof(IDurableFlowExecutor).FullName!, nameof(IDurableFlowExecutor.ResumeAsync), CallbackParam.ForValue("flow-1")),
            failure: null);

        using (WorkerJobScope.Enter(RedisTransportTests.WorkerJob("running")))
        {
            await transport.PublishAsync(RedisTransportTests.WorkerJob("the job's own"));
            await PublishCompletedAsync(provider);
        }

        Assert.Equal(2, database.Adds.Count);
        Assert.Equal(database.Adds[0].MaxLength, database.Adds[1].MaxLength);
    }

    /// <summary>
    /// What an application's own callback does to a database is its publisher's to commit or to roll back,
    /// also where the callback has to run apart from the publisher's flow. Outside the transaction it would
    /// wait for the rows the publisher has changed, and the publisher for the callback.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallbackOfTheApplication_StaysInItsPublishersTransaction(bool apart)
    {
        var tenants = new ValuePropagator("tenant");
        var callbacks = new WitnessCallbacks(() => $"{Transaction.Current?.TransactionInformation.LocalIdentifier}, {tenants.Value ?? "no tenant"}");
        await using var provider = BuildProvider(services =>
        {
            services.AddSingleton<IFlowCallbacks>(callbacks);
            if (apart)
                services.AddSingleton<IAsyncResponseContextPropagator>(tenants);
        });
        await RegisterAsync(provider, ResumeCallback(), FailureCallback());
        if (apart)
            tenants.Value = "tenant-b";

        string expected;
        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            expected = $"{Transaction.Current!.TransactionInformation.LocalIdentifier}, no tenant";
            await PublishCompletedAsync(provider);
            Assert.Equal(TransactionStatus.Active, Transaction.Current!.TransactionInformation.Status);
            scope.Complete();
        }

        Assert.Equal([expected, expected], callbacks.Seen);
    }

    /// <summary>
    /// A callback that fails leaves the publisher's transaction as it is, and one that fails because the
    /// transaction has ended under it is reported with its own exception.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallbackThatFailsApart_LeavesTheTransactionToItsPublisher(bool ended)
    {
        var tenants = new ValuePropagator("tenant");
        var callbacks = new Mock<IFlowCallbacks>();
        callbacks.Setup(service => service.ResumeAsync()).Returns(async () =>
        {
            await Task.Yield();
            if (ended)
                Transaction.Current!.Rollback();
            throw new TimeoutException("the callback itself failed");
        });
        await using var provider = BuildProvider(services => services
            .AddSingleton(callbacks.Object)
            .AddSingleton<IAsyncResponseContextPropagator>(tenants));
        await RegisterAsync(provider, ResumeCallback(), failure: null);
        tenants.Value = "tenant-b";

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var failure = await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => PublishCompletedAsync(provider));

            Assert.Equal("the callback itself failed", Assert.IsType<TimeoutException>(failure.InnerException).Message);
            Assert.Equal(ended ? TransactionStatus.Aborted : TransactionStatus.Active, Transaction.Current!.TransactionInformation.Status);
        }
    }

    // ----- a call that has run stays done when its scope fails to dispose -----

    /// <summary>A client whose session was faulted by a call the job has already dealt with.</summary>
    public sealed class FaultedClient : IDisposable
    {
        public const string Message = "the session is faulted";

        public void Dispose() => throw new InvalidOperationException(Message);
    }

    public sealed class FaultedAsyncClient : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            throw new InvalidOperationException(FaultedClient.Message);
        }
    }

    public sealed class ChargeLog
    {
        private int _charges;

        public int Charges => Volatile.Read(ref _charges);

        public void Add() => Interlocked.Increment(ref _charges);
    }

    public interface IChargeJobs
    {
        Task ChargeAsync(bool fails);

        Task FailAsync(Exception exception);
    }

    private sealed class ChargeJobs(ChargeLog log, FaultedClient client) : IChargeJobs
    {
        public Task ChargeAsync(bool fails)
        {
            _ = client;
            log.Add();
            return fails ? Task.FromException(new TimeoutException("the charge itself failed")) : Task.CompletedTask;
        }

        public Task FailAsync(Exception exception) => ChargeAsync(fails: false);
    }

    private sealed class AsyncChargeJobs(ChargeLog log, FaultedAsyncClient client) : IChargeJobs
    {
        public Task ChargeAsync(bool fails)
        {
            _ = client;
            log.Add();
            return fails ? Task.FromException(new TimeoutException("the charge itself failed")) : Task.CompletedTask;
        }

        public Task FailAsync(Exception exception) => ChargeAsync(fails: false);
    }

    private static ServiceProvider BuildChargeProvider(ChargeLog log, bool asynchronous, LogSink logs)
        => BuildProvider(
            services =>
            {
                services.AddSingleton(log).AddScoped<FaultedClient>().AddScoped<FaultedAsyncClient>();
                _ = asynchronous ? services.AddScoped<IChargeJobs, AsyncChargeJobs>() : services.AddScoped<IChargeJobs, ChargeJobs>();
            },
            logs: logs);

    private static void AssertTheDisposalIsReported(LogSink logs)
    {
        var line = Assert.Single(logs.Entries, entry => entry.Error?.Message == FaultedClient.Message);
        Assert.Equal(LogLevel.Error, line.Level);
        Assert.Contains(nameof(IChargeJobs), line.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobThatHasRun_IsDone_WhenItsScopeFailsToDispose(bool asynchronous)
    {
        var log = new ChargeLog();
        var logs = new LogSink();
        await using var provider = BuildChargeProvider(log, asynchronous, logs);
        using var outcomes = new WorkerOutcomes();

        await RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IChargeJobs>(jobs => jobs.ChargeAsync(false)));

        Assert.Equal(1, log.Charges);
        Assert.Equal(["executed"], outcomes.Seen);
        AssertTheDisposalIsReported(logs);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobThatFails_ReportsItsOwnFailure_WhenItsScopeFailsToDisposeToo(bool asynchronous)
    {
        var logs = new LogSink();
        await using var provider = BuildChargeProvider(new ChargeLog(), asynchronous, logs);
        using var outcomes = new WorkerOutcomes();

        await Assert.ThrowsAsync<TimeoutException>(
            () => RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IChargeJobs>(jobs => jobs.ChargeAsync(true))));

        Assert.Equal(["failed"], outcomes.Seen);
        AssertTheDisposalIsReported(logs);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARecoveryCallbackThatHasRun_IsDone_WhenItsScopeFailsToDispose(bool failure)
    {
        var log = new ChargeLog();
        var logs = new LogSink();
        await using var provider = BuildChargeProvider(log, asynchronous: false, logs);
        await RegisterAsync(
            provider,
            resume: CallbackExpressionConverter.ToReflectionCall<IChargeJobs>(jobs => jobs.ChargeAsync(false)),
            failure: CallbackExpressionConverter.ToReflectionCall<IChargeJobs>(jobs => jobs.FailAsync(Placeholder.Exception())));

        await (failure
            ? provider.GetRequiredService<IAsyncResponsePublisher>().SetException(new InvalidOperationException("remote"), CorrelationId)
            : PublishCompletedAsync(provider)).WaitAsync(HangGuard);

        Assert.Equal(1, log.Charges);
        Assert.Equal(0, await RegistrationsLeftAsync(provider));
        AssertTheDisposalIsReported(logs);
    }

    // ----- a method whose work nobody would wait for is no target -----

    /// <summary>Awaitable, and neither a Task nor a ValueTask, like the call objects of some client libraries.</summary>
    public sealed class CustomAwaitable
    {
        public TaskAwaiter GetAwaiter() => Task.CompletedTask.GetAwaiter();
    }

    /// <summary>An async sequence behind a class of its own, as client libraries return their paged reads.</summary>
    public sealed class Pages(IAsyncEnumerable<int> items) : IAsyncEnumerable<int>
    {
        public IAsyncEnumerator<int> GetAsyncEnumerator(CancellationToken cancellationToken = default) => items.GetAsyncEnumerator(cancellationToken);
    }

    public interface IImportJobs
    {
        IAsyncEnumerable<int> StreamAsync(string batch);

        IAsyncEnumerator<int> CursorAsync(string batch);

        Pages PagesAsync(string batch);

        CustomAwaitable StartAsync(string batch);

        IEnumerable<int> Import(string batch);

        int Count(string batch);
    }

    private sealed class ImportLog
    {
        public List<string> Ran { get; } = [];
    }

    private sealed class LazyImportJobs(ImportLog log) : IImportJobs
    {
        public async IAsyncEnumerable<int> StreamAsync(string batch)
        {
            log.Ran.Add(batch);
            await Task.Yield();
            yield return 1;
        }

        public async IAsyncEnumerator<int> CursorAsync(string batch)
        {
            log.Ran.Add(batch);
            await Task.Yield();
            yield return 1;
        }

        public Pages PagesAsync(string batch) => new(StreamAsync(batch));

        public CustomAwaitable StartAsync(string batch) => new();

        public IEnumerable<int> Import(string batch)
        {
            log.Ran.Add(batch);
            yield return 1;
        }

        public int Count(string batch) => 0;
    }

    private sealed class EagerImportJobs(ImportLog log) : IImportJobs
    {
        public IAsyncEnumerable<int> StreamAsync(string batch) => throw new NotSupportedException();

        public IAsyncEnumerator<int> CursorAsync(string batch) => throw new NotSupportedException();

        public Pages PagesAsync(string batch) => throw new NotSupportedException();

        public CustomAwaitable StartAsync(string batch) => throw new NotSupportedException();

        public IEnumerable<int> Import(string batch)
        {
            log.Ran.Add(batch);
            return [1, 2];
        }

        public int Count(string batch)
        {
            log.Ran.Add(batch);
            return 2;
        }
    }

    public sealed class IteratorJobs
    {
        public IEnumerable<int> Import(string batch)
        {
            yield return batch.Length;
        }
    }

    /// <summary>In the caller's stack, before anything is published: the body would only run if somebody enumerated or awaited what it returns.</summary>
    [Fact]
    public async Task AJobWhoseMethodNobodyWouldWaitFor_IsRefusedWhenItIsEnqueued()
    {
        await using var provider = BuildProvider(_ => { });
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();

        foreach (var (method, enqueue) in new (string, Func<Task>)[]
        {
            (nameof(IImportJobs.StreamAsync), () => builder.EnqueueWorkerAsync<IImportJobs>(jobs => jobs.StreamAsync("b"))),
            (nameof(IImportJobs.CursorAsync), () => builder.EnqueueWorkerAsync<IImportJobs>(jobs => jobs.CursorAsync("b"))),
            (nameof(IImportJobs.PagesAsync), () => builder.EnqueueWorkerAsync<IImportJobs>(jobs => jobs.PagesAsync("b"))),
            (nameof(IImportJobs.StartAsync), () => builder.EnqueueWorkerAsync<IImportJobs>(jobs => jobs.StartAsync("b"))),
            (nameof(IteratorJobs.Import), () => builder.EnqueueWorkerAsync<IteratorJobs>(jobs => jobs.Import("b")))
        })
        {
            var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(enqueue);
            Assert.Contains(method, refusal.Message, StringComparison.Ordinal);
        }

        Assert.Equal(0, provider.GetRequiredService<InMemoryWorkerTransport>().OutstandingJobs);
    }

    /// <summary>What an older version has queued or persisted must not end as "executed" without having run.</summary>
    [Theory]
    [InlineData(nameof(IImportJobs.StreamAsync))]
    [InlineData(nameof(IImportJobs.CursorAsync))]
    [InlineData(nameof(IImportJobs.PagesAsync))]
    [InlineData(nameof(IImportJobs.StartAsync))]
    [InlineData(nameof(IImportJobs.Import))]
    public async Task AQueuedJobOrCallbackWhoseMethodNobodyWouldWaitFor_FailsForGood(string method)
    {
        var log = new ImportLog();
        var flow = new FlowCallbacks();
        await using var provider = BuildProvider(services => services.AddSingleton(log).AddSingleton<IFlowCallbacks>(flow).AddScoped<IImportJobs, LazyImportJobs>());
        var call = Call(typeof(IImportJobs).FullName!, method, CallbackParam.ForValue("b"));
        using (var outcomes = new WorkerOutcomes())
        {
            var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => RunJobAsync(provider, call));
            Assert.Contains(method, refusal.Message, StringComparison.Ordinal);
            Assert.True(LostSubscriberCallbackDispatcher.IsPermanentCallbackFailure(refusal), "a retry cannot help this job");
            Assert.Equal(["failed"], outcomes.Seen);
        }

        await RegisterAsync(provider, resume: call, FailureCallback());
        await PublishCompletedAsync(provider);

        Assert.Contains(method, Assert.Single(flow.Failed).Message, StringComparison.Ordinal);
        Assert.Empty(log.Ran);
    }

    /// <summary>A plain return value is ignored, as ever: the work is done when the method returns.</summary>
    [Fact]
    public async Task AJobThatReturnsAValue_StillRuns()
    {
        var log = new ImportLog();
        await using var provider = BuildProvider(services => services.AddSingleton(log).AddScoped<IImportJobs, EagerImportJobs>());

        await RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IImportJobs>(jobs => jobs.Import("list")));
        await RunJobAsync(provider, CallbackExpressionConverter.ToReflectionCall<IImportJobs>(jobs => jobs.Count("number")));

        Assert.Equal(["list", "number"], log.Ran);
    }

    // ----- JSON contracts are registered before they are needed -----

    public sealed class LatePayload
    {
        public string? Name { get; set; }
    }

    private sealed class LateResolver : IJsonTypeInfoResolver
    {
        private readonly DefaultJsonTypeInfoResolver _inner = new();

        public bool Registered { get; set; }

        public JsonTypeInfo? GetTypeInfo(Type type, JsonSerializerOptions options) => Registered ? _inner.GetTypeInfo(type, options) : null;
    }

    /// <summary>
    /// Why docs/aot.md asks for the registration before the host starts: the serializer remembers that it
    /// found nothing, so a contract registered after the first look is never asked for.
    /// </summary>
    [Fact]
    public void TheSerializer_RemembersATypeItFoundNoContractFor()
    {
        var resolver = new LateResolver();
        var options = new JsonSerializerOptions { TypeInfoResolver = resolver };
        options.MakeReadOnly();
        Assert.Throws<NotSupportedException>(() => AsyncResponseJson.GetTypeInfo(typeof(LatePayload), options));

        resolver.Registered = true;

        Assert.Throws<NotSupportedException>(() => AsyncResponseJson.GetTypeInfo(typeof(LatePayload), options));
        Assert.NotNull(AsyncResponseJson.GetTypeInfo(typeof(LatePayload), new JsonSerializerOptions { TypeInfoResolver = resolver }));
    }
}

/// <summary>The names the callback resolver has kept a type for. It keeps every type it has built.</summary>
internal static class ResolvedServiceNames
{
    public static bool Contains(string name)
        => ((IDictionary)typeof(ReflectionExtensions).GetField("ServiceTypes", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!).Contains(name);
}

/// <summary>Shared contracts of a plugin host: the definitions are the host's, their arguments the plugin's.</summary>
public interface IRound69PluginHandler<T>
{
    void Handle(string value);
}

/// <summary>The host's decorator around a plugin's implementation.</summary>
public sealed class Round69PluginDecorator<T> : IRound69PluginHandler<T>
{
    public void Handle(string value)
    {
    }
}

public sealed class Round69PluginEnvelope<T> : IAsyncResponsePayload
{
    public T? Content { get; set; }

    public RecoveryAction OnRecovery() => RecoveryAction.Resume;
}

/// <summary>Loaded a second time into an unloadable context, where it stands for a type of the plugin.</summary>
public sealed class Round69PluginCommand;

/// <summary>
/// An unloadable plugin under generic types of the host: such a type lives in the host's assembly and
/// still belongs to the plugin, so no cache may keep it.
/// </summary>
[Collection("AsyncResponseTypeResolutionRegistry")]
public sealed class Round69CorePluginTests
{
    [Fact]
    public async Task AGenericHostTypeOverAPluginType_DoesNotKeepThePluginLoaded()
        => Assert.True(await Released.EventuallyAsync(UseThePluginThroughGenericHostTypes), "a cache keeps a type of the plugin");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference UseThePluginThroughGenericHostTypes()
    {
        var context = new AssemblyLoadContext($"asyncresponse-plugin-{Guid.NewGuid():N}", isCollectible: true);
        try
        {
            var command = context.LoadFromAssemblyPath(typeof(Round69CorePluginTests).Assembly.Location).GetType(typeof(Round69PluginCommand).FullName!)!;
            var service = typeof(IRound69PluginHandler<>).MakeGenericType(command);
            Assert.False(service.Assembly.IsCollectible);
            Assert.True(service.IsCollectible);

            Assert.True(AsyncResponsePayloadReflection.OverridesOnRecovery(typeof(Round69PluginEnvelope<>).MakeGenericType(command)));
            Assert.Null(((object?)null).ConvertTo(typeof(Round69PluginEnvelope<>).MakeGenericType(command)));

            var alias = $"Plugin.Alias.Handler{Guid.NewGuid():N}";
            var services = new ServiceCollection();
            services.AddSingleton(service, Activator.CreateInstance(typeof(Round69PluginDecorator<>).MakeGenericType(command))!);
            using (AsyncResponseTypeResolution.RegisterResolver(name => name == alias ? service : null))
            using (var provider = services.BuildServiceProvider())
            {
                // Resolved by name, planned and checked: the three caches a call goes through.
                Assert.Same(service, ReflectionExtensions.ResolveServiceType(alias));
                Assert.False(ResolvedServiceNames.Contains(alias), "the plugin's type is kept under its name");
                provider.InvokeAsync(new ReflectionInvocationDto { ServiceInterfaceFullName = alias, MethodName = "Handle", Params = ["x"] }).GetAwaiter().GetResult();
            }

            return new WeakReference(context);
        }
        finally
        {
            context.Unload();
        }
    }

    public interface IRenamedJobs
    {
        Task RunAsync();
    }

    private sealed class RenamedJobs : IRenamedJobs
    {
        public int Runs { get; private set; }

        public Task RunAsync()
        {
            Runs++;
            return Task.CompletedTask;
        }
    }

    /// <summary>A resolver may answer an old name with the service that replaced it. The rule is about the service.</summary>
    [Fact]
    public async Task AServiceARuleExcludes_IsRefused_UnderAnAliasOfAResolver()
    {
        var alias = $"AsyncResponse.Tests.Alias{Guid.NewGuid():N}";
        using var registration = AsyncResponseTypeResolution.RegisterResolver(name => name == alias ? typeof(IRenamedJobs) : null);
        var jobs = new RenamedJobs();
        var services = new ServiceCollection();
        services.AddSingleton<IRenamedJobs>(jobs);
        services.AddLogging(logging => logging.ClearProviders());
        services.AddAsyncResponse().WithInMemoryChannel().AuthorizeCallbacks(allow => allow.Allow((service, _) => service != typeof(IRenamedJobs).FullName));
        await using var provider = services.BuildServiceProvider();
        var call = new ReflectionInvocationDto { ServiceInterfaceFullName = alias, MethodName = nameof(IRenamedJobs.RunAsync), Params = [] };

        var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => provider.InvokeAsync(call));

        Assert.Contains("not authorized", refusal.Message, StringComparison.Ordinal);
        Assert.Equal(0, jobs.Runs);
    }
}
