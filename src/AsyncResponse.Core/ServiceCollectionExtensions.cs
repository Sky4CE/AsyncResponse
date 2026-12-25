using AsyncResponse;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using System.Diagnostics.CodeAnalysis;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Core registrations for AsyncResponse. Everything is configured through the fluent builder
/// returned by <see cref="AddAsyncResponse"/>: chain exactly one channel and exactly one worker
/// transport, and exactly one durable-flow state store.
/// </summary>
public static class AsyncResponseCoreServiceCollectionExtensions
{
    /// <summary>
    /// Registers the channel-agnostic AsyncResponse engine (fluent waiter builder, transport-neutral
    /// ingress, worker-job executor, and the recovery watchdog) and returns a builder to configure
    /// the rest. It deliberately registers <em>no</em> response channel: chain exactly one
    /// (<see cref="WithInMemoryChannel"/> or the Redis channel package's <c>WithRedisChannel</c>) and
    /// exactly one worker transport (<see cref="WithInMemoryTransport"/> or a broker transport
    /// package such as <c>WithGooglePubSubTransport</c> / <c>WithRabbitMqTransport</c>), and exactly
    /// one durable-flow state store (<see cref="WithInMemoryDurableFlows"/> or a provider package).
    /// An app that starts without any of these choices fails fast at host startup.
    /// </summary>
    public static AsyncResponseRegistrationBuilder AddAsyncResponse(
        this IServiceCollection services,
        Action<AsyncResponseOptions>? configure = null)
    {
        services.AddOptions();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        // The engine's single clock. Every Core component that reads time or arms a timer resolves
        // this TimeProvider, so a test host (AsyncResponse.Testing's VirtualTimeProvider) can make
        // waits, timeouts, leases, timers, and schedules run on virtual time. Defaults to the
        // system clock; TryAdd lets a host (or the test harness) pre-register its own.
        services.TryAddSingleton(TimeProvider.System);

        // Channel-agnostic engine.
        services.TryAddSingleton<AsyncResponseContextPropagation>();
        services.TryAddSingleton<WorkerJobExecutor>();
        services.TryAddSingleton<SubscriberStates>();
        // The ingress and the builder name a missing channel themselves: the host constructs every
        // hosted service before it starts the first one, so with a transport's subscribers (they take
        // the ingress) or an application service that takes the builder, the container would fail on
        // an internal interface before the startup validator can say what to register.
        services.TryAddSingleton<IAsyncResponseIngress>(AsyncResponseIngress.Create);
        services.TryAddSingleton<IAsyncResponseBuilder>(provider => new AsyncResponseBuilder(
            provider.GetService<IAsyncResponseSubscriber>()
                ?? throw new InvalidOperationException(AsyncResponseStartupValidator.NoChannelGuidance),
            provider.GetService<IWorkerTransport>(),
            provider.GetService<IAsyncResponseReplyTargetProvider>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetService<TimeProvider>(),
            // The producer-side mirror of the ingress's inbound size budget (WorkerJobTooLargeException).
            provider.GetService<IOptions<AsyncResponseOptions>>()));

        // The package-version gate goes FIRST: the host constructs hosted services in registration
        // order, and every provider subscriber (plus the validator's provider-built markers) is
        // provider code bound to Core internals — a mixed install must fail on the named versions,
        // not on whichever of those first hits a changed internal.
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, AsyncResponsePackageVersionGate>());

        // Fail fast before background services do any real work if the required channel,
        // transport, and durable-flow store choices were not made explicitly. TryAddEnumerable
        // (keyed by implementation type) keeps a second AddAsyncResponse() call from registering a
        // second validator or watchdog instance.
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, AsyncResponseStartupValidator>());

        // The recovery watchdog is part of the engine and runs by default for whatever channel is
        // registered (scanning + liveness go through IRecoveryStateScanner / IActiveSubscriberProbe).
        services.TryAddSingleton<AsyncResponseWatchdogState>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, AsyncResponseWatchdog>());

        return new AsyncResponseRegistrationBuilder(services);
    }

    /// <summary>
    /// Uses an application-owned store for durable-flow state. The store must implement atomic
    /// creation, revision-checked updates, and execution leases. Use
    /// <see cref="WithInMemoryDurableFlows"/> explicitly for a process-local development or test
    /// store; <see cref="AddAsyncResponse"/> does not select one implicitly.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithDurableFlows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFlowStateStore>(
        this AsyncResponseRegistrationBuilder builder,
        Action<DurableFlowOptions>? configure = null)
        where TFlowStateStore : class, IFlowStateStore
        => builder.WithDurableFlows<TFlowStateStore, DurableFlowOptions>(configure);

    /// <summary>
    /// Registers an application or provider-owned durable-flow store whose options combine the
    /// common <see cref="DurableFlowOptions"/> settings with store-specific settings. Provider
    /// packages use this overload to expose one cohesive <c>With*DurableFlows(...)</c> callback.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithDurableFlows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFlowStateStore, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] TOptions>(
        this AsyncResponseRegistrationBuilder builder,
        Action<TOptions>? configure = null)
        where TFlowStateStore : class, IFlowStateStore
        where TOptions : DurableFlowOptions
    {
        builder.Services.AddOptions<TOptions>();
        if (configure is not null)
            builder.Services.Configure(configure);

        // The engine consumes the same configured instance as the provider store, viewed through
        // the common base type. This keeps all durable-flow settings in one callback without a
        // second options object or per-execution adaptation/allocation.
        builder.Services.AddSingleton<DurableFlowOptions>(provider =>
            provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<TOptions>>().Value);

        // Forward the interface to the concrete registration so resolving either yields the same
        // instance within a scope. TryAdd lets callers (and the DurableFlows.* packages) pre-register
        // the concrete type with a different lifetime — e.g. singleton for stores whose dependencies
        // are all singletons — without this scoped default overriding it. The forward MIRRORS the
        // concrete registration's lifetime: a scoped factory that returns a root-owned singleton
        // would be captured into every flow-execution scope's disposable list, so the first scope's
        // disposal would dispose the store (and any connections it owns) for the whole process.
        // The mirror is a REGISTRATION-TIME snapshot — a concrete registration added after this
        // call with a different lifetime silently re-opens that hazard, so the marker carries the
        // snapshot and the startup validator re-checks it against the final collection.
        builder.Services.TryAddScoped<TFlowStateStore>();
        var storeLifetime = builder.Services.Last(d => d.ServiceType == typeof(TFlowStateStore) && !d.IsKeyedService).Lifetime;
        builder.Services.Add(ServiceDescriptor.Describe(
            typeof(IFlowStateStore),
            static provider => provider.GetRequiredService<TFlowStateStore>(),
            storeLifetime));
        builder.Services.AddSingleton(new AsyncResponseDurableFlowStoreMarker(typeof(TFlowStateStore), storeLifetime, builder.Services));
        AddDurableFlowEngine(builder.Services);
        return builder;
    }

    /// <summary>
    /// Registers a durable flow class for execution: adds it to DI (scoped, unless the app
    /// pre-registered it with another lifetime) and records a statically-typed execution route the
    /// flow executor prefers over reflection-based type-name resolution. Registration is optional
    /// on JIT deployments (an unregistered flow is resolved by reflection) and required for flows
    /// executed in trimmed/Native AOT apps, where persisted type names cannot root code. The route
    /// is for this input type only: register a class that accepts several once for each.
    /// </summary>
    /// <typeparam name="TFlow">The flow class; its full name is the persisted <see cref="FlowState.FlowTypeName"/>.</typeparam>
    /// <typeparam name="TInput">The flow input type, persisted as JSON with the flow state.</typeparam>
    public static AsyncResponseRegistrationBuilder WithDurableFlow<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFlow, TInput>(
        this AsyncResponseRegistrationBuilder builder)
        where TFlow : class, IDurableFlow<TInput>
    {
        builder.Services.TryAddScoped<TFlow>();
        builder.Services.AddSingleton(new DurableFlowRegistration
        {
            FlowTypeFullName = typeof(TFlow).FullName
                ?? throw new InvalidOperationException("Durable flow classes must have a FullName."),
            InputTypeFullName = typeof(TInput).FullName
                ?? throw new InvalidOperationException("Durable flow input types must have a FullName."),
            FlowType = typeof(TFlow),
            DeserializeInput = static json => JsonSafety.SafeDeserialize<TInput>(json),
            ExecuteAsync = static (flow, context, input) =>
                ((TFlow)flow).ExecuteAsync(context, input is null ? default! : (TInput)input)
        });
        return builder;
    }

    /// <summary>
    /// Starts <typeparamref name="TFlow"/> on a cron schedule. Occurrences carry deterministic run
    /// ids (<c>sched:{name}:{occurrenceUtc}</c>), so any number of replicas can run the scheduler
    /// and the flow store's atomic create allows at most one run per occurrence, given the same
    /// time-zone data on every replica (see <see cref="ScheduledFlowOptions.TimeZone"/>) — no leader
    /// election. An occurrence that falls due while no replica is up is skipped; the next start names the
    /// latest one in a warning.
    /// The flow type is also registered for statically-typed (AOT-safe) execution, exactly like
    /// <see cref="WithDurableFlow{TFlow, TInput}"/>.
    /// </summary>
    /// <param name="builder">The registration builder.</param>
    /// <param name="name">
    /// Unique schedule name, embedded in every occurrence's flow id. Keep it short and stable —
    /// renaming orphans no state but changes the ids future occurrences dedup on.
    /// </param>
    /// <param name="cron">
    /// Five-field cron expression (<c>minute hour day-of-month month day-of-week</c>); see
    /// <see cref="CronSchedule"/> for the supported syntax and DST semantics. Validated here, so a
    /// typo fails at registration rather than silently never firing.
    /// </param>
    /// <param name="input">
    /// Builds the flow input for an occurrence (its scheduled UTC instant is passed in). Must be
    /// deterministic across replicas: every replica computes the same occurrence, and the
    /// idempotent-start check compares the input value.
    /// </param>
    /// <param name="configure">Optional per-schedule options (time zone, enabled).</param>
    public static AsyncResponseRegistrationBuilder WithScheduledFlow<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        this AsyncResponseRegistrationBuilder builder,
        string name,
        string cron,
        Func<DateTimeOffset, TInput> input,
        Action<ScheduledFlowOptions>? configure = null)
        where TFlow : class, IDurableFlow<TInput>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(cron);
        ArgumentNullException.ThrowIfNull(input);

        // Names key the deterministic occurrence ids (sched:{name}:{occurrence}); a duplicate
        // would make two schedules dedup against each other's runs. Fail at the registration call
        // site — a BackgroundService fault at startup surfaces far less directly.
        if (builder.Services.Any(descriptor =>
                descriptor.ServiceType == typeof(ScheduledFlowRegistration)
                && descriptor.ImplementationInstance is ScheduledFlowRegistration existing
                && string.Equals(existing.Name, name, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException(
                $"A scheduled flow named '{name}' is already registered. Schedule names key the deterministic occurrence ids " +
                "(sched:{name}:{occurrence}), so each WithScheduledFlow registration needs a unique name.");
        }

        var options = new ScheduledFlowOptions();
        configure?.Invoke(options);
        ArgumentNullException.ThrowIfNull(options.TimeZone, $"{nameof(ScheduledFlowOptions)}.{nameof(ScheduledFlowOptions.TimeZone)}");
        // The re-drive interval arms a Task.Delay, so it gets the timer ceiling. The startup window
        // needs none: it is subtracted from "now" (clamped at the epoch) and bounds a look-back whose
        // cost follows the occurrences the probe keeps, not the window's length — see
        // ScheduledFlowService.RecentOccurrences. Zero disables the probe.
        AsyncResponseChannelOptions.EnsureTimerBacked(options.RedriveInterval, nameof(ScheduledFlowOptions), nameof(ScheduledFlowOptions.RedriveInterval));
        if (options.StartupRedriveWindow < TimeSpan.Zero)
            throw new ArgumentException($"{nameof(ScheduledFlowOptions)}.{nameof(ScheduledFlowOptions.StartupRedriveWindow)} cannot be negative (zero disables the startup probe).", nameof(configure));

        // Validate the FINAL occurrence id against the WHOLE portable contract now — length, bytes,
        // characters, surrounding spaces — by running the id the scheduler will actually mint
        // through the same check the store's create uses. With only one of those rules repeated
        // here, a name containing '/' (or enough multi-byte characters) would register cleanly and
        // then fail at every occurrence, logged and dropped.
        var occurrenceId = ScheduledFlowService.OccurrenceFlowId(name, DateTimeOffset.UnixEpoch);
        if (FlowStateConcurrency.FlowIdNotPortable(occurrenceId) is { } rejection)
        {
            throw new ArgumentException(
                $"The scheduled flow name '{name}' produces occurrence ids (sched:{{name}}:{{timestamp}}) that are not portable. {rejection}",
                nameof(name));
        }

        // Parse in the schedule's own time zone AND probe for a real next occurrence: a well-formed
        // but unsatisfiable expression ("0 0 30 2 *") would otherwise register cleanly and its loop
        // would die at startup with one warning — the silent 3 a.m. failure this validation exists
        // to prevent. The runtime null-check in ScheduledFlowService stays as the backstop.
        // Deliberate deviation from the engine's TimeProvider seam: registration runs before any
        // provider (and thus any injected clock) exists, and the probe's 400-year scan (a full
        // Gregorian cycle — a completeness proof) means the system clock only answers "can this
        // expression ever fire", not "when" — the runtime loop computes actual occurrences from
        // the injected TimeProvider as usual.
        var probe = CronSchedule.Parse(cron, options.TimeZone);
        if (probe.GetNextOccurrence(TimeProvider.System.GetUtcNow()) is null)
        {
            throw new ArgumentException(
                $"The cron expression '{cron}' for scheduled flow '{name}' has no future occurrence (an unsatisfiable date such as Feb 30). It would never fire.",
                nameof(cron));
        }

        builder.WithDurableFlow<TFlow, TInput>();
        builder.Services.AddSingleton(new ScheduledFlowRegistration
        {
            Name = name,
            CronExpression = cron,
            Options = options,
            InputType = typeof(TInput),
            StartOccurrenceAsync = (flows, flowId, occurrence, cancellationToken) =>
                flows.StartAsync<TFlow, TInput>(input(occurrence), flowId, cancellationToken)
        });
        // Names a missing flow store itself, for the reason AddAsyncResponse's ingress names a missing
        // channel. The typed factory keeps the implementation type TryAddEnumerable dedupes on.
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, ScheduledFlowService>(provider => new ScheduledFlowService(
            provider.GetService<IDurableFlows>()
                ?? throw new InvalidOperationException(AsyncResponseStartupValidator.NoDurableFlowStoreGuidance),
            provider.GetServices<ScheduledFlowRegistration>(),
            provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<ScheduledFlowService>>(),
            provider.GetService<TimeProvider>(),
            provider.GetService<DurableFlowOptions>(),
            provider.GetServices<AsyncResponseDurableFlowStoreMarker>())));
        return builder;
    }

    /// <summary>
    /// Uses an atomic process-local flow-state store. Intended for development, tests, and
    /// single-process apps; choose a DurableFlows provider package for multi-replica execution.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithInMemoryDurableFlows(
        this AsyncResponseRegistrationBuilder builder,
        Action<DurableFlowOptions>? configure = null)
    {
        builder.Services.TryAddSingleton<InMemoryFlowStateStore>();
        return builder.WithDurableFlows<InMemoryFlowStateStore>(configure);
    }

    // The executor's public methods are lost-subscriber callback targets persisted by name
    // (RecoverAsync / FailAsync / ExecuteAsync); root them explicitly so the reflective dispatch
    // finds them in trimmed apps without any user action.
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicMethods, typeof(IDurableFlowExecutor))]
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicMethods, typeof(DurableFlowExecutor))]
    private static void AddDurableFlowEngine(IServiceCollection services)
    {
        // Observers are resolved ONCE by the executor factory below, from the root provider, and
        // held for the singleton executor's lifetime. A scoped/transient registration would
        // surface as an opaque "Cannot resolve scoped service ... from root provider" thrown per
        // flow job inside the transport's retry loop (ValidateOnBuild does not catch it). The
        // audit — evaluated by AsyncResponseStartupValidator at host start, then released — fails
        // with an error naming the offending registration and the fix instead, without the
        // executor factory rooting the service collection for the app's lifetime.
        services.TryAddSingleton(new DurableFlowObserverLifetimeAudit(services));
        services.TryAddSingleton<FlowLedgerWrites>();
        services.TryAddSingleton<IDurableFlowExecutor>(provider => new DurableFlowExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<IAsyncResponseBuilder>(),
            provider.GetRequiredService<IAsyncResponseSubscriber>(),
            provider.GetService<IRecoverableAsyncResponseSubscriber>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetRequiredService<DurableFlowOptions>(),
            provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<DurableFlowExecutor>>(),
            provider.GetServices<DurableFlowRegistration>(),
            provider.GetService<Microsoft.Extensions.Hosting.IHostApplicationLifetime>(),
            provider.GetService<TimeProvider>(),
            provider.GetServices<IDurableFlowExecutionObserver>(),
            provider.GetServices<AsyncResponseTransportMarker>().LastOrDefault()?.HostShutdownTimeout,
            provider.GetServices<AsyncResponseTransportMarker>().LastOrDefault()?.WorkerHandlerStopWait,
            provider.GetService<IWorkerTransport>(),
            // The registered channel's declared default waiter timeout (the startup validator
            // enforces exactly one channel); null when the channel does not declare one.
            provider.GetServices<AsyncResponseChannelMarker>()
                .Select(marker => marker.EffectiveDefaultWaitTimeout)
                .LastOrDefault(timeout => timeout is not null),
            provider.GetServices<AsyncResponseDurableFlowStoreMarker>().LastOrDefault()?.IsSingleton ?? false,
            provider.GetRequiredService<FlowLedgerWrites>()));
        services.TryAddSingleton<IDurableFlows>(provider => new DurableFlowService(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<IAsyncResponseBuilder>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetRequiredService<DurableFlowOptions>(),
            provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<DurableFlowService>>(),
            provider.GetService<TimeProvider>(),
            provider.GetRequiredService<FlowLedgerWrites>()));
    }

    /// <summary>
    /// Registers an application <see cref="IAsyncResponseContextPropagator"/> that carries ambient
    /// context (trace id, principal, tenant, …) across the serialization boundary into worker jobs
    /// and lost-subscriber recovery callbacks. In-process hops flow ambient state automatically via
    /// the captured <see cref="System.Threading.ExecutionContext"/>; propagators are only needed for
    /// context that must survive serialization (broker-backed workers, recovery after a redeploy).
    /// Register one per concern (e.g. a trace propagator and a principal propagator).
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithContextPropagator<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TPropagator>(this AsyncResponseRegistrationBuilder builder)
        where TPropagator : class, IAsyncResponseContextPropagator
    {
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IAsyncResponseContextPropagator, TPropagator>());
        return builder;
    }

    /// <summary>
    /// Registers the process-local response channel and recovery store. Waiters, subscriptions,
    /// and recovery state all live in memory and disappear when the process exits — the simplest
    /// setup, with no durable recovery. Pair with <see cref="WithInMemoryTransport"/> for a fully
    /// in-memory setup including background worker jobs.
    /// <para>
    /// With a broker or database transport it is for one process only: with a second replica, or during a rolling
    /// deploy, a response that another replica takes is acknowledged and lost, because this channel knows only the
    /// waits of its own process. The start warns about the pair.
    /// </para>
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithInMemoryChannel(
        this AsyncResponseRegistrationBuilder builder,
        Action<InMemoryAsyncResponseOptions>? configure = null)
    {
        var services = builder.Services;
        services.AddOptions();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        services.TryAddSingleton<InMemoryRecoveryStateStore>();
        services.TryAddSingleton<IRecoveryStateStore>(provider => provider.GetRequiredService<InMemoryRecoveryStateStore>());
        // The scanner is the capability of the store the channel actually WRITES to — which is
        // whatever IRecoveryStateStore resolves, not necessarily the built-in one (an app may
        // register its own store, before or after this call). Bound to the built-in instance, the
        // watchdog would scan an empty map next to a custom store and publish a clean pass forever.
        // A store without the capability yields the non-scanning sentinel — never null, which
        // containers other than Microsoft.Extensions.DI reject from a factory — and the watchdog
        // idles on it as documented.
        services.TryAddSingleton<IRecoveryStateScanner>(provider =>
            provider.GetRequiredService<IRecoveryStateStore>() as IRecoveryStateScanner
            ?? AsyncResponseWatchdog.NonScanningRecoveryStateScanner.Instance);

        services.TryAddSingleton<InMemoryAsyncResponseChannel>();
        services.TryAddSingleton<IAsyncResponsePublisher>(provider => provider.GetRequiredService<InMemoryAsyncResponseChannel>());
        services.TryAddSingleton<IRawAsyncResponsePublisher>(provider => provider.GetRequiredService<InMemoryAsyncResponseChannel>());
        services.TryAddSingleton<IAsyncResponseSubscriber>(provider => provider.GetRequiredService<InMemoryAsyncResponseChannel>());
        services.TryAddSingleton<IRecoverableAsyncResponseSubscriber>(provider => provider.GetRequiredService<InMemoryAsyncResponseChannel>());
        services.TryAddSingleton<IActiveSubscriberProbe>(provider => provider.GetRequiredService<InMemoryAsyncResponseChannel>());

        // Full recovery capability, exactly like the durable channel packages: the recoverable
        // fluent builder is available, durable flows register their lost-subscriber callbacks, and
        // the lost-subscriber dispatcher routes late responses through them. The store is
        // process-local, so this recovery spans waiter loss within one process lifetime (and the
        // simulated restarts of AsyncResponse.Testing) — not a real process exit.
        services.Replace(ServiceDescriptor.Singleton<IRecoverableAsyncResponseBuilder>(provider => new RecoverableAsyncResponseBuilder(
            provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            provider.GetService<IWorkerTransport>(),
            provider.GetService<IAsyncResponseReplyTargetProvider>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetService<TimeProvider>(),
            // The producer-side mirror of the ingress's inbound size budget (WorkerJobTooLargeException).
            provider.GetService<IOptions<AsyncResponseOptions>>())));
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponseBuilder>(provider => provider.GetRequiredService<IRecoverableAsyncResponseBuilder>()));

        // The resolved default waiter timeout is declared through the marker so the startup
        // validator can warn about a durable-flow ledger TTL that a timeout-less wait can out-live,
        // and the flow engine can extend a parked ledger by it — without either referencing
        // channel option types.
        services.AddSingleton(provider =>
        {
            var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<InMemoryAsyncResponseOptions>>().Value;
            return new AsyncResponseChannelMarker(AsyncResponseChannelMarker.InMemory)
            {
                EffectiveDefaultWaitTimeout = options.DefaultTimeout ?? options.RecoveryStateExpiry
            };
        });
        return builder;
    }

    /// <summary>
    /// Registers the in-memory (in-process) worker transport and its background consumer. Jobs run
    /// in the current process and survive only as long as it does — suitable for development, tests,
    /// and single-node deployments that can lose them. Chain exactly one transport after <see cref="AddAsyncResponse"/>;
    /// for distributed, durable execution use a full broker-backed transport package such as
    /// <c>WithGooglePubSubTransport</c> or <c>WithRabbitMqTransport</c>.
    /// <para>
    /// What wakes a durable flow is such a job. A flow store that outlives the process does not change that: a run that
    /// is in flight at a deploy or a crash stays <see cref="FlowRunStatus.Running"/> and stands still until
    /// <see cref="IDurableFlows.ResumeAsync"/> is called for it. The start warns about the pair.
    /// </para>
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithInMemoryTransport(
        this AsyncResponseRegistrationBuilder builder,
        Action<InMemoryWorkerTransportOptions>? configure = null)
    {
        var services = builder.Services;
        services.AddOptions();
        if (configure is not null)
            services.Configure(configure);
        services.TryAddSingleton<WorkerJobExecutor>();
        services.TryAddSingleton<InMemoryWorkerTransport>();
        services.TryAddSingleton<IWorkerTransport>(provider => provider.GetRequiredService<InMemoryWorkerTransport>());
        services.AddHostedService<InMemoryWorkerHost>();
        services.AddSingleton(new AsyncResponseTransportMarker(AsyncResponseTransportMarker.InMemory));
        return builder;
    }
}
