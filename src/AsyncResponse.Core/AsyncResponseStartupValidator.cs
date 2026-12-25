using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Reflection;
using System.Runtime.Loader;

namespace AsyncResponse;

/// <summary>
/// Internal marker registered by each response-channel registration
/// (<c>.WithInMemoryChannel()</c> / <c>.WithRedisChannel()</c>). The
/// <see cref="AsyncResponseStartupValidator"/> asserts exactly one channel is present.
/// </summary>
internal sealed class AsyncResponseChannelMarker(string name)
{
    /// <summary>The <see cref="Name"/> of the channel that lives in this process.</summary>
    public const string InMemory = "InMemory";

    public string Name { get; } = name;

    /// <summary>
    /// The channel's RESOLVED default waiter timeout (<c>DefaultTimeout ?? RecoveryStateExpiry</c>),
    /// declared by the channel registration from its bound options — the window a timeout-less
    /// wait actually runs for. The startup validator warns when the durable-flow ledger TTL does not
    /// out-live it, and the flow engine extends a parked ledger by it, without either referencing
    /// channel option types. <c>null</c> when the registration declares nothing; neither consumer
    /// then acts on it.
    /// </summary>
    public TimeSpan? EffectiveDefaultWaitTimeout { get; init; }
}

/// <summary>
/// Internal marker registered by each worker-transport registration
/// (<c>.WithInMemoryTransport()</c> / <c>.WithGooglePubSubTransport(...)</c>). The
/// <see cref="AsyncResponseStartupValidator"/> asserts exactly one transport is present.
/// </summary>
internal sealed class AsyncResponseTransportMarker(string name)
{
    /// <summary>The <see cref="Name"/> of the transport that lives in this process.</summary>
    public const string InMemory = "InMemory";

    public string Name { get; } = name;

    /// <summary>
    /// Whether the transport's worker subscriber resolved to early ACK (<c>AckAfterEnqueue</c>).
    /// Declared by the transport's registration from its bound options so the startup validator
    /// can veto the combination with durable flows without referencing transport types.
    /// </summary>
    public bool WorkerSubscriberUsesEarlyAck { get; init; }

    /// <summary>Worker ack-mode option path, shown in the startup error.</summary>
    public string? WorkerAckModePath { get; init; }

    /// <summary>Whether the transport's response subscriber resolved to early ACK.</summary>
    public bool ResponseSubscriberUsesEarlyAck { get; init; }

    /// <summary>Response ack-mode option path, shown in the startup warning.</summary>
    public string? ResponseAckModePath { get; init; }

    /// <summary>
    /// The host's stop budget as the transport's options know it (<c>HostShutdownTimeout</c>, the mirror of
    /// <c>HostOptions.ShutdownTimeout</c>, a type this package does not reference). The flow engine sizes by
    /// it how long an awaited step may go on waiting once the host has begun to stop. <c>null</c> when it is
    /// not known; the Generic Host's default of 30 seconds is assumed then.
    /// </summary>
    public TimeSpan? HostShutdownTimeout { get; init; }

    /// <summary>
    /// How long the transport's stop waits for a worker handler that is still running, where it does not
    /// simply wait until the host gives up: the drain of a worker subscriber that ACKs early, and the waits of
    /// RabbitMQ and Google Pub/Sub. <c>null</c> where it does. The flow engine lets an awaited step go on
    /// waiting for half of it at most: a wait handed over after the transport has gone is not handed over.
    /// </summary>
    public TimeSpan? WorkerHandlerStopWait { get; init; }

    /// <summary>
    /// The configured reply targets whose address the transport's own response subscriber does not read, with that
    /// address (<see cref="NotRead"/>). The startup validator names them: a response that is sent there completes no
    /// wait unless a consumer of the application's passes it on.
    /// </summary>
    public IReadOnlyList<(string Name, string Address)> UnreadReplyTargets { get; init; } = [];

    /// <summary>
    /// When the subscriber does read one of the <see cref="UnreadReplyTargets"/>, for a transport whose options alone do not
    /// tell; ends the sentence "… unless".
    /// </summary>
    public string? ReadsReplyTargetIf { get; init; }

    /// <summary>
    /// Those of <paramref name="targets"/> that have an address and are not <paramref name="read"/> by the response subscriber.
    /// Must not throw, nor may the arguments: the marker is built before the transport's options are validated.
    /// </summary>
    public static IReadOnlyList<(string Name, string Address)> NotRead<TTarget>(
        IReadOnlyDictionary<string, TTarget> targets,
        Func<TTarget, string?> address,
        Func<TTarget, bool> read)
        where TTarget : class
    {
        List<(string, string)>? unread = null;
        foreach (var (name, target) in targets)
        {
            if (target is not null && address(target) is { } there && !string.IsNullOrWhiteSpace(there) && !read(target))
                (unread ??= []).Add((name, there));
        }

        return unread ?? [];
    }
}

/// <summary>Internal marker registered by each durable-flow state-store registration.</summary>
internal sealed class AsyncResponseDurableFlowStoreMarker(
    Type storeType,
    ServiceLifetime? forwardLifetime = null,
    IServiceCollection? services = null)
{
    private IServiceCollection? _services = services;

    public Type StoreType { get; } = storeType;
    public string Name { get; } = storeType.FullName ?? storeType.Name;

    /// <summary>Whether every scope gets the same store. <c>false</c> as well when it is not known.</summary>
    public bool IsSingleton => forwardLifetime == ServiceLifetime.Singleton;

    /// <summary>
    /// The <see cref="IFlowStateStore"/> forward mirrors the concrete registration's lifetime as
    /// seen WHEN <c>WithDurableFlows</c> ran. A concrete registration added after the fluent chain
    /// with a different lifetime leaves that snapshot stale — the worst shape being a Scoped
    /// forward to a root singleton, which every flow-execution scope captures as its own
    /// disposable: the first scope's disposal kills the store (and any connection it owns) for
    /// the whole process. MS.DI resolves the concrete last-wins, so the mismatch is re-checked
    /// here against the FINAL collection and fails startup with the ordering fix instead. Holds
    /// the service collection only until the check runs, then releases it.
    /// </summary>
    public void ValidateForwardLifetime()
    {
        var services = Interlocked.Exchange(ref _services, null);
        if (services is null || forwardLifetime is null)
            return;

        // Keyed registrations are a different service: MS.DI's non-keyed resolution (the forward's
        // GetRequiredService<TStore>) never picks one, so neither may this check.
        var finalLifetime = services.LastOrDefault(descriptor => descriptor.ServiceType == StoreType && !descriptor.IsKeyedService)?.Lifetime;
        if (finalLifetime is null || finalLifetime == forwardLifetime)
            return;

        throw new InvalidOperationException(
            $"The durable-flow store '{Name}' is registered as {finalLifetime}, but the IFlowStateStore forward mirrored " +
            $"{forwardLifetime} when WithDurableFlows<{StoreType.Name}>() ran — the store registration was added or changed " +
            "after the fluent chain. " +
            (forwardLifetime == ServiceLifetime.Scoped && finalLifetime == ServiceLifetime.Singleton
                ? "A Scoped forward to a Singleton store lets the first flow-execution scope dispose the store (and any connection it owns) for the whole process. "
                : "The forward and the store must share one lifetime, or resolutions through the interface and the concrete type diverge. ") +
            $"Register the store (e.g. services.Add{finalLifetime}<{StoreType.Name}>()) BEFORE the WithDurableFlows call.");
    }
}

/// <summary>
/// Registered by the durable-flow engine and evaluated by <see cref="AsyncResponseStartupValidator"/>
/// at host start: every <see cref="IDurableFlowExecutionObserver"/> must be a singleton, because the
/// singleton flow executor resolves observers once from the root provider and holds them for its
/// lifetime. Failing here names the offending registration and the fix; without it the first flow
/// job dies inside the transport's retry loop with an opaque "Cannot resolve scoped service ...
/// from root provider" (ValidateOnBuild does not descend into the executor's factory registration).
/// Holds the service collection only until the check runs, then releases it.
/// </summary>
internal sealed class DurableFlowObserverLifetimeAudit(IServiceCollection services)
{
    private IServiceCollection? _services = services;

    public void Validate()
    {
        var services = Interlocked.Exchange(ref _services, null);
        if (services is null)
            return;

        // Non-keyed only: the executor resolves GetServices<IDurableFlowExecutionObserver>(), which
        // never returns a keyed registration, so a keyed scoped observer is not a hazard to it.
        var nonSingleton = services.FirstOrDefault(descriptor =>
            descriptor.ServiceType == typeof(IDurableFlowExecutionObserver)
            && !descriptor.IsKeyedService
            && descriptor.Lifetime != ServiceLifetime.Singleton);
        if (nonSingleton is not null)
        {
            throw new InvalidOperationException(
                $"{nameof(IDurableFlowExecutionObserver)} '{(nonSingleton.ImplementationType ?? nonSingleton.ImplementationInstance?.GetType())?.Name ?? "(factory registration)"}' " +
                $"is registered as {nonSingleton.Lifetime}, but observers are held by the singleton flow executor for its lifetime and must be " +
                "singletons (services.AddSingleton<IDurableFlowExecutionObserver, ...>()). An observer that needs scoped services should " +
                "create its own scope inside the callback.");
        }
    }
}

/// <summary>
/// The runtime half of "all AsyncResponse packages are one version". The channel, transport,
/// durable-flow store, and Testing packages are not ordinary consumers of Core: Core (and
/// Abstractions) grant them <c>InternalsVisibleTo</c>, and they call internal types that carry no
/// compatibility promise between releases. The packages pin one another to an EXACT version
/// (<c>[x]</c>, src/Directory.Build.targets), but NuGet enforces that only partly: two providers
/// pinning different Cores is a restore error (NU1107), while a direct reference to a newer Core
/// next to a provider pinned to the old one — one package bumped, the rest not — is only a
/// warning (NU1608). That install restores, builds, and starts, and then throws
/// <see cref="MissingMethodException"/> or
/// <see cref="TypeLoadException"/> at the first call into a changed internal: usually inside a
/// background consume loop, long after startup, where it reads as a broker fault. Evaluated by
/// <see cref="AsyncResponsePackageVersionGate"/> when the host resolves its hosted services —
/// before any hosted service registered after <c>AddAsyncResponse()</c> is constructed: every
/// provider subscriber, and the startup validator with the provider-built markers it reads —
/// and again first thing in <see cref="AsyncResponseStartupValidator.StartAsync"/>, so the
/// mismatch fails the host start with both assemblies named instead. Provider code that runs
/// even earlier — a <c>With*</c> registration body, at service-registration time — is outside
/// its reach. (An options <c>ValidateOnStart</c> hook would not be earlier: the Generic Host
/// resolves its hosted services before it runs the startup validators.)
/// <para>
/// The version compared is <see cref="AssemblyInformationalVersionAttribute"/> without its
/// <c>+build-metadata</c> suffix — the package version. <c>AssemblyVersion</c> cannot tell
/// <c>1.2.0-rc.1</c> from <c>1.2.0-rc.2</c>, and the metadata suffix is the source-control
/// revision, which legitimately differs between assemblies of one incremental local build. The
/// baseline is the Core running the check — never whichever Core copy the process happened to
/// load first. Only plain attribute and name reads (plus, for a Core copy other than the
/// executing one, a by-name lookup in its load context): nothing here needs trimming annotations.
/// </para>
/// </summary>
internal static class AsyncResponsePackageVersions
{
    private const string Core = "AsyncResponse.Core";
    private const string Abstractions = "AsyncResponse.Abstractions";

    /// <summary>A loaded package assembly: its simple name and its package version.</summary>
    internal readonly record struct LoadedPackage(string Name, string Version);

    /// <summary>
    /// Whether <paramref name="assemblySimpleName"/> is one of the shipped packages. By family,
    /// not by the <c>AsyncResponse.</c> prefix: the application's own assemblies may share the
    /// prefix (this repository's tests and samples do) and version independently.
    /// </summary>
    internal static bool IsPackageAssembly(string assemblySimpleName)
        => assemblySimpleName is Core or Abstractions or "AsyncResponse.Testing"
           || assemblySimpleName.StartsWith("AsyncResponse.Channels.", StringComparison.Ordinal)
           || assemblySimpleName.StartsWith("AsyncResponse.Transports.", StringComparison.Ordinal)
           || assemblySimpleName.StartsWith("AsyncResponse.DurableFlows.", StringComparison.Ordinal);

    /// <summary>Compares every loaded package bound to the executing Core against that Core.</summary>
    internal static void EnsureSingleVersion()
    {
        var core = typeof(AsyncResponsePackageVersions).Assembly;
        EnsureSingleVersion(PackageVersion(core), Loaded(core, AppDomain.CurrentDomain.GetAssemblies()));
    }

    /// <summary>
    /// The package assemblies among <paramref name="assemblies"/> that bind to
    /// <paramref name="core"/>. Provider assemblies are loaded by the time the host starts — their
    /// registration extension ran — so the ones that can fail are the ones seen. An assembly that
    /// merely borrows a family name is told apart by its strong-name token: every shipped package
    /// is signed with Core's key. The process-wide list spans every
    /// <see cref="AssemblyLoadContext"/>: a context that loaded a Core copy of its own — an
    /// isolated plugin carrying its own AsyncResponse packages — binds its packages to that copy,
    /// never to this Core, so its assemblies are skipped whatever their version. The one exception
    /// is the Abstractions assembly <paramref name="core"/> itself binds to. A plugin context that
    /// carries its own Core but lets Abstractions fall back to the default context runs THAT Core
    /// on the host's Abstractions. From the plugin Core's side the host's context holds another
    /// Core, and skipping all of it would drop the very Abstractions the plugin Core runs on: an
    /// older plugin Core on the host's newer Abstractions binds silently, and would pass.
    /// </summary>
    internal static IReadOnlyList<LoadedPackage> Loaded(Assembly core, IReadOnlyList<Assembly> assemblies)
    {
        var coreToken = core.GetName().GetPublicKeyToken() ?? [];
        var coreContext = AssemblyLoadContext.GetLoadContext(core);
        var boundAbstractions = BoundAbstractions(core);

        HashSet<AssemblyLoadContext>? ownCoreContexts = null;
        foreach (var assembly in assemblies)
        {
            if (assembly != core
                && PackageName(assembly, coreToken) == Core
                && AssemblyLoadContext.GetLoadContext(assembly) is { } context
                && context != coreContext)
            {
                (ownCoreContexts ??= []).Add(context);
            }
        }

        var packages = new List<LoadedPackage>();
        foreach (var assembly in assemblies)
        {
            if (PackageName(assembly, coreToken) is not { } simpleName)
                continue;

            if (ownCoreContexts is not null
                && assembly != boundAbstractions
                && AssemblyLoadContext.GetLoadContext(assembly) is { } context
                && ownCoreContexts.Contains(context))
            {
                continue;
            }

            packages.Add(new LoadedPackage(simpleName, PackageVersion(assembly)));
        }

        return packages;
    }

    /// <summary>
    /// The Abstractions assembly <paramref name="core"/> binds to. For the executing Core (the
    /// production caller) that is exact: the assembly of an Abstractions type it references. For
    /// another copy, its own load context resolves the name the way the runtime resolves the
    /// reference — the context's own <c>Load</c>, then the default context — and returns the
    /// instance already loaded there. <c>null</c> when that cannot be answered; nothing is then
    /// exempt from the skip.
    /// </summary>
    private static Assembly? BoundAbstractions(Assembly core)
    {
        if (core == typeof(AsyncResponsePackageVersions).Assembly)
            return typeof(IAsyncResponsePayload).Assembly;

        if (AssemblyLoadContext.GetLoadContext(core) is not { } context)
            return null;

        try
        {
            return context.LoadFromAssemblyName(new AssemblyName(Abstractions));
        }
        catch (Exception ex) when (ex is IOException or BadImageFormatException)
        {
            return null;
        }
    }

    /// <summary>The simple name of a shipped package assembly signed with Core's key, or <c>null</c>.</summary>
    private static string? PackageName(Assembly assembly, byte[] coreToken)
    {
        var name = assembly.GetName();
        return name.Name is { } simpleName
               && IsPackageAssembly(simpleName)
               && coreToken.AsSpan().SequenceEqual(name.GetPublicKeyToken() ?? [])
            ? simpleName
            : null;
    }

    private static string PackageVersion(Assembly assembly)
        => PackageVersion(
            assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion,
            assembly.GetName().Version);

    /// <summary>The package version: the informational version without its <c>+build-metadata</c> suffix, else the assembly version.</summary>
    internal static string PackageVersion(string? informationalVersion, Version? assemblyVersion)
    {
        if (string.IsNullOrEmpty(informationalVersion))
            return assemblyVersion?.ToString() ?? string.Empty;

        var metadata = informationalVersion.IndexOf('+', StringComparison.Ordinal);
        return metadata < 0 ? informationalVersion : informationalVersion[..metadata];
    }

    /// <summary>Throws when any of <paramref name="loaded"/> is a different version from <paramref name="coreVersion"/>.</summary>
    internal static void EnsureSingleVersion(string coreVersion, IEnumerable<LoadedPackage> loaded)
    {
        foreach (var package in loaded)
        {
            if (string.Equals(package.Version, coreVersion, StringComparison.Ordinal))
                continue;

            throw new InvalidOperationException(
                $"{package.Name} {package.Version} is loaded next to {Core} {coreVersion}. All AsyncResponse.* packages must be the " +
                "same version: the channel, transport, durable-flow store, and Testing packages bind to internal Core APIs that " +
                "change between releases, so a mixed install fails with MissingMethodException or TypeLoadException at first use — " +
                $"typically inside a background loop, long after startup. Reference every AsyncResponse.* package at {coreVersion} " +
                "(or move all of them to one newer version); a central <PackageVersion> per package, or one shared version property, " +
                "keeps them aligned.");
        }
    }
}

/// <summary>
/// Runs <see cref="AsyncResponsePackageVersions.EnsureSingleVersion()"/> from its constructor.
/// Registered by <c>AddAsyncResponse()</c> as the first of the library's hosted services, and the
/// host constructs hosted services in registration order — so the version check runs before any
/// provider subscriber, the startup validator, or the provider-built markers the validator reads
/// is constructed. Those are provider code bound to Core internals; on a mixed install the first
/// of them to touch a changed internal would otherwise fail first, with a
/// <see cref="MissingMethodException"/> instead of the named-version error. Does nothing when
/// started or stopped.
/// </summary>
internal sealed class AsyncResponsePackageVersionGate : IHostedService
{
    public AsyncResponsePackageVersionGate() => AsyncResponsePackageVersions.EnsureSingleVersion();

    /// <summary>Starts this service (no-op; the check ran at construction).</summary>
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Stops this service.</summary>
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

/// <summary>
/// Validates at host startup that <c>AddAsyncResponse()</c> was paired with exactly one response
/// channel, one worker transport, and one durable-flow state store. These are mandatory core
/// choices; making each explicit keeps the fluent registration complete and prevents silently
/// unusable services from reaching production.
/// </summary>
internal sealed class AsyncResponseStartupValidator(
    IEnumerable<AsyncResponseChannelMarker> _channels,
    IEnumerable<AsyncResponseTransportMarker> _transports,
    IEnumerable<AsyncResponseDurableFlowStoreMarker> _flowStores,
    IOptions<AsyncResponseOptions> _options,
    IEnumerable<DurableFlowOptions>? _flowOptions = null,
    ILogger<AsyncResponseStartupValidator>? _logger = null,
    DurableFlowObserverLifetimeAudit? _observerAudit = null,
    IServiceProvider? _serviceProvider = null) : IHostedService
{
    /// <summary>
    /// The setup guidance for a missing channel. Thrown by the registrations that need the channel as
    /// well: the host constructs every hosted service before it starts this validator, and one that
    /// takes the ingress or the builder otherwise fails there, on a container error that names an
    /// internal interface.
    /// </summary>
    internal const string NoChannelGuidance =
        "AsyncResponse has no response channel registered. After AddAsyncResponse(), call " +
        ".WithInMemoryChannel() (AsyncResponse.Core) or .WithRedisChannel() (AsyncResponse.Channels.Redis). " +
        "Without a channel, waiters can never receive a response.";

    /// <summary>The setup guidance for a missing flow store; shared like <see cref="NoChannelGuidance"/>.</summary>
    internal const string NoDurableFlowStoreGuidance =
        "AsyncResponse has no durable-flow state store registered. After AddAsyncResponse(), call " +
        ".WithInMemoryDurableFlows() (AsyncResponse.Core), a provider registration such as " +
        ".WithPostgreSqlDurableFlows(...), or .WithDurableFlows<TStore>() for an application-owned store.";

    /// <summary>Starts this service.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // First: every check below may already run provider code bound to Core internals. (The
        // gate registered ahead of this validator normally ran it already; this covers a host
        // that starts the validator without resolving the gate.)
        AsyncResponsePackageVersions.EnsureSingleVersion();

        ValidateWatchdogOptions(_options.Value.Watchdog);
        ValidateInboundMessageBudget(_options.Value);
        await ValidateCallbackAuthorizerAsync().ConfigureAwait(false);
        ValidateScheduledInputs();
        _observerAudit?.Validate();

        var channelNames = _channels.Select(c => c.Name).Distinct(StringComparer.Ordinal).ToArray();

        if (channelNames.Length == 0)
            throw new InvalidOperationException(NoChannelGuidance);

        if (channelNames.Length > 1)
            throw new InvalidOperationException(
                $"AsyncResponse has multiple response channels registered ({string.Join(", ", channelNames)}). " +
                "Register exactly one channel.");

        var transportNames = _transports.Select(t => t.Name).Distinct(StringComparer.Ordinal).ToArray();

        if (transportNames.Length == 0)
            throw new InvalidOperationException(
                "AsyncResponse has no worker transport registered. After AddAsyncResponse(), call " +
                ".WithInMemoryTransport() (AsyncResponse.Core), .WithGooglePubSubTransport(...) " +
                "(AsyncResponse.Transports.GooglePubSub), or another full AsyncResponse transport package. " +
                "Without a transport, EnqueueWorkerAsync cannot dispatch worker jobs.");

        if (transportNames.Length > 1)
            throw new InvalidOperationException(
                $"AsyncResponse has multiple worker transports registered ({string.Join(", ", transportNames)}). " +
                "Register exactly one transport.");

        var flowStores = _flowStores.DistinctBy(store => store.StoreType).ToArray();
        if (flowStores.Length == 0)
            throw new InvalidOperationException(NoDurableFlowStoreGuidance);

        if (flowStores.Length > 1)
        {
            throw new InvalidOperationException(
                $"AsyncResponse has multiple durable-flow state stores registered ({string.Join(", ", flowStores.Select(store => store.Name))}). " +
                "Register exactly one durable-flow store.");
        }

        foreach (var storeMarker in _flowStores)
            storeMarker.ValidateForwardLifetime();

        ValidateSingleFlowOptions();
        // The engine's own option bounds, at startup: the executor is built lazily inside the first
        // flow job, so a bad knob would otherwise first throw inside the worker transport's retry
        // loop.
        if (_flowOptions?.LastOrDefault() is { } engineOptions)
            FlowStateConcurrency.ValidateOptions(engineOptions);
        ValidateEarlyAckDeclarations();
        WarnIfAWaitInsideAStepOutlivesTheLedger();
        WarnIfLedgersOutliveTheirWakeUps(flowStores[0], transportNames[0]);
        WarnIfResponsesCanReachAnotherReplica(channelNames[0], transportNames[0]);
        WarnAboutUnreadReplyTargets();

        // Construct the flow store once, here: every provider store validates its options in its
        // constructor, but the store is otherwise resolved only inside per-execution scopes. A
        // misconfigured table name (or any other store option) would then pass startup and first
        // throw inside the worker transport's retry loop, burning a real production run to the
        // delivery cap. Constructors do no I/O by convention. The scope disposes what it built
        // asynchronously, like every runtime flow scope: a scoped application store that implements
        // only IAsyncDisposable makes a synchronous scope disposal throw, and that would fail the
        // host start over a store that every execution path disposes cleanly. (Null only in unit
        // tests that construct the validator directly; DI always supplies it.)
        if (_serviceProvider is not null)
        {
            await using var scope = _serviceProvider.CreateAsyncScope();
            var store = scope.ServiceProvider.GetRequiredService<IFlowStateStore>();

            // The one I/O a start makes on a store's behalf, and only for a store that asks for it:
            // a backend configuration the store REFUSES (the Cosmos DB store on an account below
            // Session consistency) would otherwise surface nowhere a deploy sees it. StartAsync
            // publishes first and tolerates store faults after the publish, so every start would be
            // accepted and its job would fail in the workers until it is dead-lettered. The probe
            // throws for the refusal only; an unreachable backend never fails the start. The same
            // for the channel. Only one that registers a probe is built here for it.
            var channels = scope.ServiceProvider.GetServices<IResponseChannelStartupProbe>();
            try
            {
                if (store is IFlowStateStoreStartupProbe probe)
                    await probe.VerifyConfigurationAsync(cancellationToken).ConfigureAwait(false);
                foreach (var channel in channels)
                    await channel.VerifyConfigurationAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException refusal)
            {
                // Final, also when a hosted service of the application's is about to put it right: the
                // subscribers start right after this one, and a host that takes jobs and then does not
                // start costs each of them a delivery attempt, at every restart. So the refusal says
                // where the application still has the time.
                throw new InvalidOperationException(
                    $"{refusal.Message} (An application that puts this right by itself has to do so earlier: before the host starts, in " +
                    "IHostedLifecycleService.StartingAsync, or in a hosted service registered before AddAsyncResponse().)",
                    refusal);
            }
        }
    }

    /// <summary>
    /// The engine resolves <see cref="DurableFlowOptions"/> through <c>GetRequiredService</c> — the
    /// LAST registration — while this validator enumerates them. A second <c>WithDurableFlows</c>
    /// call for the SAME store type (a provider helper followed by the generic overload to adjust a
    /// common setting) registers two forwards that the store-count check collapses into one, and
    /// the settings of the first call would be silently ignored. So a duplicate fails the start.
    /// The checks below read the last one, like the engine.
    /// </summary>
    private void ValidateSingleFlowOptions()
    {
        var registered = _flowOptions?.Distinct().ToArray() ?? [];
        if (registered.Length > 1)
        {
            throw new InvalidOperationException(
                $"{nameof(DurableFlowOptions)} is registered {registered.Length} times — WithDurableFlows was called more than once " +
                "(e.g. a provider registration such as .WithPostgreSqlDurableFlows(...) followed by .WithDurableFlows<TStore>(...)). " +
                "The flow engine consumes only the last registration, so settings from the earlier call are silently ignored. " +
                "Configure every durable-flow setting in the single registration's callback.");
        }
    }

    /// <summary>
    /// Every consumer resolves ONE <see cref="IAsyncResponseCallbackAuthorizer"/> — the last
    /// registration — so a second <c>AuthorizeCallbacks</c> call (a module's allowlist followed by
    /// the application's) would silently discard the first: its targets would be refused, recovery
    /// callbacks for them logged and dropped as permanent failures, and their worker jobs
    /// redelivered to the dead-letter queue. So a duplicate fails the start, like duplicate
    /// <see cref="DurableFlowOptions"/>. The same instance registered twice drops nothing and
    /// passes.
    /// <para>
    /// Resolved inside a scope of its own, like every runtime consumer resolves the authorizer: the
    /// interface puts no constraint on its lifetime. With the enumerable injected into this
    /// singleton, a directly registered SCOPED authorizer would fail the host start under scope
    /// validation (<c>ValidateScopes</c>, which the Testing harness always sets) with "Cannot
    /// consume scoped service". (Null only in unit tests that construct the validator directly.)
    /// </para>
    /// </summary>
    private async Task ValidateCallbackAuthorizerAsync()
    {
        if (_serviceProvider is null)
            return;

        await using var scope = _serviceProvider.CreateAsyncScope();
        var registered = scope.ServiceProvider.GetServices<IAsyncResponseCallbackAuthorizer>().Distinct().ToArray();
        if (registered.Length > 1)
        {
            throw new InvalidOperationException(
                $"{nameof(IAsyncResponseCallbackAuthorizer)} is registered {registered.Length} times — AuthorizeCallbacks was called more than " +
                "once (or an authorizer was also registered directly). Callback authorization consults only the last registration, so the " +
                "targets allowed by the earlier ones are silently refused. Allow every target in one AuthorizeCallbacks call " +
                "(e.g. a => a.Allow<IModuleService>().Allow<IAppService>()), or combine the rules in a single custom authorizer.");
        }

        if (registered.Length == 1 && scope.ServiceProvider.GetServices<DurableFlowRegistration>().Any())
            ThrowIfFlowExecutorRefused(registered[0]);
    }

    /// <summary>
    /// An application that registers flows needs its authorizer to allow the flow engine's own methods: every
    /// start and wake-up is a worker job for one of them, every recovered response a callback to one. With an
    /// authorizer that refuses them, <c>StartAsync</c> would return an id for every flow, and each job would
    /// be refused until it is dead-lettered. So the host does not start.
    /// </summary>
    private void ThrowIfFlowExecutorRefused(IAsyncResponseCallbackAuthorizer authorizer)
    {
        var service = typeof(IDurableFlowExecutor).FullName!;
        foreach (var method in new[]
                 {
                     nameof(IDurableFlowExecutor.CreateAndExecuteAsync),
                     nameof(IDurableFlowExecutor.ExecuteAsync),
                     nameof(IDurableFlowExecutor.RecoverAsync),
                     nameof(IDurableFlowExecutor.FailAsync)
                 })
        {
            bool allowed;
            try
            {
                allowed = authorizer.IsAllowed(service, method);
            }
            catch (Exception ex)
            {
                // It may depend on something that starts later. That is not a refusal, so the host starts; a
                // rule that goes on throwing fails the jobs themselves, with its own exception.
                SafeLog.Try((Logger: _logger, Error: ex), static s => s.Logger?.LogWarning(
                    s.Error,
                    "The registered callback authorizer could not be asked at startup whether it allows the durable-flow executor; continuing. Flows run only if it does."));
                return;
            }

            if (!allowed)
            {
                throw new InvalidOperationException(
                    $"Durable flows are registered, but the registered {nameof(IAsyncResponseCallbackAuthorizer)} refuses '{service}.{method}'. " +
                    "Starting, resuming and recovering a flow are calls to that service, so every start would be accepted and no flow would run. " +
                    $"Allow it: leave {nameof(AsyncResponseCallbackAllowList)}.{nameof(AsyncResponseCallbackAllowList.AllowDurableFlowExecutor)} at true in AuthorizeCallbacks, " +
                    "or let the custom authorizer allow every method of the service.");
            }
        }
    }

    /// <summary>
    /// A schedule's starts have no caller to see their refusal, so an input JSON cannot carry (see
    /// <see cref="ValueTupleGuard"/>) fails the host start instead of every occurrence. Here rather than at the
    /// registration, which may run before the application has registered its JSON metadata.
    /// </summary>
    private void ValidateScheduledInputs()
    {
        foreach (var schedule in _serviceProvider?.GetServices<ScheduledFlowRegistration>() ?? [])
        {
            if (schedule.InputType is { } inputType && ValueTupleGuard.FindIn(inputType) is { } tuple)
                throw new InvalidOperationException(ValueTupleGuard.Refusal($"The input of scheduled flow '{schedule.Name}'", tuple));
        }
    }

    /// <summary>
    /// The engine keeps the ledger of an AWAITED step for its whole wait plus
    /// <see cref="DurableFlowOptions.StateExpiry"/>, whatever timeout the wait resolves to. It cannot
    /// see a wait flow code makes through the builder inside a <c>StepAsync</c> body: nothing extends
    /// the ledger while that body runs (a lease renewal does not), so one that waits as long as
    /// <c>StateExpiry</c> finds the ledger expired and the run lost. Without a timeout of its own such
    /// a wait takes the CHANNEL's default, so a <c>StateExpiry</c> at or below that default is worth a
    /// warning — but no failed start, as most apps never wait inside a step. Channels declare their
    /// resolved default through the marker; one that declares nothing is skipped.
    /// </summary>
    private void WarnIfAWaitInsideAStepOutlivesTheLedger()
    {
        if (_flowOptions?.LastOrDefault() is not { } flowOptions)
            return;

        foreach (var channel in _channels)
        {
            if (channel.EffectiveDefaultWaitTimeout is not { } effectiveDefault
                || flowOptions.StateExpiry > effectiveDefault)
                continue;

            _logger?.LogWarning(
                "DurableFlowOptions.StateExpiry ({StateExpiry}) does not exceed the {Channel} channel's effective default waiter timeout ({DefaultWaitTimeout} — DefaultTimeout, or RecoveryStateExpiry when DefaultTimeout is null). Awaited steps are covered: their ledger is kept for the whole wait plus StateExpiry. A wait made through IAsyncResponseBuilder inside a StepAsync body is not: without a timeout of its own it can outlast the run's ledger, which expires during the step, and the run is lost. Raise StateExpiry above the channel default, shorten the channel default, or give such waits a shorter timeout.",
                flowOptions.StateExpiry,
                channel.Name,
                effectiveDefault);
        }
    }

    /// <summary>
    /// A run that is in flight needs its wake-up, and those of the in-memory transport end with the process. The run is still
    /// there after a restart then, and nothing goes on with it: no store can say which runs it has. No failed start, since
    /// an application may resume its runs itself, or start flows only that it can do without.
    /// </summary>
    private void WarnIfLedgersOutliveTheirWakeUps(AsyncResponseDurableFlowStoreMarker store, string transport)
    {
        if (transport != AsyncResponseTransportMarker.InMemory || store.StoreType == typeof(InMemoryFlowStateStore))
            return;

        // An application that has registered a transport of its own needs the marker of a built-in one.
        if (_serviceProvider?.GetService<IWorkerTransport>() is not (null or InMemoryWorkerTransport))
            return;

        SafeLog.Try(
            (Logger: _logger, Store: store.StoreType.Name.Split('`')[0]),
            static s => s.Logger?.LogWarning(
                "The in-memory transport does not keep the wake-ups of durable flows when this process ends. Each run that is in flight then, be it at a deploy, stays Running in the flow store {Store} and stands still until IDurableFlows.ResumeAsync is called for its id. Use a database or broker transport for flows that have to go on by themselves.",
                s.Store));
    }

    /// <summary>
    /// A transport that is not in memory hands each response to one of the replicas that read its queue, and an in-memory
    /// channel knows only the waits of its own process. With one replica that is a sound setup.
    /// </summary>
    private void WarnIfResponsesCanReachAnotherReplica(string channel, string transport)
    {
        if (channel != AsyncResponseChannelMarker.InMemory || transport == AsyncResponseTransportMarker.InMemory)
            return;

        SafeLog.Try(
            (Logger: _logger, Transport: transport),
            static s => s.Logger?.LogWarning(
                "The in-memory channel knows only the waits of this process, and any replica may take a response from the {Transport} transport. That is fine with one process. With a second replica, or during a rolling deploy, a response that another replica takes is acknowledged and lost, and its wait times out: use the Redis, NATS, PostgreSQL, SQL Server or MongoDB channel there.",
                s.Transport));
    }

    /// <summary>
    /// A reply target is an address that a wait hands to the remote system, and nothing more. Whoever configures one easily
    /// takes it for a queue that this host reads.
    /// </summary>
    private void WarnAboutUnreadReplyTargets()
    {
        foreach (var transport in _transports)
        {
            if (transport.UnreadReplyTargets.Count == 0)
                continue;

            SafeLog.Try(
                (Logger: _logger, Transport: transport),
                static s => s.Logger?.LogWarning(
                    "This host does not read the reply target(s) {ReplyTargets} of the {Transport} transport{Unless}. A response that is sent there completes no wait by itself: whoever consumes it has to pass it to IAsyncResponseIngress.HandleResponseMessageAsync, with its correlation id.",
                    string.Join(", ", s.Transport.UnreadReplyTargets.Select(static target => $"'{target.Name}' ({target.Address})")),
                    s.Transport.Name,
                    s.Transport.ReadsReplyTargetIf is { } condition ? $", unless {condition}" : ""));
        }
    }

    /// <summary>
    /// Fails fast when a transport's worker subscriber is configured for early ACK: durable-flow
    /// wake-ups ride the worker queue and rely on broker redelivery for crash recovery (the
    /// executor's lease poll deliberately delegates dead-holder liveness to redelivery of the
    /// holder's own job). With early ACK, a crash between the ACK and the handler strands the run
    /// as Running — no lease, no queued job, and no store enumeration API to even discover it.
    /// A flow store is always registered (validated above), so the veto is unconditional unless
    /// the operator accepts the risk via <see cref="DurableFlowOptions.AllowEarlyAckWorkerSubscriber"/>.
    /// Early ACK on the response queue is at-most-once response delivery — a crash after the ACK
    /// destroys the broker's only copy, the waiter burns its full timeout and fails, and a durable
    /// flow then restarts the timed-out step fresh (re-sending its request; triggers must be
    /// idempotent, which the recovery contract already requires). Nothing strands, so it warns
    /// instead of throwing.
    /// </summary>
    private void ValidateEarlyAckDeclarations()
    {
        var flowOptions = _flowOptions?.LastOrDefault();
        foreach (var transport in _transports)
        {
            if (transport.ResponseSubscriberUsesEarlyAck)
            {
                _logger?.LogWarning(
                    "The {Transport} response subscriber uses early ACK ({AckModePath} = AckAfterEnqueue): a crash after the ACK destroys the broker's only copy of the response — at-most-once delivery. The affected waiter burns its full timeout and fails, and a durable flow then restarts the timed-out step and re-sends its request (idempotent triggers required). Prefer AckAfterHandlerCompletes for the response queue.",
                    transport.Name,
                    transport.ResponseAckModePath);
            }

            if (!transport.WorkerSubscriberUsesEarlyAck)
                continue;

            if (flowOptions?.AllowEarlyAckWorkerSubscriber == true)
            {
                _logger?.LogWarning(
                    "The {Transport} worker subscriber uses early ACK with {OptOut} enabled: a crash after an ACK but before execution strands Running durable-flow runs until an operator resumes them.",
                    transport.Name,
                    $"{nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.AllowEarlyAckWorkerSubscriber)}");
                continue;
            }

            throw new InvalidOperationException(
                $"The {transport.Name} worker subscriber is configured for early ACK ({transport.WorkerAckModePath} = AckAfterEnqueue), and durable-flow wake-ups ride the worker queue. " +
                "Flow execution relies on broker redelivery for crash recovery: a process crash after an early ACK but before the handler runs strands the run as Running with no lease, no queued job, and no discovery API. " +
                $"Keep the worker subscriber on AckAfterHandlerCompletes (the default), or set {nameof(DurableFlowOptions)}.{nameof(DurableFlowOptions.AllowEarlyAckWorkerSubscriber)} = true to accept that a crash can strand flow runs until an operator resumes them " +
                "(see docs/durable-flows.md and docs/transport-semantics.md).");
        }
    }

    /// <summary>
    /// Rejects an inbound size budget that would silently swallow traffic. The guard acknowledges
    /// oversized messages without dispatch, so a zero or negative limit does not fail loudly — it
    /// quietly drops EVERY non-empty message on both the response and worker routes and reports
    /// success. That is total data loss wearing the shape of a healthy service, and a plausible
    /// configuration typo (`0` read as "no limit"), so it has to be caught at startup where a
    /// misconfiguration is still visible.
    /// </summary>
    private static void ValidateInboundMessageBudget(AsyncResponseOptions options)
    {
        if (options.MaxInboundMessageChars is { } limit && limit <= 0)
        {
            throw new InvalidOperationException(
                $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.MaxInboundMessageChars)} must be positive " +
                $"(got {limit}); use null to remove the limit. A non-positive budget acknowledges every inbound message " +
                "without dispatching it.");
        }
    }

    /// <summary>
    /// Fails fast on watchdog misconfiguration: a non-positive interval spins the scan loop, a
    /// non-positive stale threshold flags every entry, and an out-of-range delay (negative, or
    /// beyond the timer ceiling) throws deep inside <see cref="Task.Delay(TimeSpan)"/> long after
    /// registration. <c>StaleAfter</c> is only ever compared against entry age, so it needs no
    /// ceiling; <c>Interval</c> and <c>StartupDelay</c> arm timers, and zero is a valid startup
    /// delay: the first scan then waits only for its share of the jitter.
    /// </summary>
    private static void ValidateWatchdogOptions(AsyncResponseWatchdogOptions watchdog)
    {
        const string optionsPath = $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.Watchdog)}";
        AsyncResponseChannelOptions.EnsureTimerBacked(watchdog.Interval, optionsPath, nameof(AsyncResponseWatchdogOptions.Interval));
        if (watchdog.StaleAfter <= TimeSpan.Zero)
            throw new InvalidOperationException(
                $"{optionsPath}.{nameof(AsyncResponseWatchdogOptions.StaleAfter)} must be positive.");
        AsyncResponseChannelOptions.EnsureTimerBackedAllowZero(watchdog.StartupDelay, optionsPath, nameof(AsyncResponseWatchdogOptions.StartupDelay));
        if (watchdog.MaxScanEntries <= 0)
            throw new InvalidOperationException(
                $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.Watchdog)}.{nameof(AsyncResponseWatchdogOptions.MaxScanEntries)} must be positive.");
    }

    /// <summary>Stops this service.</summary>
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
