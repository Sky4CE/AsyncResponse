using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;

namespace AsyncResponse;

/// <summary>
/// A callback could not be WIRED UP — it is unauthorized, its persisted descriptor is malformed,
/// its persisted service type no longer resolves on this build, that service is not registered in
/// DI, or a persisted argument no longer converts to its parameter's type. Distinct from a failure
/// thrown by the callback BODY, which is ordinary application code and may well be transient.
/// <para>
/// Derives from <see cref="InvalidOperationException"/>, so a handler that catches that type
/// catches it too. It exists purely so retry policies can tell "this call can never succeed, no
/// matter how many times it runs" from "the dependency behind this call blipped". Without the
/// distinction, a permanently mis-wired callback would burn the full retry ladder on the publish
/// path for every lost response.
/// </para>
/// </summary>
internal sealed class CallbackTargetUnresolvableException : InvalidOperationException
{
    public CallbackTargetUnresolvableException(string message)
        : base(message)
    {
    }

    public CallbackTargetUnresolvableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Conversion and invocation helpers for the reflection-based callback machinery:
/// materializing untyped JSON payloads as CLR types, resolving placeholder parameters, and
/// invoking <see cref="ReflectionInvocationDto"/>s against the DI container.
/// </summary>
internal static class ReflectionExtensions
{
    private delegate ValueTask AsyncMethodInvoker(object service, object?[] args);

    // Entries carry the resolver-registry generation observed before the scan that produced them,
    // mirroring the negative cache's stamp: a plain clear-on-unregister has a race — an in-flight
    // resolution that got its answer from the departing resolver can insert AFTER the clear,
    // permanently re-poisoning the name with the revoked type. A stale stamp makes the entry a
    // non-hit, so the next lookup rescans against the current resolver set.
    private static readonly ConcurrentDictionary<string, (Type Type, int Generation)> ServiceTypes = new(StringComparer.Ordinal);
    private static int _resolvedServiceTypeGeneration;

    /// <summary>
    /// Most names either positive type-resolution cache (this one, and the payload classifier's)
    /// holds. The caches are keyed by the persisted SPELLING, and a store or stream writer chooses
    /// the spelling: every Version/Culture/token/casing variant of a loaded assembly's name
    /// resolves to the same type, so without a count bound each novel variant would be a new
    /// permanent entry, before the payload or flow gate has even looked at the type. The legitimate
    /// key set is the application's own payload, service, flow and input type names, far below
    /// this.
    /// </summary>
    internal const int ResolvedTypeCacheCapacity = 1024;

    /// <summary>
    /// Stores a resolved persisted type name in one of the positive caches — the single insert
    /// policy both share. Collectible (plugin) types are never cached: a strong process-wide entry
    /// would pin the plugin's AssemblyLoadContext after unload. The type itself is asked, here and in
    /// front of every other cache of types, not its assembly: a generic type of the host closed over
    /// a type of the plugin belongs to the host's assembly and pins the plugin all the same. A full
    /// cache is CLEARED rather than frozen: a cache that merely stopped adding would let an attacker
    /// pin every legitimate name into the per-call slow path for good (positive entries only leave on
    /// a resolver unregister), while a clear lets the names in real use re-enter on their next resolve.
    /// Correctness never depends on the cache — a miss rescans. Runs only after a full scan, so
    /// the <see cref="ConcurrentDictionary{TKey, TValue}.Count"/> it reads is off every hot path.
    /// </summary>
    internal static void CacheResolvedType(
        ConcurrentDictionary<string, (Type Type, int Generation)> cache,
        string persistedName,
        Type resolved,
        int generationBeforeScan)
    {
        if (resolved.IsCollectible)
            return;

        if (cache.Count >= ResolvedTypeCacheCapacity && !cache.ContainsKey(persistedName))
            cache.Clear();

        // Indexer, not TryAdd: a stale-stamped survivor of a raced unregister must be replaced by
        // the fresh scan's answer, not shadow it.
        cache[persistedName] = (resolved, generationBeforeScan);
    }

    /// <summary>
    /// Invalidates the shared negative type-resolution cache (a new resolver or assembly may
    /// resolve cached misses). Kept as a named seam for <see cref="AsyncResponseTypeResolution"/>;
    /// the machinery lives in <see cref="UnresolvableTypeNames"/>, shared with the payload
    /// classifier's resolution path.
    /// </summary>
    internal static void InvalidateUnresolvableServiceTypes() => UnresolvableTypeNames.Invalidate();

    /// <summary>
    /// Drops resolved service types as well as the negative cache. Used when a resolver is
    /// UNREGISTERED: the negative cache holds names that failed, but the harm after a revoke is in
    /// the positive entries — a name the departing resolver already answered keeps resolving to its
    /// type, so a revoked alias still dispatches to the old service and its assembly stays
    /// reachable through the cache. Both directions of the registry change therefore clear both.
    /// </summary>
    internal static void InvalidateResolvedServiceTypes()
    {
        // Bump BEFORE clearing: the bump is what fences in-flight scans (their pre-scan stamp goes
        // stale); the clear just reclaims memory.
        Interlocked.Increment(ref _resolvedServiceTypeGeneration);
        ServiceTypes.Clear();
        UnresolvableTypeNames.Invalidate();
    }
    private static readonly ConcurrentDictionary<Type, ConversionPlan> ConversionPlans = new();
    private static readonly ConcurrentDictionary<InvocationPlanKey, InvocationPlan> InvocationPlans = new();
    private static readonly MethodInfo ToValueTaskMethod = typeof(ReflectionExtensions)
        .GetMethod(nameof(ToValueTask), BindingFlags.NonPublic | BindingFlags.Static)!;
    private static readonly MethodInfo AwaitGenericValueTaskMethod = typeof(ReflectionExtensions)
        .GetMethod(nameof(AwaitGenericValueTask), BindingFlags.NonPublic | BindingFlags.Static)!;

    /// <summary>
    /// If <paramref name="o"/> is a <see cref="JsonElement"/> (or a JSON string), deserializes it
    /// into <typeparamref name="T"/>; if it already is a <typeparamref name="T"/>, casts it;
    /// otherwise falls back to <see cref="Convert.ChangeType(object, Type)"/>.
    /// Throws if <paramref name="o"/> is null and <typeparamref name="T"/> is a non-nullable value type.
    /// </summary>
    public static T As<T>(this object? o) => (T)o.ConvertTo(typeof(T))!;

    /// <summary>
    /// Non-generic counterpart of <see cref="As{T}"/> for callers that only know the target type
    /// at runtime (e.g. classifying a payload against the type stored in the recovery state).
    /// </summary>
    public static object? ConvertTo(this object? o, Type targetType)
        => GetConversionPlan(targetType).Convert(o);

    /// <summary>
    /// Resolves the requested service from the provider and invokes the described method,
    /// converting each parameter to the method's parameter type via <see cref="ConvertTo"/>.
    /// </summary>
    public static Task InvokeAsync(this IServiceProvider provider, ReflectionInvocationDto dto)
    {
        try
        {
            // 1) Opt-in authorization — deliberately BEFORE any type resolution: the check is
            // string-based, so an unauthorized name is rejected without paying the assembly scan
            // (otherwise attacker-reachable work under the very threat model the authorizer
            // exists for). When an IAsyncResponseCallbackAuthorizer is registered, only allowed
            // (service, method) pairs may be invoked — defense-in-depth even if the recovery
            // store or worker transport is compromised. No authorizer registered ⇒ allow all. The
            // built-in flow executor gets no exemption: RecoverAsync carries an attacker-choosable
            // payload that is checkpointed into the flow ledger, so under the stated threat model it
            // must be gated like every other target. The AuthorizeCallbacks allowlist includes it by
            // default (see AsyncResponseCallbackAllowList.AllowDurableFlowExecutor); custom
            // authorizers must allow it explicitly when durable flows are enabled.
            //
            // Callers that restore propagated context around the invocation (the worker ingress,
            // the lost-subscriber dispatcher) authorize BEFORE they restore it and reach here
            // already cleared; this stays as the backstop for every other path.
            var authorizer = provider.GetService(typeof(IAsyncResponseCallbackAuthorizer)) as IAsyncResponseCallbackAuthorizer;
            ThrowIfNameNotAuthorized(authorizer, dto.ServiceInterfaceFullName, dto.MethodName);

            // 2) Load the service type by full name — a generic one only when such a service is
            // registered, because resolving its name builds a type the runtime keeps for good.
            if (IsUnregisteredGeneric(provider, dto.ServiceInterfaceFullName))
                throw NotRegistered(dto.ServiceInterfaceFullName);

            var serviceType = ResolveServiceType(dto.ServiceInterfaceFullName);

            // The name is quoted through DescribeForDiagnostics: it is store-/stream-written text
            // on its way into an exception the ingress logs at Error.
            if (serviceType == null)
                throw new CallbackTargetUnresolvableException(
                    $"Type '{AsyncResponseTypeResolution.DescribeForDiagnostics(dto.ServiceInterfaceFullName)}' not found in loaded assemblies. {NewerVersionGuidance}");

            // The type that is about to be called, under its own name (see ThrowIfNotAuthorized).
            ThrowIfTypeNotAuthorized(authorizer, serviceType, dto.ServiceInterfaceFullName, dto.MethodName);

            // 3) Resolve the service instance
            var service = provider.GetService(serviceType) ?? throw NotRegistered(dto.ServiceInterfaceFullName);

            // 4) Resolve and cache method metadata + compiled invocation delegate.
            var plan = GetInvocationPlan(serviceType, dto.MethodName, dto.Params.Length);

            // 5) Convert only the arguments that need conversion, keeping already-typed arrays hot.
            var invocationArgs = plan.ConvertArguments(dto.Params);

            // 6) Invoke through the compiled delegate and await Task/ValueTask results.
            var pending = plan.Invoke(service, invocationArgs);
            return pending.IsCompletedSuccessfully ? Task.CompletedTask : AwaitSlow(pending);
        }
        catch (Exception ex)
        {
            // Match async-method exception behavior without paying for a state machine on the hot path.
            return Task.FromException(ex);
        }
    }

    private static CallbackTargetUnresolvableException NotRegistered(string serviceInterfaceFullName)
        => new($"Service '{AsyncResponseTypeResolution.DescribeForDiagnostics(serviceInterfaceFullName)}' is not registered. {NewerVersionGuidance}");

    /// <summary>
    /// What to do when this build does not have what a message names. In the middle of a deploy the likely reason is
    /// that whoever sent it is newer.
    /// </summary>
    private const string NewerVersionGuidance =
        "If a newer version of the application has it, deploy that version to every replica that runs worker jobs or recovery callbacks before anything calls it.";

    /// <summary>
    /// Disposes the DI scope a worker job or recovery callback ran in. What that throws is logged and
    /// goes no further: the call has ended by then, and its outcome stands. Otherwise a job that has
    /// run would be reported as failed and run again on every delivery, and a call that did fail would
    /// lose its own exception to this one.
    /// </summary>
    internal static async ValueTask DisposeAfterCallAsync(this AsyncServiceScope scope, ReflectionInvocationDto call, ILogger logger)
    {
        try
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: logger, Error: ex, Call: call), static state => state.Logger.LogError(
                state.Error,
                "Disposing the DI scope of {Target}.{Method} failed. The call has ended and its outcome stands: a job that ran is not repeated. Work a service saves only when it is disposed is lost here; save it in the method instead.",
                AsyncResponseTypeResolution.DescribeForDiagnostics(state.Call.ServiceInterfaceFullName),
                DiagnosticText.EscapedExcerpt(state.Call.MethodName, 256)));
        }
    }

    /// <summary>
    /// Applies the registered callback authorizer to a persisted <c>(service, method)</c> pair.
    /// A <c>null</c> authorizer means none is registered, which allows everything — the opt-in
    /// default (see <c>AsyncResponseCallbackAuthorizationExtensions</c>).
    /// <para>
    /// The name is the message's spelling, and resolution accepts several for one type (the assembly
    /// behind it, another version in a generic argument, whatever a registered resolver answers). A
    /// rule that names the services it leaves out would miss every other spelling, so a name it
    /// accepts is resolved and the type's own full name put to it as well.
    /// </para>
    /// <para>
    /// Exposed separately from <see cref="InvokeAsync"/> so callers can run it at the point the
    /// descriptor is still just untrusted strings, before anything the descriptor's own message
    /// carries has been given effect. The worker envelope and the recovery row both ship a
    /// propagated-context carrier that gets pushed onto ambient state (principal, tenant, logging
    /// scope) for the dispatch; authorized after that restore, a message could choose the very
    /// context an authorizer consults to judge it. The name itself is judged as a string, which
    /// costs nothing and keeps an unauthorized one away from the assembly scan.
    /// </para>
    /// </summary>
    internal static void ThrowIfNotAuthorized(
        IAsyncResponseCallbackAuthorizer? authorizer,
        string serviceInterfaceFullName,
        string methodName)
    {
        if (authorizer is null)
            return;

        ThrowIfNameNotAuthorized(authorizer, serviceInterfaceFullName, methodName);

        // A generic name builds its type when it is resolved, and nobody has looked yet whether such a
        // service is registered at all. InvokeAsync does, and asks about the type then.
        if (!serviceInterfaceFullName.Contains('['))
            ThrowIfTypeNotAuthorized(authorizer, FindServiceType(serviceInterfaceFullName), serviceInterfaceFullName, methodName);
    }

    private static void ThrowIfNameNotAuthorized(
        IAsyncResponseCallbackAuthorizer? authorizer,
        string serviceInterfaceFullName,
        string methodName)
    {
        if (authorizer is null)
            return;

        // The authorizer is user code, and nothing stops a custom authorizer or an Allow predicate
        // from parsing the name (Type.GetType to check a namespace or an attribute). A name past
        // the resolution limits can overflow the stack inside that parser — an uncatchable crash on
        // every redelivery — and is unresolvable anyway, so it is refused here, before the
        // authorizer ever sees it; so is a descriptor with no name at all. Neither is quoted raw.
        if (serviceInterfaceFullName is null || methodName is null)
        {
            throw new CallbackTargetUnresolvableException(
                "Callback target names no service or no method; it is refused before authorization.");
        }

        if (!AsyncResponseTypeResolution.IsWithinResolutionLimits(serviceInterfaceFullName))
        {
            throw new CallbackTargetUnresolvableException(
                $"Callback target '{AsyncResponseTypeResolution.DescribeForDiagnostics(serviceInterfaceFullName)}' is outside the persisted " +
                "type-name limits; it is refused before authorization.");
        }

        if (!authorizer.IsAllowed(serviceInterfaceFullName, methodName))
            throw NotAuthorized(serviceInterfaceFullName, methodName);
    }

    /// <summary>
    /// Puts the type that a name resolved to before the authorizer, by the type's own full name. Not
    /// when that is the name in the message, and not when the allowlist has this very spelling on it:
    /// whoever put it there has answered already.
    /// </summary>
    private static void ThrowIfTypeNotAuthorized(
        IAsyncResponseCallbackAuthorizer? authorizer,
        Type? serviceType,
        string spelledName,
        string methodName)
    {
        if (authorizer is not null
            && serviceType?.FullName is { } fullName
            && !string.Equals(fullName, spelledName, StringComparison.Ordinal)
            && !(authorizer is AsyncResponseCallbackAllowList.AllowListAuthorizer list && list.Lists(spelledName))
            && !authorizer.IsAllowed(fullName, methodName))
        {
            throw NotAuthorized(fullName, methodName);
        }
    }

    private static CallbackTargetUnresolvableException NotAuthorized(string serviceInterfaceFullName, string methodName)
        => new(
            $"Callback target '{AsyncResponseTypeResolution.DescribeForDiagnostics(serviceInterfaceFullName)}.{DiagnosticText.EscapedExcerpt(methodName, 256)}' is not authorized by the registered " +
            $"{nameof(IAsyncResponseCallbackAuthorizer)}; add it to the allowlist (AuthorizeCallbacks) to permit it.");

    /// <summary>
    /// Whether the name is a generic type (or an array) that is no service here. Judged once: a name
    /// that has been resolved has its type already, and one that nothing resolves is known by now, too.
    /// </summary>
    private static bool IsUnregisteredGeneric(IServiceProvider provider, string? serviceInterfaceFullName)
        => serviceInterfaceFullName is not null
           && serviceInterfaceFullName.Contains('[')
           && !TryGetResolvedServiceType(serviceInterfaceFullName, out _)
           && !UnresolvableTypeNames.IsKnownMiss(serviceInterfaceFullName)
           && provider.GetService(typeof(GenericServiceRegistrations)) is GenericServiceRegistrations registrations
           && registrations.Excludes(serviceInterfaceFullName);

    private static async Task AwaitSlow(ValueTask pending)
        => await pending.ConfigureAwait(false);

    /// <summary>
    /// The one binding rule, applied at every boundary a callback crosses: the persisted
    /// <c>(service, method name, parameter count)</c> triple must select exactly one public
    /// instance method, with no by-ref parameters and no open generics. Expression-based
    /// registration calls this at conversion time (<see cref="CallbackExpressionConverter"/>), so a
    /// descriptor that could never dispatch — an overload set that shares a name and arity, which
    /// the compiler resolves happily but a name-plus-arity descriptor cannot — fails at the
    /// <c>EnqueueWorkerAsync</c>/<c>OnLostSubscriber*</c> call, in the caller's stack, instead of
    /// after publication where it burns transport retries or strands a recovery. Dispatch calls the
    /// same method, so the two can never disagree; the plan built here is the one dispatch reuses.
    /// </summary>
    /// <exception cref="CallbackTargetUnresolvableException">The descriptor does not bind to exactly one supported method.</exception>
    internal static void EnsureBindable(Type serviceType, string methodName, int parameterCount)
        => GetInvocationPlan(serviceType, methodName, parameterCount);

    /// <summary>
    /// Resolves (and caches) the compiled plan for a <c>(service type, method, arity)</c> key.
    /// Collectible (plugin) service types are planned per call: a strong Type-keyed cache entry
    /// would pin the plugin's AssemblyLoadContext after unload.
    /// </summary>
    private static InvocationPlan GetInvocationPlan(Type serviceType, string methodName, int parameterCount)
    {
        var planKey = new InvocationPlanKey(serviceType, methodName, parameterCount);
        try
        {
            return serviceType.IsCollectible
                ? CreateInvocationPlan(planKey)
                : InvocationPlans.GetOrAdd(planKey, static key => CreateInvocationPlan(key));
        }
        catch (Exception ex) when (ex is not (CallbackTargetUnresolvableException or OutOfMemoryException or FileNotFoundException or FileLoadException or BadImageFormatException))
        {
            // No code of the application has run yet: the method's signature names a type that this build lacks, and does so
            // at every try. An assembly that cannot be loaded is a fault of this process, and another replica may have it.
            throw new CallbackTargetUnresolvableException(
                $"Method '{DiagnosticText.EscapedExcerpt(methodName, 256)}' on '{serviceType.Name}' cannot be bound by this build; the inner exception says why. {NewerVersionGuidance}",
                ex);
        }
    }

    // Internal: the durable-flow executor resolves persisted flow/input type names through the
    // same default-ALC scan + custom-resolver chain as persisted callback targets.
    internal static Type? ResolveServiceType(string serviceInterfaceFullName)
    {
        var resolved = FindServiceType(serviceInterfaceFullName);
        if (resolved is null)
            AsyncResponseDiagnostics.RecordTypeResolutionFailure("service");

        return resolved;
    }

    /// <summary><see cref="ResolveServiceType"/> without the metric, for a caller that asks before the one that reports the outcome.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Persisted callback/flow targets are registered through APIs that root them: the expression-based " +
                        "registration APIs annotate TService with DynamicallyAccessedMembers, WithDurableFlow<TFlow, TInput> roots " +
                        "flows, and the DTO-based registration APIs carry RequiresUnreferencedCode. A name that still cannot be " +
                        "resolved fails closed with an actionable error and a type-resolution-failure diagnostic instead of misbehaving.")]
    private static Type? FindServiceType(string serviceInterfaceFullName, bool referencesLoaded = false)
    {
        // Before ANY cache is consulted or filled, and before the parser: a name past the limits
        // can take the process down inside Type.GetType (see IsWithinResolutionLimits), and it must
        // not become a cache key either — the caches are name-keyed and sit in front of callback
        // authorization for the payload and flow paths, so an unauthorized writer could choose how
        // many megabytes each of their entries holds. Answered as any other unresolvable name, so
        // every caller takes its drop/dead-letter route for those. A null name (a malformed
        // descriptor that reached here past the shape gates) is answered the same way instead of as
        // a NullReferenceException.
        if (serviceInterfaceFullName is null || !AsyncResponseTypeResolution.IsWithinResolutionLimits(serviceInterfaceFullName))
            return null;

        // Must precede any cache consult/populate: a miss cached without the invalidation hook
        // active could outlive a later assembly load that makes the name resolvable.
        UnresolvableTypeNames.EnsureAssemblyLoadInvalidation();

        if (TryGetResolvedServiceType(serviceInterfaceFullName, out var cached))
            return cached;

        // Fail fast on a name that already failed a full scan: without this, every delivery naming
        // an unresolvable type (a poisoned recovery row, a renamed class) re-walks every loaded
        // assembly on every attempt. Only a CURRENT-generation entry counts — a stale stamp means
        // the miss may have raced a resolver registration or assembly load, so it rescans.
        if (UnresolvableTypeNames.IsKnownMiss(serviceInterfaceFullName))
            return null;

        var generationBeforeScan = UnresolvableTypeNames.GenerationBeforeScan();
        var resolvedGenerationBeforeScan = Volatile.Read(ref _resolvedServiceTypeGeneration);

        // Loaded assemblies only — every component of the name, generic arguments included (see
        // ResolveLoaded): the wire-supplied name must never choose an assembly for the process to load.
        var resolved = AsyncResponseTypeResolution.ResolveLoaded(serviceInterfaceFullName);
        if (resolved is not null)
        {
            CacheServiceType(serviceInterfaceFullName, resolved, resolvedGenerationBeforeScan);
            return resolved;
        }

        // One more look once everything the application was compiled against is loaded, exactly as
        // ResolvePayloadType does and for the same reasons.
        if (!referencesLoaded && ReferencedAssemblies.LoadMissing(generationBeforeScan))
            return FindServiceType(serviceInterfaceFullName, referencesLoaded: true);

        // Opt-in fallback for callback targets loaded into a non-default AssemblyLoadContext (plugins).
        // A resolver RegisterAssembly installed may load an assembly a generic argument names through
        // that assembly's load context (see RegisterAssembly) — the confinement above is the default
        // scan's, not the registered resolvers'.
        var custom = AsyncResponseTypeResolution.Resolve(serviceInterfaceFullName);
        if (custom is not null)
        {
            CacheServiceType(serviceInterfaceFullName, custom, resolvedGenerationBeforeScan);
            return custom;
        }

        UnresolvableTypeNames.RecordMiss(serviceInterfaceFullName, generationBeforeScan);
        return null;
    }

    private static bool TryGetResolvedServiceType(string serviceInterfaceFullName, [NotNullWhen(true)] out Type? resolved)
    {
        var known = ServiceTypes.TryGetValue(serviceInterfaceFullName, out var cached)
            && cached.Generation == Volatile.Read(ref _resolvedServiceTypeGeneration);
        resolved = known ? cached.Type : null;
        return known;
    }

    /// <summary>
    /// Caches a resolved service type — unless its assembly is collectible: a strong process-wide
    /// cache entry would pin the plugin's AssemblyLoadContext and keep an unloaded plugin's
    /// assemblies alive until process exit. Collectible-context types stay resolve-per-call (a
    /// cold path only plugin hosts hit); the negative cache is name-keyed and unaffected. Bounded
    /// by <see cref="ResolvedTypeCacheCapacity"/> (see <see cref="CacheResolvedType"/>).
    /// </summary>
    private static void CacheServiceType(string serviceInterfaceFullName, Type resolved, int generationBeforeScan)
        => CacheResolvedType(ServiceTypes, serviceInterfaceFullName, resolved, generationBeforeScan);

    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "The service type reaching this plan was rooted at registration: expression-based registration APIs " +
                        "annotate TService with DynamicallyAccessedMembers(PublicMethods), and DTO-based registration carries " +
                        "RequiresUnreferencedCode. A method removed regardless (e.g. a job enqueued by a different, non-trimmed " +
                        "deployment) fails closed with an actionable 'no method' error.")]
    private static InvocationPlan CreateInvocationPlan(InvocationPlanKey key)
    {
        // Pick the overload by name + parameter count once, then reuse the compiled plan.
        //
        // Interfaces do NOT inherit members in reflection: Type.GetMethods on an interface returns
        // only that interface's own declarations, and FlattenHierarchy does not change it. Searching
        // the service type alone would fail every callback and worker job whose method is declared
        // on a BASE interface — code that compiles cleanly, registers cleanly, and then throws "no
        // method" on every dispatch attempt forever. So the base interfaces are searched too,
        // deduped so a `new` re-declaration in a derived interface (which hides the base member)
        // does not read as an ambiguous overload: a method is dropped when a same-signature method
        // is declared on an interface that derives from its declaring interface.
        var matching = CandidateMethods(key.ServiceType)
            .Where(m => m.Name == key.MethodName
                     && m.GetParameters().Length == key.ParameterCount)
            .DistinctBy(m => (m.DeclaringType, m.Name, string.Join(',', m.GetParameters().Select(p => p.ParameterType.FullName))))
            .ToArray();
        var candidates = matching
            .Where(m => !matching.Any(o => o != m
                && o.DeclaringType != m.DeclaringType
                && m.DeclaringType!.IsAssignableFrom(o.DeclaringType)
                && string.Join(',', o.GetParameters().Select(p => p.ParameterType.FullName))
                    == string.Join(',', m.GetParameters().Select(p => p.ParameterType.FullName))))
            .ToArray();

        if (candidates.Length == 0)
            throw new CallbackTargetUnresolvableException(
                $"No method '{DiagnosticText.EscapedExcerpt(key.MethodName, 256)}' with {key.ParameterCount} parameter(s) on '{key.ServiceType.Name}'. {NewerVersionGuidance}");

        if (candidates.Length > 1)
            throw new CallbackTargetUnresolvableException(
                $"Method '{key.MethodName}' on '{key.ServiceType.Name}' has {candidates.Length} overloads with " +
                $"{key.ParameterCount} parameter(s); persisted callbacks cannot disambiguate overloads. " +
                "Give the callback target a unique name/arity.");

        var method = candidates[0];
        var parameters = method.GetParameters();
        var converters = new ConversionPlan[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            var parameterType = parameters[i].ParameterType;
            if (parameterType.IsByRef || parameterType.IsByRefLike)
            {
                throw new CallbackTargetUnresolvableException(
                    $"Callback method '{method.Name}' on '{key.ServiceType.Name}' uses by-ref parameter '{parameters[i].Name}', which is not supported.");
            }

            converters[i] = GetConversionPlan(parameterType);
        }

        if (method.ContainsGenericParameters)
        {
            throw new CallbackTargetUnresolvableException(
                $"Callback method '{method.Name}' on '{key.ServiceType.Name}' has unbound generic parameters, which are not supported.");
        }

        // Only a Task or a ValueTask is awaited; any other return is taken for "already complete"
        // (ToValueTaskExpression). That is right for a synchronous method, whatever value it returns,
        // and wrong for one that returns its work instead of doing it.
        if (ReturnsItsWork(method.ReturnType))
        {
            throw new CallbackTargetUnresolvableException(
                $"Callback method '{method.Name}' on '{key.ServiceType.Name}' returns '{method.ReturnType.Name}', which the dispatcher neither enumerates nor awaits: " +
                "the job or callback would count as executed although its work was never done. Return Task or ValueTask instead.");
        }

        // Two shapes only the implementation gives away. The body of an `async void` method is still
        // running at the first await when the invoker returns, so the worker job is acknowledged, the
        // DI scope disposed, and any later exception lost to the thread pool. The body of an iterator
        // has not even started by then. A concrete (class-typed) service exposes the implementation
        // here, so it is rejected at plan time; an interface hides it behind the DI resolution, so
        // the plan carries the interface method and checks the resolved implementation on invoke.
        MethodInfo? methodToVerify = null;
        if (method.ReturnType == typeof(void) || CanBeAnIterator(method.ReturnType))
        {
            if (!key.ServiceType.IsInterface)
                ThrowIfLeavesItsWork(method, key.ServiceType);
            methodToVerify = method;
        }

        return new InvocationPlan(converters, CreateInvoker(method, parameters), methodToVerify);
    }

    /// <summary>
    /// Whether what a method returns is its work: an async sequence, whose body starts when somebody
    /// enumerates it, or an awaitable that is neither a <see cref="Task"/> nor a <see cref="ValueTask"/>
    /// (a client library's call object).
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "Only looks for what makes the type awaitable or an async sequence. Where the trimmer removed that, nothing in the app " +
                        "uses the type so, and the check answers as if it were an ordinary return value, as it is treated without the check.")]
    private static bool ReturnsItsWork(Type returnType)
    {
        if (returnType == typeof(void)
            || returnType == typeof(ValueTask)
            || typeof(Task).IsAssignableFrom(returnType)
            || IsConstructedFrom(returnType, typeof(ValueTask<>)))
        {
            return false;
        }

        return IsAsyncSequence(returnType)
            || returnType.GetInterfaces().Any(IsAsyncSequence)
            || returnType.GetMethod(nameof(Task.GetAwaiter), BindingFlags.Instance | BindingFlags.Public, Type.EmptyTypes) is not null;
    }

    private static bool IsAsyncSequence(Type type)
        => IsConstructedFrom(type, typeof(IAsyncEnumerable<>)) || IsConstructedFrom(type, typeof(IAsyncEnumerator<>));

    private static bool IsConstructedFrom(Type type, Type definition)
        => type.IsGenericType && type.GetGenericTypeDefinition() == definition;

    /// <summary>
    /// Whether a method with this return type can be written with <c>yield return</c>. It need not be:
    /// one that fills a list and returns it has done its work, so only the implementation can tell.
    /// </summary>
    private static bool CanBeAnIterator(Type returnType)
        => returnType == typeof(IEnumerable)
           || returnType == typeof(IEnumerator)
           || IsConstructedFrom(returnType, typeof(IEnumerable<>))
           || IsConstructedFrom(returnType, typeof(IEnumerator<>));

    /// <summary>
    /// Implementations already verified to do their work before they return, for a given interface
    /// method, keyed by the concrete service type. Collectible (plugin) types are never cached — a
    /// Type key would pin their AssemblyLoadContext — and are re-checked per call, the plugin-host
    /// cold path.
    /// </summary>
    private static readonly ConcurrentDictionary<(Type Implementation, MethodInfo Method), bool> VerifiedImplementations = new();

    /// <summary>
    /// Rejects an <c>async void</c> or iterator implementation of a callback target before it is
    /// invoked. The C# compiler marks every <c>async</c> method with
    /// <see cref="AsyncStateMachineAttribute"/>; a <c>void</c> return with that marker is the one
    /// shape a caller can neither await nor observe faults from. A method written with <c>yield</c>
    /// carries <see cref="IteratorStateMachineAttribute"/>. Where the interface map is unavailable
    /// (a runtime without it), the check fails open and the implementation is called unverified.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2072",
        Justification = "GetInterfaceMap is asked for the callback method's own declaring interface, which the registration " +
                        "already rooted (DynamicallyAccessedMembers(PublicMethods) on TService); no member beyond the ones the " +
                        "invocation itself needs is required, and an unavailable map fails open to the pre-existing behavior.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "The implementation type is the DI-resolved service for an interface rooted at registration " +
                        "(DynamicallyAccessedMembers(PublicMethods|Interfaces) on TService, or WithDurableFlow's static route); " +
                        "the interface map needs only the members the invocation itself already requires. If the runtime cannot " +
                        "produce the map the check fails open — the pre-existing behavior — never closed.")]
    private static void EnsureDoesItsWork(object service, MethodInfo method)
    {
        var implementationType = service.GetType();
        if (VerifiedImplementations.ContainsKey((implementationType, method)))
            return;

        MethodInfo? implementation = null;
        try
        {
            var declaringType = method.DeclaringType!;
            if (declaringType.IsInterface)
            {
                if (declaringType.IsAssignableFrom(implementationType))
                {
                    var map = implementationType.GetInterfaceMap(declaringType);
                    var index = Array.IndexOf(map.InterfaceMethods, method);
                    if (index >= 0)
                        implementation = map.TargetMethods[index];
                }
            }
            else
            {
                // Class-typed service: the plan already rejected the declared method; a derived
                // registration may override it, so look the override up on the resolved type.
                implementation = implementationType.GetMethod(
                    method.Name,
                    BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                    binder: null,
                    method.GetParameters().Select(p => p.ParameterType).ToArray(),
                    modifiers: null);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // No map on this runtime, or a shape it cannot answer for: fail open. Whether the method can run shows when it is
            // called, and this check must not end a call with an exception that reads like one of the method's own.
            implementation = null;
        }

        if (implementation is not null)
            ThrowIfLeavesItsWork(implementation, implementationType);

        if (!implementationType.IsCollectible && !method.IsCollectible)
            VerifiedImplementations.TryAdd((implementationType, method), true);
    }

    private static void ThrowIfLeavesItsWork(MethodInfo implementation, Type implementationType)
    {
        if (implementation.IsDefined(typeof(IteratorStateMachineAttribute), inherit: false))
        {
            throw new CallbackTargetUnresolvableException(
                $"'{implementationType.FullName}.{implementation.Name}' is an iterator method (yield return). Its body runs only while somebody enumerates the result, and " +
                "the dispatcher does not: the worker job or recovery callback would count as executed without having run. Do the work in the method " +
                "and return Task, ValueTask, void or a finished collection instead.");
        }

        if (implementation.ReturnType != typeof(void) || !implementation.IsDefined(typeof(AsyncStateMachineAttribute), inherit: false))
            return;

        throw new CallbackTargetUnresolvableException(
            $"'{implementationType.FullName}.{implementation.Name}' is an async void method. The dispatcher cannot await it: the worker job or " +
            "recovery callback would be acknowledged, and its DI scope disposed, while the body is still running at its first await, and any " +
            "later exception would escape to the thread pool. Return Task or ValueTask instead (a synchronous void method is fine).");
    }

    /// <summary>
    /// Shared justification: the caller already carries the trimming contract — expression-based
    /// registration annotates TService with DynamicallyAccessedMembers(PublicMethods) and
    /// DTO-based registration carries RequiresUnreferencedCode. A base-interface method trimmed
    /// away fails closed with the same actionable "no method" error a missing method gives.
    /// Deliberately NOT an iterator: a suppression cannot reach a compiler-generated MoveNext.
    /// </summary>
    private const string TrimmingJustification =
        "The caller carries the trimming contract (DynamicallyAccessedMembers on TService, or RequiresUnreferencedCode " +
        "for DTO-based registration); a trimmed-away base-interface method fails closed with the same 'no method' error.";

    /// <summary>
    /// The service type's own public instance methods plus, for an interface, those of every base
    /// interface — the members a caller can legally invoke through it, which is what a persisted
    /// callback names.
    /// </summary>
    [UnconditionalSuppressMessage(
        "Trimming",
        "IL2070:UnrecognizedReflectionPattern",
        Justification = TrimmingJustification)]
    [UnconditionalSuppressMessage("Trimming", "IL2075:UnrecognizedReflectionPattern", Justification = TrimmingJustification)]
    private static List<MethodInfo> CandidateMethods(Type serviceType)
    {
        var candidates = new List<MethodInfo>();
        foreach (var method in serviceType.GetMethods(BindingFlags.Instance | BindingFlags.Public))
        {
            if (IsCallbackCandidate(method))
                candidates.Add(method);
        }

        if (!serviceType.IsInterface)
            return candidates;

        foreach (var baseInterface in serviceType.GetInterfaces())
        {
            foreach (var method in baseInterface.GetMethods(BindingFlags.Instance | BindingFlags.Public))
            {
                if (IsCallbackCandidate(method))
                    candidates.Add(method);
            }
        }

        return candidates;
    }

    /// <summary>
    /// Callback targets are ordinary methods. Property and event accessors and operators are
    /// <see cref="MethodBase.IsSpecialName"/>, and <see cref="object"/>'s members are never a
    /// callback. Without this filter a type-level <c>Allow&lt;T&gt;()</c> on the callback allowlist
    /// would also authorize every property SETTER (and <c>GetHashCode</c>/<c>ToString</c>): a
    /// worker-transport writer could aim <c>set_ApiKey</c> at a DI singleton and change
    /// process-wide state. The plan accepts <c>void</c> returns, so nothing downstream would catch
    /// it.
    /// <para>
    /// Disposal is excluded on the same grounds: the members of <see cref="IDisposable"/> and
    /// <see cref="IAsyncDisposable"/>, and any parameterless <c>Dispose</c>/<c>DisposeAsync</c>
    /// (the dispose pattern's names, which a class or a derived interface re-declares). A
    /// type-level allowance of an interface deriving from <see cref="IDisposable"/> would authorize
    /// <c>Dispose</c> through the base-interface search, and a job or recovery row naming it would
    /// dispose the DI singleton behind it, failing every later caller until a restart. Kept to the
    /// dispose contract rather than every framework-declared member: a user interface may
    /// legitimately derive its callback from a framework one (<c>IProgress&lt;T&gt;.Report</c>,
    /// <c>IObserver&lt;T&gt;.OnNext</c>), and a type allowance is still the type's whole public
    /// surface otherwise — allow narrow interfaces.
    /// </para>
    /// </summary>
    private static bool IsCallbackCandidate(MethodInfo method)
        => !method.IsSpecialName
           && method.DeclaringType != typeof(object)
           && !IsDisposal(method);

    private static bool IsDisposal(MethodInfo method)
        => method.DeclaringType == typeof(IDisposable)
           || method.DeclaringType == typeof(IAsyncDisposable)
           || (method.Name is nameof(IDisposable.Dispose) or nameof(IAsyncDisposable.DisposeAsync)
               && method.GetParameters().Length == 0);

    private static AsyncMethodInvoker CreateInvoker(MethodInfo method, ParameterInfo[] parameters)
    {
        var service = Expression.Parameter(typeof(object), "service");
        var args = Expression.Parameter(typeof(object?[]), "args");
        var instance = Expression.Convert(service, method.DeclaringType!);
        var callArgs = new Expression[parameters.Length];

        for (var i = 0; i < parameters.Length; i++)
        {
            var arg = Expression.ArrayIndex(args, Expression.Constant(i));
            callArgs[i] = Expression.Convert(arg, parameters[i].ParameterType);
        }

        var call = Expression.Call(instance, method, callArgs);
        var body = ToValueTaskExpression(call, method.ReturnType);
        return Expression.Lambda<AsyncMethodInvoker>(body, service, args).Compile();
    }

    [UnconditionalSuppressMessage("Trimming", "IL2060",
        Justification = "AwaitGenericValueTask<T> is instantiated over the callback method's ValueTask<T> result type. The " +
                        "callback method itself was rooted at registration, and for reference-type results shared generic code " +
                        "always exists. Value-type results over a method never instantiated statically fail closed at dispatch " +
                        "with a clear exception rather than silently misroute.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Same contract: reference-type ValueTask<T> results use shared generic code under Native AOT; the " +
                        "exotic value-type case throws an actionable error at dispatch.")]
    private static Expression ToValueTaskExpression(MethodCallExpression call, Type returnType)
    {
        if (returnType == typeof(void))
            return Expression.Block(call, Expression.Default(typeof(ValueTask)));

        if (typeof(Task).IsAssignableFrom(returnType))
            return Expression.Call(ToValueTaskMethod, Expression.Convert(call, typeof(Task)));

        if (returnType == typeof(ValueTask))
            return call;

        if (returnType.IsGenericType && returnType.GetGenericTypeDefinition() == typeof(ValueTask<>))
            return Expression.Call(AwaitGenericValueTaskMethod.MakeGenericMethod(returnType.GetGenericArguments()[0]), call);

        return Expression.Block(call, Expression.Default(typeof(ValueTask)));
    }

    private static ValueTask ToValueTask(Task? task)
        => task is null ? default : new ValueTask(task);

    private static async ValueTask AwaitGenericValueTask<T>(ValueTask<T> task)
        => await task.ConfigureAwait(false);

    private static ConversionPlan GetConversionPlan(Type targetType)
    {
        // Collectible (plugin) target types are planned per call: a strong Type-keyed cache entry
        // would pin the plugin's AssemblyLoadContext after unload. Cold path — only plugin hosts
        // resolve conversions for collectible types, and only on recovery/callback traffic.
        ArgumentNullException.ThrowIfNull(targetType);

        if (targetType.IsCollectible)
            return new ConversionPlan(targetType);

        return ConversionPlans.GetOrAdd(targetType, static type => new ConversionPlan(type));
    }

    /// <summary>
    /// Given a callback template whose <c>Params</c> are <see cref="CallbackParam"/>s, produces a
    /// <see cref="ReflectionInvocationDto"/> whose <c>Params</c> are the real objects
    /// (payload, exception, correlation id, or literal values).
    /// </summary>
    /// <exception cref="CallbackTargetUnresolvableException">
    /// The persisted descriptor is malformed (see <see cref="ReflectionCallDtoGuard"/>). Its members are
    /// <c>required</c>, which enforces presence on the wire, not non-null: a registration-time DTO, a
    /// foreign producer or a store writer can persist <c>"Params": null</c>, a null entry, or a null name.
    /// The plain <see cref="ArgumentNullException"/> / <see cref="NullReferenceException"/> those would end
    /// in reads as TRANSIENT to the dispatcher, and the response would be redelivered forever.
    /// </exception>
    public static ReflectionInvocationDto ResolveCallback(
        ReflectionCallDto template,
        object? payload,
        Exception? exception,
        string? correlationId)
    {
        if (ReflectionCallDtoGuard.FindDefect(template) is { } defect)
            throw new CallbackTargetUnresolvableException($"The persisted callback descriptor is malformed: {defect}.");

        // Where an exception has come without a payload, a parameter for the payload gets the default of its type.
        if (exception is not null)
            payload ??= NoPayload;

        var args = template.Params
            .Select(p => p.Placeholder switch
            {
                PlaceholderType.Payload => payload,
                PlaceholderType.Exception => exception,
                PlaceholderType.CorrelationId => correlationId,
                _ => p.Value
            })
            .ToArray();

        return new ReflectionInvocationDto
        {
            ServiceInterfaceFullName = template.ServiceInterfaceFullName,
            MethodName = template.MethodName,
            Params = args
        };
    }

    /// <summary>
    /// Stands for the payload that did not come, until the parameter's type is known. A stored <c>null</c> is another
    /// matter: for a number, say, no build can pass it.
    /// </summary>
    private static readonly object NoPayload = new();

    [UnconditionalSuppressMessage("Trimming", "IL2067",
        Justification = "The default of a value type needs no constructor, and the type is that of a parameter of the method that is about to be called.")]
    private static object DefaultOf(Type valueType) => RuntimeHelpers.GetUninitializedObject(valueType);

    private readonly record struct InvocationPlanKey(Type ServiceType, string MethodName, int ParameterCount);

    private sealed class InvocationPlan(ConversionPlan[] converters, AsyncMethodInvoker invoker, MethodInfo? methodToVerify)
    {
        /// <summary>
        /// Converts each argument to its parameter's type. A conversion failure is a WIRING fault,
        /// raised as <see cref="CallbackTargetUnresolvableException"/> with the original as its
        /// inner exception: the same persisted argument (or the same unmaterializable payload)
        /// fails identically on every attempt. Classified as transient, it would run the retry
        /// ladder and then have the message redelivered forever — e.g. a failure callback taking
        /// the typed payload, handed a response that could not be materialized as that type. The
        /// value is never quoted; the inner exception is body-free by the JSON reader's contract.
        /// </summary>
        public object?[] ConvertArguments(object?[] args)
        {
            object?[]? converted = null;

            for (var i = 0; i < converters.Length; i++)
            {
                var raw = args[i];
                object? value;
                try
                {
                    value = converters[i].Convert(raw);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException) // the next try may have the memory
                {
                    throw new CallbackTargetUnresolvableException(
                        $"Argument {i} no longer binds to its parameter type '{converters[i].TargetType.Name}'; the persisted value cannot be converted.",
                        ex);
                }

                if (!ReferenceEquals(value, raw))
                {
                    converted ??= CopyPrefix(args, i);
                    converted[i] = value;
                }
                else if (converted is not null)
                {
                    converted[i] = raw;
                }
            }

            return converted ?? args;
        }

        /// <summary>Invokes the reflected operation.</summary>
        public ValueTask Invoke(object service, object?[] args)
        {
            // Only plans whose return says nothing about the implementation pay for the check;
            // Task/ValueTask targets are awaited for real and need none.
            if (methodToVerify is not null)
                EnsureDoesItsWork(service, methodToVerify);

            return invoker(service, args);
        }

        private static object?[] CopyPrefix(object?[] args, int length)
        {
            var copy = new object?[args.Length];
            Array.Copy(args, copy, length);
            return copy;
        }
    }

    private sealed class ConversionPlan(Type targetType)
    {
        /// <summary>The parameter type this plan converts to.</summary>
        public Type TargetType => targetType;

        private readonly Type? _underlyingType = Nullable.GetUnderlyingType(targetType);
        private readonly Type _conversionType = Nullable.GetUnderlyingType(targetType) ?? targetType;
        private readonly bool _isNonNullableValueType = targetType.IsValueType && Nullable.GetUnderlyingType(targetType) is null;
        private readonly bool _isString = targetType == typeof(string);

        /// <summary>Converts the supplied value.</summary>
        public object? Convert(object? value)
        {
            // Before anything else: a parameter of type object would take the stand-in itself.
            if (ReferenceEquals(value, NoPayload))
                return _isNonNullableValueType ? DefaultOf(targetType) : null;

            // Handle JSON payloads (contract metadata resolved through the AOT-safe chain; loose
            // case-insensitive matching). Through JsonSafety, not the raw serializer: this is the
            // reader pass that walks the payload's own property names and dictionary keys into the
            // parameter type, and a raw JsonException quotes them ("Path: $.<key>") — the worker
            // ingress logs the exception that escapes here, so the payload must not be in it
            // (docs/security.md: the library never logs a message body).
            if (value is JsonElement je)
            {
                return JsonSafety.SafeDeserialize(je, targetType, AsyncResponseJson.CaseInsensitive);
            }

            // Already the correct CLR type (a boxed value also satisfies its nullable counterpart).
            // This must precede the JSON-in-a-string fallback: values that crossed a serialization
            // boundary arrive as JsonElement (see AsyncResponseJsonContext), so a raw string here
            // is a LIVE in-memory value (a literal captured by the callback expression, or the
            // CorrelationId placeholder) — JSON-parsing it into an object-typed parameter would
            // throw on any plain string like "ORD-42".
            if (targetType.IsInstanceOfType(value) || (_underlyingType?.IsInstanceOfType(value) ?? false))
            {
                return value;
            }

            // JSON in a string (a target the string cannot satisfy directly); same body-free
            // failure contract as the element branch above.
            if (value is string s && !_isString)
            {
                return JsonSafety.SafeDeserialize(s, targetType, AsyncResponseJson.CaseInsensitive);
            }

            // Null handling
            if (value is null)
            {
                // The target being a non-nullable value type cannot represent null.
                if (_isNonNullableValueType)
                {
                    throw new InvalidCastException($"Cannot convert null to non-nullable type {targetType}.");
                }

                return null;
            }

            // Fallback for primitives
            return System.Convert.ChangeType(value, _conversionType);
        }
    }
}
