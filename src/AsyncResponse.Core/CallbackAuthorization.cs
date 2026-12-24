using AsyncResponse;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Builds an allowlist of callback targets for <see cref="IAsyncResponseCallbackAuthorizer"/>.
/// Configure it once, at the type level — no per-method attributes. A target is allowed when its
/// service type is allowed, or when any registered predicate accepts the <c>(type, method)</c> pair.
/// </summary>
public sealed class AsyncResponseCallbackAllowList
{
    private readonly HashSet<string> _allowedTypes = new(StringComparer.Ordinal);
    private readonly List<Func<string, string, bool>> _predicates = [];

    /// <summary>
    /// Whether the built-in <see cref="IDurableFlowExecutor"/> is allowed as a callback target.
    /// Defaults to <c>true</c>: durable flows persist its methods as their start/resume/recover/fail
    /// targets, and rejecting them would break flow starts and recovery. Note the security trade-off —
    /// an attacker with write access to the recovery store or worker transport can then invoke
    /// flow-executor methods (bounded to waking and failing flows by id, checkpointing a payload into a
    /// flow's ledger, and starting a new run of a flow with a chosen input; see docs/security.md).
    /// Hosts that do not use durable flows, or that accept re-registering the executor themselves, can
    /// set this to <c>false</c>.
    /// </summary>
    public bool AllowDurableFlowExecutor { get; set; } = true;

    /// <summary>Allows every callback method on the given service type.</summary>
    public AsyncResponseCallbackAllowList Allow(Type serviceType)
    {
        ArgumentNullException.ThrowIfNull(serviceType);
        if (serviceType.FullName is { } name)
            _allowedTypes.Add(name);
        return this;
    }

    /// <summary>Allows every callback method on the given service type.</summary>
    public AsyncResponseCallbackAllowList Allow<TService>() => Allow(typeof(TService));

    /// <summary>Allows a callback by its persisted service full name (for types not referenceable at config time).</summary>
    public AsyncResponseCallbackAllowList Allow(string serviceInterfaceFullName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceInterfaceFullName);
        _allowedTypes.Add(serviceInterfaceFullName);
        return this;
    }

    /// <summary>
    /// Allows callbacks matching a custom predicate over the <c>(serviceFullName, methodName)</c> pair.
    /// <para>
    /// A message may spell the service another way than its full name: with the assembly behind it, or
    /// by an old name that one of your resolvers answers. The predicate is then asked twice, about the
    /// name in the message and about the full name of the type it resolves to, and has to accept both.
    /// So a service it leaves out is left out however it is spelled.
    /// </para>
    /// </summary>
    public AsyncResponseCallbackAllowList Allow(Func<string, string, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        _predicates.Add(predicate);
        return this;
    }

    internal IAsyncResponseCallbackAuthorizer Build()
    {
        // Materialized at build time (not special-cased in IsAllowed) so the executor shows up in
        // the same allowlist mechanism as every other target and stays overridable by config.
        if (AllowDurableFlowExecutor && typeof(IDurableFlowExecutor).FullName is { } executorName)
            _allowedTypes.Add(executorName);

        // Compared by type identity (TypeNameIdentity), as resolution matches them. Compared as
        // text, an allowlisted closed generic would be refused when it was persisted by a build
        // whose argument assembly had another version or key: a recovery row written before the
        // deploy that bumped or re-signed it. The configured spelling is kept next to its normal
        // form so the common exact match (a descriptor persisted by this very build) is one lookup,
        // without normalizing the name on every check; an exact match always implies a normalized
        // one, so the extra entries admit nothing new.
        var allowed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in _allowedTypes)
        {
            allowed.Add(name);
            allowed.Add(TypeNameIdentity.Normalize(name)!);
        }

        return new AllowListAuthorizer(allowed, _predicates);
    }

    internal sealed class AllowListAuthorizer(HashSet<string> allowedTypes, List<Func<string, string, bool>> predicates)
        : IAsyncResponseCallbackAuthorizer
    {
        /// <summary>
        /// Whether this very name was allowed, as a type or by its name. That settles it: only what a
        /// predicate accepts is asked about again under the resolved type's own name.
        /// </summary>
        internal bool Lists(string serviceInterfaceFullName)
            // Verbatim first, then normalized like the allowlist (Build); a name outside the
            // persisted type-name limits is left untouched and must match verbatim.
            => allowedTypes.Contains(serviceInterfaceFullName)
                || allowedTypes.Contains(TypeNameIdentity.Normalize(serviceInterfaceFullName)!);

        /// <summary>Runs the IsAllowed operation.</summary>
        public bool IsAllowed(string serviceInterfaceFullName, string methodName)
        {
            if (Lists(serviceInterfaceFullName))
                return true;

            foreach (var predicate in predicates)
            {
                if (predicate(serviceInterfaceFullName, methodName))
                    return true;
            }

            return false;
        }
    }
}

/// <summary>
/// Opt-in registration for callback authorization. By default no authorizer is registered and any
/// DI-registered service method may be a callback target — calling one of these methods is the only
/// thing that turns on authorization.
/// </summary>
public static class AsyncResponseCallbackAuthorizationExtensions
{
    /// <summary>Registers an allowlist authorizer configured by <paramref name="configure"/>.</summary>
    public static AsyncResponseRegistrationBuilder AuthorizeCallbacks(
        this AsyncResponseRegistrationBuilder builder,
        Action<AsyncResponseCallbackAllowList> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var allowList = new AsyncResponseCallbackAllowList();
        configure(allowList);
        builder.Services.AddSingleton(allowList.Build());
        return builder;
    }

    /// <summary>
    /// Registers a custom <see cref="IAsyncResponseCallbackAuthorizer"/>. Unlike the allowlist
    /// overload, nothing is allowed implicitly: when durable flows are enabled the authorizer must
    /// allow <see cref="IDurableFlowExecutor"/>, whose methods are persisted as every flow's
    /// resume/recover/fail targets — rejecting them breaks flow recovery.
    /// </summary>
    public static AsyncResponseRegistrationBuilder AuthorizeCallbacks(
        this AsyncResponseRegistrationBuilder builder,
        IAsyncResponseCallbackAuthorizer authorizer)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(authorizer);
        builder.Services.AddSingleton(authorizer);
        return builder;
    }
}
