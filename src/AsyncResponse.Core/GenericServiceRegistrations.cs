using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace AsyncResponse;

/// <summary>
/// The generic types the application has registered as services, openly or closed over something.
/// <para>
/// A worker job or a recovery registration names its service as text, and the name of a generic service
/// is an instruction to build a type, which the runtime then keeps for the life of the process. So
/// whoever can write the worker stream or the recovery store could make it grow with every message, by
/// naming one instantiation of some loaded generic type after the other. The container is no help: it
/// answers "no service" about an open definition, and about a closed type only once that is built. The
/// registrations say it without building anything.
/// </para>
/// </summary>
internal sealed class GenericServiceRegistrations
{
    /// <summary>The assembly of the container that knows what is in the service collection and nothing else.</summary>
    private const string DefaultContainer = "Microsoft.Extensions.DependencyInjection";

    private readonly Lazy<HashSet<Type>>? _definitions;

    // Verdicts are final (a loaded definition stays loaded, the registrations are complete), and
    // finding a definition walks every loaded assembly. Bounded, cleared when full, like the caches of
    // resolved names.
    private readonly ConcurrentDictionary<string, byte> _excluded = new(StringComparer.Ordinal);

    public GenericServiceRegistrations(IServiceCollection services, IServiceProvider provider)
    {
        // An absence proves something only where the collection is all there is. Another container may
        // have registrations of its own, and a module's collection that was copied into the
        // application's does not have the application's: neither is judged. A host's own collection is
        // known by the host's services in it; without a host nothing tells it from a module's.
        if (provider.GetType().Assembly.GetName().Name != DefaultContainer
            || provider.GetService(typeof(IHostApplicationLifetime)) is null
            || !services.Any(static descriptor => descriptor.ServiceType == typeof(IHostApplicationLifetime)))
        {
            return;
        }

        // Read at the first generic name, when the collection is final.
        _definitions = new(
            () => services
                .Where(static descriptor => descriptor.ServiceType.IsGenericType)
                .Select(static descriptor => descriptor.ServiceType.GetGenericTypeDefinition())
                .ToHashSet(),
            LazyThreadSafetyMode.PublicationOnly);
    }

    /// <summary>
    /// Whether <paramref name="serviceName"/> spells a type that cannot be a service here: a generic one
    /// whose loaded definition nobody registered, or an array. <c>false</c> for every name this cannot
    /// judge, which is then resolved like any other. The arguments of a registered definition are not judged.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "The definition of a registered service is statically referenced by its registration; one the trimmer " +
                        "removed reads as not loaded, which leaves the name to the resolver.")]
    public bool Excludes(string serviceName)
    {
        if (_definitions is null || !AsyncResponseTypeResolution.IsWithinResolutionLimits(serviceName))
            return false;
        if (_excluded.ContainsKey(serviceName))
            return true;

        if (AsyncResponseTypeResolution.TryGetGenericDefinitionName(serviceName, out var definitionName)
            && (definitionName is null
                || AsyncResponseTypeResolution.ResolveLoaded(definitionName) is not { } definition
                || _definitions.Value.Contains(definition)))
        {
            return false;
        }

        if (_excluded.Count >= ReflectionExtensions.ResolvedTypeCacheCapacity)
            _excluded.Clear();
        _excluded.TryAdd(serviceName, 0);
        return true;
    }
}
