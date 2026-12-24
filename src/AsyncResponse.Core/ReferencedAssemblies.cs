using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;

namespace AsyncResponse;

/// <summary>
/// Loads the assemblies the application was compiled against and has not loaded yet, so that a
/// type name persisted before a restart resolves in the process that comes after it.
/// <para>
/// .NET loads an assembly when code that uses it first runs. Registering a callback service does
/// not do that for the payload type its methods take, so a process that has just started — exactly
/// when lost-subscriber recovery does its work — would not know the payload type of the waits it
/// has to recover, and a successful response would take the failure route.
/// </para>
/// <para>
/// A persisted name never chooses what is loaded. The assemblies come from the reference tables of
/// the ones in the default load context, followed transitively, so the set was fixed when the
/// application was built and is the same whatever name missed. Assemblies in any other load
/// context (plugins, unloadable ones) are not walked, and the framework's own are skipped.
/// </para>
/// </summary>
internal static class ReferencedAssemblies
{
    private static readonly object Gate = new();

    // Both only ever grow, up to what the process loads and the application references. Assemblies
    // of the default context are never unloaded, so holding them pins nothing.
    private static readonly HashSet<Assembly> Seen = [];
    private static readonly HashSet<string> Attempted = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Loads what is missing. <c>true</c> when the set of loaded assemblies (or of registered
    /// resolvers) has changed since <paramref name="generationBeforeScan"/> was read, so a scan
    /// made after that read is worth repeating. An assembly is walked once: a later call looks
    /// only at what was loaded since, and usually finds nothing to do.
    /// </summary>
    internal static bool LoadMissing(int generationBeforeScan)
    {
        // Ahead-of-time compiled code has every assembly it can use in the executable already.
        if (!RuntimeFeature.IsDynamicCodeSupported)
            return false;

        // One walker at a time, and the others wait for it: what it is loading may be the very
        // assembly their name needs.
        lock (Gate)
        {
            Walk();
        }

        return UnresolvableTypeNames.GenerationBeforeScan() != generationBeforeScan;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Only looks for assemblies that are still there: a reference the trimmer removed is one whose types " +
                        "it removed as well, so the walk loads less and the name stays unresolved, as it does without the walk.")]
    private static void Walk()
    {
        var pending = new Queue<Assembly>();
        foreach (var loaded in AssemblyLoadContext.Default.Assemblies)
            Add(loaded);

        while (pending.TryDequeue(out var assembly))
        {
            AssemblyName[] references;
            try
            {
                references = assembly.GetReferencedAssemblies();
            }
            catch (Exception)
            {
                // A reference table the runtime cannot read: there is nothing to follow from here.
                continue;
            }

            foreach (var reference in references)
            {
                if (!IsFramework(reference.Name) && Attempted.Add(reference.FullName) && TryLoad(reference) is { } loaded)
                    Add(loaded);
            }
        }

        void Add(Assembly assembly)
        {
            if (!assembly.IsDynamic && Seen.Add(assembly) && !IsFramework(assembly.GetName().Name))
                pending.Enqueue(assembly);
        }
    }

    private static Assembly? TryLoad(AssemblyName reference)
    {
        try
        {
            // The application's own Resolving handler may answer from another load context.
            var assembly = AssemblyLoadContext.Default.LoadFromAssemblyName(reference);
            return AssemblyLoadContext.GetLoadContext(assembly) == AssemblyLoadContext.Default ? assembly : null;
        }
        catch (Exception)
        {
            // Not deployed, or built for another platform. Code that really uses it reports that
            // where it uses it; here it only means there is nothing to look in.
            return null;
        }
    }

    /// <summary>
    /// Whether an assembly name belongs to the platform. Those hold no payload type or callback
    /// service of an application, and following them would load most of the shared framework.
    /// </summary>
    private static bool IsFramework(string? name)
        => name is null or "System" or "mscorlib" or "netstandard" or "WindowsBase"
           || name.StartsWith("System.", StringComparison.OrdinalIgnoreCase)
           || name.StartsWith("Microsoft.", StringComparison.OrdinalIgnoreCase);
}
