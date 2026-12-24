using System.Diagnostics.CodeAnalysis;
using System.Reflection;

namespace AsyncResponse;

/// <summary>
/// The flow class, its input type and the <see cref="IDurableFlow{TInput}"/> between them, found by the two
/// names in a ledger: the way an execution finds a flow that no <see cref="DurableFlowRegistration"/> covers.
/// <para>
/// Whoever can write to the flow store or the worker stream chooses those names, and a name can spell any
/// generic type out of the loaded ones, which the runtime then builds and keeps for the life of the process.
/// So a name is judged by its open definition first. A flow class must come from a definition that is a flow. The
/// input type is taken from the contracts the class declares; a name that matches none of them, which is what a
/// derived input leaves, is resolved only when its definition could be passed for one.
/// </para>
/// </summary>
/// <param name="FlowType">The flow class.</param>
/// <param name="InputType">The input type the run was started with.</param>
/// <param name="Contract">The flow contract to call the class through.</param>
internal sealed record ReflectedFlowContract(Type FlowType, Type InputType, Type Contract)
{
    // Looked up by name on the definition itself, which a trimmer can follow. It keeps the method there, and so on
    // every contract built from the definition.
    private static readonly MethodInfo ExecuteDefinition = typeof(IDurableFlow<>).GetMethod(nameof(IDurableFlow<object>.ExecuteAsync))!;

    /// <summary>The method of <see cref="Contract"/> that runs the flow.</summary>
    public MethodInfo Execute => (MethodInfo)Contract.GetMemberWithSameMetadataDefinitionAs(ExecuteDefinition);

    /// <summary>What an array name is judged by: every array has the interfaces of this one.</summary>
    private static readonly Type AnyArray = typeof(object[]);

    /// <summary>What to do about a flow that cannot be found by its name.</summary>
    internal const string Guidance =
        "If a newer version of the application has the flow, deploy it to every replica that reads this worker queue " +
        "before anything starts the flow. In a trimmed or Native AOT app, register the flow with WithDurableFlow<TFlow, TInput>(): a class that is only " +
        "named in a ledger may have been trimmed away. For plugin/collectible-assembly scenarios register a resolver via " +
        nameof(AsyncResponseTypeResolution) + "." + nameof(AsyncResponseTypeResolution.RegisterAssembly) + ".";

    /// <exception cref="InvalidOperationException">The names lead to no flow, or to one that does not take the input.</exception>
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "MakeGenericType is reached only for an input type derived from one the flow class declares; an " +
                        "instantiation missing under Native AOT fails closed there. Registered flows never get here.")]
    public static ReflectedFlowContract Resolve(string? flowTypeName, string? inputTypeName)
    {
        ThrowIfMissing(flowTypeName, "flow");
        var definition = DefinitionNamedBy(flowTypeName);
        if (definition is not null && ContractsOf(definition).Count == 0)
            throw Mismatch(flowTypeName, inputTypeName, Guidance);

        // The names are store data: rendered through the diagnostics helper, so that one nobody can resolve
        // cannot copy megabytes of store-written text, or its raw line breaks, into a log on every delivery.
        var flowType = ReflectionExtensions.ResolveServiceType(flowTypeName)
            ?? throw new InvalidOperationException(
                $"Cannot resolve flow type '{AsyncResponseTypeResolution.DescribeForDiagnostics(flowTypeName)}'. {Guidance}");
        ThrowIfMissing(inputTypeName, "input");

        // None at all is a class that is no flow, or one whose interfaces were trimmed away.
        var contracts = ContractsOf(flowType);
        if (contracts.Count == 0)
            throw Mismatch(flowTypeName, inputTypeName, Guidance);

        foreach (var contract in contracts)
        {
            if (TypeNameIdentity.Same(InputOf(contract).FullName, inputTypeName))
                return new ReflectedFlowContract(flowType, InputOf(contract), contract);
        }

        var inputDefinition = DefinitionNamedBy(inputTypeName);
        if (inputDefinition is not null && !contracts.Exists(contract => CouldBe(inputDefinition, InputOf(contract))))
            throw Mismatch(flowTypeName, inputTypeName);

        var inputType = ReflectionExtensions.ResolveServiceType(inputTypeName)
            ?? throw Mismatch(flowTypeName, inputTypeName, $"The input type cannot be resolved here. {Guidance}");

        // An old name of an input that has been renamed, which a resolver of the application's still knows.
        if (contracts.Find(contract => InputOf(contract) == inputType) is { } declared)
            return new ReflectedFlowContract(flowType, inputType, declared);

        // IDurableFlow<in TInput> is contravariant, for reference types: what the compiler accepted at the start.
        if (inputType.IsValueType || !contracts.Exists(contract => InputOf(contract).IsAssignableFrom(inputType)))
            throw Mismatch(flowTypeName, inputTypeName);

        return new ReflectedFlowContract(flowType, inputType, typeof(IDurableFlow<>).MakeGenericType(inputType));
    }

    /// <summary>The refusal of a class that does not take the input the run was started with.</summary>
    internal static InvalidOperationException Mismatch(string? flowTypeName, string? inputTypeName, string more = "")
        => new(
            $"The persisted run carries input type '{AsyncResponseTypeResolution.DescribeForDiagnostics(inputTypeName)}', for which durable flow type " +
            $"'{AsyncResponseTypeResolution.DescribeForDiagnostics(flowTypeName)}' does not implement IDurableFlow<TInput>; the flow state was written by an " +
            $"incompatible flow definition. {more}".TrimEnd());

    private static void ThrowIfMissing([NotNull] string? name, string kind)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new InvalidOperationException($"The persisted flow state carries no {kind} type name; it was written by an incompatible producer.");
    }

    private static Type InputOf(Type contract) => contract.GetGenericArguments()[0];

    /// <summary>The flow contracts of <paramref name="type"/>, a class, an interface or an open definition of either.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "StartAsync keeps the interfaces of the flow class it starts. One trimmed away all the same leaves " +
                        "the class without that contract, and the run fails closed with guidance to register the flow.")]
    private static List<Type> ContractsOf(Type type)
    {
        var contracts = new List<Type>();
        if (IsContract(type))
            contracts.Add(type);
        foreach (var implemented in type.GetInterfaces())
        {
            if (IsContract(implemented))
                contracts.Add(implemented);
        }

        return contracts;

        static bool IsContract(Type type) => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IDurableFlow<>);
    }

    /// <summary>
    /// Whether some type built from <paramref name="definition"/> could be passed where <paramref name="declared"/> is
    /// expected: it is one already, or it derives from or implements the same generic definition.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "An interface trimmed away makes the input read as foreign, and the run fails closed.")]
    private static bool CouldBe(Type definition, Type declared)
    {
        if (declared.IsAssignableFrom(definition) || (declared.IsArray && definition == AnyArray))
            return true;
        if (!declared.IsGenericType)
            return false;

        var expected = declared.GetGenericTypeDefinition();
        for (var type = definition; type is not null; type = type.BaseType)
        {
            if (Matches(type))
                return true;
        }

        return Array.Exists(definition.GetInterfaces(), Matches);

        bool Matches(Type type) => type.IsGenericType && type.GetGenericTypeDefinition() == expected;
    }

    /// <summary>
    /// The open generic definition <paramref name="typeName"/> names, found without building the type itself, or
    /// <see cref="AnyArray"/> for an array. <c>null</c> for a plain name, which builds nothing, and for a definition no
    /// loaded assembly has: the default scan builds nothing for that either.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "A definition trimmed away reads as not loaded; resolving the whole name then fails closed as well.")]
    private static Type? DefinitionNamedBy(string typeName)
    {
        var open = typeName.IndexOf('[');
        if (open < 0 || !AsyncResponseTypeResolution.IsWithinResolutionLimits(typeName))
            return null;

        // Where the argument list ends. An array rank ("[]", "[,]") has no arguments, and stands behind the list
        // when it is an array of a generic type.
        var depth = 0;
        var close = open;
        for (; close < typeName.Length; close++)
        {
            if (typeName[close] == '[')
                depth++;
            else if (typeName[close] == ']' && --depth == 0)
                break;
        }

        var qualifier = close < typeName.Length ? typeName.AsSpan(close + 1).TrimStart() : default;
        if (typeName.AsSpan(open + 1).TrimStart() is [']' or ',' or '*', ..] || qualifier is ['[', ..])
            return AnyArray;

        return AsyncResponseTypeResolution.ResolveLoaded(string.Concat(typeName.AsSpan(0, open), qualifier));
    }
}
