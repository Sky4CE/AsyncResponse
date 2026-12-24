using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;
#if !NET9_0_OR_GREATER
using System.Reflection;
using System.Text.Json.Serialization;
#endif

namespace AsyncResponse;

/// <summary>
/// Refuses a value tuple where a caller hands one over to be stored as JSON: a flow's input, the arguments
/// of a job or of a recovery callback.
/// <para>
/// A value tuple keeps its items in public fields, and JSON leaves fields out. <c>(42, "pro")</c> would be
/// stored as <c>{}</c>, the work would run with <c>(0, null)</c>, and two different inputs of one flow id
/// would read as the same start, without a failure and without a log line. (A step's result is stored with
/// its fields: see <see cref="AsyncResponseJson.SerializeFlowData{T}"/>. Inputs and arguments are not,
/// because their JSON is also written and read by others.)
/// </para>
/// </summary>
internal static class ValueTupleGuard
{
    // The value tuple JSON would empty, by the type handed over; null when there is none.
    private static readonly ConcurrentDictionary<Type, Type?> Verdicts = new();

    /// <summary>
    /// The value tuple that would be stored empty with a value of <paramref name="type"/>: the type itself, the
    /// items of a collection, or a member JSON writes and reads back. <c>null</c> when there is none, and when a
    /// converter or resolver of the application's writes the items after all. A tuple only the value shows,
    /// such as one behind an <c>object</c> member, is not seen.
    /// </summary>
    public static Type? FindIn(Type type)
    {
        // Numbers, text, dates and enums: what most arguments are.
        if (Type.GetTypeCode(type) != TypeCode.Object)
            return null;

        // A plugin's type is looked at each time: an entry for it would keep the plugin loaded.
        return type.IsCollectible
            ? Find(type, [])
            : Verdicts.GetOrAdd(type, static type => Find(type, []));
    }

    /// <summary>Refuses <paramref name="call"/> when one of its arguments would lose a value tuple.</summary>
    public static void ThrowIfAnArgumentIsLost(ReflectionCallDto call, string parameterName)
    {
        for (var i = 0; i < call.Params.Length; i++)
        {
            if (call.Params[i].Value is { } value && FindIn(value.GetType()) is { } tuple)
                throw new ArgumentException(Refusal($"Argument {i + 1} of '{call.MethodName}'", tuple), parameterName);
        }
    }

    /// <summary>The message for <paramref name="subject"/>, the thing that holds <paramref name="tuple"/>.</summary>
    public static string Refusal(string subject, Type tuple)
        => $"{subject} holds a value tuple ({tuple}). JSON does not store the items of a value tuple, so the work would " +
           "run with default values in their place. Use a record with named properties instead.";

    private static Type? Find(Type type, HashSet<Type> seen)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (Type.GetTypeCode(type) != TypeCode.Object || !seen.Add(type))
            return null;

        JsonTypeInfoKind kind;
        JsonPropertyInfo[] properties;
        try
        {
            // What the serializer itself goes by, so that attributes, converters and the application's own
            // resolvers count.
            var json = AsyncResponseJson.GetTypeInfo(type, AsyncResponseJson.Default);
            kind = json.Kind;
            properties = kind == JsonTypeInfoKind.Object ? [.. json.Properties] : [];
        }
        catch (Exception)
        {
            // JSON has no use for the type. The serializer says so itself, if a value of it ever gets there.
            return null;
        }

        if (kind is JsonTypeInfoKind.Enumerable or JsonTypeInfoKind.Dictionary)
            return ItemTypeOf(type) is { } item ? Find(item, seen) : null;

        // A pair is read through its constructor, which its metadata does not show on every runtime.
        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(KeyValuePair<,>))
            return Find(type.GetGenericArguments()[0], seen) ?? Find(type.GetGenericArguments()[1], seen);

        if (kind == JsonTypeInfoKind.Object && properties.Length == 0 && type.IsValueType && type.IsGenericType && typeof(ITuple).IsAssignableFrom(type))
            return type;

        foreach (var property in properties)
        {
            if (IsStored(type, property) && Find(property.PropertyType, seen) is { } tuple)
                return tuple;
        }

        return null;
    }

    /// <summary>
    /// Whether JSON writes the property and reads it back. One that is only computed from others, or left out
    /// on purpose, loses nothing.
    /// </summary>
    private static bool IsStored(Type type, JsonPropertyInfo property)
        => property.Get is not null
            && property.CustomConverter is null
#if NET9_0_OR_GREATER
            && (property.Set is not null || property.AssociatedParameter is not null);
#else
            && (property.Set is not null || IsReadThroughConstructor(type, property));

    /// <summary>
    /// Whether JSON reads the property back through the constructor. .NET 8 does not show that in the metadata, so
    /// the constructor is chosen here as the serializer chooses it, and a parameter matched as it matches one.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "The constructor JSON reads a type through is kept with the type. One that is gone all the same only " +
                        "leaves the property unexamined.")]
    private static bool IsReadThroughConstructor(Type type, JsonPropertyInfo property)
    {
        var constructors = type.GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        var open = Array.FindAll(constructors, static constructor => constructor.IsPublic);
        var used = Array.Find(constructors, static constructor => constructor.IsDefined(typeof(JsonConstructorAttribute), inherit: false))
            ?? (open.Length == 1 && !type.IsValueType ? open[0] : null);
        var name = (property.AttributeProvider as MemberInfo)?.Name ?? property.Name;
        return used is not null && Array.Exists(used.GetParameters(), parameter =>
            parameter.ParameterType == property.PropertyType && string.Equals(parameter.Name, name, StringComparison.OrdinalIgnoreCase));
    }
#endif

    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "A collection's own interfaces are kept with the type, since JSON enumerates it through them. " +
                        "One that is gone all the same only leaves the collection unexamined, as it always was.")]
    private static Type? ItemTypeOf(Type type)
    {
        if (type.IsArray)
            return type.GetElementType();

        if (IsEnumerable(type))
            return type.GetGenericArguments()[0];

        return Array.Find(type.GetInterfaces(), IsEnumerable)?.GetGenericArguments()[0];

        static bool IsEnumerable(Type type) => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IEnumerable<>);
    }
}
