using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse;

/// <summary>
/// The library's single JSON entry point: every internal serialization site goes through these
/// options and helpers instead of the reflection-based <see cref="JsonSerializer"/> overloads, so
/// the packages carry no trim/AOT warnings (IL2026/IL3050).
/// <para>
/// Metadata resolution order: library wire types (<see cref="AsyncResponseJsonContext"/>, source
/// generated) → user-registered resolvers (<see cref="AsyncResponseJsonSerialization"/>) → the
/// runtime reflection resolver when the app has it enabled
/// (<see cref="JsonSerializer.IsReflectionEnabledByDefault"/>, true for every non-trimmed app). A
/// non-trimmed app therefore registers nothing; trimmed/AOT apps must register their payload types
/// and otherwise get an actionable error naming the type.
/// </para>
/// </summary>
internal static class AsyncResponseJson
{
    private static readonly IJsonTypeInfoResolver? _reflectionResolver = CreateReflectionResolverIfEnabled();

    /// <summary>The full resolver chain, for options that need to prepend their own metadata.</summary>
    public static IJsonTypeInfoResolver Resolver { get; } = new ChainResolver();

    /// <summary>Serializer-default settings (case-sensitive, write nulls) over the resolver chain.</summary>
    public static JsonSerializerOptions Default { get; } = new() { TypeInfoResolver = Resolver };

    /// <summary>
    /// Case-insensitive property matching, for broker-ingress reads: external producers write their
    /// JSON in their own casing.
    /// </summary>
    public static JsonSerializerOptions CaseInsensitive { get; } = new()
    {
        TypeInfoResolver = Resolver,
        PropertyNameCaseInsensitive = true
    };

    /// <summary>Omits null properties on write; used for the durable-flow ledger.</summary>
    public static JsonSerializerOptions IgnoreNullWrites { get; } = new()
    {
        TypeInfoResolver = Resolver,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    /// <summary>
    /// For what a durable flow stores of its own, the results of its steps and its values, and only for
    /// that: public fields are included, because a value tuple keeps its items in fields. Without them
    /// <c>("ws-1", 3)</c> would be stored as <c>{}</c>, and every re-run of the flow would go on with
    /// <c>(null, 0)</c>. Payloads, jobs and flow input keep the options above: their JSON is an
    /// agreement with other systems.
    /// <para>
    /// One instance for both directions, case-insensitive like every defensive read here, so that a
    /// field and a property whose names differ by case only are refused when the data is written, not
    /// when a re-run reads the one into the other.
    /// </para>
    /// </summary>
    private static JsonSerializerOptions FlowData { get; } = new()
    {
        TypeInfoResolver = Resolver,
        PropertyNameCaseInsensitive = true,
        IncludeFields = true
    };

    /// <summary>Serializes with default settings, resolving metadata through the chain.</summary>
    public static string Serialize<T>(T value)
    {
        try
        {
            return JsonSerializer.Serialize(value, GetTypeInfo<T>(Default));
        }
        catch (NotSupportedException ex) when (!IsRegistrationGuidance(ex))
        {
            // The serializer throws its own NotSupportedException when it hits an unregistered
            // type while WALKING the graph — an object-typed member (CallbackParam.Value) whose
            // runtime type, an enum say, has no source-generated metadata. That throw never
            // passes through GetTypeInfo below, so without this catch the actionable
            // register-your-type guidance is skipped exactly where it is hardest to diagnose.
            throw MemberRegistrationGuidance(typeof(T), ex);
        }
        catch (Exception unwritable) when (JsonSafety.MarkQuoting(unwritable))
        {
            throw; // Never reached: the filter marks and passes.
        }
    }

    /// <summary>
    /// Serializes by the value's runtime type — the counterpart of the reflection-based
    /// <c>JsonSerializer.Serialize(value, value.GetType())</c> pattern.
    /// </summary>
    public static string Serialize(object value, Type runtimeType)
    {
        try
        {
            return JsonSerializer.Serialize(value, GetTypeInfo(runtimeType, Default));
        }
        catch (NotSupportedException ex) when (!IsRegistrationGuidance(ex))
        {
            throw MemberRegistrationGuidance(runtimeType, ex);
        }
        catch (Exception unwritable) when (JsonSafety.MarkQuoting(unwritable))
        {
            throw; // Never reached: the filter marks and passes.
        }
    }

    /// <summary>
    /// Serializes a step's result or a flow's value, public fields included (see <see cref="FlowData"/>).
    /// <para>
    /// Whatever the fields run into — a type the serializer refuses, a name that collides with a
    /// property's, a cycle, a NaN, a converter that throws — the value is written once more without
    /// them. So a value that can be stored without its fields is never refused because of them, and
    /// one that cannot be stored either way fails with the exception of that second write.
    /// </para>
    /// </summary>
    /// <param name="value">What to store.</param>
    /// <param name="fieldsLost">
    /// <c>null</c>, unless the JSON lacks the public fields, all of them. Then it names the type of the
    /// exception they caused, for the caller to log. Not the exception itself: its message can quote the
    /// data (a dictionary's key in the path, whatever a converter puts there).
    /// </param>
    public static string SerializeFlowData<T>(T value, out string? fieldsLost)
    {
        fieldsLost = null;
        try
        {
            return JsonSerializer.Serialize(value, GetTypeInfo<T>(FlowData));
        }
        catch (Exception ex)
        {
            fieldsLost = ex.GetType().Name;
            return Serialize(value);
        }
    }

    /// <summary>
    /// Reads back what <see cref="SerializeFlowData{T}"/> wrote, with the public fields or without
    /// them. A read the fields fail — one of an abstract type can be written, not read — is repeated
    /// without them.
    /// <para>
    /// Not for a value tuple, or a collection of them: without its fields there is nothing left of one,
    /// and the flow would go on with default values where it should hear that the read has failed.
    /// </para>
    /// </summary>
    /// <param name="json">What the ledger holds.</param>
    /// <param name="fieldsLost">As for <see cref="SerializeFlowData{T}"/>, when the read was repeated.</param>
    public static T? DeserializeFlowData<T>(string json, out string? fieldsLost)
    {
        fieldsLost = null;
        try
        {
            return JsonSafety.SafeDeserialize<T>(json, FlowData);
        }
        catch (Exception ex) when (!HoldsValueTuple(typeof(T)))
        {
            fieldsLost = ex.GetType().Name;
            return JsonSafety.SafeDeserialize<T>(json);
        }
    }

    /// <summary>Whether <paramref name="type"/> is a value tuple, or an array or generic type over one.</summary>
    private static bool HoldsValueTuple(Type type)
        => (type.IsValueType && typeof(ITuple).IsAssignableFrom(type))
            || (type.HasElementType && HoldsValueTuple(type.GetElementType()!))
            || Array.Exists(type.GetGenericArguments(), HoldsValueTuple);

    /// <summary>
    /// Deserializes with default settings: property names match case-sensitively, as with a bare
    /// <c>JsonSerializer.Deserialize&lt;T&gt;(json)</c>.
    /// </summary>
    public static T? Deserialize<T>(string json)
        => JsonSerializer.Deserialize(json, GetTypeInfo<T>(Default));

    /// <summary>
    /// Serializes with default settings straight to UTF-8 bytes — the wire form without the UTF-16
    /// string detour. Used by the in-memory channel's per-waiter wire materialization, where a
    /// string round-trip would double the publish-path allocations.
    /// </summary>
    internal static byte[] SerializeToUtf8Bytes<T>(T value)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, GetTypeInfo<T>(Default));
        }
        catch (NotSupportedException ex) when (!IsRegistrationGuidance(ex))
        {
            throw MemberRegistrationGuidance(typeof(T), ex);
        }
        catch (Exception unwritable) when (JsonSafety.MarkQuoting(unwritable))
        {
            throw; // Never reached: the filter marks and passes.
        }
    }

    /// <summary>
    /// Case-insensitive UTF-8 deserialization — the byte-level twin of the string/JsonElement
    /// conversion path in <c>ReflectionExtensions.ConvertTo</c> (which resolves through
    /// <see cref="CaseInsensitive"/>), so switching a call site between the two never changes
    /// property matching.
    /// </summary>
    internal static T? DeserializeCaseInsensitive<T>(ReadOnlySpan<byte> utf8Json)
        => JsonSerializer.Deserialize(utf8Json, GetTypeInfo<T>(CaseInsensitive));

    /// <summary>Resolves typed metadata for <typeparamref name="T"/> from <paramref name="options"/>.</summary>
    public static JsonTypeInfo<T> GetTypeInfo<T>(JsonSerializerOptions options)
        => (JsonTypeInfo<T>)GetTypeInfo(typeof(T), options);

    /// <summary>
    /// Resolves metadata for <paramref name="type"/> from <paramref name="options"/>, translating
    /// the serializer's "no metadata" failure into guidance to register a context.
    /// </summary>
    public static JsonTypeInfo GetTypeInfo(Type type, JsonSerializerOptions options)
    {
        try
        {
            // Collectible-context (plugin) types are deliberately NOT special-cased here: the
            // runtime's serializer pins a collectible AssemblyLoadContext through process-wide
            // static caches (member accessors) no matter which JsonSerializerOptions instance is
            // used (.NET 10 included), so a per-call options copy would add cost without restoring
            // unloadability. The library's own type caches skip collectible types (see
            // UnresolvableTypeNames call sites); the supported plugin pattern keeps payload/service
            // CONTRACT types in a non-collectible contracts assembly, under which nothing here ever
            // sees a collectible type. See AsyncResponseTypeResolution docs.
            return options.GetTypeInfo(type);
        }
        catch (NotSupportedException ex)
        {
            var guidance = new NotSupportedException(
                _reflectionResolver is null
                    ? $"No JSON metadata is available for '{type}'. This app runs without reflection-based " +
                      "System.Text.Json (trimmed/Native AOT), so payload types must be registered at startup: " +
                      $"declare [JsonSerializable(typeof({type.Name}))] on a JsonSerializerContext and call " +
                      $"{RegisterResolverCall}(YourContext.Default) before the host starts. A registration made after " +
                      "the type was first used has no effect."
                    : $"No JSON metadata is available for '{type}' — the inner exception says why. {ReflectionEnabledAdvice}",
                ex);
            guidance.Data[RegistrationGuidanceMarker] = true;
            throw guidance;
        }
        catch (Exception contractFault) when (JsonSafety.MarkBodyFree(contractFault))
        {
            // Never reached: the filter marks and passes. A contract that cannot be built has seen none of the
            // payload, so what is wrong with the type may be said (see JsonSafety).
            throw;
        }
    }

    private const string RegisterResolverCall =
        $"{nameof(AsyncResponseJsonSerialization)}.{nameof(AsyncResponseJsonSerialization.RegisterResolver)}";

    /// <summary>
    /// The JIT half of the guidance. Reflection-based metadata is enabled, and it backs every
    /// option set the library owns, so the failure is not a missing startup registration — telling
    /// the app it runs trimmed/Native AOT, and that registering a context will help, would send the
    /// reader after a fix that cannot work for a type the serializer refuses in every mode.
    /// </summary>
    private const string ReflectionEnabledAdvice =
        "Reflection-based System.Text.Json is enabled in this app, so this is not a missing startup registration: " +
        "System.Text.Json does not support the type (System.Type, delegates and pointers never serialize), or the " +
        "JsonSerializerOptions in use carry their own resolver without it. Registering types through " +
        $"{RegisterResolverCall} is required only in trimmed/Native AOT apps.";

    /// <summary>Marks the guidance-carrying NotSupportedException so wrappers never re-wrap it.</summary>
    private const string RegistrationGuidanceMarker = "asyncresponse.registration_guidance";

    private static bool IsRegistrationGuidance(NotSupportedException ex)
        => ex.Data.Contains(RegistrationGuidanceMarker);

    /// <summary>
    /// The register-your-type guidance carried by <paramref name="exception"/> or anything in its
    /// inner-exception chain, or <c>null</c>. The serializer re-wraps a converter's
    /// <see cref="NotSupportedException"/> with the reader's path appended, so guidance raised
    /// while resolving metadata mid-read arrives as an inner exception.
    /// </summary>
    internal static NotSupportedException? FindRegistrationGuidance(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (current is NotSupportedException notSupported && IsRegistrationGuidance(notSupported))
                return notSupported;
        }

        return null;
    }

    /// <summary>
    /// Guidance for a metadata failure raised mid-serialization by a member's RUNTIME type (the
    /// root type itself resolved fine); the inner exception names the exact path.
    /// </summary>
    private static NotSupportedException MemberRegistrationGuidance(Type rootType, NotSupportedException inner)
    {
        var guidance = new NotSupportedException(
            _reflectionResolver is null
                ? $"A value reached through '{rootType}' has a runtime type with no JSON metadata — the inner exception names the " +
                  "path (typically an object-typed member such as a worker-call argument whose runtime type is an enum or other " +
                  "unregistered type). This app runs without reflection-based System.Text.Json (trimmed/Native AOT), so that type " +
                  "must be registered at startup: declare [JsonSerializable(typeof(...))] on a JsonSerializerContext and call " +
                  $"{RegisterResolverCall}(YourContext.Default)."
                : $"A value reached through '{rootType}' cannot be serialized — the inner exception names the path (typically an " +
                  $"object-typed member such as a worker-call argument). {ReflectionEnabledAdvice}",
            inner);
        guidance.Data[RegistrationGuidanceMarker] = true;
        return guidance;
    }

    private static IJsonTypeInfoResolver? CreateReflectionResolverIfEnabled()
    {
        if (!JsonSerializer.IsReflectionEnabledByDefault)
            return null;

        return CreateReflectionResolver();

        [UnconditionalSuppressMessage("Trimming", "IL2026",
            Justification = "Reachable only when JsonSerializer.IsReflectionEnabledByDefault is true; trimmed and AOT builds substitute that feature switch to false and this branch (and the reflection resolver) is removed.")]
        [UnconditionalSuppressMessage("AOT", "IL3050",
            Justification = "Same guard: the feature switch is false under Native AOT, so the reflection resolver is never constructed there.")]
        static IJsonTypeInfoResolver CreateReflectionResolver() => new DefaultJsonTypeInfoResolver();
    }

    /// <summary>
    /// Library wire types first (their contract is fixed and must not be overridden), then
    /// user-registered resolvers, then the reflection fallback when available. The registrations are
    /// read per lookup, so a resolver may be registered after the library was first used, but not
    /// after a type of its own was: the serializer caches the answer for each type per options
    /// instance, and "none" is an answer too.
    /// </summary>
    private sealed class ChainResolver : IJsonTypeInfoResolver
    {
        public JsonTypeInfo? GetTypeInfo(Type type, JsonSerializerOptions options)
        {
            try
            {
                var info = ((IJsonTypeInfoResolver)AsyncResponseJsonContext.Default).GetTypeInfo(type, options);
                if (info is not null)
                    return info;

                foreach (var resolver in AsyncResponseJsonSerialization.Resolvers)
                {
                    info = resolver.GetTypeInfo(type, options);
                    if (info is not null)
                        return info;
                }

                return _reflectionResolver?.GetTypeInfo(type, options);
            }
            catch (Exception contractFault) when (JsonSafety.MarkBodyFree(contractFault))
            {
                // Never reached (see AsyncResponseJson.GetTypeInfo). A member declared as object, a job's argument for
                // one, has the contract of the value's own type built here in the middle of a write.
                throw;
            }
        }
    }
}
