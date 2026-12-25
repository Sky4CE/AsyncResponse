using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse;

/// <summary>
/// The transport envelope wrapping every published response: either a payload
/// (<see cref="Success"/> = true) or a technical failure description.
/// </summary>
/// <typeparam name="T">The payload type.</typeparam>
internal sealed class AsyncResponseEnvelope<T>
{
    /// <summary>
    /// Wire schema version, stamped with <see cref="AsyncResponseEnvelopeSchema.Current"/> when the
    /// envelope is created. The property is required on the wire; a waiter rejects a missing or
    /// unrecognized version rather than risk misreading it.
    /// </summary>
    public int SchemaVersion { get; set; } = AsyncResponseEnvelopeSchema.Current;
    public bool Success { get; set; }
    public T? Payload { get; set; }
    public string? ExceptionMessage { get; set; }
    public string? ExceptionStackTrace { get; set; }

    /// <summary>
    /// The failure stands for a response that was too large to be taken (<see cref="OversizedResponse"/>). Written only when it
    /// does. A build that does not know the property skips it, and reads a failure like any other.
    /// </summary>
    public bool IsOversized { get; set; }
}

/// <summary>
/// Wire-schema version stamp for <see cref="AsyncResponseEnvelope{T}"/>. New envelopes are stamped
/// with <see cref="Current"/>; a waiter rejects any unrecognized version so a publisher cannot feed
/// an incompatible shape to a waiter.
/// </summary>
internal static class AsyncResponseEnvelopeSchema
{
    /// <summary>The current wire schema version written by this build.</summary>
    public const int Current = 1;

    /// <summary>Returns <c>true</c> when an envelope with <paramref name="entryVersion"/> is safe to read on this build.</summary>
    public static bool IsReadable(int entryVersion) => entryVersion == Current;
}

/// <summary>
/// Pre-configured <see cref="JsonSerializerOptions"/> for (de)serializing
/// <see cref="AsyncResponseEnvelope{T}"/> instances with null-payload tolerance.
/// <para>
/// The envelope's metadata is provided converter-backed via
/// <see cref="JsonMetadataServices.CreateValueInfo{T}"/> (statically instantiated per
/// <typeparamref name="T"/>, no reflection), and everything else — including the payload type —
/// resolves through <see cref="AsyncResponseJson.Resolver"/>. Callers needing trim/AOT-clean
/// (de)serialization go through <see cref="AsyncResponseEnvelopeJson"/> rather than the
/// reflection-based <see cref="JsonSerializer"/> overloads.
/// </para>
/// <para>
/// Property matching is case-insensitive for the PAYLOAD, matching every other broker-ingress read
/// (<see cref="AsyncResponseJson.CaseInsensitive"/>): external producers publish payload JSON in
/// their own casing, and a case-sensitive binding would silently complete waiters with all-default
/// payloads. The envelope's own fields are unaffected — its converter matches them byte-exact
/// regardless of this flag. Writes are unaffected too (the flag is read-only).
/// </para>
/// </summary>
internal static class AsyncResponseEnvelopeOptions<T>
{
    public static readonly JsonSerializerOptions Instance = new()
    {
        TypeInfoResolver = new EnvelopeResolver(),
        PropertyNameCaseInsensitive = true
    };

    private sealed class EnvelopeResolver : IJsonTypeInfoResolver
    {
        public JsonTypeInfo? GetTypeInfo(Type type, JsonSerializerOptions options)
            => type == typeof(AsyncResponseEnvelope<T>)
                ? JsonMetadataServices.CreateValueInfo<AsyncResponseEnvelope<T>>(options, new AsyncResponseEnvelopeConverter<T>())
                : AsyncResponseJson.Resolver.GetTypeInfo(type, options);
    }
}

/// <summary>
/// Trim/AOT-clean (de)serialization entry points for <see cref="AsyncResponseEnvelope{T}"/> —
/// the typed-metadata counterparts of <c>JsonSerializer.Serialize(envelope,
/// AsyncResponseEnvelopeOptions&lt;T&gt;.Instance)</c> and
/// <c>JsonSafety.SafeDeserialize&lt;AsyncResponseEnvelope&lt;T&gt;&gt;(json, …)</c>.
/// </summary>
internal static class AsyncResponseEnvelopeJson
{
    /// <summary>Typed metadata for <see cref="AsyncResponseEnvelope{T}"/> bound to its pre-configured options.</summary>
    public static JsonTypeInfo<AsyncResponseEnvelope<T>> TypeInfo<T>()
        => Cache<T>.Value ??= AsyncResponseJson.GetTypeInfo<AsyncResponseEnvelope<T>>(AsyncResponseEnvelopeOptions<T>.Instance);

    /// <summary>
    /// Per-<typeparamref name="T"/> memo of the resolved metadata, saving the options' dictionary
    /// lookup + cast + catch frame on every publish and dispatch. A plain field with a
    /// success-only latch, deliberately NOT a <c>static readonly</c> initializer: resolution can
    /// fail with the actionable register-a-context error (trimmed/AOT app), and an initializer would
    /// poison the type — every later call would surface a <see cref="TypeInitializationException"/>
    /// instead of that error. It stays an error for the life of the process, though, even when the
    /// context is registered afterwards: the serializer's options remember that they found nothing
    /// (see <see cref="AsyncResponseJsonSerialization"/>). The benign latch race resolves to the same
    /// instance either way (the serializer caches per options).
    /// </summary>
    private static class Cache<T>
    {
        public static JsonTypeInfo<AsyncResponseEnvelope<T>>? Value;
    }

    /// <summary>Serializes an envelope for publishing.</summary>
    public static string Serialize<T>(AsyncResponseEnvelope<T> envelope)
    {
        try
        {
            return JsonSerializer.Serialize(envelope, TypeInfo<T>());
        }
        catch (Exception unwritable) when (JsonSafety.MarkQuoting(unwritable))
        {
            throw; // Never reached: the filter marks and passes.
        }
    }

    /// <summary>
    /// Wraps a response that arrived as raw JSON in a success envelope, without reading it into a type.
    /// <para>
    /// The writer checks the JSON as a reader would, and its message quotes what it could not read. The
    /// body comes from another system, and the message ends up in the error log, the trace and the
    /// waiter's exception, so it is replaced by the size and the position, as everywhere else
    /// (<see cref="JsonSafety"/>).
    /// </para>
    /// </summary>
    /// <exception cref="InvalidDataException">The body is empty, HTML, or not JSON.</exception>
    public static string SerializeRawSuccess(string payloadJson)
    {
        JsonSafety.ThrowIfClearlyNotJson(payloadJson);

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteNumber("SchemaVersion", AsyncResponseEnvelopeSchema.Current);
            writer.WriteBoolean("Success", true);
            writer.WritePropertyName("Payload");
            JsonSafety.WriteRawValue(writer, payloadJson);
            writer.WriteNull("ExceptionMessage");
            writer.WriteNull("ExceptionStackTrace");
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>Deserializes an envelope with the standard broker-ingress guards (see <see cref="JsonSafety"/>).</summary>
    public static AsyncResponseEnvelope<T>? SafeDeserialize<T>(string json)
        => JsonSafety.SafeDeserialize(json, TypeInfo<T>());
}

/// <summary>
/// The type whose contract a published payload is written by: the publisher's DECLARED type, which
/// is what carries a polymorphic base's discriminator — unless that is
/// <see cref="IAsyncResponsePayload"/> itself. The marker declares no data: by its contract a
/// payload would be written as <c>{}</c>, and complete its waiter with an all-default object. A
/// payload held in a variable of that type is therefore written as whoever declared it would have
/// written it: by the contract that names its runtime type as a derived one
/// (<c>[JsonDerivedType]</c>), or by the runtime type where none does. The runtime type alone would
/// leave the discriminator out, and a waiter for the base could not read the payload, or would get
/// a base object without the derived members.
/// </summary>
internal static class PayloadWireType
{
    /// <summary>Whether <typeparamref name="TDeclared"/> is the marker interface, which says nothing about a payload's data.</summary>
    public static bool IsMarker<TDeclared>() => typeof(TDeclared) == typeof(IAsyncResponsePayload);

    /// <summary>The type to serialize <paramref name="payload"/> as.</summary>
    public static Type Of<TDeclared>(TDeclared? payload)
        => payload is not null && IsMarker<TDeclared>() ? OfHeldAsMarker(payload.GetType(), AsyncResponseJson.Default) : typeof(TDeclared);

    /// <summary>
    /// The contract for a payload of <paramref name="runtimeType"/> held as the marker: the marker's own
    /// where the application gave it a polymorphic one, else the nearest base class, else an interface,
    /// that names the type; else the type itself. Only payload types are asked — a waiter can be
    /// declared for nothing else. Nothing is cached: the serializer keeps each contract, and a payload
    /// published this way is the exception.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "An interface the trimmer removed from the payload's type has no JSON contract registered either, so it could not have been the answer.")]
    internal static Type OfHeldAsMarker(Type runtimeType, JsonSerializerOptions options)
    {
        if (NamesAsDerived(typeof(IAsyncResponsePayload), runtimeType, options))
            return typeof(IAsyncResponsePayload);

        for (var type = runtimeType; type is not null; type = type.BaseType)
        {
            if (NamesAsDerived(type, runtimeType, options))
                return type;
        }

        foreach (var type in runtimeType.GetInterfaces())
        {
            if (NamesAsDerived(type, runtimeType, options))
                return type;
        }

        return runtimeType;
    }

    /// <summary>Whether <paramref name="declared"/>'s contract lists <paramref name="runtimeType"/> as a derived type.</summary>
    private static bool NamesAsDerived(Type declared, Type runtimeType, JsonSerializerOptions options)
    {
        if (!typeof(IAsyncResponsePayload).IsAssignableFrom(declared))
            return false;

        JsonTypeInfo? contract;
        try
        {
            if (!options.TryGetTypeInfo(declared, out contract))
                return false;
        }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException)
        {
            // A contract the serializer cannot build serves no waiter either.
            return false;
        }

        if (contract.PolymorphismOptions is not { } polymorphism)
            return false;

        foreach (var derived in polymorphism.DerivedTypes)
        {
            if (derived.DerivedType == runtimeType)
                return true;
        }

        return false;
    }
}

/// <summary>
/// Custom converter that tolerates a JSON <c>null</c> payload on failure envelopes — their
/// routine shape — even when <typeparamref name="T"/> is a non-nullable value type, assigning
/// <c>default(T)</c> instead of throwing. On a success envelope a <c>null</c> payload is
/// rejected as malformed: no publisher ever writes one, and accepting it would complete the
/// waiter with a payload that surfaces as a <see cref="NullReferenceException"/> at the
/// consumer, far from the message that caused it.
/// </summary>
internal sealed class AsyncResponseEnvelopeConverter<T> : JsonConverter<AsyncResponseEnvelope<T>>
{
    private static readonly JsonEncodedText SchemaVersionName = JsonEncodedText.Encode("SchemaVersion");
    private static readonly JsonEncodedText SuccessName = JsonEncodedText.Encode("Success");
    private static readonly JsonEncodedText PayloadName = JsonEncodedText.Encode("Payload");
    private static readonly JsonEncodedText ExceptionMessageName = JsonEncodedText.Encode("ExceptionMessage");
    private static readonly JsonEncodedText ExceptionStackTraceName = JsonEncodedText.Encode("ExceptionStackTrace");
    private static readonly JsonEncodedText IsOversizedName = JsonEncodedText.Encode("IsOversized");

    /// <summary>Reads the JSON value.</summary>
    public override AsyncResponseEnvelope<T>? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            throw JsonSafety.WireContractFailure("A response envelope must be a JSON object.");
        }

        int schemaVersion = default;
        bool hasSchemaVersion = false;
        bool success = false;
        bool hasSuccess = false;
        bool hasPayload = false;
        bool payloadIsNull = false;
        T? payload = default;
        string? exceptionMessage = null;
        string? exceptionStackTrace = null;
        bool isOversized = false;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
                break;

            if (reader.TokenType == JsonTokenType.PropertyName)
            {
                var property = GetProperty(ref reader);
                reader.Read();

                if (property == EnvelopeProperty.SchemaVersion)
                {
                    if (reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out schemaVersion))
                        throw JsonSafety.WireContractFailure("SchemaVersion must be an integer.");
                    hasSchemaVersion = true;
                }
                else if (property == EnvelopeProperty.Success)
                {
                    // Guarded token check: GetBoolean on a non-boolean token throws
                    // InvalidOperationException, which the ingress would misread as a TRANSIENT
                    // fault and retry — a malformed envelope must fail fast as a JsonException.
                    // JsonSafety.WireContractFailure builds one that is marked body-free, so the
                    // scrub preserves this message — it names only the contract's own property,
                    // never the body.
                    if (reader.TokenType is not (JsonTokenType.True or JsonTokenType.False))
                        throw JsonSafety.WireContractFailure("Success must be a boolean.");
                    success = reader.GetBoolean();
                    hasSuccess = true;
                }
                else if (property == EnvelopeProperty.Payload)
                {
                    hasPayload = true;
                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        // Instead of throwing, assign default(T); whether null was legal here is
                        // judged against Success AFTER the loop — property order is not fixed.
                        payloadIsNull = true;
                        payload = default;
                    }
                    else
                    {
                        // Last wins, as every other STJ binding: a null occurrence followed by a
                        // value is a value, so the flag must not latch.
                        payloadIsNull = false;
                        payload = JsonSerializer.Deserialize(ref reader, AsyncResponseJson.GetTypeInfo<T>(options));
                    }
                }
                else if (property == EnvelopeProperty.ExceptionMessage)
                {
                    if (reader.TokenType is not (JsonTokenType.Null or JsonTokenType.String))
                        throw JsonSafety.WireContractFailure("ExceptionMessage must be a string or null.");
                    exceptionMessage = reader.TokenType == JsonTokenType.Null ? null : reader.GetString();
                }
                else if (property == EnvelopeProperty.ExceptionStackTrace)
                {
                    if (reader.TokenType is not (JsonTokenType.Null or JsonTokenType.String))
                        throw JsonSafety.WireContractFailure("ExceptionStackTrace must be a string or null.");
                    exceptionStackTrace = reader.TokenType == JsonTokenType.Null ? null : reader.GetString();
                }
                else if (property == EnvelopeProperty.IsOversized)
                {
                    isOversized = reader.TokenType == JsonTokenType.True;
                    reader.Skip();
                }
                else
                {
                    reader.Skip();
                }
            }
        }

        if (!hasSchemaVersion)
            throw JsonSafety.WireContractFailure("SchemaVersion is required.");

        // Required like SchemaVersion. Defaulted to false, {"SchemaVersion":1,"Payload":{...}} from
        // a foreign producer would read as a failure with no message: the waiter would fault with
        // "Unknown error" and the delivered payload would be thrown away, instead of the violation
        // being named. Every library writer emits it.
        if (!hasSuccess)
            throw JsonSafety.WireContractFailure("Success is required.");

        // Every publisher serializes the non-null payload it was handed, so Success=true with a
        // null Payload only arises from a producer-side contract violation — typically a raw
        // ingress body of literal `null` wrapped verbatim into the envelope. JsonException makes it
        // fail fast: the ingress classifies it as permanent (no retry burn) and the waiter faults
        // with the reason instead of completing with a null payload. An ABSENT Payload is the same
        // violation and needs its own flag, because payloadIsNull is only ever set inside the
        // Payload branch: {"SchemaVersion":1,"Success":true} would slip past, and every channel
        // would hand `envelope.Payload!` — null — to the user's Until predicate and TrySetResult.
        if (success && (!hasPayload || payloadIsNull))
            throw JsonSafety.WireContractFailure("Payload is null or absent on a Success envelope; a successful response must carry a non-null payload.");

        return new AsyncResponseEnvelope<T>
        {
            SchemaVersion = schemaVersion,
            Success = success,
            Payload = payload!,
            ExceptionMessage = exceptionMessage,
            ExceptionStackTrace = exceptionStackTrace,
            IsOversized = isOversized
        };
    }

    /// <summary>Writes the JSON value.</summary>
    public override void Write(Utf8JsonWriter writer, AsyncResponseEnvelope<T> value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteNumber(SchemaVersionName, value.SchemaVersion);
        writer.WriteBoolean(SuccessName, value.Success);
        writer.WritePropertyName(PayloadName);
        JsonSerializer.Serialize(writer, (object?)value.Payload, AsyncResponseJson.GetTypeInfo(PayloadWireType.Of<T>(value.Payload), options));
        writer.WriteString(ExceptionMessageName, value.ExceptionMessage);
        writer.WriteString(ExceptionStackTraceName, value.ExceptionStackTrace);
        if (value.IsOversized)
            writer.WriteBoolean(IsOversizedName, true);
        writer.WriteEndObject();
    }

    private static EnvelopeProperty GetProperty(ref Utf8JsonReader reader)
    {
        if (!reader.HasValueSequence)
        {
            var name = reader.ValueSpan;
            switch (name.Length)
            {
                case 13 when name[0] == (byte)'S' && reader.ValueTextEquals("SchemaVersion"u8):
                    return EnvelopeProperty.SchemaVersion;
                case 7 when name[0] == (byte)'S' && reader.ValueTextEquals("Success"u8):
                    return EnvelopeProperty.Success;
                case 7 when name[0] == (byte)'P' && reader.ValueTextEquals("Payload"u8):
                    return EnvelopeProperty.Payload;
                case 16 when name[0] == (byte)'E' && reader.ValueTextEquals("ExceptionMessage"u8):
                    return EnvelopeProperty.ExceptionMessage;
                case 19 when name[0] == (byte)'E' && reader.ValueTextEquals("ExceptionStackTrace"u8):
                    return EnvelopeProperty.ExceptionStackTrace;
                case 11 when name[0] == (byte)'I' && reader.ValueTextEquals("IsOversized"u8):
                    return EnvelopeProperty.IsOversized;
            }
        }

        if (reader.ValueTextEquals("SchemaVersion"u8))
            return EnvelopeProperty.SchemaVersion;
        if (reader.ValueTextEquals("Success"u8))
            return EnvelopeProperty.Success;
        if (reader.ValueTextEquals("Payload"u8))
            return EnvelopeProperty.Payload;
        if (reader.ValueTextEquals("ExceptionMessage"u8))
            return EnvelopeProperty.ExceptionMessage;
        if (reader.ValueTextEquals("ExceptionStackTrace"u8))
            return EnvelopeProperty.ExceptionStackTrace;
        if (reader.ValueTextEquals("IsOversized"u8))
            return EnvelopeProperty.IsOversized;

        return EnvelopeProperty.Unknown;
    }

    private enum EnvelopeProperty
    {
        Unknown,
        SchemaVersion,
        Success,
        Payload,
        ExceptionMessage,
        ExceptionStackTrace,
        IsOversized
    }
}
