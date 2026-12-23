using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse;

/// <summary>
/// Defensive JSON helpers for broker ingress payloads. All overloads resolve contract metadata
/// through <see cref="AsyncResponseJson"/> (trim/AOT-safe) instead of the reflection-based
/// serializer entry points; property matching stays case-insensitive as it always was here.
/// <para>
/// <b>No body in any message these throw.</b> These run at the ingress, where every inbound
/// response and worker envelope passes through, and the exceptions they raise are logged
/// (<c>AsyncResponseIngress</c>) and, on the response path, republished through
/// <c>SetException</c> to the waiter. A payload prefix in the message therefore reached both the
/// application log and a remote consumer, which is exactly what "the library never logs a message
/// body" (docs/security.md) rules out — arguments, tenant/auth baggage, PII and proxy HTML all
/// travel in that first 200 characters. What is left is size and JSON position, which locate the
/// fault without disclosing it.
/// </para>
/// </summary>
internal static class JsonSafety
{
    /// <summary>
    /// Deserializes with guards for the classic broker-ingress garbage: empty bodies and HTML
    /// error pages. Throws <see cref="InvalidDataException"/> describing the failure's size and
    /// position — never its content — so the failure is diagnosable from logs.
    /// </summary>
    public static T? SafeDeserialize<T>(string json, JsonSerializerOptions? options = null)
        => SafeDeserialize(json, AsyncResponseJson.GetTypeInfo<T>(WithResolver(options)));

    /// <summary>Deserializes with the ingress guards using pre-resolved contract metadata.</summary>
    public static T? SafeDeserialize<T>(string json, JsonTypeInfo<T> typeInfo)
    {
        ThrowIfClearlyNotJson(json);

        try
        {
            return JsonSerializer.Deserialize(json, typeInfo);
        }
        catch (JsonException jsonException) when (!IsBodyFree(jsonException))
        {
            throw ParseFailure(json, jsonException);
        }
        catch (NotSupportedException notSupported)
        {
            throw Unsupported(notSupported, json.Length, "UTF-16 code units");
        }
    }

    /// <summary>
    /// UTF-8 counterpart of <see cref="SafeDeserialize{T}(string, JsonTypeInfo{T})"/> for readers
    /// that receive bytes off the wire (the Redis channel), with the same body-free failure
    /// contract: size in bytes plus the reader's position, never its message or path.
    /// </summary>
    public static T? SafeDeserialize<T>(ReadOnlySpan<byte> utf8Json, JsonTypeInfo<T> typeInfo)
    {
        ThrowIfClearlyNotJson(utf8Json);

        try
        {
            return JsonSerializer.Deserialize(utf8Json, typeInfo);
        }
        catch (JsonException jsonException) when (!IsBodyFree(jsonException))
        {
            throw ParseFailure(utf8Json.Length, "UTF-8 bytes", jsonException);
        }
        catch (NotSupportedException notSupported)
        {
            throw Unsupported(notSupported, utf8Json.Length, "UTF-8 bytes");
        }
    }

    /// <summary>
    /// Non-generic counterpart for callers that only know the target type at runtime (e.g.
    /// materializing a persisted flow input).
    /// </summary>
    public static object? SafeDeserialize(string json, Type returnType, JsonSerializerOptions? options = null)
    {
        ThrowIfClearlyNotJson(json);
        var typeInfo = AsyncResponseJson.GetTypeInfo(returnType, WithResolver(options));

        try
        {
            return JsonSerializer.Deserialize(json, typeInfo);
        }
        catch (JsonException jsonException) when (!IsBodyFree(jsonException))
        {
            throw ParseFailure(json, jsonException);
        }
        catch (NotSupportedException notSupported)
        {
            throw Unsupported(notSupported, json.Length, "UTF-16 code units");
        }
    }

    /// <summary>
    /// Converts an already-parsed <see cref="JsonElement"/> (a worker-job argument, a recovery
    /// payload) to <paramref name="returnType"/> with the same body-free failure contract as the
    /// string overloads. The outer envelope parse is guarded elsewhere; this is the second reader
    /// pass — the one that reads dictionary keys and property values off the wire into the
    /// callback's parameter types — and its <see cref="JsonException"/> carries the same
    /// <c>Path: $.&lt;key&gt;</c> the envelope's would, so it needs the same scrubbing.
    /// </summary>
    public static object? SafeDeserialize(JsonElement element, Type returnType, JsonSerializerOptions? options = null)
    {
        var typeInfo = AsyncResponseJson.GetTypeInfo(returnType, WithResolver(options));
        try
        {
            return JsonSerializer.Deserialize(element, typeInfo);
        }
        catch (JsonException jsonException) when (!IsBodyFree(jsonException))
        {
            // GetRawText only on the failure path, and only for its length.
            throw ParseFailure(element.GetRawText(), jsonException);
        }
        catch (NotSupportedException notSupported)
        {
            throw Unsupported(notSupported, element.GetRawText().Length, "UTF-16 code units");
        }
    }

    // STJ appends body-derived paths to NotSupportedException too (for example a missing
    // polymorphic discriminator). Never chain it. Resolve metadata before the reader's try
    // block so safe AOT registration guidance remains actionable — and where metadata is only
    // resolved INSIDE the read (the response envelope's converter resolves its payload type
    // there), STJ re-wraps the guidance with the reader's path appended: rethrow the library's
    // own guidance from the chain, which names the TYPE and never a byte of the body, instead of
    // replacing it with the generic message below.
    private static Exception Unsupported(NotSupportedException notSupported, int length, string unit)
        => (Exception?)AsyncResponseJson.FindRegistrationGuidance(notSupported) ?? UnsupportedPayload(length, unit);

    private static InvalidDataException UnsupportedPayload(int length, string unit)
        => new($"Cannot deserialize JSON payload ({length} {unit}): an unsupported value or missing type discriminator was encountered. The reader's message and path are omitted.");

    /// <summary>
    /// Key under which a <see cref="JsonException"/> the LIBRARY authored marks itself as
    /// body-free, so <c>SafeDeserialize</c> preserves its message. Visible on
    /// <see cref="Exception.Data"/>, harmlessly — the channels already carry
    /// <c>RemoteStackTrace</c> there.
    /// </summary>
    private const string BodyFreeMessageKey = "AsyncResponse.BodyFreeMessage";

    /// <summary>
    /// A malformed-message failure whose text the library wrote itself: it names only the wire
    /// contract's own property names — <c>SchemaVersion</c>, <c>Success</c>, <c>Payload</c> — and
    /// never a byte of the inbound body, so <c>SafeDeserialize</c> lets it through untouched
    /// instead of replacing it with the position-only failure it builds for the reader's own.
    /// <para>
    /// The distinction is the whole point. <c>System.Text.Json</c>'s own messages quote the body
    /// (<c>Path: $.Payload.Values['…']</c> is built from inbound dictionary keys), so they must be
    /// dropped; ours are the primary operator diagnosis for the commonest malformed-envelope cause
    /// in production — a foreign or mismatched producer writing to the response channel — and
    /// scrubbing them to "failed at line 0, byte position 2" costs the diagnosis while protecting
    /// nothing. Marked rather than subtyped so the exception REMAINS a plain
    /// <see cref="JsonException"/>: every classification (the ingress treats it as permanent, no
    /// retry burn), every <c>catch</c>, and every exact-type assertion keeps working unchanged.
    /// </para>
    /// </summary>
    public static JsonException WireContractFailure(string message)
    {
        var failure = new JsonException(message);
        failure.Data[BodyFreeMessageKey] = true;
        return failure;
    }

    /// <summary>Whether <paramref name="jsonException"/> carries a message the library authored (see <see cref="WireContractFailure"/>).</summary>
    private static bool IsBodyFree(JsonException jsonException) => jsonException.Data.Contains(BodyFreeMessageKey);

    /// <summary>
    /// Builds the body-free parse failure: size plus the JSON coordinates the reader stopped at.
    /// <para>
    /// The inner exception is deliberately NOT the raw <see cref="JsonException"/>. Its message is
    /// not the bounded metadata it looks like: System.Text.Json appends <c>Path: $.&lt;name&gt;</c>
    /// built from the INBOUND property names — including dictionary keys read straight off the
    /// wire, such as a worker envelope's propagated Context — and for a malformed literal it quotes
    /// several raw body characters ("'tru}' is an invalid JSON literal"). Both reach the
    /// application log through the ingress's <c>LogError(ex, …)</c> and, on the response path, the
    /// waiter through SetException, which is exactly what "the library never logs a message body"
    /// forbids. Only the position is carried across; the original is dropped, not chained.
    /// </para>
    /// </summary>
    private static InvalidDataException ParseFailure(string json, JsonException jsonException)
        => ParseFailure(json.Length, "UTF-16 code units", jsonException);

    private static InvalidDataException ParseFailure(int length, string unit, JsonException jsonException)
        => new(
            $"Failed to parse JSON payload ({length} {unit}) at line {Describe(jsonException.LineNumber)}, " +
            $"byte position {Describe(jsonException.BytePositionInLine)}.",
            new JsonException(
                $"The JSON payload is malformed at line {Describe(jsonException.LineNumber)}, " +
                $"byte position {Describe(jsonException.BytePositionInLine)}. " +
                "The reader's own message and path are omitted because they quote the inbound body."));

    /// <summary>
    /// Copies a JSON value from an inbound body into <paramref name="writer"/>, with the same body-free
    /// failure contract as the readers: <see cref="Utf8JsonWriter.WriteRawValue(string, bool)"/> parses
    /// what it copies, and the exception it throws quotes the body.
    /// </summary>
    public static void WriteRawValue(Utf8JsonWriter writer, string json)
    {
        try
        {
            writer.WriteRawValue(json);
        }
        catch (JsonException jsonException)
        {
            throw ParseFailure(json, jsonException);
        }
        catch (ArgumentException)
        {
            // Half a surrogate pair: the text has no UTF-8 form, so it cannot be JSON either.
            throw new InvalidDataException($"The JSON payload ({json.Length} UTF-16 code units) contains text that is not valid Unicode.");
        }
    }

    private static string Describe(long? position)
        => position?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unknown";

    /// <summary>
    /// Defaults to the library's case-insensitive chain options. Caller-supplied options are
    /// honored exactly as the reflection-based overloads honored them: an instance with no
    /// resolver gets the runtime's default reflection resolver bound (that is what
    /// <c>JsonSerializer.Deserialize(json, options)</c> used to do on first use), which throws at
    /// runtime when the app disabled reflection-based serialization — same as before, but without
    /// carrying IL2026/IL3050.
    /// </summary>
    private static JsonSerializerOptions WithResolver(JsonSerializerOptions? options)
    {
        if (options is null)
            return AsyncResponseJson.CaseInsensitive;

        // When reflection is unavailable (trimmed/AOT) the resolver stays null and GetTypeInfo
        // surfaces the actionable register-a-context error instead.
        if (options.TypeInfoResolver is null && JsonSerializer.IsReflectionEnabledByDefault)
            PopulateReflectionResolver(options);

        return options;

        [UnconditionalSuppressMessage("Trimming", "IL2026",
            Justification = "Reachable only when JsonSerializer.IsReflectionEnabledByDefault is true; trimmed and AOT builds substitute the feature switch to false and skip this call.")]
        [UnconditionalSuppressMessage("AOT", "IL3050",
            Justification = "Same guard: never reached under Native AOT.")]
        static void PopulateReflectionResolver(JsonSerializerOptions options)
            => options.MakeReadOnly(populateMissingResolver: true);
    }

    /// <summary>Runs the ThrowIfClearlyNotJson operation.</summary>
    public static void ThrowIfClearlyNotJson(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
            throw new InvalidDataException("Empty message body when JSON was expected.");

        var trimmed = json.AsSpan().TrimStart();

        // Guard against HTML error pages. Size only, never the markup: the classic source of one
        // is a reverse proxy or auth gateway answering in place of the service, and its body is
        // the last thing to copy into a log — it carries session banners, internal hostnames and
        // whatever the gateway decided to echo back. The '<' that triggered this is already the
        // whole diagnosis.
        if (trimmed[0] == '<')
            throw new InvalidDataException($"Received HTML when JSON was expected ({json.Length} UTF-16 code units).");
    }

    /// <summary>UTF-8 counterpart of <see cref="ThrowIfClearlyNotJson(string)"/>: the same two guards over raw bytes.</summary>
    public static void ThrowIfClearlyNotJson(ReadOnlySpan<byte> utf8Json)
    {
        // JSON whitespace is exactly these four ASCII bytes (RFC 8259 §2), so a byte-level trim
        // matches what the reader itself would skip.
        var trimmed = utf8Json.TrimStart("\t\n\r "u8);
        if (trimmed.IsEmpty)
            throw new InvalidDataException("Empty message body when JSON was expected.");

        if (trimmed[0] == (byte)'<')
            throw new InvalidDataException($"Received HTML when JSON was expected ({utf8Json.Length} UTF-8 bytes).");
    }
}
