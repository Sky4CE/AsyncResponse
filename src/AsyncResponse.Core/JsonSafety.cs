using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse;

/// <summary>
/// Defensive JSON helpers for broker ingress payloads. All overloads resolve contract metadata
/// through <see cref="AsyncResponseJson"/> (trim/AOT-safe) instead of the reflection-based
/// serializer entry points; property matching is case-insensitive.
/// <para>
/// <b>No body in any message these throw.</b> These run at the ingress, where every inbound
/// response and worker envelope passes through, and the exceptions they raise are logged
/// (<c>AsyncResponseIngress</c>) and, on the response path, republished through <c>SetException</c>
/// to the waiter. A payload prefix in the message would reach both the application log and a remote
/// consumer, which is exactly what "the library never logs a message body" (docs/security.md) rules
/// out — arguments, tenant/auth baggage, PII and proxy HTML all travel in that first 200
/// characters. What is left is size and JSON position, which locate the fault without disclosing
/// it.
/// </para>
/// <para>
/// The same goes for what the type being read throws: a constructor, a setter or a converter that refuses
/// a value usually quotes it. Such an exception is replaced as well, by one that names the types, the method
/// that threw it and the size.
/// </para>
/// <para>
/// What a getter or a converter throws while the library writes what the application publishes goes back to the
/// application as it is. It is only marked (<see cref="MarkQuoting"/>), and the library's own logs and spans name
/// the type and the method alone (<see cref="ForLog"/>).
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
        catch (Exception refusal) when (MayQuoteTheBody(refusal))
        {
            throw Refused(refusal, json, typeInfo.Type);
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
        catch (Exception refusal) when (MayQuoteTheBody(refusal))
        {
            throw Refused(refusal, utf8Json.Length, "UTF-8 bytes", typeInfo.Type);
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
        catch (Exception refusal) when (MayQuoteTheBody(refusal))
        {
            throw Refused(refusal, json, returnType);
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
        catch (Exception refusal) when (MayQuoteTheBody(refusal))
        {
            throw Refused(refusal, element.GetRawText().Length, "UTF-16 code units", returnType);
        }
    }

    /// <summary>
    /// Whether something else that ended a read, or a write, may have the body in its message. Everything may that
    /// the code of the type at hand had a hand in.
    /// <para>
    /// Not what is wrong with the type itself. The serializer names the type and its members then, and nothing
    /// else tells a developer what to correct. It finds that out while it builds the contract
    /// (<see cref="MarkBodyFree"/>) or only in the middle of a read, for a constructor parameter that matches no
    /// property, say; such an exception is thrown in its own assembly, one of the type's code is not.
    /// </para>
    /// <para>
    /// Nor what the deployment lacks (<see cref="SaysWhatIsMissing"/>). And not a shortage of memory, which says
    /// nothing about the body: taken for a broken one, it would have a message acknowledged that can be read.
    /// </para>
    /// </summary>
    private static bool MayQuoteTheBody(Exception exception)
        => exception is not OutOfMemoryException
           && !IsBodyFree(exception)
           && !SaysWhatIsMissing(exception)
           && !(exception.GetType() == typeof(InvalidOperationException) && exception.Source == SerializerAssembly);

    private const string SerializerAssembly = "System.Text.Json";

    /// <summary>
    /// Whether the runtime names a type, a member or a library that a method uses and that is not there. The assembly
    /// it should be in is missing, or older than the one the application was built with, and somebody who learns no more
    /// than the exception's type looks for the fault in the payload.
    /// <para>
    /// The runtime raises it for the method that cannot run, which therefore comes first in the stack trace. One of the
    /// runtime's own methods comes first where code has looked something up by a name, and that name can be from the body.
    /// </para>
    /// </summary>
    private static bool SaysWhatIsMissing(Exception exception)
        => exception switch
        {
            TypeLoadException or MissingMemberException or BadImageFormatException => true,

            // Here the runtime puts the full name of an assembly, and everybody else the path of a file.
            FileNotFoundException { FileName: var name } => IsAssemblyName(name),
            FileLoadException { FileName: var name } => IsAssemblyName(name),
            _ => false
        } && OriginOf(exception) is { InTheRuntime: false };

    private static bool IsAssemblyName(string? name) => name is not null && name.Contains(", Version=", StringComparison.Ordinal);

    /// <summary>
    /// Whether a read has failed for want of something in this process, and not because of what was read: memory, an assembly
    /// or its right version, a type or a member in it, or a type whose static constructor has failed, which the runtime does
    /// not run again. Another process may read the same text. The cause behind an exception counts like the exception.
    /// <para>
    /// A look-up by a name from the body can fail with the same types, and fails everywhere. The place tells the two apart
    /// (<see cref="SaysWhatIsMissing"/>), and where that says nothing, the body is what is wrong.
    /// </para>
    /// </summary>
    public static bool IsFaultOfThisProcess(Exception exception)
    {
        for (var cause = exception; cause is not null; cause = cause.InnerException)
        {
            if (cause is OutOfMemoryException or TypeInitializationException
                || IsMarked(cause, ProcessFaultKey)
                || SaysWhatIsMissing(cause)
                || (IsBodyFree(cause) && cause is TypeLoadException or MissingMemberException or BadImageFormatException or FileNotFoundException or FileLoadException))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Key under which an exception is marked that stands for one of this process's faults (<see cref="IsFaultOfThisProcess"/>).</summary>
    private const string ProcessFaultKey = "AsyncResponse.FaultOfThisProcess";

    /// <summary>
    /// Keeps on <paramref name="replacement"/>, which has no inner exception, whether <paramref name="replaced"/> was a fault of this
    /// process.
    /// </summary>
    private static InvalidDataException InPlaceOf(Exception replaced, InvalidDataException replacement)
    {
        if (IsFaultOfThisProcess(replaced))
            Mark(replacement, ProcessFaultKey);
        return replacement;
    }

    /// <summary>Where an exception was thrown.</summary>
    /// <param name="Method">The innermost method that is not one of the runtime's own, or theirs when there is no other.</param>
    /// <param name="InTheRuntime">Whether one of the runtime's own methods threw it.</param>
    private readonly record struct Origin(string Method, bool InTheRuntime);

    /// <summary>
    /// Finds the place in the exception's stack trace. <c>null</c> when that does not tell, for one because the method was
    /// inlined or trimmed away.
    /// </summary>
    private static Origin? OriginOf(Exception exception)
    {
        try
        {
            Origin? innermost = null;
            foreach (var frame in new StackTrace(exception, fNeedFileInfo: false).GetFrames())
            {
                if (MethodOf(frame) is not { } method)
                    continue;

                // The library's reader or writer. What comes behind it is whoever called that.
                if (method.Assembly == LibraryAssembly)
                    break;

                // A guard (ArgumentNullException.ThrowIfNull) or a parser says nothing about the place. Its caller does.
                var isRuntimes = method.Assembly.StartsWith("System.", StringComparison.Ordinal);
                innermost ??= new Origin(method.Name, isRuntimes);
                if (!isRuntimes)
                    return innermost.Value with { Method = method.Name };
            }

            return innermost;
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static readonly string LibraryAssembly = typeof(JsonSafety).Assembly.GetName().Name!;

    /// <summary>The full name of a frame's method and the simple name of its assembly.</summary>
#if NET9_0_OR_GREATER
    private static (string Name, string Assembly)? MethodOf(StackFrame frame)
        => DiagnosticMethodInfo.Create(frame) is { } method
            ? ($"{method.DeclaringTypeName}.{method.Name}", SimpleName(method.DeclaringAssemblyName))
            : null;
#else
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "A frame whose method was trimmed away is passed over; the name only helps to find the place.")]
    private static (string Name, string Assembly)? MethodOf(StackFrame frame)
    {
        if (frame.GetMethod() is not { } method)
            return null;

        // Without the arguments of a generic type, whose full name spells out their assemblies.
        var type = method.DeclaringType;
        if (type is { IsConstructedGenericType: true })
            type = type.GetGenericTypeDefinition();
        return ($"{type?.FullName}.{method.Name}", SimpleName(method.Module.Assembly.FullName ?? string.Empty));
    }
#endif

    private static string SimpleName(string assemblyName)
        => assemblyName.IndexOf(',') is var end and >= 0 ? assemblyName[..end] : assemblyName;

    /// <summary>
    /// What can be said of an exception whose message can quote the payload: its type and place, and those of the cause
    /// behind it. Types and methods come from the code, never from a value.
    /// </summary>
    private static string Outline(Exception exception)
    {
        var cause = exception;
        while (cause.InnerException is { } inner)
            cause = inner;

        return ReferenceEquals(cause, exception) ? TypeAndPlace(exception) : $"{TypeAndPlace(exception)}, caused by {TypeAndPlace(cause)}";

        static string TypeAndPlace(Exception exception)
            => OriginOf(exception) is { } origin ? $"{exception.GetType()} in {origin.Method}" : exception.GetType().ToString();
    }

    /// <summary>For the readers of text: what is no valid Unicode fails before anything of it is read.</summary>
    private static InvalidDataException Refused(Exception refusal, string json, Type type)
        => PortableText.IndexOfIllFormedUtf16(json) < 0
            ? Refused(refusal, json.Length, "UTF-16 code units", type)
            : NotUnicode(json);

    private static InvalidDataException Refused(Exception refusal, int length, string unit, Type type)
        => InPlaceOf(refusal, new InvalidDataException(
            $"Cannot deserialize JSON payload ({length} {unit}) as '{type}': {Outline(refusal)}. " +
            "The exception's message is omitted because it can quote the payload."));

    /// <summary>Half a surrogate pair: the text has no UTF-8 form, so it cannot be JSON either.</summary>
    private static InvalidDataException NotUnicode(string json)
        => new($"The JSON payload ({json.Length} UTF-16 code units) contains text that is not valid Unicode.");

    // STJ appends body-derived paths to NotSupportedException too (for example a missing
    // polymorphic discriminator). Never chain it. Resolve metadata before the reader's try
    // block so safe AOT registration guidance remains actionable — and where metadata is only
    // resolved INSIDE the read (the response envelope's converter resolves its payload type
    // there), STJ re-wraps the guidance with the reader's path appended: rethrow the library's
    // own guidance from the chain, which names the TYPE and never a byte of the body, instead of
    // replacing it with the generic message below.
    private static Exception Unsupported(NotSupportedException notSupported, int length, string unit)
        => (Exception?)AsyncResponseJson.FindRegistrationGuidance(notSupported) ?? InPlaceOf(notSupported, UnsupportedPayload(length, unit));

    private static InvalidDataException UnsupportedPayload(int length, string unit)
        => new($"Cannot deserialize JSON payload ({length} {unit}): an unsupported value or missing type discriminator was encountered. The reader's message and path are omitted.");

    /// <summary>
    /// Key under which an exception is marked as body-free, so <c>SafeDeserialize</c> preserves it: a
    /// <see cref="JsonException"/> the LIBRARY authored, and what a type's contract ran into while it was
    /// built. Visible on <see cref="Exception.Data"/>, harmlessly — the channels already carry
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
    /// nothing. Marked rather than subtyped, so the exception REMAINS a plain
    /// <see cref="JsonException"/> to every classification (the ingress treats it as permanent, no
    /// retry burn), every <c>catch</c>, and every exact-type assertion.
    /// </para>
    /// </summary>
    public static JsonException WireContractFailure(string message)
    {
        var failure = new JsonException(message);
        failure.Data[BodyFreeMessageKey] = true;
        return failure;
    }

    /// <summary>
    /// Marks an exception that came up before any of the body was looked at, and returns <c>false</c>, so it
    /// can end an exception filter that marks what passes by and catches nothing. Building a type's contract
    /// throws such exceptions, also in the middle of a read (the response envelope asks for its payload's
    /// contract there). They say what is wrong with the type, and nothing else does.
    /// </summary>
    public static bool MarkBodyFree(Exception exception)
    {
        Mark(exception, BodyFreeMessageKey);
        return false;
    }

    /// <summary>Whether <paramref name="exception"/> is marked (see <see cref="WireContractFailure"/> and <see cref="MarkBodyFree"/>).</summary>
    private static bool IsBodyFree(Exception exception) => IsMarked(exception, BodyFreeMessageKey);

    /// <summary>Key under which an exception is marked that ended the writing of the application's data.</summary>
    private const string QuotingMessageKey = "AsyncResponse.MessageMayQuotePayload";

    /// <summary>
    /// Marks an exception that ends the writing of the application's data, unless its message is known to be free of
    /// that data. Returns <c>false</c>, for an exception filter that catches nothing: the application gets its own
    /// exception, as it is. Every place of the library that logs it or puts it into a span asks <see cref="ForLog"/> or
    /// <see cref="DescriptionForLog"/> first.
    /// </summary>
    public static bool MarkQuoting(Exception exception)
    {
        if (MayQuoteTheBody(exception))
            Mark(exception, QuotingMessageKey);
        return false;
    }

    /// <summary>What to log for <paramref name="exception"/>: itself, or for a marked one a stand-in without the payload.</summary>
    public static Exception ForLog(Exception exception)
        => !IsMarked(exception, QuotingMessageKey)
            ? exception
            : (Exception?)AsyncResponseJson.FindRegistrationGuidance(exception) ?? new InvalidDataException(DescriptionForLog(exception));

    /// <summary>The text that stands for the message of a marked exception; <c>null</c> for any other, whose message can be shown.</summary>
    public static string? DescriptionForLog(Exception exception)
        => !IsMarked(exception, QuotingMessageKey)
            ? null
            : AsyncResponseJson.FindRegistrationGuidance(exception)?.Message
              ?? $"The payload cannot be written: {Outline(exception)}. The exception's message is omitted because it can quote the payload.";

    /// <summary>An exception type that refuses the mark is treated like one without.</summary>
    private static void Mark(Exception exception, string key)
    {
        try
        {
            exception.Data[key] = true;
        }
        catch
        {
        }
    }

    private static bool IsMarked(Exception exception, string key)
    {
        try
        {
            return exception.Data.Contains(key);
        }
        catch
        {
            return false;
        }
    }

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
        => InPlaceOf(jsonException, new InvalidDataException(
            $"Failed to parse JSON payload ({length} {unit}) at line {Describe(jsonException.LineNumber)}, " +
            $"byte position {Describe(jsonException.BytePositionInLine)}.",
            new JsonException(
                $"The JSON payload is malformed at line {Describe(jsonException.LineNumber)}, " +
                $"byte position {Describe(jsonException.BytePositionInLine)}. " +
                "The reader's own message and path are omitted because they quote the inbound body.")));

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
            throw NotUnicode(json);
        }
    }

    private static string Describe(long? position)
        => position?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unknown";

    /// <summary>
    /// Defaults to the library's case-insensitive chain options. Caller-supplied options are
    /// honored as the reflection-based overloads honor them: an instance with no resolver gets the
    /// runtime's default reflection resolver bound, as
    /// <c>JsonSerializer.Deserialize(json, options)</c> does on first use, but without carrying
    /// IL2026/IL3050. In an app that disabled reflection-based serialization it gets none, and the
    /// metadata lookup throws.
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
