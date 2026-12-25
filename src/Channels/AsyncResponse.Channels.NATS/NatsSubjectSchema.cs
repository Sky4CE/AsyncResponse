using System.Text;

namespace AsyncResponse.Channels.NATS;

/// <summary>
/// The single source of truth for NATS subject and Key-Value key shapes used by the channel and the
/// recovery store. Correlation ids are arbitrary strings, but NATS subject tokens and KV keys accept
/// only a restricted character set, so ids are encoded with URL-safe Base64 (alphabet
/// <c>A–Z a–z 0–9 - _</c>, no padding) — every character of which is legal in both a subject token
/// and a KV key. Subject/key shapes are a storage contract: changing them orphans in-flight recovery
/// state.
/// </summary>
internal sealed class NatsSubjectSchema(string _subjectPrefix)
{
    /// <summary>The response subject a waiter subscribes to and a publisher requests on.</summary>
    public string ResponseSubject(string correlationId) => $"{_subjectPrefix}.response.{Encode(correlationId)}";

    /// <summary>Stands for every response subject: they differ in the last token only.</summary>
    public string AnyResponseSubject => $"{_subjectPrefix}.response.*";

    /// <summary>A subject beside <paramref name="responseSubject"/> that no waiter uses, a new one each time.</summary>
    public static string UnusedBeside(string responseSubject)
        => $"{responseSubject.AsSpan(0, responseSubject.LastIndexOf('.') + 1)}nobody-{Guid.NewGuid():N}";

    /// <summary>
    /// Whether <paramref name="captured"/>, a subject of a stream's configuration, covers everything
    /// <paramref name="subject"/> stands for. In both, <c>*</c> stands for exactly one token; a
    /// trailing <c>&gt;</c> stands for one or more.
    /// </summary>
    public static bool Captures(string captured, string subject)
    {
        var capturedTokens = captured.Split('.');
        var tokens = subject.Split('.');
        for (var i = 0; i < capturedTokens.Length; i++)
        {
            if (capturedTokens[i] == ">")
                return i < tokens.Length;
            if (i >= tokens.Length || (capturedTokens[i] != "*" && capturedTokens[i] != tokens[i]))
                return false;
        }

        return capturedTokens.Length == tokens.Length;
    }

    /// <summary>The Key-Value key under which a correlation id's recovery state is stored.</summary>
    public static string RecoveryKey(string correlationId) => Encode(correlationId);

    /// <summary>
    /// Recovers the original correlation id from a recovery Key-Value key. Returns the key verbatim
    /// when it is not valid encoded content (e.g. a key written by an older/foreign producer).
    /// </summary>
    public static string CorrelationIdFromRecoveryKey(string recoveryKey) => Decode(recoveryKey) ?? recoveryKey;

    /// <summary>
    /// UTF-8 that FAILS on ill-formed input instead of substituting U+FFFD, in both directions.
    /// The default encoder's substitution is a correctness problem at this particular boundary: the
    /// bytes it produces are the subject a waiter subscribes to and the key its recovery state is
    /// stored under, so two ids the engine considers different — an unpaired surrogate and a
    /// literal U+FFFD — would share one subject and one key, and one conversation's response would
    /// reach the other's waiter. Validation rejects such ids at the public boundary; this makes the
    /// collision unreachable from anywhere else, including ids read back from an older store.
    /// </summary>
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>
    /// Encodes an arbitrary string to a NATS-safe token using URL-safe Base64 without padding.
    /// Implemented over <see cref="Convert.ToBase64String(byte[])"/> so it works identically on every
    /// target framework.
    /// </summary>
    public static string Encode(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);

        var base64 = Convert.ToBase64String(StrictUtf8.GetBytes(value));
        // '+' and '/' are illegal in NATS subject tokens / KV keys; '=' padding is dropped.
        return base64.Replace('+', '-').Replace('/', '_').TrimEnd('=');
    }

    /// <summary>Decodes a token produced by <see cref="Encode"/>, or returns <c>null</c> when it is not decodable.</summary>
    public static string? Decode(string token)
    {
        if (string.IsNullOrEmpty(token))
            return null;

        var base64 = token.Replace('-', '+').Replace('_', '/');
        switch (base64.Length % 4)
        {
            case 2: base64 += "=="; break;
            case 3: base64 += "="; break;
            case 1: return null; // never produced by Encode
        }

        try
        {
            return StrictUtf8.GetString(Convert.FromBase64String(base64));
        }
        catch (Exception exception) when (exception is FormatException or DecoderFallbackException)
        {
            // Not base64, or base64 of something that is not UTF-8 — either way a key this schema
            // did not write. Callers fall back to treating the key verbatim.
            return null;
        }
    }
}
