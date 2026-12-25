namespace AsyncResponse;

/// <summary>
/// Text rules shared by the two identifier contracts — correlation ids
/// (<see cref="AsyncResponseChannelOptions.CorrelationIdNotPortable"/>) and flow ids
/// (<c>FlowStateConcurrency.FlowIdNotPortable</c>). They are checked in one place because an
/// identifier crosses the same boundaries either way: it is encoded to UTF-8 for a subject, a key,
/// or a column, and compared ordinally by the engine on the way back.
/// </summary>
internal static class PortableText
{
    /// <summary>
    /// Finds the first ill-formed UTF-16 code unit — an unpaired surrogate — or <c>-1</c> when the
    /// string is well-formed.
    /// <para>
    /// A .NET <see cref="string"/> can hold one, and it is not merely exotic: every UTF-8 encoder
    /// in the framework defaults to REPLACING it with U+FFFD rather than failing. That silent
    /// substitution is what makes an unpaired surrogate dangerous here rather than merely invalid.
    /// Two ids the engine considers different — a lone <c>U+D800</c> and a literal <c>U+FFFD</c> —
    /// encode to identical bytes, so they collide on anything derived from those bytes: a NATS
    /// subject, a recovery key, a hash. One conversation's response then reaches the other's
    /// waiter, which is exactly the failure the ordinal-identity contract exists to prevent.
    /// </para>
    /// </summary>
    internal static int IndexOfIllFormedUtf16(string value)
    {
        for (var index = 0; index < value.Length; index++)
        {
            if (!char.IsSurrogate(value[index]))
                continue;

            // A high surrogate followed by a low one is a well-formed pair: skip both.
            if (char.IsHighSurrogate(value[index])
                && index + 1 < value.Length
                && char.IsLowSurrogate(value[index + 1]))
            {
                index++;
                continue;
            }

            // Anything else is unpaired: a high surrogate at the end or before a non-low unit, or
            // a low surrogate with no high unit before it.
            return index;
        }

        return -1;
    }

    /// <summary>
    /// Whether <paramref name="unit"/> is a control character, a line or paragraph separator (U+2028, U+2029), or a control
    /// of the writing direction: U+061C, U+200E, U+200F, U+202A to U+202E, or U+2066 to U+2069. NOT all of Unicode's format
    /// characters: the zero-width joiner is one as well, and composed emoji, which an id may hold, are made with it.
    /// </summary>
    internal static bool IsControl(char unit)
        => char.IsControl(unit)
           || unit is (char)0x061C or (char)0x200E or (char)0x200F
               or >= (char)0x2028 and <= (char)0x202E
               or >= (char)0x2066 and <= (char)0x2069;

    /// <summary>
    /// Finds the first control character in the sense of <see cref="IsControl"/>, so a separator or a control of the writing
    /// direction as well, or <c>-1</c> when there is none.
    /// <para>
    /// An id that was accepted is written into log lines as it is. There, one of these characters would start a line of its
    /// own, or turn the rest of the line round. Nobody sees them either: an id that caught one when it was copied from a web
    /// page looks like the id without it, and never matches it.
    /// </para>
    /// <para>
    /// U+0000 in particular is rejected outright by PostgreSQL's <c>text</c> type (SQLSTATE 22021, "invalid byte sequence for
    /// encoding UTF8: 0x00") while SQL Server's <c>nvarchar</c> stores it happily, so an id
    /// carrying one exists on one store and fails at its first write on another — the opposite of
    /// portable, and diagnosed only as an opaque driver error far from the call site.
    /// </para>
    /// </summary>
    internal static int IndexOfControlCharacter(string value)
    {
        for (var index = 0; index < value.Length; index++)
        {
            if (IsControl(value[index]))
                return index;
        }

        return -1;
    }

    /// <summary>The rejection message for what <see cref="IndexOfControlCharacter"/> finds, worded for the given kind of id.</summary>
    internal static string ControlCharacterRejection(string kind, string excerpt, char offending, int index)
        => $"{kind} '{excerpt}' contains the character \\u{(int)offending:x4} at index {index}. An id must not hold control characters, " +
            "line or paragraph separators (U+2028, U+2029) or controls of the writing direction (U+061C, U+200E, U+200F, U+202A to " +
            "U+202E, U+2066 to U+2069). They are invisible and often come along with copied text, they break or reorder every log line " +
            "that names the id, and PostgreSQL rejects U+0000 in a text column, where SQL Server stores it. Use a printable id.";

    /// <summary>
    /// The longest prefix of <paramref name="value"/> that fits <paramref name="maxLength"/> UTF-16
    /// code units WITHOUT ending inside a surrogate pair — one unit shorter than the budget when
    /// the pair straddles it. <c>value[..maxLength]</c> keeps the high surrogate and drops its low
    /// half; every UTF-8 encoder then substitutes U+FFFD for the orphan (see
    /// <see cref="IndexOfIllFormedUtf16"/>), silently corrupting the text at the cut — or, under a
    /// strict encoder, failing the write that carried it. Every length-capped diagnostic string
    /// (id excerpts, dead-letter reasons, generated consumer names) is cut here. A surrogate that
    /// was already unpaired in the input is not repaired: this never makes text worse, it only
    /// refuses to break a pair that was whole.
    /// </summary>
    internal static string TruncateWellFormed(string value, int maxLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxLength);
        if (value.Length <= maxLength)
            return value;

        var cut = maxLength;
        if (cut > 0 && char.IsHighSurrogate(value[cut - 1]) && char.IsLowSurrogate(value[cut]))
            cut--;

        return value[..cut];
    }

    /// <summary>The rejection message for an unpaired surrogate, worded for the given kind of id.</summary>
    internal static string IllFormedUtf16Rejection(string kind, string excerpt, char offending, int index)
        => $"{kind} '{excerpt}' is not well-formed UTF-16: the code unit at index {index} (\\u{(int)offending:x4}) is an unpaired " +
            "surrogate. Encoders substitute U+FFFD for it rather than failing, so this id and one containing a literal U+FFFD " +
            "produce identical bytes — and therefore the same NATS subject, recovery key, and stored value — while the engine " +
            "compares them ordinally and treats them as two different conversations. Send a well-formed id.";
}
