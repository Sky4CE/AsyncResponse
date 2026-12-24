using System.Diagnostics.CodeAnalysis;
using System.Text;

namespace AsyncResponse;

/// <summary>
/// The one bound on operator-facing text entering a ledger (<see cref="FlowState.LastMessage"/>,
/// <see cref="FlowStepState.Message"/>). That text comes from exceptions — a remote system's
/// message, an <see cref="AggregateException"/> joining thousands of inner ones — and nothing else
/// limits it. Stored whole, a message larger than the store's size budget would make the write that
/// records a failure the write the store refuses: the run would never reach
/// <see cref="FlowRunStatus.Failed"/>, its parent would keep waiting, and every redelivery would
/// fail the same way. The full message still reaches the logs and the execution's activity.
/// </summary>
internal static class FlowLedgerText
{
    /// <summary>The longest message a ledger stores, in UTF-16 code units, marker included.</summary>
    internal const int MaxMessageLength = 8 * 1024;

    /// <summary>What a cut message ends in.</summary>
    internal const string TruncationMarker = "… [message truncated by AsyncResponse]";

    /// <summary>
    /// <paramref name="message"/> as a ledger stores it: unchanged up to
    /// <see cref="MaxMessageLength"/>, otherwise cut — never inside a surrogate pair — and ending in
    /// <see cref="TruncationMarker"/>. Text that is already capped comes back unchanged, so a message
    /// copied from one ledger into another (a failed child's into its parent's step) is marked once.
    /// <para>
    /// A message that arrives with half a surrogate pair in it — cut mid-character by whoever sent it —
    /// has no UTF-8 form, and what the serializer does with one is no reason for a failure to go
    /// unrecorded. The half is replaced with U+FFFD, one unit for one, as an encoder would.
    /// </para>
    /// </summary>
    [return: NotNullIfNotNull(nameof(message))]
    internal static string? Cap(string? message)
    {
        if (message is null)
            return null;

        var text = message.Length <= MaxMessageLength
            ? message
            : string.Concat(PortableText.TruncateWellFormed(message, MaxMessageLength - TruncationMarker.Length), TruncationMarker);

        return PortableText.IndexOfIllFormedUtf16(text) < 0
            ? text
            : Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(text));
    }

    /// <summary>
    /// What a ledger records of <paramref name="exception"/>: its message, capped — or its type name
    /// when the <see cref="Exception.Message"/> override throws or returns <c>null</c>, so recording a
    /// failure cannot fail itself.
    /// </summary>
    internal static string Describe(Exception exception)
        => Cap(AsyncResponseDiagnostics.SafeDescription(exception, exception.GetType().Name));

    /// <summary>
    /// The first half of <paramref name="text"/>, marked as cut, or <c>null</c> where so little would say nothing.
    /// For the record of a failure in a ledger that has reached its store's size limit: refused like any other
    /// write, it would leave the run <see cref="FlowRunStatus.Running"/>. So it is offered again with less and less
    /// text, and in the end with none. The log has the whole of it.
    /// </summary>
    internal static string? Halve(string text) => Cut(text, text.Length / 2);

    /// <summary>
    /// The beginning of a <paramref name="text"/> that is longer than <paramref name="length"/> UTF-16 code units, cut
    /// to that many and marked. <c>null</c> where so few would say nothing.
    /// </summary>
    internal static string? Cut(string text, int length)
    {
        const string cut = "...";
        const int shortest = 16;
        return length < shortest ? null : PortableText.TruncateWellFormed(text, length - cut.Length) + cut;
    }
}
