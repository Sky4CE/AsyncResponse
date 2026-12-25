using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace AsyncResponse;

/// <summary>
/// The ids that the engine chooses for a child flow whose step does not name one. All runs share one namespace, so an
/// id can be taken: by whoever may choose the id of a run, and by the child of another parent, since step <c>b:c</c> of
/// <c>a</c> and step <c>c</c> of <c>a:b</c> make the same one. That is nothing the parent could help, so its child gets
/// another id.
/// </summary>
internal static class ChildFlowIds
{
    /// <summary>
    /// How many ids are tried. From the third on they are random, and nobody is quicker with those: a store that still
    /// says that they are taken is wrong.
    /// </summary>
    public const int MaxChoices = 8;

    private const int SuffixDigits = 16;

    /// <summary>
    /// The id that a child gets if it is free: <c>{parentFlowId}:{stepName}</c>. Without the invisible characters that an id must
    /// not hold (<see cref="PortableText.IsControl"/>): the parent may be stored under an id with one, which an older build has
    /// accepted, and it can start its child all the same.
    /// </summary>
    public static string FirstChoice(string parentFlowId, string stepName)
    {
        var id = $"{parentFlowId}:{stepName}";
        return PortableText.IndexOfControlCharacter(id) < 0 ? id : string.Concat(id.Where(static unit => !PortableText.IsControl(unit)));
    }

    /// <summary>
    /// The id to try once <paramref name="taken"/> ids for the child of <paramref name="stepName"/> have turned out to be
    /// taken: the first choice, shortened where that is necessary, <c>~</c> and 16 hexadecimal digits.
    /// <para>
    /// The digits of the second choice are derived, so an execution that comes after a crash finds the child that the one
    /// before had created. They depend on the instant at which the parent was started, which nobody can foresee. But it
    /// can be read in the parent's ledger, so the ids after that are random.
    /// </para>
    /// </summary>
    public static string NextChoice(FlowState parent, string stepName, int taken)
    {
        var first = FirstChoice(parent.FlowId!, stepName);
        var suffix = "~" + (taken < 2 ? Derived(parent, first) : Guid.NewGuid().ToString("N")[..SuffixDigits]);

        var readable = PortableText.TruncateWellFormed(first, DurableFlowOptions.MaxFlowIdLength - suffix.Length);
        while (Encoding.UTF8.GetByteCount(readable) > DurableFlowOptions.MaxFlowIdBytes - suffix.Length)
            readable = PortableText.TruncateWellFormed(readable, readable.Length - 1);
        return readable + suffix;
    }

    private static string Derived(FlowState parent, string firstChoice)
    {
        var startedAt = parent.CreatedAtUtc is { } created
            ? (created.Kind is DateTimeKind.Local ? created.ToUniversalTime() : created).Ticks
            : 0;

        // The length says where the parent's id ends and the step's name begins, which the id alone does not.
        var text = string.Create(CultureInfo.InvariantCulture, $"{parent.FlowId!.Length}|{firstChoice}|{startedAt}");
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)), 0, SuffixDigits / 2).ToLowerInvariant();
    }
}
