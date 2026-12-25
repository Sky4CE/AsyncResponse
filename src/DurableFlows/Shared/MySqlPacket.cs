using System.Data.Common;
using System.Net.Sockets;
using System.Text;

namespace AsyncResponse.DurableFlows.Internal;

/// <summary>
/// How large a ledger may be on MySQL and MariaDB, where the whole statement that carries it has to fit the server's
/// <c>max_allowed_packet</c>. For the MySQL store, which knows the limit beforehand, and for the EF Core store, which
/// asks for it when a write has failed.
/// </summary>
internal static class MySqlPacket
{
    /// <summary>
    /// Bytes of every statement kept free for everything but the ledger: the statement text, the
    /// flow id (up to 400 characters, four UTF-8 bytes each, escaped), the lease id and the
    /// protocol framing. A few KiB in practice; 64 KiB leaves room for all of it.
    /// </summary>
    public const long StatementHeadroomBytes = 64 * 1024;

    /// <summary>The packet of the servers with the smallest default. A ledger that fits it was not refused for its size.</summary>
    private const long SmallestDefault = 1024 * 1024;

    /// <summary>
    /// The bytes one INSERT or UPDATE can spend on the ledger under <paramref name="maxAllowedPacket"/>,
    /// measured the way it travels (<see cref="EscapedBytes"/>). 0 when the packet leaves no room at all.
    /// </summary>
    public static long LedgerBudget(long maxAllowedPacket)
        => maxAllowedPacket > StatementHeadroomBytes ? maxAllowedPacket - StatementHeadroomBytes : 0;

    /// <summary>
    /// The size <paramref name="stateJson"/> occupies in the statement: MySqlConnector sends an
    /// unprepared command's parameters inline, escaped, so every quote and backslash is doubled
    /// (a JSON ledger is full of backslashes — a step result is JSON inside a JSON string). The
    /// exact count, not a worst-case bound: halving the budget instead would refuse ledgers that
    /// fit, those of running flows included.
    /// </summary>
    /// <param name="stateJson">The ledger.</param>
    /// <param name="noBackslashEscapes">
    /// Whether the connection string sets <c>No Backslash Escapes=true</c>, for a server running
    /// <c>sql_mode=NO_BACKSLASH_ESCAPES</c>. The client doubles the quotes alone then, and each backslash counts once.
    /// </param>
    public static long EscapedBytes(string stateJson, bool noBackslashEscapes = false)
    {
        long escapes = 0;
        foreach (var c in stateJson)
        {
            if (c is '\'' || (c is '\\' && !noBackslashEscapes))
                escapes++;
        }

        return Encoding.UTF8.GetByteCount(stateJson) + escapes;
    }

    /// <summary>
    /// Whether a ledger of <paramref name="escapedBytes"/> may be what a write has failed for. The server says so (1153)
    /// and closes the connection, but a client that is still sending by then sees no more than a connection that broke.
    /// So this is a reason to ask the server for its limit, and no proof.
    /// </summary>
    public static bool MayHaveRefused(Exception? failure, long escapedBytes)
    {
        if (escapedBytes <= LedgerBudget(SmallestDefault))
            return false;

        for (; failure is not null; failure = failure.InnerException)
        {
            // 08S01, a failed link, is the state that 1153 has.
            if (failure is IOException or SocketException or DbException { SqlState: "08S01" }
                || failure.Message.Contains("max_allowed_packet", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The refusal of a ledger over <paramref name="budget"/>. Its text goes on with "MaxStateBytes limit of N bytes".
    /// Nobody configured this one and raising the option changes nothing, so the server's variable, its value and what
    /// lifts it come first.
    /// </summary>
    public static FlowStateTooLargeException TooLarge(string flowId, long escapedBytes, long budget, string remedy)
        => new(
            flowId,
            escapedBytes,
            budget,
            $"MySQL server's max_allowed_packet ({budget + StatementHeadroomBytes} bytes, {StatementHeadroomBytes} of them kept free for the rest of the statement; " +
            $"the ledger counts as sent, escaped). {remedy} to lift the resulting");
}
