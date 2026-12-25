using System.Net.Sockets;
using Npgsql;

namespace AsyncResponse.Internal;

/// <summary>
/// Classifies PostgreSQL errors worth retrying: those that say the server cannot take the statement
/// now, not that the statement is wrong. Npgsql curates most of the set through
/// <see cref="NpgsqlException.IsTransient"/> (connection breaks, serialization/deadlock SQLSTATEs,
/// admin shutdowns, exhausted resources), so this only adds what the driver leaves out and excludes
/// cancellation. Source-linked into the PostgreSQL channel, transport and flow-store packages (separate
/// packages cannot share compiled code), so both retry the same set.
/// </summary>
internal static class PostgreSqlTransientFaults
{
    /// <summary>
    /// The predicate the retry loops pass to <c>AsyncResponseRetry</c>. Cancellation is excluded
    /// first: a token trip is the caller's decision, never a fault to retry. Npgsql reports one as an
    /// <see cref="OperationCanceledException"/> although the server answered it with 57014, so a
    /// 57014 that gets here is the server's own.
    /// </summary>
    public static bool IsTransient(Exception exception) => exception switch
    {
        OperationCanceledException => false,
        TimeoutException => true,
        ReadOnlyServerException => true, // a question that a former primary was asked
        PostgresException server => server.IsTransient || CannotTakeItNow(server.SqlState),
        NpgsqlException driver => driver.IsTransient || NoHostIsUsable(driver),
        SocketException => true, // as it is: from an open whose connection was accepted and closed again at once
        _ => false
    };

    /// <summary>
    /// The SQLSTATEs Npgsql calls permanent although they say nothing about the statement. Each ends
    /// it before it took effect, or (08P01) leaves that open as any broken connection does.
    /// </summary>
    private static bool CannotTakeItNow(string sqlState) => sqlState is
        PostgresErrorCodes.ReadOnlySqlTransaction // 25006, a former primary that is a standby now, reached over a pooled connection or a name that has not moved yet
        or PostgresErrorCodes.QueryCanceled       // 57014, the server's statement_timeout; the driver's own command timeout is transient already
        or "25P04"                                // transaction_timeout, the same for a transaction (PostgreSQL 17)
        or PostgresErrorCodes.ProtocolViolation;  // 08P01, the code PgBouncer gives most of its own errors, a lost or unreachable server among them

    /// <summary>
    /// Whether an open on a multi-host data source failed because no host qualified, which is what a
    /// failover looks like until there is a new primary. The driver calls neither of its two exceptions
    /// for that transient. One wraps the hosts' own errors in an <see cref="AggregateException"/>: one
    /// host that is away is enough, because it may be the primary, while a login they all refuse stays a
    /// refused login. The other, for "none of them is the primary", has no cause and nothing else to tell
    /// it by than its text, a literal in the driver that is not localized (a test pins it).
    /// </summary>
    private static bool NoHostIsUsable(NpgsqlException exception)
        => exception.InnerException is AggregateException hosts
            ? hosts.InnerExceptions.Any(IsTransient)
            : exception is { InnerException: null, Message: { } message } && message.StartsWith("No suitable host was found", StringComparison.Ordinal);
}
