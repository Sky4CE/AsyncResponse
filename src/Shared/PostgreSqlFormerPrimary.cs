using Npgsql;

namespace AsyncResponse.Internal;

/// <summary>
/// The way out after a failover behind an address that moves with the primary (a cluster endpoint, a DNS
/// name). Connections opened before the address moved lead to the former primary, which is back as a
/// readable standby. It refuses every write and keeps answering reads, so the pool takes these connections
/// for good and hands them out again, for as long as they live: an hour by default. Emptying the pool sends
/// the next connection where the address leads by then.
/// <para>
/// Every statement of the PostgreSQL channel, transport and flow store goes through <see cref="LeaveOn"/>.
/// Whoever acts on "there is none" asks with <see cref="IsReadOnlySql"/> in the same round trip whether the
/// server may say so. Source-linked into the three packages.
/// </para>
/// </summary>
internal sealed class PostgreSqlFormerPrimary(NpgsqlDataSource dataSource)
{
    /// <summary>
    /// How often the pool may be emptied. It may be the application's own, and until the address has moved
    /// the new connections lead to the same server.
    /// </summary>
    internal static readonly TimeSpan PoolClearInterval = TimeSpan.FromSeconds(10);

    /// <summary>One boolean: whether this server takes no writes. For a second result set behind a question.</summary>
    public const string IsReadOnlySql = "SELECT pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean;";

    private readonly Throttle _clears = new(PoolClearInterval);

    /// <summary>
    /// Empties the pool when <paramref name="exception"/> is a write refused as read-only. Always
    /// <c>false</c>, for an exception filter that passes everything on: <c>catch (Exception ex) when (formerPrimary.LeaveOn(ex)) { throw; }</c>.
    /// </summary>
    public bool LeaveOn(Exception exception)
    {
        if (exception is PostgresException { SqlState: PostgresErrorCodes.ReadOnlySqlTransaction })
            Leave();
        return false;
    }

    /// <summary>
    /// What to throw instead of answering "no" (see <see cref="ReadOnlyServerException"/>); empties the pool as well.
    /// </summary>
    /// <param name="question">What was asked, to begin a sentence: "Whether flow 'x' exists".</param>
    public ReadOnlyServerException Refuse(string question)
    {
        Leave();
        return new ReadOnlyServerException(question, "PostgreSQL");
    }

    private void Leave()
    {
        if (_clears.TryPass())
            dataSource.Clear();
    }
}
