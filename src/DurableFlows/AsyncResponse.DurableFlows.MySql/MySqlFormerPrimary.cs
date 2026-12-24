using MySqlConnector;

namespace AsyncResponse.DurableFlows.MySql;

/// <summary>
/// The way out after a failover behind an address that moves with the primary (a cluster endpoint, a DNS name).
/// Connections opened before the address moved lead to the former primary, which is a replica now. It refuses every
/// write and keeps answering reads, so the pool takes these connections for good and hands them out again;
/// MySqlConnector retires none by age. Emptying the pool sends the next connection where the address leads by then.
/// <para>
/// Every statement of the store goes through <see cref="LeaveOn"/>. Whoever acts on "there is none" asks with
/// <see cref="RefusesWrites"/> in the same statement whether the server may say so.
/// </para>
/// </summary>
/// <param name="connectionString">Exactly as it is opened: it names the pool.</param>
internal sealed class MySqlFormerPrimary(string connectionString)
{
    /// <summary>
    /// How often the pool may be emptied. It may be the application's own, and until the address has moved
    /// the new connections lead to the same server.
    /// </summary>
    internal static readonly TimeSpan PoolClearInterval = TimeSpan.FromSeconds(10);

    /// <summary>
    /// An expression: whether this server takes no writes. A replica is one with <c>read_only</c> set, which newer
    /// MariaDB servers report as a word, or with InnoDB opened read-only, as Aurora's readers are.
    /// </summary>
    public const string RefusesWrites = "(CAST(@@global.read_only AS CHAR) NOT IN ('0', 'OFF') OR @@global.innodb_read_only)";

    // What a write is refused with: read_only (or super_read_only) is set, InnoDB is opened read-only (two errors),
    // the session's transactions are read-only.
    private const int OptionPreventsStatement = 1290;
    private const int ReadOnlyMode = 1836;
    private const int InnodbReadOnly = 1874;
    private const int ReadOnlyTransaction = 1792;

    private readonly Throttle _clears = new(PoolClearInterval);

    /// <summary>
    /// Empties the pool when <paramref name="exception"/> is a write refused as read-only. Always
    /// <c>false</c>, for an exception filter that passes everything on: <c>catch (Exception ex) when (formerPrimary.LeaveOn(ex)) { throw; }</c>.
    /// </summary>
    public bool LeaveOn(Exception exception)
    {
        if (exception is MySqlException { Number: OptionPreventsStatement or ReadOnlyMode or InnodbReadOnly or ReadOnlyTransaction })
            Leave();
        return false;
    }

    /// <summary>
    /// What to throw instead of answering "no" (see <see cref="ReadOnlyServerException"/>); empties the pool as well.
    /// </summary>
    /// <param name="question">What was asked, to begin a sentence: "The lease of durable flow 'x'".</param>
    public ReadOnlyServerException Refuse(string question)
    {
        Leave();
        return new ReadOnlyServerException(question, "MySQL");
    }

    private void Leave()
    {
        if (!_clears.TryPass())
            return;

        using var connection = new MySqlConnection(connectionString); // Names the pool; it is never opened.
        MySqlConnection.ClearPool(connection);
    }
}
