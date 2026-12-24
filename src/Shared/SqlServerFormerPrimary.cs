using Microsoft.Data.SqlClient;

namespace AsyncResponse.Internal;

/// <summary>
/// The way out after a failover behind an address that moves with the primary (a failover group, a DNS name).
/// Connections opened before the address moved lead to the former primary, whose database is a readable
/// secondary now. It refuses every write and keeps answering reads, so the pool takes these connections for
/// good and hands them out again; SqlClient retires none by age. Emptying the pool sends the next connection
/// where the address leads by then.
/// <para>
/// Every statement of the SQL Server channel, transport and flow store goes through <see cref="LeaveOn"/>.
/// Whoever acts on "there is none" asks with <see cref="IsReadOnlySql"/> in the same round trip whether the
/// server may say so. Source-linked into the three packages.
/// </para>
/// </summary>
/// <param name="connectionStrings">Exactly as they are opened: they name the pools.</param>
internal sealed class SqlServerFormerPrimary(params string[] connectionStrings)
{
    /// <summary>
    /// How often the pool may be emptied. It may be the application's own, and until the address has moved
    /// the new connections lead to the same server.
    /// </summary>
    internal static readonly TimeSpan PoolClearInterval = TimeSpan.FromSeconds(10);

    /// <summary>The error of a write to a database that is read-only.</summary>
    internal const int ReadOnlyDatabase = 3906;

    /// <summary>One bit: whether this database takes no writes. For a second result set behind a question.</summary>
    public const string IsReadOnlySql = "SELECT CAST(CASE WHEN DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = 'READ_ONLY' THEN 1 ELSE 0 END AS bit);";

    private readonly Throttle _clears = new(PoolClearInterval);

    /// <summary>
    /// Empties the pool when <paramref name="exception"/> is a write refused as read-only. Always
    /// <c>false</c>, for an exception filter that passes everything on: <c>catch (Exception ex) when (formerPrimary.LeaveOn(ex)) { throw; }</c>.
    /// </summary>
    public bool LeaveOn(Exception exception)
    {
        if (exception is SqlException refused && refused.Errors.Cast<SqlError>().Any(static error => error.Number == ReadOnlyDatabase))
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
        return new ReadOnlyServerException(question, "SQL Server");
    }

    private void Leave()
    {
        if (!_clears.TryPass())
            return;

        foreach (var connectionString in connectionStrings)
        {
            using var connection = new SqlConnection(connectionString); // Names the pool; it is never opened.
            SqlConnection.ClearPool(connection);
        }
    }
}
