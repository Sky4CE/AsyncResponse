using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Microsoft.EntityFrameworkCore.Storage;

namespace AsyncResponse.DurableFlows.EFCore;

/// <summary>
/// What the store knows of the database server behind a provider, by the provider's name and without a reference to
/// it: how to ask whether the server takes writes, how it refuses one, and how a prune leaves locked rows out.
/// <para>
/// A failover behind an address that moves with the primary leaves connections in the pool that lead to the former
/// primary. It refuses every write and keeps answering reads, so the pool takes these connections for good. "No such
/// run" from there gets a run's only wake-up acknowledged.
/// </para>
/// </summary>
/// <param name="Name">The server, for a message.</param>
/// <param name="RefusesWritesSql">A question that is answered with 1 when the server takes no writes, else with 0.</param>
/// <param name="IsRefusedWrite">Whether an exception is a write refused because the server takes none.</param>
/// <param name="MissesQuietly">Whether a write that comes to no row may pass on such a server without an error.</param>
/// <param name="PruneSql">
/// One batch of the prune for a table, its key column and its expiry column, all quoted, and a batch size. With
/// <paramref name="PrunesInTwoSteps"/> it only locks the expired rows and returns their keys.
/// </param>
/// <param name="PrunesInTwoSteps">Whether the server has no way to leave locked rows out of a DELETE itself.</param>
internal sealed record ServerRules(
    string Name,
    string RefusesWritesSql,
    Func<DbException, bool> IsRefusedWrite,
    bool MissesQuietly = false,
    Func<string, string, string, int, string>? PruneSql = null,
    bool PrunesInTwoSteps = false)
{
    /// <summary>The rules for a provider; <c>null</c> for SQLite, which has one server, the file, and for a provider nobody knows here.</summary>
    internal static ServerRules? Of(string? providerName) => providerName switch
    {
        null => null,
        _ when FlowIdCollationRules.IsSqlServer(providerName) => SqlServer,
        _ when Is(providerName, "Npgsql") || Is(providerName, "PostgreSQL") => PostgreSql,
        _ when Is(providerName, "MySql") || Is(providerName, "Pomelo") => MySql,
        _ when Is(providerName, "Oracle") => Oracle,
        _ => null
    };

    private static bool Is(string providerName, string name) => providerName.Contains(name, StringComparison.OrdinalIgnoreCase);

    // READPAST covers finding the rows. An index on the expiry finds one without looking at the row itself, and the
    // delete would then wait for it; so the rows are found by their key once more. Not covered are the index entries
    // that a delete takes with it, and a lock on the whole table: for those the wait is cut short.
    private static readonly ServerRules SqlServer = new(
        "SQL Server",
        "SELECT CASE WHEN DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = 'READ_ONLY' THEN 1 ELSE 0 END;",
        static error => NumberOf(error) == 3906,
        MissesQuietly: true,
        static (table, key, expiry, batch) =>
            $"SET LOCK_TIMEOUT 500; DELETE TOP ({batch}) flow FROM (SELECT {key} FROM {table} WITH (READPAST) WHERE {expiry} <= @now) AS expired " +
            $"INNER LOOP JOIN {table} AS flow WITH (UPDLOCK, ROWLOCK, READPAST) ON flow.{key} = expired.{key} WHERE flow.{expiry} <= @now; SET LOCK_TIMEOUT -1;");

    private static readonly ServerRules PostgreSql = new(
        "PostgreSQL",
        "SELECT CASE WHEN pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean THEN 1 ELSE 0 END;",
        static error => error.SqlState == "25006",
        PruneSql: static (table, key, expiry, batch) =>
            $"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {table} WHERE {expiry} <= @now LIMIT {batch} FOR UPDATE SKIP LOCKED) AND {expiry} <= @now;");

    private static readonly ServerRules MySql = new(
        "MySQL",
        "SELECT CASE WHEN CAST(@@global.read_only AS CHAR) NOT IN ('0', 'OFF') OR @@global.innodb_read_only THEN 1 ELSE 0 END;",
        static error => NumberOf(error) is 1290 or 1792 or 1836 or 1874,
        PruneSql: static (table, key, expiry, batch) => $"SELECT {key} FROM {table} WHERE {expiry} <= @now LIMIT {batch} FOR UPDATE SKIP LOCKED;",
        PrunesInTwoSteps: true);

    private static readonly ServerRules Oracle = new(
        "Oracle",
        "SELECT CASE WHEN SYS_CONTEXT('USERENV', 'DATABASE_ROLE') IN ('PHYSICAL STANDBY', 'LOGICAL STANDBY') THEN 1 ELSE 0 END FROM dual", // a snapshot standby takes writes
        static error => NumberOf(error) is 16000 or 16224,
        MissesQuietly: true);

    /// <summary>Whether <paramref name="exception"/>, or what EF Core has wrapped in it, is one that <paramref name="rule"/> means.</summary>
    internal static bool Has(Exception? exception, Func<DbException, bool> rule)
    {
        for (; exception is not null; exception = exception.InnerException)
        {
            if (exception is DbException error && rule(error))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is the server's word that it has rolled a statement back: a serialization
    /// failure or a deadlock, 40001 and 40P01 by the SQL standard's codes, 1205 on SQL Server, whose client gives no
    /// such code. One that an execution strategy has already repeated is not repeated again.
    /// </summary>
    internal static bool IsRolledBack(Exception exception)
        => exception is not RetryLimitExceededException
            && Has(exception, static error => error.SqlState is "40001" or "40P01" || (error.SqlState is null && error.GetType().Name == "SqlException" && NumberOf(error) == 1205));

    /// <summary>Whether <paramref name="exception"/> says that the server does not know the statement: SKIP LOCKED is newer than some servers in use.</summary>
    internal static bool IsUnknownSyntax(Exception exception) => Has(exception, static error => error.SqlState is "42601" or "42000");

    /// <summary>
    /// Empties the pool that <paramref name="connection"/> comes from, so that the next one goes where the address leads
    /// by then. Every provider's connection has the same static method for that. Npgsql's reaches the pool of a
    /// connection string, not that of a data source.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2075:UnrecognizedReflectionPattern", Justification = "ClearPool is public API of the provider's connection. Trimmed away, the pool is not emptied, as with a provider that has no such method.")]
    internal static void ClearPool(DbConnection connection)
    {
        try
        {
            var type = connection.GetType();
            type.GetMethod("ClearPool", BindingFlags.Public | BindingFlags.Static, [type])?.Invoke(null, [connection]);
        }
        catch (TargetInvocationException)
        {
            // There is no such pool (Pooling=false on Oracle).
        }
    }

    /// <summary>The server's own number of an error, which SqlClient, MySqlConnector, MySql.Data and ODP.NET all call <c>Number</c>.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2075:UnrecognizedReflectionPattern", Justification = "Number is public API of the provider's exception, which its own execution strategy reads. Trimmed away, the error counts as any other.")]
    private static int? NumberOf(DbException error) => error.GetType().GetProperty("Number")?.GetValue(error) as int?;
}
