using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using AsyncResponse.DurableFlows.Internal;
using AsyncResponse.Internal;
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
/// <paramref name="DeleteByKeySql"/> it only locks the expired rows and returns their keys.
/// </param>
/// <param name="PruneAnswers">Whether <paramref name="PruneSql"/> answers with a number of its own (see <see cref="SqlServerPrune"/>) instead of the count of its rows.</param>
/// <param name="DeleteByKeySql">
/// Deletes rows of a table by its key column, both quoted, and a list of keys, through the primary key and without reading
/// anything else. For a server that has no way to leave locked rows out of a DELETE itself.
/// </param>
/// <param name="InsertUnlessThereSql">
/// Inserts one row into a table unless there is one under its key, and answers with a number above 0 when it did. Takes the
/// table, its key column, and each column with its parameter, the key first. That there is one already is no error then.
/// </param>
/// <param name="EndSessionSql">Ends the session it is sent on. Where the client takes that for the end of the server, it empties the session's pool.</param>
/// <param name="AutocommitSql">A question that is answered with 0 when the session commits nothing by itself. For a server on which that is a setting.</param>
/// <param name="MaxStatementSql">Asks how many bytes a statement may have, on a server that has a limit which a ledger can reach.</param>
/// <param name="DefaultIsolationSql">Asks for the isolation level at which a statement runs by itself, on a server where that is a setting which is too high for the store's writes.</param>
internal sealed record ServerRules(
    string Name,
    string RefusesWritesSql,
    Func<DbException, bool> IsRefusedWrite,
    bool MissesQuietly = false,
    Func<string, string, string, int, string>? PruneSql = null,
    bool PruneAnswers = false,
    Func<string, string, string, string>? DeleteByKeySql = null,
    Func<string, string, IReadOnlyList<(string Column, string Parameter)>, string>? InsertUnlessThereSql = null,
    string? EndSessionSql = null,
    string? AutocommitSql = null,
    string? MaxStatementSql = null,
    string? DefaultIsolationSql = null)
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

    private static string Columns(IReadOnlyList<(string Column, string Parameter)> row) => string.Join(", ", row.Select(static cell => cell.Column));

    private static string Parameters(IReadOnlyList<(string Column, string Parameter)> row) => string.Join(", ", row.Select(static cell => cell.Parameter));

    // READPAST covers finding the rows. An index on the expiry finds one without looking at the row itself, and the
    // delete would then wait for it; so the rows are found by their key once more. Not covered are the index entries
    // that a delete takes with it, and a lock on a page or on the whole table: for those the wait is cut short, and the batch is
    // refused (error 1222). The rows that are not behind such a lock are deleted then. All in one text, because EF Core
    // logs every error that reaches it.
    private static readonly ServerRules SqlServer = new(
        "SQL Server",
        "SELECT CASE WHEN DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = 'READ_ONLY' THEN 1 ELSE 0 END;",
        static error => NumberOf(error) == 3906,
        MissesQuietly: true,
        static (table, key, expiry, batch) =>
            $"DECLARE @pruned int; SET LOCK_TIMEOUT 500; BEGIN TRY DELETE TOP ({batch}) flow FROM (SELECT {key} FROM {table} WITH (READPAST) WHERE {expiry} <= @now) AS expired " +
            $"INNER LOOP JOIN {table} AS flow WITH (UPDLOCK, ROWLOCK, READPAST) ON flow.{key} = expired.{key} WHERE flow.{expiry} <= @now; SET @pruned = @@ROWCOUNT; " +
            $"END TRY BEGIN CATCH IF ERROR_NUMBER() <> {SqlServerPrune.LockRequestTimeout} THROW; END CATCH; " +
            $"IF @pruned IS NOT NULL SELECT @pruned; ELSE BEGIN {SqlServerPrune.AroundLocksSql(table, [key], expiry, "@now", batch)} END; SET LOCK_TIMEOUT -1;",
        PruneAnswers: true,
        // The look spares the server an error at the ordinary start; the CATCH takes the duplicate of two that meet behind it.
        // No lock hint instead: on an id that is not there it would lock the next one, and wait for whoever has that run open.
        // A transaction that the duplicate has doomed (XACT_ABORT) fails, and with the duplicate's own error.
        // IMPLICIT_TRANSACTIONS as EF Core sets it for an INSERT of its own.
        InsertUnlessThereSql: static (table, key, row) =>
            $"SET IMPLICIT_TRANSACTIONS OFF; BEGIN TRY IF NOT EXISTS (SELECT 1 FROM {table} WHERE {key} = {row[0].Parameter}) " +
            $"BEGIN INSERT INTO {table} ({Columns(row)}) VALUES ({Parameters(row)}); SELECT 1; END ELSE SELECT 0; END TRY " +
            "BEGIN CATCH IF ERROR_NUMBER() NOT IN (2627, 2601) OR XACT_STATE() = -1 THROW; SELECT 0; END CATCH;");

    private static readonly ServerRules PostgreSql = new(
        "PostgreSQL",
        "SELECT CASE WHEN pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean THEN 1 ELSE 0 END;",
        static error => error.SqlState == "25006",
        PruneSql: static (table, key, expiry, batch) =>
            $"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {table} WHERE {expiry} <= @now LIMIT {batch} FOR UPDATE SKIP LOCKED) AND {expiry} <= @now;",
        InsertUnlessThereSql: static (table, _, row) => $"INSERT INTO {table} ({Columns(row)}) VALUES ({Parameters(row)}) ON CONFLICT DO NOTHING RETURNING 1;",
        EndSessionSql: "SELECT pg_terminate_backend(pg_backend_pid());",
        DefaultIsolationSql: "SELECT current_setting('default_transaction_isolation');");

    private static readonly ServerRules MySql = new(
        "MySQL",
        "SELECT CASE WHEN CAST(@@global.read_only AS CHAR) NOT IN ('0', 'OFF') OR @@global.innodb_read_only THEN 1 ELSE 0 END;",
        static error => ServerOutages.IsReadOnlyMySql(NumberOf(error) ?? 0),
        PruneSql: static (table, key, expiry, batch) => $"SELECT {key} FROM {table} WHERE {expiry} <= @now LIMIT {batch} FOR UPDATE SKIP LOCKED;",
        DeleteByKeySql: static (table, key, keys) => $"DELETE run FROM {table} AS run FORCE INDEX (PRIMARY) WHERE run.{key} IN ({keys});",
        AutocommitSql: "SELECT @@autocommit;",
        MaxStatementSql: "SELECT @@max_allowed_packet;");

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

    /// <summary>
    /// Whether <paramref name="exception"/> says that the server is away or cannot take a statement now. What the provider's own
    /// execution strategy calls transient comes wrapped in one of EF Core's exceptions, whether it has repeated it or not.
    /// </summary>
    internal static bool IsOutage(Exception exception) => exception switch
    {
        RetryLimitExceededException or InvalidOperationException { InnerException: DbException } => true,
        DbException error => error.GetType().Name switch
        {
            "SqlException" => ServerOutages.OfSqlServer(NumberOf(error) ?? 0, NumberOf(error, "Class") ?? 0),
            "MySqlException" => ServerOutages.OfMySql(NumberOf(error) ?? 0),
            "OracleException" => ServerOutages.OfOracle(NumberOf(error) ?? 0),
            "SqliteException" => ServerOutages.OfSqlite(NumberOf(error, "SqliteErrorCode") ?? 0),
            _ => error.SqlState is "25006" or "25P04" or "57014" or "08P01"
        },
        _ => false
    };

    /// <summary><see cref="IsRefusedWrite"/> without a context to ask for its provider: the exception's type names the server.</summary>
    internal static bool IsRefusedByAnyServer(Exception exception)
        => exception is DbException error && error.GetType().Name switch
        {
            "SqlException" => SqlServer.IsRefusedWrite(error),
            "MySqlException" => MySql.IsRefusedWrite(error),
            "OracleException" => Oracle.IsRefusedWrite(error),
            _ => PostgreSql.IsRefusedWrite(error)
        };

    /// <summary>Whether <paramref name="exception"/> says that the server does not know the statement: SKIP LOCKED is newer than some servers in use.</summary>
    internal static bool IsUnknownSyntax(Exception exception) => Has(exception, static error => error.SqlState is "42601" or "42000");

    /// <summary>Whether <paramref name="exception"/> is MySQL's refusal to write at READ COMMITTED under <c>binlog_format = STATEMENT</c>.</summary>
    internal static bool IsRowLoggingRequired(Exception exception) => Has(exception, static error => NumberOf(error) == 1665);

    /// <summary>Whether <paramref name="exception"/> is MySQL's word that the table has no index of the name a statement gives.</summary>
    internal static bool IsUnknownIndex(Exception exception) => Has(exception, static error => NumberOf(error) == 1176);

    /// <summary>
    /// Has the server end the session behind <paramref name="connection"/>, which empties the pool it comes from whoever
    /// has made that pool. Not through EF Core, which would log the error that this ends with, and might repeat it.
    /// </summary>
    internal static async Task EndSessionAsync(DbConnection connection, string endSessionSql)
    {
        try
        {
            await using var command = connection.CreateCommand();
            command.CommandText = endSessionSql;
            command.CommandTimeout = 5;
            // Without the caller's token: the pool is everybody's.
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The error is the answer: the session is over. After any other one the next refusal tries again.
        }
    }

    /// <summary>
    /// Empties the pool that <paramref name="connection"/> comes from, so that the next one goes where the address leads
    /// by then. Every provider's connection has the same static method for that. Npgsql's reaches the pool of a
    /// connection string, not that of a data source: there <see cref="EndSessionAsync"/> does it.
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
    private static int? NumberOf(DbException error, string property = "Number")
        => error.GetType().GetProperty(property)?.GetValue(error) switch
        {
            int number => number,
            byte severity => severity,
            _ => null
        };
}
