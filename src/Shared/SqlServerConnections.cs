using System.Diagnostics;
using Microsoft.Data.SqlClient;

namespace AsyncResponse.Internal;

// Shared source for the SQL Server transport and flow store: each csproj pulls this file in via
// <Compile Include="..\..\Shared\SqlServerConnections.cs" />, so it compiles INTO each of them.

/// <summary>
/// Opens the connections of a SQL Server package, from pools of its own.
/// <para>
/// After any login that has failed, SqlClient answers every further open of a pool with that error, for 5 s at first and for
/// up to a minute later (<c>Pool Blocking Period</c>). It goes on handing out the sessions the pool has. That is right for a
/// login which the server refuses: a wrong password does not get better by itself, and a lock-out policy counts each attempt,
/// against the hosts that have the right one as well. After an outage it is wrong, because nobody asks whether the server is
/// back: a finished job whose ACK has to wait for that runs again, and a run loses its lease. So the first pool keeps its
/// pause, and an open that it answers with the error of an outage goes on to a second pool, which logs in each time.
/// </para>
/// <para>
/// SqlClient tells pools apart by the text of the connection string, so neither is the application's, and a
/// <c>Min Pool Size</c>, which was meant for that one, does not count for them. A string that says <c>AlwaysBlock</c> or
/// <c>NeverBlock</c> decides about the pause itself. It is used as it is, and with it the pool of whoever else uses it.
/// </para>
/// </summary>
internal sealed class SqlServerConnections
{
    /// <summary>
    /// An error that took longer than this is no old one that the pool repeats. The server has been asked just now, and
    /// asking again would take as long once more.
    /// </summary>
    private static readonly TimeSpan OldErrorsComeWithin = TimeSpan.FromSeconds(5);

    private readonly string _pool;
    private readonly string? _secondPool;

    public SqlServerConnections(string connectionString)
    {
        _pool = connectionString;
        var own = new SqlConnectionStringBuilder(connectionString);
        if (!own.Pooling || own.PoolBlockingPeriod is not PoolBlockingPeriod.Auto)
            return;

        own.MinPoolSize = 0;
        own.PoolBlockingPeriod = PoolBlockingPeriod.AlwaysBlock;
        _pool = own.ConnectionString;
        own.PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock;
        _secondPool = own.ConnectionString;
    }

    /// <summary>The connection strings exactly as they are opened: they name the pools.</summary>
    public string[] Pools => _secondPool is null ? [_pool] : [_pool, _secondPool];

    /// <summary>Opens a connection.</summary>
    public async Task<SqlConnection> OpenAsync(CancellationToken cancellationToken)
    {
        var startedAt = Stopwatch.GetTimestamp();
        try
        {
            return await OpenAsync(_pool, cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (_secondPool is not null
            && !IsRefusedLogin(ex)
            && !cancellationToken.IsCancellationRequested
            && Stopwatch.GetElapsedTime(startedAt) < OldErrorsComeWithin)
        {
            // An outage, now or some time ago. The second pool finds out which.
        }

        try
        {
            return await OpenAsync(_secondPool!, cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (IsRefusedLogin(ex))
        {
            // The first pool still repeats the outage. Started afresh it is refused as well, once, and then keeps the pause this needs.
            using var named = new SqlConnection(_pool); // Names the pool; it is never opened.
            SqlConnection.ClearPool(named);
            throw;
        }
    }

    /// <summary>Opens a connection from the pool that <paramref name="connectionString"/> names, whatever that pool does after a failed login.</summary>
    public static async Task<SqlConnection> OpenAsync(string connectionString, CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(connectionString);
        try
        {
            await SqlServerTransientFaults.OpenAsync(connection, cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Whether the server has refused a login for its own sake. That a database cannot be opened now (4060) comes as a failed
    /// login too, behind an error of its own, and is no such refusal.
    /// </summary>
    internal static bool IsRefusedLogin(SqlException exception)
        => !SqlServerTransientFaults.IsTransient(exception)
            && exception.Errors.Cast<SqlError>().Any(static error => error.Number is
                18452    // from an untrusted domain
                or 18456 // the name or the password
                or 18470 // the account is disabled
                or 18486 // it is locked out
                or 18487 // the password has expired
                or 18488); // it has to be changed
}
