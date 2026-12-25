using Microsoft.Data.SqlClient;

namespace AsyncResponse.Internal;

/// <summary>
/// Classifies SQL Server errors worth retrying: those that say the server cannot take the statement
/// now, not that the statement is wrong. <see cref="SqlException"/> exposes no public transient flag,
/// so this mirrors the error numbers Microsoft's own retry guidance and the SqlClient
/// configurable-retry defaults treat as transient, and adds those of a server that starts, stops or
/// fails over, severity 17 (out of a resource) and severity ≥ 20 (broken connection).
/// Source-linked into the SQL Server channel, transport and flow-store packages (separate packages cannot share
/// compiled code), so both retry the same set: a number curated in one copy and not the other would
/// make the same fault permanent on one side of the same deployment.
/// </summary>
internal static class SqlServerTransientFaults
{
    private static readonly HashSet<int> TransientErrorNumbers =
    [
        -2,    // client-side command timeout
        20,    // instance does not support encryption
        64,    // connection lost during login
        121,   // transport semaphore timeout
        233,   // no process on the other end of the pipe
        701,   // out of memory (severity 17 or 19, by version)
        921,   // database not recovered yet
        922,   // database being recovered
        952,   // database in transition
        976,   // availability replica that takes no queries
        978,   // secondary replica open for read-only intent only
        983,   // availability replica that is changing its role
        988,   // availability group without a quorum
        997,   // overlapped I/O in progress
        1204,  // lock resources exhausted
        1205,  // deadlock victim
        1222,  // lock request timeout
        3906,  // read-only database: a former primary, reached before its name has moved
        3960,  // snapshot update conflict, rolled back with the request to retry
        4060,  // database unavailable
        4221,  // readable secondary timeout
        10053, // transport-level connection abort
        10054, // transport-level connection reset
        10060, // network unreachable / connect timeout
        10928, // Azure SQL resource limit reached
        10929, // Azure SQL minimum guarantee exceeded
        17142, // server paused, no new connections
        17187, // server not ready for connections yet
        17188, // server shutting down
        17197, // login timed out on a busy server
        18401, // server in script upgrade mode
        40143, // Azure SQL connection failure
        40197, // Azure SQL service processing error
        40501, // Azure SQL service busy
        40540, // Azure SQL service unavailable
        40613, // Azure SQL database unavailable
        49918, // cannot process request, not enough resources
        49919, // cannot process create/update request
        49920  // cannot process request, too many operations
    ];

    /// <summary>
    /// The predicate the retry loops pass to <c>AsyncResponseRetry</c>. Cancellation is excluded
    /// first: a token trip is the caller's decision, never a fault to retry.
    /// </summary>
    public static bool IsTransient(Exception exception)
        => exception is not OperationCanceledException
           && (exception is SqlException sqlException && IsTransient(sqlException)
               || exception is TimeoutException or ReadOnlyServerException); // the last: a question that a former primary was asked

    /// <summary>
    /// Opens <paramref name="connection"/>, rethrowing SqlClient's pool-exhaustion failure as a
    /// (transient) <see cref="TimeoutException"/>. SqlClient reports "Timeout expired … obtaining a
    /// connection from the pool" as a plain <see cref="InvalidOperationException"/>, the same type
    /// as every usage error, so <see cref="IsTransient(Exception)"/> cannot accept it. Passed on
    /// unchanged, a sustained exhaustion would count neither for the retry policies nor for the
    /// database channel's outage breaker, and each sweep would wait out the connect timeout once
    /// per correlation id, with more contenders for the exhausted pool each time. Npgsql raises the
    /// same condition as a transient <c>NpgsqlException</c> over a <see cref="TimeoutException"/>.
    /// </summary>
    public static async Task OpenAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException ex) when (IsPoolTimeout(ex, connection.ConnectionString, System.Diagnostics.Stopwatch.GetElapsedTime(startedAt)))
        {
            throw new TimeoutException(ex.Message, ex);
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/>, thrown by an open that took <paramref name="elapsed"/>,
    /// is SqlClient's pool-wait timeout. Judged by the open having waited out the whole connect
    /// timeout with pooling on, never by the message: SqlClient's resource text is localized. Every
    /// other <see cref="InvalidOperationException"/> an open throws (a missing connection string, a
    /// connection already open, a disposed one) is immediate.
    /// </summary>
    internal static bool IsPoolTimeout(InvalidOperationException exception, string connectionString, TimeSpan elapsed)
    {
        if (exception is ObjectDisposedException)
            return false;

        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString);
            // Connect Timeout = 0 waits for good, so nothing times out; the timers behind the pool
            // wait can fire a hair before a stopwatch started just ahead of the open agrees.
            return builder.Pooling
                   && builder.ConnectTimeout > 0
                   && elapsed + PoolTimeoutTolerance >= TimeSpan.FromSeconds(builder.ConnectTimeout);
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static readonly TimeSpan PoolTimeoutTolerance = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Every error the server sent counts, by its number and by its severity:
    /// <see cref="SqlException.Number"/> and <see cref="SqlException.Class"/> are the first one's
    /// alone, and a server that shuts down announces it (6005) before the error that ends the session.
    /// </summary>
    public static bool IsTransient(SqlException exception)
    {
        foreach (SqlError error in exception.Errors)
        {
            if (error.Class is OutOfResources or >= ConnectionBroken || TransientErrorNumbers.Contains(error.Number))
                return true;
        }

        return false;
    }

    // Severity 17: the statement ran the server out of locks, memory, disk or log space, or into a
    // limit its administrator set. It was rolled back, and the next one may fit (Npgsql calls
    // PostgreSQL's class 53 transient for the same reason).
    private const byte OutOfResources = 17;

    private const byte ConnectionBroken = 20;
}
