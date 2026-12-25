namespace AsyncResponse.DurableFlows.Internal;

/// <summary>
/// The errors with which a database server says that it is away or cannot take a statement now, for the stores whose driver
/// does not know them all as transient (see <c>IFlowStoreFaults</c>). By number, so that the EF Core store, which references
/// no driver, goes by the same ones.
/// </summary>
internal static class ServerOutages
{
    /// <summary>Besides what MySqlConnector calls transient.</summary>
    public static bool OfMySql(int number) => number is
        -1                              // the client's own command timeout
        or 1040 or 1203 or 1226         // too many connections, of all or of this user
        or 1042                         // the server cannot be reached
        or 1053                         // the server is shutting down
        or 1158 or 1159 or 1160 or 1161 // the connection broke
        or 1205 or 1213                 // lock wait timeout, deadlock
        or 1317 or 3024                 // the statement was interrupted, or took too long
        or 1927                         // the connection was killed
        || IsReadOnlyMySql(number);

    /// <summary>
    /// A write that the server refuses because it takes none: <c>read_only</c> or <c>super_read_only</c> is set (1290), InnoDB is
    /// opened read-only (1836, 1874), the session's transactions are read-only (1792). And every statement but SET and SHOW
    /// on a Galera node that has dropped out of its cluster (1047). The pool is emptied for each of them.
    /// </summary>
    public static bool IsReadOnlyMySql(int number) => number is 1290 or 1792 or 1836 or 1874 or 1047;

    public static bool OfOracle(int number) => number is
        -1000 or -1012                  // older drivers: no connection, or none from the pool, in time
        or 50000 or 50012 or 50016      // the same of newer ones
        or 50201 or 50232               // the server cannot be reached
        or 18 or 20                     // too many sessions or processes
        or 28 or 1012                   // the session was killed, or is gone
        or 60 or 8177 or 30006          // deadlock, serialization failure, lock wait timeout
        or 1013                         // the client's own command timeout
        or 1033 or 1034                 // the instance is starting, stopping or not there
        or 1089 or 1090 or 1092         // it is shutting down
        or 3113 or 3114 or 3135         // the connection broke
        or (>= 12150 and <= 12699)      // the network, and a listener without the service
        or (>= 25400 and <= 25425)      // the driver could not carry the call over to another instance
        || IsReadOnlyOracle(number);

    /// <summary>A write to a standby, which takes none.</summary>
    public static bool IsReadOnlyOracle(int number) => number is 16000 or 16224;

    /// <summary>By the primary code: busy, locked, a disk that fails or is full, a file that cannot be opened, or its locks in use.</summary>
    public static bool OfSqlite(int number) => number is 5 or 6 or 10 or 13 or 14 or 15;

    /// <summary>
    /// For the store that has no driver; the others go by the full list of their own. <paramref name="severity"/> covers a
    /// connection that broke or never came about (20 and above), and a server that is out of a resource (17).
    /// </summary>
    public static bool OfSqlServer(int number, int severity) => severity is 17 or >= 20 || number is
        -2                                   // the client's own command timeout
        or 921 or 922 or 927                 // the database is being recovered or restored
        or 952 or 976 or 978 or 983 or 988   // it is changing its role, or a replica that takes no queries
        or 1205 or 1222 or 3960              // deadlock, lock request timeout, update conflict
        or 3906                              // a former primary, which takes no writes
        or 4060 or 4221                      // the database cannot be opened now
        or 6005 or 17142 or 17187 or 17188   // the server is starting, paused or shutting down
        or 18401                             // or upgrades itself
        or 10928 or 10929 or 40197 or 40501 or 40540 or 40613 or 49918 or 49919 or 49920; // Azure SQL is busy or fails over
}
