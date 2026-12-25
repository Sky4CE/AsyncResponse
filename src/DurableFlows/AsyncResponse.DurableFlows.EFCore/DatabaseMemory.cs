using System.Collections.Concurrent;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace AsyncResponse.DurableFlows.EFCore;

/// <summary>
/// What the store remembers of each database it works on. A context may lead to another one for every tenant, and each
/// has a connection pool, a prune and a server of its own.
/// </summary>
internal sealed class DatabaseMemory
{
    /// <summary>How many databases are kept apart. With more of them all is forgotten now and then, which costs each a prune and a question more.</summary>
    internal const int Capacity = 1024;

    private readonly ConcurrentDictionary<UInt128, Database> _databases = new();

    /// <summary>
    /// The database that <paramref name="connection"/> leads to. Its connection string tells it, as it tells the pool. Only
    /// a hash of that is kept: the string may hold a password.
    /// </summary>
    public Database Of(DbConnection connection)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(MemoryMarshal.AsBytes(connection.ConnectionString.AsSpan()), hash);
        var key = MemoryMarshal.Read<UInt128>(hash);
        if (_databases.TryGetValue(key, out var known))
            return known;

        if (_databases.Count >= Capacity)
            _databases.Clear();
        return _databases.GetOrAdd(key, static _ => new Database());
    }

    internal sealed class Database
    {
        /// <summary>How often the pool may be emptied. It may be the application's own, and until the address has moved a new connection leads to the same server.</summary>
        public Throttle PoolClears { get; } = new(TimeSpan.FromSeconds(10));

        /// <summary>When a create last pruned here (see <c>DurableFlowStoreShared.ShouldPrune</c>).</summary>
        public long LastPruneTicks;

        /// <summary>Whether the server has said that it does not know SKIP LOCKED.</summary>
        public volatile bool LacksSkipLocked;

        /// <summary>Whether the server has refused to write at READ COMMITTED, because its binary log takes statements and not rows.</summary>
        public volatile bool LogsStatements;

        /// <summary>Whether the table has no index called PRIMARY.</summary>
        public volatile bool LacksPrimaryKey;

        /// <summary>Whether the server is known to commit a statement by itself, or will not say.</summary>
        public volatile bool Commits;

        /// <summary>Whether <see cref="RaisesIsolation"/> says what the server has answered.</summary>
        public volatile bool IsLevelKnown;

        /// <summary>Whether the server runs a statement by itself above READ COMMITTED. Set before <see cref="IsLevelKnown"/>.</summary>
        public volatile bool RaisesIsolation;
    }
}
