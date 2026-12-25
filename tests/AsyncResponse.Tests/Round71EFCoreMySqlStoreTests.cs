using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MySql;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using MySqlConnector;
using Npgsql;
using Xunit;
using MySqlServer = AsyncResponse.Tests.Round70MySqlServer;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 71, the EF Core and MySQL durable-flow stores: the way out of a former primary, the ordinary loss of a create,
/// the prune beside runs at work, set-ups that can never work, and ledgers the server does not take. The EF Core store
/// meets PostgreSQL and MySQL here through their real clients and under their provider's name; what it sends has the
/// dialect of SQLite's provider, because theirs are not referenced.
/// </summary>
public sealed class Round71EFCoreMySqlStoreTests
{
    private const string PostgreSql = "Npgsql.EntityFrameworkCore.PostgreSQL";
    private const string MySql = "Pomelo.EntityFrameworkCore.MySql";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>For the store's limit on a host start's questions: a slow machine must not turn an answer into "could not ask".</summary>
    private static readonly TimeSpan NoLimit = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    // ------------------------------------------------------------------- a former primary

    /// <summary>
    /// NodaTime, MapEnum, NetTopologySuite and ConfigureDataSource make the PostgreSQL provider build a data source
    /// behind the connection string. NpgsqlConnection.ClearPool does not know its pool, so the refused session has to
    /// take the pool with it.
    /// </summary>
    [Theory]
    [InlineData("a refused write")]
    [InlineData("a no that does not count")]
    public async Task EFCore_APoolThatADataSourceOwns_IsEmptiedToo(string refusal)
    {
        await using var former = Postgres(takesWrites: false);
        await using var primary = Postgres(takesWrites: true);
        await using var address = new Round70MovingAddress(former.Port);
        await using var dataSource = NpgsqlDataSource.Create(At(former, address.Port));
        await using var host = EFCoreHost.Create<PostgreSqlByNameContext>(PostgreSql, dataSource.CreateConnection);

        Assert.NotNull(await Record.ExceptionAsync(refusal == "a refused write"
            ? () => host.Store.TryRenewLeaseAsync("run", "owner", Lease)
            : () => host.Store.LoadAsync("run")));
        address.Target = primary.Port;

        Assert.True(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));
    }

    /// <summary>Until the address has moved a new connection leads to the same server, so the pool is not emptied at every refusal.</summary>
    [Fact]
    public async Task EFCore_OnPostgreSql_ARefusalEndsOneSessionPerWindow()
    {
        await using var former = Postgres(takesWrites: false);
        await using var dataSource = NpgsqlDataSource.Create(At(former, former.Port));
        await using var host = EFCoreHost.Create<PostgreSqlByNameContext>(PostgreSql, dataSource.CreateConnection);

        for (var i = 0; i < 3; i++)
            await Assert.ThrowsAsync<PostgresException>(() => host.Store.TryRenewLeaseAsync("run", "owner", Lease));

        Assert.Single(former.Statements, static statement => statement.Contains("pg_terminate_backend"));
    }

    /// <summary>
    /// Each tenant's database has a pool of its own, and after a failover all of them lead to the former primary. One
    /// throttle for all let one pool go every ten seconds.
    /// </summary>
    [Fact]
    public async Task EFCore_WithADatabasePerTenant_EachPoolIsEmptiedByItsFirstRefusal()
    {
        await using var former = Postgres(takesWrites: false);
        await using var primary = Postgres(takesWrites: true);
        await using var address = new Round70MovingAddress(former.Port);
        string[] tenants = [.. Enumerable.Range(0, 3).Select(_ => At(former, address.Port) + $";Application Name=r71-{Guid.NewGuid():N}")];
        var tenant = "";
        await using var host = EFCoreHost.Create<PostgreSqlByNameContext>(PostgreSql, () => new NpgsqlConnection(tenant));

        foreach (var next in tenants)
        {
            tenant = next;
            await Assert.ThrowsAsync<PostgresException>(() => host.Store.TryRenewLeaseAsync("run", "owner", Lease));
        }

        address.Target = primary.Port;
        foreach (var next in tenants)
        {
            tenant = next;
            var failure = await Record.ExceptionAsync(() => host.Store.TryRenewLeaseAsync("run", "owner", Lease));
            Assert.True(failure is null, $"Tenant {Array.IndexOf(tenants, next)} is still on the former primary: {failure?.Message}");
            NpgsqlConnection.ClearPool(new NpgsqlConnection(next));
        }
    }

    /// <summary>One tenant's create used up the prune interval of all the others.</summary>
    [Fact]
    public async Task EFCore_WithADatabasePerTenant_EachIsPrunedInItsOwnInterval()
    {
        await using var one = await FlowFile.CreateAsync();
        await using var two = await FlowFile.CreateAsync();
        var tenant = one;
        await using var services = new ServiceCollection()
            .AddDbContext<TestFlowDbContext>((_, options) => options.UseSqlite(tenant.ConnectionString), ServiceLifetime.Scoped, ServiceLifetime.Scoped)
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var store = new EFCoreFlowStateStore<TestFlowDbContext>(
            services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }));
        await one.InsertAsync("old", expired: true);
        await two.InsertAsync("old", expired: true);

        Assert.True(await store.TryCreateAsync("new", State("new"), Ttl));
        tenant = two;
        Assert.True(await store.TryCreateAsync("new", State("new"), Ttl));

        Assert.Equal(["new"], await one.IdsAsync());
        Assert.Equal(["new"], await two.IdsAsync());

        // Within its interval none is pruned again.
        await two.InsertAsync("old", expired: true);
        Assert.True(await store.TryCreateAsync("newer", State("newer"), Ttl));
        Assert.Equal(["new", "newer", "old"], await two.IdsAsync());
    }

    /// <summary>
    /// An application may build a string of its own for every request. The store forgets now and then rather than growing
    /// with them, and keeps nothing of a string, which may hold a password.
    /// </summary>
    [Fact]
    public void EFCore_WhatIsRememberedOfDatabases_IsBounded()
    {
        var memory = new DatabaseMemory();
        var first = memory.Of(Connection(0));
        Assert.Same(first, memory.Of(Connection(0)));
        Assert.NotSame(first, memory.Of(Connection(1)));

        for (var number = 2; number < DatabaseMemory.Capacity; number++)
            memory.Of(Connection(number));
        Assert.Same(first, memory.Of(Connection(0)));

        memory.Of(Connection(DatabaseMemory.Capacity));
        Assert.NotSame(first, memory.Of(Connection(0)));

        var known = (System.Collections.IDictionary)typeof(DatabaseMemory).GetField("_databases", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(memory)!;
        Assert.InRange(known.Count, 1, DatabaseMemory.Capacity);
        Assert.All(known.Keys.Cast<object>(), static key => Assert.IsType<UInt128>(key));

        static SqliteConnection Connection(int number) => new($"Data Source=tenant-{number}.db;Password=s3cret");
    }

    /// <summary>What one tenant's server does not know, another's may.</summary>
    [Fact]
    public async Task EFCore_WithADatabasePerTenant_AServerWithoutSkipLocked_IsRememberedAlone()
    {
        await using var old = new MySqlTable { Knows = static sql => !sql.Contains("SKIP LOCKED", StringComparison.Ordinal) };
        await using var current = new MySqlTable();
        var tenant = old;
        await using var host = EFCoreHost.Create<MySqlByNameContext>(
            MySql, () => new MySqlConnection(tenant.ConnectionString), new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        Assert.True(await host.Store.TryCreateAsync("one", State("one"), Ttl));
        Assert.True(await host.Store.TryCreateAsync("two", State("two"), Ttl));
        Assert.Single(old.Sql, static sql => sql.Contains("SKIP LOCKED", StringComparison.Ordinal));

        tenant = current;
        Assert.True(await host.Store.TryCreateAsync("one", State("one"), Ttl));

        Assert.Single(current.Sql, static sql => sql.Contains("SKIP LOCKED", StringComparison.Ordinal));
    }

    /// <summary>
    /// A Galera node that has dropped out of its cluster refuses every statement with 1047 and keeps its sessions. What
    /// the client does to a pooled session before it hands it out goes through, so it takes the session for good.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task MySql_ANodeOutsideItsCluster_IsLeftAtTheFirstRefusal(string kind)
    {
        await using var alone = new MySqlTable();
        await using var cluster = new MySqlTable();
        await using var address = new Round70MovingAddress(alone.Port);
        await using var host = kind == "package"
            ? PackageHost(alone.ConnectionStringAt(address.Port))
            : EFCoreHost.Create<MySqlByNameContext>(MySql, () => new MySqlConnection(alone.ConnectionStringAt(address.Port)));
        Assert.True(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));

        alone.Refusal = MySqlServer.Reply.Error(1047, "08S01", "WSREP has not yet prepared node for application use");
        var refusal = await Assert.ThrowsAsync<MySqlException>(() => host.Store.TryRenewLeaseAsync("run", "owner", Lease));
        // The engine hears of it as well: an outage, on a server whose pool has just been emptied.
        Assert.True(((IFlowStoreFaults)host.Store).IsOutage(refusal));
        Assert.True(((IFlowStoreFaults)host.Store).IsRefusedAsReadOnly(refusal));
        address.Target = cluster.Port;

        Assert.True(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));
    }

    // ------------------------------------------------------------------- a raised isolation level

    /// <summary>
    /// With default_transaction_isolation raised PostgreSQL refuses checkpoints of different runs over each other, by the
    /// index page they touch. Each write of the store is about one row, by its key, for which READ COMMITTED is enough. A
    /// read cannot be refused for a writer at that level, so it stays as it is.
    /// </summary>
    [Theory]
    [InlineData("serializable", true)]
    [InlineData("repeatable read", true)]
    [InlineData("read committed", false)]
    [InlineData("read uncommitted", false)]
    public async Task EFCore_OnPostgreSql_WhereTheDefaultIsolationLevelIsRaised_EachWriteRunsAtReadCommitted(string level, bool isRaised)
    {
        await using var server = new LevelServer(level);
        await using var host = server.CreateStore<PostgreSqlByNameContext>();
        var store = host.Store;

        Assert.True(await store.TryCreateAsync("run", State("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));
        Assert.True(await store.TryRenewLeaseAsync("run", "owner", Lease));
        Assert.True(await store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"));
        await store.ReleaseLeaseAsync("run", "owner");
        Assert.True(await store.TryDeleteAsync("run"));
        Assert.Null(await store.LoadAsync("run"));

        // The prune, the replacement of an expired ledger and the INSERT are the create's.
        Assert.Equal(["DELETE", "UPDATE", "INSERT", "UPDATE", "UPDATE", "UPDATE", "UPDATE", "DELETE"], server.Writes.Select(static write => write.Verb));
        Assert.All(server.Writes, write => Assert.Equal(isRaised, write.IsAtReadCommitted));
        Assert.Equal(isRaised ? 8 : 0, server.Control.Count(static control => control.StartsWith("COMMIT", StringComparison.Ordinal)));
        Assert.Equal(isRaised ? 16 : 0, server.Control.Count);
        Assert.Equal(1, server.Questions);
    }

    /// <summary>A prune that fails is only logged, and the create goes on. In one transaction with it PostgreSQL would refuse all that follows.</summary>
    [Fact]
    public async Task EFCore_OnPostgreSql_APruneThatFailsInItsTransaction_DoesNotTakeTheCreateWithIt()
    {
        await using var server = new LevelServer("serializable") { RefusesThePrune = true };
        await using var host = server.CreateStore<PostgreSqlByNameContext>();

        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Equal(["BEGIN", "ROLLBACK", "BEGIN", "COMMIT", "BEGIN", "COMMIT"], server.Control.Select(static control => control.Split(' ')[0]));
    }

    /// <summary>The same for a ledger that EF Core saves itself, because the application has a column of its own in the table.</summary>
    [Fact]
    public async Task EFCore_OnPostgreSql_ALedgerThatEFCoreSaves_IsInsertedAtReadCommitted()
    {
        await using var server = new LevelServer("serializable");
        await using var host = server.CreateStore<AuditedPostgreSqlByNameContext>();

        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        var insert = Assert.Single(server.Writes, static write => write.Verb == "INSERT");
        Assert.Contains("created_by", insert.Sql, StringComparison.Ordinal);
        Assert.True(insert.IsAtReadCommitted);
        Assert.Equal("COMMIT", server.Control[^1]);
    }

    // ------------------------------------------------------------------- the create that loses

    /// <summary>
    /// Whoever starts a flow and the job that executes it both create the ledger, so one of them loses at every start.
    /// EF Core logs an INSERT that fails as an error, twice, before the store sees the exception.
    /// </summary>
    [Fact]
    public async Task EFCore_ACreateThatFindsALiveRun_LogsNoError()
    {
        await using var file = await FlowFile.CreateAsync();
        var log = new LevelLog();
        await using var services = file.Services(options => options.UseLoggerFactory(log));
        var store = file.Store(services);

        Assert.True(await store.TryCreateAsync("run", State("run"), Ttl));
        Assert.False(await store.TryCreateAsync("run", State("run"), Ttl));

        Assert.NotEmpty(log.Entries);
        Assert.DoesNotContain(log.Entries, static entry => entry.Level >= LogLevel.Error);
    }

    /// <summary>
    /// The two may come at the same moment, and neither sees the other's run when it looks. One INSERT comes second then,
    /// and must not fail over it.
    /// </summary>
    [Theory]
    [InlineData("postgresql", true)]
    [InlineData("postgresql", false)]
    [InlineData("sqlserver", true)]
    [InlineData("sqlserver", false)]
    public async Task EFCore_ACreateThatMeetsAnother_LogsNoError(string provider, bool isThere)
    {
        var log = new LevelLog();
        await using var server = new CreateServer(provider, isThere);
        await using var host = server.CreateStore(log);

        Assert.Equal(!isThere, await host.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Matches(
            provider == "postgresql"
                ? @"^INSERT INTO ""asyncresponse_flow_state"" \(""flow_id"", (""\w+"", ){3}""\w+""\) VALUES \(\S+, \S+, \S+, \S+, \S+\) ON CONFLICT DO NOTHING RETURNING 1;?$"
                // Without a lock that lasts: it would lie on the next run by id, and wait for whoever has that one open.
                : @"^SET IMPLICIT_TRANSACTIONS OFF; BEGIN TRY IF NOT EXISTS \(SELECT 1 FROM \[asyncresponse_flow_state\] WHERE \[flow_id\] = @v0\) " +
                  @"BEGIN INSERT INTO \[asyncresponse_flow_state\] \(\[flow_id\], (\[\w+\], ){3}\[\w+\]\) VALUES \(@v0, @v1, @v2, @v3, @v4\); SELECT 1; END ELSE SELECT 0; END TRY " +
                  @"BEGIN CATCH IF ERROR_NUMBER\(\) NOT IN \(2627, 2601\) OR XACT_STATE\(\) = -1 THROW; SELECT 0; END CATCH;$",
            Assert.Single(server.Sql, static sql => sql.Contains("INSERT", StringComparison.Ordinal)));
        Assert.NotEmpty(log.Entries);
        Assert.DoesNotContain(log.Entries, static entry => entry.Level >= LogLevel.Error);
    }

    /// <summary>What an application adds to the ledger's table it fills in as EF Core saves the record. A statement of the store's would leave it out.</summary>
    [Fact]
    public async Task EFCore_ATableWithAColumnOfTheApplications_IsFilledByEFCore()
    {
        await using var server = new CreateServer("sqlserver", isThere: false);
        await using var host = server.CreateStore<AuditedContext>(new LevelLog());

        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        var insert = Assert.Single(server.Sql, static sql => sql.Contains("INSERT", StringComparison.Ordinal));
        Assert.Contains("[created_by]", insert, StringComparison.Ordinal);
        Assert.DoesNotContain("NOT EXISTS", insert, StringComparison.Ordinal);
    }

    /// <summary>The other creator may win behind the look. That still ends as a run that exists, and with one run.</summary>
    [Fact]
    public async Task EFCore_ACreateThatLosesBehindTheLook_IsARunThatExists()
    {
        await using var file = await FlowFile.CreateAsync();
        var peer = new BeforeTheInsert(() => file.InsertAsync("run", expired: false));
        await using var services = file.Services(options => options.AddInterceptors(peer));

        Assert.False(await file.Store(services).TryCreateAsync("run", State("run"), Ttl));

        Assert.True(peer.WasThere);
        Assert.Equal(["run"], await file.IdsAsync());
    }

    /// <summary>A look replaces a write that such a server would have refused, so what it finds counts as little as any other answer of it.</summary>
    [Fact]
    public async Task EFCore_ALiveRunOnAServerThatTakesNoWrites_IsNoAnswerToACreate()
    {
        await using var server = new TdsServer
        {
            Respond = static statement => Task.FromResult(
                statement.Contains("Updateability") ? TdsServer.Reply.Rows([("", TdsServer.Type.Int)], [[1]])
                : statement.Contains("EXISTS") ? TdsServer.Reply.Rows([("", TdsServer.Type.Bit)], [[true]])
                : statement.Contains("INSERT") ? TdsServer.Reply.Error(3906, "Failed to update database \"d\" because the database is read-only.")
                : TdsServer.Reply.Affected(0))
        };
        await using var services = new ServiceCollection()
            .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(At(server)))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var store = new EFCoreFlowStateStore<CollatedFlowDbContext>(services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions()));

        Assert.NotNull(await Record.ExceptionAsync(() => store.TryCreateAsync("run", State("run"), Ttl)));
    }

    /// <summary>The same loss on MySQL sent the ledger twice in four statements, the first of which failed.</summary>
    [Fact]
    public async Task MySql_ACreateThatFindsALiveRun_SendsNoLedger()
    {
        await using var table = new MySqlTable { HasLiveRun = true };
        await using var host = PackageHost(table.ConnectionString);

        Assert.False(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.DoesNotContain(table.Sql, static sql => sql.Contains("Round71.Flow", StringComparison.Ordinal));
    }

    /// <summary>A replica that has the run is no source of "there is one already" either: the run may be over on the primary, and the id free.</summary>
    [Fact]
    public async Task MySql_ALiveRunOnAReplica_IsNoAnswerToACreate()
    {
        await using var table = new MySqlTable { HasLiveRun = true, TakesWrites = false };
        await using var host = PackageHost(table.ConnectionString);

        Assert.NotNull(await Record.ExceptionAsync(() => host.Store.TryCreateAsync("run", State("run"), Ttl)));
    }

    // ------------------------------------------------------------------- the prune on MySQL

    /// <summary>
    /// The optimizer may read the whole table for a DELETE that names a thousand ids. At REPEATABLE READ InnoDB then
    /// locks every run it passes, and waits behind the one that somebody else has locked.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task MySql_ThePrune_TouchesTheExpiredRowsAlone(string kind)
    {
        await using var table = new MySqlTable { Expired = ["old-1", "it's old"] };
        await using var host = MySqlHost(kind, table, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        var sent = table.Sql;
        var level = sent.FindIndex(static sql => sql.Contains("isolation level read committed", StringComparison.OrdinalIgnoreCase));
        var locking = sent.FindIndex(static sql => sql.Contains("SKIP LOCKED", StringComparison.Ordinal));
        var delete = sent.FindIndex(static sql => sql.StartsWith("DELETE", StringComparison.Ordinal));
        var commit = sent.FindIndex(static sql => sql.StartsWith("commit", StringComparison.OrdinalIgnoreCase));
        Assert.True(level >= 0 && level < locking && locking < delete && delete < commit, string.Join(" | ", sent));
        Assert.Matches(
            @"^DELETE run FROM [`""]asyncresponse_flow_state[`""] AS run FORCE INDEX \(`?PRIMARY`?\) WHERE run\.[`""]?flow_id[`""]? IN \('old-1', ?'it(\\'|'')s old'\);?$",
            sent[delete]);
        Assert.Empty(table.Expired);
    }

    /// <summary>
    /// A server that logs statements, not rows, refuses to write at READ COMMITTED (1665). It is pruned at REPEATABLE
    /// READ, and asked once.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task MySql_AServerThatLogsStatements_IsPrunedAllTheSame(string kind)
    {
        await using var table = new MySqlTable { Expired = ["old-1"], LogsStatements = true };
        var log = new LevelLog();
        await using var host = MySqlHost(kind, table, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero }, log);

        Assert.True(await host.Store.TryCreateAsync("one", State("one"), Ttl));
        Assert.Empty(table.Expired);

        table.Expired = ["old-2"];
        Assert.True(await host.Store.TryCreateAsync("two", State("two"), Ttl));
        Assert.Empty(table.Expired);
        Assert.Single(table.Sql, static sql => sql.Contains("isolation level read committed", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(log.Entries, static entry => entry.Text.Contains("prune failed", StringComparison.Ordinal));
    }

    /// <summary>The store takes any unique key on the whole flow id. The prune has to go by that one, whatever it is called.</summary>
    [Fact]
    public async Task MySql_ThePrune_GoesByTheKeyTheTableHas()
    {
        await using var table = new MySqlTable { Expired = ["old-1"], Key = "flow_key" };
        await using var host = PackageHost(table.ConnectionString, pruneInterval: TimeSpan.Zero, isVerified: false);

        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Contains("FORCE INDEX (`flow_key`)", Assert.Single(table.Sql, static sql => sql.StartsWith("DELETE", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    /// <summary>EF Core's store never sees the table, whose key may have another name (1176). The locked rows are deleted without the hint then.</summary>
    [Fact]
    public async Task EFCore_OnMySql_ATableWithoutAPrimaryKey_IsPrunedAllTheSame()
    {
        await using var table = new MySqlTable { Expired = ["old-1"], Key = "flow_key" };
        await using var host = MySqlHost("efcore", table, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        Assert.True(await host.Store.TryCreateAsync("one", State("one"), Ttl));
        Assert.Empty(table.Expired);

        table.Expired = ["old-2"];
        Assert.True(await host.Store.TryCreateAsync("two", State("two"), Ttl));
        Assert.Empty(table.Expired);
        Assert.Single(table.Sql, static sql => sql.Contains("FORCE INDEX", StringComparison.Ordinal));
        Assert.Equal(2, table.Sql.Count(static sql => sql.Contains("SKIP LOCKED", StringComparison.Ordinal)));
    }

    // -------------------------------------------------------------- settings that can never work

    /// <summary>
    /// With autocommit off none of the store's single statements is ever committed, although each reports success. And
    /// where client and server disagree about the backslash, a ledger comes back as another text.
    /// </summary>
    [Theory]
    [InlineData("0", "STRICT_TRANS_TABLES", "", "autocommit")]
    [InlineData("1", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", "", "Add No Backslash Escapes=true")]
    [InlineData("1", "ANSI_QUOTES,no_backslash_escapes", "No Backslash Escapes=false", "Add No Backslash Escapes=true")]
    [InlineData("1", "STRICT_TRANS_TABLES", "No Backslash Escapes=true", "Remove No Backslash Escapes")]
    public async Task MySql_SettingsUnderWhichNoLedgerCanBeKept_FailTheHostStart(string autocommit, string sqlMode, string option, string advice)
    {
        await using var table = new MySqlTable { Autocommit = autocommit, SqlMode = sqlMode };
        await using var host = BuildHost(builder => builder.WithMySqlDurableFlows(options => options.ConnectionString = table.ConnectionString + option));

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.StartsWith("The MySQL durable-flow store", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(advice, refusal.Message, StringComparison.Ordinal);

        // A process that runs no hosted service finds out at the first operation, before it writes.
        var store = host.GetRequiredService<IFlowStateStore>();
        Assert.Contains(advice, (await Assert.ThrowsAsync<InvalidOperationException>(() => store.TryCreateAsync("run", State("run"), Ttl))).Message, StringComparison.Ordinal);
        Assert.DoesNotContain(table.Sql, static sql => sql.StartsWith("INSERT", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("STRICT_TRANS_TABLES", "")]
    [InlineData("STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", "No Backslash Escapes=true")]
    [InlineData("", "")]
    public async Task MySql_SettingsThatWork_DoNotFailTheHostStart(string sqlMode, string option)
    {
        await using var table = new MySqlTable { SqlMode = sqlMode };
        await using var host = BuildHost(builder => builder.WithMySqlDurableFlows(options => options.ConnectionString = table.ConnectionString + option));

        await StartAsync(host);
        Assert.True(await host.GetRequiredService<IFlowStateStore>().TryCreateAsync("run", State("run"), Ttl));
    }

    /// <summary>EF Core commits nothing there either: it opens no transaction around a single statement.</summary>
    [Fact]
    public async Task EFCore_OnMySql_AutocommitOff_FailsTheHostStart()
    {
        await using var table = new MySqlTable { Autocommit = "0" };
        await using var host = MySqlHost("efcore", table);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync().WaitAsync(HangGuard));
        Assert.Contains("autocommit", refusal.Message, StringComparison.Ordinal);
        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Store.TryCreateAsync("run", State("run"), Ttl));
        Assert.DoesNotContain(table.Sql, static sql => sql.StartsWith("INSERT", StringComparison.Ordinal));
    }

    /// <summary>Asked once: every operation of every flow goes through the same place.</summary>
    [Fact]
    public async Task EFCore_OnMySql_TheServerIsAskedOnce()
    {
        await using var table = new MySqlTable();
        await using var host = MySqlHost("efcore", table);

        await host.StartAsync().WaitAsync(HangGuard);
        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));
        Assert.True(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));

        Assert.Single(table.Sql, static sql => sql.Contains("@@autocommit", StringComparison.Ordinal));
    }

    /// <summary>A server that cannot be asked keeps no host from starting. The first operation asks it.</summary>
    [Fact]
    public async Task EFCore_OnMySql_AServerThatIsAway_DoesNotFailTheHostStart()
    {
        var table = new MySqlTable();
        var connectionString = table.ConnectionString;
        await table.DisposeAsync();
        var log = new LevelLog();
        await using var host = EFCoreHost.Create<MySqlByNameContext>(MySql, () => new MySqlConnection(connectionString), log: log);

        await host.StartAsync().WaitAsync(HangGuard);

        Assert.Equal(LogLevel.Warning, Assert.Single(log.Entries).Level);
    }

    /// <summary>
    /// A house rule keeps strings in one-byte columns. The binary collation alone let such a key pass, and every
    /// character outside the code page turned into a question mark: two ids of one length were one run.
    /// </summary>
    [Fact]
    public async Task EFCore_TheFlowId_IsKeptInAUnicodeColumn_WhateverTheModelsConvention()
    {
        await using var context = SqlServerContext<OneByteStringsContext>();

        Assert.Contains("[flow_id] nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL", context.Database.GenerateCreateScript(), StringComparison.Ordinal);
        await VerifyAsync<OneByteStringsContext>(static options => options.UseSqlServer("Server=unused;Database=unused"));
    }

    /// <summary>An application that has the column already is not asked for a migration.</summary>
    [Fact]
    public async Task EFCore_TheFlowIdsMapping_NeedsNoMigration()
    {
        await using var before = SqlServerContext<EarlierMappingContext>();
        await using var now = SqlServerContext<CollatedFlowDbContext>();

        Assert.Empty(now.GetService<IMigrationsModelDiffer>().GetDifferences(ModelOf(before), ModelOf(now)));

        static IRelationalModel ModelOf(DbContext context) => context.GetService<IDesignTimeModel>().Model.GetRelationalModel();
    }

    /// <summary>What the application says after the mapping wins over it, so the host start still has to look.</summary>
    [Fact]
    public async Task EFCore_AFlowIdInAOneByteColumn_FailsTheHostStart()
    {
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(
            () => VerifyAsync<OneByteFlowIdContext>(static options => options.UseSqlServer("Server=unused;Database=unused")));

        Assert.Contains("varchar(400)", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("HasColumnType", refusal.Message, StringComparison.Ordinal);
        // In UTF-8 such a column holds every character.
        await VerifyAsync<Utf8FlowIdContext>(static options => options.UseSqlServer("Server=unused;Database=unused"));
    }

    /// <summary>EF Core's own database in memory, and Cosmos DB's provider: every write of the store is one that only relational providers have.</summary>
    [Fact]
    public async Task EFCore_AProviderThatIsNotRelational_FailsTheHostStart()
    {
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(
            () => VerifyAsync<NotRelationalContext>(static options => options.UseSqlite("Data Source=unused")));

        Assert.Contains("Microsoft.EntityFrameworkCore.InMemory", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("relational", refusal.Message, StringComparison.Ordinal);
    }

    // -------------------------------------------------------------- a ledger the server does not take

    /// <summary>
    /// No retry helps a ledger over the server's packet, and the engine has to be told so by type. Where the store does
    /// not know the limit beforehand it learns it from the refusal, or from a connection that broke under a large ledger.
    /// </summary>
    [Theory]
    [InlineData("package", "refused")]
    [InlineData("package", "cut")]
    [InlineData("efcore", "refused")]
    [InlineData("efcore", "cut")]
    public async Task MySql_ALedgerOverTheServersPacket_IsRefusedByName(string kind, string end)
    {
        await using var table = new MySqlTable { MaxAllowedPacket = 1024 * 1024, EndsLargeStatementsWith = end };
        await using var host = MySqlHost(kind, table);
        var large = State("run", revision: 1, inputJson: $"\"{new string('x', 1_200_000)}\"");

        var checkpoint = await Assert.ThrowsAsync<FlowStateTooLargeException>(() => host.Store.TryUpdateAsync("run", large, 0, Ttl, "owner"));

        Assert.Contains("max_allowed_packet", checkpoint.Message, StringComparison.Ordinal);
        Assert.Equal(1024 * 1024 - MySqlFlowStateStore.PacketStatementHeadroomBytes, checkpoint.MaxStateBytes);
        Assert.True(checkpoint.SerializedSizeBytes > checkpoint.MaxStateBytes);
        large.Revision = 0;
        await Assert.ThrowsAsync<FlowStateTooLargeException>(() => host.Store.TryCreateAsync("run", large, Ttl));
    }

    /// <summary>
    /// A connection can break under a large ledger that fits, too. That is an outage, and the ledger is offered again. How
    /// large it is depends on the connection string: with No Backslash Escapes=true the client doubles no backslash.
    /// </summary>
    [Theory]
    [InlineData("package", 'x', 64, "", "STRICT_TRANS_TABLES")]
    [InlineData("efcore", 'x', 64, "", "STRICT_TRANS_TABLES")]
    [InlineData("package", '\\', 2, "No Backslash Escapes=true;", "NO_BACKSLASH_ESCAPES")]
    [InlineData("efcore", '\\', 2, "No Backslash Escapes=true;", "NO_BACKSLASH_ESCAPES")]
    public async Task MySql_AConnectionThatBreaksUnderALedgerThatFits_IsNoRefusal(string kind, char filler, int packetMegabytes, string option, string sqlMode)
    {
        await using var table = new MySqlTable { MaxAllowedPacket = packetMegabytes * 1024L * 1024, EndsLargeStatementsWith = "cut", Option = option, SqlMode = sqlMode };
        await using var host = MySqlHost(kind, table);
        // JSON writes a backslash as two: 1.2 MB of them, and 2.4 MB if the client doubled them once more.
        var large = State("run", revision: 1);
        large.LastMessage = new string(filler, filler == '\\' ? 600_000 : 1_200_000);

        var failure = await Record.ExceptionAsync(() => host.Store.TryUpdateAsync("run", large, 0, Ttl, "owner"));

        Assert.NotNull(failure);
        Assert.IsNotType<FlowStateTooLargeException>(failure);
    }

    // ------------------------------------------------------------------------------- helpers

    private static FlowState State(string flowId, long revision = 0, string inputJson = "{}") => new()
    {
        FlowId = flowId,
        FlowTypeName = "Round71.Flow",
        InputTypeName = "Round71.Input",
        InputJson = inputJson,
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow,
        Revision = revision
    };

    private static ServiceProvider BuildHost(Action<AsyncResponseRegistrationBuilder> durableFlows)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        durableFlows(services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport());
        return services.BuildServiceProvider();
    }

    private static Task StartAsync(IServiceProvider host)
    {
        typeof(MySqlFlowStateStore).GetProperty(nameof(MySqlFlowStateStore.StartupProbeTimeout), BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(host.GetRequiredService<IFlowStateStore>(), NoLimit);
        return host.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    private static TContext SqlServerContext<TContext>() where TContext : DbContext
        => (TContext)Activator.CreateInstance(
            typeof(TContext), new DbContextOptionsBuilder<TContext>().UseSqlServer("Server=unused;Database=unused").Options)!;

    /// <summary>What the host start asks of a store on <typeparamref name="TContext"/>. No server is contacted.</summary>
    private static async Task VerifyAsync<TContext>(Action<DbContextOptionsBuilder> configure) where TContext : DbContext
    {
        await using var services = new ServiceCollection()
            .AddDbContextFactory<TContext>(configure)
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        IFlowStateStoreStartupProbe store = new EFCoreFlowStateStore<TContext>(
            services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions()));
        await store.VerifyConfigurationAsync(CancellationToken.None);
    }

    // A slow machine may need longer than the servers' own strings allow.
    private static string At(PgServer server, int port) => new NpgsqlConnectionStringBuilder(server.ConnectionString()) { Port = port, Timeout = 30 }.ConnectionString;

    private static string At(TdsServer server) => server.ConnectionString() + ";Connect Timeout=30";

    /// <summary>A PostgreSQL server without any run: the primary, or the standby that it has become.</summary>
    private static PgServer Postgres(bool takesWrites) => new()
    {
        Respond = statement => Task.FromResult(
            statement.Contains("pg_terminate_backend") ? PgServer.Reply.Error(PostgresErrorCodes.AdminShutdown, "terminating connection due to administrator command")
            : statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("refuses_writes", PgServer.Int4)], [takesWrites ? 0 : 1])
            : statement.Contains("SELECT") ? PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)])
            : takesWrites ? PgServer.Reply.Command(statement.Sql)
            : PgServer.Reply.Error(PostgresErrorCodes.ReadOnlySqlTransaction, "cannot execute UPDATE in a read-only transaction"))
    };

    private static StoreHost MySqlHost(string kind, MySqlTable table, EFCoreDurableFlowOptions? options = null, LevelLog? log = null)
        => kind == "package"
            ? PackageHost(table.ConnectionString, options?.PruneInterval, log: log)
            : EFCoreHost.Create<MySqlByNameContext>(MySql, () => new MySqlConnection(table.ConnectionString), options, log);

    /// <summary>The MySQL package's store. Unless a test is about the table, it counts as verified: the scripted server has a catalog, but no use for one.</summary>
    private static StoreHost PackageHost(string connectionString, TimeSpan? pruneInterval = null, bool isVerified = true, LevelLog? log = null)
    {
        var store = new MySqlFlowStateStore(
            Options.Create(new MySqlDurableFlowOptions { ConnectionString = connectionString, PruneInterval = pruneInterval ?? TimeSpan.FromHours(1) }),
            log?.For<MySqlFlowStateStore>())
        {
            StartupProbeTimeout = NoLimit
        };
        if (isVerified)
            typeof(MySqlFlowStateStore).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);
        if (pruneInterval is null)
            typeof(MySqlFlowStateStore).GetField("_lastPruneTicks", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, Stopwatch.GetTimestamp());
        return new StoreHost(store, () =>
        {
            MySqlConnection.ClearPool(new MySqlConnection(connectionString));
            return ValueTask.CompletedTask;
        });
    }

    /// <summary>A store, and what is left to clean up after it.</summary>
    private sealed class StoreHost(IFlowStateStore store, Func<ValueTask> cleanUp) : IAsyncDisposable
    {
        public IFlowStateStore Store => store;

        public Task StartAsync() => ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None);

        public ValueTask DisposeAsync() => cleanUp();
    }

    private static class EFCoreHost
    {
        /// <summary>The EF Core store on contexts that take their connections from <paramref name="connect"/> and say that <paramref name="provider"/> made them.</summary>
        public static StoreHost Create<TContext>(
            string provider, Func<DbConnection> connect, EFCoreDurableFlowOptions? options = null, LevelLog? log = null, LevelLog? contextLog = null)
            where TContext : DbContext
        {
            var services = new ServiceCollection()
                .AddSingleton(new NamedServer(provider, connect, contextLog))
                .AddDbContext<TContext>()
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            var store = new EFCoreFlowStateStore<TContext>(
                services.GetRequiredService<IServiceScopeFactory>(),
                Options.Create(options ?? new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }),
                log?.For<EFCoreFlowStateStore<TContext>>())
            {
                StartupProbeTimeout = NoLimit
            };
            return new StoreHost(store, async () =>
            {
                await services.DisposeAsync();
                using var connection = connect();
                if (connection is MySqlConnection mySql)
                    MySqlConnection.ClearPool(mySql);
                else if (connection is NpgsqlConnection postgres)
                    NpgsqlConnection.ClearPool(postgres);
            });
        }
    }

    /// <summary>
    /// The flow table on a scripted MySQL server: expired rows, a live run or none, and the settings and limits a real
    /// server refuses statements for. Reads the statements of the package's store and of EF Core's alike.
    /// </summary>
    private sealed class MySqlTable : IAsyncDisposable
    {
        private readonly MySqlServer _server;
        private readonly string _name = $"Application Name=r71-{Guid.NewGuid():N};";
        private readonly ConcurrentDictionary<int, string> _levels = new();

        public MySqlTable() => _server = new MySqlServer { Respond = Answer };

        public int Port => _server.Port;

        public string ConnectionString => ConnectionStringAt(Port);

        public string ConnectionStringAt(int port) => MySqlServer.ConnectionString(port, _name + Option);

        /// <summary>An option of the connection string.</summary>
        public string Option { get; init; } = "";

        /// <summary>Every statement the store has sent, in one line each, without what the client sends of its own accord.</summary>
        public List<string> Sql => [.. _server.Statements.Select(static statement => Regex.Replace(statement.Sql, @"\s+", " ").Trim())];

        /// <summary>The ids of the expired rows that nobody has locked.</summary>
        public string[] Expired { get; set; } = [];

        /// <summary>Whether there is a live run under every id.</summary>
        public bool HasLiveRun { get; init; }

        public bool TakesWrites { get; init; } = true;

        /// <summary>What every statement but SET is answered with, if anything.</summary>
        public MySqlServer.Reply? Refusal { get; set; }

        /// <summary>Whether the server knows a statement's syntax.</summary>
        public Func<string, bool> Knows { get; init; } = static _ => true;

        /// <summary>The name of the unique key on the flow id.</summary>
        public string Key { get; init; } = "PRIMARY";

        /// <summary>Whether <c>binlog_format</c> is STATEMENT.</summary>
        public bool LogsStatements { get; init; }

        public string Autocommit { get; init; } = "1";

        public string SqlMode { get; init; } = "STRICT_TRANS_TABLES";

        public long MaxAllowedPacket { get; init; } = 64 * 1024 * 1024;

        /// <summary>How a statement of a megabyte or more ends: "refused" with 1153, or "cut" with the connection.</summary>
        public string? EndsLargeStatementsWith { get; init; }

        private MySqlServer.Reply Answer(MySqlServer.Statement statement)
        {
            var sql = statement.Sql.TrimStart();
            if (Regex.Match(sql, "^set session transaction isolation level ([a-z ]+)", RegexOptions.IgnoreCase) is { Success: true } level)
                _levels[statement.Session] = level.Groups[1].Value.Trim();
            if (sql.StartsWith("SET ", StringComparison.OrdinalIgnoreCase))
                return MySqlServer.Reply.Affected(0);
            if (Refusal is { } refusal)
                return refusal;
            if (!Knows(sql))
                return MySqlServer.Reply.Error(1064, "42000", "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version");
            if (sql.Length > 1_000_000 && EndsLargeStatementsWith is { } end)
            {
                return end == "cut"
                    ? throw new IOException("the connection is cut")
                    : MySqlServer.Reply.Error(1153, "08S01", "Got a packet bigger than 'max_allowed_packet' bytes");
            }

            if (sql.Contains("information_schema", StringComparison.Ordinal))
                return Catalog(sql);
            if (Regex.IsMatch(sql, "SKIP LOCKED|^DELETE", RegexOptions.IgnoreCase))
                return Prune(statement.Session, sql);
            if (Regex.IsMatch(sql, "^(INSERT|UPDATE)", RegexOptions.IgnoreCase))
                return Write(sql);
            if (Regex.Matches(sql, @"@@(\w+)") is { Count: > 0 } settings && !sql.Contains("innodb_read_only", StringComparison.Ordinal))
                return MySqlServer.Reply.Table([.. settings.Select(static setting => (setting.Value, TypeOf(setting.Groups[1].Value)))], [.. settings.Select(setting => ValueOf(setting.Groups[1].Value))]);
            return sql.StartsWith("SELECT", StringComparison.OrdinalIgnoreCase) ? Look(sql) : MySqlServer.Reply.Affected(0);
        }

        /// <summary>A question about one run: whether it is there, and whether the server may say so.</summary>
        private MySqlServer.Reply Look(string sql)
        {
            var asksForWrites = sql.Contains("innodb_read_only", StringComparison.Ordinal);
            if (asksForWrites && !sql.Contains("flow_id", StringComparison.Ordinal))
                return MySqlServer.Reply.Table([("refuses_writes", MySqlServer.Type.BigInt)], [TakesWrites ? 0L : 1L]);
            if (asksForWrites)
                return MySqlServer.Reply.Table([("run", MySqlServer.Type.Text), ("refuses_writes", MySqlServer.Type.BigInt)], [HasLiveRun ? "run" : null, TakesWrites ? 0L : 1L]);
            if (sql.Contains("EXISTS", StringComparison.OrdinalIgnoreCase))
                return MySqlServer.Reply.Table([("found", MySqlServer.Type.BigInt)], [HasLiveRun ? 1L : 0L]);
            return HasLiveRun ? MySqlServer.Reply.Table([("1", MySqlServer.Type.BigInt)], [1L]) : MySqlServer.Reply.Table([("1", MySqlServer.Type.BigInt)]);
        }

        private MySqlServer.Reply Write(string sql)
        {
            if (!TakesWrites)
                return MySqlServer.Reply.Error(1290, "HY000", "The MySQL server is running with the --read-only option so it cannot execute this statement");
            if (sql.StartsWith("INSERT", StringComparison.OrdinalIgnoreCase))
                return HasLiveRun ? MySqlServer.Reply.Error(1062, "23000", "Duplicate entry 'run' for key 'asyncresponse_flow_state.PRIMARY'") : MySqlServer.Reply.Affected(1);

            // The replacement of an expired ledger finds none; every other update finds its run.
            return MySqlServer.Reply.Affected(Regex.IsMatch(sql, "expires_at_utc[`\"]? <= ") && !sql.Contains("lease_id = '", StringComparison.Ordinal) && sql.Contains("state_json", StringComparison.Ordinal) ? (byte)0 : (byte)1);
        }

        private MySqlServer.Reply Prune(int session, string sql)
        {
            if (LogsStatements && _levels.GetValueOrDefault(session) == "read committed")
                return MySqlServer.Reply.Error(1665, "HY000", "Cannot execute statement: impossible to write to binary log since BINLOG_FORMAT = STATEMENT and at least one table uses a storage engine limited to row-based logging.");
            if (!sql.StartsWith("DELETE", StringComparison.OrdinalIgnoreCase))
                return MySqlServer.Reply.Table([("flow_id", MySqlServer.Type.Text)], [.. Expired.Select(static id => new object?[] { id })]);
            if (Regex.Match(sql, @"FORCE INDEX \(`?(\w+)`?\)") is { Success: true } hint && hint.Groups[1].Value != Key)
                return MySqlServer.Reply.Error(1176, "42000", $"Key '{hint.Groups[1].Value}' doesn't exist in table 'run'");

            var pruned = (byte)Expired.Length;
            Expired = [];
            return MySqlServer.Reply.Affected(pruned);
        }

        private static MySqlServer.Type TypeOf(string setting) => setting == "sql_mode" ? MySqlServer.Type.Text : MySqlServer.Type.BigInt;

        private object? ValueOf(string setting) => setting switch
        {
            "max_allowed_packet" => MaxAllowedPacket,
            "autocommit" => Autocommit,
            "sql_mode" => SqlMode,
            _ => throw new ArgumentOutOfRangeException(nameof(setting), setting, null)
        };

        /// <summary>The table as the store creates it, except for its key.</summary>
        private MySqlServer.Reply Catalog(string sql)
        {
            if (sql.Contains("STATISTICS", StringComparison.Ordinal))
                return MySqlServer.Reply.Table([("INDEX_NAME", MySqlServer.Type.Text)], [Key]);

            const MySqlServer.Type text = MySqlServer.Type.Text;
            const MySqlServer.Type number = MySqlServer.Type.BigInt;
            return MySqlServer.Reply.Table(
                [("name", text), ("data", text), ("type", text), ("collation", text), ("nullable", text), ("length", number), ("precision", number), ("charset", text), ("default", text), ("extra", text)],
                ["flow_id", "varchar", "varchar(400)", "utf8mb4_bin", "NO", 400L, null, "utf8mb4", null, ""],
                ["state_json", "longtext", "longtext", "utf8mb4_bin", "NO", 4294967295L, null, "utf8mb4", null, ""],
                ["expires_at_utc", "datetime", "datetime(6)", null, "NO", null, 6L, null, null, ""],
                ["updated_at_utc", "datetime", "datetime(6)", null, "NO", null, 6L, null, null, ""],
                ["revision", "bigint", "bigint", null, "NO", null, null, null, "0", ""],
                ["lease_id", "varchar", "varchar(64)", "utf8mb4_bin", "YES", 64L, null, "utf8mb4", null, ""],
                ["lease_expires_at_utc", "datetime", "datetime(6)", null, "YES", null, 6L, null, null, ""]);
        }

        public ValueTask DisposeAsync() => _server.DisposeAsync();
    }

    /// <summary>A PostgreSQL server that runs a statement at <paramref name="level"/> unless told otherwise, and what it is sent.</summary>
    private sealed class LevelServer : IAsyncDisposable
    {
        private readonly PgServer _server = new();
        private readonly ConcurrentQueue<Write> _writes = new();
        private int _questions;

        public LevelServer(string level)
            => _server.Respond = statement => Task.FromResult(Answer(statement, level));

        public bool RefusesThePrune { get; init; }

        /// <summary>Everything that changes a row, and whether the client had begun a transaction at READ COMMITTED for it.</summary>
        public IReadOnlyList<Write> Writes => _writes.ToArray();

        public IReadOnlyList<string> Control => _server.TransactionControl;

        /// <summary>How often the store has asked for the level.</summary>
        public int Questions => Volatile.Read(ref _questions);

        public StoreHost CreateStore<TContext>() where TContext : DbContext
            => EFCoreHost.Create<TContext>(PostgreSql, () => new NpgsqlConnection(At(_server, _server.Port)), new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        private PgServer.Reply Answer(PgServer.Statement statement, string level)
        {
            if (statement.Contains("current_setting('default_transaction_isolation')"))
            {
                Interlocked.Increment(ref _questions);
                return PgServer.Reply.Rows([("current_setting", PgServer.Text)], [level]);
            }

            var sql = Regex.Replace(statement.Sql, @"\s+", " ").Trim();
            var verb = sql.Split(' ')[0];
            if (verb is not ("INSERT" or "UPDATE" or "DELETE"))
            {
                return statement.Contains("EXISTS")
                    ? PgServer.Reply.Rows([("exists", PgServer.Bool)], [false])
                    : PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)]);
            }

            _writes.Enqueue(new Write(verb, sql, _server.TransactionControl.LastOrDefault()?.StartsWith("BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED", StringComparison.Ordinal) == true));
            if (statement.Contains("SKIP LOCKED"))
                return RefusesThePrune ? PgServer.Reply.Error(PostgresErrorCodes.LockNotAvailable, "canceling statement due to lock timeout") : new PgServer.Reply(PgServer.ReplyKind.Command) { Tag = "DELETE 0" };
            if (statement.Contains("RETURNING 1"))
                return PgServer.Reply.Rows([("?column?", PgServer.Int4)], [[1]]);
            // There is no expired ledger to replace; every other update finds its run.
            return verb == "UPDATE" && statement.Contains("state_json") && statement.Contains("<=")
                ? new PgServer.Reply(PgServer.ReplyKind.Command) { Tag = "UPDATE 0" }
                : PgServer.Reply.Command(sql);
        }

        public ValueTask DisposeAsync() => _server.DisposeAsync();

        public sealed record Write(string Verb, string Sql, bool IsAtReadCommitted);
    }

    /// <summary>
    /// A server on which a creator finds no run to replace. With another creator's run there, the store learns of it from
    /// its own INSERT alone.
    /// </summary>
    private sealed class CreateServer(string provider, bool isThere) : IAsyncDisposable
    {
        private readonly PgServer? _postgres = provider == "postgresql" ? new PgServer { Respond = statement => Task.FromResult(AnswerPostgres(statement, isThere)) } : null;
        private readonly TdsServer? _sqlServer = provider == "sqlserver" ? new TdsServer { Respond = statement => Task.FromResult(AnswerSqlServer(statement, isThere)) } : null;

        public IEnumerable<string> Sql
            => (_postgres?.Statements.Select(static statement => statement.Sql) ?? _sqlServer!.Statements.Select(static statement => statement.Sql))
                .Select(static sql => Regex.Replace(sql, @"\s+", " ").Trim());

        public StoreHost CreateStore(LevelLog log)
            => _postgres is null
                ? CreateStore<CollatedFlowDbContext>(log)
                : EFCoreHost.Create<PostgreSqlByNameContext>(PostgreSql, () => new NpgsqlConnection(At(_postgres, _postgres.Port)), contextLog: log);

        /// <summary>The store on SQL Server's own provider.</summary>
        public StoreHost CreateStore<TContext>(LevelLog log) where TContext : DbContext
        {
            var services = new ServiceCollection()
                .AddDbContextFactory<TContext>(options => options
                    .UseSqlServer(At(_sqlServer!))
                    .UseLoggerFactory(log)
                    .EnableServiceProviderCaching(false))
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            return new StoreHost(
                new EFCoreFlowStateStore<TContext>(services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions())),
                services.DisposeAsync);
        }

        private static PgServer.Reply AnswerPostgres(PgServer.Statement statement, bool isThere)
            => statement.Contains("ON CONFLICT") ? PgServer.Reply.Rows([("?column?", PgServer.Int4)], isThere ? [] : [[1]])
                : statement.Contains("EXISTS") ? PgServer.Reply.Rows([("exists", PgServer.Bool)], [isThere])
                : statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("refuses_writes", PgServer.Int4)], [0])
                : new PgServer.Reply(PgServer.ReplyKind.Command) { Tag = statement.Contains("UPDATE") ? "UPDATE 0" : "DELETE 0" };

        private static TdsServer.Reply AnswerSqlServer(TdsServer.Statement statement, bool isThere)
            => statement.Contains("NOT EXISTS") ? new TdsServer.Reply(TdsServer.ReplyKind.Results)
                {
                    Results = [new TdsServer.Result([], [], isThere ? 0 : 1), new TdsServer.Result([("", TdsServer.Type.Int)], [[isThere ? 0 : 1]], 1)]
                }
                : statement.Contains("EXISTS") ? TdsServer.Reply.Rows([("", TdsServer.Type.Bit)], [isThere])
                : statement.Contains("Updateability") ? TdsServer.Reply.Rows([("", TdsServer.Type.Int)], [0])
                : TdsServer.Reply.Affected(statement.Contains("INSERT") ? 1 : 0);

        public async ValueTask DisposeAsync()
        {
            if (_postgres is not null)
                await _postgres.DisposeAsync();
            if (_sqlServer is not null)
                await _sqlServer.DisposeAsync();
        }
    }

    /// <summary>A database file with the flow table, for the EF Core store on SQLite.</summary>
    private sealed class FlowFile : IAsyncDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"ar-r71-efcore-{Guid.NewGuid():N}.db");

        public string ConnectionString => $"Data Source={_path}";

        public static async Task<FlowFile> CreateAsync()
        {
            var file = new FlowFile();
            await using var context = file.Context();
            await context.Database.EnsureCreatedAsync();
            return file;
        }

        public ServiceProvider Services(Action<DbContextOptionsBuilder> configure)
            => new ServiceCollection()
                .AddDbContextFactory<TestFlowDbContext>(options => configure(options.UseSqlite(ConnectionString)))
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        public EFCoreFlowStateStore<TestFlowDbContext> Store(IServiceProvider services)
            => new(services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }));

        public async Task InsertAsync(string flowId, bool expired)
        {
            await using var context = Context();
            context.Add(new DurableFlowStateRecord
            {
                FlowId = flowId,
                StateJson = FlowStateJson.Serialize(State(flowId)),
                ExpiresAtUtc = expired ? DateTime.UtcNow.AddDays(-1) : DateTime.UtcNow.AddDays(1),
                UpdatedAtUtc = DateTime.UtcNow
            });
            await context.SaveChangesAsync();
        }

        public async Task<string[]> IdsAsync()
        {
            await using var context = Context();
            return await context.Set<DurableFlowStateRecord>().Select(static record => record.FlowId).OrderBy(static id => id).ToArrayAsync();
        }

        private TestFlowDbContext Context() => new(new DbContextOptionsBuilder<TestFlowDbContext>().UseSqlite(ConnectionString).Options);

        public ValueTask DisposeAsync()
        {
            SqliteConnection.ClearPool(new SqliteConnection(ConnectionString));
            foreach (var file in new[] { _path, _path + "-wal", _path + "-shm" })
            {
                try
                {
                    File.Delete(file);
                }
                catch (IOException)
                {
                }
            }

            return ValueTask.CompletedTask;
        }
    }

    /// <summary>Has somebody else write just before the store's INSERT reaches the database.</summary>
    private sealed class BeforeTheInsert(Func<Task> write) : DbCommandInterceptor
    {
        public bool WasThere { get; private set; }

        public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            if (!WasThere && command.CommandText.Contains("INSERT", StringComparison.Ordinal))
            {
                WasThere = true;
                await write();
            }

            return result;
        }
    }

    /// <summary>Everything that is logged, with its level.</summary>
    private sealed class LevelLog : ILoggerFactory, ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Text)> _entries = new();

        public IReadOnlyCollection<(LogLevel Level, string Text)> Entries => _entries;

        public ILogger CreateLogger(string categoryName) => this;

        public ILogger<T> For<T>() => LoggerFactoryExtensions.CreateLogger<T>(this);

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _entries.Enqueue((logLevel, formatter(state, exception)));

        public void Dispose()
        {
        }
    }

    /// <summary>The server that a context by name goes to.</summary>
    /// <param name="Provider">The name its EF Core provider has.</param>
    /// <param name="Connect">Makes a connection of the server's real client.</param>
    /// <param name="Log">Gets what EF Core itself logs, if anything does.</param>
    internal sealed record NamedServer(string Provider, Func<DbConnection> Connect, ILoggerFactory? Log);

    /// <summary>
    /// A context that says another provider made it. The store goes by that name, and by what the server answers; the
    /// provider below, SQLite's, takes a connection of any client.
    /// </summary>
    internal abstract class ByNameContext(DbContextOptions options, NamedServer server, string? flowIdCollation) : DbContext(options)
    {
        private DatabaseFacade? _database;

        public override DatabaseFacade Database => _database ??= new NamedFacade(this, server.Provider);

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseSqlite(server.Connect(), contextOwnsConnection: true);
            if (server.Log is { } log)
                optionsBuilder.UseLoggerFactory(log).EnableServiceProviderCaching(false);
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: flowIdCollation);

        private sealed class NamedFacade(DbContext context, string provider) : DatabaseFacade(context)
        {
            public override string? ProviderName => provider;
        }
    }

    internal sealed class PostgreSqlByNameContext(DbContextOptions<PostgreSqlByNameContext> options, NamedServer server)
        : ByNameContext(options, server, flowIdCollation: null);

    internal sealed class AuditedPostgreSqlByNameContext(DbContextOptions<AuditedPostgreSqlByNameContext> options, NamedServer server)
        : ByNameContext(options, server, flowIdCollation: null)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            base.OnModelCreating(modelBuilder);
            modelBuilder.Entity<DurableFlowStateRecord>().Property<string?>("CreatedBy").HasColumnName("created_by");
        }
    }

    internal sealed class MySqlByNameContext(DbContextOptions<MySqlByNameContext> options, NamedServer server)
        : ByNameContext(options, server, AsyncResponseFlowIdCollations.MySql)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            base.OnModelCreating(modelBuilder);
            // SQLite's name for a text of any length is MySQL's for one of 64 KB.
            modelBuilder.Entity<DurableFlowStateRecord>().Property(static record => record.StateJson).HasColumnType("longtext");
        }
    }

    /// <summary>The ledger's table with a column of the application's beside it.</summary>
    internal sealed class AuditedContext(DbContextOptions<AuditedContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
            modelBuilder.Entity<DurableFlowStateRecord>().Property<string?>("CreatedBy").HasColumnName("created_by");
        }
    }

    /// <summary>The house rule of many SQL Server shops.</summary>
    internal sealed class OneByteStringsContext(DbContextOptions<OneByteStringsContext> options) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder) => configurationBuilder.Properties<string>().AreUnicode(false);

        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
    }

    internal sealed class OneByteFlowIdContext(DbContextOptions<OneByteFlowIdContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
            modelBuilder.Entity<DurableFlowStateRecord>().Property(static record => record.FlowId).IsUnicode(false);
        }
    }

    internal sealed class Utf8FlowIdContext(DbContextOptions<Utf8FlowIdContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: "Latin1_General_100_BIN2_UTF8");
            modelBuilder.Entity<DurableFlowStateRecord>().Property(static record => record.FlowId).IsUnicode(false);
        }
    }

    /// <summary>The mapping as it was before it said what the flow id's column has to hold, written out.</summary>
    internal sealed class EarlierMappingContext(DbContextOptions<EarlierMappingContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.Entity<DurableFlowStateRecord>(static entity =>
            {
                entity.ToTable("asyncresponse_flow_state");
                entity.HasKey(record => record.FlowId);
                entity.Property(record => record.FlowId).HasColumnName("flow_id").HasMaxLength(400).UseCollation(AsyncResponseFlowIdCollations.SqlServer);
                entity.Property(record => record.StateJson).HasColumnName("state_json").IsRequired();
                entity.Property(record => record.ExpiresAtUtc).HasColumnName("expires_at_utc");
                entity.Property(record => record.UpdatedAtUtc).HasColumnName("updated_at_utc");
                entity.Property(record => record.Revision).HasColumnName("revision").HasDefaultValue(0L).ValueGeneratedNever();
                entity.Property(record => record.LeaseId).HasColumnName("lease_id").HasMaxLength(64);
                entity.Property(record => record.LeaseExpiresAtUtc).HasColumnName("lease_expires_at_utc");
                entity.HasIndex(record => record.ExpiresAtUtc).HasDatabaseName("asyncresponse_flow_state_expires_idx");
            });
    }

    /// <summary>
    /// A context as EF Core's in-memory provider makes one. EF Core tells by the context's options whether the provider is
    /// relational, so these are options without any provider's.
    /// </summary>
    internal sealed class NotRelationalContext(DbContextOptions<NotRelationalContext> options) : DbContext(options)
    {
        private DatabaseFacade? _database;

        public override DatabaseFacade Database => _database ??= new NotRelationalFacade(this);

        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.ConfigureAsyncResponseDurableFlows();

        private sealed class NotRelationalFacade(DbContext context) : DatabaseFacade(context), IDatabaseFacadeDependenciesAccessor
        {
            public override string? ProviderName => "Microsoft.EntityFrameworkCore.InMemory";

            IDatabaseFacadeDependencies IDatabaseFacadeDependenciesAccessor.Dependencies => Mock.Of<IDatabaseFacadeDependencies>();

            DbContext IDatabaseFacadeDependenciesAccessor.Context { get; } = new OptionsWithoutAProvider();
        }

        private sealed class OptionsWithoutAProvider : DbContext, IInfrastructure<IServiceProvider>
        {
            IServiceProvider IInfrastructure<IServiceProvider>.Instance { get; } = new ServiceCollection()
                .AddSingleton<IDbContextOptions>(new DbContextOptionsBuilder().Options)
                .BuildServiceProvider();
        }
    }
}
