using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MySql;
using AsyncResponse.DurableFlows.Oracle;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.Sqlite;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using Xunit;
using MySqlServer = AsyncResponse.Tests.Round70MySqlServer;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The relational durable-flow stores beside a database that is not what they expect: a former primary behind an
/// address that has moved, a table without its expiry index, a trigger, a raised isolation level, a locked row, a
/// setting that can never work. Real servers are in <c>Round70RelationalStoresIntegrationTests</c>.
/// </summary>
public sealed class Round70RelationalStoresTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    // ------------------------------------------------------------------- a former primary

    public static TheoryData<string> Servers => ["postgresql", "sqlserver", "mysql", "efcore"];

    /// <summary>
    /// "No such run" gets the run's only wake-up acknowledged, and a lease that seems to change gets a waiting
    /// one acknowledged. A standby may not have the newest rows, so neither is an answer there. A run that it
    /// has is one: what is done with an older copy of it is fenced. Only a current read must not take that copy.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task ANo_CountsOnlyFromAServerThatTakesWrites(string provider)
    {
        await using var database = RunDatabase.Create(provider);
        await using var host = database.CreateStore();
        var store = host.Store;

        Assert.Null(await store.LoadAsync("run"));
        Assert.Null(await store.LoadCurrentAsync("run"));
        Assert.Null((await store.ObserveLeaseAsync("run"))!.LeaseId);

        database.TakesWrites = false;
        await AssertRefusedAsync(() => store.LoadAsync("run"));
        await AssertRefusedAsync(() => store.LoadCurrentAsync("run"));
        await AssertRefusedAsync(() => store.ObserveLeaseAsync("run"));

        database.HasRun = true;
        Assert.Equal(3, (await store.LoadAsync("run"))?.Revision);
        await AssertRefusedAsync(() => store.LoadCurrentAsync("run"));
        await AssertRefusedAsync(() => store.ObserveLeaseAsync("run"));

        database.TakesWrites = true;
        Assert.Equal(3, (await store.LoadCurrentAsync("run"))?.Revision);
        Assert.Equal("owner", (await store.ObserveLeaseAsync("run"))?.LeaseId);

        static async Task AssertRefusedAsync(Func<Task> question)
        {
            var refusal = await Assert.ThrowsAsync<ReadOnlyServerException>(question);
            Assert.Contains("'run'", refusal.Message, StringComparison.Ordinal);
            Assert.Contains("takes no writes", refusal.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The pool was filled while the address still led to the former primary, which is back as a readable
    /// standby. Every write there is refused, and the pool keeps its connections all the same: they are in order.
    /// So the refusal itself has to empty the pool, and the next connection goes where the address leads by then.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AWriteRefusedAsReadOnly_SendsTheNextConnectionWhereTheAddressLeads(string provider)
    {
        await using var former = RunDatabase.Create(provider);
        former.TakesWrites = false;
        former.HasRun = true;
        await using var primary = RunDatabase.Create(provider);
        primary.HasRun = true;
        await using var address = new Round70MovingAddress(former.Port);

        foreach (var write in Enumerable.Range(0, Writes(null!).Length))
        {
            address.Target = former.Port;
            await using var host = former.CreateStore(address.Port);
            Assert.NotNull(await Record.ExceptionAsync(Writes(host.Store)[write]));

            address.Target = primary.Port;
            var failure = await Record.ExceptionAsync(Writes(host.Store)[write]);

            Assert.True(failure is null, $"Write {write} still goes to the former primary: {failure}");
        }
    }

    /// <summary>The same for a question that the former primary cannot answer.</summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task ANoFromAFormerPrimary_SendsTheNextConnectionWhereTheAddressLeads(string provider)
    {
        await using var former = RunDatabase.Create(provider);
        former.TakesWrites = false;
        await using var primary = RunDatabase.Create(provider);
        primary.HasRun = true;
        await using var address = new Round70MovingAddress(former.Port);
        await using var host = former.CreateStore(address.Port);
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => host.Store.LoadAsync("run"));

        address.Target = primary.Port;

        Assert.Equal(3, (await host.Store.LoadAsync("run"))?.Revision);
    }

    /// <summary>
    /// SQL Server refuses a write to a read-only database when it comes to a row. One that matched none may
    /// pass without an error, and "no" to a renewal gives a healthy lease up.
    /// </summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("efcore")]
    public async Task SqlServer_AWriteThatMatchedNothing_IsANoOnlyFromAServerThatTakesWrites(string provider)
    {
        await using var database = RunDatabase.Create(provider);
        database.Changes = 0;
        await using var host = database.CreateStore();
        Func<Task<bool>>[] decided =
        [
            () => host.Store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"),
            () => host.Store.TryAcquireLeaseAsync("run", "owner", Lease),
            () => host.Store.TryRenewLeaseAsync("run", "owner", Lease),
            () => host.Store.TryDeleteAsync("run")
        ];

        foreach (var write in decided)
            Assert.False(await write());
        await host.Store.ReleaseLeaseAsync("run", "owner"); // a lease that is somebody else's by now

        database.TakesWrites = false;
        foreach (var write in decided)
            await Assert.ThrowsAsync<ReadOnlyServerException>(write);

        // A release that got lost there leaves the lease on the primary, and the run's next wake-up waits for its end.
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => host.Store.ReleaseLeaseAsync("run", "owner"));
    }

    // -------------------------------------------------------------------- settings that cannot work

    /// <summary>MySqlConnector goes to the next host of a list when one is away for a moment, a replica as well, and stays there.</summary>
    [Theory]
    [InlineData("Server=db-a,db-b")]
    [InlineData("Server=db-a,db-b;Load Balance=FailOver")]
    [InlineData("Host=db-a, db-b;Load Balance=Random")]
    public void MySql_SeveralHosts_AreRefused(string hosts)
    {
        var refusal = Assert.Throws<InvalidOperationException>(
            () => new MySqlDurableFlowOptions { ConnectionString = hosts + ";User ID=u;Password=s3cret;Database=d" }.Validate());

        Assert.Contains("MySqlDurableFlowOptions.ConnectionString", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("one host", refusal.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret", refusal.Message, StringComparison.Ordinal);

        new MySqlDurableFlowOptions { ConnectionString = "Server=db-a;Load Balance=FailOver;User ID=u;Password=p;Database=d" }.Validate();
    }

    [Fact]
    public void TheDocumentation_DoesNotRecommendAHostListForMySql()
    {
        var page = File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "docs", "durable-flow-state-stores.md"));

        Assert.DoesNotContain("Load Balance=FailOver", page, StringComparison.OrdinalIgnoreCase);
    }

    public static TheoryData<string, string> UnusableStrings => new()
    {
        { "sqlserver", "Server=db;Encrpt=true;User Id=u;Password=s3cret" },
        { "sqlserver", "Server=db;Connect Timeout=soon;User Id=u;Password=s3cret" },
        { "sqlserver", "cs" },
        { "sqlite", "Data Source=flows.db;Passwrd=s3cret" },
        { "oracle", "User Id=u;Password=s3cret;Data Sorce=db" },
        { "mysql", "Server=db;Usr=u;Password=s3cret" }
    };

    /// <summary>
    /// A connection string that the client cannot parse fails every operation. Found by the first of them, that
    /// was after the job of the first start had been published.
    /// </summary>
    [Theory]
    [MemberData(nameof(UnusableStrings))]
    public async Task AConnectionStringTheClientCannotParse_FailsTheHostStart(string provider, string connectionString)
    {
        await using var host = BuildHost(builder => _ = provider switch
        {
            "sqlserver" => builder.WithSqlServerDurableFlows(options => options.ConnectionString = connectionString),
            "sqlite" => builder.WithSqliteDurableFlows(options => options.ConnectionString = connectionString),
            "oracle" => builder.WithOracleDurableFlows(options => options.ConnectionString = connectionString),
            _ => builder.WithMySqlDurableFlows(options => options.ConnectionString = connectionString)
        });

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.Contains("DurableFlowOptions.ConnectionString is not a valid", refusal.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Each operation of the store opens a connection. Where each connection has a database of its own, the table is
    /// created in one, and every operation after that says "no such table". What the client makes of a string is
    /// asked of the client; the options have to know the same.
    /// </summary>
    [Theory]
    [InlineData("Data Source=:memory:", false)]
    [InlineData("Data Source=:memory:;Cache=Shared", false)]
    [InlineData("Data Source=r70-a;Mode=Memory", false)]
    [InlineData("Data Source=r70-b;Mode=Memory;Cache=Shared", true)]
    [InlineData("Data Source=:memory:;Mode=Memory;Cache=Shared", true)]
    [InlineData("Data Source=", false)]
    [InlineData("Data Source=;Mode=Memory;Cache=Shared", false)]
    [InlineData("Data Source=file::memory:", false)]
    [InlineData("Data Source=file::memory:;Cache=Shared", true)]
    [InlineData("Data Source=file:r70-c?mode=memory", false)]
    [InlineData("Data Source=file:r70-d?mode=memory&cache=shared", true)]
    [InlineData("Data Source=file:r70-e?mode=memory&cache=private;Cache=Shared", false)]
    public async Task Sqlite_ADatabaseThatItsConnectionsDoNotShare_IsRefused(string connectionString, bool isShared)
    {
        // The pool would keep a shared one beyond the test.
        await using var first = new SqliteConnection(connectionString + ";Pooling=False");
        await first.OpenAsync();
        await using (var create = first.CreateCommand())
        {
            create.CommandText = "CREATE TABLE shared_with_the_next (x);";
            await create.ExecuteNonQueryAsync();
        }

        await using var second = new SqliteConnection(connectionString + ";Pooling=False");
        await second.OpenAsync();
        await using (var look = second.CreateCommand())
        {
            look.CommandText = "SELECT count(*) FROM sqlite_master WHERE name = 'shared_with_the_next';";
            Assert.Equal(isShared ? 1L : 0L, await look.ExecuteScalarAsync());
        }

        var refusal = Record.Exception(new SqliteDurableFlowOptions { ConnectionString = connectionString }.Validate);
        if (isShared)
        {
            Assert.Null(refusal);
            return;
        }

        Assert.Contains("SqliteDurableFlowOptions.ConnectionString", Assert.IsType<InvalidOperationException>(refusal).Message, StringComparison.Ordinal);
        Assert.Contains("in memory", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>A file is one database for everybody, whatever it is called.</summary>
    [Theory]
    [InlineData("Data Source=memory.db")]
    [InlineData("Data Source=file:flows.db?mode=rwc")]
    [InlineData("Data Source=flows.db;Cache=Private")]
    [InlineData("Data Source=FILE:flows?mode=memory")] // To SQLite only the small letters make a URI.
    public void Sqlite_AFile_IsAccepted(string connectionString)
        => new SqliteDurableFlowOptions { ConnectionString = connectionString }.Validate();

    /// <summary>Oracle takes neither as the name of a table, unquoted as the store writes it: ORA-00911, ORA-00903.</summary>
    [Theory]
    [InlineData("_FLOWS")]
    [InlineData("SESSION")]
    [InlineData("order")]
    [InlineData("Row")]
    [InlineData("TABLE")]
    public async Task Oracle_ANameOracleDoesNotTake_FailsTheHostStart(string tableName)
    {
        await using var host = BuildHost(builder => builder.WithOracleDurableFlows(options =>
        {
            options.ConnectionString = "User Id=u;Password=p;Data Source=127.0.0.1:1/X";
            options.TableName = tableName;
        }));

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.Contains($"OracleDurableFlowOptions.TableName '{tableName}'", refusal.Message, StringComparison.Ordinal);
        new OracleDurableFlowOptions { ConnectionString = "Data Source=db", TableName = "SESSION_FLOWS" }.Validate();
        new OracleDurableFlowOptions { ConnectionString = "Data Source=db", TableName = "FLOWS_" }.Validate();
    }

    // --------------------------------------------------------------------- the expiry index

    /// <summary>
    /// The team's own migration, whose index is missing, and a login that may read and write rows and nothing
    /// else. The index serves the prune alone: that it cannot be built costs no flow anything.
    /// </summary>
    [Theory]
    [InlineData(1088)] // no right to create it
    [InlineData(1222)] // somebody has rows of the table open
    [InlineData(-2)] // the build took too long
    public async Task SqlServer_AMissingExpiryIndexThatCannotBeBuilt_IsAWarning_NotAFailedOperation(int refusal)
    {
        var table = new SqlServerTable { Exists = true, RefusesIndexWith = refusal };
        await using var server = new TdsServer { Respond = table.AnswerAsync };
        var logs = new CollectingLogger();
        var clock = new VirtualTimeProvider();
        var store = SqlServerStore(server, logs, clock);

        Assert.Null(await store.LoadAsync("flow"));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));

        Assert.Contains("asyncresponse_flow_state_expires_idx", Assert.Single(logs.Messages), StringComparison.Ordinal);
        var attempt = Assert.Single(table.IndexBuilds);
        Assert.StartsWith("SET LOCK_TIMEOUT 5000;", attempt, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE TABLE", attempt, StringComparison.Ordinal);

        // Not again with every operation: while a build waits for its lock, every write to the table waits behind it.
        clock.Advance(TimeSpan.FromSeconds(29));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.Single(table.IndexBuilds);

        table.RefusesIndexWith = null;
        clock.Advance(TimeSpan.FromSeconds(31));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.Equal(2, table.IndexBuilds.Count);
        Assert.Equal("asyncresponse_flow_state_expires_idx", table.Index);
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.Equal(2, table.IndexBuilds.Count);
        Assert.Single(logs.Messages);
    }

    /// <summary>House rules for names are no reason to build the index a second time, nor to complain.</summary>
    [Fact]
    public async Task SqlServer_AnIndexLedByTheExpiry_IsAcceptedUnderAnyName()
    {
        var table = new SqlServerTable { Exists = true, Index = "IX_flows_expiry", RefusesIndexWith = 1088 };
        await using var server = new TdsServer { Respond = table.AnswerAsync };
        var logs = new CollectingLogger();
        var store = SqlServerStore(server, logs, new VirtualTimeProvider());

        Assert.Null(await store.LoadAsync("flow"));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));

        Assert.Empty(table.IndexBuilds);
        Assert.Empty(logs.Messages);
        // A finished table needs no lock on the schema either, which every host of a fleet would queue for.
        Assert.DoesNotContain(server.Statements, statement => statement.Contains("sp_getapplock") || statement.Contains("CREATE "));
    }

    /// <summary>A table the store creates has its index from the start, in the same transaction: it is empty, so nothing waits for it.</summary>
    [Fact]
    public async Task SqlServer_ATableTheStoreCreates_HasItsIndexAtOnce()
    {
        var table = new SqlServerTable();
        await using var server = new TdsServer { Respond = table.AnswerAsync };
        var logs = new CollectingLogger();
        var store = SqlServerStore(server, logs, new VirtualTimeProvider());

        Assert.Null(await store.LoadAsync("flow"));

        Assert.True(table.Exists);
        Assert.Equal("asyncresponse_flow_state_expires_idx", table.Index);
        Assert.Contains("CREATE TABLE", Assert.Single(table.IndexBuilds), StringComparison.Ordinal);
        Assert.Empty(logs.Messages);
    }

    /// <summary>The same table and the same login on PostgreSQL, and a table that somebody has rows of open.</summary>
    [Theory]
    [InlineData("42501", "permission denied for schema public")]
    [InlineData("55P03", "canceling statement due to lock timeout")]
    [InlineData("53100", "could not extend file: No space left on device")]
    public async Task PostgreSql_AMissingExpiryIndexThatCannotBeBuilt_IsAWarning_NotAFailedOperation(string sqlState, string message)
    {
        var table = new Round69RelationalStoresTests.PgTable { HasIndex = false };
        var refused = true;
        await using var server = new PgServer();
        server.Respond = statement => refused && (statement.Contains("CREATE INDEX") || (sqlState == "42501" && statement.Contains("CREATE ")))
            ? Task.FromResult(PgServer.Reply.Error(sqlState, message))
            : table.AnswerAsync(statement);
        var logs = new CollectingLogger();
        var clock = new VirtualTimeProvider();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlFlowStateStore(
            dataSource,
            Options.Create(new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.Zero }),
            logger: logs.For<PostgreSqlFlowStateStore>()) { Clock = clock };
        int Builds() => server.Statements.Count(statement => statement.Contains("CREATE INDEX"));

        Assert.Null(await store.LoadAsync("flow"));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));

        Assert.Contains("asyncresponse_flow_state_expires_idx", Assert.Single(logs.Messages), StringComparison.Ordinal);
        Assert.Equal(1, Builds());

        refused = false;
        clock.Advance(TimeSpan.FromSeconds(60));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.Equal(2, Builds());
        Assert.True(table.HasIndex);
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.Equal(2, Builds());
        Assert.Single(logs.Messages);
    }

    /// <summary>
    /// The build may take as long as the table is large. It is not the request's that happened to start it: one that
    /// gives up does not roll it back, for the next to start it all over, and nobody else waits for it.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheBuildOfTheExpiryIndex_OutlivesTheRequestThatStartedIt()
    {
        var table = new Round69RelationalStoresTests.PgTable { HasIndex = false };
        var building = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = new PgServer();
        server.Respond = async statement =>
        {
            if (statement.Contains("CREATE INDEX"))
            {
                building.TrySetResult();
                await release.Task.WaitAsync(HangGuard);
            }

            return await table.AnswerAsync(statement);
        };
        var logs = new CollectingLogger();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlFlowStateStore(
            dataSource, Options.Create(new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.Zero }), logger: logs.For<PostgreSqlFlowStateStore>());
        using var request = new CancellationTokenSource();

        var first = store.TryCreateAsync("first", State("first"), Ttl, request.Token);
        await building.Task.WaitAsync(HangGuard);
        Assert.True(await store.TryCreateAsync("second", State("second"), Ttl).WaitAsync(HangGuard));
        await request.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(HangGuard));
        Assert.False(table.HasIndex);

        release.SetResult();
        using var guard = new CancellationTokenSource(HangGuard);
        while (!table.HasIndex)
            await Task.Delay(10, guard.Token);
        Assert.True(await store.TryCreateAsync("third", State("third"), Ttl).WaitAsync(HangGuard));
        Assert.Single(server.Statements, statement => statement.Contains("CREATE INDEX"));
        Assert.Empty(logs.Messages);
    }

    // -------------------------------------------------------------------- Oracle's renewal

    /// <summary>
    /// A renewal starts with two thirds of the lease left. On a connection that a firewall has forgotten the
    /// driver's limits add up to 55 seconds, longer than that, so one dead connection cost a healthy run its lease.
    /// </summary>
    [Fact]
    public async Task Oracle_ARenewalOnASilentConnection_LeavesTimeForAnother()
    {
        await using var server = new SilentTcpServer();
        var store = new OracleFlowStateStore(Options.Create(new OracleDurableFlowOptions
        {
            ConnectionString = $"User Id=u;Password=p;Data Source=127.0.0.1:{server.Port}/X;Connection Timeout=60;Pooling=false"
        }));
        MarkCreated(store);

        var lapse = await Assert.ThrowsAsync<TimeoutException>(
            () => store.TryRenewLeaseAsync("flow", "owner", TimeSpan.FromSeconds(6)).WaitAsync(HangGuard));

        Assert.StartsWith("The Oracle durable-flow store's lease renewal did not finish within", lapse.Message, StringComparison.Ordinal);
    }

    /// <summary>A third of the lease: a renewal starts with two thirds left, so a second attempt fits in. Not less than a busy server needs.</summary>
    [Theory]
    [InlineData(60, 20)]
    [InlineData(300, 100)]
    [InlineData(6, 3)]
    public void Oracle_ARenewalsLimit_FollowsItsLease(int leaseSeconds, int limitSeconds)
        => Assert.Equal(limitSeconds, OracleFlowStateStore.RenewalLimitOf(TimeSpan.FromSeconds(leaseSeconds)));

    // ------------------------------------------------------------------------ Oracle's standbys

    /// <summary>There is no Oracle standby to test with. This is what the store makes of the answers one gives.</summary>
    [Theory]
    [InlineData("PRIMARY", false)]
    [InlineData("PHYSICAL STANDBY", true)]
    [InlineData("LOGICAL STANDBY", true)]
    [InlineData("SNAPSHOT STANDBY", false)] // open for writing: Oracle has it for rehearsals
    [InlineData("", false)] // an older server that does not know the question
    [InlineData(null, false)]
    public void Oracle_AStandby_IsKnownByItsRole(string? role, bool isStandby)
        => Assert.Equal(isStandby, OracleFormerPrimary.IsStandby(role));

    /// <summary>A change that found no row says in the same call whether the server may say so.</summary>
    [Fact]
    public void Oracle_AChangeThatFoundNoRow_SaysWhereItLooked()
        => Assert.Matches(
            @"WHEN NO_DATA_FOUND THEN ROLLBACK; IF SYS_CONTEXT\('USERENV', 'DATABASE_ROLE'\) IN \('PHYSICAL STANDBY', 'LOGICAL STANDBY'\) THEN :changed := -1; END IF; WHEN OTHERS",
            OneLine(OracleFlowStateStore.RowChangeSql("FLOWS", "UPDATE FLOWS SET revision = 1", "flow_id = :flow_id", 30)));

    // ----------------------------------------------------------------------- triggers

    /// <summary>
    /// SqlClient adds the rows a trigger changed to those of the statement. With a trigger that always writes
    /// somewhere, a lease that was refused read as granted: two workers executed one run.
    /// </summary>
    [Fact]
    public async Task SqlServer_RowsThatATriggerChanged_DoNotCount()
    {
        await using var database = RunDatabase.Create("sqlserver");
        database.Changes = 0;
        database.TriggerChanges = 1;
        database.TriggerSelects = true;
        await using var host = database.CreateStore();

        Assert.False(await host.Store.TryCreateAsync("run", State("run"), Ttl));
        Assert.False(await host.Store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"));
        Assert.False(await host.Store.TryAcquireLeaseAsync("run", "owner", Lease));
        Assert.False(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));
        Assert.False(await host.Store.TryDeleteAsync("run"));

        database.Changes = 1;
        Assert.True(await host.Store.TryCreateAsync("run", State("run"), Ttl));
        Assert.True(await host.Store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"));
        Assert.True(await host.Store.TryAcquireLeaseAsync("run", "owner", Lease));
        Assert.True(await host.Store.TryRenewLeaseAsync("run", "owner", Lease));
        Assert.True(await host.Store.TryDeleteAsync("run"));
    }

    // -------------------------------------------------------------- a statement rolled back

    /// <summary>
    /// Above READ COMMITTED a checkpoint that meets the run's own renewal is refused instead of waiting for it.
    /// The server has rolled it back, so it may simply be sent again; reported as failed, it ended the execution
    /// and the finished step ran again.
    /// </summary>
    [Theory]
    [InlineData("40001")]
    [InlineData("40P01")]
    public async Task PostgreSql_AStatementTheServerRolledBack_IsSentAgain(string sqlState)
    {
        await using var server = new PgServer();
        var refusals = 0;
        var refuse = 0;
        server.Respond = statement =>
        {
            if (!Regex.IsMatch(statement.Sql, @"^\s*(SELECT state|INSERT|UPDATE|DELETE)") || Interlocked.Decrement(ref refuse) < 0)
            {
                return Task.FromResult(statement.Contains("pg_is_in_recovery")
                    ? PgServer.Reply.Rows([("read_only", PgServer.Bool)], [false])
                    : statement.Contains("SELECT state") ? PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)])
                    : PgServer.Reply.Command(statement.Sql));
            }

            Interlocked.Increment(ref refusals);
            return Task.FromResult(PgServer.Reply.Error(sqlState, "could not serialize access due to concurrent update"));
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlFlowStateStore(dataSource, Options.Create(new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }));
        MarkCreated(store);
        await store.TryCreateAsync("warm", State("warm"), Ttl); // takes the first prune

        foreach (var operation in (Func<Task>[])[() => store.LoadAsync("flow"), .. Writes(store)])
        {
            refuse = 2;
            Assert.Null(await Record.ExceptionAsync(operation));
        }

        // A few times, not for ever.
        refusals = 0;
        refuse = int.MaxValue;
        var refused = await Assert.ThrowsAsync<PostgresException>(() => store.TryUpdateAsync("flow", State("flow", revision: 1), 0, Ttl, "owner").WaitAsync(HangGuard));
        Assert.Equal(sqlState, refused.SqlState);
        Assert.InRange(refusals, 3, 10);
    }

    /// <summary>The other servers do that to the victim of a deadlock: the prune and a checkpoint take the entries of two indexes in opposite order.</summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("mysql")]
    [InlineData("efcore")]
    public async Task TheVictimOfADeadlock_IsSentAgain(string provider)
    {
        await using var database = RunDatabase.Create(provider);
        database.HasRun = true;
        await using var host = database.CreateStore();

        foreach (var write in Writes(host.Store))
        {
            database.Deadlocks = 2;
            await write();
            Assert.Equal(0, database.Deadlocks);
        }

        database.Deadlocks = int.MaxValue;
        await Assert.ThrowsAnyAsync<Exception>(() => host.Store.TryRenewLeaseAsync("run", "owner", Lease).WaitAsync(HangGuard));
        Assert.InRange(int.MaxValue - database.Deadlocks, 3, 10);
    }

    /// <summary>The EF Core store on PostgreSQL meets the same. Its provider is not referenced here: what counts is the state its exception carries.</summary>
    [Fact]
    public async Task EFCore_AStatementTheServerRolledBack_IsSentAgain()
    {
        await using var database = new TempSqliteFile();
        await using (var context = new TestFlowDbContext(new DbContextOptionsBuilder<TestFlowDbContext>().UseSqlite(database.ConnectionString).Options))
            await context.Database.EnsureCreatedAsync();
        var refusing = new RefusingInterceptor();
        await using var provider = new ServiceCollection()
            .AddDbContextFactory<TestFlowDbContext>(options => options.UseSqlite(database.ConnectionString).AddInterceptors(refusing))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        IFlowStateStore store = new EFCoreFlowStateStore<TestFlowDbContext>(
            provider.GetRequiredService<IServiceScopeFactory>(),
            Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }));
        Assert.True(await store.TryCreateAsync("flow", State("flow"), Ttl));

        refusing.Refuse = 2;
        Assert.NotNull(await store.LoadAsync("flow"));
        refusing.Refuse = 2;
        Assert.True(await store.TryAcquireLeaseAsync("flow", "owner", Lease));
        refusing.Refuse = 2;
        Assert.True(await store.TryUpdateAsync("flow", State("flow", revision: 1), 0, Ttl, "owner"));
        refusing.Refuse = 3;
        Assert.True(await store.TryCreateAsync("another", State("another"), Ttl));
        Assert.Equal(0, refusing.Refuse);

        refusing.Refuse = int.MaxValue;
        await Assert.ThrowsAnyAsync<DbException>(() => store.TryRenewLeaseAsync("flow", "owner", Lease).WaitAsync(HangGuard));
    }

    // --------------------------------------------------- the EF Core store and servers it cannot reference

    /// <summary>
    /// What the EF Core store knows of a server goes by the provider's name. Only SQL Server's provider and SQLite's are
    /// there to run it with; the others' statements are the package stores' own, which run on the real servers.
    /// </summary>
    [Theory]
    [InlineData("Microsoft.EntityFrameworkCore.SqlServer", "SQL Server", "DELETE TOP (1000) flow FROM (SELECT k FROM t WITH (READPAST) WHERE e <= @now) AS expired INNER LOOP JOIN t AS flow WITH (UPDLOCK, ROWLOCK, READPAST) ON flow.k = expired.k WHERE flow.e <= @now;")]
    [InlineData("Npgsql.EntityFrameworkCore.PostgreSQL", "PostgreSQL", "DELETE FROM t WHERE k IN (SELECT k FROM t WHERE e <= @now LIMIT 1000 FOR UPDATE SKIP LOCKED) AND e <= @now;")]
    [InlineData("Pomelo.EntityFrameworkCore.MySql", "MySQL", "SELECT k FROM t WHERE e <= @now LIMIT 1000 FOR UPDATE SKIP LOCKED;")]
    [InlineData("MySql.EntityFrameworkCore", "MySQL", "SELECT k FROM t WHERE e <= @now LIMIT 1000 FOR UPDATE SKIP LOCKED;")]
    [InlineData("Oracle.EntityFrameworkCore", "Oracle", null)]
    [InlineData("Microsoft.EntityFrameworkCore.Sqlite", null, null)]
    [InlineData("Somebody.Else", null, null)]
    [InlineData(null, null, null)]
    public void EFCore_KnowsAServerByItsProvidersName(string? provider, string? server, string? prune)
    {
        var rules = ServerRules.Of(provider);

        Assert.Equal(server, rules?.Name);
        if (prune is null)
            Assert.Null(rules?.PruneSql);
        else
            Assert.Contains(prune, rules!.PruneSql!("t", "k", "e", 1000), StringComparison.Ordinal);
    }

    /// <summary>The errors as the clients raise them, bare and as EF Core wraps them: a refused write, a rollback, and neither.</summary>
    [Fact]
    public void EFCore_KnowsARefusedWrite_AndARolledBackOne_OfAServerItCannotReference()
    {
        var postgres = ServerRules.Of("Npgsql.EntityFrameworkCore.PostgreSQL")!;
        var refused = new PostgresException("cannot execute UPDATE in a read-only transaction", "ERROR", "ERROR", PostgresErrorCodes.ReadOnlySqlTransaction);
        var rolledBack = new PostgresException("could not serialize access", "ERROR", "ERROR", PostgresErrorCodes.SerializationFailure);

        Assert.True(ServerRules.Has(refused, postgres.IsRefusedWrite));
        Assert.True(ServerRules.Has(new DbUpdateException("saving failed", refused), postgres.IsRefusedWrite));
        Assert.False(ServerRules.Has(rolledBack, postgres.IsRefusedWrite));
        Assert.False(ServerRules.Has(null, postgres.IsRefusedWrite));

        Assert.True(ServerRules.IsRolledBack(rolledBack));
        Assert.True(ServerRules.IsRolledBack(new InvalidOperationException("likely due to a transient failure", new DbUpdateException("saving failed", rolledBack))));
        Assert.False(ServerRules.IsRolledBack(refused));
        // An execution strategy has repeated it already, for as long as the application wants.
        Assert.False(ServerRules.IsRolledBack(new Microsoft.EntityFrameworkCore.Storage.RetryLimitExceededException("the maximum number of retries was exceeded", rolledBack)));
    }

    // ------------------------------------------------------------------- a space at the end

    /// <summary>
    /// SQL Server and MySQL do not see a space at the end of a text they compare, so an id with one reaches the
    /// run without it. No ledger can exist under such an id: it is answered without asking the server.
    /// </summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("mysql")]
    [InlineData("efcore")]
    public async Task AnIdWithASpaceAtItsEnd_IsNotTheRunWithoutIt(string provider)
    {
        await using var database = RunDatabase.Create(provider);
        database.HasRun = true;
        await using var host = database.CreateStore();
        var store = host.Store;

        Assert.Null(await store.LoadAsync("run "));
        Assert.Null(await store.LoadCurrentAsync("run "));
        Assert.Null((await store.ObserveLeaseAsync("run "))!.LeaseId);
        Assert.False(await store.TryAcquireLeaseAsync("run ", "owner", Lease));
        Assert.False(await store.TryRenewLeaseAsync("run ", "owner", Lease));
        Assert.False(await store.TryUpdateAsync("run ", State("run ", revision: 4), 3, Ttl, "owner"));
        await store.ReleaseLeaseAsync("run ", "owner");
        Assert.False(await store.TryDeleteAsync("run "));
        Assert.DoesNotContain(database.Sql, sql => sql.Contains("flow_id", StringComparison.Ordinal));

        // One that was stored could never be found again.
        await Assert.ThrowsAsync<ArgumentException>(() => store.TryCreateAsync("run ", State("run "), Ttl));
        Assert.Equal(3, (await store.LoadAsync("run"))?.Revision);
    }

    // ------------------------------------------------------------------- the prune and a locked row

    /// <summary>
    /// The prune rides on a create, which waits for it. Behind a row that somebody has locked it waited for as
    /// long as a command may take, and had deleted nothing in the end.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ThePrune_LeavesLockedRowsForTheNextTime()
    {
        await using var server = new PgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlFlowStateStore(dataSource, Options.Create(new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.Zero }));
        MarkCreated(store);

        await store.TryCreateAsync("flow", State("flow"), Ttl);

        var prune = OneLine(Assert.Single(server.Statements, statement => statement.Contains("DELETE FROM")).Sql);
        Assert.Matches(
            @"^DELETE FROM (?<table>\S+) WHERE ctid IN \(SELECT ctid FROM \k<table> WHERE expires_at_utc <= now\(\) LIMIT \$1 FOR UPDATE SKIP LOCKED\) AND expires_at_utc <= now\(\);?$",
            prune);
    }

    /// <summary>
    /// The hint covers finding the rows, not the entries of an index that a delete takes with them, nor a lock on
    /// the whole table: for those the wait is cut short, and set back for the next user of the session.
    /// </summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("efcore")]
    public async Task SqlServer_ThePrune_LeavesLockedRowsForTheNextTime(string provider)
    {
        await using var database = RunDatabase.Create(provider);
        database.HasRun = true;
        await using var host = database.CreateStore(pruneInterval: TimeSpan.Zero);

        await host.Store.TryCreateAsync("flow", State("flow"), Ttl);

        var prune = OneLine(database.Sql.First(sql => sql.Contains("DELETE", StringComparison.Ordinal)));
        // READPAST has to meet the lock on the row itself. Found through the index on the expiry alone, the row would be
        // waited for by the delete.
        Assert.Matches(
            @"SET LOCK_TIMEOUT 500; (BEGIN TRY )?DELETE TOP \(1000\) flow FROM \(SELECT \[?flow_id\]? FROM \S+ WITH \(READPAST\) WHERE \[?expires_at_utc\]? <= \S+\) AS expired " +
            @"INNER LOOP JOIN \S+ AS flow WITH \(UPDLOCK, ROWLOCK, READPAST\) ON flow\.\[?flow_id\]? = expired\.\[?flow_id\]? WHERE flow\.\[?expires_at_utc\]? <= \S+;",
            prune);
        Assert.EndsWith("SET LOCK_TIMEOUT -1;", prune, StringComparison.Ordinal);
    }

    /// <summary>
    /// MySQL has no such clause for a DELETE. The rows are locked first, without those that somebody else holds,
    /// and exactly these are deleted. A wait that is left over (for a table's lock, say) ends after a second.
    /// </summary>
    [Fact]
    public async Task MySql_ThePrune_LeavesLockedRowsForTheNextTime()
    {
        await using var server = new MySqlServer();
        string?[] free = ["old-1", "it's old"];
        server.Respond = statement => statement.Contains("SKIP LOCKED")
            ? MySqlServer.Reply.Table([("flow_id", MySqlServer.Type.Text)], [.. free.Select(id => new object?[] { id })])
            : statement.Contains("DELETE") ? MySqlServer.Reply.Affected((byte)free.Length)
            : statement.Contains("INSERT") ? MySqlServer.Reply.Affected(1) : MySqlServer.Reply.Affected(0);
        await using var host = MySqlStore(server.Port, TimeSpan.Zero);

        Assert.True(await host.Store.TryCreateAsync("flow", State("flow"), Ttl));

        var sent = server.Statements.Select(statement => OneLine(statement.Sql)).ToList();
        var locking = sent.FindIndex(sql => sql.Contains("SKIP LOCKED", StringComparison.Ordinal));
        Assert.True(locking >= 0, string.Join(" | ", sent));
        Assert.Matches(@"^SELECT flow_id FROM `asyncresponse_flow_state` WHERE expires_at_utc <= UTC_TIMESTAMP\(6\) LIMIT 1000 FOR UPDATE SKIP LOCKED;?$", sent[locking]);
        var delete = sent.FindIndex(sql => sql.StartsWith("DELETE", StringComparison.Ordinal));
        Assert.Matches(
            @"^DELETE run FROM `asyncresponse_flow_state` AS run FORCE INDEX \(`PRIMARY`\) WHERE run\.flow_id IN \('old-1', ?'it(\\'|'')s old'\);?$", sent[delete]);
        // The locks last from the one to the other.
        var commit = sent.FindIndex(sql => sql.StartsWith("commit", StringComparison.OrdinalIgnoreCase));
        Assert.True(sent.FindLastIndex(locking, sql => sql.Contains("start transaction", StringComparison.OrdinalIgnoreCase)) >= 0 && commit > delete, string.Join(" | ", sent));
        Assert.Contains(sent, sql => sql.Contains("innodb_lock_wait_timeout = 1", StringComparison.Ordinal));

        // Nothing has expired, or nothing is free: there is nothing to delete.
        free = [];
        var before = server.Statements.Count;
        Assert.True(await host.Store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.DoesNotContain(server.Statements.Skip(before), statement => statement.Contains("DELETE"));
    }

    /// <summary>MySQL before 8.0.1 and MariaDB before 10.6 do not know the clause. They get the plain DELETE, and one second to wait.</summary>
    [Fact]
    public async Task MySql_AServerWithoutSkipLocked_IsPrunedAllTheSame()
    {
        await using var server = new MySqlServer
        {
            Respond = static statement => statement.Contains("SKIP LOCKED")
                ? MySqlServer.Reply.Error(1064, "42000", "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version")
                : statement.Contains("INSERT") ? MySqlServer.Reply.Affected(1) : MySqlServer.Reply.Affected(0)
        };
        await using var host = MySqlStore(server.Port, TimeSpan.Zero);

        Assert.True(await host.Store.TryCreateAsync("flow", State("flow"), Ttl));
        Assert.True(await host.Store.TryCreateAsync("flow", State("flow"), Ttl));

        Assert.Single(server.Statements, statement => statement.Contains("SKIP LOCKED"));
        Assert.Equal(2, server.Statements.Count(statement => OneLine(statement.Sql).StartsWith(
            "DELETE FROM `asyncresponse_flow_state` WHERE expires_at_utc <= UTC_TIMESTAMP(6) LIMIT 1000", StringComparison.Ordinal)));
        Assert.Contains(server.Statements, statement => statement.Contains("innodb_lock_wait_timeout = 1"));
    }

    // --------------------------------------------------------------------------- a PUBLIC synonym

    /// <summary>
    /// The name may lead to somebody else's table through a PUBLIC synonym, which is no object of the user's
    /// schema. A table created beside it takes the name over, and every run in flight is gone.
    /// </summary>
    [Fact]
    public void Oracle_ANameThatAPublicSynonymTakes_IsTaken()
    {
        var query = typeof(OracleFlowStateStore).GetField("NameIsTakenSql", BindingFlags.Static | BindingFlags.NonPublic)?.GetValue(null) as string;

        Assert.True(query is not null, "The store looks for the name in the user's own schema only.");
        Assert.Matches(@"OWNER = 'PUBLIC' AND OBJECT_TYPE = 'SYNONYM'", OneLine(query));
    }

    // ------------------------------------------------------------------------ a large ledger

    /// <summary>
    /// Asked for the value at once, SqlClient starts over with every packet of it, so the time grows with the
    /// square of the ledger's size. Read as a stream, each packet is looked at once.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALedgerOfManyPackets_IsReadAsAStream()
    {
        await using var database = RunDatabase.Create("sqlserver");
        database.HasRun = true;
        database.Input = string.Concat(Enumerable.Range(0, 60_000).Select(static number => number + ","));
        await using var host = database.CreateStore();

        Assert.Equal($"\"{database.Input}\"", (await host.Store.LoadAsync("run"))?.InputJson);
    }

    /// <summary>
    /// The link falls silent in the middle of the ledger. Read as a stream, the load still ends at the command's
    /// limit, and with an error of the client's that says so.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALedgerThatStopsHalfWay_EndsTheLoadAtTheCommandsLimit()
    {
        await using var database = RunDatabase.Create("sqlserver");
        database.HasRun = true;
        database.Input = new string('x', 2_000_000);
        await using var address = new Round70MovingAddress(database.Port);
        await using var host = database.CreateStore(address.Port, commandTimeout: 1);
        await host.Store.TryRenewLeaseAsync("run", "owner", Lease); // the login is behind us

        address.LetThrough = 200_000;
        var load = host.Store.LoadAsync("run");
        await address.Stopped.WaitAsync(HangGuard);

        await Assert.ThrowsAsync<SqlException>(() => load.WaitAsync(HangGuard));
    }

    /// <summary>The caller gives up while the ledger is arriving, slowly. The server is told, and the load says how it ended.</summary>
    [Fact]
    public async Task SqlServer_ACallerThatGivesUpHalfWay_EndsTheLoad()
    {
        await using var database = RunDatabase.Create("sqlserver");
        database.HasRun = true;
        database.Input = new string('x', 2_000_000);
        await using var address = new Round70MovingAddress(database.Port);
        await using var host = database.CreateStore(address.Port);
        await host.Store.TryRenewLeaseAsync("run", "owner", Lease);
        using var caller = new CancellationTokenSource();

        address.LetThrough = 200_000;
        var load = host.Store.LoadAsync("run", caller.Token);
        await address.Stopped.WaitAsync(HangGuard);
        await caller.CancelAsync();
        address.LetThrough = long.MaxValue;

        // SqlClient has an exception of its own for that.
        var ending = await Record.ExceptionAsync(() => load.WaitAsync(HangGuard));
        Assert.True(ending is OperationCanceledException or SqlException, $"The load did not end with the caller's word: {ending}");
    }

    // ---------------------------------------------------------------------- what the docs say

    /// <summary>The prune rides on a create. A checkpoint is a save too, and never prunes.</summary>
    [Fact]
    public void PruneInterval_IsDescribedAsWhatItIs()
    {
        var root = Round69FlowStoreDocsTests.FindRepoRoot();
        var texts = Directory.EnumerateFiles(Path.Combine(root, "src", "DurableFlows"), "*DurableFlows.cs", SearchOption.AllDirectories)
            .Where(static path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .Append(Path.Combine(root, "docs", "configuration.md"))
            .Append(Path.Combine(root, "docs", "durable-flow-state-stores.md"))
            .ToDictionary(static path => path, File.ReadAllText);

        Assert.True(texts.Count >= 11, $"{texts.Count} files found.");
        Assert.All(texts, static text => Assert.False(
            Regex.IsMatch(text.Value, @"prunes on every\s+(///\s+)?save"), $"{text.Key} says that a save prunes."));
    }

    // ------------------------------------------------------------------------------- helpers

    private static string OneLine(string sql) => Regex.Replace(sql, @"\s+", " ").Trim();

    /// <summary>One call of each member that writes.</summary>
    private static Func<Task>[] Writes(IFlowStateStore store) =>
    [
        () => store.TryCreateAsync("run", State("run"), Ttl),
        () => store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"),
        () => store.TryAcquireLeaseAsync("run", "owner", Lease),
        () => store.TryRenewLeaseAsync("run", "owner", Lease),
        () => store.ReleaseLeaseAsync("run", "owner"),
        () => store.TryDeleteAsync("run")
    ];

    private static FlowState State(string flowId, long revision = 0, string inputJson = "{}") => new()
    {
        FlowId = flowId,
        FlowTypeName = "Round70.Flow",
        InputTypeName = "Round70.Input",
        InputJson = inputJson,
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow,
        Revision = revision
    };

    /// <summary>The scripted server has no catalog to verify a table in, where that is not what a test is about.</summary>
    private static void MarkCreated(IFlowStateStore store)
        => store.GetType().GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(store, true); // EF Core's has none.

    /// <summary>
    /// The first create of a store prunes, whatever the interval. Where a test is about something else, that has been. (The EF
    /// Core store has a stamp for each database instead, and prunes with its first create.)
    /// </summary>
    private static void MarkPruned(IFlowStateStore store)
    {
        var stamp = store.GetType().GetField("_lastPruneTicks", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.True(stamp is not null || store.GetType().Name.StartsWith("EFCore", StringComparison.Ordinal), $"{store.GetType().Name} has no _lastPruneTicks.");
        stamp?.SetValue(store, Stopwatch.GetTimestamp());
    }

    private static IFlowStateStore SqlServerStore(TdsServer server, CollectingLogger logs, TimeProvider clock)
    {
        var store = new SqlServerFlowStateStore(
            Options.Create(new SqlServerDurableFlowOptions { ConnectionString = server.ConnectionString(), PruneInterval = TimeSpan.Zero }),
            logs.For<SqlServerFlowStateStore>());
        typeof(SqlServerFlowStateStore).GetProperty("Clock", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(store, clock);
        return store;
    }

    private static StoreHost MySqlStore(int port, TimeSpan pruneInterval)
    {
        var connectionString = MySqlServer.ConnectionString(port, $"Application Name=r70-{Guid.NewGuid():N}");
        var store = new MySqlFlowStateStore(Options.Create(new MySqlDurableFlowOptions { ConnectionString = connectionString, PruneInterval = pruneInterval }));
        MarkCreated(store);
        return new StoreHost(store, () => MySqlConnection.ClearPool(new MySqlConnection(connectionString)));
    }

    private static ServiceProvider BuildHost(Action<AsyncResponseRegistrationBuilder> durableFlows)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        durableFlows(services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport());
        return services.BuildServiceProvider();
    }

    private static Task StartAsync(IServiceProvider host)
        => host.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard);

    /// <summary>A store, and what is left to clean up after it.</summary>
    private sealed class StoreHost(IFlowStateStore store, Action clearPool, params IAsyncDisposable[] resources) : IAsyncDisposable
    {
        public IFlowStateStore Store => store;

        public async ValueTask DisposeAsync()
        {
            if (store is IAsyncDisposable disposable)
                await disposable.DisposeAsync();
            foreach (var resource in resources)
                await resource.DisposeAsync();
            clearPool();
        }
    }

    /// <summary>
    /// A database that has the run "run" or has not, takes writes or refuses them, behind the wire protocol of one
    /// product. "efcore" is the EF Core store on SQL Server.
    /// </summary>
    private sealed class RunDatabase : IAsyncDisposable
    {
        private readonly string _provider;
        private readonly PgServer? _postgres;
        private readonly TdsServer? _sqlServer;
        private readonly MySqlServer? _mySql;

        private RunDatabase(string provider)
        {
            _provider = provider;
            switch (provider)
            {
                case "postgresql":
                    _postgres = new PgServer { Respond = statement => Task.FromResult(AnswerPostgres(statement)) };
                    break;
                case "mysql":
                    _mySql = new MySqlServer { Respond = AnswerMySql };
                    break;
                default:
                    _sqlServer = new TdsServer { Respond = statement => Task.FromResult(AnswerSqlServer(statement)) };
                    break;
            }
        }

        public static RunDatabase Create(string provider) => new(provider);

        public bool TakesWrites { get; set; } = true;

        public bool HasRun { get; set; }

        /// <summary>The run's input: what makes its ledger long.</summary>
        public string Input { get; set; } = "";

        /// <summary>How many rows a write changes. With none, SQL Server has nothing to refuse.</summary>
        public byte Changes { get; set; } = 1;

        /// <summary>How many of the next writes are chosen as the victim of a deadlock.</summary>
        public int Deadlocks { get; set; }

        private bool IsVictim()
        {
            if (Deadlocks == 0)
                return false;
            Deadlocks--;
            return true;
        }

        /// <summary>How many rows a trigger on the table changes with every write, elsewhere.</summary>
        public int TriggerChanges { get; set; }

        /// <summary>Whether the trigger also answers with a result set of its own.</summary>
        public bool TriggerSelects { get; set; }

        public int Port => _postgres?.Port ?? _sqlServer?.Port ?? _mySql!.Port;

        public IEnumerable<string> Sql
            => _postgres?.Statements.Select(static statement => statement.Sql)
                ?? _sqlServer?.Statements.Select(static statement => statement.Sql)
                ?? _mySql!.Statements.Select(static statement => statement.Sql);

        private string Ledger => FlowStateJson.Serialize(State("run", revision: 3, inputJson: $"\"{Input}\""));

        private static readonly DateTime LeaseEnd = new(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        private static bool IsWrite(string sql) => Regex.IsMatch(sql, @"\b(INSERT|UPDATE|DELETE|MERGE)\b");

        /// <summary>A store behind <paramref name="port"/>, this server's own by default, with a pool that no other test shares.</summary>
        public StoreHost CreateStore(int? port = null, TimeSpan? pruneInterval = null, int commandTimeout = 30)
        {
            var interval = pruneInterval ?? TimeSpan.FromHours(1);
            StoreHost host;
            switch (_provider)
            {
                case "postgresql":
                {
                    var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(_postgres!.ConnectionString()) { Port = port ?? Port }.ConnectionString);
                    host = new StoreHost(
                        new PostgreSqlFlowStateStore(dataSource, Options.Create(new PostgreSqlDurableFlowOptions { PruneInterval = interval }), ownsDataSource: true),
                        static () => { });
                    break;
                }

                case "mysql":
                    host = MySqlStore(port ?? Port, interval);
                    break;

                default:
                {
                    var connectionString = new SqlConnectionStringBuilder(_sqlServer!.ConnectionString())
                    {
                        DataSource = $"127.0.0.1,{port ?? Port}",
                        Pooling = true,
                        ApplicationName = $"r70-{Guid.NewGuid():N}",
                        CommandTimeout = commandTimeout,
                        // What the store would add by itself. So the pool below is the one it uses.
                        PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock
                    }.ConnectionString;
                    void ClearPool() => SqlConnection.ClearPool(new SqlConnection(connectionString));
                    if (_provider == "efcore")
                    {
                        var services = new ServiceCollection()
                            .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(connectionString))
                            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
                        host = new StoreHost(
                            new EFCoreFlowStateStore<CollatedFlowDbContext>(
                                services.GetRequiredService<IServiceScopeFactory>(),
                                Options.Create(new EFCoreDurableFlowOptions { PruneInterval = interval })),
                            ClearPool,
                            services);
                        break;
                    }

                    host = new StoreHost(
                        new SqlServerFlowStateStore(Options.Create(new SqlServerDurableFlowOptions { ConnectionString = connectionString, PruneInterval = interval })),
                        ClearPool);
                    break;
                }
            }

            MarkCreated(host.Store);
            if (pruneInterval is null)
                MarkPruned(host.Store);
            return host;
        }

        private PgServer.Reply AnswerPostgres(PgServer.Statement statement)
        {
            if (statement.Contains("pg_is_in_recovery"))
                return PgServer.Reply.Rows([("read_only", PgServer.Bool)], [!TakesWrites]);
            if (statement.Contains("SELECT state_json"))
                return PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)], HasRun ? [[Ledger, 3L]] : []);
            if (statement.Contains("SELECT lease_id"))
                return PgServer.Reply.Rows([("lease_id", PgServer.Text), ("lease_expires_at_utc", PgServer.TimestampTz)], HasRun ? [["owner", LeaseEnd]] : []);
            return IsWrite(statement.Sql) && !TakesWrites
                ? PgServer.Reply.Error(PostgresErrorCodes.ReadOnlySqlTransaction, "cannot execute UPDATE in a read-only transaction")
                : PgServer.Reply.Command(statement.Sql);
        }

        private MySqlServer.Reply AnswerMySql(MySqlServer.Statement statement)
        {
            // Asked in one statement: a row comes in any case, and says whether the server refuses writes.
            var asked = statement.Contains("innodb_read_only");
            object?[][] Answer(params object?[] run)
                => asked ? [[.. HasRun ? run : [null, null], TakesWrites ? 0 : 1]] : HasRun ? [run] : [];
            (string, MySqlServer.Type)[] Columns(params (string, MySqlServer.Type)[] columns)
                => asked ? [.. columns, ("refuses_writes", MySqlServer.Type.BigInt)] : columns;

            if (statement.Contains("state_json, ") && statement.Contains("SELECT "))
                return MySqlServer.Reply.Table(Columns(("state_json", MySqlServer.Type.Text), ("revision", MySqlServer.Type.BigInt)), Answer(Ledger, 3L));
            if (statement.Contains("lease_id, ") && statement.Contains("SELECT "))
                return MySqlServer.Reply.Table(Columns(("lease_id", MySqlServer.Type.Text), ("lease_expires_at_utc", MySqlServer.Type.DateTime)), Answer("owner", LeaseEnd));
            if (!IsWrite(statement.Sql))
                return MySqlServer.Reply.Affected(0);
            if (IsVictim())
                return MySqlServer.Reply.Error(1213, "40001", "Deadlock found when trying to get lock; try restarting transaction");
            return TakesWrites
                ? MySqlServer.Reply.Affected(Changes)
                : MySqlServer.Reply.Error(1290, "HY000", "The MySQL server is running with the --read-only option so it cannot execute this statement");
        }

        private TdsServer.Reply AnswerSqlServer(TdsServer.Statement statement)
        {
            var results = new List<TdsServer.Result>();
            void Rows((string, TdsServer.Type)[] columns, object?[][] rows) => results.Add(new TdsServer.Result(columns, rows, rows.Length));

            if (statement.Contains("SELECT state_json, revision") || statement.Contains("SELECT TOP(1) [a].[state_json]"))
            {
                Rows([("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt)], HasRun ? [[Ledger, 3L]] : []);
            }
            else if (statement.Contains("SELECT lease_id, lease_expires_at_utc") || statement.Contains("SELECT TOP(1) [a].[lease_id]"))
            {
                Rows([("lease_id", TdsServer.Type.NVarChar), ("lease_expires_at_utc", TdsServer.Type.DateTime2)], HasRun ? [["owner", LeaseEnd]] : []);
            }
            else if (IsWrite(statement.Sql))
            {
                if (IsVictim())
                    return TdsServer.Reply.Error(1205, "chosen as the deadlock victim", 13);
                if (!TakesWrites && Changes > 0)
                    return TdsServer.Reply.Error(3906, "Failed to update database \"d\" because the database is read-only.");
                if (TriggerSelects)
                    Rows([("version", TdsServer.Type.Int)], [[41]]);
                if (TriggerChanges > 0)
                    results.Add(new TdsServer.Result([], [], TriggerChanges));
                results.Add(new TdsServer.Result([], [], Changes));
            }

            if (statement.Contains("@@ROWCOUNT"))
                Rows([("", TdsServer.Type.Int)], [[(int)Changes]]);
            if (statement.Contains("Updateability"))
                Rows([("", TdsServer.Type.Bit)], [[!TakesWrites]]);
            return results.Count == 0 ? TdsServer.Reply.Affected(0) : new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = results };
        }

        public async ValueTask DisposeAsync()
        {
            if (_postgres is not null)
                await _postgres.DisposeAsync();
            if (_sqlServer is not null)
                await _sqlServer.DisposeAsync();
            if (_mySql is not null)
                await _mySql.DisposeAsync();
        }
    }

    /// <summary>The flow table as SQL Server's catalog describes it; a CREATE brings it, or its index, into being.</summary>
    private sealed class SqlServerTable
    {
        private const string Table = "asyncresponse_flow_state";

        public bool Exists { get; set; }

        /// <summary>The name of the index on the expiry, if there is one.</summary>
        public string? Index { get; set; }

        /// <summary>The error every CREATE INDEX on a table that exists ends with.</summary>
        public int? RefusesIndexWith { get; set; }

        /// <summary>Every batch that would create the index.</summary>
        public ConcurrentQueue<string> IndexBuilds { get; } = new();

        public Task<TdsServer.Reply> AnswerAsync(TdsServer.Statement statement) => Task.FromResult(Answer(statement));

        private TdsServer.Reply Answer(TdsServer.Statement statement)
        {
            var isNew = false;
            if (statement.Contains("CREATE TABLE") && !Exists)
                isNew = Exists = true;
            // The batch that creates the table may bring the index along, only for a table it has created.
            var guardedByName = statement.Contains("IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'");
            if (statement.Contains("CREATE INDEX") && (isNew || !statement.Contains("CREATE TABLE") || (guardedByName && Index != $"{Table}_expires_idx")))
            {
                IndexBuilds.Enqueue(statement.Sql);
                if (!isNew && RefusesIndexWith is { } number)
                    return TdsServer.Reply.Error(number, "the index cannot be created", number == -2 ? (byte)11 : (byte)16);
                Index = $"{Table}_expires_idx";
            }

            if (statement.Contains("CREATE ") || statement.Contains("sp_getapplock"))
                return TdsServer.Reply.Affected(0);
            if (statement.Contains("RTRIM(o.type)"))
                return TdsServer.Reply.Rows([("name", TdsServer.Type.NVarChar), ("type", TdsServer.Type.NVarChar)], Exists ? [[Table, "U"]] : []);
            if (statement.Contains("c.max_length"))
                return Columns();
            if (statement.Contains("i.is_primary_key = 1"))
            {
                return TdsServer.Reply.Rows(
                    [("table", TdsServer.Type.NVarChar), ("column", TdsServer.Type.NVarChar), ("ordinal", TdsServer.Type.TinyInt)], [[Table, "flow_id", 1]]);
            }

            if (statement.Contains("sys.indexes"))
                return TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [[Index is null ? 0 : 1]]);
            if (statement.Contains("sys.objects"))
                return TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [[Exists ? 1 : 0]]);

            // The statements of the runs themselves: nothing is stored, and every write finds its row.
            var results = new List<TdsServer.Result>();
            if (statement.Contains("SELECT state_json, revision"))
                results.Add(new TdsServer.Result([("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt)], [], 0));
            else
                results.Add(new TdsServer.Result([], [], statement.Contains("DELETE") ? 0 : 1));
            if (statement.Contains("@@ROWCOUNT"))
                results.Add(new TdsServer.Result([("", TdsServer.Type.Int)], [[statement.Contains("DELETE") ? 0 : 1]], 1));
            if (statement.Contains("Updateability"))
                results.Add(new TdsServer.Result([("", TdsServer.Type.Bit)], [[false]], 1));
            return new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = results };
        }

        private static TdsServer.Reply Columns()
        {
            const string binary = "Latin1_General_100_BIN2";
            (string Name, string Type, int Length, int Scale, bool Nullable, string Collation)[] columns =
            [
                ("flow_id", "nvarchar", 800, 0, false, binary), ("state_json", "nvarchar", -1, 0, false, binary), ("expires_at_utc", "datetime2", 8, 7, false, ""),
                ("updated_at_utc", "datetime2", 8, 7, false, ""), ("revision", "bigint", 8, 0, false, ""), ("lease_id", "nvarchar", 128, 0, true, binary),
                ("lease_expires_at_utc", "datetime2", 8, 7, true, "")
            ];
            return TdsServer.Reply.Rows(
                [
                    ("table", TdsServer.Type.NVarChar), ("name", TdsServer.Type.NVarChar), ("type", TdsServer.Type.NVarChar), ("max_length", TdsServer.Type.SmallInt),
                    ("scale", TdsServer.Type.TinyInt), ("is_nullable", TdsServer.Type.Bit), ("collation", TdsServer.Type.NVarChar), ("writable", TdsServer.Type.Int),
                    ("definition", TdsServer.Type.NVarChar), ("hidden", TdsServer.Type.Int)
                ],
                [.. columns.Select(static column => new object?[] { Table, column.Name, column.Type, column.Length, column.Scale, column.Nullable, column.Collation, 0, "", 0 })]);
        }
    }

    /// <summary>What a provider raises for a transaction the server has rolled back, by its state alone.</summary>
    private sealed class RolledBackException() : DbException("could not serialize access due to concurrent update")
    {
        public override string SqlState => "40001";
    }

    /// <summary>Refuses the next commands before they reach the database.</summary>
    private sealed class RefusingInterceptor : DbCommandInterceptor
    {
        private int _refuse;

        public int Refuse
        {
            get => Volatile.Read(ref _refuse);
            set => Volatile.Write(ref _refuse, value);
        }

        private void MaybeRefuse()
        {
            if (Volatile.Read(ref _refuse) > 0)
            {
                Interlocked.Decrement(ref _refuse);
                throw new RolledBackException();
            }
        }

        public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
        {
            MaybeRefuse();
            return ValueTask.FromResult(result);
        }

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            MaybeRefuse();
            return ValueTask.FromResult(result);
        }
    }

    private sealed class TempSqliteFile : IAsyncDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"ar-r70-stores-{Guid.NewGuid():N}.db");

        public string ConnectionString => $"Data Source={_path}";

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
}
