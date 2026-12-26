using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Text.RegularExpressions;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.Sqlite;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using PgTable = AsyncResponse.Tests.Round69RelationalStoresTests.PgTable;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The PostgreSQL, SQL Server and SQLite flow stores: how their statements are planned and isolated, a role that may
/// create in its schema only, a connection that is closed at its start, a prune that meets a lock, and settings that a host
/// start has to speak up about. Real servers are in <c>Round71RelationalStoresIntegrationTests</c>, and how the SQL Server
/// packages log in is in <see cref="Round71SqlServerLoginTests"/>.
/// </summary>
public sealed class Round71RelationalStoresTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    // ------------------------------------------------------------ PostgreSQL: plans and isolation

    /// <summary>
    /// A prepared statement keeps one plan after a few uses. The best one for an empty table reads all of it, and each
    /// load, checkpoint and renewal of a session went on doing so when the table had filled. Npgsql prepares statements
    /// where the connection string says so. Elsewhere there is no plan to keep, and nothing is sent in front of them.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_EveryStatementOnTheRuns_IsPlannedForItsOwnValues(bool prepares)
    {
        await using var server = new PgServer { Respond = AnswerPostgres };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + (prepares ? ";Max Auto Prepare=20;Auto Prepare Min Usages=100" : ""));
        using var store = PostgreSqlStore(dataSource, options => options.PruneInterval = TimeSpan.Zero);
        MarkCreated(store);

        foreach (var operation in EveryOperation(store))
            Assert.True(await operation.Run(), operation.Name);

        var trips = RoundTrips(server.Statements).Where(static trip => trip.Any(IsOnTheTable)).ToList();
        Assert.Equal(EveryOperation(store).Length + 1, trips.Count); // the create prunes as well
        if (!prepares)
        {
            Assert.DoesNotContain(server.Statements, static statement => statement.Contains("set_config"));
            return;
        }

        Assert.All(trips, static trip => Assert.Contains(
            "set_config('plan_cache_mode', 'force_custom_plan', true)", trip.TakeWhile(static sql => !IsOnTheTable(sql)).LastOrDefault() ?? "", StringComparison.Ordinal));
        // PostgreSQL keeps a single plan for a statement without a parameter, whatever it is told: there are no values to plan it for.
        Assert.All(server.Statements.Where(static statement => IsOnTheTable(statement.Sql)), static statement => Assert.NotEmpty(statement.Parameters));

        static bool IsOnTheTable(string sql) => sql.Contains("\"asyncresponse_flow_state\"", StringComparison.Ordinal);
    }

    /// <summary>
    /// At SERIALIZABLE the checkpoints of different runs refuse each other, and at REPEATABLE READ a checkpoint and the
    /// run's own renewal do. Where the database asks for that by default, the store's statements stay at READ COMMITTED, in
    /// one round trip as ever.
    /// </summary>
    [Theory]
    [InlineData("serializable", true)]
    [InlineData("repeatable read", true)]
    [InlineData("read committed", false)]
    [InlineData("read uncommitted", false)] // PostgreSQL's other name for the same level
    public async Task PostgreSql_WhereTheDefaultIsolationLevelIsRaised_TheRunsStayAtReadCommitted(string level, bool isRaised)
    {
        await using var server = new PgServer();
        var table = new PgTable();
        server.Respond = statement => statement.Contains("current_setting('default_transaction_isolation')")
            ? Task.FromResult(PgServer.Reply.Rows([("current_setting", PgServer.Text)], [level]))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.PruneInterval = TimeSpan.Zero);
        // The host start looks at the table, and at this with it.
        await ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
        var looked = server.Statements.Count;

        foreach (var operation in EveryOperation(store))
            await operation.Run();

        var trips = RoundTrips(server.Statements.Skip(looked));
        Assert.Equal(EveryOperation(store).Length + 1, trips.Count);
        if (isRaised)
        {
            Assert.All(trips, static trip =>
            {
                Assert.Equal("BEGIN ISOLATION LEVEL READ COMMITTED", trip[0]);
                Assert.Equal("COMMIT", trip[^1]);
            });
        }
        else
        {
            Assert.All(trips, static trip => Assert.DoesNotContain(trip, static sql => sql.StartsWith("BEGIN", StringComparison.Ordinal) || sql.StartsWith("COMMIT", StringComparison.Ordinal)));
        }
    }

    /// <summary>The server skips the COMMIT behind a statement that has failed. The transaction must not go back to the pool with the session.</summary>
    [Fact]
    public async Task PostgreSql_AStatementThatFailsInATransactionOfItsOwn_LeavesNoneBehind()
    {
        await using var server = new PgServer();
        var table = new PgTable();
        var fails = false;
        server.Respond = statement => statement.Contains("current_setting('default_transaction_isolation')")
            ? Task.FromResult(PgServer.Reply.Rows([("current_setting", PgServer.Text)], ["serializable"]))
            : fails && statement.Contains("UPDATE") ? Task.FromResult(PgServer.Reply.Error("55000", "no"))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource);
        Assert.Null(await store.LoadAsync("run"));

        fails = true;
        await Assert.ThrowsAsync<PostgresException>(() => store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"));
        fails = false;
        Assert.True(await store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner"));

        Assert.Equal("ROLLBACK", server.TransactionControl[^1]);
        Assert.Single(server.Statements.Select(static statement => statement.Session).Distinct());
    }

    // ------------------------------------------------------------------ PostgreSQL: rights of the role

    /// <summary>
    /// The usual rights of an application: it may create in its schema, not in the database. PostgreSQL asks for the right
    /// to create a schema before it looks whether there is one, so the table was never created.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARoleThatMayCreateInItsSchemaAlone_CreatesTheTable()
    {
        await using var server = new PgServer();
        var table = new PgTable { Exists = false, HasIndex = false };
        server.Respond = statement => IsSchemaQuestion(statement)
            ? Task.FromResult(PgServer.Reply.Rows([("exists", PgServer.Bool)], [true]))
            : statement.Contains("CREATE SCHEMA") ? Task.FromResult(PgServer.Reply.Error("42501", "permission denied for database app"))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = true);

        Assert.Null(await store.LoadAsync("run"));

        Assert.True(table.Exists && table.HasIndex);
    }

    /// <summary>
    /// CREATE TABLE IF NOT EXISTS asks for the right to create as well, whether or not there is a table. Its owner may convert
    /// the ledger column of the one that is there all the same.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AnOwnerWithoutTheRightToCreate_ConvertsTheTable()
    {
        await using var server = new PgServer();
        var table = new PgTable { StateJsonType = "jsonb" };
        server.Respond = statement => statement.Contains("CREATE ")
            ? Task.FromResult(PgServer.Reply.Error("42501", "permission denied for schema public"))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = true);

        Assert.Null(await store.LoadAsync("run"));

        Assert.Equal("text", table.StateJsonType);
    }

    /// <summary>PostgreSQL's own message names the database or the schema, and neither the table nor what to do.</summary>
    [Theory]
    [InlineData(false, "CREATE SCHEMA", "permission denied for database app", "nor does the schema 'public'", "CREATE on the database")]
    [InlineData(true, "CREATE TABLE", "permission denied for schema public", "may not create it", "USAGE and CREATE on the schema 'public'")]
    [InlineData(true, "ALTER TABLE", "must be owner of table asyncresponse_flow_state", "of type jsonb", "ALTER TABLE \"public\".\"asyncresponse_flow_state\" ALTER COLUMN state_json TYPE text")]
    public async Task PostgreSql_WhatTheRoleMayNotCreate_IsNamedWithTheWayOut(bool hasSchema, string refused, string says, string names, string wayOut)
    {
        await using var server = new PgServer();
        var converts = refused == "ALTER TABLE";
        var table = new PgTable { Exists = converts, HasIndex = converts, StateJsonType = converts ? "jsonb" : "text" };
        server.Respond = statement => IsSchemaQuestion(statement)
            ? Task.FromResult(PgServer.Reply.Rows([("exists", PgServer.Bool)], [hasSchema]))
            : statement.Contains(refused) ? Task.FromResult(PgServer.Reply.Error("42501", says))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = true);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => store.LoadAsync("run"));

        Assert.StartsWith("The PostgreSQL durable-flow store's table 'public.asyncresponse_flow_state'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(names, refusal.Message, StringComparison.Ordinal);
        Assert.Contains(wayOut, refusal.Message, StringComparison.Ordinal);
        Assert.Equal("42501", Assert.IsType<PostgresException>(refusal.InnerException).SqlState);
    }

    private static bool IsSchemaQuestion(PgServer.Statement statement) => statement.Contains("pg_namespace WHERE nspname = ");

    // ------------------------------------------------------------------- PostgreSQL: the expiry index

    /// <summary>
    /// A team's own migration has the index under the documented name, with one column more, or as a partial one. It serves
    /// the prune alone, so no flow fails over it. Where the prune cannot use it that is worth a line, and nothing more.
    /// </summary>
    [Theory]
    [InlineData("expires_at_utc,flow_id", false, false)]
    [InlineData("expires_at_utc", true, true)]
    [InlineData("updated_at_utc,expires_at_utc", false, true)]
    public async Task PostgreSql_AnExpiryIndexOfAnotherShape_FailsNoFlow(string columns, bool isPartial, bool warns)
    {
        foreach (var autoCreateSchema in new[] { true, false })
        {
            await using var server = new PgServer { Respond = new PgTable { IndexColumns = columns.Split(','), IndexIsPartial = isPartial }.AnswerAsync };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            var logs = new Log();
            using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = autoCreateSchema, logs.For<PostgreSqlFlowStateStore>());

            await ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
            Assert.Null(await store.LoadAsync("run"));

            if (!warns)
            {
                Assert.Empty(logs.Entries);
                continue;
            }

            var (level, message, _) = Assert.Single(logs.Entries);
            Assert.Equal(LogLevel.Warning, level);
            Assert.Contains("asyncresponse_flow_state_expires_idx", message, StringComparison.Ordinal);
            Assert.Contains($"index over ({columns.Replace(",", ", ", StringComparison.Ordinal)})", message, StringComparison.Ordinal);
        }
    }

    // -------------------------------------------------------------- connections that fail for a moment

    public static TheoryData<string> Servers => ["postgresql", "sqlserver"];

    /// <summary>
    /// A proxy or a load balancer accepts the connection and closes it, or the server has just restarted. Nothing has been
    /// sent by then, so the call may simply try again. Reported as failed, a checkpoint had the finished step run again.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AConnectionClosedAtItsStart_CostsNoCall(string provider)
    {
        await using var rig = new StoreRig(provider);

        foreach (var operation in EveryOperation(rig.Store))
        {
            var before = rig.StatementsOnTheTable;
            rig.Address.CloseNext = 2;

            Assert.True(await operation.Run(), operation.Name);

            Assert.Equal(0, rig.Address.CloseNext);
            Assert.Equal(before + 1, rig.StatementsOnTheTable);
        }
    }

    /// <summary>The first use of a table looks at it before the call's own statement, and the host start does the same.</summary>
    [Fact]
    public async Task PostgreSql_AConnectionClosedAtItsStart_CostsNeitherTheHostStartNorTheFirstUse()
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var address = new Round70MovingAddress(server.Port);
        await using var dataSource = NpgsqlDataSource.Create(Through(server, address));
        var logs = new Log();
        using var starting = PostgreSqlStore(dataSource, logger: logs.For<PostgreSqlFlowStateStore>());
        using var used = PostgreSqlStore(dataSource, logger: logs.For<PostgreSqlFlowStateStore>());

        address.CloseNext = 2;
        await ((IFlowStateStoreStartupProbe)starting).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Empty(logs.Entries);

        address.CloseNext = 2;
        Assert.Null(await used.LoadAsync("run"));
    }

    /// <summary>An outage is waited out by whoever called, who knows what the call was for.</summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AServerThatStaysAway_IsAskedAFewTimes(string provider)
    {
        await using var rig = new StoreRig(provider);
        rig.Address.ClosesOnceSpokenTo = true; // so that each connection is one attempt of the store

        foreach (var operation in EveryOperation(rig.Store))
        {
            rig.Address.CloseNext = 1_000;

            Assert.NotNull(await Record.ExceptionAsync(() => operation.Run().WaitAsync(HangGuard)));

            Assert.InRange(1_000 - rig.Address.CloseNext, 2, 5);
        }
    }

    /// <summary>
    /// The connection breaks while the statement is on its way, as one does that the server or a firewall has closed in the
    /// pool. A read, and what is done to a lease, may be sent again. Whether a create, a checkpoint or a delete was applied
    /// nobody knows then, and only the caller can find out.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task ALostConnection_IsReplacedUnderACallThatMayRunTwice_AndUnderNoOther(string provider)
    {
        await using var rig = new StoreRig(provider);

        foreach (var operation in EveryOperation(rig.Store))
        {
            var before = rig.StatementsOnTheTable;
            rig.DropNext = 1;

            var isRight = false;
            var failure = await Record.ExceptionAsync(async () => isRight = await operation.Run());

            Assert.Equal(0, rig.DropNext);
            Assert.True(operation.MayRunTwice == failure is null, $"{operation.Name}: {failure?.ToString() ?? "no failure"}");
            Assert.True(operation.MayRunTwice == isRight, operation.Name);
            Assert.Equal(before + (operation.MayRunTwice ? 2 : 1), rig.StatementsOnTheTable);
        }
    }

    /// <summary>A failure that took its time has run into a limit. Again and again would be that much longer for the caller, and a renewal has a lease to save.</summary>
    [Fact]
    public async Task PostgreSql_AConnectionThatFailedLate_IsNotOpenedAgain()
    {
        var clock = new VirtualTimeProvider();
        var logins = 0;
        await using var server = new PgServer { Respond = AnswerPostgres };
        server.Admit = () =>
        {
            Interlocked.Increment(ref logins);
            clock.Advance(TimeSpan.FromSeconds(5));
            return Task.FromResult(false);
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, clock: clock);
        MarkCreated(store);

        await Assert.ThrowsAsync<PostgresException>(() => store.LoadAsync("run"));

        Assert.Equal(1, logins);
    }

    /// <summary>
    /// The refusal empties the pool, once in ten seconds. A connection opened at once would lead to the same server, since the
    /// address has not moved yet, and the pool would keep it.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AServerThatTakesNoWrites_IsNotAskedAgainAtOnce(string provider)
    {
        await using var rig = new StoreRig(provider) { TakesWrites = false };

        foreach (var operation in EveryOperation(rig.Store))
        {
            var before = rig.StatementsOnTheTable;

            Assert.NotNull(await Record.ExceptionAsync(operation.Run));

            Assert.Equal(before + 1, rig.StatementsOnTheTable);
        }
    }

    // --------------------------------------------------------------- SQL Server: a prune behind a lock

    /// <summary>
    /// The hint that leaves out locked rows does not cover a lock on a page, and a batch is one statement: a single page that a
    /// report or an open transaction keeps locked would keep every expired row in the table. What lies elsewhere is deleted,
    /// and what has to stay is reported like a backlog, not as a failure.
    /// </summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("efcore")]
    public async Task SqlServer_APruneThatMeetsALockedPage_DeletesTheOthers_AndSaysWhatIsLeft(string provider)
    {
        var logs = new Log();
        await using var rig = new PruneRig(provider, logs, budget: TimeSpan.Zero) { Expired = 700, Locked = 40 };
        using var measured = new Measured();

        Assert.True(await rig.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Equal((0, 40), (rig.Expired, rig.Locked));
        Assert.Equal(700, measured.Sum("asyncresponse.flow_state.pruned_rows"));
        Assert.Equal(1, measured.Sum("asyncresponse.flow_state.prune_budget_exhausted"));
        Assert.Equal(0, measured.Sum("asyncresponse.flow_state.prune_failures"));
        Assert.Contains("lock", Assert.Single(logs.Entries, static entry => entry.Level >= LogLevel.Warning).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// SQL Server takes such a lock itself for a moment, on the pages whose deleted rows it clears away behind a prune. That is no
    /// reason to stop for five minutes, nor to report anything.
    /// </summary>
    [Theory]
    [InlineData("sqlserver")]
    [InlineData("efcore")]
    public async Task SqlServer_APruneGoesOn_OnceTheLockOnAPageIsGone(string provider)
    {
        var logs = new Log();
        await using var rig = new PruneRig(provider, logs, budget: TimeSpan.FromMinutes(5)) { Expired = 2_500, Locked = 40, LockLasts = 2 };
        using var measured = new Measured();

        Assert.True(await rig.Store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Equal((0, 0), (rig.Expired, rig.Locked));
        Assert.Equal(2_540, measured.Sum("asyncresponse.flow_state.pruned_rows"));
        Assert.Equal(0, measured.Sum("asyncresponse.flow_state.prune_budget_exhausted"));
        Assert.Equal(0, measured.Sum("asyncresponse.flow_state.prune_failures"));
        Assert.DoesNotContain(logs.Entries, static entry => entry.Level >= LogLevel.Warning);
    }

    /// <summary>
    /// The loop that all stores share. A batch answers with the rows it has deleted; -2 - n says that it has deleted n and had to
    /// leave others behind a lock. (-1 is a driver's word for "no count", and no such answer.)
    /// </summary>
    [Theory]
    [MemberData(nameof(DurableFlowStoreSharedTests.ProviderOptionTypes), MemberType = typeof(DurableFlowStoreSharedTests))]
    public async Task ABatchThatLeftRowsBehindALock_IsNotTheLast_WithinTheBudget(Type store)
    {
        var prune = store.Assembly.GetType("AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared", throwOnError: true)!.GetMethod("PruneQuietlyAsync")!;
        var logs = new Log();

        using (var measured = new Measured())
        {
            Assert.Equal(3, await RunAsync(TimeSpan.FromMinutes(5), -2 - 400, -2, 600, 1000));
            Assert.Equal(1000, measured.Sum("asyncresponse.flow_state.pruned_rows"));
            Assert.Equal(0, measured.Sum("asyncresponse.flow_state.prune_budget_exhausted"));
            Assert.Empty(logs.Entries);
        }

        using (var measured = new Measured())
        {
            Assert.Equal(1, await RunAsync(TimeSpan.Zero, -2 - 400, 600));
            Assert.Equal(400, measured.Sum("asyncresponse.flow_state.pruned_rows"));
            Assert.Equal(1, measured.Sum("asyncresponse.flow_state.prune_budget_exhausted"));
            Assert.Equal(0, measured.Sum("asyncresponse.flow_state.prune_failures"));
            var (level, message, _) = Assert.Single(logs.Entries);
            Assert.Equal(LogLevel.Warning, level);
            Assert.Contains("deleted 400 expired rows", message, StringComparison.Ordinal);
            Assert.Contains("lock", message, StringComparison.Ordinal);
            Assert.Equal(1, await RunAsync(TimeSpan.FromMinutes(5), -1, 600));
        }

        async Task<int> RunAsync(TimeSpan budget, params int[] answers)
        {
            var batches = 0;
            Func<Task<int>> batch = () => Task.FromResult(answers[batches++]);
            await (Task)prune.Invoke(null, [batch, budget, "test", logs, CancellationToken.None])!;
            return batches;
        }
    }

    /// <summary>Any other refusal of a batch is one, and is reported.</summary>
    [Fact]
    public async Task SqlServer_APruneThatIsRefused_IsAFailure()
    {
        await using var server = new TdsServer();
        server.Respond = static statement => statement.Contains("DELETE")
            ? Task.FromResult(TdsServer.Reply.Error(229, "The DELETE permission was denied on the object"))
            : AnswerSqlServer(statement);
        var logs = new Log();
        var store = SqlServerStore(server.ConnectionString(), options => options.PruneInterval = TimeSpan.Zero, logs.For<SqlServerFlowStateStore>());
        MarkCreated(store);
        using var measured = new Measured();

        Assert.True(await store.TryCreateAsync("run", State("run"), Ttl));

        Assert.Equal(1, measured.Sum("asyncresponse.flow_state.prune_failures"));
        Assert.Equal(LogLevel.Warning, Assert.Single(logs.Entries).Level);
    }

    /// <summary>The channel's tables are pruned under the same limit, each by its own key.</summary>
    [Fact]
    public async Task SqlServer_TheChannelsPrune_GoesAroundALockedPageToo()
    {
        await using var server = new TdsServer();
        var table = new ExpiredRows { Expired = 1_200, Locked = 7, LockLasts = 2 };
        server.Respond = statement => Task.FromResult(statement.Contains("DELETE") ? table.Prune(statement)
            : TdsServer.Reply.Rows([("count", TdsServer.Type.BigInt)], [3L]));
        var logs = new Log();
        var channel = new SqlServerChannelSql(
            Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = server.ConnectionString() }), logs.For<SqlServerChannelSql>());
        typeof(SqlServerChannelSql).GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(channel, true);

        Assert.Equal(3, await channel.CountActiveSubscribersAsync("corr", CancellationToken.None)); // The first question of a host prunes.

        Assert.Equal((0, 0), (table.Expired, table.Locked));
        Assert.DoesNotContain(logs.Entries, static entry => entry.Level >= LogLevel.Warning);
        var around = server.Statements.First(static statement => statement.Contains("#expired"));
        Assert.True(around.Contains("correlation_id = expired.correlation_id") && around.Contains("registration_id = expired.registration_id"), around.Sql);
        Assert.True(around.Contains("SET DEADLOCK_PRIORITY LOW;"), around.Sql); // as the batch it takes the place of
    }

    // ---------------------------------------------------------------------- SQLite: the file

    /// <summary>The ways to name a file in a folder: as a path, relative to where the process runs, and as a URI.</summary>
    public static TheoryData<string> WaysToNameAFile => ["path", "relative", "uri", "relative uri"];

    /// <summary>
    /// The volume was not mounted. SQLite never creates a folder, so no flow could ever run, but the host started without a
    /// word, and every flow start got an id.
    /// </summary>
    [Theory]
    [MemberData(nameof(WaysToNameAFile))]
    public async Task Sqlite_AFolderThatDoesNotExist_FailsTheHostStart(string way)
    {
        using var place = new Place(createFolder: false);
        foreach (var autoCreateSchema in new[] { true, false })
        {
            await using var host = BuildHost(builder => builder.WithSqliteDurableFlows(options =>
            {
                options.ConnectionString = place.Name(way);
                options.AutoCreateSchema = autoCreateSchema;
            }));

            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

            Assert.Contains($"'{place.Folder}'", refusal.Message, StringComparison.Ordinal);
            Assert.Contains("SqliteDurableFlowOptions.ConnectionString", refusal.Message, StringComparison.Ordinal);

            // A process without hosted services finds out at its first flow, and is told as much.
            var store = new SqliteFlowStateStore(Options.Create(new SqliteDurableFlowOptions { ConnectionString = place.Name(way), AutoCreateSchema = autoCreateSchema }));
            Assert.StartsWith((await Assert.ThrowsAsync<InvalidOperationException>(() => store.LoadAsync("run"))).Message, refusal.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>The ordinary first start: the first flow creates the file. That it is not there yet is nothing to report.</summary>
    [Theory]
    [MemberData(nameof(WaysToNameAFile))]
    public async Task Sqlite_AFileThatIsNotThereYet_IsCreatedByTheFirstFlow(string way)
    {
        using var place = new Place(createFolder: true);
        var logs = new Log();
        await using var host = BuildHost(builder => builder.WithSqliteDurableFlows(options => options.ConnectionString = place.Name(way)), logs);

        await StartAsync(host);
        Assert.Empty(logs.Warnings);
        Assert.False(File.Exists(place.File));

        Assert.True(await host.GetRequiredService<IFlowStateStore>().TryCreateAsync("run", State("run"), Ttl));
        Assert.True(File.Exists(place.File));
    }

    /// <summary>What is there and cannot be opened may be in order by the first flow. It is a warning, as in the other stores.</summary>
    [Fact]
    public async Task Sqlite_AFileThatCannotBeOpened_IsAWarning()
    {
        using var place = new Place(createFolder: true);
        Directory.CreateDirectory(place.File);
        var logs = new Log();
        await using var host = BuildHost(builder => builder.WithSqliteDurableFlows(options => options.ConnectionString = place.Name("path")), logs);

        await StartAsync(host);

        var warning = Assert.Single(logs.Warnings);
        Assert.Contains("SQLite durable-flow store could not check its table", warning.Message, StringComparison.Ordinal);
        Assert.IsType<SqliteException>(warning.Error);
    }

    // -------------------------------------------------------------- PostgreSQL: the connection string

    /// <summary>
    /// The channel and the transport need a registered data source, and the ledgers were to have a database of their own.
    /// They went into that of the data source, and nothing said so. It is a warning and no more, also where Npgsql could not
    /// use the string: such an application runs.
    /// </summary>
    [Theory]
    [InlineData(true, "Host=the-server-of-the-flows.invalid;Username=u;Password=s3cret;Database=flows", true)]
    [InlineData(true, "postgres://u:s3cret@the-server-of-the-flows.invalid/flows", true)]
    [InlineData(true, null, false)]
    [InlineData(false, "that of the server", false)]
    public async Task PostgreSql_AConnectionStringThatIsNotUsed_IsAWarning(bool hasDataSource, string? option, bool warns)
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var logs = new Log();
        await using var host = BuildHost(
            builder => builder.WithPostgreSqlDurableFlows(options => options.ConnectionString = hasDataSource ? option : server.ConnectionString()),
            logs,
            services =>
            {
                if (hasDataSource)
                    services.AddSingleton(dataSource);
            });

        await StartAsync(host);
        Assert.Null(await host.GetRequiredService<IFlowStateStore>().LoadAsync("run"));
        Assert.NotEmpty(server.Statements);

        var warnings = logs.Warnings;
        if (!warns)
        {
            Assert.Empty(warnings);
            return;
        }

        var warning = Assert.Single(warnings).Message;
        Assert.StartsWith(
            "PostgreSqlDurableFlowOptions.ConnectionString is set, but the application has registered its own NpgsqlDataSource, which is used instead", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret", warning, StringComparison.Ordinal);
    }

    /// <summary>The way the page shows to a database of the ledgers' own beside a registered data source.</summary>
    [Fact]
    public async Task PostgreSql_AStoreTheApplicationHasRegistered_KeepsItsDataSource()
    {
        await using var applications = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var ledgers = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(applications.ConnectionString());
        var logs = new Log();
        await using var host = BuildHost(
            builder => builder.WithPostgreSqlDurableFlows(options => options.PruneInterval = TimeSpan.FromHours(1)),
            logs,
            services =>
            {
                services.AddSingleton(dataSource);
                services.AddSingleton(provider => new PostgreSqlFlowStateStore(
                    NpgsqlDataSource.Create(ledgers.ConnectionString()),
                    provider.GetRequiredService<IOptions<PostgreSqlDurableFlowOptions>>(),
                    ownsDataSource: true,
                    provider.GetService<ILogger<PostgreSqlFlowStateStore>>()));
            });

        await StartAsync(host);
        Assert.Null(await host.GetRequiredService<IFlowStateStore>().LoadAsync("run"));

        Assert.NotEmpty(ledgers.Statements);
        Assert.Empty(applications.Statements);
        Assert.Empty(logs.Warnings);
    }

    /// <summary>The start failed as well before, with the driver's own words and no mention of the option.</summary>
    [Theory]
    [InlineData("Host=db;Usrname=u;Password=s3cret")]
    [InlineData("Host=db;Port=many;Username=u;Password=s3cret")]
    [InlineData("Username=u;Password=s3cret;Database=d")] // no host
    public async Task PostgreSql_AConnectionStringNpgsqlCannotUse_FailsTheHostStartByName(string connectionString)
    {
        await using var host = BuildHost(builder => builder.WithPostgreSqlDurableFlows(options => options.ConnectionString = connectionString));

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.StartsWith("PostgreSqlDurableFlowOptions.ConnectionString is not a valid Npgsql connection string:", refusal.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret", refusal.Message, StringComparison.Ordinal);
    }

    // ------------------------------------------------------------------------------- helpers

    /// <param name="Name">For the message of a failure.</param>
    /// <param name="MayRunTwice">Whether the store may send it again when nobody knows what became of the first.</param>
    /// <param name="Run">Says whether the answer is that of a server which holds no run and lets every change through.</param>
    private sealed record Operation(string Name, bool MayRunTwice, Func<Task<bool>> Run);

    /// <summary>One call of each member that reaches the database.</summary>
    private static Operation[] EveryOperation(IFlowStateStore store) =>
    [
        new("create", false, () => store.TryCreateAsync("run", State("run"), Ttl)),
        new("load", true, async () => await store.LoadAsync("run") is null),
        new("current load", true, async () => await store.LoadCurrentAsync("run") is null),
        new("acquire", true, () => store.TryAcquireLeaseAsync("run", "owner", Lease)),
        new("renewal", true, () => store.TryRenewLeaseAsync("run", "owner", Lease)),
        new("look at the lease", true, async () => await store.ObserveLeaseAsync("run") is { LeaseId: null }),
        new("checkpoint", false, () => store.TryUpdateAsync("run", State("run", revision: 1), 0, Ttl, "owner")),
        new("release", true, async () =>
        {
            await store.ReleaseLeaseAsync("run", "owner");
            return true;
        }),
        new("delete", false, () => store.TryDeleteAsync("run"))
    ];

    private static FlowState State(string flowId, long revision = 0) => new()
    {
        FlowId = flowId,
        FlowTypeName = "Round71.Flow",
        InputTypeName = "Round71.Input",
        InputJson = "{}",
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow,
        Revision = revision
    };

    /// <summary>The scripted server has no catalog to verify a table in, where that is not what a test is about.</summary>
    private static void MarkCreated(IFlowStateStore store)
        => store.GetType().GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

    /// <summary>The first create of a store prunes, whatever the interval. Where a test is about something else, that has been.</summary>
    private static void MarkPruned(IFlowStateStore store)
        => store.GetType().GetField("_lastPruneTicks", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, Stopwatch.GetTimestamp());

    /// <summary>Without automatic DDL unless told otherwise: the look at the expiry index ahead of a prune is a statement of its own.</summary>
    private static PostgreSqlFlowStateStore PostgreSqlStore(
        NpgsqlDataSource dataSource, Action<PostgreSqlDurableFlowOptions>? configure = null, ILogger<PostgreSqlFlowStateStore>? logger = null, TimeProvider? clock = null)
    {
        var options = new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1), AutoCreateSchema = false };
        configure?.Invoke(options);
        return new PostgreSqlFlowStateStore(dataSource, Options.Create(options), logger: logger)
        {
            Clock = clock ?? TimeProvider.System,
            StartupProbeTimeout = TimeSpan.FromMinutes(5) // A slow machine must not turn an answer into "could not check".
        };
    }

    private static SqlServerFlowStateStore SqlServerStore(
        string connectionString, Action<SqlServerDurableFlowOptions>? configure = null, ILogger<SqlServerFlowStateStore>? logger = null)
    {
        var options = new SqlServerDurableFlowOptions { ConnectionString = connectionString, PruneInterval = TimeSpan.FromHours(1), AutoCreateSchema = false };
        configure?.Invoke(options);
        return new SqlServerFlowStateStore(Options.Create(options), logger);
    }

    /// <summary>
    /// The expired rows of a table on SQL Server, as a prune finds them. Some lie on a page that somebody else has locked: a
    /// statement that asks for one of them is refused as a whole, unless it goes around them by itself.
    /// </summary>
    private sealed class ExpiredRows
    {
        public int Expired { get; set; }

        public int Locked { get; set; }

        /// <summary>How many statements that went around the lock it lasts for.</summary>
        public int LockLasts { get; set; } = int.MaxValue;

        public TdsServer.Reply Prune(TdsServer.Statement statement)
        {
            var goesAround = statement.Contains("#expired");
            if (Locked > 0 && !goesAround)
            {
                return statement.Contains("BEGIN CATCH")
                    ? TdsServer.Reply.Affected(0)
                    : TdsServer.Reply.Error(1222, "Lock request time out period exceeded.");
            }

            var deleted = Math.Min(Expired, 1000);
            Expired -= deleted;
            var answer = Locked > 0 ? -2 - deleted : deleted;
            if (Locked > 0 && --LockLasts == 0)
                (Expired, Locked) = (Expired + Locked, 0);
            return new(TdsServer.ReplyKind.Results)
            {
                Results = [new([], [], deleted), .. statement.Contains("@@ROWCOUNT") ? [new([("", TdsServer.Type.Int)], [[answer]], 1)] : Array.Empty<TdsServer.Result>()]
            };
        }
    }

    /// <summary>The store of the package or of EF Core, which prunes at each create, on a scripted server with such a table.</summary>
    private sealed class PruneRig : IAsyncDisposable
    {
        private readonly TdsServer _server = new();
        private readonly ServiceProvider? _services;
        private readonly ExpiredRows _rows = new();

        public PruneRig(string provider, Log logs, TimeSpan budget)
        {
            _server.Respond = statement => statement.Contains("DELETE") ? Task.FromResult(_rows.Prune(statement)) : AnswerSqlServer(statement);
            if (provider == "efcore")
            {
                _services = new ServiceCollection()
                    .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(_server.ConnectionString()))
                    .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
                Store = new EFCoreFlowStateStore<CollatedFlowDbContext>(
                    _services.GetRequiredService<IServiceScopeFactory>(),
                    Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero, PruneBudget = budget }),
                    logs.For<EFCoreFlowStateStore<CollatedFlowDbContext>>());
                return;
            }

            Store = SqlServerStore(
                _server.ConnectionString(), options => (options.PruneInterval, options.PruneBudget) = (TimeSpan.Zero, budget), logs.For<SqlServerFlowStateStore>());
            MarkCreated(Store);
        }

        public IFlowStateStore Store { get; }

        public int Expired
        {
            get => _rows.Expired;
            init => _rows.Expired = value;
        }

        public int Locked
        {
            get => _rows.Locked;
            init => _rows.Locked = value;
        }

        public int LockLasts
        {
            init => _rows.LockLasts = value;
        }

        public async ValueTask DisposeAsync()
        {
            if (_services is not null)
                await _services.DisposeAsync();
            await _server.DisposeAsync();
        }
    }

    /// <summary>The statements by the round trip they were sent in.</summary>
    private static List<string[]> RoundTrips(IEnumerable<PgServer.Statement> statements)
        => [.. statements.GroupBy(static statement => (statement.Session, statement.Sync)).Select(static trip => trip.Select(static statement => statement.Sql).ToArray())];

    private static string Through(PgServer server, Round70MovingAddress address)
        => new NpgsqlConnectionStringBuilder(server.ConnectionString()) { Port = address.Port, Pooling = false }.ConnectionString;

    /// <summary>A server that takes writes and holds no run: every change finds its row all the same.</summary>
    private static Task<PgServer.Reply> AnswerPostgres(PgServer.Statement statement) => Task.FromResult(
        statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("read_only", PgServer.Bool)], [false])
        : statement.Contains("SELECT state_json") ? PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)])
        : statement.Contains("SELECT lease_id") ? PgServer.Reply.Rows([("lease_id", PgServer.Text), ("lease_expires_at_utc", PgServer.TimestampTz)])
        : PgServer.Reply.Command(statement.Sql));

    /// <inheritdoc cref="AnswerPostgres"/>
    private static Task<TdsServer.Reply> AnswerSqlServer(TdsServer.Statement statement) => AnswerSqlServer(statement, changes: 1);

    private static Task<TdsServer.Reply> AnswerSqlServer(TdsServer.Statement statement, int changes, bool takesWrites = true)
    {
        List<TdsServer.Result> results =
        [
            statement.Contains("SELECT state_json, revision") ? new([("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt)], [], 0)
            : statement.Contains("SELECT lease_id, lease_expires_at_utc") ? new([("lease_id", TdsServer.Type.NVarChar), ("lease_expires_at_utc", TdsServer.Type.DateTime2)], [], 0)
            : new([], [], changes)
        ];
        if (statement.Contains("@@ROWCOUNT"))
            results.Add(new([("", TdsServer.Type.Int)], [[changes]], 1));
        if (statement.Contains("Updateability"))
            results.Add(new([("", TdsServer.Type.Bit)], [[!takesWrites]], 1));
        return Task.FromResult(new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = results });
    }

    /// <summary>
    /// A store behind an address of its own, on a table that has been verified and pruned. Each call opens a connection:
    /// nothing is pooled.
    /// </summary>
    private sealed class StoreRig : IAsyncDisposable
    {
        private readonly PgServer? _postgres;
        private readonly TdsServer? _sqlServer;
        private readonly NpgsqlDataSource? _dataSource;
        private int _dropNext;

        public StoreRig(string provider)
        {
            if (provider == "postgresql")
            {
                _postgres = new PgServer();
                _postgres.Respond = statement => Drops(statement.Sql) ? Task.FromResult(PgServer.Reply.Close())
                    : !TakesWrites && statement.Contains("pg_is_in_recovery") ? Task.FromResult(PgServer.Reply.Rows([("read_only", PgServer.Bool)], [true]))
                    : !TakesWrites && Regex.IsMatch(statement.Sql, @"^\s*(INSERT|UPDATE|DELETE)") ? Task.FromResult(PgServer.Reply.Error("25006", "cannot execute UPDATE in a read-only transaction"))
                    : AnswerPostgres(statement);
                Address = new Round70MovingAddress(_postgres.Port);
                _dataSource = NpgsqlDataSource.Create(Through(_postgres, Address));
                Store = PostgreSqlStore(_dataSource);
            }
            else
            {
                _sqlServer = new TdsServer();
                _sqlServer.Respond = statement => Drops(statement.Sql) ? Task.FromResult(TdsServer.Reply.Close())
                    : AnswerSqlServer(statement, changes: TakesWrites ? 1 : 0, TakesWrites);
                Address = new Round70MovingAddress(_sqlServer.Port);
                Store = SqlServerStore(new SqlConnectionStringBuilder(_sqlServer.ConnectionString()) { DataSource = $"127.0.0.1,{Address.Port}", Pooling = false }.ConnectionString);
            }

            MarkCreated(Store);
            MarkPruned(Store);
        }

        public IFlowStateStore Store { get; }

        public Round70MovingAddress Address { get; }

        public bool TakesWrites { get; init; } = true;

        /// <summary>How many of the next statements on the runs find their connection closed instead of an answer.</summary>
        public int DropNext
        {
            get => Volatile.Read(ref _dropNext);
            set => Volatile.Write(ref _dropNext, value);
        }

        /// <summary>How many statements on the runs have reached the server.</summary>
        public int StatementsOnTheTable
            => _postgres?.Statements.Count(static statement => IsOnTheTable(statement.Sql)) ?? _sqlServer!.Statements.Count(static statement => IsOnTheTable(statement.Sql));

        private static bool IsOnTheTable(string sql) => sql.Contains("asyncresponse_flow_state", StringComparison.Ordinal);

        private bool Drops(string sql)
        {
            if (!IsOnTheTable(sql) || DropNext == 0)
                return false;
            Interlocked.Decrement(ref _dropNext);
            return true;
        }

        public async ValueTask DisposeAsync()
        {
            await Address.DisposeAsync();
            if (_dataSource is not null)
                await _dataSource.DisposeAsync();
            if (_postgres is not null)
                await _postgres.DisposeAsync();
            if (_sqlServer is not null)
                await _sqlServer.DisposeAsync();
        }
    }

    private static ServiceProvider BuildHost(Action<AsyncResponseRegistrationBuilder> durableFlows, Log? logs = null, Action<IServiceCollection>? extra = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            if (logs is not null)
                logging.SetMinimumLevel(LogLevel.Trace).AddProvider(logs);
        });
        extra?.Invoke(services);
        durableFlows(services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport());
        return services.BuildServiceProvider();
    }

    /// <summary>
    /// What a host start asks the store, through the validator that asks it. A slow machine must not turn the store's
    /// answer into "could not check", so its time limit is lifted.
    /// </summary>
    private static Task StartAsync(IServiceProvider host)
    {
        if (Record.Exception(() => host.GetRequiredService<IFlowStateStore>()) is null)
        {
            var store = host.GetRequiredService<IFlowStateStore>();
            store.GetType().GetProperty("StartupProbeTimeout", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, TimeSpan.FromMinutes(5));
        }

        return host.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    /// <summary>What was logged, with its level.</summary>
    private sealed class Log : ILoggerProvider, ILogger
    {
        private readonly List<(LogLevel Level, string Message, Exception? Error)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message, Exception? Error)> Entries
        {
            get
            {
                lock (_entries)
                    return [.. _entries];
            }
        }

        /// <summary>Without the one that every host of these tests gets, for its in-memory transport beside a store that lasts.</summary>
        public IReadOnlyList<(LogLevel Level, string Message, Exception? Error)> Warnings
            => [.. Entries.Where(static entry => entry.Level >= LogLevel.Warning && !entry.Message.StartsWith("The in-memory transport does not keep the wake-ups", StringComparison.Ordinal))];

        public ILogger<T> For<T>() => LoggerFactory.Create(logging => logging.SetMinimumLevel(LogLevel.Trace).AddProvider(this)).CreateLogger<T>();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        void ILogger.Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_entries)
                _entries.Add((logLevel, formatter(state, exception), exception));
        }

        public void Dispose()
        {
        }
    }

    /// <summary>What this test alone adds to the library's counters: other tests add to the same ones at the same time.</summary>
    private sealed class Measured : IDisposable
    {
        private static readonly AsyncLocal<Measured?> Current = new();
        private readonly Dictionary<string, long> _sums = new(StringComparer.Ordinal);
        private readonly MeterListener _listener;

        public Measured()
        {
            Current.Value = this;
            _listener = new MeterListener
            {
                InstrumentPublished = static (instrument, listener) =>
                {
                    if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName)
                        listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            {
                if (Current.Value != this)
                    return;
                lock (_sums)
                    _sums[instrument.Name] = _sums.GetValueOrDefault(instrument.Name) + value;
            });
            _listener.Start();
        }

        public long Sum(string instrument)
        {
            lock (_sums)
                return _sums.GetValueOrDefault(instrument);
        }

        public void Dispose()
        {
            Current.Value = null;
            _listener.Dispose();
        }
    }

    /// <summary>A folder of the test's own, with characters that a URI has to escape, and the name of a file in it.</summary>
    private sealed class Place : IDisposable
    {
        private readonly string _name = $"ar r71 é {Guid.NewGuid():N}";
        private readonly string _relative;

        public Place(bool createFolder)
        {
            // Below the folder the tests run in, so that there is a relative name for it.
            _relative = Path.Combine("TestResults", _name);
            Folder = Path.GetFullPath(_relative);
            if (createFolder)
                Directory.CreateDirectory(Folder);
        }

        public string Folder { get; }

        public string File => Path.Combine(Folder, "flows.db");

        public string Name(string way) => "Data Source=" + way switch
        {
            "path" => File,
            "relative" => Path.Combine(_relative, "flows.db"),
            "uri" => new Uri(File).AbsoluteUri + "?cache=private",
            "relative uri" => $"file:{_relative.Replace('\\', '/').Replace(" ", "%20", StringComparison.Ordinal)}/flows.db",
            _ => throw new ArgumentOutOfRangeException(nameof(way), way, null)
        };

        public void Dispose()
        {
            foreach (var way in WaysToNameAFile)
                SqliteConnection.ClearPool(new SqliteConnection(Name(way.Data)));
            if (Directory.Exists(Folder))
                Directory.Delete(Folder, recursive: true);
        }
    }
}
