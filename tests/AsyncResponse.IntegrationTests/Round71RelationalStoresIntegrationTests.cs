using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using System.Collections.Concurrent;
using System.Globalization;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using FlowDatabase = AsyncResponse.IntegrationTests.Round69RelationalStoresIntegrationTests.FlowDatabase;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The PostgreSQL and SQL Server flow stores on real servers: a role that may create in its schema only, statements that
/// were prepared on an empty table, a raised isolation level under load, sessions the server has ended, a server that is
/// back after an outage, a changed password, creates beside somebody's open edit, a prune that meets a locked page.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71RelationalStoresIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    // ----------------------------------------------------------------------- rights of the role

    /// <summary>
    /// The usual rights of an application on PostgreSQL 15 and newer: USAGE and CREATE on its schema, nothing on the
    /// database. The first flow creates the table; a schema that is missing takes more, and the error says which one it is.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARoleThatMayCreateInItsSchemaAlone_GetsItsTable()
    {
        var (schema, role) = (NewIdentifier("r71_rights", 40), NewIdentifier("r71_role", 40));
        // For the throw-away container alone, and gone with the test.
        var password = $"Aa1!{Guid.NewGuid():N}";
        await using var administrator = NpgsqlDataSource.Create(Fixture.PostgreSqlConnectionString);
        await ExecuteAsync(administrator, $"CREATE SCHEMA \"{schema}\"; CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'; GRANT USAGE, CREATE ON SCHEMA \"{schema}\" TO \"{role}\";");
        try
        {
            await using var application = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Username = role, Password = password, Pooling = false }.ConnectionString);
            using var store = PostgreSqlStore(application, schema, pruneInterval: TimeSpan.Zero);

            Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
            Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));
            Assert.NotNull(await store.LoadAsync("run"));

            using var elsewhere = PostgreSqlStore(application, schema + "_2");
            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => elsewhere.LoadAsync("run"));
            Assert.Contains($"nor does the schema '{schema}_2'", refusal.Message, StringComparison.Ordinal);
        }
        finally
        {
            await ExecuteAsync(administrator, $"DROP OWNED BY \"{role}\" CASCADE; DROP ROLE \"{role}\"; DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
        }
    }

    // ---------------------------------------------------------------------- plans and isolation

    /// <summary>
    /// With automatic preparation a session settles for one plan per statement, made while the table was empty. PostgreSQL
    /// counts for each statement how often it has gone by such a plan.
    /// </summary>
    [Fact]
    public async Task PostgreSql_StatementsPreparedOnAnEmptyTable_AreStillPlannedForTheTableAsItIs()
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        // One session, so that the test can look into the store's.
        await using var dataSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { MaxPoolSize = 1, MaxAutoPrepare = 20, NoResetOnClose = true }.ConnectionString);
        var schema = database.Table.Split('.')[0].Trim('"');
        using var store = PostgreSqlStore(dataSource, schema, pruneInterval: TimeSpan.Zero);

        for (var i = 0; i < 40; i++)
        {
            Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
            Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));
            Assert.True(await store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "owner"));
            Assert.True(await store.TryRenewLeaseAsync("run", "owner", Lease));
            Assert.Equal(1, (await store.LoadAsync("run"))?.Revision);
            Assert.Equal("owner", (await store.ObserveLeaseAsync("run"))?.LeaseId);
            await store.ReleaseLeaseAsync("run", "owner");
            Assert.True(await store.TryDeleteAsync("run"));
        }

        var plans = new List<(string Statement, long Kept, long Own)>();
        await using (var command = dataSource.CreateCommand($"SELECT statement, generic_plans, custom_plans FROM pg_prepared_statements WHERE statement LIKE '%\"{schema}\"%' AND statement NOT LIKE '%pg_prepared%';"))
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
                plans.Add((reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2)));
        }

        Assert.True(plans.Count >= 9, $"{plans.Count} statements were prepared: {string.Join(" | ", plans)}");
        Assert.All(plans, static plan => Assert.True(plan is { Kept: 0, Own: > 0 }, $"{plan.Kept} executions went by a plan that was kept, {plan.Own} by one of their own: {plan.Statement}"));
    }

    /// <summary>
    /// A table that has been busy keeps its pages, and by the statistics of a quiet hour hardly a row is in it, however many come
    /// afterwards. All indexes cost the same then, also the one on the expiry, by which a statement about one run would read
    /// what is there for all the others.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AfterABurst_NoStatementReadsTheRowsOfAllRuns()
    {
        const int burst = 100_000;
        const string nothing = "{}";
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        // One session, so that the test can ask it to report what it has read.
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { MaxPoolSize = 1 }.ConnectionString);
        var schema = database.Table.Split('.')[0].Trim('"');
        using var store = PostgreSqlStore(dataSource, schema, pruneInterval: TimeSpan.FromHours(1));
        await store.LoadAsync("nobody");
        await ExecuteAsync(dataSource, $"ALTER TABLE {database.Table} SET (autovacuum_enabled = false);");
        await FillAsync();
        await ExecuteAsync(dataSource, $"DELETE FROM {database.Table};");
        await ExecuteAsync(dataSource, $"VACUUM (ANALYZE, TRUNCATE false) {database.Table};");
        await FillAsync();
        var before = await RowsReadAsync();

        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));
        Assert.True(await store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "owner"));
        Assert.True(await store.TryRenewLeaseAsync("run", "owner", Lease));
        Assert.Equal(1, (await store.LoadAsync("run"))?.Revision);
        Assert.Equal("owner", (await store.ObserveLeaseAsync("run"))?.LeaseId);
        await store.ReleaseLeaseAsync("run", "owner");
        Assert.True(await store.TryDeleteAsync("run"));

        var read = await RowsReadAsync() - before;
        Assert.True(read < burst, $"The statements about one run have read {read} rows, and {burst} are there.");

        Task FillAsync() => ExecuteAsync(
            dataSource,
            $"""
            INSERT INTO {database.Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
            SELECT 'other-' || md5(n::text), '{nothing}', now() + interval '1 hour' + n * interval '1 millisecond', now(), 0 FROM generate_series(1, {burst}) AS n;
            """);

        async Task<long> RowsReadAsync()
        {
            await ExecuteAsync(dataSource, "SELECT pg_stat_force_next_flush();");
            await using var command = dataSource.CreateCommand(
                $"""
                SELECT ((SELECT sum(seq_tup_read) FROM pg_stat_user_tables WHERE schemaname = '{schema}')
                      + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE schemaname = '{schema}'))::bigint;
                """);
            return (long)(await command.ExecuteScalarAsync())!;
        }
    }

    /// <summary>
    /// At SERIALIZABLE PostgreSQL tracks what a statement reads by the page of the index, so the checkpoints of runs that
    /// have nothing to do with each other were refused, and refused again when they were sent again.
    /// </summary>
    [Fact]
    public async Task PostgreSql_RunsSideBySide_DoNotRefuseEachOther_WhereTheDefaultIsSerializable()
    {
        const int runs = 24;
        const int rounds = 60;
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString)
        {
            MaxPoolSize = runs,
            Options = "-c default_transaction_isolation=serializable"
        }.ConnectionString);
        using var store = PostgreSqlStore(dataSource, database.Table.Split('.')[0].Trim('"'));
        await using (var level = dataSource.CreateCommand("SHOW default_transaction_isolation;"))
            Assert.Equal("serializable", await level.ExecuteScalarAsync());
        for (var run = 0; run < runs; run++)
        {
            Assert.True(await store.TryCreateAsync($"run-{run}", CreateState($"run-{run}"), Ttl));
            Assert.True(await store.TryAcquireLeaseAsync($"run-{run}", "owner", Lease));
        }

        var failures = new ConcurrentBag<Exception>();
        await Task.WhenAll(Enumerable.Range(0, runs).Select(run => Task.Run(async () =>
        {
            var state = CreateState($"run-{run}");
            for (var revision = 0L; revision < rounds; revision++)
            {
                try
                {
                    state.Revision = revision + 1;
                    Assert.True(await store.TryUpdateAsync($"run-{run}", state, revision, Ttl, "owner"));
                    Assert.True(await store.TryRenewLeaseAsync($"run-{run}", "owner", Lease));
                }
                catch (Exception ex)
                {
                    failures.Add(ex);
                    return;
                }
            }
        })));

        Assert.True(failures.IsEmpty, $"{failures.Count} of {runs} runs were stopped: {failures.FirstOrDefault()}");
    }

    // ------------------------------------------------------------------------------ connections

    /// <summary>
    /// The server ends the sessions that lie in the pool, as a restart does. The first call to come finds out when it has sent
    /// its statement. A load or a lease call is simply sent again.
    /// </summary>
    [Fact]
    public async Task PostgreSql_SessionsThatTheServerHasEnded_CostNoLoadAndNoLeaseCall()
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        var name = NewIdentifier("r71_ended", 40);
        await using var dataSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { ApplicationName = name, MinPoolSize = 0 }.ConnectionString);
        IFlowStateStore store = PostgreSqlStore(dataSource, database.Table.Split('.')[0].Trim('"'));
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));

        foreach (var call in (Func<Task>[])
                 [
                     async () => Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease)),
                     async () => Assert.True(await store.TryRenewLeaseAsync("run", "owner", Lease)),
                     async () => Assert.NotNull(await store.LoadAsync("run")),
                     async () => Assert.NotNull(await store.LoadCurrentAsync("run")),
                     async () => Assert.Equal("owner", (await store.ObserveLeaseAsync("run"))?.LeaseId),
                     () => store.ReleaseLeaseAsync("run", "owner")
                 ])
        {
            // Several sessions in the pool, and all of them dead.
            await Task.WhenAll(Enumerable.Range(0, 4).Select(async _ =>
            {
                await using var connection = await dataSource.OpenConnectionAsync();
                await using var work = new NpgsqlCommand("SELECT pg_sleep(0.1);", connection);
                await work.ExecuteNonQueryAsync();
            }));
            Assert.True(await database.CountAsync($"SELECT COUNT(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = '{name}'") > 0);
            Assert.True(await PollAsync(
                async () => await database.CountAsync($"SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = '{name}'"), static left => left == 0, DefaultTimeout) == 0);

            await call();
        }

        Assert.Null((await store.ObserveLeaseAsync("run"))!.LeaseId);
    }

    /// <summary>
    /// SqlClient goes on answering with the error of the last failed login, for five seconds at first, whether or not the
    /// server is back. Runs lose their leases meanwhile.
    /// </summary>
    [Fact]
    public async Task SqlServer_AfterAnOutage_TheStoreIsBackWithTheServer()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var address = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString);
        var (host, port) = address.DataSource.Replace("tcp:", "", StringComparison.OrdinalIgnoreCase).Split(',') is [var name, var number]
            ? (name, int.Parse(number, CultureInfo.InvariantCulture))
            : (address.DataSource, 1433);
        await using var proxy = new FaultProxy(host, port);
        address.DataSource = $"{proxy.Host},{proxy.Port}";
        address.ConnectTimeout = 5;
        address.ApplicationName = NewIdentifier("r71_outage", 40);
        var store = database.CreateStore(connectionString: address.ConnectionString);
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));

        proxy.Cut();
        for (var i = 0; i < 2; i++)
            await Assert.ThrowsAnyAsync<Exception>(() => store.TryRenewLeaseAsync("run", "owner", Lease));
        proxy.Restore();

        Assert.True(await store.TryRenewLeaseAsync("run", "owner", Lease));
        Assert.NotNull(await store.LoadAsync("run"));
    }

    /// <summary>
    /// The password of the login is changed under a running host. The session it has goes on working. It gets no other one, is not
    /// refused for good, and needs no restart once the password counts again.
    /// </summary>
    [Fact]
    public async Task SqlServer_AChangedPassword_StopsNewSessionsOnly_AndNotForGood()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("run", CreateState("run"), Ttl));
        var login = new SqlConnectionStringBuilder(await database.CreateDataUserAsync()) { Pooling = true };
        var store = database.CreateStore(autoCreateSchema: false, connectionString: login.ConnectionString);
        Assert.NotNull(await store.LoadAsync("run"));

        Task<FlowState?> waiting;
        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = N'run';"))
        {
            // It has the only session, and waits for the row.
            waiting = store.LoadAsync("run");
            await PollAsync(
                () => database.CountAsync(
                    $"""
                    SELECT COUNT(*) FROM sys.dm_exec_requests AS request INNER JOIN sys.dm_exec_sessions AS session ON session.session_id = request.session_id
                    WHERE request.blocking_session_id <> 0 AND session.login_name = N'{login.UserID}';
                    """),
                static held => held == 1,
                DefaultTimeout);

            await database.ExecuteAsync($"ALTER LOGIN [{login.UserID}] WITH PASSWORD = N'Aa1!{Guid.NewGuid():N}';");
            for (var i = 0; i < 20; i++)
                Assert.Equal(18456, (await Assert.ThrowsAsync<SqlException>(() => store.LoadAsync("nobody"))).Number);

            await database.ExecuteAsync($"ALTER LOGIN [{login.UserID}] WITH PASSWORD = N'{login.Password}';");
            await EventuallyAsync(() => store.LoadAsync("nobody"));
        }

        Assert.NotNull(await waiting);
        SqlConnection.ClearAllPools(); // A login cannot be dropped while it has sessions, and those of the store are in pools of its own.
    }

    // ------------------------------------------------------------------------------ creating a run

    /// <summary>
    /// Somebody has one run open. That is no reason to keep another from being created, also not the one whose id sorts right
    /// before it.
    /// </summary>
    [Fact]
    public async Task SqlServer_AnOpenEditOfOneRun_KeepsNoOtherFromBeingCreated()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        foreach (var flowId in new[] { "a", "m" })
            Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl));

        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = N'm';"))
        {
            // The hint that would save the store its CATCH, and that a MERGE needs: it locks the next id where there is none.
            Assert.Equal(1222, (await Assert.ThrowsAsync<SqlException>(
                () => database.ExecuteAsync($"SET LOCK_TIMEOUT 1000; SELECT 1 FROM {database.Table} WITH (UPDLOCK, HOLDLOCK) WHERE flow_id = N'l';"))).Number);

            foreach (var flowId in new[] { "l", "n" })
                Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl).WaitAsync(TimeSpan.FromSeconds(20)), flowId);
        }
    }

    /// <summary>Several hosts start a run again, one that has expired or one that nobody knows. It is created once, and nothing is left of the old one's lease.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_ARunThatManyStartAtOnce_IsCreatedOnce(bool hasExpired)
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        for (var round = 0; round < 25; round++)
        {
            var flowId = $"run-{round}";
            if (hasExpired)
            {
                Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl));
                Assert.True(await store.TryAcquireLeaseAsync(flowId, "before", Lease));
                await database.ExecuteAsync($"UPDATE {database.Table} SET expires_at_utc = DATEADD(HOUR, -1, SYSUTCDATETIME()) WHERE flow_id = N'{flowId}';");
            }

            var created = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() => store.TryCreateAsync(flowId, CreateState(flowId), Ttl)))).WaitAsync(DefaultTimeout);

            Assert.Single(created, static won => won);
            Assert.NotNull(await store.LoadAsync(flowId));
            Assert.Null((await store.ObserveLeaseAsync(flowId))!.LeaseId);
        }
    }

    /// <summary>
    /// A unique key of somebody else's turns a create away. That is no run which is there already: its start would be
    /// acknowledged, and it would never run.
    /// </summary>
    [Fact]
    public async Task SqlServer_ADuplicateOfAnotherKey_IsNoRunThatIsThere()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        Assert.True(await store.TryCreateAsync("first", CreateState("first"), Ttl));
        await database.ExecuteAsync($"CREATE UNIQUE INDEX one_of_each ON {database.Table} (revision);");

        Assert.Equal(2601, (await Assert.ThrowsAsync<SqlException>(() => store.TryCreateAsync("second", CreateState("second"), Ttl))).Number);
        Assert.False(await store.TryCreateAsync("first", CreateState("first"), Ttl));
    }

    // -------------------------------------------------------------------------- a locked page

    /// <summary>
    /// The hint that leaves out locked rows does not cover a lock on a page. A single one, which somebody holds for as long as
    /// the prune lasts, keeps its own rows and no others; the create goes through, and one line says what is left. Azure SQL
    /// keeps row versions unless told otherwise.
    /// </summary>
    [Theory]
    [InlineData("package", false)]
    [InlineData("package", true)]
    [InlineData("efcore", false)]
    [InlineData("efcore", true)]
    public async Task SqlServer_APruneThatMeetsALockedPage_DeletesWhatIsOnTheOthers(string kind, bool keepsRowVersions)
    {
        await using var database = await PagesDatabase.CreateAsync(Fixture.SqlServerConnectionString, keepsRowVersions);
        await database.AddOnePerPageAsync("expired-1", "expired-2", "expired-3");
        using var logs = new Warnings();
        var store = database.CreateStore(kind, TimeSpan.FromSeconds(1), logs);

        await using (await database.LockThePageOfAsync("expired-2"))
        {
            Assert.True(await database.Package.TryAcquireLeaseAsync("live", "owner", Lease).WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.True(await store.TryCreateAsync("zz-new", CreateState("zz-new"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));

            Assert.Equal(1, await database.CountExpiredAsync());
            var warning = Assert.Single(logs.Messages);
            Assert.Contains("deleted 2 expired rows", warning, StringComparison.Ordinal);
            Assert.Contains("holds a lock on their page", warning, StringComparison.Ordinal);
        }

        Assert.True(await store.TryCreateAsync("zz-next", CreateState("zz-next"), Ttl));
        Assert.Equal(0, await database.CountExpiredAsync());
        Assert.Single(logs.Messages);
    }

    /// <summary>
    /// SQL Server takes such a lock itself for a moment, on the pages whose deleted rows it clears away behind a prune. The prune
    /// has more time than that.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_APruneGoesOn_OnceTheLockOnAPageIsGone(string kind)
    {
        await using var database = await PagesDatabase.CreateAsync(Fixture.SqlServerConnectionString, keepsRowVersions: false);
        await database.AddOnePerPageAsync("expired-1", "expired-2", "expired-3");
        using var logs = new Warnings();
        var store = database.CreateStore(kind, TimeSpan.FromSeconds(25), logs);

        Task<bool> create;
        await using (await database.LockThePageOfAsync("expired-2"))
        {
            create = store.TryCreateAsync("zz-new", CreateState("zz-new"), Ttl);
            await PollAsync(database.CountExpiredAsync, static expired => expired == 1, DefaultTimeout);
        }

        Assert.True(await create.WaitAsync(DefaultTimeout));
        Assert.Equal(0, await database.CountExpiredAsync());
        Assert.Empty(logs.Messages);
    }

    /// <summary>A backlog of more than one batch, with a locked page in the midst of it.</summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_ABacklogAroundALockedPage_IsPruned(string kind)
    {
        const int moreThanAPageHolds = 300;
        await using var database = await PagesDatabase.CreateAsync(Fixture.SqlServerConnectionString, keepsRowVersions: false);
        await database.ExecuteAsync(
            $"""
            INSERT INTO {PagesDatabase.Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
            SELECT CONCAT(N'e-', 10000 + n), N'{PagesDatabase.EmptyJson}', DATEADD(SECOND, -n, SYSUTCDATETIME()), SYSUTCDATETIME(), 0
            FROM (SELECT TOP (2500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b) AS numbers;
            """);
        using var logs = new Warnings();
        var store = database.CreateStore(kind, TimeSpan.FromSeconds(25), logs);

        Task<bool> create;
        await using (await database.LockThePageOfAsync("e-11200"))
        {
            create = store.TryCreateAsync("zz-new", CreateState("zz-new"), Ttl);
            Assert.InRange(await PollAsync(database.CountExpiredAsync, static expired => expired < moreThanAPageHolds, DefaultTimeout), 1, moreThanAPageHolds);
        }

        Assert.True(await create.WaitAsync(DefaultTimeout));
        Assert.Equal(0, await database.CountExpiredAsync());
        Assert.Empty(logs.Messages);
    }

    /// <summary>The channel prunes its tables in the same way, for two seconds at a time, and says what is left after that.</summary>
    [Fact]
    public async Task SqlServer_TheChannelsPrune_DeletesWhatIsNotOnTheLockedPage()
    {
        const int moreThanAPageHolds = 200;
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var options = new SqlServerAsyncResponseChannelOptions
        {
            ConnectionString = database.ConnectionString,
            RecoveryStateTable = $"{database.Orders}_r",
            MessageTable = $"{database.Orders}_m",
            SubscriberTable = $"{database.Orders}_s"
        };
        var subscribers = $"dbo.{options.SubscriberTable}";
        using var logs = new Warnings();
        var channel = new SqlServerChannelSql(Options.Create(options), logs.CreateLogger<SqlServerChannelSql>());
        await channel.EnsureCreatedAsync(CancellationToken.None);
        try
        {
            await database.ExecuteAsync(
                $"""
                INSERT INTO {subscribers} (correlation_id, registration_id, instance_id, expires_at)
                SELECT CONCAT(N'c-', 10000 + n), NEWID(), N'host', DATEADD(HOUR, -1, SYSUTCDATETIME())
                FROM (SELECT TOP (1500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b) AS numbers;
                """);

            await using (await database.HoldAsync($"UPDATE {subscribers} WITH (PAGLOCK, XLOCK) SET instance_id = instance_id WHERE correlation_id = N'c-10700';"))
            {
                Assert.Equal(0, await channel.CountActiveSubscribersAsync("nobody", CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(20))); // Its first use prunes.
                Assert.InRange(await database.CountAsync($"SELECT COUNT(*) FROM {subscribers} WITH (NOLOCK)"), 1, moreThanAPageHolds);
            }

            Assert.Contains("holds a lock on their page", Assert.Single(logs.Messages), StringComparison.Ordinal);
        }
        finally
        {
            await database.ExecuteAsync(
                $"DROP TABLE dbo.{options.RecoveryStateTable}; DROP TABLE dbo.{options.MessageTable}; DROP TABLE {subscribers}; DROP SEQUENCE dbo.{options.MessageTable}_ack_seq;");
        }
    }

    // ------------------------------------------------------------------------------- helpers

    private static PostgreSqlFlowStateStore PostgreSqlStore(NpgsqlDataSource dataSource, string schema, TimeSpan? pruneInterval = null)
        => new(dataSource, Options.Create(new PostgreSqlDurableFlowOptions { SchemaName = schema, PruneInterval = pruneInterval ?? TimeSpan.FromMinutes(5) }));

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>The run a step on: what its first checkpoint writes.</summary>
    private static FlowState Advanced(string flowId)
    {
        var state = CreateState(flowId);
        state.Revision = 1;
        return state;
    }

    /// <summary>A database of the test's own, with a flow table that the package has created, and with the run "live" in it.</summary>
    private sealed class PagesDatabase : IAsyncDisposable
    {
        public const string Table = "dbo.asyncresponse_flow_state";
        public const string EmptyJson = "{}";

        private readonly string _name = NewIdentifier("r71_pages", 40);
        private readonly string _master;
        private readonly string _connectionString;
        private readonly List<ServiceProvider> _services = [];

        private PagesDatabase(string connectionString)
        {
            _master = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" }.ConnectionString;
            _connectionString = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = _name }.ConnectionString;
            Package = CreateStore("package", TimeSpan.Zero, new Warnings());
        }

        public IFlowStateStore Package { get; }

        public static async Task<PagesDatabase> CreateAsync(string connectionString, bool keepsRowVersions)
        {
            var database = new PagesDatabase(connectionString);
            await ExecuteAsync(database._master, $"CREATE DATABASE [{database._name}];");
            await ExecuteAsync(database._master, $"ALTER DATABASE [{database._name}] SET READ_COMMITTED_SNAPSHOT {(keepsRowVersions ? "ON" : "OFF")} WITH ROLLBACK IMMEDIATE;");
            Assert.True(await database.Package.TryCreateAsync("live", CreateState("live"), Ttl));
            return database;
        }

        /// <summary>The store of the package or of EF Core, which prunes at each create.</summary>
        public IFlowStateStore CreateStore(string kind, TimeSpan budget, Warnings logs)
        {
            if (kind == "package")
            {
                return new SqlServerFlowStateStore(
                    Options.Create(new SqlServerDurableFlowOptions { ConnectionString = _connectionString, PruneInterval = TimeSpan.Zero, PruneBudget = budget }),
                    logs.CreateLogger<SqlServerFlowStateStore>());
            }

            var services = new ServiceCollection()
                .AddDbContextFactory<PagesDbContext>(options => options.UseSqlServer(_connectionString))
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            _services.Add(services);
            return new EFCoreFlowStateStore<PagesDbContext>(
                services.GetRequiredService<IServiceScopeFactory>(),
                Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero, PruneBudget = budget }),
                logs.CreateLogger<EFCoreFlowStateStore<PagesDbContext>>());
        }

        /// <summary>
        /// Expired runs whose ledger fills a page each, with neighbours that keep the live runs' rows on others: those would be
        /// locked as well.
        /// </summary>
        public Task AddOnePerPageAsync(params string[] expired)
            => ExecuteAsync(
                $"""
                INSERT INTO {Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
                VALUES {string.Concat(expired.Select(static flowId => $"(N'{flowId}', REPLICATE(N'x', 3900), DATEADD(HOUR, -1, SYSUTCDATETIME()), SYSUTCDATETIME(), 0),"))}
                       (N'f-neighbour', REPLICATE(N'x', 3900), DATEADD(HOUR, 1, SYSUTCDATETIME()), SYSUTCDATETIME(), 0),
                       (N'z-neighbour', REPLICATE(N'x', 3900), DATEADD(HOUR, 1, SYSUTCDATETIME()), SYSUTCDATETIME(), 0);
                ALTER INDEX ALL ON {Table} REBUILD;
                """);

        public Task ExecuteAsync(string sql) => ExecuteAsync(_connectionString, sql);

        /// <summary>How many expired runs there are, whoever holds a lock on them.</summary>
        public async Task<int> CountExpiredAsync()
        {
            await using var connection = new SqlConnection(_connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"SELECT COUNT(*) FROM {Table} WITH (NOLOCK) WHERE expires_at_utc <= SYSUTCDATETIME();";
            return Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        /// <summary>Another session's open transaction, which has locked the whole page that a run lies on.</summary>
        public async Task<IAsyncDisposable> LockThePageOfAsync(string flowId)
        {
            var connection = new SqlConnection(_connectionString);
            await connection.OpenAsync();
            var transaction = connection.BeginTransaction();
            await using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = $"UPDATE {Table} WITH (PAGLOCK, XLOCK) SET updated_at_utc = updated_at_utc WHERE flow_id = N'{flowId}';";
            Assert.Equal(1, await command.ExecuteNonQueryAsync());
            return new OpenWork(connection, transaction);
        }

        private static async Task ExecuteAsync(string connectionString, string sql)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandTimeout = 120;
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var services in _services)
                await services.DisposeAsync();
            await ExecuteAsync(_master, $"ALTER DATABASE [{_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{_name}];");
        }

        private sealed class OpenWork(SqlConnection connection, SqlTransaction transaction) : IAsyncDisposable
        {
            public async ValueTask DisposeAsync()
            {
                await transaction.RollbackAsync();
                await transaction.DisposeAsync();
                await connection.DisposeAsync();
            }
        }
    }

    private sealed class PagesDbContext(DbContextOptions<PagesDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
    }

    /// <summary>What the stores log at Warning and above.</summary>
    private sealed class Warnings : ILoggerFactory, ILogger
    {
        private readonly ConcurrentQueue<string> _messages = new();

        public IReadOnlyCollection<string> Messages => _messages;

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                _messages.Enqueue($"{formatter(state, exception)} {exception?.Message}");
        }

        public void Dispose()
        {
        }
    }
}
