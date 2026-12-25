using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MySql;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using System.Data.Common;
using System.Globalization;
using System.Transactions;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using IsolationLevel = System.Data.IsolationLevel;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 (storesrel) against real servers: the relational flow stores keep out of the caller's
/// transaction, run at READ COMMITTED on whatever session the pool hands out, share one SQL Server plan
/// between ledgers of every length, refuse a wrong table while the host starts, and work with the table
/// and the rights that docs/durable-flow-state-stores.md describes.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69RelationalStoresIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    public static TheoryData<string> Servers => ["postgresql", "sqlserver", "mysql"];

    // --------------------------------------------------------------- the caller's transaction

    /// <summary>
    /// The process's first flow call, startup DDL included, in a scope whose caller rolls back. The order
    /// is the caller's and goes; the ledger, and the table it is in, are the engine's and stay.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AFlowCallInACallersScope_IsNoPartOfTheCallersTransaction(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await database.ExecuteAsync($"CREATE TABLE {database.Orders} (id int NOT NULL PRIMARY KEY);");
        var store = database.CreateStore();

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await database.ExecuteAsync($"INSERT INTO {database.Orders} (id) VALUES (1);");
            Assert.True(await store.TryCreateAsync("kept", CreateState("kept"), Ttl));
            // No Complete(): the caller rolls back.
        }

        Assert.NotNull(await store.LoadAsync("kept"));
        Assert.True(await store.TryCreateAsync("after", CreateState("after"), Ttl));
        Assert.Equal(0, await database.CountAsync($"SELECT COUNT(*) FROM {database.Orders}"));
    }

    /// <summary>
    /// A start in the caller's scope whose worker creates the ledger first. In the caller's Serializable
    /// transaction the starter's own create fails with 40001 and aborts it; the starter only logs that,
    /// and PostgreSQL answers the caller's COMMIT with a rollback that Npgsql reports as success. No
    /// exception anywhere, and the order was gone.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ACreateThatLosesItsRaceInACallersScope_LeavesTheCallersWriteAlone()
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        await database.ExecuteAsync($"CREATE TABLE {database.Orders} (id int NOT NULL PRIMARY KEY);");
        var store = database.CreateStore();
        Assert.Null(await store.LoadAsync("provision"));

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await database.ExecuteAsync($"INSERT INTO {database.Orders} (id) VALUES (1);");
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
                Assert.True(await store.TryCreateAsync("raced", CreateState("raced"), Ttl)); // the worker

            // The starter, which tolerates a store fault once its job is published.
            var lost = await Record.ExceptionAsync(async () => Assert.False(await store.TryCreateAsync("raced", CreateState("raced"), Ttl)));
            scope.Complete();
            Assert.Null(lost);
        }

        Assert.Equal(1, await database.CountAsync($"SELECT COUNT(*) FROM {database.Orders}"));
    }

    /// <summary>
    /// A status page that loads a run inside its own transaction. SQL Server and MySQL lock what a
    /// Serializable transaction (the default of a scope) reads until it ends, so the run's next
    /// checkpoint waited for the page and failed after the command timeout.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task ALoadInAnOpenScope_DoesNotHoldTheRunsNextCheckpoint(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        var store = database.CreateStore();
        var state = CreateState("run");
        Assert.True(await store.TryCreateAsync("run", state, Ttl));

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            Assert.NotNull(await store.LoadAsync("run"));

            // The run's execution on another host, which knows nothing of this scope.
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                state.Revision = 1;
                Assert.True(await store.TryUpdateAsync("run", state, 0, Ttl));
            }
        }
    }

    // --------------------------------------------------------- SQL Server: the isolation level

    /// <summary>
    /// The application's Snapshot transaction leaves its level on the pooled session, and the store gets
    /// that session next. The checkpoint then meets the run's own lease renewal between its write and its
    /// commit: at READ COMMITTED it waits and goes on, at SNAPSHOT it failed with error 3960, the lease
    /// was lost and the finished step ran again.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_ACheckpointThatMeetsTheRunsOwnRenewal_Survives_OnASessionLeftAtSnapshot(string kind)
    {
        await using var database = await SnapshotDatabase.CreateAsync(Fixture.SqlServerConnectionString, kind);
        var state = CreateState("run");
        Assert.True(await database.Store.TryCreateAsync("run", state, Ttl));
        Assert.True(await database.Store.TryAcquireLeaseAsync("run", "owner", TimeSpan.FromMinutes(1)));

        await database.LeavePooledSessionAtAsync(IsolationLevel.Snapshot);
        await using var renewal = await database.HoldAsync(
            "UPDATE dbo.asyncresponse_flow_state SET lease_expires_at_utc = DATEADD(MINUTE, 1, SYSUTCDATETIME()) WHERE flow_id = N'run';");

        state.Revision = 1;
        var checkpoint = database.Store.TryUpdateAsync("run", state, 0, Ttl, leaseId: "owner");
        await renewal.WaitUntilItHoldsUpAsync(checkpoint);
        await renewal.CommitAsync();

        Assert.True(await checkpoint);
    }

    /// <summary>
    /// At READ UNCOMMITTED a load answers with a checkpoint that is still open, and here never commits:
    /// the execution that loads it would skip a step that is not recorded.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_ALoad_NeverAnswersWithAnOpenCheckpoint_OnASessionLeftAtReadUncommitted(string kind)
    {
        await using var database = await SnapshotDatabase.CreateAsync(Fixture.SqlServerConnectionString, kind);
        Assert.True(await database.Store.TryCreateAsync("run", CreateState("run"), Ttl));

        await database.LeavePooledSessionAtAsync(IsolationLevel.ReadUncommitted);
        await using var checkpoint = await database.HoldAsync("UPDATE dbo.asyncresponse_flow_state SET revision = 1 WHERE flow_id = N'run';");

        var load = database.Store.LoadAsync("run");
        await checkpoint.WaitUntilItHoldsUpAsync(load);
        await checkpoint.RollbackAsync();

        Assert.Equal(0, (await load)?.Revision);
    }

    /// <summary>SQL Server refuses to build an index inside a snapshot transaction (error 3964), which the startup DDL was on such a session.</summary>
    [Fact]
    public async Task SqlServer_TheStartupDdl_Runs_OnASessionLeftAtSnapshot()
    {
        await using var database = await SnapshotDatabase.CreateAsync(Fixture.SqlServerConnectionString, "package");
        await database.LeavePooledSessionAtAsync(IsolationLevel.Snapshot);

        Assert.True(await database.Store.TryCreateAsync("run", CreateState("run"), Ttl));
    }

    /// <summary>A ledger has a new length at every checkpoint, and each length used to compile and cache another plan.</summary>
    [Fact]
    public async Task SqlServer_LedgersOfEveryLength_ShareOnePlanPerStatement()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        for (var i = 1; i <= 12; i++)
        {
            var flowId = $"{new string('f', i)}-{i}";
            var state = CreateState(flowId);
            state.InputJson = $"\"{new string('x', i * 700)}\"";
            Assert.True(await store.TryCreateAsync(flowId, state, Ttl));
            state.Revision = 1;
            Assert.True(await store.TryUpdateAsync(flowId, state, 0, Ttl));
        }

        // Each plan that names this test's table and binds the ledger: that of the create, which inserts as well, and that of the checkpoint.
        foreach (var inserts in new[] { ">", "=" })
        {
            Assert.Equal(1, await database.CountAsync(
                $"""
                SELECT COUNT(*)
                FROM sys.dm_exec_cached_plans AS plans CROSS APPLY sys.dm_exec_sql_text(plans.plan_handle) AS query
                WHERE CHARINDEX(N'UPDATE {database.Table}', query.text) > 0 AND CHARINDEX(N'(@flow_id ', query.text) = 1
                  AND CHARINDEX(N'INSERT INTO {database.Table}', query.text) {inserts} 0
                """));
        }
    }

    // --------------------------------------------------------------------- the host start

    /// <summary>
    /// The one moment a deploy sees a wrong table. Found by the first operation, every start returned an
    /// id for a job that ended in the dead-letter queue.
    /// </summary>
    [Theory]
    [InlineData("postgresql", "state_json text", "state_json jsonb", "ALTER COLUMN state_json TYPE text")]
    [InlineData("postgresql", "revision bigint", "revision int", "column 'revision'")]
    [InlineData("sqlserver", "Latin1_General_100_BIN2", "Latin1_General_100_CI_AS", "not binary")]
    [InlineData("sqlserver", "lease_id nvarchar(64) NULL", "lease_owner nvarchar(64) NULL", "'lease_id'")]
    [InlineData("mysql", "COLLATE utf8mb4_bin NOT NULL PRIMARY KEY", "COLLATE utf8mb4_general_ci NOT NULL PRIMARY KEY", "not binary")]
    [InlineData("mysql", "revision bigint", "revision int", "revision")]
    public async Task AWrongTable_FailsTheHostStart(string provider, string documented, string found, string named)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        var script = database.DocumentedScript();
        Assert.Contains(documented, script, StringComparison.Ordinal);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(script.Replace(documented, found, StringComparison.Ordinal));

        // The first operation refuses it, and the start begins with the same words. In this order the start
        // finds the server's catalog queries parsed: it gives up on a check that takes longer than five seconds.
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => database.CreateStore(autoCreateSchema: false).LoadAsync("run"));
        Assert.Contains(named, refusal.Message, StringComparison.Ordinal);
        Assert.StartsWith(
            refusal.Message,
            (await Assert.ThrowsAsync<InvalidOperationException>(() => database.StartHostAsync(autoCreateSchema: false))).Message,
            StringComparison.Ordinal);
    }

    /// <summary>"Create it yourself, later" stays possible, and the check runs no DDL of its own.</summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AnAbsentTable_DoesNotFailTheHostStart_AndIsNotCreatedByIt(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);

        await database.StartHostAsync(autoCreateSchema: false);
        await database.StartHostAsync(autoCreateSchema: true);

        Assert.False(await database.TableExistsAsync());
    }

    /// <summary>
    /// An application that migrates its table in a hosted service of its own, registered after the library. The
    /// real host starts them in that order and stops at the first that fails, but it calls <c>StartingAsync</c>
    /// of them all before: a migration there is finished when the library looks at the table.
    /// </summary>
    [Theory]
    [InlineData("postgresql", "state_json text", "state_json jsonb", "ALTER TABLE {0} ALTER COLUMN state_json TYPE text USING state_json::text;")]
    [InlineData("sqlserver", "lease_id nvarchar(64) NULL", "lease_owner nvarchar(64) NULL", "EXEC sp_rename N'{0}.[lease_owner]', N'lease_id', N'COLUMN';")]
    [InlineData("mysql", "revision bigint", "revision int", "ALTER TABLE {0} MODIFY revision bigint NOT NULL DEFAULT 0;")]
    public async Task ATableTheApplicationMigratesInStartingAsync_DoesNotFailTheHostStart(string provider, string documented, string found, string migration)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        var script = database.DocumentedScript();
        Assert.Contains(documented, script, StringComparison.Ordinal);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(script.Replace(documented, found, StringComparison.Ordinal));

        await database.StartHostAsync(autoCreateSchema: false, application: services => services.AddHostedService(
            _ => new ApplicationService(() => database.ExecuteAsync(string.Format(CultureInfo.InvariantCulture, migration, database.Table)))));

        await AssertServesAsync(database.CreateStore(autoCreateSchema: false));
    }

    /// <summary>
    /// A conversion, or the operator's own migration, holds the table when a host makes its first operation.
    /// One of the catalog queries waits for it, by default until the command timeout. Now the operation fails
    /// soon, with the server's word for what it waited for, and the next one looks again.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_TheFirstOperationBehindAMigration_FailsSoon_AndTheNextGoesOnAfterIt(bool autoCreateSchema)
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(database.DocumentedScript());
        var store = database.CreateStore(autoCreateSchema);

        await using (await database.HoldAsync($"LOCK TABLE {database.Table} IN ACCESS EXCLUSIVE MODE;"))
        {
            var locked = await Assert.ThrowsAsync<PostgresException>(() => store.LoadAsync("run"));
            Assert.Equal(PostgresErrorCodes.LockNotAvailable, locked.SqlState);
        }

        await AssertServesAsync(store);
    }

    /// <summary>What the store repairs by itself is no reason to refuse the start, nor the start's job to repair.</summary>
    [Fact]
    public async Task MySql_ALedgerInANarrowCharacterSet_IsConvertedByTheFirstOperation_NotByTheHostStart()
    {
        await using var database = await FlowDatabase.CreateAsync("mysql", Fixture);
        await database.ExecuteAsync(database.DocumentedScript().Replace(
            "state_json longtext CHARACTER SET utf8mb4", "state_json longtext CHARACTER SET latin1", StringComparison.Ordinal));
        var narrow =
            $"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{database.TableName}' " +
            "AND COLUMN_NAME = 'state_json' AND CHARACTER_SET_NAME = 'latin1'";

        await database.StartHostAsync(autoCreateSchema: true);
        Assert.Equal(1, await database.CountAsync(narrow));

        Assert.True(await database.CreateStore().TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.Equal(0, await database.CountAsync(narrow));
    }

    // ----------------------------------------------------------- the documented table and rights

    /// <summary>The script on the page is all a manually managed schema needs.</summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task TheDocumentedTable_ServesAManuallyManagedSchema(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(database.DocumentedScript());

        await database.StartHostAsync(autoCreateSchema: false);
        await AssertServesAsync(database.CreateStore(autoCreateSchema: false));
    }

    /// <summary>
    /// Data rights are enough on a finished table, with the default options too. PostgreSQL and MySQL
    /// check the right to create before they look whether <c>CREATE … IF NOT EXISTS</c> has anything to do.
    /// </summary>
    [Theory]
    [MemberData(nameof(Servers))]
    public async Task AUserWithDataRightsOnly_CanUseAFinishedTable(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(database.DocumentedScript());
        var restricted = await database.CreateDataUserAsync();

        await database.StartHostAsync(autoCreateSchema: true, restricted);
        await AssertServesAsync(database.CreateStore(autoCreateSchema: true, restricted));
    }

    /// <summary>
    /// The EF Core mapping creates its id columns as <c>character varying(n)</c> through Npgsql, and its
    /// record is documented as interchangeable with this store's table.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_TheTableTheEFCoreMappingCreates_ServesThePackageStore(bool autoCreateSchema)
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(database.DocumentedScript()
            .Replace("flow_id text", "flow_id character varying(400)", StringComparison.Ordinal)
            .Replace("lease_id text", "lease_id character varying(64)", StringComparison.Ordinal));

        await database.StartHostAsync(autoCreateSchema);
        await AssertServesAsync(database.CreateStore(autoCreateSchema));
    }

    // ------------------------------------------------------------------------------- helpers

    private static async Task AssertServesAsync(IFlowStateStore store)
    {
        // As long as the engine lets a flow id be, and not ASCII.
        var flowId = "ß漢-" + new string('f', DurableFlowOptions.MaxFlowIdLength - 3);
        var state = CreateState(flowId);
        Assert.True(await store.TryCreateAsync(flowId, state, Ttl));
        Assert.False(await store.TryCreateAsync(flowId, state, Ttl));
        Assert.True(await store.TryAcquireLeaseAsync(flowId, new string('l', 64), TimeSpan.FromMinutes(1)));
        state.Revision = 1;
        Assert.True(await store.TryUpdateAsync(flowId, state, 0, Ttl, new string('l', 64)));
        Assert.Equal(1, (await store.LoadAsync(flowId))?.Revision);
        await store.ReleaseLeaseAsync(flowId, new string('l', 64));
        Assert.True(await store.TryDeleteAsync(flowId));
    }

    /// <summary>One server of the batch, and a flow table on it that belongs to one test.</summary>
    internal sealed class FlowDatabase : IAsyncDisposable
    {
        private readonly string _provider;
        private readonly string _connectionString;
        private readonly string _name = NewIdentifier("r69", 24);
        private readonly List<NpgsqlDataSource> _dataSources = [];
        private bool _hasDataUser;

        private FlowDatabase(string provider, string connectionString)
        {
            _provider = provider;
            _connectionString = connectionString;
            // The store and the test's own statements share it, as an application's do: in a scope they
            // would otherwise be two databases to System.Transactions, which needs a coordinator for that.
            if (provider == "postgresql")
                _dataSources.Add(NpgsqlDataSource.Create(connectionString));
        }

        /// <summary>The table's bare name: MySQL has no schema to keep tests apart with, so there the name does.</summary>
        public string TableName => _provider == "mysql" ? _name : "asyncresponse_flow_state";

        /// <summary>The flow table as the store writes it.</summary>
        public string Table => _provider switch
        {
            "postgresql" => $"\"{_name}\".\"{TableName}\"",
            "sqlserver" => $"[{_name}].[{TableName}]",
            _ => $"`{TableName}`"
        };

        /// <summary>A table of the application's, outside the store's schema: that one is the store's to create.</summary>
        public string Orders => $"{_name}_orders";

        public static async Task<FlowDatabase> CreateAsync(string provider, IntegrationFixture fixture)
        {
            var database = new FlowDatabase(provider, provider switch
            {
                "postgresql" => fixture.PostgreSqlConnectionString,
                "sqlserver" => fixture.SqlServerConnectionString,
                _ => fixture.MySqlConnectionString
            });
            // MySQL's container accepts connections some time after it reports as started.
            await EventuallyAsync(() => database.ExecuteAsync("SELECT 1;"));
            return database;
        }

        /// <summary>The connection string the test's own statements use: an administrator's.</summary>
        public string ConnectionString => _connectionString;

        public IFlowStateStore CreateStore(bool autoCreateSchema = true, string? connectionString = null, TimeSpan? pruneInterval = null, ILoggerFactory? logs = null)
        {
            var interval = pruneInterval ?? TimeSpan.FromMinutes(5);
            return _provider switch
            {
                "postgresql" => new PostgreSqlFlowStateStore(
                    DataSourceFor(connectionString), Options.Create(Configure(new PostgreSqlDurableFlowOptions { PruneInterval = interval }, autoCreateSchema)), logger: logs?.CreateLogger<PostgreSqlFlowStateStore>()),
                "sqlserver" => new SqlServerFlowStateStore(
                    Options.Create(Configure(new SqlServerDurableFlowOptions { ConnectionString = connectionString ?? _connectionString, PruneInterval = interval }, autoCreateSchema)), logs?.CreateLogger<SqlServerFlowStateStore>()),
                _ => new MySqlFlowStateStore(
                    Options.Create(Configure(new MySqlDurableFlowOptions { ConnectionString = connectionString ?? _connectionString, PruneInterval = interval }, autoCreateSchema)), logs?.CreateLogger<MySqlFlowStateStore>())
            };
        }

        private NpgsqlDataSource DataSourceFor(string? connectionString)
        {
            if (connectionString is null)
                return _dataSources[0];

            _dataSources.Add(NpgsqlDataSource.Create(connectionString));
            return _dataSources[^1];
        }

        private PostgreSqlDurableFlowOptions Configure(PostgreSqlDurableFlowOptions options, bool autoCreateSchema)
        {
            options.SchemaName = _name;
            options.AutoCreateSchema = autoCreateSchema;
            return options;
        }

        private SqlServerDurableFlowOptions Configure(SqlServerDurableFlowOptions options, bool autoCreateSchema)
        {
            options.SchemaName = _name;
            options.AutoCreateSchema = autoCreateSchema;
            return options;
        }

        private MySqlDurableFlowOptions Configure(MySqlDurableFlowOptions options, bool autoCreateSchema)
        {
            options.TableName = _name;
            options.AutoCreateSchema = autoCreateSchema;
            return options;
        }

        /// <summary>Starts and stops a host whose flow store is this table, with what the application registers after the library.</summary>
        public async Task StartHostAsync(bool autoCreateSchema, string? connectionString = null, Action<IServiceCollection>? application = null)
        {
            connectionString ??= _connectionString;
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            var asyncResponse = builder.Services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();
            _ = _provider switch
            {
                "postgresql" => asyncResponse.WithPostgreSqlDurableFlows(options => Configure(options, autoCreateSchema).ConnectionString = connectionString),
                "sqlserver" => asyncResponse.WithSqlServerDurableFlows(options => Configure(options, autoCreateSchema).ConnectionString = connectionString),
                _ => asyncResponse.WithMySqlDurableFlows(options => Configure(options, autoCreateSchema).ConnectionString = connectionString)
            };
            application?.Invoke(builder.Services);
            using var host = builder.Build();
            await host.StartAsync();
            await host.StopAsync();
        }

        /// <summary>Runs a statement on a session of its own and leaves its transaction open until the result is disposed.</summary>
        public async Task<IAsyncDisposable> HoldAsync(string sql)
        {
            var connection = await OpenAsync();
            var transaction = await connection.BeginTransactionAsync();
            await using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
            return new OpenTransaction(connection, transaction);
        }

        /// <summary>The script docs/durable-flow-state-stores.md prints for this server, for this test's table.</summary>
        public string DocumentedScript()
        {
            var section = _provider switch
            {
                "postgresql" => "### PostgreSQL",
                "sqlserver" => "### SQL Server",
                _ => "### MySQL or MariaDB"
            };
            var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", "durable-flow-state-stores.md"));
            var table = text.IndexOf("CREATE TABLE ", text.IndexOf($"\n{section}\n", StringComparison.Ordinal), StringComparison.Ordinal);
            var start = text.LastIndexOf("```sql\n", table, StringComparison.Ordinal) + "```sql\n".Length;
            var script = text[start..text.IndexOf("```", start, StringComparison.Ordinal)];
            return _provider switch
            {
                "postgresql" => script.Replace("public.", $"{_name}.", StringComparison.Ordinal),
                "sqlserver" => script.Replace("dbo.", $"{_name}.", StringComparison.Ordinal),
                _ => script.Replace("asyncresponse_flow_state", TableName, StringComparison.Ordinal)
            };
        }

        /// <summary>Creates the schema the documented table goes into.</summary>
        public Task CreateSchemaAsync() => _provider switch
        {
            "postgresql" => ExecuteAsync($"CREATE SCHEMA \"{_name}\";"),
            "sqlserver" => ExecuteAsync($"CREATE SCHEMA [{_name}];"),
            _ => Task.CompletedTask
        };

        /// <summary>Creates a user that may read and write rows, and nothing else, and returns its connection string.</summary>
        public async Task<string> CreateDataUserAsync()
        {
            // For the throw-away container alone, and gone with the test.
            var password = $"Aa1!{Guid.NewGuid():N}";
            _hasDataUser = true;
            switch (_provider)
            {
                case "postgresql":
                    await ExecuteAsync(
                        $"""
                        CREATE ROLE "{_name}" LOGIN PASSWORD '{password}';
                        GRANT USAGE ON SCHEMA "{_name}" TO "{_name}";
                        GRANT SELECT, INSERT, UPDATE, DELETE ON {Table} TO "{_name}";
                        """);
                    return new NpgsqlConnectionStringBuilder(_connectionString) { Username = _name, Password = password, Pooling = false }.ConnectionString;

                case "sqlserver":
                    await ExecuteAsync(
                        $"""
                        CREATE LOGIN [{_name}] WITH PASSWORD = N'{password}';
                        CREATE USER [{_name}] FOR LOGIN [{_name}];
                        GRANT SELECT, INSERT, UPDATE, DELETE ON {Table} TO [{_name}];
                        """);
                    return new SqlConnectionStringBuilder(_connectionString) { UserID = _name, Password = password, Pooling = false }.ConnectionString;

                default:
                    await ExecuteAsync(
                        $"""
                        CREATE USER '{_name}'@'%' IDENTIFIED BY '{password}';
                        GRANT SELECT, INSERT, UPDATE, DELETE ON {Table} TO '{_name}'@'%';
                        """);
                    return new MySqlConnectionStringBuilder(_connectionString) { UserID = _name, Password = password, Pooling = false }.ConnectionString;
            }
        }

        public async Task<bool> TableExistsAsync() => _provider switch
        {
            "postgresql" => await CountAsync($"SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname = '{_name}'") > 0,
            "sqlserver" => await CountAsync($"SELECT COUNT(*) FROM sys.schemas WHERE name = N'{_name}'") > 0,
            _ => await CountAsync($"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{TableName}'") > 0
        };

        public async Task ExecuteAsync(string sql)
        {
            await using var connection = await OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }

        public async Task<int> CountAsync(string sql)
        {
            await using var connection = await OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            return Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        private async Task<DbConnection> OpenAsync()
        {
            DbConnection connection = _provider switch
            {
                "postgresql" => _dataSources[0].CreateConnection(),
                "sqlserver" => new SqlConnection(_connectionString),
                _ => new MySqlConnection(_connectionString)
            };
            await connection.OpenAsync();
            return connection;
        }

        public async ValueTask DisposeAsync()
        {
            switch (_provider)
            {
                case "postgresql":
                    await ExecuteAsync($"DROP TABLE IF EXISTS {Orders}; DROP SCHEMA IF EXISTS \"{_name}\" CASCADE;");
                    if (_hasDataUser)
                        await ExecuteAsync($"DROP ROLE IF EXISTS \"{_name}\";");
                    foreach (var dataSource in _dataSources)
                        await dataSource.DisposeAsync();
                    break;

                case "sqlserver":
                    await ExecuteAsync(
                        $"DROP TABLE IF EXISTS {Orders}; DROP TABLE IF EXISTS {Table}; IF SCHEMA_ID(N'{_name}') IS NOT NULL EXEC(N'DROP SCHEMA [{_name}]');");
                    // A login cannot be dropped until the server has let go of its last session.
                    if (_hasDataUser)
                        await EventuallyAsync(() => ExecuteAsync($"DROP USER IF EXISTS [{_name}]; IF SUSER_ID(N'{_name}') IS NOT NULL DROP LOGIN [{_name}];"));
                    break;

                default:
                    await ExecuteAsync($"DROP TABLE IF EXISTS {Orders}; DROP TABLE IF EXISTS {Table};");
                    if (_hasDataUser)
                        await ExecuteAsync($"DROP USER IF EXISTS '{_name}'@'%';");
                    break;
            }
        }
    }

    /// <summary>A hosted service of the application's that does its work ahead of every service's start.</summary>
    private sealed class ApplicationService(Func<Task> starting) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => starting();
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class OpenTransaction(DbConnection connection, DbTransaction transaction) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await transaction.RollbackAsync();
            await transaction.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    /// <summary>
    /// A database of its own, since only one that allows it has Snapshot isolation, with a pool of a
    /// single session: the store gets the one the application has used. It shares the application's pool
    /// because the string says itself what the store would add to it.
    /// </summary>
    private sealed class SnapshotDatabase : IAsyncDisposable
    {
        private readonly string _name = NewIdentifier("r69_level", 40);
        private readonly string _master;
        private readonly string _application;
        private readonly string _other;
        private ServiceProvider? _services;

        private SnapshotDatabase(string connectionString)
        {
            _master = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" }.ConnectionString;
            _application = new SqlConnectionStringBuilder(connectionString)
            {
                InitialCatalog = _name,
                MaxPoolSize = 1,
                PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock
            }.ConnectionString;
            _other = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = _name, Pooling = false }.ConnectionString;
        }

        public IFlowStateStore Store { get; private set; } = null!;

        public static async Task<SnapshotDatabase> CreateAsync(string connectionString, string kind)
        {
            var database = new SnapshotDatabase(connectionString);
            await ExecuteAsync(database._master, $"CREATE DATABASE [{database._name}];");
            await ExecuteAsync(database._master, $"ALTER DATABASE [{database._name}] SET ALLOW_SNAPSHOT_ISOLATION ON;");
            if (kind == "package")
            {
                database.Store = new SqlServerFlowStateStore(Options.Create(new SqlServerDurableFlowOptions
                {
                    ConnectionString = database._application,
                    PruneInterval = TimeSpan.FromHours(1)
                }));
                return database;
            }

            database._services = new ServiceCollection()
                .AddDbContextFactory<LedgerDbContext>(options => options.UseSqlServer(database._application))
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            await using (var context = await database._services.GetRequiredService<IDbContextFactory<LedgerDbContext>>().CreateDbContextAsync())
                await context.Database.EnsureCreatedAsync();
            database.Store = new EFCoreFlowStateStore<LedgerDbContext>(
                database._services.GetRequiredService<IServiceScopeFactory>(),
                Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) }));
            return database;
        }

        /// <summary>The application's own work on the shared pool: a transaction at that level, committed and returned.</summary>
        public async Task LeavePooledSessionAtAsync(IsolationLevel level)
        {
            await using var connection = new SqlConnection(_application);
            await connection.OpenAsync();
            await using var transaction = connection.BeginTransaction(level);
            await transaction.CommitAsync();
        }

        /// <summary>Runs a statement on another session and leaves its transaction open.</summary>
        public async Task<OpenWork> HoldAsync(string sql)
        {
            var connection = new SqlConnection(_other);
            await connection.OpenAsync();
            var transaction = connection.BeginTransaction();
            await using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            Assert.Equal(1, await command.ExecuteNonQueryAsync());
            return new OpenWork(connection, transaction, _master);
        }

        public static async Task ExecuteAsync(string connectionString, string sql)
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
            if (_services is not null)
                await _services.DisposeAsync();
            SqlConnection.ClearPool(new SqlConnection(_application));
            await ExecuteAsync(_master, $"ALTER DATABASE [{_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{_name}];");
        }
    }

    /// <summary>Another session's open transaction.</summary>
    private sealed class OpenWork(SqlConnection connection, SqlTransaction transaction, string master) : IAsyncDisposable
    {
        /// <summary>Returns once <paramref name="work"/> waits for this transaction, or has ended without it.</summary>
        public async Task WaitUntilItHoldsUpAsync(Task work)
            => Assert.True(
                await PollAsync(async () => work.IsCompleted || await IsWaitedForAsync(), static done => done, DefaultTimeout),
                "The store's statement neither ended nor met the open transaction.");

        private async Task<bool> IsWaitedForAsync()
        {
            await using var observer = new SqlConnection(master);
            await observer.OpenAsync();
            await using var command = observer.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id = @session;";
            command.Parameters.AddWithValue("@session", connection.ServerProcessId);
            return (int)(await command.ExecuteScalarAsync())! > 0;
        }

        public Task CommitAsync() => transaction.CommitAsync();

        public Task RollbackAsync() => transaction.RollbackAsync();

        public async ValueTask DisposeAsync()
        {
            await transaction.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    private sealed class LedgerDbContext(DbContextOptions<LedgerDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
    }

    private static string FindRepoRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }
}
