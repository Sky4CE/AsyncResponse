using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Reflection;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using FlowDatabase = AsyncResponse.IntegrationTests.Round69RelationalStoresIntegrationTests.FlowDatabase;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The relational flow stores on real servers that are not what they expect: a database that takes no writes, a table
/// without its expiry index, a trigger, a raised isolation level, a locked row, a large ledger.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70RelationalStoresIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    // -------------------------------------------------------------- a server that takes no writes

    /// <summary>
    /// What a role's sessions are when they start is all that makes this server a standby for the store: they take no
    /// writes. The pool is filled with such sessions, and then the setting goes, as an address moves to the new primary.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ASessionThatTakesNoWrites_IsNoSourceOfANo_AndIsReplaced()
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("there", CreateState("there"), Ttl));
        var user = new NpgsqlConnectionStringBuilder(await database.CreateDataUserAsync()) { Pooling = true };
        await database.ExecuteAsync($"ALTER ROLE \"{user.Username}\" SET default_transaction_read_only = on;");
        var store = database.CreateStore(connectionString: user.ConnectionString);

        await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.LoadAsync("missing"));
        Assert.NotNull(await store.LoadAsync("there"));
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.LoadCurrentAsync("there"));
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.ObserveLeaseAsync("there"));

        // The first refusal has emptied the pool, which is not done again so soon: the store is a new one here.
        store = database.CreateStore(connectionString: user.ConnectionString);
        Assert.NotNull(await store.LoadAsync("there"));
        await database.ExecuteAsync($"ALTER ROLE \"{user.Username}\" RESET default_transaction_read_only;");
        var refused = await Assert.ThrowsAsync<PostgresException>(() => store.TryAcquireLeaseAsync("there", "owner", Lease));
        Assert.Equal(PostgresErrorCodes.ReadOnlySqlTransaction, refused.SqlState);
        Assert.True(await store.TryAcquireLeaseAsync("there", "owner", Lease));
        Assert.Null(await store.LoadAsync("missing"));
    }

    /// <summary>
    /// A read-only database reports itself as a readable secondary does. Whether SQL Server refuses a write that comes
    /// to no row is not for the store to rely on: it must not take one for "no" either way.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_AReadOnlyDatabase_IsNoSourceOfANo(string kind)
    {
        await using var database = await OwnDatabase.CreateAsync(Fixture.SqlServerConnectionString, kind);
        Assert.True(await database.Store.TryCreateAsync("there", CreateState("there"), Ttl));
        Assert.True(await database.Store.TryAcquireLeaseAsync("there", "owner", Lease));
        await database.SetAsync("READ_ONLY");

        await Assert.ThrowsAsync<ReadOnlyServerException>(() => database.Store.LoadAsync("missing"));
        Assert.NotNull(await database.Store.LoadAsync("there"));
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => database.Store.LoadCurrentAsync("there"));
        await Assert.ThrowsAsync<ReadOnlyServerException>(() => database.Store.ObserveLeaseAsync("there"));
        foreach (var write in (Func<Task>[])
                 [
                     () => database.Store.TryRenewLeaseAsync("there", "owner", Lease),
                     () => database.Store.TryRenewLeaseAsync("missing", "owner", Lease),
                     () => database.Store.TryAcquireLeaseAsync("missing", "owner", Lease),
                     () => database.Store.TryUpdateAsync("missing", Advanced("missing"), 0, Ttl, "owner"),
                     () => database.Store.TryDeleteAsync("missing"),
                     () => database.Store.TryCreateAsync("new", CreateState("new"), Ttl),
                     () => database.Store.TryCreateAsync("there", CreateState("there"), Ttl)
                 ])
        {
            Assert.NotNull(await Record.ExceptionAsync(write));
        }

        await database.SetAsync("READ_WRITE");
        Assert.True(await EventuallySucceedsAsync(() => database.Store.TryRenewLeaseAsync("there", "owner", Lease)));
        Assert.Null(await database.Store.LoadAsync("missing"));
    }

    /// <summary>The server is the whole batch's, so it is a replica for a moment only, and only for a user who has no right to write there all the same.</summary>
    [Fact]
    public async Task MySql_AServerThatIsReadOnly_IsNoSourceOfANo()
    {
        await using var database = await FlowDatabase.CreateAsync("mysql", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("there", CreateState("there"), Ttl));
        var user = new MySqlConnectionStringBuilder(await database.CreateDataUserAsync()) { Pooling = true }.ConnectionString;
        var store = database.CreateStore(connectionString: user);
        Assert.Null(await store.LoadAsync("missing"));

        await database.ExecuteAsync("SET GLOBAL read_only = ON;");
        try
        {
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.LoadAsync("missing"));
            Assert.NotNull(await store.LoadAsync("there"));
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.LoadCurrentAsync("there"));
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.ObserveLeaseAsync("there"));
            Assert.Equal(1290, (await Assert.ThrowsAsync<MySqlException>(() => store.TryAcquireLeaseAsync("missing", "owner", Lease))).Number);
        }
        finally
        {
            await database.ExecuteAsync("SET GLOBAL read_only = OFF;");
        }

        Assert.True(await store.TryAcquireLeaseAsync("there", "owner", Lease));
        Assert.Null(await store.LoadAsync("missing"));
        MySqlConnection.ClearPool(new MySqlConnection(user));
    }

    // ------------------------------------------------------------------------ the expiry index

    /// <summary>The table of the page without its last line, and a user who may read and write rows and nothing else, with the options left as they are.</summary>
    [Theory]
    [InlineData("postgresql")]
    [InlineData("sqlserver")]
    public async Task ATableWithoutItsExpiryIndex_ServesAUserWithDataRightsOnly(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await CreateTableAsync(database, index: null);
        using var logs = new Warnings();
        var store = database.CreateStore(connectionString: await database.CreateDataUserAsync(), pruneInterval: TimeSpan.Zero, logs: logs);

        await AssertServesAsync(store);
        await AssertServesAsync(store);

        Assert.Contains("asyncresponse_flow_state_expires_idx", Assert.Single(logs.Messages), StringComparison.Ordinal);
        Assert.Equal(0, await CountExpiryIndexesAsync(database, provider));
    }

    /// <summary>
    /// Somebody has a row of the table open, for as long as they like. The build waits for its lock for five seconds and
    /// is given up; a later prune finds the table free, and builds the index once.
    /// </summary>
    [Theory]
    [InlineData("postgresql")]
    [InlineData("sqlserver")]
    public async Task AMissingExpiryIndexOnABusyTable_IsBuiltByALaterPrune(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await CreateTableAsync(database, index: null);
        using var logs = new Warnings();
        var store = database.CreateStore(pruneInterval: TimeSpan.Zero, logs: logs);
        var clock = new ManualClock();
        store.GetType().GetProperty("Clock", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, clock);
        await database.ExecuteAsync(InsertSql(database, provider, "edited", expired: false));

        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = 'edited';"))
        {
            Assert.True(await store.TryCreateAsync("one", CreateState("one"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.True(await store.TryCreateAsync("two", CreateState("two"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));
        }

        Assert.Single(logs.Messages);
        Assert.Equal(0, await CountExpiryIndexesAsync(database, provider));

        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.True(await store.TryCreateAsync("three", CreateState("three"), Ttl));
        Assert.True(await store.TryCreateAsync("four", CreateState("four"), Ttl));
        Assert.Equal(1, await CountExpiryIndexesAsync(database, provider));
        Assert.Single(logs.Messages);
    }

    [Theory]
    [InlineData("postgresql")]
    [InlineData("sqlserver")]
    public async Task AnExpiryIndexUnderAnotherName_IsNotBuiltASecondTime(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        await CreateTableAsync(database, index: "IX_flows_expiry");
        using var logs = new Warnings();
        var store = database.CreateStore(pruneInterval: TimeSpan.Zero, logs: logs);

        await AssertServesAsync(store);

        Assert.Empty(logs.Messages);
        Assert.Equal(1, await CountExpiryIndexesAsync(database, provider));
    }

    // ------------------------------------------------------------------ a trigger on the table

    /// <summary>SqlClient adds the rows the trigger writes to those of the statement: with that count, a lease somebody holds read as granted.</summary>
    [Fact]
    public async Task SqlServer_ATriggerOnTheTable_DoesNotDecideWhoHoldsTheLease()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        await database.ExecuteAsync($"CREATE TABLE {database.Orders} (id int IDENTITY NOT NULL PRIMARY KEY, changed_at datetime2 NOT NULL);");
        await database.ExecuteAsync(
            $"""
            EXEC(N'CREATE TRIGGER {database.Table.Replace("[asyncresponse_flow_state]", "[audit]", StringComparison.Ordinal)} ON {database.Table} AFTER INSERT, UPDATE, DELETE AS
            BEGIN
                INSERT INTO dbo.{database.Orders} (changed_at) VALUES (SYSUTCDATETIME());
                SELECT COUNT(*) AS changes FROM dbo.{database.Orders};
            END');
            """);

        Assert.True(await store.TryAcquireLeaseAsync("run", "first", Lease));
        Assert.False(await store.TryAcquireLeaseAsync("run", "second", Lease));
        Assert.False(await store.TryRenewLeaseAsync("run", "second", Lease));
        Assert.False(await store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "second"));
        Assert.False(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "first"));
        Assert.False(await store.TryDeleteAsync("missing"));
        Assert.True(await store.TryDeleteAsync("run"));
    }

    // -------------------------------------------------------------------- an encrypted ledger

    /// <summary>SqlClient refuses to read a column that it has to decrypt as a stream. The host would start, and every load would fail.</summary>
    [Fact]
    public async Task SqlServer_ALedgerColumnInAlwaysEncrypted_IsRead()
    {
        SqlConnection.RegisterColumnEncryptionKeyStoreProviders(new Dictionary<string, SqlColumnEncryptionKeyStoreProvider> { ["TEST"] = new TestKeys() });
        await using var database = await OwnDatabase.CreateAsync(Fixture.SqlServerConnectionString, "package");
        await using (var connection = new SqlConnection(database.ConnectionString))
        {
            await connection.OpenAsync();
            foreach (var sql in (string[])
                     [
                         "CREATE COLUMN MASTER KEY master_key WITH (KEY_STORE_PROVIDER_NAME = N'TEST', KEY_PATH = N'any');",
                         "CREATE COLUMN ENCRYPTION KEY column_key WITH VALUES (COLUMN_MASTER_KEY = master_key, ALGORITHM = 'RSA_OAEP', ENCRYPTED_VALUE = 0x01);",
                         """
                         CREATE TABLE dbo.asyncresponse_flow_state (
                             flow_id nvarchar(400) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
                             state_json nvarchar(max) ENCRYPTED WITH
                                 (COLUMN_ENCRYPTION_KEY = column_key, ENCRYPTION_TYPE = RANDOMIZED, ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256') NOT NULL,
                             expires_at_utc datetime2 NOT NULL,
                             updated_at_utc datetime2 NOT NULL,
                             revision bigint NOT NULL DEFAULT 0,
                             lease_id nvarchar(64) NULL,
                             lease_expires_at_utc datetime2 NULL,
                             INDEX asyncresponse_flow_state_expires_idx (expires_at_utc));
                         """
                     ])
            {
                await using var command = new SqlCommand(sql, connection);
                await command.ExecuteNonQueryAsync();
            }
        }

        var store = new SqlServerFlowStateStore(Options.Create(new SqlServerDurableFlowOptions
        {
            ConnectionString = database.ConnectionString + ";Column Encryption Setting=Enabled",
            AutoCreateSchema = false
        }));
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));
        Assert.Equal(CreateState("run").InputJson, (await store.LoadAsync("run"))!.InputJson);
        Assert.True(await store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "owner"));
        Assert.Equal(Advanced("run").Revision, (await store.LoadAsync("run"))!.Revision);

        await using var reader = new SqlConnection(database.ConnectionString);
        await reader.OpenAsync();
        await using var read = new SqlCommand("SELECT state_json FROM dbo.asyncresponse_flow_state;", reader);
        Assert.IsType<byte[]>(await read.ExecuteScalarAsync()); // ciphertext, or the test shows nothing
    }

    private sealed class TestKeys : SqlColumnEncryptionKeyStoreProvider
    {
        public override byte[] DecryptColumnEncryptionKey(string? masterKeyPath, string? encryptionAlgorithm, byte[]? encryptedColumnEncryptionKey) => new byte[32];

        public override byte[] EncryptColumnEncryptionKey(string? masterKeyPath, string? encryptionAlgorithm, byte[]? columnEncryptionKey) => [1];
    }

    // ------------------------------------------------------------ a raised isolation level

    /// <summary>
    /// The checkpoint waits for the renewal's lock. Above READ COMMITTED it is refused when the renewal has committed
    /// (40001), and the server has rolled it back: it may simply be sent again.
    /// </summary>
    [Theory]
    [InlineData("repeatable read")]
    [InlineData("serializable")]
    public async Task PostgreSql_ACheckpointThatMeetsTheRunsOwnRenewal_Survives_AboveReadCommitted(string level)
    {
        await using var database = await FlowDatabase.CreateAsync("postgresql", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("run", CreateState("run"), Ttl));
        var user = await database.CreateDataUserAsync();
        await database.ExecuteAsync($"ALTER ROLE \"{new NpgsqlConnectionStringBuilder(user).Username}\" SET default_transaction_isolation = '{level}';");
        var store = database.CreateStore(connectionString: user);
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));

        Task<bool> checkpoint;
        await using (var renewal = new NpgsqlConnection(database.ConnectionString))
        {
            await renewal.OpenAsync();
            await using var transaction = await renewal.BeginTransactionAsync();
            await using var renew = renewal.CreateCommand();
            renew.Transaction = transaction;
            renew.CommandText = $"UPDATE {database.Table} SET lease_expires_at_utc = now() + interval '1 minute' WHERE flow_id = 'run';";
            await renew.ExecuteNonQueryAsync();

            checkpoint = store.TryUpdateAsync("run", Advanced("run"), 0, Ttl, "owner");
            await EventuallyAsync(async () => Assert.True(
                checkpoint.IsCompleted || await database.CountAsync("SELECT COUNT(*) FROM pg_locks WHERE NOT granted;") > 0));
            await transaction.CommitAsync();
        }

        Assert.True(await checkpoint);
        Assert.Equal(1, (await store.LoadAsync("run"))?.Revision);
    }

    // ----------------------------------------------------------------- a space at the end of an id

    [Theory]
    [InlineData("sqlserver")]
    [InlineData("mysql")]
    public async Task AnIdWithASpaceAtItsEnd_DoesNotReachTheRunWithoutIt(string provider)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        var store = database.CreateStore();
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));

        Assert.Null(await store.LoadAsync("run "));
        Assert.False(await store.TryAcquireLeaseAsync("run ", "owner", Lease));
        Assert.False(await store.TryDeleteAsync("run "));

        Assert.NotNull(await store.LoadAsync("run"));
        Assert.Null((await store.ObserveLeaseAsync("run"))!.LeaseId);
    }

    // ---------------------------------------------------------------------- a locked row

    /// <summary>The prune rides on a create. A row that somebody has open stays for the next time, and the others go.</summary>
    [Theory]
    [InlineData("postgresql", "package")]
    [InlineData("sqlserver", "package")]
    [InlineData("sqlserver", "efcore")]
    [InlineData("mysql", "package")]
    public async Task ThePrune_LeavesALockedRow_AndTakesTheOthers(string provider, string kind)
    {
        await using var database = await FlowDatabase.CreateAsync(provider, Fixture);
        var package = database.CreateStore(pruneInterval: TimeSpan.Zero);
        Assert.True(await package.TryCreateAsync("live", CreateState("live"), Ttl));
        foreach (var flowId in new[] { "locked", "expired-1", "it's expired" })
            await database.ExecuteAsync(InsertSql(database, provider, flowId, expired: true));

        await using var services = kind == "efcore" ? Services(database) : null;
        var store = services is null
            ? package
            : new EFCoreFlowStateStore<SharedTableDbContext>(
                services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero }));

        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = 'locked';"))
            Assert.True(await store.TryCreateAsync("new", CreateState("new"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));

        Assert.Equal(3, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table}"));
        Assert.Equal(1, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table} WHERE flow_id = 'locked'"));

        Assert.True(await store.TryCreateAsync("next", CreateState("next"), Ttl));
        Assert.Equal(0, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table} WHERE flow_id = 'locked'"));
    }

    /// <summary>
    /// The same where readers get row versions, the default on Azure SQL. A statement can be refused there for the hints it
    /// carries, and a prune only logs that: expired runs would pile up.
    /// </summary>
    [Theory]
    [InlineData("package")]
    [InlineData("efcore")]
    public async Task SqlServer_ThePrune_LeavesALockedRowAndTakesTheOthers_WhereReadersGetRowVersions(string kind)
    {
        await using var database = await OwnDatabase.CreateAsync(Fixture.SqlServerConnectionString, kind, pruneInterval: TimeSpan.Zero);
        Assert.True(await database.Store.TryCreateAsync("live", CreateState("live"), Ttl));
        await database.SetAsync("READ_COMMITTED_SNAPSHOT ON");
        await using var connection = new SqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        foreach (var flowId in new[] { "locked", "expired-1", "expired-2" })
        {
            await ScalarAsync(
                "INSERT INTO asyncresponse_flow_state (flow_id, state_json, expires_at_utc, updated_at_utc, revision) " +
                $"VALUES (N'{flowId}', N'{{}}', DATEADD(HOUR, -1, SYSUTCDATETIME()), SYSUTCDATETIME(), 0);");
        }

        await using (var open = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            await ScalarAsync("UPDATE asyncresponse_flow_state SET updated_at_utc = updated_at_utc WHERE flow_id = N'locked';", open);
            Assert.True(await database.Store.TryCreateAsync("new", CreateState("new"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));
        }

        Assert.Equal("live,locked,new", await ScalarAsync(Rows));
        Assert.True(await database.Store.TryCreateAsync("next", CreateState("next"), Ttl));
        Assert.Equal("live,new,next", await ScalarAsync(Rows));

        async Task<object?> ScalarAsync(string sql, SqlTransaction? transaction = null)
        {
            await using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            return await command.ExecuteScalarAsync();
        }
    }

    private const string Rows = "SELECT STRING_AGG(flow_id, N',') WITHIN GROUP (ORDER BY flow_id) FROM asyncresponse_flow_state;";

    // ------------------------------------------------------------------------ a large ledger

    /// <summary>
    /// Asked for as one value, 16 MB of a ledger took SqlClient about ten seconds, and four times that at twice the
    /// size. What the time is measured by is the same query read as a stream, on the same server.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALargeLedger_IsLoadedInAboutTheTimeItTakesToArrive()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var store = database.CreateStore();
        var state = CreateState("large");
        state.InputJson = $"\"{new string('x', 16 * 1024 * 1024)}\"";
        Assert.True(await store.TryCreateAsync("large", state, Ttl));
        Assert.NotNull(await store.LoadAsync("large"));

        var arrives = await MeasureAsync(async () =>
        {
            await using var connection = new SqlConnection(database.ConnectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"SELECT state_json FROM {database.Table} WHERE flow_id = 'large';";
            await using var reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess);
            Assert.True(await reader.ReadAsync());
            using var text = reader.GetTextReader(0);
            var buffer = new char[8 * 1024];
            while (await text.ReadAsync(buffer, 0, buffer.Length) > 0)
            {
            }
        });
        FlowState? loaded = null;
        var loads = await MeasureAsync(async () => loaded = await store.LoadAsync("large"));

        Assert.Equal(state.InputJson, loaded?.InputJson);
        Assert.True(loads < arrives * 10 + TimeSpan.FromSeconds(2), $"The load took {loads.TotalSeconds:0.0} s for what arrives in {arrives.TotalSeconds:0.0} s.");
    }

    // ------------------------------------------------------------------------------- helpers

    private static async Task<TimeSpan> MeasureAsync(Func<Task> work)
    {
        var watch = Stopwatch.StartNew();
        await work();
        return watch.Elapsed;
    }

    /// <summary>The run a step on: what its first checkpoint writes.</summary>
    private static FlowState Advanced(string flowId)
    {
        var state = CreateState(flowId);
        state.Revision = 1;
        return state;
    }

    private static async Task AssertServesAsync(IFlowStateStore store)
    {
        var flowId = $"flow-{Guid.NewGuid():N}";
        Assert.Null(await store.LoadAsync(flowId));
        Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync(flowId, "owner", Lease));
        Assert.True(await store.TryUpdateAsync(flowId, Advanced(flowId), 0, Ttl, "owner"));
        Assert.Equal(1, (await store.LoadAsync(flowId))?.Revision);
        Assert.True(await store.TryDeleteAsync(flowId));
    }

    /// <summary>A write that fails while the server lets go of the sessions it has ended.</summary>
    private static async Task<bool> EventuallySucceedsAsync(Func<Task<bool>> write)
        => await PollAsync(
            async () =>
            {
                try
                {
                    return await write();
                }
                catch (Exception)
                {
                    return false;
                }
            },
            static succeeded => succeeded,
            DefaultTimeout);

    /// <summary>The documented table, with the index under the given name or without one.</summary>
    private static async Task CreateTableAsync(FlowDatabase database, string? index)
    {
        var script = database.DocumentedScript();
        var start = script.IndexOf("CREATE INDEX ", StringComparison.Ordinal);
        await database.CreateSchemaAsync();
        await database.ExecuteAsync(script[..start]);
        if (index is not null)
            await database.ExecuteAsync(script[start..].Replace("asyncresponse_flow_state_expires_idx", index, StringComparison.Ordinal));
    }

    private static Task<int> CountExpiryIndexesAsync(FlowDatabase database, string provider) => provider == "postgresql"
        ? database.CountAsync(
            $"SELECT COUNT(*) FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] WHERE i.indrelid = '{database.Table}'::regclass AND a.attname = 'expires_at_utc'")
        : database.CountAsync(
            $"""
            SELECT COUNT(*) FROM sys.index_columns ic JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE ic.object_id = OBJECT_ID(N'{database.Table}') AND ic.key_ordinal = 1 AND c.name = N'expires_at_utc'
            """);

    private static string InsertSql(FlowDatabase database, string provider, string flowId, bool expired)
    {
        var (now, hour) = provider switch
        {
            "postgresql" => ("now()", expired ? "now() - interval '1 hour'" : "now() + interval '1 hour'"),
            "sqlserver" => ("SYSUTCDATETIME()", $"DATEADD(HOUR, {(expired ? -1 : 1)}, SYSUTCDATETIME())"),
            _ => ("UTC_TIMESTAMP(6)", $"UTC_TIMESTAMP(6) + INTERVAL {(expired ? -1 : 1)} HOUR")
        };
        return $"INSERT INTO {database.Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision) VALUES ('{flowId.Replace("'", "''", StringComparison.Ordinal)}', '{"{}"}', {hour}, {now}, 0);";
    }

    /// <summary>The EF Core store's services, on the table the SQL Server store has created.</summary>
    private static ServiceProvider Services(FlowDatabase database)
        => new ServiceCollection()
            .AddDbContextFactory<SharedTableDbContext>(options => options
                .UseSqlServer(new SqlConnectionStringBuilder(database.ConnectionString) { ApplicationName = database.Table.Split('.')[0].Trim('[', ']') }.ConnectionString)
                .EnableServiceProviderCaching(false))
            .AddSingleton(database)
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

    private sealed class SharedTableDbContext(DbContextOptions<SharedTableDbContext> options, FlowDatabase database) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(schema: database.Table.Split('.')[0].Trim('[', ']'), flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
    }

    private sealed class LedgerDbContext(DbContextOptions<LedgerDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
    }

    /// <summary>A database of the test's own: being read-only, or giving readers row versions, is a property of the database.</summary>
    private sealed class OwnDatabase : IAsyncDisposable
    {
        private readonly string _name = NewIdentifier("r70_ro", 40);
        private readonly string _master;
        private readonly string _application;
        private ServiceProvider? _services;

        private OwnDatabase(string connectionString)
        {
            _master = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" }.ConnectionString;
            _application = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = _name }.ConnectionString;
        }

        public IFlowStateStore Store { get; private set; } = null!;

        public string ConnectionString => _application;

        public static async Task<OwnDatabase> CreateAsync(string connectionString, string kind, TimeSpan? pruneInterval = null)
        {
            var interval = pruneInterval ?? TimeSpan.FromHours(1);
            var database = new OwnDatabase(connectionString);
            await ExecuteAsync(database._master, $"CREATE DATABASE [{database._name}];");
            if (kind == "package")
            {
                database.Store = new SqlServerFlowStateStore(Options.Create(new SqlServerDurableFlowOptions
                {
                    ConnectionString = database._application,
                    PruneInterval = interval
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
                Options.Create(new EFCoreDurableFlowOptions { PruneInterval = interval }));
            return database;
        }

        /// <summary>Changes the database's state, for which the server ends every session on it.</summary>
        public async Task SetAsync(string state)
        {
            await ExecuteAsync(_master, $"ALTER DATABASE [{_name}] SET {state} WITH ROLLBACK IMMEDIATE;");
            SqlConnection.ClearPool(new SqlConnection(_application));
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
            if (_services is not null)
                await _services.DisposeAsync();
            SqlConnection.ClearPool(new SqlConnection(_application));
            await ExecuteAsync(_master, $"ALTER DATABASE [{_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{_name}];");
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private long _ticks = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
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
                _messages.Enqueue(formatter(state, exception));
        }

        public void Dispose()
        {
        }
    }
}
