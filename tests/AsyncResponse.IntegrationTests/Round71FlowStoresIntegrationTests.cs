using System.Collections.Concurrent;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.DurableFlows.MySql;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MySqlConnector;
using System.Data;
using System.Reflection;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using FlowDatabase = AsyncResponse.IntegrationTests.Round69RelationalStoresIntegrationTests.FlowDatabase;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 71, the EF Core, MySQL, MongoDB and DynamoDB flow stores on real servers: the prune beside a locked run, settings
/// under which no ledger can be kept, the ordinary loss of a create, and ledgers over the server's own limit.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71FlowStoresIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    // --------------------------------------------------------------------------------- MySQL

    /// <summary>
    /// The DELETE names a thousand ids, for which the server prefers to read a small table as a whole. One live run that
    /// somebody has open must not stop it then, nor when there is no index on the expiry.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MySql_ThePrune_PassesByALiveRunThatSomebodyHasLocked(bool hasExpiryIndex)
    {
        await using var database = await FlowDatabase.CreateAsync("mysql", Fixture);
        var log = new WarningLog();
        var store = database.CreateStore(pruneInterval: TimeSpan.Zero, logs: log);
        Assert.True(await store.TryCreateAsync("first", CreateState("first"), Ttl));
        if (!hasExpiryIndex)
            await database.ExecuteAsync($"ALTER TABLE {database.Table} DROP INDEX `{database.TableName}_expires_idx`;");
        await InsertAsync("old", "- INTERVAL 1 HOUR");
        await InsertAsync("run", "+ INTERVAL 1 HOUR");
        await database.ExecuteAsync($"ANALYZE TABLE {database.Table};");

        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = 'run-500';"))
            Assert.True(await store.TryCreateAsync("new", CreateState("new"), Ttl).WaitAsync(HangGuard));

        Assert.Empty(log.Entries);
        Assert.Equal(0, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table} WHERE flow_id LIKE 'old-%'"));
        Assert.Equal(1002, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table}"));

        Task InsertAsync(string prefix, string expiry) => database.ExecuteAsync(
            $"INSERT INTO {database.Table} (flow_id, state_json, expires_at_utc, updated_at_utc, revision) VALUES " +
            string.Join(",", Enumerable.Range(0, 1000).Select(number => $"('{prefix}-{number}', '{{}}', UTC_TIMESTAMP(6) {expiry}, UTC_TIMESTAMP(6), 0)")) + ";");
    }

    /// <summary>
    /// A session that keeps its settings in the pool stands for a server that has them as its defaults. The host start asks
    /// such a one; the store's first operation opens a session of its own, which has the server's real settings.
    /// </summary>
    [Theory]
    [InlineData("SET SESSION autocommit = 0;", "", "autocommit")]
    [InlineData("SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES,STRICT_ALL_TABLES';", "", "Add No Backslash Escapes=true")]
    [InlineData("SET SESSION sql_mode = 'STRICT_ALL_TABLES';", "No Backslash Escapes=true;", "Remove No Backslash Escapes")]
    public async Task MySql_AServerOnWhichNoLedgerCanBeKept_FailsTheHostStart(string setting, string option, string advice)
    {
        await using var database = await FlowDatabase.CreateAsync("mysql", Fixture);
        await WithSessionAsync(database, setting, option, async connectionString =>
        {
            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartMySqlHostAsync(connectionString, database.TableName));

            Assert.Contains(advice, refusal.Message, StringComparison.Ordinal);
        });
    }

    /// <summary>Where server and connection string agree about the backslash, there is nothing to refuse.</summary>
    [Fact]
    public async Task MySql_NoBackslashEscapes_OnBothSides_DoesNotFailTheHostStart()
    {
        await using var database = await FlowDatabase.CreateAsync("mysql", Fixture);
        await WithSessionAsync(
            database,
            "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES,STRICT_ALL_TABLES';",
            "No Backslash Escapes=true;",
            connectionString => StartMySqlHostAsync(connectionString, database.TableName));
    }

    // ------------------------------------------------------------------------------- EF Core

    /// <summary>Whoever starts a flow and the job that executes it both create the ledger, so at every start one of them finds the other's.</summary>
    [Fact]
    public async Task EFCore_ACreateThatFindsALiveRun_LogsNoError()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("run", CreateState("run"), Ttl));
        var log = new WarningLog();
        await using var services = Services<LedgerContext>(database, log);

        Assert.False(await Store<LedgerContext>(services).TryCreateAsync("run", CreateState("run"), Ttl));

        Assert.DoesNotContain(log.Entries, static entry => entry.Level >= LogLevel.Error);
    }

    /// <summary>They may come at the same moment, and none sees the other's run when it looks. One of them wins, and the others are told so without an error.</summary>
    [Fact]
    public async Task EFCore_CreatorsThatMeet_HaveOneWinner_AndLogNoError()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        Assert.True(await database.CreateStore().TryCreateAsync("first", CreateState("first"), Ttl));
        var log = new WarningLog();
        await using var services = Services<LedgerContext>(database, log);
        var store = Store<LedgerContext>(services);

        for (var round = 0; round < 50; round++)
        {
            var flowId = $"run-{round}";
            var created = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(() => store.TryCreateAsync(flowId, CreateState(flowId), Ttl)))).WaitAsync(HangGuard);
            Assert.Single(created, static won => won);
        }

        Assert.DoesNotContain(log.Entries, static entry => entry.Level >= LogLevel.Error);
        Assert.Equal(51, await database.CountAsync($"SELECT COUNT(*) FROM {database.Table}"));
    }

    /// <summary>Somebody has one run open. That is no reason to keep another from being created, also not the one whose id sorts right before it.</summary>
    [Fact]
    public async Task EFCore_AnOpenEditOfOneRun_KeepsNoOtherFromBeingCreated()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        var package = database.CreateStore();
        foreach (var flowId in new[] { "a", "m" })
            Assert.True(await package.TryCreateAsync(flowId, CreateState(flowId), Ttl));
        await using var services = Services<LedgerContext>(database, new WarningLog());
        var store = Store<LedgerContext>(services);

        await using (await database.HoldAsync($"UPDATE {database.Table} SET updated_at_utc = updated_at_utc WHERE flow_id = N'm';"))
        {
            foreach (var flowId in new[] { "l", "n" })
                Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl).WaitAsync(TimeSpan.FromSeconds(20)), flowId);
        }
    }

    /// <summary>
    /// The store's INSERT for SQL Server by itself, on a table whose second unique key lets one fail behind the look. A session
    /// may be set to give up its transaction at every error (XACT_ABORT), and may be inside one.
    /// </summary>
    [Theory]
    [InlineData("OFF")]
    [InlineData("ON")]
    public async Task EFCore_TheInsertOnSqlServer_TakesADuplicateForANo_AndNoOtherError(string xactAbort)
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        await database.ExecuteAsync($"CREATE TABLE {database.Orders} (k nvarchar(400) NOT NULL PRIMARY KEY, u int NOT NULL UNIQUE);");
        var insert = ServerRules.Of("Microsoft.EntityFrameworkCore.SqlServer")!.InsertUnlessThereSql!(database.Orders, "k", [("k", "@v0"), ("u", "@v1")]);
        await using var connection = new SqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        await using (var session = new SqlCommand($"SET XACT_ABORT {xactAbort};", connection))
            await session.ExecuteNonQueryAsync();

        Assert.Equal(1, await InsertAsync("a", 1));
        Assert.Equal(0, await InsertAsync("a", 2));
        Assert.Equal(0, await InsertAsync("b", 1));
        Assert.Equal(515, (await Assert.ThrowsAsync<SqlException>(() => InsertAsync("b", null))).Number);

        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            Assert.Equal(1, await InsertAsync("c", 3, transaction));
            if (xactAbort == "OFF")
            {
                Assert.Equal(0, await InsertAsync("d", 1, transaction));
                await transaction.CommitAsync();
            }
            else
            {
                // The duplicate has doomed the transaction, and says so itself.
                var doomed = await Assert.ThrowsAsync<SqlException>(() => InsertAsync("d", 1, transaction));
                Assert.Contains(doomed.Errors.Cast<SqlError>(), static error => error.Number is 2627 or 2601);
            }
        }

        Assert.Equal(xactAbort == "OFF" ? 2 : 1, await database.CountAsync($"SELECT COUNT(*) FROM {database.Orders}"));

        async Task<int> InsertAsync(string key, int? unique, SqlTransaction? transaction = null)
        {
            await using var command = new SqlCommand(insert, connection, transaction);
            command.Parameters.Add("@v0", SqlDbType.NVarChar, 400).Value = key;
            command.Parameters.Add("@v1", SqlDbType.Int).Value = (object?)unique ?? DBNull.Value;
            return (int)(await command.ExecuteScalarAsync())!;
        }
    }

    /// <summary>A house rule keeps strings in one-byte columns. In one of those both ids would be a question mark, and so one run.</summary>
    [Fact]
    public async Task EFCore_AHouseRuleForOneByteStrings_KeepsFlowIdsApart()
    {
        await using var database = await FlowDatabase.CreateAsync("sqlserver", Fixture);
        await using var services = Services<OneByteStringsContext>(database, new WarningLog());
        await using (var scope = services.CreateAsyncScope())
        {
            var script = scope.ServiceProvider.GetRequiredService<OneByteStringsContext>().Database.GenerateCreateScript();
            foreach (var batch in script.Split("GO" + Environment.NewLine, StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
                await database.ExecuteAsync(batch);
        }

        var store = Store<OneByteStringsContext>(services);
        Assert.True(await store.TryCreateAsync("漢", CreateState("漢"), Ttl));
        Assert.True(await store.TryCreateAsync("字", CreateState("字"), Ttl));
        Assert.Equal("漢", (await store.LoadAsync("漢"))?.FlowId);
    }

    // ------------------------------------------------------------------ ledgers over the limit

    /// <summary>
    /// With the budget switched off MongoDB's own limit is what a response meets. It can never be stored, so the run ends
    /// instead of offering it again until the step's deadline.
    /// </summary>
    [Fact]
    public async Task Mongo_AResponseThatNoDocumentCanHold_EndsTheRun()
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        await WithMongoAsync(client, async databaseName =>
        {
            var remote = new Remote();
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Services.AddSingleton<IMongoClient>(client);
            builder.Services.AddSingleton(remote);
            builder.Services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryTransport()
                .WithMongoDbDurableFlows(options =>
                {
                    options.DatabaseName = databaseName;
                    options.MaxStateBytes = null;
                })
                .WithDurableFlow<AskFlow, int>();
            using var host = builder.Build();
            await host.StartAsync();
            var flows = host.Services.GetRequiredService<IDurableFlows>();

            var flowId = await flows.StartAsync<AskFlow, int>(17_000_000, "large");

            await EventuallyAsync(async () => Assert.Equal(FlowRunStatus.Failed, (await flows.GetStateAsync(flowId))?.Status));
            Assert.Equal(1, remote.Requests);
            await host.StopAsync();
        });
    }

    /// <summary>
    /// The driver sends a command of a few KB more than a document may have, so there is a gap in which the server alone
    /// refuses. The three writes that carry a ledger meet both limits.
    /// </summary>
    [Theory]
    [InlineData(16_780_000)]
    [InlineData(17_000_000)]
    public async Task Mongo_ALedgerOverTheServersLimit_IsRefusedByName(int bytes)
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        await WithMongoAsync(client, async databaseName =>
        {
            var database = client.GetDatabase(databaseName);
            using var store = new MongoDbFlowStateStore(database, Options.Create(new MongoDbDurableFlowOptions { CollectionName = "flows", MaxStateBytes = null }));
            var large = Large("absent", bytes);

            await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryCreateAsync("absent", large, Ttl));

            Assert.True(await store.TryCreateAsync("expired", CreateState("expired"), Ttl));
            await database.GetCollection<BsonDocument>("flows").UpdateOneAsync(
                new BsonDocument("_id", "expired"), new BsonDocument("$set", new BsonDocument("expires_at_utc", DateTime.UtcNow.AddMinutes(-1))));
            await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryCreateAsync("expired", Large("expired", bytes), Ttl));

            Assert.True(await store.TryCreateAsync("running", CreateState("running"), Ttl));
            large = Large("running", bytes);
            large.Revision = 1;
            var refusal = await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryUpdateAsync("running", large, expectedRevision: 0, Ttl));

            Assert.Equal(16 * 1024 * 1024, refusal.MaxStateBytes);
            Assert.Equal(0, (await store.LoadAsync("running"))!.Revision);
        });
    }

    /// <summary>DynamoDB calls this a validation error, one of many, and only its text tells it from the others.</summary>
    [Fact]
    public async Task DynamoDb_ALedgerOverTheServicesLimit_IsRefusedByName()
    {
        using var client = new AmazonDynamoDBClient(
            new BasicAWSCredentials("test", "test"),
            new AmazonDynamoDBConfig { ServiceURL = Fixture.LocalStackServiceUrl, AuthenticationRegion = "us-east-1" });
        var table = "AsyncResponseRound71" + Guid.NewGuid().ToString("N");
        try
        {
            using var store = new DynamoDbFlowStateStore(client, Options.Create(new DynamoDbDurableFlowOptions { TableName = table, MaxStateBytes = null }));

            await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryCreateAsync("absent", Large("absent", 420_000), Ttl));

            Assert.True(await store.TryCreateAsync("running", CreateState("running"), Ttl));
            var large = Large("running", 420_000);
            large.Revision = 1;
            var refusal = await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryUpdateAsync("running", large, expectedRevision: 0, Ttl));

            Assert.Equal(400 * 1024, refusal.MaxStateBytes);
            Assert.Equal(0, (await store.LoadAsync("running"))!.Revision);
        }
        finally
        {
            try
            {
                await client.DeleteTableAsync(table);
            }
            catch (ResourceNotFoundException)
            {
            }
        }
    }

    // ------------------------------------------------------------------------------- helpers

    private static FlowState Large(string flowId, int bytes)
    {
        var state = CreateState(flowId);
        state.InputJson = $"\"{new string('x', bytes)}\"";
        return state;
    }

    /// <summary>What a host start asks of the MySQL store, without its limit: a slow machine must not turn an answer into "could not ask".</summary>
    private static async Task StartMySqlHostAsync(string connectionString, string tableName)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithMySqlDurableFlows(options =>
        {
            options.ConnectionString = connectionString;
            options.TableName = tableName;
        });
        await using var host = services.BuildServiceProvider();
        typeof(MySqlFlowStateStore).GetProperty(nameof(MySqlFlowStateStore.StartupProbeTimeout), BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(host.GetRequiredService<IFlowStateStore>(), TimeSpan.FromMinutes(5));
        await host.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    private static async Task WithSessionAsync(FlowDatabase database, string setting, string option, Func<string, Task> test)
    {
        var connectionString =
            $"{database.ConnectionString.TrimEnd(';')};{option}ConnectionReset=false;MaximumPoolSize=1;Application Name={database.TableName}";
        try
        {
            await using (var session = new MySqlConnection(connectionString))
            {
                await session.OpenAsync();
                await using var command = session.CreateCommand();
                command.CommandText = setting;
                await command.ExecuteNonQueryAsync();
            }

            await test(connectionString);
        }
        finally
        {
            await MySqlConnection.ClearPoolAsync(new MySqlConnection(connectionString));
        }
    }

    private async Task WithMongoAsync(IMongoClient client, Func<string, Task> test)
    {
        await EventuallyAsync(async () => await (await client.ListDatabaseNamesAsync()).AnyAsync());
        var databaseName = NewIdentifier("df_mongo_r71", 63);
        try
        {
            await test(databaseName);
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    private static EFCoreFlowStateStore<TContext> Store<TContext>(ServiceProvider services) where TContext : DbContext
        => new(services.GetRequiredService<IServiceScopeFactory>(), Options.Create(new EFCoreDurableFlowOptions()));

    /// <summary>Contexts on the test's own schema, of which EF Core would otherwise keep the model of the first test.</summary>
    private static ServiceProvider Services<TContext>(FlowDatabase database, ILoggerFactory log) where TContext : DbContext
        => new ServiceCollection()
            .AddSingleton(database)
            .AddDbContext<TContext>(options => options.UseSqlServer(database.ConnectionString).UseLoggerFactory(log).EnableServiceProviderCaching(false))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

    private static void MapLedger(ModelBuilder modelBuilder, FlowDatabase database)
        => modelBuilder.ConfigureAsyncResponseDurableFlows(schema: database.Table.Split('.')[0].Trim('[', ']'), flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);

    private sealed class LedgerContext(DbContextOptions<LedgerContext> options, FlowDatabase database) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) => MapLedger(modelBuilder, database);
    }

    private sealed class OneByteStringsContext(DbContextOptions<OneByteStringsContext> options, FlowDatabase database) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder) => configurationBuilder.Properties<string>().AreUnicode(false);

        protected override void OnModelCreating(ModelBuilder modelBuilder) => MapLedger(modelBuilder, database);
    }

    public sealed class Remote
    {
        private int _requests;

        public int Requests => Volatile.Read(ref _requests);

        public void Ask() => Interlocked.Increment(ref _requests);
    }

    public sealed class LargeAnswer : IAsyncResponsePayload
    {
        public string Text { get; set; } = "";

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Asks a remote system once, whose answer has as many bytes as the input says.</summary>
    public sealed class AskFlow(Remote remote, IAsyncResponsePublisher publisher) : IDurableFlow<int>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, int input)
            => flow.AwaitStepAsync<LargeAnswer>("ask", async correlationId =>
            {
                remote.Ask();
                await publisher.SetResponse(new LargeAnswer { Text = new string('x', input) }, correlationId);
            });
    }

    /// <summary>What is logged at Warning and above.</summary>
    private sealed class WarningLog : ILoggerFactory, ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Text)> _entries = new();

        public IReadOnlyCollection<(LogLevel Level, string Text)> Entries => _entries;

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
                _entries.Enqueue((logLevel, formatter(state, exception)));
        }

        public void Dispose()
        {
        }
    }
}
