using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using System.Transactions;
using AsyncResponse.DurableFlows.EFCore;
using AsyncResponse.DurableFlows.MySql;
using AsyncResponse.DurableFlows.Oracle;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.DurableFlows.Sqlite;
using AsyncResponse.DurableFlows.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using Oracle.ManagedDataAccess.Client;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the relational durable-flow stores: their work stays out of the caller's transaction and
/// runs at READ COMMITTED whatever the pool hands out, a table or mapping they would refuse later
/// refuses the host start, and one failed first connection answers everybody who waited for it. What
/// only a real server can show is in <c>Round69RelationalStoresIntegrationTests</c> and
/// <c>Round69OracleStoreIntegrationTests</c>.
/// </summary>
public sealed class Round69RelationalStoresTests
{
    private const string Pin = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    // --------------------------------------------------------------- the caller's transaction

    public static TheoryData<Type> StoreAssemblies => DurableFlowStoreSharedTests.ProviderOptionTypes;

    /// <summary>
    /// A client enlists in the ambient transaction while a connection opens, some of them after an
    /// await. Neither may see it, in any kind of scope, and the caller must still have it afterwards:
    /// its own next statement belongs to that transaction.
    /// </summary>
    [Theory]
    [MemberData(nameof(StoreAssemblies))]
    public async Task AStoresConnection_OpensOutsideTheCallersTransaction_InEveryKindOfScope(Type providerOptionsType)
    {
        var open = providerOptionsType.Assembly
            .GetType("AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared", throwOnError: true)!
            .GetMethod("OpenConnectionAsync", BindingFlags.Public | BindingFlags.Static)!
            .MakeGenericMethod(typeof(ScopeRecordingConnection));
        Task<ScopeRecordingConnection> OpenAsync() => (Task<ScopeRecordingConnection>)open.Invoke(null, ["any", CancellationToken.None])!;

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var callers = Transaction.Current;
            AssertStayedOut(await OpenAsync());
            Assert.Equal(callers, Transaction.Current);
            scope.Complete();
        }

        InAScopeOfThisThread(callers =>
        {
            var opening = OpenAsync();
            Assert.Equal(callers, Transaction.Current);
            AssertStayedOut(opening.GetAwaiter().GetResult());
        });

        // Complete, but not disposed yet: reading Transaction.Current throws in this state.
        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            scope.Complete();
            AssertStayedOut(await OpenAsync());
        }

        static void AssertStayedOut(ScopeRecordingConnection connection)
        {
            Assert.Equal(ConnectionState.Open, connection.State);
            Assert.Null(connection.WhenOpening);
            Assert.Null(connection.AfterAnAwait);
        }
    }

    /// <summary>
    /// The process's first flow call inside a scope, on an empty database and on a finished one. Npgsql
    /// refuses to begin the store's own transaction on a connection that has joined the caller's, so
    /// before, a host that made its flow calls only inside scopes never got past this.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_TheFirstFlowCallInsideACallersScope_CanUseTheStore(bool tableExists)
    {
        await using var server = new PgServer();
        var table = new PgTable { Exists = tableExists, HasIndex = tableExists };
        server.Respond = table.AnswerAsync;
        var ambient = new ConcurrentQueue<Transaction?>();
        await using var dataSource = RecordingDataSource(server, ambient);
        using var store = PostgreSqlStore(dataSource);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            Assert.Null(await store.LoadAsync("flow"));
            scope.Complete();
        }

        Assert.True(table.Exists);
        Assert.NotEmpty(ambient);
        Assert.All(ambient, Assert.Null);
    }

    /// <summary>
    /// Every operation, not only the first one: a create that loses its race inside the caller's
    /// Serializable transaction makes PostgreSQL turn the caller's COMMIT into a rollback nobody reports.
    /// </summary>
    [Fact]
    public async Task PostgreSql_NoOperation_JoinsTheCallersTransaction()
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        var ambient = new ConcurrentQueue<Transaction?>();
        await using var dataSource = RecordingDataSource(server, ambient);
        using var store = PostgreSqlStore(dataSource, options => options.PruneInterval = TimeSpan.Zero);
        SetField(store, "_created", true);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await RunEveryOperationAsync(store);
            scope.Complete();
        }

        Assert.All(ambient, Assert.Null);
        // Pooling is off: every operation opened a connection of its own, and the create one more for its prune and for the look at the expiry index before that.
        Assert.Equal(10, ambient.Count);
    }

    /// <summary>
    /// EF Core looks at the ambient transaction by itself, at every command. SQLite's provider refuses to
    /// run inside one, so before, a flow could not even be started there.
    /// </summary>
    [Fact]
    public async Task EFCore_InsideACallersScope_KeepsItsLedgerOutOfIt()
    {
        await using var database = new TempEfDatabase();
        await database.CreateSchemaAsync();
        await using var provider = database.BuildProvider();
        var store = EfStore<TestFlowDbContext>(provider, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var callers = Transaction.Current;
            Assert.True(await store.TryCreateAsync("async", State("async"), Ttl));
            await RunEveryOperationAsync(store);
            Assert.Equal(callers, Transaction.Current);
            // No Complete(): the caller rolls back.
        }

        InAScopeOfThisThread(callers =>
        {
            Assert.True(store.TryCreateAsync("sync", State("sync"), Ttl).GetAwaiter().GetResult());
            RunEveryOperationAsync(store).GetAwaiter().GetResult();
            Assert.Equal(callers, Transaction.Current);
        });

        Assert.NotNull(await store.LoadAsync("async"));
        Assert.NotNull(await store.LoadAsync("sync"));
    }

    // --------------------------------------------------------- SQL Server: the isolation level

    /// <summary>
    /// A pooled session keeps the isolation level its last user set. A checkpoint at SNAPSHOT fails with
    /// error 3960 when it meets the run's own lease renewal, and at READ UNCOMMITTED a load can answer
    /// with a checkpoint that never commits, so reads are pinned like writes.
    /// </summary>
    [Fact]
    public async Task SqlServer_EveryStatement_RunsAtReadCommitted_WhateverThePoolHandedOut()
    {
        await using var server = new TdsServer { Respond = AnswerSqlServer };
        var store = SqlServerStore(server, options =>
        {
            options.PruneInterval = TimeSpan.Zero;
            options.AutoCreateSchema = false; // The look at the expiry index sets the level for its session instead.
        });
        SetField(store, "_created", true);

        await RunEveryOperationAsync(store);

        Assert.Equal(9, server.Statements.Count);
        Assert.All(server.Statements, statement => Assert.Contains(Pin, statement.Sql, StringComparison.Ordinal));
    }

    /// <summary>
    /// The EF Core store shares the application's pool, so on SQL Server it has the same problem. It
    /// writes no SQL of its own: the level is set on the connection first, which then stays open for the
    /// operation's statements.
    /// </summary>
    [Fact]
    public async Task EFCore_OnSqlServer_SetsReadCommittedBeforeEveryOperation()
    {
        var sent = new SentCommands();
        await using var provider = InterceptedSqlServer(sent);
        IFlowStateStore store = EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        foreach (var operation in EveryOperation(store))
        {
            sent.Commands.Clear();
            await operation();
            Assert.Equal(Pin, sent.Commands.First());
            Assert.True(sent.Commands.Count >= 2, string.Join(" | ", sent.Commands));
        }
    }

    [Fact]
    public async Task EFCore_OnSqlServer_NoOperation_JoinsTheCallersTransaction()
    {
        var sent = new SentCommands();
        await using var provider = InterceptedSqlServer(sent);
        IFlowStateStore store = EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions { PruneInterval = TimeSpan.Zero });

        foreach (var operation in EveryOperation(store))
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            // EF Core tries to enlist the connection it believes open; this one is not.
            Assert.Null(await Record.ExceptionAsync(operation));
            scope.Complete();
        }

        Assert.NotEmpty(sent.AmbientWhenOpening);
        Assert.All(sent.AmbientWhenOpening, Assert.Null);
    }

    /// <summary>
    /// The level is the first thing sent on a connection that may have died in the pool. The strategy the
    /// application configured covers the store's first statement, whichever that is.
    /// </summary>
    [Fact]
    public async Task EFCore_OnSqlServer_TheApplicationsRetryStrategy_CoversTheLevelToo()
    {
        const int transient = 50_000;
        var attempts = 0;
        await using var server = new TdsServer();
        server.Respond = statement => statement.Contains(Pin) && Interlocked.Increment(ref attempts) == 1
            ? Task.FromResult(TdsServer.Reply.Error(transient, "try again"))
            : AnswerSqlServer(statement);
        await using var provider = new ServiceCollection()
            .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(
                server.ConnectionString(),
                sqlServer => sqlServer.EnableRetryOnFailure(maxRetryCount: 1, maxRetryDelay: TimeSpan.FromMilliseconds(1), errorNumbersToAdd: [transient])))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        Assert.Null(await EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions()).LoadAsync("flow"));
        Assert.Equal(2, attempts);
    }

    /// <summary>A pooled context goes back with its connection object: one left open would keep a session for good.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EFCore_OnSqlServer_APooledContext_GoesBackWithItsConnectionClosed(bool theLevelFails)
    {
        await using var server = new TdsServer();
        server.Respond = statement => theLevelFails && statement.Contains(Pin)
            ? Task.FromResult(TdsServer.Reply.Error(50_000, "refused"))
            : AnswerSqlServer(statement);
        await using var provider = new ServiceCollection()
            .AddPooledDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(server.ConnectionString()), poolSize: 1)
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        var failure = await Record.ExceptionAsync(() => EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions()).LoadAsync("flow"));

        Assert.Equal(theLevelFails, failure is not null);
        await using var returned = await provider.GetRequiredService<IDbContextFactory<CollatedFlowDbContext>>().CreateDbContextAsync();
        Assert.Equal(ConnectionState.Closed, returned.Database.GetDbConnection().State);
    }

    // ------------------------------------------------------- SQL Server: one plan per statement

    /// <summary>
    /// SqlClient declares an untyped string at its own length, and SQL Server compiles and keeps a plan
    /// for every declaration it has not seen: one per checkpoint, since a ledger grows with each.
    /// </summary>
    [Fact]
    public async Task SqlServer_TextParameters_AreDeclaredTheSame_WhateverTheirLength()
    {
        await using var server = new TdsServer { Respond = AnswerSqlServer };
        var store = SqlServerStore(server, options => options.AutoCreateSchema = false);
        SetField(store, "_created", true);
        using var declared = new DeclaredParameters($"127.0.0.1,{server.Port}");

        await RunEveryOperationAsync(store, flowId: "f", leaseId: "l", inputJson: "{}");
        var small = declared.Take();
        await RunEveryOperationAsync(store, flowId: new string('f', 300), leaseId: new string('l', 55), inputJson: $"\"{new string('x', 9_000)}\"");
        var large = declared.Take();

        Assert.NotEmpty(small);
        Assert.Contains(small, statement => statement.Contains("@state_json", StringComparison.Ordinal));
        Assert.Equal(small, large);
        // The ledger is unbounded, and no id is cut to a declared length on its way to a comparison.
        Assert.All(small.Where(s => s.Contains("@state_json", StringComparison.Ordinal)), s => Assert.Contains("@state_json NVarChar(-1)", s, StringComparison.Ordinal));
        Assert.All(small.Where(s => s.Contains("@flow_id", StringComparison.Ordinal)), s => Assert.Contains("@flow_id NVarChar(4000)", s, StringComparison.Ordinal));
    }

    // -------------------------------------------------------------- PostgreSQL: the prune

    /// <summary>
    /// The batch reads the expired version of a row, and until the releases of November 2025 PostgreSQL
    /// did not check again that the row it then deletes is still that version: a run created under a
    /// reused id in between was deleted. The DELETE has to ask for itself.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ThePrune_ChecksTheExpiryOfTheRowItDeletes()
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.PruneInterval = TimeSpan.Zero);
        SetField(store, "_created", true);

        await store.TryCreateAsync("flow", State("flow"), Ttl);

        var prune = Regex.Replace(Assert.Single(server.Statements, statement => statement.Contains("DELETE FROM")).Sql, @"\s+", " ");
        Assert.Matches(@"^DELETE FROM (?<table>\S+) WHERE ctid IN \(SELECT ctid FROM \k<table> WHERE expires_at_utc <= now\(\) LIMIT \$1 FOR UPDATE SKIP LOCKED\) AND expires_at_utc <= now\(\)$", prune);
    }

    // ------------------------------------------------------- PostgreSQL: which host, which table

    /// <summary>
    /// "Any" of several hosts can be a standby that has not replayed a ledger yet, and "no such flow" is
    /// an answer the engine acknowledges a run's only wake-up on.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AMultiHostDataSource_IsOpenedAtThePrimary_AndStaysTheApplications()
    {
        const string twoHosts = "Host=127.0.0.1:1,127.0.0.1:2;Username=unused;Password=unused;Database=none;Timeout=1;Pooling=false";
        await using var hosts = new NpgsqlDataSourceBuilder(twoHosts).BuildMultiHost();
        var primary = hosts.WithTargetSession(TargetSessionAttributes.Primary);

        var store = PostgreSqlStore(hosts);
        Assert.Same(primary, Field(store, "_dataSource"));

        // The application may use the same view of the source: the store must not dispose it.
        await store.DisposeAsync();
        Assert.IsNotType<ObjectDisposedException>(await Record.ExceptionAsync(async () => await primary.OpenConnectionAsync()));

        // A source the store built from its own connection string is pinned the same way, and disposed with it.
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport()
            .WithPostgreSqlDurableFlows(options => options.ConnectionString = twoHosts);
        NpgsqlDataSource opened;
        await using (var provider = services.BuildServiceProvider())
            opened = (NpgsqlDataSource)Field(provider.GetRequiredService<PostgreSqlFlowStateStore>(), "_dataSource");
        Assert.Equal("primary", TargetSessionOf(opened));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await opened.OpenConnectionAsync());
    }

    /// <summary>
    /// What the EF Core mapping creates through Npgsql, and what "string(400)" on the page suggests: a
    /// column wide enough for every id the engine writes is no reason to refuse the table.
    /// </summary>
    [Theory]
    [InlineData("character varying(400)", "character varying(64)", true)]
    [InlineData("character varying(1000)", "character varying(255)", true)]
    [InlineData("character varying", "character varying", true)]
    [InlineData("character varying(399)", "character varying(64)", false)]
    [InlineData("character varying(400)", "character varying(63)", false)]
    [InlineData("character(400)", "text", false)]
    public async Task PostgreSql_IdColumnsWideEnoughForEveryId_AreAccepted(string flowId, string leaseId, bool accepted)
    {
        foreach (var autoCreateSchema in new[] { false, true })
        {
            await using var server = new PgServer { Respond = new PgTable { FlowIdType = flowId, LeaseIdType = leaseId }.AnswerAsync };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = autoCreateSchema);

            var failure = await Record.ExceptionAsync(() => store.LoadAsync("flow"));

            if (accepted)
                Assert.Null(failure);
            else
                Assert.Contains("does not match the expected shape", Assert.IsType<InvalidOperationException>(failure).Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The page promises the ALTER to run. The message told the operator to rename the table instead,
    /// which would have left every run in flight behind.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AManualJsonbLedger_IsRefusedWithTheAlterToRun()
    {
        await using var server = new PgServer { Respond = new PgTable { StateJsonType = "jsonb" }.AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = false);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => store.LoadAsync("flow"));

        Assert.Contains(
            """ALTER TABLE "public"."asyncresponse_flow_state" ALTER COLUMN state_json TYPE text USING state_json::text;""",
            refusal.Message,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Rename", refusal.Message, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// <c>CREATE … IF NOT EXISTS</c> asks for the right to create before it looks whether there is
    /// anything to create, and the schema's advisory key makes a fleet that starts together queue. A
    /// finished table needs neither.
    /// </summary>
    [Fact]
    public async Task PostgreSql_OnAFinishedTable_AStartCreatesAndLocksNothing()
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource);

        Assert.Null(await store.LoadAsync("flow"));
        Assert.Null(await store.LoadAsync("flow"));

        Assert.DoesNotContain(server.Statements, statement => statement.Contains("CREATE ") || statement.Contains("pg_advisory"));
        Assert.Single(server.Statements, statement => statement.Contains("a.attnotnull"));
    }

    /// <summary>
    /// One of the catalog queries opens the table (<c>pg_get_expr</c>), so it waits behind a conversion or a
    /// migration that holds it: by default until the command timeout, which names no lock. Bounded like the
    /// DDL, it fails soon and says why. But unlike the DDL it parks nobody behind its own request, so it does
    /// not open the retry-after window: the next operation looks again, and goes on when the lock is gone.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_TheFirstLook_WaitsForTheTableAsBrieflyAsTheDdl_AndIsRepeatedByTheNextOperation(bool autoCreateSchema)
    {
        var table = new PgTable();
        var held = true;
        await using var server = new PgServer();
        server.Respond = statement => held && statement.Contains("a.attnotnull")
            ? Task.FromResult(PgServer.Reply.Error(PostgresErrorCodes.LockNotAvailable, "canceling statement due to lock timeout"))
            : table.AnswerAsync(statement);
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource, options => options.AutoCreateSchema = autoCreateSchema);

        var locked = await Assert.ThrowsAsync<PostgresException>(() => store.LoadAsync("flow"));
        Assert.Equal(PostgresErrorCodes.LockNotAvailable, locked.SqlState);
        Assert.StartsWith("SET LOCAL lock_timeout = '5s'", server.Statements[0].Sql, StringComparison.Ordinal);

        held = false;
        Assert.Null(await store.LoadAsync("flow"));
    }

    /// <summary>
    /// The look takes several queries. A conversion of the ledger column that commits between two of them
    /// made a good table read as a wrong one, and at host start that is a refusal.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheFirstLook_ReadsTheCatalogInOneSnapshot()
    {
        await using var server = new PgServer { Respond = new PgTable().AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = PostgreSqlStore(dataSource);

        Assert.Null(await store.LoadAsync("flow"));

        // One transaction, around all of them, that keeps its first snapshot.
        Assert.Collection(
            server.TransactionControl,
            begin => Assert.Matches("^BEGIN .*REPEATABLE READ", begin),
            end => Assert.StartsWith("COMMIT", end, StringComparison.Ordinal));
    }

    // --------------------------------------------------------------------- the host start

    /// <summary>
    /// A start is accepted, its job published, and every delivery of that job fails until it is
    /// dead-lettered: the one moment a deploy sees a wrong table is the host's own start.
    /// </summary>
    [Theory]
    [InlineData("COLLATE NOCASE", "flow_id TEXT COLLATE NOCASE NOT NULL PRIMARY KEY, state_json TEXT NOT NULL, expires_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, lease_id TEXT NULL, lease_expires_at_utc TEXT NULL")]
    [InlineData("has no 'lease_id' column", "flow_id TEXT NOT NULL PRIMARY KEY, state_json TEXT NOT NULL, expires_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, lease_expires_at_utc TEXT NULL")]
    [InlineData("extra column 'tenant'", "flow_id TEXT NOT NULL PRIMARY KEY, state_json TEXT NOT NULL, expires_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, lease_id TEXT NULL, lease_expires_at_utc TEXT NULL, tenant TEXT NOT NULL")]
    [InlineData("does not declare PRIMARY KEY (flow_id)", "flow_id TEXT NOT NULL, state_json TEXT NOT NULL, expires_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, lease_id TEXT NULL, lease_expires_at_utc TEXT NULL")]
    public async Task Sqlite_AWrongTable_FailsTheHostStart(string named, string columns)
    {
        foreach (var autoCreateSchema in new[] { false, true })
        {
            await using var database = new TempSqliteFile();
            await database.ExecuteAsync($"CREATE TABLE asyncresponse_flow_state ({columns});");
            await using var host = BuildHost(builder => builder.WithSqliteDurableFlows(options =>
            {
                options.ConnectionString = database.ConnectionString;
                options.AutoCreateSchema = autoCreateSchema;
            }));

            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

            Assert.Contains(named, refusal.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// "Create it yourself, later" stays possible, and looking must not leave anything behind: opening a
    /// SQLite database that is not there normally creates it.
    /// </summary>
    [Fact]
    public async Task Sqlite_AnAbsentDatabaseOrTable_DoesNotFailTheHostStart_AndIsNotCreatedByIt()
    {
        await using var absent = new TempSqliteFile();
        await using var empty = new TempSqliteFile();
        await empty.ExecuteAsync("CREATE TABLE unrelated (id INTEGER);");
        await using var good = new TempSqliteFile();
        await good.ExecuteAsync(SqliteTable);

        foreach (var database in new[] { absent, empty, good })
        {
            await using var host = BuildHost(builder => builder.WithSqliteDurableFlows(options => options.ConnectionString = database.ConnectionString));
            await StartAsync(host);
        }

        Assert.False(File.Exists(absent.Path));
        Assert.Equal(0L, await empty.ScalarAsync("SELECT count(*) FROM sqlite_master WHERE name = 'asyncresponse_flow_state';"));
    }

    /// <summary>
    /// The verdict is the verifier's, on either kind of schema. What the store would repair by itself
    /// (a jsonb ledger, a missing index) is not a verdict where it may run DDL.
    /// </summary>
    [Theory]
    [InlineData("integer", "text", true, false, "column 'revision' does not match")]
    [InlineData("integer", "text", true, true, "column 'revision' does not match")]
    [InlineData("integer", "jsonb", false, true, "column 'revision' does not match")]
    [InlineData("bigint", "jsonb", true, false, "ALTER COLUMN state_json TYPE text")]
    [InlineData("bigint", "jsonb", false, true, null)]
    [InlineData("bigint", "text", false, false, null)]
    [InlineData("bigint", "text", true, true, null)]
    public async Task PostgreSql_TheHostStart_RefusesWhatTheFirstOperationWould_AndRunsNoDdl(
        string revision, string stateJson, bool hasIndex, bool autoCreateSchema, string? refusal)
    {
        await using var server = new PgServer { Respond = new PgTable { RevisionType = revision, StateJsonType = stateJson, HasIndex = hasIndex }.AnswerAsync };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        var logs = new CollectingLogger();
        await using var host = BuildHost(
            builder => builder.WithPostgreSqlDurableFlows(options => options.AutoCreateSchema = autoCreateSchema),
            services => services.AddSingleton(dataSource).AddSingleton<ILoggerFactory>(new CollectingLoggerFactory(logs)));

        var failure = await Record.ExceptionAsync(() => StartAsync(host));

        Assert.NotEmpty(server.Statements);
        Assert.DoesNotContain(server.Statements, statement => Regex.IsMatch(statement.Sql, @"\b(CREATE|ALTER|DROP|LOCK)\b|pg_advisory"));
        if (refusal is null)
            Assert.Null(failure);
        else
            Assert.Contains(refusal, Assert.IsType<InvalidOperationException>(failure).Message, StringComparison.Ordinal);
        Assert.DoesNotContain(logs.Messages, message => message.Contains("could not check its table", StringComparison.Ordinal));
    }

    [Fact]
    public async Task PostgreSql_AnAbsentTable_DoesNotFailTheHostStart()
    {
        foreach (var autoCreateSchema in new[] { false, true })
        {
            await using var server = new PgServer { Respond = new PgTable { Exists = false }.AnswerAsync };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            await using var host = BuildHost(
                builder => builder.WithPostgreSqlDurableFlows(options => options.AutoCreateSchema = autoCreateSchema),
                services => services.AddSingleton(dataSource));

            await StartAsync(host);

            Assert.NotEmpty(server.Statements);
            Assert.DoesNotContain(server.Statements, statement => statement.Contains("CREATE "));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SqlServer_ANameHeldByAView_FailsTheHostStart_AndAnAbsentTableDoesNot(bool autoCreateSchema)
    {
        foreach (var occupied in new[] { true, false })
        {
            await using var server = new TdsServer();
            server.Respond = statement => Task.FromResult(statement switch
            {
                _ when statement.Contains("CASE WHEN EXISTS") => TdsServer.Reply.Rows([("exists", TdsServer.Type.Int)], [occupied ? 1 : 0]),
                _ when statement.Contains("RTRIM(o.type)") => TdsServer.Reply.Rows(
                    [("name", TdsServer.Type.NVarChar), ("type", TdsServer.Type.NVarChar)], ["asyncresponse_flow_state", "V"]),
                _ => TdsServer.Reply.Affected(0)
            });
            await using var host = BuildHost(builder => builder.WithSqlServerDurableFlows(options =>
            {
                options.ConnectionString = server.ConnectionString();
                options.AutoCreateSchema = autoCreateSchema;
            }));

            if (occupied)
                Assert.Contains("occupied by a view", (await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host))).Message, StringComparison.Ordinal);
            else
                await StartAsync(host);

            Assert.NotEmpty(server.Statements);
            Assert.DoesNotContain(server.Statements, statement => statement.Contains("CREATE ") || statement.Contains("sp_getapplock"));
        }
    }

    public static TheoryData<string> ServerStores => ["postgresql", "sqlserver", "mysql", "oracle"];

    /// <summary>
    /// A database that is down, or that accepts the connection and says nothing, keeps no host from
    /// starting: the check is left to the first operation, and says so once.
    /// </summary>
    [Theory]
    [MemberData(nameof(ServerStores))]
    public async Task AServerThatCannotBeAsked_DoesNotHoldOrFailTheHostStart(string provider)
    {
        await using var silent = new SilentTcpServer();
        var logs = new CollectingLogger();
        await using var rig = StoreRig.Create(provider, silent.Port, logs);
        SetStartupProbeTimeout(rig.Store, TimeSpan.FromMilliseconds(200));

        await Probe(rig.Store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Single(logs.Messages, message => message.Contains("while the host started", StringComparison.Ordinal));

        silent.CloseAll();
        await Probe(rig.Store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(2, logs.Messages.Count(message => message.Contains("while the host started", StringComparison.Ordinal)));
    }

    [Theory]
    [MemberData(nameof(ServerStores))]
    public async Task ACancelledHostStart_IsACancellation_NotARefusal(string provider)
    {
        await using var silent = new SilentTcpServer();
        await using var rig = StoreRig.Create(provider, silent.Port, new CollectingLogger());
        SetStartupProbeTimeout(rig.Store, TimeSpan.FromMinutes(5));
        using var start = new CancellationTokenSource();

        var probe = Probe(rig.Store).VerifyConfigurationAsync(start.Token);
        await silent.FirstAccepted.WaitAsync(HangGuard);
        await start.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => probe.WaitAsync(HangGuard));
    }

    /// <summary>
    /// Clients throw an <see cref="InvalidOperationException"/> for faults of their own, an exhausted pool
    /// for one. Only what a store says about the table it found stops a host.
    /// </summary>
    [Fact]
    public async Task AFailureToLook_IsNoRefusal()
    {
        var check = typeof(SqlServerFlowStateStore).Assembly
            .GetType("AsyncResponse.DurableFlows.Internal.DurableFlowStoreShared", throwOnError: true)!
            .GetMethod("CheckTableAtHostStartAsync");
        Assert.True(check is not null, "No store checks its table while the host starts.");
        var logs = new CollectingLogger();
        Task CheckAsync(Exception found) => (Task)check.Invoke(null, [(CancellationToken _) => Task.FromException(found), HangGuard, "SQL Server", logs, CancellationToken.None])!;

        await CheckAsync(new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool."));
        Assert.Single(logs.Messages, message => message.Contains("while the host started", StringComparison.Ordinal));

        var refusal = new InvalidOperationException("The SQL Server durable-flow store's table 'dbo.flows' exists but …");
        Assert.Same(refusal, await Assert.ThrowsAsync<InvalidOperationException>(() => CheckAsync(refusal)));
    }

    /// <summary>The host start knows a refusal by how it begins, so every one of them has to begin that way.</summary>
    [Theory]
    [InlineData("PostgreSQL", "DurableFlows/AsyncResponse.DurableFlows.PostgreSQL/PostgreSqlDurableFlows.cs", "Shared/PostgreSqlRelationVerifier.cs")]
    [InlineData("SQL Server", "DurableFlows/AsyncResponse.DurableFlows.SqlServer/SqlServerDurableFlows.cs", "Shared/SqlServerRelationVerifier.cs")]
    [InlineData("MySQL", "DurableFlows/AsyncResponse.DurableFlows.MySql/MySqlDurableFlows.cs")]
    [InlineData("Oracle", "DurableFlows/AsyncResponse.DurableFlows.Oracle/OracleDurableFlows.cs")]
    [InlineData("SQLite", "DurableFlows/AsyncResponse.DurableFlows.Sqlite/SqliteDurableFlows.cs")]
    public void EveryRefusalOfATable_NamesTheStoreFirst(string provider, params string[] sources)
    {
        var refusals = sources
            .Select(source => File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "src", source)))
            .SelectMany(text => Regex.Matches(text, """throw new InvalidOperationException\(\s*\$?"(?<start>[^"]*)"""))
            .Select(refusal => refusal.Groups["start"].Value)
            // The options' own checks run in the constructor, and name the option first.
            .Where(start => !start.StartsWith("{nameof(", StringComparison.Ordinal))
            .ToList();
        if (provider == "Oracle")
        {
            // These two are worded by a function of their own.
            refusals.Add(OracleFlowStateStore.DiagnoseComparisonSemantics("LINGUISTIC", "BINARY_CI")!);
            refusals.Add(OracleFlowStateStore.DiagnoseFlowIdCollation("BINARY_CI", nlsSort: null, "FLOWS")!);
        }

        Assert.True(refusals.Count > 3, $"{refusals.Count} refusals found.");
        Assert.All(refusals, start => Assert.Matches($@"^The {provider} (durable-flow|\{{componentName\}}) ", start));
    }

    /// <summary>
    /// SqlClient answers every open of a pool for some seconds with the failure of the last one. The look
    /// at host start must not do that to the application, whose pool the store shares.
    /// </summary>
    [Fact]
    public async Task SqlServer_ACheckThatCannotConnect_DoesNotBlockTheApplicationsPool()
    {
        var admitted = false;
        await using var server = new TdsServer { Respond = AnswerSqlServer, Admit = () => Task.FromResult(Volatile.Read(ref admitted)) };
        var applications = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true }.ConnectionString;
        var logs = new CollectingLogger();
        var store = new SqlServerFlowStateStore(
            Options.Create(new SqlServerDurableFlowOptions { ConnectionString = applications }),
            logs.For<SqlServerFlowStateStore>());

        await Probe(store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Single(logs.Messages, message => message.Contains("while the host started", StringComparison.Ordinal));
        Volatile.Write(ref admitted, true);

        await using var connection = new SqlConnection(applications);
        await connection.OpenAsync();
        SqlConnection.ClearPool(connection);
    }

    // --------------------------------------------------------------------- the first connection

    public static TheoryData<string> GatedStores => ["postgresql", "sqlserver", "mysql", "oracle", "sqlite"];

    /// <summary>
    /// With a plain gate each caller that waited behind a failed first attempt made the next one, so
    /// while the server was unreachable the k-th caller waited k connect timeouts. One attempt answers
    /// all of them.
    /// </summary>
    [Theory]
    [MemberData(nameof(GatedStores))]
    public async Task CallersBehindAFailedFirstConnection_GetItsFailure_InsteadOfWaitingForTheirOwn(string provider)
    {
        await using var rig = StoreRig.CreateHoldingTheFirstAttempt(provider);
        var first = rig.Store.LoadAsync("flow");
        await rig.FirstAttempt.WaitAsync(HangGuard);
        Task[] calls = [first, .. Enumerable.Range(0, 4).Select(_ => rig.Store.LoadAsync("flow"))];

        rig.FailTheAttempt();

        var failures = new List<Exception?>();
        foreach (var call in calls)
            failures.Add(await Record.ExceptionAsync(() => call.WaitAsync(HangGuard)));
        Assert.All(failures, Assert.NotNull);
        Assert.All(failures, failure => Assert.Same(failures[0], failure));
        Assert.Equal(1, rig.Attempts);
    }

    // ------------------------------------------------------------------------- time limits

    /// <summary>
    /// ODP.NET puts no limit on a command unless told to, so one row lock held a worker until its holder
    /// let go. An application that configured its own limit keeps it.
    /// </summary>
    [Fact]
    public void Oracle_ACommandHasATimeLimit_AndTheApplicationsOwnWins()
    {
        var limit = typeof(OracleFlowStateStore).GetMethod("LimitCommands", BindingFlags.Static | BindingFlags.NonPublic);
        Assert.True(limit is not null, "The Oracle store sets no command timeout, and the driver's default is none.");

        using var unset = new OracleConnection("User Id=u;Password=p;Data Source=unused");
        limit.Invoke(null, [unset, 30]);
        using (var command = unset.CreateCommand())
            Assert.Equal(30, command.CommandTimeout);

        using var configured = new OracleConnection("User Id=u;Password=p;Data Source=unused") { CommandTimeout = 120 };
        limit.Invoke(null, [configured, 30]);
        using (var command = configured.CreateCommand())
            Assert.Equal(120, command.CommandTimeout);
    }

    /// <summary>
    /// Converting a large ledger column takes longer than a statement may, so it was cut off and started
    /// again by every operation. The work gets an hour, the wait for the table's lock no more than before:
    /// while it waits, every other statement on the table queues behind it.
    /// </summary>
    [Fact]
    public void MySql_TheCharsetRepair_MayRunForAnHour_ButNotWaitForTheTable()
    {
        var repair = typeof(MySqlFlowStateStore).GetMethod("CharsetRepairCommand", BindingFlags.Static | BindingFlags.NonPublic);
        Assert.True(repair is not null, "The MySQL charset repair runs under the 30 s default command timeout.");

        using var connection = new MySqlConnection("Server=unused");
        using var command = (MySqlCommand)repair.Invoke(null, [connection, "`flows`"])!;

        Assert.Equal(3600, command.CommandTimeout);
        Assert.StartsWith("SET SESSION lock_wait_timeout = 30;", command.CommandText, StringComparison.Ordinal);
        Assert.EndsWith("ALTER TABLE `flows` MODIFY state_json longtext CHARACTER SET utf8mb4 NOT NULL;", command.CommandText, StringComparison.Ordinal);
    }

    // ------------------------------------------------------------- EF Core: the ledger column

    /// <summary>
    /// A model-wide string length is a common convention, and it reaches the ledger too. Small runs work;
    /// the first larger checkpoint fails after its step's side effect, at every delivery.
    /// </summary>
    [Fact]
    public async Task EFCore_ALengthLimitOnTheLedger_FailsTheHostStart()
    {
        await using var host = EfHost<CappedStringsDbContext>(options => options.UseSqlServer("Server=unused;Database=unused;Connect Timeout=1"));
        await using (var scope = host.CreateAsyncScope())
        {
            // The premise: this is the column the application's migration creates.
            var script = scope.ServiceProvider.GetRequiredService<CappedStringsDbContext>().Database.GenerateCreateScript();
            Assert.Contains("[state_json] nvarchar(256)", script, StringComparison.Ordinal);
        }

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.Contains("nvarchar(256)", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(DurableFlowStateRecord.StateJson), refusal.Message, StringComparison.Ordinal);
        Assert.Contains("HasMaxLength(-1)", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The column decides, not the length the model gives the property: EF Core keeps that length also where
    /// the provider had to choose an unlimited type, or the application named one. Such a deployment runs.
    /// </summary>
    [Fact]
    public async Task EFCore_AColumnWithoutALimit_IsAccepted_WhateverLengthTheModelNames()
    {
        // Above 4,000 characters SQL Server's provider falls back to max.
        await AssertStartsAsync<LongStringsDbContext>(SqlServerOptions, "[state_json] nvarchar(max)");
        await AssertStartsAsync<IntMaxLedgerDbContext>(SqlServerOptions, "[state_json] nvarchar(max)");
        // The page's own remedy for a model-wide length on Oracle, here with a type SQL Server has.
        await AssertStartsAsync<TypedLedgerDbContext>(SqlServerOptions, "[state_json] ntext");
        // SQLite takes a length and enforces none.
        await AssertStartsAsync<DeclaredLengthDbContext>(static options => options.UseSqlite("Data Source=:memory:"), "\"state_json\" VARCHAR(256)");

        static async Task AssertStartsAsync<TContext>(Action<DbContextOptionsBuilder> database, string column)
            where TContext : DbContext
        {
            await using var host = EfHost<TContext>(database);
            await using (var scope = host.CreateAsyncScope())
            {
                // The premise: this is the column the application's migration creates.
                var script = scope.ServiceProvider.GetRequiredService<TContext>().Database.GenerateCreateScript();
                Assert.Contains(column, script, StringComparison.Ordinal);
            }

            Assert.Null(await Record.ExceptionAsync(() => StartAsync(host)));
        }
    }

    /// <summary>A length the application writes into the column type is one like any other.</summary>
    [Fact]
    public async Task EFCore_ALengthInTheColumnType_FailsTheHostStart()
    {
        await using var host = EfHost<DeclaredLengthDbContext>(SqlServerOptions);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAsync(host));

        Assert.Contains("VARCHAR(256), which ends at 256 characters", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>The spellings of the providers this suite has no reference to.</summary>
    [Theory]
    [InlineData("Npgsql.EntityFrameworkCore.PostgreSQL", "text", null)]
    [InlineData("Npgsql.EntityFrameworkCore.PostgreSQL", "character varying(256)", 256L)]
    [InlineData("Npgsql.EntityFrameworkCore.PostgreSQL", "character varying", null)]
    [InlineData("Npgsql.EntityFrameworkCore.PostgreSQL", "character varying(1000000)", null)]
    [InlineData("Pomelo.EntityFrameworkCore.MySql", "longtext", null)]
    [InlineData("Pomelo.EntityFrameworkCore.MySql", "varchar(255)", 255L)]
    // MySQL's names for a length. Elsewhere "text" has none.
    [InlineData("Pomelo.EntityFrameworkCore.MySql", "text", 65_535L)]
    [InlineData("MySql.EntityFrameworkCore", "TINYTEXT", 255L)]
    [InlineData("MySql.EntityFrameworkCore", "mediumtext", null)]
    [InlineData("Microsoft.EntityFrameworkCore.SqlServer", "text", null)]
    // A unit behind the number makes it another one.
    [InlineData("IBM.EntityFrameworkCore", "CLOB(10M)", null)]
    [InlineData("IBM.EntityFrameworkCore", "CLOB(32K)", null)]
    [InlineData("Oracle.EntityFrameworkCore", "NCLOB", null)]
    [InlineData("Oracle.EntityFrameworkCore", "NVARCHAR2(2000)", 2000L)]
    [InlineData("Oracle.EntityFrameworkCore", "VARCHAR2(4000 CHAR)", 4000L)]
    [InlineData("Microsoft.EntityFrameworkCore.SqlServer", "nvarchar(max)", null)]
    [InlineData("Microsoft.EntityFrameworkCore.SqlServer", "nvarchar( 450 )", 450L)]
    [InlineData("Microsoft.EntityFrameworkCore.Sqlite", "VARCHAR(256)", null)]
    [InlineData("Some.Provider", null, null)]
    public void EFCore_TheLimitOfAColumn_IsTheOneItsTypeNames(string provider, string? storeType, long? limit)
    {
        var rule = typeof(EFCoreDurableFlowOptions).Assembly.GetTypes().SelectMany(type => type.GetMethods(BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public))
            .SingleOrDefault(method => method.Name == "LedgerColumnLimit");
        Assert.True(rule is not null, "The store judges the property's length, not the column's.");

        Assert.Equal(limit, (long?)rule.Invoke(null, [provider, storeType]));
    }

    // ------------------------------------------------------- EF Core: a checkpoint sent twice

    /// <summary>
    /// <c>EnableRetryOnFailure()</c> sends a statement again when its answer was lost, whether or not the
    /// server had applied it. The second copy of an applied checkpoint matches no row, because the first has
    /// moved the revision. Reported as a lost race, that ended the execution, after the checkpoint that marks
    /// a step as waiting and before the step's request was sent.
    /// </summary>
    [Theory]
    [InlineData("as sent", "owner", true)]
    [InlineData("another writer's", "owner", false)]
    [InlineData("as sent", "successor", false)]
    [InlineData("gone", null, false)]
    public async Task EFCore_ACheckpointTheRetryStrategySentTwice_CountsAsWritten_WhenTheLedgerIsTheOneItSent(string stored, string? holder, bool written)
    {
        const int answerLost = 50_000;
        var kept = "";
        var copies = 0;
        await using var server = new TdsServer();
        server.Respond = statement =>
        {
            if (statement.Contains("UPDATE [a]"))
            {
                if (Interlocked.Increment(ref copies) > 1)
                    return Task.FromResult(TdsServer.Reply.Affected(0));

                kept = statement.Parameters.Values.OfType<string>().Single(value => value.StartsWith('{'));
                return Task.FromResult(TdsServer.Reply.Error(answerLost, "the connection was lost"));
            }

            if (statement.Contains("SELECT TOP(1)"))
            {
                object?[][] rows = stored == "gone" ? [] : [[stored == "as sent" ? kept : "{}", 1L, holder]];
                return Task.FromResult(TdsServer.Reply.Rows(
                    [("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt), ("lease_id", TdsServer.Type.NVarChar)], rows));
            }

            return AnswerSqlServer(statement);
        };
        await using var provider = new ServiceCollection()
            .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(
                server.ConnectionString(),
                sqlServer => sqlServer.EnableRetryOnFailure(maxRetryCount: 1, maxRetryDelay: TimeSpan.FromMilliseconds(1), errorNumbersToAdd: [answerLost])))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var store = EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions());

        Assert.Equal(written, await store.TryUpdateAsync("flow", State("flow", revision: 1), 0, Ttl, "owner"));
        Assert.Equal(2, copies);
    }

    /// <summary>Without such a strategy a statement is sent once, and a row it does not match is a lost race: nothing is looked up.</summary>
    [Fact]
    public async Task EFCore_ACheckpointThatLostItsRace_IsNotLookedUp_WithoutARetryStrategy()
    {
        await using var server = new TdsServer();
        server.Respond = statement => statement.Contains("UPDATE [a]") ? Task.FromResult(TdsServer.Reply.Affected(0)) : AnswerSqlServer(statement);
        await using var provider = new ServiceCollection()
            .AddDbContextFactory<CollatedFlowDbContext>(options => options.UseSqlServer(server.ConnectionString()))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var store = EfStore<CollatedFlowDbContext>(provider, new EFCoreDurableFlowOptions());

        Assert.False(await store.TryUpdateAsync("flow", State("flow", revision: 1), 0, Ttl, "owner"));
        Assert.DoesNotContain(server.Statements, statement => statement.Contains("SELECT TOP(1)"));
    }

    /// <summary>A ledger that cannot outgrow its column is no reason to refuse the mapping.</summary>
    [Fact]
    public async Task EFCore_ALedgerThatCannotOutgrowItsColumn_IsAccepted()
    {
        // The remedy the refusal names.
        await using (var lifted = EfHost<UncappedLedgerDbContext>(options => options.UseSqlServer("Server=unused;Database=unused;Connect Timeout=1")))
            await StartAsync(lifted);

        // A budget at or under the limit: a larger ledger is refused by name before it is written.
        await using (var budgeted = EfHost<CappedStringsDbContext>(
            options => options.UseSqlServer("Server=unused;Database=unused;Connect Timeout=1"),
            options => options.MaxStateBytes = 256))
        {
            await StartAsync(budgeted);
        }

        // SQLite's TEXT has no length, whatever the model says about it.
        await using (var unlimited = EfHost<CappedStringsDbContext>(options => options.UseSqlite("Data Source=:memory:")))
            await StartAsync(unlimited);
    }

    // ------------------------------------------------------------------------------- helpers

    private const string SqliteTable =
        """
        CREATE TABLE asyncresponse_flow_state (
            flow_id TEXT NOT NULL PRIMARY KEY, state_json TEXT NOT NULL, expires_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL,
            revision INTEGER NOT NULL DEFAULT 0, lease_id TEXT NULL, lease_expires_at_utc TEXT NULL);
        """;

    /// <summary>A scope without async flow, the way synchronous code uses one: current on this thread only.</summary>
    private static void InAScopeOfThisThread(Action<Transaction> body)
    {
        using var scope = new TransactionScope();
        var callers = Transaction.Current!;
        body(callers);
        Assert.Equal(callers, Transaction.Current);
        scope.Complete();
    }

    private static async Task RunEveryOperationAsync(IFlowStateStore store, string flowId = "flow", string leaseId = "owner", string inputJson = "{}")
    {
        foreach (var operation in EveryOperation(store, flowId, leaseId, inputJson))
            await operation();
    }

    /// <summary>One call of each member that reaches the database.</summary>
    private static Func<Task>[] EveryOperation(IFlowStateStore store, string flowId = "flow", string leaseId = "owner", string inputJson = "{}") =>
    [
        () => store.TryCreateAsync(flowId, State(flowId, inputJson), Ttl),
        () => store.LoadAsync(flowId),
        () => store.TryAcquireLeaseAsync(flowId, leaseId, TimeSpan.FromMinutes(1)),
        () => store.TryRenewLeaseAsync(flowId, leaseId, TimeSpan.FromMinutes(1)),
        () => store.ObserveLeaseAsync(flowId),
        () => store.TryUpdateAsync(flowId, State(flowId, inputJson, revision: 1), 0, Ttl, leaseId),
        () => store.ReleaseLeaseAsync(flowId, leaseId),
        () => store.TryDeleteAsync(flowId)
    ];

    private static FlowState State(string flowId, string inputJson = "{}", long revision = 0) => new()
    {
        FlowId = flowId,
        FlowTypeName = "Round69.Flow",
        InputTypeName = "Round69.Input",
        InputJson = inputJson,
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow,
        Revision = revision
    };

    private static string? TargetSessionOf(NpgsqlDataSource dataSource)
        => ((NpgsqlConnectionStringBuilder)typeof(NpgsqlDataSource)
            .GetProperty("Settings", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(dataSource)!).TargetSessionAttributes;

    private static object Field(object instance, string name)
        => instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(instance)!;

    private static void SetField(object instance, string name, object value)
        => instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(instance, value);

    private static IFlowStateStoreStartupProbe Probe(IFlowStateStore store)
        => Assert.IsAssignableFrom<IFlowStateStoreStartupProbe>(store);

    // Init-only: a seam for tests, not a setting.
    private static void SetStartupProbeTimeout(IFlowStateStore store, TimeSpan timeout)
        => store.GetType().GetProperty("StartupProbeTimeout", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(store, timeout);

    private static PostgreSqlFlowStateStore PostgreSqlStore(NpgsqlDataSource dataSource, Action<PostgreSqlDurableFlowOptions>? configure = null)
    {
        var options = new PostgreSqlDurableFlowOptions { PruneInterval = TimeSpan.FromHours(1) };
        configure?.Invoke(options);
        return new PostgreSqlFlowStateStore(dataSource, Options.Create(options));
    }

    private static SqlServerFlowStateStore SqlServerStore(TdsServer server, Action<SqlServerDurableFlowOptions>? configure = null)
    {
        // The scripted server knows no client transactions; no test here opens one around it.
        var options = new SqlServerDurableFlowOptions { ConnectionString = server.ConnectionString(), PruneInterval = TimeSpan.FromHours(1) };
        configure?.Invoke(options);
        return new SqlServerFlowStateStore(Options.Create(options));
    }

    private static Task<TdsServer.Reply> AnswerSqlServer(TdsServer.Statement statement)
    {
        List<TdsServer.Result> results =
        [
            statement.Contains("SELECT state_json, revision") || statement.Contains("SELECT TOP(1) [a].[state_json]") ? new([("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt)], [], 0)
            : statement.Contains("SELECT lease_id, lease_expires_at_utc") ? new([("lease_id", TdsServer.Type.NVarChar), ("lease_expires_at_utc", TdsServer.Type.DateTime2)], [], 0)
            : new([], [], 1)
        ];
        if (statement.Contains("@@ROWCOUNT"))
            results.Add(new([("", TdsServer.Type.Int)], [[1]], 1));
        if (statement.Contains("Updateability"))
            results.Add(new([("", TdsServer.Type.Bit)], [[false]], 1));
        return Task.FromResult(new TdsServer.Reply(TdsServer.ReplyKind.Results) { Results = results });
    }

    /// <summary>EF Core's SQL Server provider with nothing behind it: what it sends is recorded and answered.</summary>
    private static ServiceProvider InterceptedSqlServer(SentCommands sent)
        => new ServiceCollection()
            .AddDbContextFactory<CollatedFlowDbContext>(options => options
                .UseSqlServer("Server=unused;Database=unused;")
                .AddInterceptors(sent, sent.Opens))
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

    private static EFCoreFlowStateStore<TContext> EfStore<TContext>(IServiceProvider provider, EFCoreDurableFlowOptions options)
        where TContext : DbContext
        => new(provider.GetRequiredService<IServiceScopeFactory>(), Options.Create(options));

    private static ServiceProvider BuildHost(Action<AsyncResponseRegistrationBuilder> durableFlows, Action<IServiceCollection>? extra = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        extra?.Invoke(services);
        durableFlows(services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport());
        return services.BuildServiceProvider();
    }

    private static ServiceProvider EfHost<TContext>(Action<DbContextOptionsBuilder> database, Action<EFCoreDurableFlowOptions>? configure = null)
        where TContext : DbContext
        => BuildHost(
            builder => builder.WithEFCoreDurableFlows<TContext>(configure),
            services => services.AddDbContext<TContext>(database));

    /// <summary>
    /// What a host start asks the store, through the validator that asks it. A slow machine must not
    /// turn the store's answer into "could not check", so its time limit is lifted.
    /// </summary>
    private static Task StartAsync(IServiceProvider host)
    {
        SetStartupProbeTimeout(host.GetRequiredService<IFlowStateStore>(), TimeSpan.FromMinutes(5));
        return host.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    /// <summary>A data source that notes the ambient transaction each physical connection opened under. No pooling: every operation opens one.</summary>
    private static NpgsqlDataSource RecordingDataSource(PgServer server, ConcurrentQueue<Transaction?> ambient)
        => new NpgsqlDataSourceBuilder(server.ConnectionString() + ";Pooling=false")
            .UsePhysicalConnectionInitializer(
                _ => ambient.Enqueue(Transaction.Current),
                _ =>
                {
                    ambient.Enqueue(Transaction.Current);
                    return Task.CompletedTask;
                })
            .Build();

    /// <summary>The flow table as PostgreSQL's catalog describes it; a CREATE brings it into being.</summary>
    internal sealed class PgTable
    {
        private const string Table = "asyncresponse_flow_state";
        private const int TextArray = 1009;

        public bool Exists { get; set; } = true;
        public bool HasIndex { get; set; } = true;
        public string[] IndexColumns { get; init; } = ["expires_at_utc"];
        public bool IndexIsPartial { get; init; }
        public string FlowIdType { get; init; } = "text";
        public string StateJsonType { get; set; } = "text";
        public string LeaseIdType { get; init; } = "text";
        public string RevisionType { get; init; } = "bigint";

        public Task<PgServer.Reply> AnswerAsync(PgServer.Statement statement) => Task.FromResult(Answer(statement));

        private PgServer.Reply Answer(PgServer.Statement statement)
        {
            if (statement.Contains("CREATE TABLE IF NOT EXISTS"))
                Exists = true;
            if (statement.Contains("CREATE INDEX IF NOT EXISTS"))
                HasIndex = true;
            if (statement.Contains("ALTER COLUMN state_json TYPE text"))
                StateJsonType = "text";

            // The verifier's two catalog queries.
            if (statement.Contains("COALESCE(am.amname"))
            {
                var relations = new List<object?[]>();
                if (Exists)
                    relations.Add([Table, "r", "p", "", "heap", false, false, true, Names(), "", 1L, 1L, false, long.MaxValue, Names("flow_id")]);
                if (HasIndex)
                    relations.Add([$"{Table}_expires_idx", "i", "p", Table, "btree", false, IndexIsPartial, true, Names(IndexColumns), "", 1L, 1L, false, long.MaxValue, Names()]);
                return PgServer.Reply.Rows(
                    [
                        ("relname", PgServer.Text), ("relkind", PgServer.Text), ("relpersistence", PgServer.Text), ("table", PgServer.Text), ("amname", PgServer.Text),
                        ("unique", PgServer.Bool), ("partial", PgServer.Bool), ("ready", PgServer.Bool), ("keys", TextArray), ("seqtype", PgServer.Text),
                        ("seqincrement", PgServer.Int8), ("seqcache", PgServer.Int8), ("seqcycle", PgServer.Bool), ("seqmax", PgServer.Int8), ("primary", TextArray)
                    ],
                    [.. relations]);
            }

            if (statement.Contains("a.attnotnull"))
            {
                (string Name, string Type, bool NotNull)[] columns = !Exists ? [] :
                [
                    ("flow_id", FlowIdType, true), ("state_json", StateJsonType, true), ("expires_at_utc", "timestamp with time zone", true),
                    ("updated_at_utc", "timestamp with time zone", true), ("revision", RevisionType, true), ("lease_id", LeaseIdType, false),
                    ("lease_expires_at_utc", "timestamp with time zone", false)
                ];
                return PgServer.Reply.Rows(
                    [
                        ("relname", PgServer.Text), ("attname", PgServer.Text), ("type", PgServer.Text), ("notnull", PgServer.Bool),
                        ("default", PgServer.Text), ("writable", PgServer.Bool), ("collname", PgServer.Text), ("deterministic", PgServer.Bool)
                    ],
                    [.. columns.Select(column => new object?[] { Table, column.Name, column.Type, column.NotNull, "", false, "default", true })]);
            }

            // The store's own look: the index's state, whether the table is there, and what its text columns are.
            if (statement.Contains("COALESCE(i.indisvalid AND i.indisready, true)"))
                return PgServer.Reply.Rows([("state", PgServer.Bool)], HasIndex ? [[true]] : []);
            if (statement.Contains("information_schema.columns"))
                return PgServer.Reply.Rows([("jsonb", PgServer.Bool)], [Exists && StateJsonType == "jsonb"]);
            if (statement.Contains("LEFT JOIN pg_catalog.pg_attribute"))
            {
                return PgServer.Reply.Rows(
                    [("attname", PgServer.Text), ("type", PgServer.Text)],
                    Exists ? [["flow_id", FlowIdType], ["state_json", StateJsonType], ["lease_id", LeaseIdType]] : []);
            }

            if (statement.Contains("FROM pg_catalog.pg_index i"))
                return PgServer.Reply.Rows([("exists", PgServer.Bool)], [HasIndex && !IndexIsPartial && IndexColumns[0] == "expires_at_utc"]);
            if (statement.Contains("pg_is_in_recovery()"))
                return PgServer.Reply.Rows([("read_only", PgServer.Bool)], [false]);

            if (statement.Contains("SELECT state_json::text"))
                return PgServer.Reply.Rows([("state_json", PgServer.Text), ("revision", PgServer.Int8)]);
            if (statement.Contains("SELECT lease_id, lease_expires_at_utc"))
                return PgServer.Reply.Rows([("lease_id", PgServer.Text), ("lease_expires_at_utc", PgServer.TimestampTz)]);

            return PgServer.Reply.Command(statement.Sql);
        }

        /// <summary>A text[] in the wire's binary form. Every byte of it is ASCII, so it survives the scripted server's string encoding.</summary>
        private static string Names(params string[] names)
        {
            var bytes = new List<byte>();
            void Int(int value)
            {
                Span<byte> four = stackalloc byte[4];
                BinaryPrimitives.WriteInt32BigEndian(four, value);
                bytes.AddRange(four.ToArray());
            }

            Int(names.Length == 0 ? 0 : 1);
            Int(0);
            Int(PgServer.Text);
            if (names.Length > 0)
            {
                Int(names.Length);
                Int(1);
                foreach (var name in names)
                {
                    Int(name.Length);
                    bytes.AddRange(Encoding.ASCII.GetBytes(name));
                }
            }

            return Encoding.ASCII.GetString([.. bytes]);
        }
    }

    /// <summary>A connection that notes the ambient transaction when it starts to open and after its first await.</summary>
    private sealed class ScopeRecordingConnection : DbConnection
    {
        private ConnectionState _state = ConnectionState.Closed;

        public Transaction? WhenOpening { get; private set; }

        public Transaction? AfterAnAwait { get; private set; }

        [AllowNull]
        public override string ConnectionString { get; set; } = "";

        public override string Database => "scope";
        public override string DataSource => "scope";
        public override string ServerVersion => "1";
        public override ConnectionState State => _state;

        public override async Task OpenAsync(CancellationToken cancellationToken)
        {
            WhenOpening = Transaction.Current;
            await Task.Run(static () => { }, cancellationToken).ConfigureAwait(false);
            AfterAnAwait = Transaction.Current;
            _state = ConnectionState.Open;
        }

        public override void Open() => throw new NotSupportedException();
        public override void Close() => _state = ConnectionState.Closed;
        public override void ChangeDatabase(string databaseName) => throw new NotSupportedException();
        protected override DbTransaction BeginDbTransaction(System.Data.IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    /// <summary>The text parameters of every command SqlClient is about to send to one server, as it declares them.</summary>
    private sealed class DeclaredParameters : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
    {
        private readonly string _dataSource;
        private readonly ConcurrentQueue<string> _statements = new();
        private readonly ConcurrentBag<IDisposable> _subscriptions = [];

        public DeclaredParameters(string dataSource)
        {
            _dataSource = dataSource;
            _subscriptions.Add(DiagnosticListener.AllListeners.Subscribe(this));
        }

        public string[] Take()
        {
            var statements = _statements.ToArray();
            _statements.Clear();
            return statements;
        }

        void IObserver<DiagnosticListener>.OnNext(DiagnosticListener listener)
        {
            if (listener.Name == "SqlClientDiagnosticListener")
                _subscriptions.Add(listener.Subscribe(this));
        }

        void IObserver<KeyValuePair<string, object?>>.OnNext(KeyValuePair<string, object?> written)
        {
            if (written.Key != "Microsoft.Data.SqlClient.WriteCommandBefore"
                || written.Value?.GetType().GetProperty("Command")?.GetValue(written.Value) is not SqlCommand command
                || command.Connection?.DataSource != _dataSource)
            {
                return;
            }

            var texts = command.Parameters.Cast<SqlParameter>()
                .Where(parameter => parameter.SqlDbType == SqlDbType.NVarChar)
                .Select(parameter => $"{parameter.ParameterName} {parameter.SqlDbType}({parameter.Size})")
                .ToArray();
            if (texts.Length > 0)
                _statements.Enqueue(string.Join(", ", texts));
        }

        void IObserver<DiagnosticListener>.OnCompleted() { }
        void IObserver<DiagnosticListener>.OnError(Exception error) { }
        void IObserver<KeyValuePair<string, object?>>.OnCompleted() { }
        void IObserver<KeyValuePair<string, object?>>.OnError(Exception error) { }

        public void Dispose()
        {
            foreach (var subscription in _subscriptions)
                subscription.Dispose();
        }
    }

    /// <summary>Records what EF Core sends, and answers for the server: one row affected, no row read.</summary>
    private sealed class SentCommands : DbCommandInterceptor
    {
        public ConcurrentQueue<string> Commands { get; } = new();

        public ConcurrentQueue<Transaction?> AmbientWhenOpening { get; } = new();

        public DbConnectionInterceptor Opens => new OpenInterceptor(AmbientWhenOpening);

        public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
        {
            Commands.Enqueue(command.CommandText);
            return ValueTask.FromResult(InterceptionResult<int>.SuppressWithResult(1));
        }

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            Commands.Enqueue(command.CommandText);
            var nothing = new DataTable();
            nothing.Columns.Add("first", typeof(string));
            nothing.Columns.Add("second", command.CommandText.Contains("revision", StringComparison.Ordinal) ? typeof(long) : typeof(DateTime));
            return ValueTask.FromResult(InterceptionResult<DbDataReader>.SuppressWithResult(nothing.CreateDataReader()));
        }

        public override ValueTask<InterceptionResult<object>> ScalarExecutingAsync(
            DbCommand command, CommandEventData eventData, InterceptionResult<object> result, CancellationToken cancellationToken = default)
        {
            Commands.Enqueue(command.CommandText);
            return ValueTask.FromResult(InterceptionResult<object>.SuppressWithResult(0));
        }

        private sealed class OpenInterceptor(ConcurrentQueue<Transaction?> ambient) : DbConnectionInterceptor
        {
            public override ValueTask<InterceptionResult> ConnectionOpeningAsync(
                DbConnection connection, ConnectionEventData eventData, InterceptionResult result, CancellationToken cancellationToken = default)
            {
                ambient.Enqueue(Transaction.Current);
                return ValueTask.FromResult(InterceptionResult.Suppress());
            }
        }
    }

    /// <summary>One provider's store in front of a server a test controls.</summary>
    private sealed class StoreRig : IAsyncDisposable
    {
        private readonly List<IAsyncDisposable> _resources = [];
        private Action _fail = static () => { };
        private Func<int> _attempts = static () => 0;

        public IFlowStateStore Store { get; private set; } = null!;

        /// <summary>Completes once the first attempt to reach the database is under way.</summary>
        public Task FirstAttempt { get; private set; } = Task.CompletedTask;

        public int Attempts => _attempts();

        public void FailTheAttempt() => _fail();

        /// <summary>A store whose server listens on <paramref name="port"/>.</summary>
        public static StoreRig Create(string provider, int port, CollectingLogger logs)
        {
            var rig = new StoreRig();
            rig.Store = provider switch
            {
                "postgresql" => rig.PostgreSql($"Host=127.0.0.1;Port={port};Username=u;Password=p;Database=d;SSL Mode=Disable;Gss Encryption Mode=Disable;Timeout=60;Pooling=false", logs),
                "sqlserver" => new SqlServerFlowStateStore(
                    Options.Create(new SqlServerDurableFlowOptions { ConnectionString = $"Server=127.0.0.1,{port};Database=d;User Id=u;Password=p;Encrypt=False;Connect Timeout=60;Pooling=false" }),
                    logs.For<SqlServerFlowStateStore>()),
                "mysql" => new MySqlFlowStateStore(
                    Options.Create(new MySqlDurableFlowOptions { ConnectionString = $"Server=127.0.0.1;Port={port};Database=d;Uid=u;Pwd=p;SslMode=None;Connection Timeout=60;Pooling=false" }),
                    logs.For<MySqlFlowStateStore>()),
                "oracle" => new OracleFlowStateStore(
                    Options.Create(new OracleDurableFlowOptions { ConnectionString = $"User Id=u;Password=p;Data Source=127.0.0.1:{port}/X;Connection Timeout=60;Pooling=false" }),
                    logs.For<OracleFlowStateStore>()),
                _ => throw new ArgumentOutOfRangeException(nameof(provider), provider, null)
            };
            return rig;
        }

        /// <summary>A store whose first attempt is held until <see cref="FailTheAttempt"/>; every later one fails at once.</summary>
        public static StoreRig CreateHoldingTheFirstAttempt(string provider)
        {
            var logs = new CollectingLogger();
            var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var refuse = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var attempts = 0;
            Task<bool> RefuseAsync()
            {
                Interlocked.Increment(ref attempts);
                started.TrySetResult();
                return refuse.Task;
            }

            StoreRig rig;
            switch (provider)
            {
                case "postgresql":
                {
                    // A refused login: a failure to connect that may pass is repeated by the store itself.
                    var server = new PgServer { Admit = RefuseAsync, Refusal = PostgresErrorCodes.InvalidPassword };
                    rig = new StoreRig();
                    rig.Store = rig.PostgreSql(server.ConnectionString() + ";Pooling=false", logs);
                    rig._resources.Add(server);
                    break;
                }

                case "sqlserver":
                {
                    // A refused login is the one failure SqlClient does not repeat by itself.
                    var server = new TdsServer { Admit = RefuseAsync };
                    rig = new StoreRig { Store = SqlServerStore(server) };
                    rig._resources.Add(server);
                    break;
                }

                case "sqlite":
                {
                    // Its first use is synchronous but for the store's write gate, held here. What fails
                    // is the table behind it, which another component has taken.
                    var database = new TempSqliteFile();
                    rig = new StoreRig { Store = new SqliteFlowStateStore(Options.Create(new SqliteDurableFlowOptions { ConnectionString = database.ConnectionString })) };
                    rig._resources.Add(database);
                    using (var connection = new SqliteConnection(database.ConnectionString))
                    {
                        connection.Open();
                        using var taken = connection.CreateCommand();
                        taken.CommandText = "CREATE TABLE asyncresponse_flow_state (id INTEGER PRIMARY KEY, expires_at_utc TEXT NOT NULL);";
                        taken.ExecuteNonQuery();
                    }

                    var gate = (SemaphoreSlim)Field(rig.Store, "_writeGate");
                    Assert.True(gate.Wait(0));
                    rig._fail = () => gate.Release();
                    rig._attempts = static () => 1; // told from the failure alone: every attempt would throw one of its own
                    return rig;
                }

                default:
                {
                    var server = new SilentTcpServer();
                    rig = Create(provider, server.Port, logs);
                    rig._resources.Add(server);
                    rig.FirstAttempt = server.FirstAccepted;
                    rig._fail = server.CloseAll;
                    rig._attempts = () => server.Accepted;
                    return rig;
                }
            }

            rig.FirstAttempt = started.Task;
            rig._fail = () => refuse.TrySetResult(false);
            rig._attempts = () => Volatile.Read(ref attempts);
            return rig;
        }

        private PostgreSqlFlowStateStore PostgreSql(string connectionString, CollectingLogger logs)
            => new(NpgsqlDataSource.Create(connectionString), Options.Create(new PostgreSqlDurableFlowOptions()), ownsDataSource: true, logs.For<PostgreSqlFlowStateStore>());

        public async ValueTask DisposeAsync()
        {
            if (Store is IAsyncDisposable store)
                await store.DisposeAsync();
            foreach (var resource in _resources)
                await resource.DisposeAsync();
        }
    }

    private sealed class CollectingLoggerFactory(CollectingLogger logs) : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName) => logs;
        public void AddProvider(ILoggerProvider provider) { }
        public void Dispose() { }
    }

    /// <summary>A common application-wide convention: no unbounded string columns.</summary>
    private sealed class CappedStringsDbContext(DbContextOptions<CappedStringsDbContext> options) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
            => configurationBuilder.Properties<string>().HaveMaxLength(256);

        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: Database.IsSqlServer() ? AsyncResponseFlowIdCollations.SqlServer : null);
    }

    /// <summary>The same convention, lifted for the ledger.</summary>
    private sealed class UncappedLedgerDbContext(DbContextOptions<UncappedLedgerDbContext> options) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
            => configurationBuilder.Properties<string>().HaveMaxLength(256);

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: AsyncResponseFlowIdCollations.SqlServer);
            modelBuilder.Entity<DurableFlowStateRecord>().Property(record => record.StateJson).HasMaxLength(-1);
        }
    }

    private static void SqlServerOptions(DbContextOptionsBuilder options) => options.UseSqlServer("Server=unused;Database=unused;Connect Timeout=1");

    /// <summary>A context that maps the ledger, with one peculiarity.</summary>
    private abstract class LedgerDbContext(DbContextOptions options) : DbContext(options)
    {
        /// <summary>A length for every string of the model.</summary>
        protected virtual int? EveryString => null;

        protected virtual void MapLedger(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder<string> ledger) { }

        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            if (EveryString is { } length)
                configurationBuilder.Properties<string>().HaveMaxLength(length);
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsyncResponseDurableFlows(flowIdCollation: Database.IsSqlServer() ? AsyncResponseFlowIdCollations.SqlServer : null);
            MapLedger(modelBuilder.Entity<DurableFlowStateRecord>().Property(record => record.StateJson));
        }
    }

    private sealed class LongStringsDbContext(DbContextOptions<LongStringsDbContext> options) : LedgerDbContext(options)
    {
        protected override int? EveryString => 8000;
    }

    private sealed class IntMaxLedgerDbContext(DbContextOptions<IntMaxLedgerDbContext> options) : LedgerDbContext(options)
    {
        protected override void MapLedger(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder<string> ledger) => ledger.HasMaxLength(int.MaxValue);
    }

    private sealed class TypedLedgerDbContext(DbContextOptions<TypedLedgerDbContext> options) : LedgerDbContext(options)
    {
        protected override int? EveryString => 256;

        protected override void MapLedger(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder<string> ledger) => ledger.HasColumnType("ntext");
    }

    private sealed class DeclaredLengthDbContext(DbContextOptions<DeclaredLengthDbContext> options) : LedgerDbContext(options)
    {
        protected override void MapLedger(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder<string> ledger) => ledger.HasColumnType("VARCHAR(256)");
    }

    private sealed class TempEfDatabase : IAsyncDisposable
    {
        private readonly TempSqliteFile _file = new();

        public async Task CreateSchemaAsync()
        {
            await using var context = new TestFlowDbContext(new DbContextOptionsBuilder<TestFlowDbContext>().UseSqlite(_file.ConnectionString).Options);
            await context.Database.EnsureCreatedAsync();
        }

        public ServiceProvider BuildProvider()
            => new ServiceCollection()
                .AddDbContextFactory<TestFlowDbContext>(options => options.UseSqlite(_file.ConnectionString))
                .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        public ValueTask DisposeAsync() => _file.DisposeAsync();
    }

    private sealed class TempSqliteFile : IAsyncDisposable
    {
        public string Path { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"ar-r69-stores-{Guid.NewGuid():N}.db");

        public string ConnectionString => $"Data Source={Path}";

        public async Task ExecuteAsync(string sql)
        {
            await using var connection = new SqliteConnection(ConnectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }

        public async Task<object?> ScalarAsync(string sql)
        {
            await using var connection = new SqliteConnection(ConnectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            return await command.ExecuteScalarAsync();
        }

        public ValueTask DisposeAsync()
        {
            SqliteConnection.ClearPool(new SqliteConnection(ConnectionString));
            foreach (var file in new[] { Path, Path + "-wal", Path + "-shm" })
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
