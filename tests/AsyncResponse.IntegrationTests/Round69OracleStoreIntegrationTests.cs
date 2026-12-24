using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.Oracle;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Transactions;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 (storesrel) against a real Oracle: a change behind a row lock ends and is not applied later, one
/// on a silent connection ends too, a host can start beside an open checkpoint, the startup DDL leaves the
/// caller's transaction alone, a wrong table refuses the host start, and the table that
/// docs/durable-flow-state-stores.md prints is all the store needs.
/// </summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round69OracleStoreIntegrationTests(OracleCosmosBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    /// <summary>
    /// An edit somebody left uncommitted. Oracle waits for a locked row without a limit, and ODP.NET's request
    /// to stop does not get through the container's port proxy, as it does not through many a firewall: each
    /// wake-up of the flow took one more worker until the lock was released. And a change that is given up
    /// while it stands in the queue must leave the queue as well: applied when the lock goes, a checkpoint
    /// would turn up long after its execution had ended.
    /// </summary>
    [Fact]
    public async Task AChangeBehindARowLock_EndsAtItsLimit_AndIsNotAppliedLater()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_TMO");
        var store = table.CreateStore();
        var state = CreateState("held");
        Assert.True(await store.TryCreateAsync("held", state, Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("held", "owner", Ttl));

        state.Revision = 1;
        Func<Task>[] changes =
        [
            () => store.TryRenewLeaseAsync("held", "owner", Ttl),
            () => store.TryUpdateAsync("held", state, 0, Ttl, "owner"),
            () => store.ReleaseLeaseAsync("held", "owner"),
            () => store.TryDeleteAsync("held")
        ];
        await using (await table.HoldAsync($"UPDATE {table.Name} SET updated_at_utc = updated_at_utc WHERE flow_id = 'held'"))
        {
            // The server ends the wait after 25 seconds, the driver after 30, the store after 55. The lock is
            // there until this test releases it.
            var endings = await Task.WhenAll(changes.Select(async change => await Record.ExceptionAsync(() => change().WaitAsync(TimeSpan.FromSeconds(45)))));
            Assert.All(endings, AssertEndedByALimit);
        }

        // They all queued for the row ahead of this renewal: one still in the queue would be applied by now.
        Assert.True(await store.TryRenewLeaseAsync("held", "owner", Ttl));
        Assert.Equal(0, (await store.LoadAsync("held"))?.Revision);
    }

    /// <summary>
    /// The connection goes silent under a statement, as it does when the server is gone or a firewall has
    /// forgotten the connection. Nobody answers the driver's request to stop either, so only the store's own
    /// limit ends the wait. The operations after it run on connections of their own. A long ledger travels as a
    /// temporary LOB, which the driver makes with synchronous calls, before it sends the statement.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChangeOnASilentConnection_EndsAtTheStoresOwnLimit(bool longLedger)
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_MUTE");
        await using var proxy = table.CreateProxy();
        var store = table.CreateStore(through: proxy);
        var state = CreateState("mute");
        Assert.True(await store.TryCreateAsync("mute", state, Ttl));

        state.Revision = 1;
        if (longLedger)
            state.Values = new Dictionary<string, string>(StringComparer.Ordinal) { ["text"] = new string('x', 40_000) };
        // The text of the ledger, two bytes a character, or a parameter that only the checkpoint's statement has.
        proxy.FreezeNext(longLedger ? "\0x\0x\0x\0x" : "expected_revision");
        // 5 seconds for the connection, 30 for the command, and 10. On another thread, or a call that blocks it
        // would block this test as well.
        var ending = await Record.ExceptionAsync(() => Task.Run(() => store.TryUpdateAsync("mute", state, 0, Ttl)).WaitAsync(TimeSpan.FromSeconds(60)));

        Assert.False(proxy.FreezePending);
        AssertEndedByALimit(ending);
        Assert.Equal(0, (await store.LoadAsync("mute"))?.Revision);
        Assert.True(await store.TryUpdateAsync("mute", state, 0, Ttl));
    }

    /// <summary>
    /// A checkpoint goes to the server in a PL/SQL block, whose own strings end at 32,767 bytes. A ledger is
    /// an <c>NCLOB</c> and has no such end: it grows with every step of its flow.
    /// </summary>
    [Fact]
    public async Task ACheckpointLongerThanAPlSqlString_IsStoredWhole()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_LONG");
        var store = table.CreateStore();
        var state = CreateState("long");
        Assert.True(await store.TryCreateAsync("long", state, Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("long", "owner", Ttl));

        // Around that end, counted in characters and in bytes (two each), and far beyond it.
        foreach (var length in new[] { 10_000, 16_384, 20_000, 32_600, 40_000, 1_000_000 })
        {
            var text = new string('x', length);
            state.Values = new Dictionary<string, string>(StringComparer.Ordinal) { ["text"] = text };
            state.Revision++;

            Assert.True(await store.TryUpdateAsync("long", state, state.Revision - 1, Ttl, "owner"));

            var stored = await store.LoadAsync("long");
            Assert.Equal(state.Revision, stored?.Revision);
            Assert.True(text == stored?.Values?["text"], $"A ledger with {length} characters of text came back changed.");
        }
    }

    /// <summary>
    /// The prune rides on a create, every few minutes on every host. An expired run somebody is working on, to
    /// revive it perhaps, must not hold up the create, nor take one more connection each time. Nor may it end
    /// the prune: the oldest row comes first in every batch, and one that is not full counts as the last.
    /// </summary>
    [Fact]
    public async Task APruneBesideALockedRow_DeletesTheOthers_AndWaitsForNobody()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_PRN");
        Assert.True(await table.CreateStore().TryCreateAsync("edited", CreateState("edited"), Ttl));
        await table.ExecuteAsync($"UPDATE {table.Name} SET expires_at_utc = SYS_EXTRACT_UTC(SYSTIMESTAMP) - INTERVAL '2' DAY");
        // Two batches and a half.
        await table.ExecuteAsync(
            $"""
            INSERT INTO {table.Name} (flow_id, state_json, expires_at_utc, updated_at_utc, revision)
            SELECT N'expired-' || LEVEL, TO_NCLOB('[]'), SYS_EXTRACT_UTC(SYSTIMESTAMP) - INTERVAL '1' DAY, SYS_EXTRACT_UTC(SYSTIMESTAMP), 0
            FROM dual CONNECT BY LEVEL <= 2500
            """);

        await using (await table.HoldAsync($"UPDATE {table.Name} SET updated_at_utc = updated_at_utc WHERE flow_id = 'edited'"))
        {
            // The first create of a store prunes. A wait for the locked row would last 25 seconds or more.
            var store = table.CreateStore(pruneBudget: TimeSpan.FromSeconds(30));
            Assert.True(await store.TryCreateAsync("new", CreateState("new"), Ttl).WaitAsync(TimeSpan.FromSeconds(20)));

            Assert.Equal(0, await table.CountAsync($"SELECT COUNT(*) FROM {table.Name} WHERE flow_id LIKE 'expired-%'"));
            Assert.Equal(1, await table.CountAsync($"SELECT COUNT(*) FROM {table.Name} WHERE flow_id = 'edited'"));
        }
    }

    /// <summary>
    /// The prune takes its batch from a cursor, which does not tell the optimizer that a batch is all it wants.
    /// Left to itself it may read a table of a million runs from end to end, every few minutes on every host,
    /// to find that none has expired. A hint with a mistake in it is ignored without a word, so this looks at the plan.
    /// </summary>
    [Fact]
    public async Task ThePrune_ReadsTheExpiryIndex_NotTheTable()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_PLAN");
        Assert.True(await table.CreateStore().TryCreateAsync("run", CreateState("run"), Ttl));
        var block = (string)typeof(OracleFlowStateStore).GetMethod("PruneSql", BindingFlags.Static | BindingFlags.NonPublic)!.Invoke(null, [table.Name])!;
        var query = Regex.Match(block, @"CURSOR \w+ IS\s+(?<query>SELECT .*?);", RegexOptions.Singleline).Groups["query"].Value;
        Assert.NotEmpty(query);

        Assert.Contains($"INDEX RANGE SCAN {table.Name}_EXPIRES_IDX", await table.ExplainAsync(query));
    }

    /// <summary>The server's or the driver's word, or the store's own, but not this test's.</summary>
    private static void AssertEndedByALimit(Exception? ending)
        => Assert.True(
            ending is OracleException || (ending is TimeoutException && ending.Message.StartsWith("The Oracle durable-flow store's ", StringComparison.Ordinal)),
            $"Expected the change to end at a limit of the server, the driver or the store. {(ending is null ? "It succeeded." : ending.ToString())}");

    /// <summary>
    /// <c>CREATE INDEX</c> asks for the table's lock before it finds its name taken, and does not wait for
    /// it: beside one open checkpoint every operation of a host that had just started failed with ORA-00054.
    /// </summary>
    [Fact]
    public async Task AHostThatStartsBesideAnOpenCheckpoint_CanUseTheStore()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_BUSY");
        Assert.True(await table.CreateStore().TryCreateAsync("busy", CreateState("busy"), Ttl));
        await using var checkpoint = await table.HoldAsync($"UPDATE {table.Name} SET updated_at_utc = updated_at_utc WHERE flow_id = 'busy'");

        Assert.NotNull(await table.CreateStore().LoadAsync("busy"));
    }

    /// <summary>The index serves the prune alone: that it cannot be built just now costs no flow anything.</summary>
    [Fact]
    public async Task AMissingIndexOnABusyTable_IsAWarning_NotAFailedOperation()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_IDX");
        Assert.True(await table.CreateStore().TryCreateAsync("busy", CreateState("busy"), Ttl));
        await table.ExecuteAsync($"DROP INDEX {table.Name}_EXPIRES_IDX");
        await using var checkpoint = await table.HoldAsync($"UPDATE {table.Name} SET updated_at_utc = updated_at_utc WHERE flow_id = 'busy'");
        var warnings = new Warnings();
        var store = table.CreateStore(logger: warnings);

        Assert.NotNull(await store.LoadAsync("busy"));
        Assert.Empty(warnings.Messages);
        // It is looked for ahead of a prune, which is what it is for.
        Assert.True(await store.TryCreateAsync("next", CreateState("next"), Ttl));

        Assert.Contains($"{table.Name}_EXPIRES_IDX", Assert.Single(warnings.Messages), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>DDL commits what its session has open. On the caller's session that was the caller's work, which then survived the caller's rollback.</summary>
    [Fact]
    public async Task TheStartupDdl_InACallersScope_DoesNotCommitTheCallersWork()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_SCP");
        await table.ExecuteAsync($"CREATE TABLE {table.Orders} (id NUMBER PRIMARY KEY)");

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await table.ExecuteAsync($"INSERT INTO {table.Orders} (id) VALUES (1)");
            Assert.True(await table.CreateStore().TryCreateAsync("kept", CreateState("kept"), Ttl));
            // No Complete(): the caller rolls back.
        }

        Assert.Equal(0, await table.CountAsync($"SELECT COUNT(*) FROM {table.Orders}"));
        Assert.NotNull(await table.CreateStore().LoadAsync("kept"));
    }

    [Theory]
    [InlineData("flow_id NVARCHAR2(400) NOT NULL PRIMARY KEY", "flow_id NVARCHAR2(400) NOT NULL", "no enabled unique key")]
    [InlineData("state_json NCLOB", "state_json NVARCHAR2(2000)", "state_json")]
    public async Task AWrongTable_FailsTheHostStart(string documented, string found, string named)
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_BAD");
        var script = table.DocumentedStatements();
        Assert.Contains(documented, script[0], StringComparison.Ordinal);
        await table.ExecuteAsync(script[0].Replace(documented, found, StringComparison.Ordinal));

        // The first operation refuses it, and the start begins with the same words. In this order the start
        // finds the server's catalog queries parsed: it gives up on a check that takes longer than five seconds.
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => table.CreateStore(autoCreateSchema: false).LoadAsync("run"));
        Assert.Contains(named, refusal.Message, StringComparison.Ordinal);
        Assert.StartsWith(
            refusal.Message,
            (await Assert.ThrowsAsync<InvalidOperationException>(() => table.StartHostAsync(autoCreateSchema: false))).Message,
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAbsentTable_DoesNotFailTheHostStart_AndIsNotCreatedByIt()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_NONE");

        await table.StartHostAsync(autoCreateSchema: false);
        await table.StartHostAsync(autoCreateSchema: true);

        Assert.Equal(0, await table.CountAsync($"SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = '{table.Name}'"));
    }

    /// <summary>The script on the page is all a manually managed schema needs, and leaves the default options nothing to create.</summary>
    [Fact]
    public async Task TheDocumentedTable_ServesTheStore()
    {
        await using var table = await FlowTable.CreateAsync("DF_R69_DOC");
        foreach (var statement in table.DocumentedStatements())
            await table.ExecuteAsync(statement);

        foreach (var autoCreateSchema in new[] { false, true })
        {
            await table.StartHostAsync(autoCreateSchema);
            var store = table.CreateStore(autoCreateSchema);

            // As long as the engine lets a flow id be, and not ASCII.
            var flowId = "ß漢-" + new string('f', DurableFlowOptions.MaxFlowIdLength - 3);
            var state = CreateState(flowId);
            Assert.True(await store.TryCreateAsync(flowId, state, Ttl));
            Assert.False(await store.TryCreateAsync(flowId, state, Ttl));
            Assert.True(await store.TryAcquireLeaseAsync(flowId, new string('l', 64), TimeSpan.FromMinutes(1)));
            state.Revision = 1;
            Assert.True(await store.TryUpdateAsync(flowId, state, 0, Ttl, new string('l', 64)));
            Assert.Equal(1, (await store.LoadAsync(flowId))?.Revision);
            Assert.True(await store.TryDeleteAsync(flowId));
        }
    }

    // ------------------------------------------------------------------------------- helpers

    /// <summary>A flow table that belongs to one test.</summary>
    internal sealed class FlowTable(string connectionString, string name) : IAsyncDisposable
    {
        public string Name { get; } = name;

        public string Orders => $"{Name}_O";

        /// <summary>The connection string of the schema's owner.</summary>
        public string ConnectionString => connectionString;

        public static async Task<FlowTable> CreateAsync(string prefix)
        {
            var connectionString = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_ORACLE_CONNECTION_STRING");
            if (string.IsNullOrWhiteSpace(connectionString))
                Assert.Skip("Set ASYNCRESPONSE_ITEST_ORACLE_CONNECTION_STRING to run the Oracle durable-flow store tests.");

            var table = new FlowTable(connectionString, NewIdentifier(prefix, 24).ToUpperInvariant());
            // The container takes minutes to open its database.
            await EventuallyAsync(() => table.CountAsync("SELECT COUNT(*) FROM DUAL"), TimeSpan.FromMinutes(3));
            return table;
        }

        /// <summary>A relay to the server that can go silent.</summary>
        public FaultProxy CreateProxy()
        {
            var (host, port, _) = Address(connectionString);
            return new FaultProxy(host, port);
        }

        /// <summary>Takes a data source of the form <c>host:port/service</c> apart.</summary>
        private static (string Host, int Port, string Service) Address(string connectionString)
        {
            var source = new OracleConnectionStringBuilder(connectionString).DataSource;
            var slash = source.IndexOf('/');
            var colon = source.LastIndexOf(':', slash);
            return (source[..colon], int.Parse(source[(colon + 1)..slash], CultureInfo.InvariantCulture), source[(slash + 1)..]);
        }

        public OracleFlowStateStore CreateStore(
            bool autoCreateSchema = true,
            ILogger<OracleFlowStateStore>? logger = null,
            FaultProxy? through = null,
            TimeSpan? pruneBudget = null)
            => new(
                Options.Create(new OracleDurableFlowOptions
                {
                    ConnectionString = through is null
                        ? connectionString
                        : new OracleConnectionStringBuilder(connectionString)
                        {
                            DataSource = $"{through.Host}:{through.Port}/{Address(connectionString).Service}",
                            ConnectionTimeout = 5
                        }.ConnectionString,
                    TableName = Name,
                    AutoCreateSchema = autoCreateSchema,
                    PruneInterval = TimeSpan.FromHours(1),
                    PruneBudget = pruneBudget ?? TimeSpan.FromSeconds(2)
                }),
                logger);

        /// <summary>Starts and stops a host whose flow store is this table.</summary>
        public async Task StartHostAsync(bool autoCreateSchema)
        {
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithOracleDurableFlows(options =>
            {
                options.ConnectionString = connectionString;
                options.TableName = Name;
                options.AutoCreateSchema = autoCreateSchema;
            });
            using var host = builder.Build();
            await host.StartAsync();
            await host.StopAsync();
        }

        /// <summary>The statements docs/durable-flow-state-stores.md prints for Oracle, for this test's table.</summary>
        public string[] DocumentedStatements()
        {
            var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", "durable-flow-state-stores.md"));
            var table = text.IndexOf("CREATE TABLE ", text.IndexOf("\n### Oracle\n", StringComparison.Ordinal), StringComparison.Ordinal);
            var start = text.LastIndexOf("```sql\n", table, StringComparison.Ordinal) + "```sql\n".Length;
            var statements = text[start..text.IndexOf("```", start, StringComparison.Ordinal)]
                .Replace("ASYNCRESPONSE_FLOW_STATE", Name, StringComparison.Ordinal)
                .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            Assert.Equal(2, statements.Length);
            return statements;
        }

        /// <summary>Runs a statement on a session of its own and leaves its transaction open until the result is disposed.</summary>
        public async Task<IAsyncDisposable> HoldAsync(string sql)
        {
            var connection = new OracleConnection(connectionString);
            await connection.OpenAsync();
            var transaction = connection.BeginTransaction();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            Assert.Equal(1, await command.ExecuteNonQueryAsync());
            return new OpenWork(connection, transaction);
        }

        /// <summary>The steps of a query's plan, as "operation options object".</summary>
        public async Task<List<string>> ExplainAsync(string query)
        {
            // The plan table keeps its rows for the session that wrote them.
            await using var connection = new OracleConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"EXPLAIN PLAN SET STATEMENT_ID = '{Name}' FOR {query}";
            await command.ExecuteNonQueryAsync();
            command.CommandText = $"SELECT operation || ' ' || options || ' ' || object_name FROM plan_table WHERE statement_id = '{Name}' ORDER BY id";
            await using var reader = await command.ExecuteReaderAsync();
            var steps = new List<string>();
            while (await reader.ReadAsync())
                steps.Add(reader.GetString(0));
            return steps;
        }

        public async Task ExecuteAsync(string sql)
        {
            await using var connection = new OracleConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }

        public async Task<int> CountAsync(string sql)
        {
            await using var connection = new OracleConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            return Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var table in new[] { Name, Orders })
            {
                try
                {
                    await ExecuteAsync($"DROP TABLE {table} PURGE");
                }
                catch (OracleException ex) when (ex.Number == 942)
                {
                    // Never created.
                }
            }
        }
    }

    private sealed class OpenWork(OracleConnection connection, OracleTransaction transaction) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await transaction.RollbackAsync();
            await transaction.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    internal sealed class Warnings : ILogger<OracleFlowStateStore>
    {
        private readonly ConcurrentQueue<string> _messages = new();

        public IReadOnlyCollection<string> Messages => _messages;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                _messages.Enqueue(formatter(state, exception));
        }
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
