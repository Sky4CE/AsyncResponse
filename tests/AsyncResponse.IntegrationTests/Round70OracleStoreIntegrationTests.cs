using AsyncResponse.DurableFlows.Oracle;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using FlowTable = AsyncResponse.IntegrationTests.Round69OracleStoreIntegrationTests.FlowTable;
using Warnings = AsyncResponse.IntegrationTests.Round69OracleStoreIntegrationTests.Warnings;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The Oracle flow store behind a public synonym, with data rights only, and with a renewal that meets a locked row.
/// </summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round70OracleStoreIntegrationTests
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The table is another user's, with a PUBLIC synonym of its name in front of it, and without the expiry index.
    /// This user may create tables, but gets by with the rights on the rows: no second, empty table takes the name
    /// over, and no operation fails for the want of an index.
    /// </summary>
    [Fact]
    public async Task ATableBehindAPublicSynonym_IsUsedAsItIs()
    {
        await using var table = await FlowTable.CreateAsync("DF_R70_PUB");
        await table.ExecuteAsync(table.DocumentedStatements()[0]);
        await using var reader = await OtherUser.CreateAsync(table);
        var warnings = new Warnings();
        IFlowStateStore store = new OracleFlowStateStore(
            Options.Create(new OracleDurableFlowOptions { ConnectionString = reader.ConnectionString, TableName = table.Name, PruneInterval = TimeSpan.Zero }),
            warnings);

        Assert.Null(await store.LoadAsync("run"));
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryCreateAsync("another", CreateState("another"), Ttl));
        Assert.NotNull(await store.LoadAsync("run"));

        Assert.Equal(2, await table.CountAsync($"SELECT COUNT(*) FROM {table.Name}"));
        Assert.Equal(0, await reader.CountOwnTablesAsync(table.Name));
        Assert.Contains($"{table.Name}_EXPIRES_IDX", Assert.Single(warnings.Messages), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// An ordinary change waits 25 seconds for a locked row. A renewal that did would leave a lease of 15 seconds no
    /// second attempt.
    /// </summary>
    [Fact]
    public async Task ARenewalThatMeetsALockedRow_LeavesTimeForAnother()
    {
        await using var table = await FlowTable.CreateAsync("DF_R70_REN");
        var store = table.CreateStore();
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", TimeSpan.FromMinutes(1)));

        await using (await table.HoldAsync($"UPDATE {table.Name} SET updated_at_utc = updated_at_utc WHERE flow_id = 'run'"))
        {
            var ending = await Record.ExceptionAsync(() => store.TryRenewLeaseAsync("run", "owner", TimeSpan.FromSeconds(15)).WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.True(
                ending is OracleException || (ending is TimeoutException && ending.Message.StartsWith("The Oracle durable-flow store's ", StringComparison.Ordinal)),
                $"The renewal did not end at a limit of its own: {ending}");
        }

        Assert.True(await store.TryRenewLeaseAsync("run", "owner", TimeSpan.FromSeconds(15)));
    }

    /// <summary>A server that has no such run says so, and what it is: the primary.</summary>
    [Fact]
    public async Task ThePrimary_IsBelieved_WhenItHasNoSuchRun()
    {
        await using var table = await FlowTable.CreateAsync("DF_R70_NO");
        IFlowStateStore store = table.CreateStore();

        Assert.Null(await store.LoadAsync("missing"));
        Assert.Null(await store.LoadCurrentAsync("missing"));
        Assert.Null((await store.ObserveLeaseAsync("missing"))!.LeaseId);
        Assert.False(await store.TryRenewLeaseAsync("missing", "owner", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryDeleteAsync("missing"));

        Assert.True(await store.TryCreateAsync("there", CreateState("there"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("there", "owner", TimeSpan.FromMinutes(1)));
        Assert.NotNull(await store.LoadCurrentAsync("there"));
        Assert.Equal("owner", (await store.ObserveLeaseAsync("there"))?.LeaseId);
    }

    /// <summary>A user of the test's own, with the rights a flow store needs on another user's table, and a PUBLIC synonym for that.</summary>
    private sealed class OtherUser : IAsyncDisposable
    {
        private readonly string _administrator;
        private readonly string _name;
        private readonly string _synonym;

        private OtherUser(FlowTable table)
        {
            // The container's own administrator (tests/AsyncResponse.IntegrationTests.AppHost).
            _administrator = new OracleConnectionStringBuilder(table.ConnectionString)
            {
                UserID = "system",
                Password = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_ORACLE_ADMIN_PASSWORD") ?? "AsyncResponse12345",
                Pooling = false
            }.ConnectionString;
            _name = $"{table.Name}_U";
            _synonym = table.Name;

            // For the throw-away container alone, and gone with the test.
            var password = $"Aa1{Guid.NewGuid():N}"[..30];
            Password = password;
            ConnectionString = new OracleConnectionStringBuilder(table.ConnectionString) { UserID = _name, Password = password, Pooling = false }.ConnectionString;
        }

        public string ConnectionString { get; }

        private string Password { get; }

        public static async Task<OtherUser> CreateAsync(FlowTable table)
        {
            var user = new OtherUser(table);
            var owner = new OracleConnectionStringBuilder(table.ConnectionString).UserID.ToUpperInvariant();
            await user.AdministerAsync(
                $"CREATE USER {user._name} IDENTIFIED BY \"{user.Password}\" QUOTA UNLIMITED ON USERS",
                $"GRANT CREATE SESSION, CREATE TABLE TO {user._name}",
                $"GRANT SELECT, INSERT, UPDATE, DELETE ON {owner}.{table.Name} TO {user._name}",
                $"CREATE PUBLIC SYNONYM {user._synonym} FOR {owner}.{table.Name}");
            return user;
        }

        public async Task<int> CountOwnTablesAsync(string table)
        {
            await using var connection = new OracleConnection(ConnectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = '{table}'";
            return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
        }

        private async Task AdministerAsync(params string[] statements)
        {
            await using var connection = new OracleConnection(_administrator);
            await connection.OpenAsync();
            foreach (var statement in statements)
            {
                await using var command = connection.CreateCommand();
                command.CommandText = statement;
                await command.ExecuteNonQueryAsync();
            }
        }

        // The user first: it cannot be dropped until the server has let go of its last session (ORA-01940).
        public ValueTask DisposeAsync()
            => new(EventuallyAsync(() => AdministerAsync($"DROP USER {_name} CASCADE", $"DROP PUBLIC SYNONYM {_synonym}")));
    }
}
