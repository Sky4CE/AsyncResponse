using AsyncResponse.DurableFlows.Oracle;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;
using FlowTable = AsyncResponse.IntegrationTests.Round69OracleStoreIntegrationTests.FlowTable;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The Oracle flow store for a user whose sessions start at SERIALIZABLE, and for one who has no rights on the table that a
/// public synonym leads to.
/// </summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round71OracleStoreIntegrationTests
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);

    /// <summary>
    /// A logon trigger puts every session at SERIALIZABLE. A checkpoint that meets the run's own renewal is then refused
    /// (ORA-08177) instead of waiting for it. Nothing of it was applied, so the store sends it again.
    /// </summary>
    [Fact]
    public async Task ACheckpointThatMeetsARenewal_Survives_WhereSessionsStartAtSerializable()
    {
        await using var user = await User.CreateAsync("DF_R71_ISO", "CREATE SESSION", "CREATE TABLE", "CREATE TRIGGER");
        await user.ExecuteAsync("CREATE OR REPLACE TRIGGER at_logon AFTER LOGON ON SCHEMA BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET ISOLATION_LEVEL = SERIALIZABLE'; END;");
        IFlowStateStore store = new OracleFlowStateStore(Options.Create(new OracleDurableFlowOptions { ConnectionString = user.ConnectionString, PruneInterval = TimeSpan.FromHours(1) }));
        Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        Assert.True(await store.TryAcquireLeaseAsync("run", "owner", Lease));

        // The renewal by hand, so that the two meet: its transaction is open when the checkpoint comes, and is committed under it.
        await using var connection = new OracleConnection(user.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = connection.BeginTransaction();
        await using (var renewal = connection.CreateCommand())
        {
            renewal.CommandText = "UPDATE asyncresponse_flow_state SET lease_expires_at_utc = lease_expires_at_utc + INTERVAL '1' MINUTE WHERE flow_id = 'run'";
            Assert.Equal(1, await renewal.ExecuteNonQueryAsync());
        }

        var state = CreateState("run");
        state.Revision = 1;
        var checkpoint = store.TryUpdateAsync("run", state, 0, Ttl, "owner");
        await EventuallyAsync(async () => Assert.Equal(1, await user.CountSessionsHeldUpAsync()));
        await transaction.CommitAsync();

        Assert.True(await checkpoint.WaitAsync(TimeSpan.FromSeconds(60)));
        Assert.Equal(1, (await store.LoadAsync("run"))?.Revision);
    }

    /// <summary>The synonym was there and the GRANT was forgotten. The host start said that the chain of synonyms was looping.</summary>
    [Fact]
    public async Task APublicSynonymForATableTheUserHasNoRightsOn_IsRefusedWithTheRightsItTakes()
    {
        await using var table = await FlowTable.CreateAsync("DF_R71_SYN");
        await table.ExecuteAsync(table.DocumentedStatements()[0]);
        var owner = new OracleConnectionStringBuilder(table.ConnectionString).UserID.ToUpperInvariant();
        await using var user = await User.CreateAsync("DF_R71_USR", "CREATE SESSION", "CREATE TABLE");
        await user.AdministerAsync($"CREATE PUBLIC SYNONYM {table.Name} FOR {owner}.{table.Name}");
        try
        {
            IFlowStateStore store = new OracleFlowStateStore(Options.Create(new OracleDurableFlowOptions { ConnectionString = user.ConnectionString, TableName = table.Name }));

            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => store.LoadAsync("run"));
            Assert.Contains($"grant the user SELECT, INSERT, UPDATE and DELETE on {owner}.{table.Name}", refusal.Message, StringComparison.Ordinal);
            // The host start says the same.
            await Assert.ThrowsAsync<InvalidOperationException>(() => ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None));

            await user.AdministerAsync($"GRANT SELECT, INSERT, UPDATE, DELETE ON {owner}.{table.Name} TO {user.Name}");
            Assert.True(await store.TryCreateAsync("run", CreateState("run"), Ttl));
        }
        finally
        {
            await user.AdministerAsync($"DROP PUBLIC SYNONYM {table.Name}");
        }
    }

    /// <summary>A user of the test's own, gone with it.</summary>
    private sealed class User : IAsyncDisposable
    {
        private readonly string _administrator;

        private User(string connectionString, string prefix)
        {
            Name = NewIdentifier(prefix, 24).ToUpperInvariant();
            // The container's own administrator (tests/AsyncResponse.IntegrationTests.AppHost).
            _administrator = new OracleConnectionStringBuilder(connectionString)
            {
                UserID = "system",
                Password = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_ORACLE_ADMIN_PASSWORD") ?? "AsyncResponse12345",
                Pooling = false
            }.ConnectionString;

            // For the throw-away container alone.
            Password = $"Aa1{Guid.NewGuid():N}"[..30];
            ConnectionString = new OracleConnectionStringBuilder(connectionString) { UserID = Name, Password = Password, Pooling = false }.ConnectionString;
        }

        public string Name { get; }

        public string ConnectionString { get; }

        private string Password { get; }

        public static async Task<User> CreateAsync(string prefix, params string[] rights)
        {
            var connectionString = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_ORACLE_CONNECTION_STRING");
            if (string.IsNullOrWhiteSpace(connectionString))
                Assert.Skip("Set ASYNCRESPONSE_ITEST_ORACLE_CONNECTION_STRING to run the Oracle durable-flow store tests.");

            var user = new User(connectionString, prefix);
            // The container takes minutes to open its database.
            await EventuallyAsync(() => user.AdministerAsync("SELECT 1 FROM dual"), TimeSpan.FromMinutes(3));
            await user.AdministerAsync(
                $"CREATE USER {user.Name} IDENTIFIED BY \"{user.Password}\" QUOTA UNLIMITED ON USERS",
                $"GRANT {string.Join(", ", rights)} TO {user.Name}");
            return user;
        }

        public Task ExecuteAsync(string statement) => RunAsync(ConnectionString, statement);

        public Task AdministerAsync(params string[] statements) => RunAsync(_administrator, statements);

        /// <summary>How many of the user's sessions wait for another one's lock.</summary>
        public async Task<int> CountSessionsHeldUpAsync()
        {
            await using var connection = new OracleConnection(_administrator);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"SELECT COUNT(*) FROM v$session WHERE username = '{Name}' AND blocking_session IS NOT NULL";
            return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
        }

        private static async Task RunAsync(string connectionString, params string[] statements)
        {
            await using var connection = new OracleConnection(connectionString);
            await connection.OpenAsync();
            foreach (var statement in statements)
            {
                await using var command = connection.CreateCommand();
                command.CommandText = statement;
                await command.ExecuteNonQueryAsync();
            }
        }

        // It cannot be dropped until the server has let go of its last session (ORA-01940).
        public ValueTask DisposeAsync() => new(EventuallyAsync(() => AdministerAsync($"DROP USER {Name} CASCADE")));
    }
}
