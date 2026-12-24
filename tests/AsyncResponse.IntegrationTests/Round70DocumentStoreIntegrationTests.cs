using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.MongoDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 70 against a real MongoDB: calls of the flow store on a connection that falls silent, and what the server
/// itself says about the indexes that keep the store's TTL index out.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70DocumentStoreIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The connection of a call falls silent, as one does that a firewall forgot: the command never arrives and nothing
    /// comes back. The driver alone waits until the operating system gives up. The store gives the call up, on a connection
    /// that is not used again, and the same call goes through at the next try.
    /// </summary>
    [Fact]
    public async Task Mongo_ACallOnASilentConnection_IsGivenUp_AndTheNextOneGoesThrough()
    {
        var url = new MongoUrlBuilder(Fixture.MongoDbConnectionString) { WTimeout = TimeSpan.FromSeconds(2) };
        await using var proxy = new FaultProxy(url.Server.Host, url.Server.Port);
        url.Server = new MongoServerAddress(proxy.Host, proxy.Port);
        url.DirectConnection = true;
        using var client = new MongoClient(url.ToMongoUrl());
        await WithDatabaseAsync("df_mongo_dead", async databaseName =>
        {
            using var store = new MongoDbFlowStateStore(client.GetDatabase(databaseName), Options.Create(new MongoDbDurableFlowOptions()))
            {
                CommandTimeLimit = TimeSpan.FromSeconds(3)
            };
            var ledger = CreateState("silent");
            Assert.True(await store.TryCreateAsync("silent", ledger, TimeSpan.FromMinutes(5)));
            Assert.True(await store.TryAcquireLeaseAsync("silent", "mine", TimeSpan.FromMinutes(1)));

            // A write has the 2 s of its wtimeout on top.
            await AssertGivenUpAsync("update", "5s", () => store.TryRenewLeaseAsync("silent", "mine", TimeSpan.FromMinutes(1)));
            Assert.True(await store.TryRenewLeaseAsync("silent", "mine", TimeSpan.FromMinutes(1)).WaitAsync(HangGuard));

            ledger.Revision = 1;
            await AssertGivenUpAsync("update", "5s", () => store.TryUpdateAsync("silent", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine"));
            Assert.True(await store.TryUpdateAsync("silent", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine").WaitAsync(HangGuard));

            await AssertGivenUpAsync("find", "3s", () => store.LoadAsync("silent"));
            Assert.Equal(1, (await store.LoadAsync("silent").WaitAsync(HangGuard))!.Revision);
        });

        async Task AssertGivenUpAsync(string command, string limit, Func<Task> call)
        {
            proxy.FreezeNext(command);
            var lapsed = await Assert.ThrowsAsync<TimeoutException>(() => call().WaitAsync(HangGuard));
            Assert.False(proxy.FreezePending, $"The {command} did not go over the silent connection.");
            Assert.Contains($"did not finish within {limit}", lapsed.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The store refuses a plain index on the expiry at host start because MongoDB refuses the TTL index beside it: here is
    /// the server's own answer. With the index gone the store creates its own.
    /// </summary>
    [Fact]
    public async Task Mongo_APlainIndexOnTheExpiry_KeepsTheTtlIndexOut_AndFailsTheHostStart()
    {
        await WithDatabaseAsync("df_mongo_plain", async databaseName =>
        {
            using var client = new MongoClient(Fixture.MongoDbConnectionString);
            var database = client.GetDatabase(databaseName);
            var flows = database.GetCollection<BsonDocument>("flow_state");
            await flows.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(ByExpiry));
            Assert.Equal(85, (await Assert.ThrowsAsync<MongoCommandException>(
                () => flows.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(ByExpiry, new CreateIndexOptions { Name = "ttl", ExpireAfter = TimeSpan.Zero })))).Code);

            await AssertRefusedAsync(() => StartHostAsync(database, autoCreateIndexes: true), "'expires_at_utc_1' can keep one from being created");
            await AssertRefusedAsync(() => StartHostAsync(database, autoCreateIndexes: false), "'expires_at_utc_1' can keep one from being created");
            await AssertRefusedAsync(() => FirstOperationAsync(database), "'expires_at_utc_1' can keep one from being created");

            await flows.Indexes.DropOneAsync("expires_at_utc_1");
            await StartHostAsync(database, autoCreateIndexes: true);
            await FirstOperationAsync(database);
            Assert.Equal(["_id_", "flow_state_expires_idx"], await IndexNamesAsync(flows));
        });
    }

    /// <summary>
    /// A TTL index with a filter leaves the ledgers outside it for ever, so it is no substitute for a complete one, and the
    /// store says so whoever is to create that. With a complete one beside it, which MongoDB 5.0 and later take, both are fine.
    /// </summary>
    [Fact]
    public async Task Mongo_AFilteredTtlIndex_IsNoSubstituteForACompleteOne()
    {
        await WithDatabaseAsync("df_mongo_filtered", async databaseName =>
        {
            using var client = new MongoClient(Fixture.MongoDbConnectionString);
            var database = client.GetDatabase(databaseName);
            var flows = database.GetCollection<BsonDocument>("flow_state");
            await flows.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(ByExpiry, new CreateIndexOptions<BsonDocument>
            {
                Name = "filtered",
                ExpireAfter = TimeSpan.Zero,
                PartialFilterExpression = new BsonDocument("revision", new BsonDocument("$gt", 5))
            }));

            await AssertRefusedAsync(() => StartHostAsync(database, autoCreateIndexes: true), "partialFilterExpression");
            await AssertRefusedAsync(() => StartHostAsync(database, autoCreateIndexes: false), "'filtered' can keep one from being created");

            await flows.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(ByExpiry, new CreateIndexOptions { Name = "complete", ExpireAfter = TimeSpan.Zero }));
            await StartHostAsync(database, autoCreateIndexes: false);
            await StartHostAsync(database, autoCreateIndexes: true);
            await FirstOperationAsync(database);
            Assert.Equal(["_id_", "complete", "filtered"], await IndexNamesAsync(flows));
        });
    }

    // ------------------------------------------------------------------------------- helpers

    private static readonly IndexKeysDefinition<BsonDocument> ByExpiry = Builders<BsonDocument>.IndexKeys.Ascending("expires_at_utc");

    private static async Task<string[]> IndexNamesAsync(IMongoCollection<BsonDocument> collection)
    {
        using var cursor = await collection.Indexes.ListAsync();
        return [.. (await cursor.ToListAsync()).Select(static index => index["name"].AsString).Order(StringComparer.Ordinal)];
    }

    private static async Task FirstOperationAsync(IMongoDatabase database)
    {
        using var store = new MongoDbFlowStateStore(database, Options.Create(new MongoDbDurableFlowOptions { CollectionName = "flow_state" }));
        Assert.Null(await store.LoadAsync("nobody"));
    }

    /// <summary>What a host start runs of the library's checks, the store built by its own registration.</summary>
    private static async Task StartHostAsync(IMongoDatabase database, bool autoCreateIndexes)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(database);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithMongoDbDurableFlows(options =>
            {
                options.CollectionName = "flow_state";
                options.AutoCreateIndexes = autoCreateIndexes;
            });
        await using var provider = services.BuildServiceProvider();
        await provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);
    }

    private static async Task AssertRefusedAsync(Func<Task> action, string reason)
        => Assert.Contains(reason, (await Assert.ThrowsAsync<InvalidOperationException>(action)).Message, StringComparison.Ordinal);

    private async Task WithDatabaseAsync(string prefix, Func<string, Task> test)
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        await EventuallyAsync(async () => await (await client.ListDatabaseNamesAsync()).AnyAsync());
        var databaseName = NewIdentifier(prefix, 63);
        try
        {
            await test(databaseName);
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }
}
