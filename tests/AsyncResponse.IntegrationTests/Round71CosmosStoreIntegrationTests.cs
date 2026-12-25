using System.Net;
using AsyncResponse.DurableFlows.Cosmos;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Options;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.IntegrationTests;

/// <summary>Round 71 against a real Cosmos DB endpoint and the real SDK: which flow ids a client in gateway mode can address.</summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round71CosmosStoreIntegrationTests(OracleCosmosBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    /// <summary>The emulator serves 503s until its database is up, which outlasts the default on a cold runner.</summary>
    private static readonly TimeSpan StoreReadyBudget = TimeSpan.FromMinutes(3);

    /// <summary>
    /// The SDK puts an id into the address of a request without escaping it once more. A create has the id in its body and
    /// goes through all the same, so an id that the address changes has to be refused before that, and no other one.
    /// </summary>
    [Fact]
    public async Task Cosmos_InGatewayMode_EveryRunThatIsCreated_CanBeReadAgain()
    {
        var connectionString = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_COSMOS_CONNECTION_STRING");
        if (string.IsNullOrWhiteSpace(connectionString))
            Assert.Skip("Set ASYNCRESPONSE_ITEST_COSMOS_CONNECTION_STRING to run the Cosmos DB durable-flow store tests.");

        var clientOptions = OracleCosmosStoreContractTests.GetCosmosClientOptions(connectionString);
        clientOptions.ConnectionMode = ConnectionMode.Gateway;
        using var client = new CosmosClient(connectionString, clientOptions);
        await EventuallyAsync(async () => _ = await client.ReadAccountAsync(), StoreReadyBudget);
        var databaseName = NewIdentifier("df_cosmos_ids", 63);
        try
        {
            using var store = new CosmosFlowStateStore(client, Options.Create(new CosmosDurableFlowOptions
            {
                DatabaseName = databaseName,
                ContainerName = "flow_state",
                // The emulator's account default is Eventual, which the store refuses.
                AllowUnsafeAccountConfiguration = clientOptions.LimitToEndpoint
            }));

            foreach (var flowId in new[] { "a%2Fb", "100%25", "%E9%B1%80", ".", ".." })
                await Assert.ThrowsAsync<ArgumentException>(() => store.TryCreateAsync(flowId, CreateState(flowId), Ttl));

            foreach (var flowId in new[] { "plain", "100%", "5%-off", "%zz", "a..b", "ship-.." })
            {
                Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), Ttl), flowId);
                Assert.Equal(flowId, (await store.LoadAsync(flowId))?.FlowId);
                Assert.True(await store.TryAcquireLeaseAsync(flowId, "owner", TimeSpan.FromMinutes(1)), flowId);
                Assert.True(await store.TryDeleteAsync(flowId), flowId);
            }
        }
        finally
        {
            try
            {
                await client.GetDatabase(databaseName).DeleteAsync();
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
            }
        }
    }
}
