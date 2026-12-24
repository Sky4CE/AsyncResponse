using AsyncResponse.Conformance;
using Microsoft.Azure.Cosmos;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Two replicas with the same cron schedule on one flow store: every occurrence runs once. The unit suite
/// has the same test on SQLite.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70ScheduleIntegrationTests(DataBatchFixture fixture)
{
    [Theory]
    [InlineData(MatrixStore.PostgreSql)]
    [InlineData(MatrixStore.SqlServer)]
    [InlineData(MatrixStore.EFCore)]
    [InlineData(MatrixStore.MySql)]
    [InlineData(MatrixStore.MongoDb)]
    [InlineData(MatrixStore.DynamoDb)]
    public Task AScheduledOccurrence_RunsOnce(MatrixStore store)
        => MatrixScenarios.AScheduledOccurrenceRunsOnceAsync(store, fixture.Backends);
}

/// <inheritdoc cref="Round70ScheduleIntegrationTests"/>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round70ScheduleOracleCosmosIntegrationTests(OracleCosmosBatchFixture fixture)
{
    [Fact]
    public async Task AScheduledOccurrence_RunsOnce_OnOracle()
    {
        if (fixture.Backends.Oracle is { Length: > 0 } oracle)
            await OracleCosmosStoreContractTests.WaitForOracleAsync(oracle);
        await MatrixScenarios.AScheduledOccurrenceRunsOnceAsync(MatrixStore.Oracle, fixture.Backends);
    }

    [Fact]
    public async Task AScheduledOccurrence_RunsOnce_OnCosmos()
    {
        if (fixture.Backends.Cosmos is { Length: > 0 } cosmos)
        {
            using var client = new CosmosClient(cosmos, OracleCosmosStoreContractTests.GetCosmosClientOptions(cosmos));
            await OracleCosmosStoreContractTests.WaitForCosmosAsync(client);
        }

        await MatrixScenarios.AScheduledOccurrenceRunsOnceAsync(MatrixStore.Cosmos, fixture.Backends);
    }
}
