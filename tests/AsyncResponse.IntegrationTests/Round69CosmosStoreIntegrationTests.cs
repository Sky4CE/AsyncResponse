using System.Net;
using System.Text.Json;
using AsyncResponse.DurableFlows.Cosmos;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Options;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 against a real Cosmos DB endpoint: a checkpoint that reaches the service twice, and a lease
/// release through a host serializer that cannot write a null.
/// </summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round69CosmosStoreIntegrationTests(OracleCosmosBatchFixture fixture) : IntegrationTestBase(fixture)
{
    /// <summary>The emulator serves 503s until its database is up, which outlasts the default on a cold runner.</summary>
    private static readonly TimeSpan StoreReadyBudget = TimeSpan.FromMinutes(3);

    /// <summary>
    /// What the SDK's gateway mode does after a dropped connection, done here on the wire: the replace
    /// goes out twice, and only the second answer (412, the first copy moved the ETag) comes back. Red
    /// before: the store answers "lost race" for the ledger it has just written.
    /// </summary>
    [Fact]
    public async Task Cosmos_ACheckpointThatArrivesTwice_IsReportedAsWritten()
    {
        var network = new RepeatingHandler();
        await WithStoreAsync("df_cosmos_resent", options => options.HttpClientFactory = () => new HttpClient(network, disposeHandler: false), async (store, _) =>
        {
            var ledger = CreateState("resent");
            Assert.True(await store.TryCreateAsync("resent", ledger, TimeSpan.FromMinutes(5)));
            Assert.True(await store.TryAcquireLeaseAsync("resent", "mine", TimeSpan.FromMinutes(1)));

            ledger.Revision = 1;
            ledger.LastMessage = "breadcrumb";
            network.RepeatTheNextReplace();
            var written = await store.TryUpdateAsync("resent", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine");

            Assert.Equal([HttpStatusCode.OK, HttpStatusCode.PreconditionFailed], network.Answers);
            Assert.Equal("breadcrumb", (await store.LoadAsync("resent"))!.LastMessage);
            Assert.True(written, "the store reported its own stored checkpoint as a lost race");

            // The execution goes on from it.
            ledger.Revision = 2;
            Assert.True(await store.TryUpdateAsync("resent", ledger, expectedRevision: 1, TimeSpan.FromMinutes(5), "mine"));
        });
    }

    /// <summary>
    /// Red before: the release failed in the client, before anything was sent, and the next worker waited
    /// the lease out. The fields are removed from the document now, as a ledger never leased has none.
    /// </summary>
    [Fact]
    public async Task Cosmos_AReleaseThroughASerializerThatCannotWriteNull_FreesTheLease()
    {
        await WithStoreAsync("df_cosmos_null", options => options.Serializer = new RuntimeTypeSerializer(), async (store, container) =>
        {
            Assert.True(await store.TryCreateAsync("leased", CreateState("leased"), TimeSpan.FromMinutes(5)));
            Assert.True(await store.TryAcquireLeaseAsync("leased", "mine", TimeSpan.FromMinutes(1)));
            Assert.Equal("mine", (await store.ObserveLeaseAsync("leased"))!.LeaseId);

            await store.ReleaseLeaseAsync("leased", "mine");

            Assert.Same(FlowLeaseObservation.Unheld, await store.ObserveLeaseAsync("leased"));
            using (var read = await container.ReadItemStreamAsync("leased", new PartitionKey("leased")))
            using (var document = await JsonDocument.ParseAsync(read.Content))
            {
                Assert.False(document.RootElement.TryGetProperty("leaseId", out _));
                Assert.False(document.RootElement.TryGetProperty("leaseExpiresAtUtc", out _));
            }

            Assert.True(await store.TryAcquireLeaseAsync("leased", "next", TimeSpan.FromMinutes(1)));
        });
    }

    private static async Task WithStoreAsync(string prefix, Action<CosmosClientOptions> configure, Func<IFlowStateStore, Container, Task> test)
    {
        var connectionString = Environment.GetEnvironmentVariable("ASYNCRESPONSE_ITEST_COSMOS_CONNECTION_STRING");
        if (string.IsNullOrWhiteSpace(connectionString))
            Assert.Skip("Set ASYNCRESPONSE_ITEST_COSMOS_CONNECTION_STRING to run the Cosmos DB durable-flow store tests.");

        var emulator = connectionString.Contains("localhost", StringComparison.OrdinalIgnoreCase) || connectionString.Contains("127.0.0.1", StringComparison.Ordinal);
        var clientOptions = new CosmosClientOptions
        {
            ConnectionMode = ConnectionMode.Gateway,
            LimitToEndpoint = emulator,
            HttpClientFactory = static () => new HttpClient(AcceptAnyCertificate())
        };
        configure(clientOptions);
        using var client = new CosmosClient(connectionString, clientOptions);
        await EventuallyAsync(async () => _ = await client.ReadAccountAsync(), StoreReadyBudget);

        var databaseName = NewIdentifier(prefix, 63);
        try
        {
            using var store = new CosmosFlowStateStore(client, Options.Create(new CosmosDurableFlowOptions
            {
                DatabaseName = databaseName,
                ContainerName = "flow_state",
                // The emulator's account default is Eventual, which the store refuses.
                AllowUnsafeAccountConfiguration = emulator
            }));
            await test(store, client.GetContainer(databaseName, "flow_state"));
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

    /// <summary>The emulator's certificate is its own.</summary>
    private static HttpClientHandler AcceptAnyCertificate() => new()
    {
        ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator
    };

    /// <summary>Delivers one replace twice and hands back the second answer only.</summary>
    private sealed class RepeatingHandler() : DelegatingHandler(AcceptAnyCertificate())
    {
        private int _armed;

        /// <summary>What the service answered to the two copies.</summary>
        public List<HttpStatusCode> Answers { get; } = [];

        public void RepeatTheNextReplace() => Volatile.Write(ref _armed, 1);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != HttpMethod.Put || Interlocked.Exchange(ref _armed, 0) == 0)
                return await base.SendAsync(request, cancellationToken);

            var body = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
            using (var first = await base.SendAsync(Copy(request, body), cancellationToken))
                Answers.Add(first.StatusCode);

            var second = await base.SendAsync(Copy(request, body), cancellationToken);
            Answers.Add(second.StatusCode);
            return second;
        }

        private static HttpRequestMessage Copy(HttpRequestMessage request, byte[] body)
        {
            var copy = new HttpRequestMessage(request.Method, request.RequestUri)
            {
                Version = request.Version,
                VersionPolicy = request.VersionPolicy,
                Content = new ByteArrayContent(body)
            };
            foreach (var header in request.Headers)
                copy.Headers.TryAddWithoutValidation(header.Key, header.Value);
            foreach (var header in request.Content!.Headers)
                copy.Content.Headers.TryAddWithoutValidation(header.Key, header.Value);
            return copy;
        }
    }

    /// <summary>A System.Text.Json serializer that writes each object as its runtime type, so it has none to write for a null.</summary>
    private sealed class RuntimeTypeSerializer : CosmosSerializer
    {
        public override T FromStream<T>(Stream stream)
        {
            using (stream)
                return JsonSerializer.Deserialize<T>(stream)!;
        }

        public override Stream ToStream<T>(T input)
            => new MemoryStream(JsonSerializer.SerializeToUtf8Bytes(input, input!.GetType()));
    }
}
