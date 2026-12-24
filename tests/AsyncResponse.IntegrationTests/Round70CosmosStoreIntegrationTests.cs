using System.Net;
using System.Text;
using AsyncResponse.DurableFlows.Cosmos;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 70 against a real Cosmos DB endpoint and the real SDK: containers the store refuses at host start, and
/// throttling that outlasts the SDK's own tries.
/// </summary>
[Collection(OracleCosmosCollection.Name)]
[Trait(Batches.Trait, Batches.OracleCosmos)]
public sealed class Round70CosmosStoreIntegrationTests(OracleCosmosBatchFixture fixture) : IntegrationTestBase(fixture)
{
    /// <summary>The emulator serves 503s until its database is up, which outlasts the default on a cold runner.</summary>
    private static readonly TimeSpan StoreReadyBudget = TimeSpan.FromMinutes(3);

    /// <summary>Each of these lets every flow start be accepted and its job fail, unless the host start says so.</summary>
    [Fact]
    public async Task Cosmos_AContainerTheStoreRefuses_FailsTheHostStart()
    {
        await WithClientAsync("df_cosmos_start", static _ => { }, async (client, databaseName, emulator) =>
        {
            Task StartAsync(string container, bool autoCreateContainer) => StartHostAsync(client, options =>
            {
                options.DatabaseName = databaseName;
                options.ContainerName = container;
                options.AutoCreateContainer = autoCreateContainer;
                // The emulator's account default is Eventual, which the store refuses.
                options.AllowUnsafeAccountConfiguration = emulator;
            });

            await AssertRefusedAsync(() => StartAsync("flow_state", autoCreateContainer: false), "does not exist"); // nor does its database

            Database database = await client.CreateDatabaseAsync(databaseName);
            await AssertRefusedAsync(() => StartAsync("flow_state", autoCreateContainer: false), "does not exist");

            await database.CreateContainerAsync(new ContainerProperties("without_ttl", "/flowId"));
            await AssertRefusedAsync(() => StartAsync("without_ttl", autoCreateContainer: false), "does not have TTL enabled");
            await AssertRefusedAsync(() => StartAsync("without_ttl", autoCreateContainer: true), "does not have TTL enabled");

            await database.CreateContainerAsync(new ContainerProperties("other_key", "/tenant") { DefaultTimeToLive = -1 });
            await AssertRefusedAsync(() => StartAsync("other_key", autoCreateContainer: false), "uses partition key '/tenant'");

            // A missing one is no refusal while the store may create it, and the host start does not create it.
            await StartAsync("flow_state", autoCreateContainer: true);
            var missing = await Assert.ThrowsAsync<CosmosException>(() => database.GetContainer("flow_state").ReadContainerAsync());
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);

            await database.CreateContainerAsync(new ContainerProperties("flow_state", "/flowId") { DefaultTimeToLive = -1 });
            await StartAsync("flow_state", autoCreateContainer: false);
        });
    }

    /// <summary>
    /// The service answers 429 more often than the SDK is told to repeat a request, and then the SDK passes it on. The
    /// checkpoint is written all the same, and the load after it finds the ledger.
    /// </summary>
    [Fact]
    public async Task Cosmos_ARequestThatStaysThrottledPastTheSdksOwnTries_IsMadeAgain()
    {
        var network = new ThrottlingHandler();
        await WithClientAsync(
            "df_cosmos_busy",
            options =>
            {
                options.HttpClientFactory = () => new HttpClient(network, disposeHandler: false);
                options.MaxRetryAttemptsOnRateLimitedRequests = 2;
            },
            async (client, databaseName, emulator) =>
            {
                using var store = new CosmosFlowStateStore(client, Options.Create(new CosmosDurableFlowOptions
                {
                    DatabaseName = databaseName,
                    ContainerName = "flow_state",
                    AllowUnsafeAccountConfiguration = emulator
                }));
                var ledger = CreateState("busy");
                Assert.True(await store.TryCreateAsync("busy", ledger, TimeSpan.FromMinutes(5)));
                Assert.True(await store.TryAcquireLeaseAsync("busy", "mine", TimeSpan.FromMinutes(1)));

                // The SDK's three tries, and one more after them.
                network.Throttle(HttpMethod.Put, requests: 4);
                ledger.Revision = 1;
                Assert.True(await store.TryUpdateAsync("busy", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine"));
                Assert.Equal(0, network.Left);

                network.Throttle(HttpMethod.Get, requests: 4);
                Assert.Equal(1, (await store.LoadAsync("busy"))!.Revision);
                Assert.Equal(0, network.Left);
            });
    }

    // ------------------------------------------------------------------------------- helpers

    /// <summary>What a host start runs of the library's checks, the store built by its own registration.</summary>
    private static async Task StartHostAsync(CosmosClient client, Action<CosmosDurableFlowOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(client);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithCosmosDurableFlows(configure);
        await using var provider = services.BuildServiceProvider();
        await provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);
    }

    private static async Task AssertRefusedAsync(Func<Task> start, string reason)
        => Assert.Contains(reason, (await Assert.ThrowsAsync<InvalidOperationException>(start)).Message, StringComparison.Ordinal);

    private static async Task WithClientAsync(string prefix, Action<CosmosClientOptions> configure, Func<CosmosClient, string, bool, Task> test)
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
            await test(client, databaseName, emulator);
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

    /// <summary>Answers requests for a document as the service does for a container over its throughput, without passing them on.</summary>
    private sealed class ThrottlingHandler() : DelegatingHandler(AcceptAnyCertificate())
    {
        private HttpMethod? _method;
        private int _left;

        /// <summary>How many of the requests to throttle have not come yet.</summary>
        public int Left => Math.Max(Volatile.Read(ref _left), 0);

        public void Throttle(HttpMethod method, int requests)
        {
            _method = method;
            Volatile.Write(ref _left, requests);
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != _method
                || !request.RequestUri!.AbsolutePath.Contains("/docs/", StringComparison.Ordinal)
                || Interlocked.Decrement(ref _left) < 0)
            {
                return await base.SendAsync(request, cancellationToken);
            }

            var throttled = new HttpResponseMessage(HttpStatusCode.TooManyRequests)
            {
                RequestMessage = request,
                Content = new StringContent("""{"code":"429","message":"Request rate is large."}""", Encoding.UTF8, "application/json")
            };
            throttled.Headers.TryAddWithoutValidation("x-ms-substatus", "3200");
            throttled.Headers.TryAddWithoutValidation("x-ms-retry-after-ms", "100");
            return throttled;
        }
    }
}
