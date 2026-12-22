using System.Net;
using System.Reflection;
using System.Text.Json;
using Amazon.DynamoDBv2;
using AsyncResponse.DurableFlows.Cosmos;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.MySql;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, durable-flow stores against the updated database clients: the MySQL host-start read
/// that a silent server could hold, the MySQL packet check's byte count and wording, the Cosmos DB
/// requests that find a partition without a primary, and the retries of the DynamoDB client the
/// package creates.
/// </summary>
public sealed class Round68FlowStoreTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // --------------------------------------------------------------- MySQL: the host-start read

    /// <summary>
    /// MySqlConnector waits for the greeting without a token, so awaiting the read itself holds the
    /// host start for the connection timeout: a minute here, past the hang guard.
    /// </summary>
    [Fact]
    public async Task MySql_AServerThatAcceptsAndSaysNothing_DoesNotHoldTheHostStart()
    {
        await using var server = new SilentTcpServer();
        var logger = new CollectingLogger();
        var store = new MySqlFlowStateStore(SilentMySql(server), logger.For<MySqlFlowStateStore>())
        {
            StartupProbeTimeout = TimeSpan.FromMilliseconds(200)
        };

        await ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Single(logger.Messages, message => message.Contains("could not read @@max_allowed_packet while the host started", StringComparison.Ordinal));
    }

    /// <summary>The same for a start the host cancels: its token ends the wait, not the connection timeout.</summary>
    [Fact]
    public async Task MySql_ACancelledHostStart_DoesNotWaitForASilentServer()
    {
        await using var server = new SilentTcpServer();
        var store = new MySqlFlowStateStore(SilentMySql(server)) { StartupProbeTimeout = TimeSpan.FromMinutes(5) };
        using var start = new CancellationTokenSource();

        var probe = ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(start.Token);
        await server.FirstAccepted.WaitAsync(HangGuard);
        await start.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => probe.WaitAsync(HangGuard));
    }

    private static IOptions<MySqlDurableFlowOptions> SilentMySql(SilentTcpServer server)
        => Options.Create(new MySqlDurableFlowOptions
        {
            ConnectionString = $"Server=127.0.0.1;Port={server.Port};Database=x;Uid=u;Pwd=p;SslMode=None;Connection Timeout=60"
        });

    // ------------------------------------------------------------------ MySQL: the packet check

    /// <summary>
    /// 200 000 backslashes are some 800 KB of ledger (escaped as the input's JSON and again as the
    /// ledger's): 1.6 MB in a statement that doubles them, 800 KB in one that does not. Counting
    /// them doubled either way refuses a ledger that fits the 1 MiB packet.
    /// </summary>
    [Fact]
    public void MySql_UnderNoBackslashEscapes_ALedgersBackslashesCountOnce()
    {
        var ledger = State(revision: 0, inputJson: JsonSerializer.Serialize(new { Padding = new string('\\', 200_000) }));

        PacketLimitedMySql("No Backslash Escapes=true").ValidateCreate("flow", ledger, TimeSpan.FromMinutes(5));

        Assert.Throws<FlowStateTooLargeException>(
            () => PacketLimitedMySql("No Backslash Escapes=false").ValidateCreate("flow", ledger, TimeSpan.FromMinutes(5)));
    }

    /// <summary>
    /// A refusal that calls the server's limit "MaxStateBytes" alone sends an operator who never set
    /// that option to the wrong knob. A budget that WAS configured keeps its name.
    /// </summary>
    [Fact]
    public void MySql_ALedgerOverTheServersPacket_IsRefusedInTheServerVariablesName()
    {
        var ledger = State(revision: 0, inputJson: JsonSerializer.Serialize(new { Padding = new string('x', 1_200_000) }));

        var packet = Assert.Throws<FlowStateTooLargeException>(
            () => PacketLimitedMySql().ValidateCreate("flow", ledger, TimeSpan.FromMinutes(5)));
        Assert.Contains("max_allowed_packet (1048576 bytes", packet.Message, StringComparison.Ordinal);
        Assert.Contains("Raise it on the server and restart this process", packet.Message, StringComparison.Ordinal);
        Assert.Equal(1024 * 1024 - MySqlFlowStateStore.PacketStatementHeadroomBytes, packet.MaxStateBytes);

        var configured = Assert.Throws<FlowStateTooLargeException>(
            () => PacketLimitedMySql(maxStateBytes: 1_000).ValidateCreate("flow", ledger, TimeSpan.FromMinutes(5)));
        Assert.Contains("exceeding the MySQL MaxStateBytes limit of 1000 bytes", configured.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("max_allowed_packet", configured.Message, StringComparison.Ordinal);
    }

    /// <summary>A store that has read a 1 MiB <c>max_allowed_packet</c>; nothing listens on its endpoint.</summary>
    private static MySqlFlowStateStore PacketLimitedMySql(string extraOption = "", long? maxStateBytes = null)
    {
        var store = new MySqlFlowStateStore(Options.Create(new MySqlDurableFlowOptions
        {
            ConnectionString = "Server=127.0.0.1;Port=9;Database=x;Uid=u;Pwd=p;Connection Timeout=1;" + extraOption,
            MaxStateBytes = maxStateBytes
        }));
        typeof(MySqlFlowStateStore)
            .GetField("_packetLedgerBudget", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(store, MySqlFlowStateStore.PacketLedgerBudget(1024 * 1024));
        return store;
    }

    // ------------------------------------------------- Cosmos DB: a partition without a primary

    /// <summary>The store's calls that only the partition's primary answers and the engine does not retry itself.</summary>
    public enum CosmosCall
    {
        Create,
        Checkpoint,
        AcquireLease,

        /// <summary>A read, but one that asks the write path first.</summary>
        ObserveLease
    }

    /// <summary>
    /// The SDK reports a primary that is moving as 503/21015 after one address refresh. Surfaced at
    /// once, the first of these fails the checkpoint (its step runs again) or spends the wake-up's
    /// delivery attempt.
    /// </summary>
    [Theory]
    [InlineData(CosmosCall.Create)]
    [InlineData(CosmosCall.Checkpoint)]
    [InlineData(CosmosCall.AcquireLease)]
    [InlineData(CosmosCall.ObserveLease)]
    public async Task Cosmos_ACallThatFindsNoPrimary_IsRepeatedUntilThereIsOne(CosmosCall call)
    {
        using var cosmos = new CosmosHarness { Answer = attempt => attempt <= 2 ? PrimaryNotFound() : null };

        Assert.True(await CallAsync(cosmos, call).WaitAsync(HangGuard));

        Assert.Equal(3, cosmos.Writes);
        Assert.Equal(2, cosmos.Clock.Waits.Count);
    }

    /// <summary>
    /// The wait is bounded, and reserved for the one failure the SDK raises before sending anything.
    /// Without the wait the first 503 surfaces with no time spent on it.
    /// </summary>
    [Fact]
    public async Task Cosmos_AMissingPrimary_IsWaitedForWithinABudget_AndNoOther503Is()
    {
        using var leaderless = new CosmosHarness { Answer = _ => PrimaryNotFound() };
        var surfaced = await Assert.ThrowsAsync<CosmosException>(() => CallAsync(leaderless, CosmosCall.Checkpoint).WaitAsync(HangGuard));
        Assert.Equal(21015, surfaced.SubStatusCode);
        Assert.InRange(
            leaderless.Clock.Elapsed,
            CosmosFlowStateStore.MissingPrimaryRetryBudget,
            CosmosFlowStateStore.MissingPrimaryRetryBudget + TimeSpan.FromSeconds(2));

        using var unavailable = new CosmosHarness { Answer = _ => Unavailable(subStatus: 20003) };
        await Assert.ThrowsAsync<CosmosException>(() => CallAsync(unavailable, CosmosCall.Checkpoint).WaitAsync(HangGuard));
        Assert.Equal(1, unavailable.Writes);
    }

    /// <summary>
    /// Every pass judges the ledger afresh: a lease that moved to another worker during the wait
    /// refuses the checkpoint instead of overwriting that worker's run. Without the wait the 503
    /// surfaces instead of the refusal.
    /// </summary>
    [Fact]
    public async Task Cosmos_ACheckpointThatWaitedForAPrimary_IsRefusedWhenItsLeaseMovedMeanwhile()
    {
        using var cosmos = new CosmosHarness { Answer = attempt => attempt == 1 ? PrimaryNotFound() : null };
        cosmos.Clock.OnWait = () => cosmos.LeaseId = "another-worker";

        Assert.False(await CallAsync(cosmos, CosmosCall.Checkpoint).WaitAsync(HangGuard));

        Assert.Equal(1, cosmos.Writes);
    }

    /// <summary>A caller that gives up is not held for the rest of the budget. Without the wait it gets the 503.</summary>
    [Fact]
    public async Task Cosmos_TheCallersToken_EndsTheWaitForAPrimary()
    {
        using var caller = new CancellationTokenSource();
        using var cosmos = new CosmosHarness { Answer = _ => PrimaryNotFound() };
        cosmos.Clock.OnWait = () => caller.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => CallAsync(cosmos, CosmosCall.Checkpoint, caller.Token).WaitAsync(HangGuard));
    }

    private static async Task<bool> CallAsync(CosmosHarness cosmos, CosmosCall call, CancellationToken cancellationToken = default)
        => call switch
        {
            CosmosCall.Create => await cosmos.Store.TryCreateAsync("flow", State(revision: 0), TimeSpan.FromMinutes(5), cancellationToken),
            CosmosCall.Checkpoint => await cosmos.Store.TryUpdateAsync("flow", State(revision: 2), expectedRevision: 1, TimeSpan.FromMinutes(5), "mine", cancellationToken),
            CosmosCall.AcquireLease => await cosmos.Store.TryAcquireLeaseAsync("flow", "mine", TimeSpan.FromMinutes(1), cancellationToken),
            _ => (await cosmos.Store.ObserveLeaseAsync("flow", cancellationToken))?.LeaseId == "mine"
        };

    private static CosmosException PrimaryNotFound() => Unavailable(subStatus: 21015);

    private static CosmosException Unavailable(int subStatus)
        => new("test", HttpStatusCode.ServiceUnavailable, subStatus, "activity", 0);

    /// <summary>A store over a mocked container holding one live ledger at revision 1, leased to <see cref="LeaseId"/>.</summary>
    private sealed class CosmosHarness : IDisposable
    {
        public CosmosHarness()
        {
            var client = new Mock<CosmosClient>();
            client.Setup(item => item.ReadAccountAsync()).ReturnsAsync(SessionAccount());

            var container = new Mock<Container>();
            client.Setup(item => item.GetContainer("flows", "states")).Returns(container.Object);
            var properties = new Mock<ContainerResponse>();
            properties.SetupGet(item => item.Resource).Returns(new ContainerProperties("states", "/flowId") { DefaultTimeToLive = -1 });
            container
                .Setup(item => item.ReadContainerAsync(It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(properties.Object);

            container
                .Setup(item => item.ReadItemAsync<CosmosFlowStateDocument>(
                    It.IsAny<string>(),
                    It.IsAny<PartitionKey>(),
                    It.IsAny<ItemRequestOptions>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => ReadLedger());
            container
                .Setup(item => item.GetItemQueryIterator<CosmosLeaseProjection>(
                    It.IsAny<QueryDefinition>(),
                    It.IsAny<string?>(),
                    It.IsAny<QueryRequestOptions>()))
                .Returns(() => QueryLease());

            container
                .Setup(item => item.CreateItemAsync(
                    It.IsAny<CosmosFlowStateDocument>(),
                    It.IsAny<PartitionKey?>(),
                    It.IsAny<ItemRequestOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => TakeWrite());
            container
                .Setup(item => item.ReplaceItemAsync(
                    It.IsAny<CosmosFlowStateDocument>(),
                    It.IsAny<string>(),
                    It.IsAny<PartitionKey?>(),
                    It.IsAny<ItemRequestOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => TakeWrite());
            container
                .Setup(item => item.PatchItemAsync<CosmosFlowStateDocument>(
                    It.IsAny<string>(),
                    It.IsAny<PartitionKey>(),
                    It.IsAny<IReadOnlyList<PatchOperation>>(),
                    It.IsAny<PatchItemRequestOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => TakeWrite());

            Store = new CosmosFlowStateStore(client.Object, Options.Create(new CosmosDurableFlowOptions
            {
                DatabaseName = "flows",
                ContainerName = "states",
                AutoCreateContainer = false
            }))
            {
                Clock = Clock
            };
        }

        public CosmosFlowStateStore Store { get; }

        public SkippingClock Clock { get; } = new();

        /// <summary>What the n-th write (from 1) fails with; <c>null</c> takes it.</summary>
        public Func<int, CosmosException?> Answer { get; init; } = _ => null;

        /// <summary>Writes that reached the container so far, the write-path probe among them.</summary>
        public int Writes { get; private set; }

        public string LeaseId { get; set; } = "mine";

        public void Dispose() => Store.Dispose();

        private Task<ItemResponse<CosmosFlowStateDocument>> TakeWrite()
            => Answer(++Writes) is { } failure
                ? Task.FromException<ItemResponse<CosmosFlowStateDocument>>(failure)
                : Task.FromResult(Mock.Of<ItemResponse<CosmosFlowStateDocument>>());

        // A copy per read, as over the wire: the store edits the document it read before writing it.
        private ItemResponse<CosmosFlowStateDocument> ReadLedger()
        {
            var response = new Mock<ItemResponse<CosmosFlowStateDocument>>();
            response.SetupGet(item => item.ETag).Returns("etag");
            response.SetupGet(item => item.Resource).Returns(new CosmosFlowStateDocument
            {
                Id = "flow",
                FlowId = "flow",
                StateJson = "{}",
                ExpiresAtUtc = DateTime.UtcNow.AddMinutes(5),
                UpdatedAtUtc = DateTime.UtcNow,
                Revision = 1,
                LeaseId = LeaseId,
                LeaseExpiresAtUtc = DateTime.UtcNow.AddMinutes(1)
            });
            return response.Object;
        }

        private FeedIterator<CosmosLeaseProjection> QueryLease()
        {
            CosmosLeaseProjection[] rows =
            [
                new()
                {
                    Id = "flow",
                    ETag = "etag",
                    ExpiresAtUtc = DateTime.UtcNow.AddMinutes(5),
                    Revision = 1,
                    LeaseId = LeaseId,
                    LeaseExpiresAtUtc = DateTime.UtcNow.AddMinutes(1)
                }
            ];
            var page = new Mock<FeedResponse<CosmosLeaseProjection>>();
            page.Setup(item => item.GetEnumerator()).Returns(() => ((IEnumerable<CosmosLeaseProjection>)rows).GetEnumerator());

            var more = true;
            var iterator = new Mock<FeedIterator<CosmosLeaseProjection>>();
            iterator.SetupGet(item => item.HasMoreResults).Returns(() => more);
            iterator
                .Setup(item => item.ReadNextAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    more = false;
                    return page.Object;
                });
            return iterator.Object;
        }

        // AccountProperties has no public constructor: built from the account JSON the SDK parses.
        private static AccountProperties SessionAccount()
            => Newtonsoft.Json.JsonConvert.DeserializeObject<AccountProperties>(
                """
                {"id":"account","userConsistencyPolicy":{"defaultConsistencyLevel":"Session"},
                 "writableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}],
                 "readableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}]}
                """)!;
    }

    /// <summary>A clock on which every wait is over at once and has taken exactly as long as it asked for.</summary>
    private sealed class SkippingClock : TimeProvider
    {
        private long _elapsedTicks;

        public List<TimeSpan> Waits { get; } = [];

        public TimeSpan Elapsed => TimeSpan.FromTicks(Interlocked.Read(ref _elapsedTicks));

        /// <summary>Runs as each wait begins.</summary>
        public Action? OnWait { get; set; }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _elapsedTicks);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Waits.Add(dueTime);
            Interlocked.Add(ref _elapsedTicks, dueTime.Ticks);
            OnWait?.Invoke();
            return System.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    // --------------------------------------------------- DynamoDB: the client the package creates

    /// <summary>
    /// The SDK's default for DynamoDB (three retries within 0.2 s) fails a checkpoint on a second of
    /// 5xx answers. A client the host registered keeps its own settings.
    /// </summary>
    [Fact]
    public async Task DynamoDb_TheClientThePackageCreates_RetriesAtLeastTenTimes_AndAHostsClientIsLeftAlone()
    {
        await using (var packageClient = DynamoDbHost())
        {
            // Building a client needs a region, and the SDK would otherwise look for one on the network.
            const string regionVariable = "AWS_REGION";
            var configuredRegion = Environment.GetEnvironmentVariable(regionVariable);
            Environment.SetEnvironmentVariable(regionVariable, string.IsNullOrEmpty(configuredRegion) ? "eu-west-1" : configuredRegion);
            try
            {
                var config = ClientOf(packageClient).Config;
                // Set explicitly: left unset, the SDK applies its own DynamoDB count whatever the property reports.
                Assert.True(config.IsMaxErrorRetrySet);
                Assert.InRange(config.MaxErrorRetry, 10, int.MaxValue);
            }
            finally
            {
                Environment.SetEnvironmentVariable(regionVariable, configuredRegion);
            }
        }

        using var hostClient = new AmazonDynamoDBClient(
            new Amazon.Runtime.BasicAWSCredentials("test", "test"),
            new AmazonDynamoDBConfig { ServiceURL = "http://127.0.0.1:9", AuthenticationRegion = "us-east-1", MaxErrorRetry = 1 });
        await using var hostProvider = DynamoDbHost(hostClient);
        Assert.Same(hostClient, ClientOf(hostProvider));
        Assert.Equal(1, hostClient.Config.MaxErrorRetry);
    }

    private static ServiceProvider DynamoDbHost(IAmazonDynamoDB? client = null)
    {
        var services = new ServiceCollection();
        if (client is not null)
            services.AddSingleton(client);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithDynamoDbDurableFlows();
        return services.BuildServiceProvider();
    }

    private static IAmazonDynamoDB ClientOf(ServiceProvider provider)
        => (IAmazonDynamoDB)typeof(DynamoDbFlowStateStore)
            .GetField("_client", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(provider.GetRequiredService<DynamoDbFlowStateStore>())!;

    // ------------------------------------------------------------------------------- helpers

    private static FlowState State(long revision, string inputJson = "{}") => new()
    {
        FlowId = "flow",
        FlowTypeName = "Round68.Flow",
        InputTypeName = "Round68.Input",
        InputJson = inputJson,
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow,
        Revision = revision
    };
}
