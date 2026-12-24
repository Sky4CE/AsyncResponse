using System.Net;
using System.Text;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using AsyncResponse.DurableFlows.Cosmos;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.Testing;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 70, the Cosmos DB and DynamoDB durable-flow stores: a throttled container, a container and a client the store
/// cannot work with at host start, a table that is being changed, and the time limits of the client the package creates.
/// </summary>
public sealed class Round70CloudFlowStoreTests
{
    private const string FlowId = "flow";
    private const string LeaseId = "mine";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ------------------------------------------------------------------- Cosmos DB: throttling

    /// <summary>
    /// A 429 that is left when the SDK has used up its own tries. The service did not carry the request out, and it says
    /// when to come back: the store does, and not earlier. Given up instead, a checkpoint costs the step its result, and
    /// anything else the wake-up a delivery attempt.
    /// </summary>
    [Theory]
    [InlineData("create", "create")]
    [InlineData("checkpoint", "read")]
    [InlineData("checkpoint", "replace")]
    [InlineData("acquire", "query")]
    [InlineData("acquire", "patch")]
    [InlineData("observe", "probe")]
    [InlineData("observe", "query")]
    [InlineData("load", "read")]
    [InlineData("load current", "probe")]
    [InlineData("load current", "read")]
    public async Task Cosmos_AThrottledRequest_IsMadeAgain_WhenTheServiceAllowsIt(string operation, string throttled)
    {
        using var cosmos = new ScriptedContainer
        {
            Fails = (request, made) => request == throttled && made <= 2 ? new Throttled(retryAfter: TimeSpan.FromSeconds(3)) : null
        };

        Assert.True(await cosmos.RunAsync(operation).WaitAsync(HangGuard));

        Assert.Equal(3, cosmos.Count(throttled));
        Assert.Equal(2, cosmos.Clock.Waits.Count);
        Assert.All(cosmos.Clock.Waits, static wait => Assert.InRange(wait, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(5)));
    }

    /// <summary>A container that stays throttled does not hold its caller for ever: past the budget the 429 surfaces.</summary>
    [Fact]
    public async Task Cosmos_ThrottlingThatGoesOn_SurfacesAfterTheBudget()
    {
        using var cosmos = new ScriptedContainer
        {
            Fails = static (request, _) => request == "replace" ? new Throttled(retryAfter: TimeSpan.FromMilliseconds(100)) : null
        };

        var surfaced = await Assert.ThrowsAnyAsync<CosmosException>(() => cosmos.RunAsync("checkpoint").WaitAsync(HangGuard));

        Assert.Equal(HttpStatusCode.TooManyRequests, surfaced.StatusCode);
        Assert.InRange(cosmos.Clock.Elapsed, TimeSpan.FromSeconds(14.9), TimeSpan.FromSeconds(17.1));
    }

    /// <summary>To wait and then not to ask again would only cost time, so a wait that ends after the budget is not begun.</summary>
    [Fact]
    public async Task Cosmos_AWaitLongerThanTheBudget_IsNotBegun()
    {
        using var cosmos = new ScriptedContainer
        {
            Fails = static (request, _) => request == "replace" ? new Throttled(retryAfter: TimeSpan.FromSeconds(15)) : null
        };

        await Assert.ThrowsAnyAsync<CosmosException>(() => cosmos.RunAsync("checkpoint").WaitAsync(HangGuard));

        Assert.Equal(1, cosmos.Count("replace"));
        Assert.Empty(cosmos.Clock.Waits);
    }

    /// <summary>
    /// Any of these may follow a write the service has applied, so the store does not send the request again; nor does it
    /// repeat a renewal or a release, which the engine does or can do without.
    /// </summary>
    [Theory]
    [InlineData("checkpoint", "replace", 408)]
    [InlineData("checkpoint", "replace", 500)]
    [InlineData("checkpoint", "replace", 503)]
    [InlineData("renew", "patch", 429)]
    [InlineData("release", "patch", 429)]
    public async Task Cosmos_AnyOtherFailure_SurfacesAtOnce(string operation, string request, int status)
    {
        using var cosmos = new ScriptedContainer
        {
            Fails = (made, _) => made == request ? new CosmosException("failed", (HttpStatusCode)status, 0, "activity", 0) : null
        };

        var surfaced = await Assert.ThrowsAnyAsync<CosmosException>(() => cosmos.RunAsync(operation).WaitAsync(HangGuard));

        Assert.Equal(status, (int)surfaced.StatusCode);
        Assert.Equal(1, cosmos.Count(request));
        Assert.Empty(cosmos.Clock.Waits);
    }

    /// <summary>
    /// In gateway mode the SDK repeats a write after a dropped connection, and the repetition can be throttled although
    /// the first copy was applied. The store finds its own ledger then, and writes nothing more.
    /// </summary>
    [Fact]
    public async Task Cosmos_ACheckpointAppliedBeforeItsCopyWasThrottled_CountsAsWritten()
    {
        using var cosmos = new ScriptedContainer
        {
            AppliesAFailedReplace = true,
            Fails = static (request, made) => request == "replace" && made == 1 ? new Throttled(retryAfter: TimeSpan.FromMilliseconds(100)) : null
        };

        Assert.True(await cosmos.RunAsync("checkpoint").WaitAsync(HangGuard));

        Assert.Equal(1, cosmos.Count("replace"));
        Assert.Equal(2, cosmos.Stored.Revision);
    }

    /// <summary>Every pass judges the ledger afresh: a run that somebody else has taken over during the wait is not written to.</summary>
    [Fact]
    public async Task Cosmos_AThrottledCheckpoint_IsRefusedWhenItsLeaseMovedMeanwhile()
    {
        using var cosmos = new ScriptedContainer
        {
            Fails = static (request, made) => request == "replace" && made == 1 ? new Throttled(retryAfter: TimeSpan.FromMilliseconds(100)) : null
        };
        cosmos.Clock.OnWait = () => cosmos.Stored.LeaseId = "another-worker";

        Assert.False(await cosmos.RunAsync("checkpoint").WaitAsync(HangGuard));

        Assert.Equal(1, cosmos.Count("replace"));
        Assert.Equal(1, cosmos.Stored.Revision);
    }

    // -------------------------------------------------------- Cosmos DB: the container at host start

    public enum Deployed
    {
        AsTheStoreCreatesIt,
        PartitionedById,
        Missing,
        MissingDatabase,
        OtherPartitionKey,
        SeveralPartitionKeys,
        WithoutTimeToLive
    }

    /// <summary>
    /// <c>StartAsync</c> publishes first and tolerates store faults, so on a container the store refuses every start is
    /// accepted and its job ends in the dead-letter queue. The deploy has to see it, and the first operation says the same.
    /// </summary>
    [Theory]
    [InlineData(Deployed.Missing, false, "does not exist")]
    [InlineData(Deployed.MissingDatabase, false, "does not exist")]
    [InlineData(Deployed.OtherPartitionKey, false, "'/tenant'")]
    [InlineData(Deployed.OtherPartitionKey, true, "'/tenant'")]
    [InlineData(Deployed.SeveralPartitionKeys, false, "'/flowId, /tenant'")]
    [InlineData(Deployed.SeveralPartitionKeys, true, "'/flowId, /tenant'")]
    [InlineData(Deployed.WithoutTimeToLive, false, "does not have TTL enabled")]
    [InlineData(Deployed.WithoutTimeToLive, true, "does not have TTL enabled")]
    public async Task Cosmos_AContainerTheStoreRefuses_FailsTheHostStart(Deployed deployed, bool autoCreateContainer, string reason)
    {
        using var cosmos = new ScriptedContainer(deployed, autoCreateContainer);

        var atHostStart = await Assert.ThrowsAsync<InvalidOperationException>(() => cosmos.StartHostAsync().WaitAsync(HangGuard));

        Assert.Contains(reason, atHostStart.Message, StringComparison.Ordinal);
        Assert.Contains("'states'", atHostStart.Message, StringComparison.Ordinal);
        cosmos.VerifyNothingCreated();

        if (!autoCreateContainer)
        {
            var atFirstUse = await Assert.ThrowsAsync<InvalidOperationException>(() => cosmos.RunAsync("load").WaitAsync(HangGuard));
            Assert.Equal(atHostStart.Message, atFirstUse.Message);
        }
    }

    /// <summary>What is missing is created at first use when the store may, so the host start neither refuses nor creates it.</summary>
    [Theory]
    [InlineData(Deployed.AsTheStoreCreatesIt, false)]
    [InlineData(Deployed.AsTheStoreCreatesIt, true)]
    [InlineData(Deployed.Missing, true)]
    [InlineData(Deployed.MissingDatabase, true)]
    public async Task Cosmos_AContainerTheStoreCanUse_DoesNotFailTheHostStart(Deployed deployed, bool autoCreateContainer)
    {
        using var cosmos = new ScriptedContainer(deployed, autoCreateContainer);

        await cosmos.StartHostAsync().WaitAsync(HangGuard);

        Assert.Equal(1, cosmos.Count("container"));
        cosmos.VerifyNothingCreated();
    }

    /// <summary>The partition key of the deployed container is compared with the configured one, not with the default.</summary>
    [Fact]
    public async Task Cosmos_AContainerPartitionedById_IsUsable_WhenTheOptionsSayIt()
    {
        using var cosmos = new ScriptedContainer(Deployed.PartitionedById, autoCreateContainer: false, partitionKeyPath: "/id");

        await cosmos.StartHostAsync().WaitAsync(HangGuard);

        Assert.True(await cosmos.RunAsync("load").WaitAsync(HangGuard));
    }

    /// <summary>
    /// An outage, credentials that may not read the container, and a container that is being created at the moment
    /// (404 with sub-status 1013) are no refusals: the host starts, and the first operation looks again.
    /// </summary>
    [Theory]
    [InlineData(503, 0)]
    [InlineData(403, 0)]
    [InlineData(429, 3200)]
    [InlineData(404, 1013)]
    [InlineData(404, 1002)]
    public async Task Cosmos_AContainerThatCannotBeRead_IsLogged_AndDoesNotFailTheHostStart(int status, int subStatus)
    {
        var logs = new CollectingLogger();
        using var cosmos = new ScriptedContainer(autoCreateContainer: false, logger: logs.For<CosmosFlowStateStore>())
        {
            Fails = (request, made) => request == "container" && made == 1 ? new CosmosException("unreadable", (HttpStatusCode)status, subStatus, "activity", 0) : null
        };

        await cosmos.StartHostAsync().WaitAsync(HangGuard);

        var entry = Assert.Single(logs.Entries);
        Assert.Contains("'states'", entry.Message, StringComparison.Ordinal);
        Assert.Contains("while the host started", entry.Message, StringComparison.Ordinal);
        Assert.Equal(status, (int)Assert.IsType<CosmosException>(entry.Exception).StatusCode);
        Assert.True(await cosmos.RunAsync("load").WaitAsync(HangGuard));
    }

    /// <summary>An endpoint that accepts the connection and says nothing holds the start for the check's own 10 s, no longer.</summary>
    [Fact]
    public async Task Cosmos_AContainerReadThatIsNeverAnswered_HoldsTheHostStartForItsBudgetOnly()
    {
        var clock = new VirtualTimeProvider();
        var logs = new CollectingLogger();
        using var cosmos = new ScriptedContainer(autoCreateContainer: false, logger: logs.For<CosmosFlowStateStore>(), clock: clock) { ContainerNeverAnswers = true };

        var start = cosmos.StartHostAsync();
        Assert.False(start.IsCompleted);
        clock.Advance(TimeSpan.FromSeconds(10));

        await start.WaitAsync(HangGuard);
        Assert.IsType<TimeoutException>(Assert.Single(logs.Entries).Exception);
    }

    /// <summary>
    /// A client whose serializer does not write the ledger's property names cannot store a ledger that is found again.
    /// To see that nobody has to be asked, so it fails the start whether or not the account can be reached.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cosmos_AClientWhoseSerializerTheStoreRefuses_FailsTheHostStart(bool accountReachable)
    {
        using var cosmos = new ScriptedContainer(clientOptions: new CosmosClientOptions { Serializer = new UnnamedSerializer() })
        {
            Fails = (request, _) => request == "account" && !accountReachable ? new CosmosException("unreachable", HttpStatusCode.ServiceUnavailable, 0, "activity", 0) : null
        };

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => cosmos.StartHostAsync().WaitAsync(HangGuard));

        Assert.Contains($"({nameof(UnnamedSerializer)}) does not honor", refused.Message, StringComparison.Ordinal);
        cosmos.VerifyNothingCreated();
    }

    /// <summary>The same through a real host start, with the store its own registration builds.</summary>
    [Fact]
    public async Task Cosmos_TheRegisteredStore_ChecksItsContainerWhileTheHostStarts()
    {
        using var cosmos = new ScriptedContainer(Deployed.WithoutTimeToLive);
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(cosmos.Client);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithCosmosDurableFlows(options =>
            {
                options.DatabaseName = "flows";
                options.ContainerName = "states";
            });
        await using var provider = services.BuildServiceProvider();
        var validator = provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single();

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => validator.StartAsync(CancellationToken.None).WaitAsync(HangGuard));

        Assert.Contains("does not have TTL enabled", refused.Message, StringComparison.Ordinal);
        cosmos.VerifyNothingCreated();
    }

    // -------------------------------------------------------- DynamoDB: a table that is being changed

    /// <summary>
    /// Auto scaling, another capacity mode, a new index or replica: the table is <c>UPDATING</c> for minutes, and AWS keeps
    /// it available for data operations. A host that starts meanwhile uses it like any other, without a wait.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DynamoDb_ATableThatIsBeingChanged_IsUsedAsItIs(bool autoCreateTable)
    {
        using var dynamo = new ScriptedTable(autoCreateTable, TableStatus.UPDATING) { TimeToLive = TimeToLiveStatus.ENABLED };

        await dynamo.StartHostAsync().WaitAsync(HangGuard);
        Assert.Null(await dynamo.Store.LoadAsync(FlowId).WaitAsync(HangGuard));

        Assert.Equal(TimeSpan.Zero, dynamo.Clock.Elapsed);
        Assert.Equal(0, dynamo.TimeToLiveUpdates);
    }

    /// <summary>A table that another host has just created counts as usable in the same states.</summary>
    [Fact]
    public async Task DynamoDb_ATableThatIsChangedRightAfterItsCreation_IsUsedAsItIs()
    {
        using var dynamo = new ScriptedTable(autoCreateTable: true, null, TableStatus.CREATING, TableStatus.UPDATING) { TimeToLive = TimeToLiveStatus.ENABLED };

        Assert.Null(await dynamo.Store.LoadAsync(FlowId).WaitAsync(HangGuard));

        Assert.Single(dynamo.Clock.Waits);
    }

    /// <summary>
    /// TTL is a change of the table too, and DynamoDB refuses a second one while the first is under way. So the store waits
    /// for <c>ACTIVE</c> where it has to enable TTL itself, and only there.
    /// </summary>
    [Fact]
    public async Task DynamoDb_TimeToLive_IsEnabledOnlyWhenNobodyElseIsChangingTheTable()
    {
        using var dynamo = new ScriptedTable(autoCreateTable: true, TableStatus.UPDATING, TableStatus.UPDATING, TableStatus.ACTIVE) { TimeToLive = TimeToLiveStatus.DISABLED };

        Assert.Null(await dynamo.Store.LoadAsync(FlowId).WaitAsync(HangGuard));

        Assert.Equal(1, dynamo.TimeToLiveUpdates);
        Assert.Equal("ACTIVE", dynamo.StatusAtTheTimeToLiveUpdate);
    }

    /// <summary>Every other state still has to pass: a table without its encryption key, for example, answers no operation.</summary>
    [Theory]
    [InlineData("CREATING")]
    [InlineData("INACCESSIBLE_ENCRYPTION_CREDENTIALS")]
    [InlineData("ARCHIVED")]
    public async Task DynamoDb_ATableThatCannotBeUsed_IsWaitedFor_WithinTheKnownLimit(string status)
    {
        using var dynamo = new ScriptedTable(autoCreateTable: false, status) { TimeToLive = TimeToLiveStatus.ENABLED };

        await Assert.ThrowsAsync<TimeoutException>(() => dynamo.Store.LoadAsync(FlowId).WaitAsync(HangGuard));

        Assert.Equal(TimeSpan.FromSeconds(30), dynamo.Clock.Elapsed);
    }

    /// <summary>
    /// The SDK repeats a request that gets no answer, but lets each try wait 100 s, longer than the default lease a renewal
    /// is for. The client the package creates gives a try up after 10 s, and a connection after 5 s.
    /// </summary>
    [Fact]
    public void DynamoDb_TheClientThePackageCreates_LimitsEveryTry()
    {
        var config = DynamoDbFlowStateStore.CreateClientConfig();

        Assert.Equal(TimeSpan.FromSeconds(10), config.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(5), config.ConnectTimeout);
        Assert.InRange(config.MaxErrorRetry, 10, int.MaxValue);
    }

    // ------------------------------------------------------------------------------------ helpers

    private static FlowState Ledger(long revision) => new()
    {
        FlowId = FlowId,
        FlowTypeName = "Round70.Flow",
        InputTypeName = "Round70.Input",
        InputJson = "{}",
        Status = FlowRunStatus.Running,
        Revision = revision,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow
    };

    /// <summary>What the SDK throws once its own tries are used up. The library reads the time from the exception.</summary>
    private sealed class Throttled(TimeSpan? retryAfter) : CosmosException("Request rate is large.", HttpStatusCode.TooManyRequests, 3200, "activity", 0)
    {
        public override TimeSpan? RetryAfter => retryAfter;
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

    /// <summary>Writes the CLR property names, as a serializer without the ledger's attributes does.</summary>
    private sealed class UnnamedSerializer : CosmosSerializer
    {
        public override T FromStream<T>(Stream stream) => throw new NotSupportedException();

        public override Stream ToStream<T>(T input) => new MemoryStream(Encoding.UTF8.GetBytes("""{"Id":"probe","FlowId":"probe","LeaseExpiresAtUtc":null}"""));
    }

    /// <summary>
    /// A container with one live ledger at revision 1, leased to <see cref="LeaseId"/>. It counts the requests by name, fails
    /// those that <see cref="Fails"/> picks, and judges every conditional write by its <c>If-Match</c>.
    /// </summary>
    private sealed class ScriptedContainer : IDisposable
    {
        private readonly List<string> _requests = [];
        private readonly Mock<CosmosClient> _client = new();
        private readonly Mock<Database> _database = new();
        private int _version;

        public ScriptedContainer(
            Deployed deployed = Deployed.AsTheStoreCreatesIt,
            bool autoCreateContainer = false,
            string partitionKeyPath = "/flowId",
            CosmosClientOptions? clientOptions = null,
            ILogger<CosmosFlowStateStore>? logger = null,
            TimeProvider? clock = null)
        {
            _client.SetupGet(item => item.ClientOptions).Returns(clientOptions ?? new CosmosClientOptions());
            _client.Setup(item => item.ReadAccountAsync()).Returns(() => Answer("account", SessionAccount));
            _client.Setup(item => item.GetContainer("flows", "states")).Returns(ContainerOf(deployed).Object);
            var databaseResponse = new Mock<DatabaseResponse>();
            databaseResponse.SetupGet(item => item.Database).Returns(_database.Object);
            _client
                .Setup(item => item.CreateDatabaseIfNotExistsAsync("flows", It.IsAny<int?>(), It.IsAny<RequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(databaseResponse.Object);
            _database
                .Setup(item => item.CreateContainerIfNotExistsAsync(It.IsAny<ContainerProperties>(), It.IsAny<int?>(), It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((ContainerProperties created, int? _, ContainerRequestOptions _, CancellationToken _) => Described(created));

            Store = new CosmosFlowStateStore(
                _client.Object,
                Options.Create(new CosmosDurableFlowOptions
                {
                    DatabaseName = "flows",
                    ContainerName = "states",
                    PartitionKeyPath = partitionKeyPath,
                    AutoCreateContainer = autoCreateContainer
                }),
                logger: logger)
            {
                Clock = clock ?? Clock
            };
        }

        public CosmosClient Client => _client.Object;

        public CosmosFlowStateStore Store { get; }

        public SkippingClock Clock { get; } = new();

        /// <summary>What a request fails with, by name and number (from 1 for each name); <c>null</c> answers it.</summary>
        public Func<string, int, CosmosException?> Fails { get; init; } = static (_, _) => null;

        /// <summary>Whether a replace that fails was applied all the same.</summary>
        public bool AppliesAFailedReplace { get; init; }

        /// <summary>Whether a read of the container gets no answer.</summary>
        public bool ContainerNeverAnswers { get; init; }

        public CosmosFlowStateDocument Stored { get; private set; } = new()
        {
            Id = FlowId,
            FlowId = FlowId,
            StateJson = FlowStateJson.Serialize(Ledger(revision: 1)),
            ExpiresAtUtc = DateTime.UtcNow.AddHours(1),
            UpdatedAtUtc = DateTime.UtcNow,
            Revision = 1,
            LeaseId = LeaseId,
            LeaseExpiresAtUtc = DateTime.UtcNow.AddMinutes(1),
            Ttl = 3601
        };

        public int Count(string request)
        {
            lock (_requests)
                return _requests.Count(made => made == request);
        }

        public Task StartHostAsync() => ((IFlowStateStoreStartupProbe)Store).VerifyConfigurationAsync(CancellationToken.None);

        public async Task<bool> RunAsync(string operation) => operation switch
        {
            "create" => await Store.TryCreateAsync(FlowId, Ledger(revision: 0), TimeSpan.FromHours(1)),
            "checkpoint" => await Store.TryUpdateAsync(FlowId, Ledger(revision: 2), expectedRevision: 1, TimeSpan.FromHours(1), LeaseId),
            "acquire" => await Store.TryAcquireLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)),
            "renew" => await Store.TryRenewLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)),
            "observe" => (await Store.ObserveLeaseAsync(FlowId))!.LeaseId == LeaseId,
            "load" => (await Store.LoadAsync(FlowId))!.Revision == 1,
            "load current" => (await Store.LoadCurrentAsync(FlowId))!.Revision == 1,
            "release" => await ReleaseAsync(),
            _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, null)
        };

        public void VerifyNothingCreated()
        {
            _client.Verify(
                item => item.CreateDatabaseIfNotExistsAsync(It.IsAny<string>(), It.IsAny<int?>(), It.IsAny<RequestOptions>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _database.Verify(
                item => item.CreateContainerIfNotExistsAsync(It.IsAny<ContainerProperties>(), It.IsAny<int?>(), It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        public void Dispose() => Store.Dispose();

        private async Task<bool> ReleaseAsync()
        {
            await Store.ReleaseLeaseAsync(FlowId, LeaseId);
            return true;
        }

        private Task<T> Answer<T>(string request, Func<T> result)
        {
            int made;
            lock (_requests)
            {
                _requests.Add(request);
                made = _requests.Count(other => other == request);
            }

            try
            {
                return Fails(request, made) is { } failure ? Task.FromException<T>(failure) : Task.FromResult(result());
            }
            catch (CosmosException ex)
            {
                return Task.FromException<T>(ex);
            }
        }

        private Mock<Container> ContainerOf(Deployed deployed)
        {
            var container = new Mock<Container>();
            container
                .Setup(item => item.ReadContainerAsync(It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => ContainerNeverAnswers
                    ? new TaskCompletionSource<ContainerResponse>().Task
                    : Answer("container", () => Describe(deployed)));
            container
                .Setup(item => item.ReadItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => Answer("read", Read));
            container
                .Setup(item => item.GetItemQueryIterator<CosmosLeaseProjection>(It.IsAny<QueryDefinition>(), It.IsAny<string?>(), It.IsAny<QueryRequestOptions>()))
                .Returns(() => QueryLease());
            container
                .Setup(item => item.CreateItemAsync(It.IsAny<CosmosFlowStateDocument>(), It.IsAny<PartitionKey?>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => Answer("create", Written));
            container
                .Setup(item => item.ReplaceItemAsync(It.IsAny<CosmosFlowStateDocument>(), It.IsAny<string>(), It.IsAny<PartitionKey?>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CosmosFlowStateDocument document, string _, PartitionKey? _, ItemRequestOptions options, CancellationToken _) =>
                {
                    Assert.Equal($"etag-{_version}", options.IfMatchEtag);
                    var answer = Answer("replace", Written);
                    if (answer.IsCompletedSuccessfully || AppliesAFailedReplace)
                    {
                        Stored = document;
                        _version++;
                    }

                    return answer;
                });
            container
                .Setup(item => item.PatchItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<IReadOnlyList<PatchOperation>>(), It.IsAny<PatchItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((string _, PartitionKey _, IReadOnlyList<PatchOperation> _, PatchItemRequestOptions options, CancellationToken _) =>
                {
                    // The store's question whether the ledger exists carries an ETag that matches none: 412 is "yes".
                    if (options.IfMatchEtag != CosmosFlowStateStore.NeverMatchingEtag)
                        return Answer("patch", Written);
                    var probe = Answer("probe", Written);
                    return probe.IsFaulted
                        ? probe
                        : Task.FromException<ItemResponse<CosmosFlowStateDocument>>(new CosmosException("exists", HttpStatusCode.PreconditionFailed, 0, "activity", 0));
                });
            return container;
        }

        private static ItemResponse<CosmosFlowStateDocument> Written() => Mock.Of<ItemResponse<CosmosFlowStateDocument>>();

        // A copy per read, as over the wire: the store edits the document it has read before it writes it.
        private ItemResponse<CosmosFlowStateDocument> Read()
        {
            var response = new Mock<ItemResponse<CosmosFlowStateDocument>>();
            response.SetupGet(item => item.ETag).Returns($"etag-{_version}");
            response.SetupGet(item => item.Resource).Returns(
                Newtonsoft.Json.JsonConvert.DeserializeObject<CosmosFlowStateDocument>(Newtonsoft.Json.JsonConvert.SerializeObject(Stored))!);
            return response.Object;
        }

        private FeedIterator<CosmosLeaseProjection> QueryLease()
        {
            var more = true;
            var iterator = new Mock<FeedIterator<CosmosLeaseProjection>>();
            iterator.SetupGet(item => item.HasMoreResults).Returns(() => more);
            iterator.Setup(item => item.ReadNextAsync(It.IsAny<CancellationToken>())).Returns(() => Answer("query", () =>
            {
                more = false;
                CosmosLeaseProjection[] rows =
                [
                    new()
                    {
                        Id = Stored.Id,
                        ETag = $"etag-{_version}",
                        ExpiresAtUtc = Stored.ExpiresAtUtc,
                        Revision = Stored.Revision,
                        LeaseId = Stored.LeaseId,
                        LeaseExpiresAtUtc = Stored.LeaseExpiresAtUtc
                    }
                ];
                var page = new Mock<FeedResponse<CosmosLeaseProjection>>();
                page.Setup(item => item.GetEnumerator()).Returns(() => ((IEnumerable<CosmosLeaseProjection>)rows).GetEnumerator());
                return page.Object;
            }));
            return iterator.Object;
        }

        private static ContainerResponse Describe(Deployed deployed) => deployed switch
        {
            Deployed.Missing => throw NotFound(subStatus: 0),
            Deployed.MissingDatabase => throw NotFound(subStatus: 1003),
            Deployed.PartitionedById => Described(new ContainerProperties("states", "/id") { DefaultTimeToLive = -1 }),
            Deployed.OtherPartitionKey => Described(new ContainerProperties("states", "/tenant") { DefaultTimeToLive = -1 }),
            Deployed.SeveralPartitionKeys => Described(new ContainerProperties("states", ["/flowId", "/tenant"]) { DefaultTimeToLive = -1 }),
            Deployed.WithoutTimeToLive => Described(new ContainerProperties("states", "/flowId")),
            _ => Described(new ContainerProperties("states", "/flowId") { DefaultTimeToLive = -1 })
        };

        private static ContainerResponse Described(ContainerProperties properties)
        {
            var response = new Mock<ContainerResponse>();
            response.SetupGet(item => item.Resource).Returns(properties);
            return response.Object;
        }

        private static CosmosException NotFound(int subStatus) => new("not found", HttpStatusCode.NotFound, subStatus, "activity", 0);

        // AccountProperties has no public constructor: built from the account JSON the SDK parses.
        private static AccountProperties SessionAccount()
            => Newtonsoft.Json.JsonConvert.DeserializeObject<AccountProperties>(
                """
                {"id":"account","userConsistencyPolicy":{"defaultConsistencyLevel":"Session"},
                 "writableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}],
                 "readableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}]}
                """)!;
    }

    /// <summary>
    /// A table without items, in the states its descriptions report in order; the last one stays, and <c>null</c> stands for
    /// "no such table".
    /// </summary>
    private sealed class ScriptedTable : IDisposable
    {
        private readonly Queue<string?> _states;
        private string? _state;

        public ScriptedTable(bool autoCreateTable, params string?[] states)
        {
            _states = new Queue<string?>(states);
            var client = new Mock<IAmazonDynamoDB>();
            client.Setup(database => database.DescribeTableAsync("flows", It.IsAny<CancellationToken>())).Returns(() =>
            {
                if (_states.TryDequeue(out var next))
                    _state = next;
                return _state is null
                    ? Task.FromException<DescribeTableResponse>(new ResourceNotFoundException("missing"))
                    : Task.FromResult(new DescribeTableResponse
                    {
                        Table = new TableDescription
                        {
                            TableStatus = _state,
                            KeySchema = [new KeySchemaElement("flow_id", KeyType.HASH)],
                            AttributeDefinitions = [new AttributeDefinition("flow_id", ScalarAttributeType.S)]
                        }
                    });
            });
            client
                .Setup(database => database.CreateTableAsync(It.IsAny<CreateTableRequest>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new ResourceInUseException("another host creates it"));
            client
                .Setup(database => database.DescribeTimeToLiveAsync(It.IsAny<DescribeTimeToLiveRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => new DescribeTimeToLiveResponse
                {
                    TimeToLiveDescription = new TimeToLiveDescription { TimeToLiveStatus = TimeToLive, AttributeName = "expires_at" }
                });
            client
                .Setup(database => database.UpdateTimeToLiveAsync(It.IsAny<UpdateTimeToLiveRequest>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    TimeToLiveUpdates++;
                    StatusAtTheTimeToLiveUpdate = _state;
                    return Task.FromResult(new UpdateTimeToLiveResponse());
                });
            client
                .Setup(database => database.GetItemAsync(It.IsAny<GetItemRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetItemResponse { Item = [] });
            Store = new DynamoDbFlowStateStore(
                client.Object,
                Options.Create(new DynamoDbDurableFlowOptions { TableName = "flows", AutoCreateTable = autoCreateTable }))
            {
                Clock = Clock
            };
        }

        public DynamoDbFlowStateStore Store { get; }

        public SkippingClock Clock { get; } = new();

        public TimeToLiveStatus TimeToLive { get; init; } = TimeToLiveStatus.DISABLED;

        /// <summary>How often the store enabled TTL, and in which state the table last reported itself then.</summary>
        public int TimeToLiveUpdates { get; private set; }

        /// <inheritdoc cref="TimeToLiveUpdates"/>
        public string? StatusAtTheTimeToLiveUpdate { get; private set; }

        public Task StartHostAsync() => ((IFlowStateStoreStartupProbe)Store).VerifyConfigurationAsync(CancellationToken.None);

        public void Dispose() => Store.Dispose();
    }
}
