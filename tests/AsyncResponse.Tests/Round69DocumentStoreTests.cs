using System.Globalization;
using System.Net;
using System.Reflection;
using System.Text;
using AsyncResponse.DurableFlows.Cosmos;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.Testing;
using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Cosmos.Fluent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the Cosmos DB and MongoDB durable-flow stores: a checkpoint the Cosmos client sends twice,
/// client settings and collections the stores cannot keep their contract on, host-wide serializers, and —
/// for all three document stores — callers that queue behind a failing first connection.
/// </summary>
public sealed class Round69DocumentStoreTests
{
    private const string FlowId = "flow";
    private const string LeaseId = "mine";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // --------------------------------------------- Cosmos DB: a checkpoint the client sends twice

    /// <summary>What became of one replace the store sent.</summary>
    public enum Replace
    {
        Applied,

        /// <summary>Not applied: a lease patch moved the ETag first.</summary>
        LostToALeasePatch,

        /// <summary>Applied, its answer lost, and sent again: the copy meets the ETag the first one moved.</summary>
        AppliedAndSentAgain,

        /// <summary>The same, but the copy found the partition without a primary.</summary>
        AppliedThenNoPrimary
    }

    /// <summary>
    /// In gateway mode the client sends a write again after a dropped connection. Its copy loses to the
    /// first one's ETag, and the ledger found at the new revision was taken for another writer's.
    /// </summary>
    [Theory]
    [InlineData(LeaseId, Replace.AppliedAndSentAgain)]
    [InlineData(null, Replace.AppliedAndSentAgain)]
    [InlineData(LeaseId, Replace.AppliedThenNoPrimary)]
    [InlineData(LeaseId, Replace.LostToALeasePatch, Replace.LostToALeasePatch, Replace.LostToALeasePatch, Replace.AppliedAndSentAgain)]
    public async Task Cosmos_ACheckpointWhoseAnswerWasLost_IsReportedAsWritten(string? leaseId, params Replace[] fates)
    {
        using var cosmos = new CosmosLedger { Fates = new Queue<Replace>(fates) };

        var written = await cosmos.Store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), leaseId);

        Assert.Equal(6, cosmos.Stored.Revision);
        Assert.Equal(fates.Length, cosmos.Replaces);
        Assert.True(written, "the store reported its own stored checkpoint as a lost race");
    }

    /// <summary>
    /// What it is about, through the engine: the checkpoint before an awaited step's request loses its
    /// answer, and the request still goes out. The execution used to end between the two.
    /// </summary>
    [Fact]
    public async Task Cosmos_AnAwaitedStepSendsItsRequest_WhenTheAnswerToTheCheckpointBeforeItWasLost()
    {
        var transport = new DurableFlowContextTestSupport.RecordingTransport();
        await using var provider = DurableFlowContextTestSupport.BuildProvider(transport, TimeProvider.System);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        using var cosmos = new CosmosLedger { Fates = new Queue<Replace>([Replace.AppliedAndSentAgain]) };
        cosmos.Stored.LeaseId = null;
        cosmos.Stored.LeaseExpiresAtUtc = null;
        var options = new DurableFlowOptions();
        await using var lease = await DurableFlowContextTestSupport.AcquireAsync(cosmos.Store, FlowId, options, TimeProvider.System);
        var ledger = (await cosmos.Store.LoadAsync(FlowId))!;
        var flow = DurableFlowContextTestSupport.CreateContext(provider, ledger, cosmos.Store, lease, options, TimeProvider.System, transport);

        var sent = 0;
        var answer = await flow.AwaitStepAsync<OperationResult>("remote", correlationId =>
        {
            sent++;
            return publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "done" }, correlationId);
        }).WaitAsync(HangGuard);

        Assert.Equal(1, sent);
        Assert.Equal("done", answer.Message);
        Assert.Equal(2, cosmos.Replaces); // the breadcrumb, once, and the result
        Assert.True((await cosmos.Store.LoadAsync(FlowId))!.Steps!["remote"].Completed);
    }

    /// <summary>The write was applied, but the run has another holder by the time the store looks: this execution must end.</summary>
    [Fact]
    public async Task Cosmos_ACheckpointWhoseAnswerWasLost_IsALostRace_WhenTheLeaseMovedMeanwhile()
    {
        using var cosmos = new CosmosLedger { Fates = new Queue<Replace>([Replace.AppliedAndSentAgain]) };
        cosmos.AfterReplace = () => cosmos.Stored.LeaseId = "another-worker";

        Assert.False(await cosmos.Store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
    }

    /// <summary>The lost race the ETag is there for: another writer took the revision first.</summary>
    [Fact]
    public async Task Cosmos_ACheckpointRefusedForAnotherWritersLedger_IsALostRace()
    {
        using var cosmos = new CosmosLedger { Fates = new Queue<Replace>([Replace.LostToALeasePatch]) };
        cosmos.AfterReplace = () =>
        {
            cosmos.Stored.Revision = 6;
            cosmos.Stored.StateJson = "{\"by\":\"recovery\"}";
        };

        Assert.False(await cosmos.Store.TryUpdateAsync(FlowId, Ledger(revision: 6), expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.Equal("{\"by\":\"recovery\"}", cosmos.Stored.StateJson);
    }

    /// <summary>Only what THIS call sent counts as its own: a revision that has moved refuses the same ledger offered again.</summary>
    [Fact]
    public async Task Cosmos_TheSameCheckpointOfferedTwice_IsWrittenOnce()
    {
        using var cosmos = new CosmosLedger();
        var ledger = Ledger(revision: 6);

        Assert.True(await cosmos.Store.TryUpdateAsync(FlowId, ledger, expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.False(await cosmos.Store.TryUpdateAsync(FlowId, ledger, expectedRevision: 5, TimeSpan.FromHours(1), LeaseId));
        Assert.Equal(1, cosmos.Replaces);
    }

    // ------------------------------------------ Cosmos DB: reads below Session by client option

    /// <summary>
    /// <c>ReadConsistencyStrategy</c> wins over every consistency level, and the account check never
    /// looked at it: such a client was accepted, and a lagging replica could report a run as gone. A
    /// strategy of a later SDK that the store does not know is refused too: it may be a weaker one.
    /// </summary>
    [Theory]
    [InlineData(ReadConsistencyStrategy.Eventual)]
    [InlineData(ReadConsistencyStrategy.LatestCommitted)]
    [InlineData((ReadConsistencyStrategy)99)]
    public async Task Cosmos_AClientWhoseReadStrategyIsBelowSession_IsRefused_EvenOnASessionAccount(ReadConsistencyStrategy strategy)
    {
        using var cosmos = new CosmosLedger(new CosmosClientOptions { ReadConsistencyStrategy = strategy, ConsistencyLevel = ConsistencyLevel.Session });

        foreach (var operation in (Func<Task>[])
            [
                () => cosmos.Store.LoadAsync(FlowId),
                () => cosmos.Store.LoadCurrentAsync(FlowId),
                () => cosmos.Store.TryAcquireLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)),
                () => ((IFlowStateStoreStartupProbe)cosmos.Store).VerifyConfigurationAsync(CancellationToken.None)
            ])
        {
            var refused = await Assert.ThrowsAsync<InvalidOperationException>(operation);
            Assert.Contains($"{nameof(CosmosClientOptions.ReadConsistencyStrategy)} is {strategy}", refused.Message, StringComparison.Ordinal);
        }

        Assert.Equal(0, cosmos.Reads);
    }

    [Theory]
    [InlineData(null, ConsistencyLevel.Session, ConnectionMode.Gateway)]
    [InlineData(ReadConsistencyStrategy.Session, ConsistencyLevel.Session, ConnectionMode.Direct)]
    [InlineData(ReadConsistencyStrategy.Session, ConsistencyLevel.Session, ConnectionMode.Gateway)]
    [InlineData(ReadConsistencyStrategy.Session, ConsistencyLevel.Strong, ConnectionMode.Direct)]
    [InlineData(ReadConsistencyStrategy.GlobalStrong, ConsistencyLevel.Strong, ConnectionMode.Gateway)]
    [InlineData(ReadConsistencyStrategy.LastCommittedSingleWriteRegion, ConsistencyLevel.Session, ConnectionMode.Direct)]
    public async Task Cosmos_AReadStrategyThatKeepsSessionGuarantees_IsAccepted(ReadConsistencyStrategy? strategy, ConsistencyLevel account, ConnectionMode mode)
    {
        using var cosmos = new CosmosLedger(new CosmosClientOptions { ReadConsistencyStrategy = strategy, ConnectionMode = mode }, account);

        Assert.NotNull(await cosmos.Store.LoadAsync(FlowId));
    }

    /// <summary>
    /// A Session read is only as good as its session token, and in gateway mode the client sends one only
    /// where the consistency level itself is Session.
    /// </summary>
    [Fact]
    public async Task Cosmos_TheSessionStrategyOnAStrongAccountInGatewayMode_IsRefused()
    {
        using var cosmos = new CosmosLedger(
            new CosmosClientOptions { ReadConsistencyStrategy = ReadConsistencyStrategy.Session, ConnectionMode = ConnectionMode.Gateway },
            ConsistencyLevel.Strong);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => cosmos.Store.LoadAsync(FlowId));

        Assert.Contains("ReadConsistencyStrategy is Session", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// With the accommodation the store runs and says so, and still never answers "no state" from reads
    /// that cannot prove it — also when the account itself could not be read.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cosmos_AWeakReadStrategyWithTheAccommodation_IsWarnedAbout_AndNeverProvesAbsence(bool accountReadable)
    {
        var logs = new CollectingLogger();
        using var cosmos = new CosmosLedger(
            new CosmosClientOptions { ReadConsistencyStrategy = ReadConsistencyStrategy.Eventual },
            allowUnsafe: true,
            accountReadable: accountReadable,
            logger: logs.For<CosmosFlowStateStore>());
        cosmos.ReadsMissTheLedger = true;

        await Assert.ThrowsAsync<FlowStateUnreadableException>(() => cosmos.Store.LoadAsync(FlowId));

        Assert.Single(logs.Messages, message => message.Contains("ReadConsistencyStrategy is Eventual", StringComparison.Ordinal));
    }

    /// <summary>The same refusal of a client built the way an application builds one, before any item request leaves it.</summary>
    [Fact]
    public async Task Cosmos_ARealClientReadingEventually_FailsTheHostStart()
    {
        using var client = new CosmosClientBuilder("https://round69.documents.azure.com:443/", Convert.ToBase64String(new byte[32]))
            .WithConnectionModeGateway()
            .WithReadConsistencyStrategy(ReadConsistencyStrategy.Eventual)
            .WithHttpClientFactory(static () => new HttpClient(new AccountEndpoint()))
            .Build();

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => StartHostAsync(
            services => services.AddSingleton(client),
            builder => builder.WithCosmosDurableFlows(options => options.DatabaseName = "flows")).WaitAsync(HangGuard));

        Assert.Contains("ReadConsistencyStrategy is Eventual", refused.Message, StringComparison.Ordinal);
    }

    // ------------------------------------- Cosmos DB: a host serializer that cannot write a null

    /// <summary>
    /// Provisioning accepts such a serializer, since a whole ledger document goes through it. The release
    /// alone wrote nulls: it failed after every execution, and the next wake-up waited the lease out.
    /// </summary>
    [Fact]
    public async Task Cosmos_AReleaseNeedsNoNullFromTheHostsSerializer()
    {
        var serializer = new RuntimeTypeSerializer();
        using var cosmos = new CosmosLedger(new CosmosClientOptions { Serializer = serializer });

        await cosmos.Store.ReleaseLeaseAsync(FlowId, LeaseId);

        // The client writes each operation's value through the host's serializer as it builds the request.
        Assert.NotNull(cosmos.LastPatch);
        foreach (var operation in cosmos.LastPatch)
        {
            var failure = Record.Exception(() =>
            {
                if (operation.TrySerializeValueParameter(serializer, out var value))
                    value.Dispose();
            });
            Assert.True(failure is null, $"{operation.OperationType} {operation.Path}: {failure?.GetType().Name}");
        }

        Assert.Null(cosmos.Stored.LeaseId);
        Assert.Null(cosmos.Stored.LeaseExpiresAtUtc);
        Assert.Same(FlowLeaseObservation.Unheld, await cosmos.Store.ObserveLeaseAsync(FlowId));
        Assert.True(await cosmos.Store.TryAcquireLeaseAsync(FlowId, "next", TimeSpan.FromMinutes(1)));
    }

    /// <summary>Removing a path the document does not have fails the whole patch, so a lease without an expiry is released by its id alone.</summary>
    [Fact]
    public async Task Cosmos_AReleaseTouchesOnlyLeaseFieldsTheLedgerHas()
    {
        using var cosmos = new CosmosLedger();
        cosmos.Stored.LeaseExpiresAtUtc = null;

        await cosmos.Store.ReleaseLeaseAsync(FlowId, LeaseId);

        Assert.Null(cosmos.Stored.LeaseId);
    }

    // ------------------------------------------------ MongoDB: a wrong collection at host start

    public enum WrongCollection
    {
        NoTtlIndex,
        FoldingCollation,
        ClaimedByTheChannel
    }

    /// <summary>
    /// The starter publishes first and tolerates store faults, so on a collection the store refuses every
    /// start was accepted and its job went to the dead-letter queue. The deploy has to see it.
    /// </summary>
    [Theory]
    [InlineData(WrongCollection.NoTtlIndex, false, "has no TTL index")]
    [InlineData(WrongCollection.FoldingCollation, false, "collation")]
    [InlineData(WrongCollection.FoldingCollation, true, "collation")]
    [InlineData(WrongCollection.ClaimedByTheChannel, false, "MongoDB channel")]
    [InlineData(WrongCollection.ClaimedByTheChannel, true, "MongoDB channel")]
    public async Task Mongo_ACollectionTheStoreRefuses_FailsTheHostStart(WrongCollection wrong, bool autoCreateIndexes, string reason)
    {
        var mongo = new MongoDeployment();
        mongo.Indexes = wrong switch
        {
            WrongCollection.NoTtlIndex => [IdIndex()],
            WrongCollection.FoldingCollation => [IdIndex(locale: "en"), TtlIndex()],
            _ => [IdIndex(), TtlIndex()]
        };
        if (wrong == WrongCollection.ClaimedByTheChannel)
            mongo.Claim = new BsonDocument { ["_id"] = "flows", ["component"] = "MongoDB channel", ["purpose"] = "MessageCollection" };

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => mongo.StartHostAsync(autoCreateIndexes).WaitAsync(HangGuard));

        Assert.Contains(reason, refused.Message, StringComparison.Ordinal);
        Assert.Contains("'flows'", refused.Message, StringComparison.Ordinal);
        mongo.VerifyNothingWritten();
    }

    public enum UsableCollection
    {
        Provisioned,
        ClaimedByThisStore,
        ClaimWithoutAnOwner,

        /// <summary>No collection yet. The first write creates it.</summary>
        Absent,

        /// <summary>The credentials may create indexes but not list them.</summary>
        IndexesNotListable
    }

    /// <summary>None of these is refused at first use, so none may be refused here; and what first use writes is not written yet.</summary>
    [Theory]
    [InlineData(UsableCollection.Provisioned, true)]
    [InlineData(UsableCollection.Provisioned, false)]
    [InlineData(UsableCollection.ClaimedByThisStore, false)]
    [InlineData(UsableCollection.ClaimWithoutAnOwner, false)]
    [InlineData(UsableCollection.Absent, true)]
    [InlineData(UsableCollection.IndexesNotListable, true)]
    public async Task Mongo_ACollectionTheStoreCanUse_DoesNotFailTheHostStart_AndIsNotTouchedThere(UsableCollection collection, bool autoCreateIndexes)
    {
        var mongo = new MongoDeployment { Indexes = [IdIndex(), TtlIndex()] };
        switch (collection)
        {
            case UsableCollection.ClaimedByThisStore:
                mongo.Claim = new BsonDocument { ["_id"] = "flows", ["component"] = "MongoDB durable-flow store", ["purpose"] = "CollectionName" };
                break;
            case UsableCollection.ClaimWithoutAnOwner:
                mongo.Claim = new BsonDocument { ["_id"] = "flows", ["component"] = BsonNull.Value };
                break;
            case UsableCollection.Absent:
                mongo.IndexListing = CommandFailure(26);
                break;
            case UsableCollection.IndexesNotListable:
                mongo.IndexListing = CommandFailure(13);
                break;
        }

        await mongo.StartHostAsync(autoCreateIndexes).WaitAsync(HangGuard);

        mongo.VerifyNothingWritten();
    }

    /// <summary>The look at the owner repeats the rule of the claim itself, which is shared code of its own: the two must agree.</summary>
    [Theory]
    [InlineData("MongoDB channel", "MessageCollection", true)]
    [InlineData("MongoDB durable-flow store", "AnotherOption", true)]
    [InlineData("MongoDB durable-flow store", "CollectionName", false)]
    [InlineData("MongoDB channel", null, false)]
    [InlineData(null, "MessageCollection", false)]
    public async Task Mongo_TheHostStartAndTheFirstOperation_AgreeOnTheCollectionsOwner(string? component, string? purpose, bool refused)
    {
        var mongo = new MongoDeployment
        {
            Indexes = [IdIndex(), TtlIndex()],
            Claim = new BsonDocument
            {
                ["_id"] = "flows",
                ["component"] = component is null ? BsonNull.Value : component,
                ["purpose"] = purpose is null ? BsonNull.Value : purpose
            }
        };

        var atHostStart = await Record.ExceptionAsync(() => mongo.StartHostAsync(autoCreateIndexes: true).WaitAsync(HangGuard));
        var atFirstUse = await Record.ExceptionAsync(() => mongo.FirstOperationAsync().WaitAsync(HangGuard));

        foreach (var outcome in new[] { atHostStart, atFirstUse })
        {
            if (refused)
                Assert.Contains("already claimed", Assert.IsType<InvalidOperationException>(outcome).Message, StringComparison.Ordinal);
            else
                Assert.Null(outcome);
        }
    }

    /// <summary>An outage must not keep a host down.</summary>
    [Fact]
    public async Task Mongo_ACollectionThatCannotBeRead_IsLogged_AndDoesNotFailTheHostStart()
    {
        var logs = new CollectingLogger();
        var mongo = new MongoDeployment { IndexListing = new TimeoutException("no server is available") };

        await mongo.StartHostAsync(autoCreateIndexes: false, logs).WaitAsync(HangGuard);

        var entry = Assert.Single(logs.Entries);
        Assert.Contains("could not check its collection 'flows' while the host started", entry.Message, StringComparison.Ordinal);
        Assert.Equal("no server is available", entry.Exception?.Message);
    }

    /// <summary>Nor must a server that accepts the connection and never answers; the driver has no limit of its own for that.</summary>
    [Fact]
    public async Task Mongo_AServerThatNeverAnswers_HoldsTheHostStartForTheProbesBudgetOnly()
    {
        var clock = new VirtualTimeProvider();
        var logs = new CollectingLogger();
        var silent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var store = UnreachableMongo(() => silent.Task, logs.For<MongoDbFlowStateStore>(), clock);

        var probe = ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(CancellationToken.None);
        Assert.False(probe.IsCompleted);
        clock.Advance(MongoDbFlowStateStore.StartupProbeBudget);

        await probe.WaitAsync(HangGuard);
        Assert.IsType<TimeoutException>(Assert.Single(logs.Entries).Exception);
        silent.SetResult();
    }

    /// <summary>A start the host gives up is a cancellation, not an outage to log.</summary>
    [Fact]
    public async Task Mongo_ACancelledHostStart_EndsTheCheck()
    {
        var logs = new CollectingLogger();
        var silent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var store = UnreachableMongo(() => silent.Task, logs.For<MongoDbFlowStateStore>());
        using var start = new CancellationTokenSource();

        var probe = ((IFlowStateStoreStartupProbe)store).VerifyConfigurationAsync(start.Token);
        await start.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => probe.WaitAsync(HangGuard));
        Assert.Empty(logs.Entries);
        silent.SetResult();
    }

    // ---------------------------------------------------------- MongoDB: a host-wide long format

    /// <summary>
    /// Under a host-wide string format for <c>long</c> a new ledger was stored with the revision "0" and
    /// looked for by strings, while every checkpoint wrote a number: from the second one on none matched,
    /// and each redelivery ended as a lost lease.
    /// </summary>
    [Fact]
    public void Mongo_TheRevision_IsANumberWhateverTheHostRegisteredForLong()
    {
        // The serializer registry is process-wide: run against private copies of the driver and the store.
        var context = new IsolatedBsonLoadContext();
        try
        {
            var probe = context.LoadFromAssemblyPath(typeof(Round69DocumentStoreTests).Assembly.Location)
                .GetType(typeof(HostRegisteredInt64SerializerProbe).FullName!, throwOnError: true)!
                .GetMethod(nameof(HostRegisteredInt64SerializerProbe.Run), BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public)!;
            var observed = (string[])probe.Invoke(null, BindingFlags.DoNotWrapExceptions, binder: null, parameters: null, culture: null)!;

            Assert.Equal(
                [
                    nameof(HostRegisteredInt64SerializerProbe.PaddedInt64Serializer), // what the host's registry answers for long
                    "inserted: Int64",
                    "looked for by a checkpoint: Int64",
                    "written by a checkpoint: Int64",
                    "read back: 1"
                ],
                observed);
        }
        finally
        {
            context.Unload();
        }

        Assert.IsType<Int64Serializer>(BsonSerializer.LookupSerializer<long>());
    }

    /// <summary>
    /// The ledgers such hosts created under an older release keep their text. They can be read, and the
    /// first checkpoint finds them (and makes the revision a number, as every checkpoint does).
    /// </summary>
    [Theory]
    [InlineData("0")]
    [InlineData("00000000000000000000")]
    public void Mongo_ALedgerWhoseFirstRevisionIsText_IsReadAndFoundByItsFirstCheckpoint(string text)
    {
        var stored = new BsonDocument { ["_id"] = FlowId, ["state_json"] = "{}", ["expires_at_utc"] = DateTime.UtcNow, ["updated_at_utc"] = DateTime.UtcNow, ["revision"] = text };
        Assert.Equal(0, BsonSerializer.Deserialize<MongoFlowStateDocument>(stored).Revision);

        var render = new RenderArgs<MongoFlowStateDocument>(BsonSerializer.LookupSerializer<MongoFlowStateDocument>(), BsonSerializer.SerializerRegistry);
        var first = MongoDbFlowStateStore.BuildCheckpointFilter(FlowId, expectedRevision: 0, LeaseId).Render(render).ToJson();
        Assert.Contains(new BsonDocument("$or", new BsonArray
        {
            new BsonDocument("revision", 0L),
            new BsonDocument("revision", new BsonDocument("$type", (int)BsonType.String))
        }).ToJson().Trim('{', '}', ' '), first, StringComparison.Ordinal);

        // Later revisions were always written as numbers, so none of them is looked for as text.
        var next = MongoDbFlowStateStore.BuildCheckpointFilter(FlowId, expectedRevision: 1, leaseId: null).Render(render);
        Assert.Equal(new BsonInt64(1), next["revision"]);
    }

    // ----------------------------------------------- all three: a first connection that fails

    public enum DocumentStore
    {
        Cosmos,
        DynamoDb,
        MongoDb
    }

    /// <summary>
    /// Each caller that queued behind a failed attempt made one of its own, so the k-th waited k of them:
    /// at 30 seconds each on MongoDB, ten minutes for the twentieth.
    /// </summary>
    [Theory]
    [InlineData(DocumentStore.Cosmos)]
    [InlineData(DocumentStore.DynamoDb)]
    [InlineData(DocumentStore.MongoDb)]
    public async Task CallersQueuedBehindAFailedFirstUse_ShareItsFailure(DocumentStore kind)
    {
        var attempts = 0;
        var firstAttempt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // The first attempt ends when told to, any other at once.
        Task ConnectAsync() => Interlocked.Increment(ref attempts) == 1 ? firstAttempt.Task : Task.FromException(new IOException("unreachable"));

        var store = Unreachable(kind, ConnectAsync);
        using var owned = (IDisposable)store;

        // A call returns once it has to wait: the first for its attempt, the others for their turn.
        var calls = Enumerable.Range(0, 5).Select(number => store.LoadAsync($"flow-{number}")).ToArray();
        firstAttempt.SetException(new IOException("unreachable"));

        foreach (var call in calls)
            await Assert.ThrowsAsync<IOException>(() => call.WaitAsync(HangGuard));
        Assert.Equal(1, attempts);

        // The failure is not remembered: the next call tries again.
        await Assert.ThrowsAsync<IOException>(() => store.LoadAsync("later").WaitAsync(HangGuard));
        Assert.Equal(2, attempts);
    }

    private static IFlowStateStore Unreachable(DocumentStore kind, Func<Task> connectAsync)
    {
        switch (kind)
        {
            case DocumentStore.Cosmos:
                var cosmos = new Mock<CosmosClient>();
                cosmos.Setup(client => client.ReadAccountAsync()).Returns(async () =>
                {
                    await connectAsync();
                    return null!;
                });
                return new CosmosFlowStateStore(cosmos.Object, Options.Create(new CosmosDurableFlowOptions { DatabaseName = "flows" }));

            case DocumentStore.DynamoDb:
                var dynamo = new Mock<Amazon.DynamoDBv2.IAmazonDynamoDB>();
                dynamo.Setup(client => client.DescribeTableAsync("flows", It.IsAny<CancellationToken>())).Returns(async () =>
                {
                    await connectAsync();
                    return null!;
                });
                return new DynamoDbFlowStateStore(dynamo.Object, Options.Create(new DynamoDbDurableFlowOptions { TableName = "flows" }));

            default:
                return UnreachableMongo(connectAsync);
        }
    }

    private static MongoDbFlowStateStore UnreachableMongo(Func<Task> connectAsync, ILogger<MongoDbFlowStateStore>? logger = null, TimeProvider? clock = null)
    {
        var indexes = new Mock<IMongoIndexManager<MongoFlowStateDocument>>();
        indexes.Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>())).Returns(async () =>
        {
            await connectAsync();
            return null!;
        });
        var collection = new Mock<IMongoCollection<MongoFlowStateDocument>>().SelfPinning();
        collection.SetupGet(item => item.Indexes).Returns(indexes.Object);
        var database = new Mock<IMongoDatabase>().WithTestNamespace();
        database
            .Setup(item => item.GetCollection<MongoFlowStateDocument>("flows", It.IsAny<MongoCollectionSettings>()))
            .Returns(collection.Object);
        return new MongoDbFlowStateStore(
            database.Object,
            Options.Create(new MongoDbDurableFlowOptions { CollectionName = "flows", UseOwnershipLedger = false }),
            ownedClient: null,
            namespaceRegistry: null,
            logger)
        {
            Clock = clock ?? TimeProvider.System
        };
    }

    // ------------------------------------------------------------------------------- helpers

    private static FlowState Ledger(long revision) => new()
    {
        FlowId = FlowId,
        FlowTypeName = "Round69.Flow",
        InputTypeName = "Round69.Input",
        InputJson = "{}",
        Status = FlowRunStatus.Running,
        Revision = revision,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow
    };

    /// <summary>What a host start runs of the library's checks, the store built by its own registration.</summary>
    private static async Task StartHostAsync(Action<IServiceCollection> register, Action<AsyncResponseRegistrationBuilder> withStore)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        register(services);
        withStore(services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport());
        await using var provider = services.BuildServiceProvider();
        await provider.GetServices<IHostedService>().OfType<AsyncResponseStartupValidator>().Single().StartAsync(CancellationToken.None);
    }

    /// <summary>
    /// One live, leased ledger at revision 5 in a container that behaves like the service: a copy per
    /// read, a new ETag per write, and every conditional write judged by its <c>If-Match</c>.
    /// </summary>
    private sealed class CosmosLedger : IDisposable
    {
        private int _version;

        public CosmosLedger(
            CosmosClientOptions? clientOptions = null,
            ConsistencyLevel account = ConsistencyLevel.Session,
            bool allowUnsafe = false,
            bool accountReadable = true,
            ILogger<CosmosFlowStateStore>? logger = null)
        {
            var client = new Mock<CosmosClient>();
            var container = new Mock<Container>();
            client.SetupGet(item => item.ClientOptions).Returns(clientOptions ?? new CosmosClientOptions());
            client.Setup(item => item.ReadAccountAsync()).Returns(() => accountReadable
                ? Task.FromResult(Account(account))
                : Task.FromException<AccountProperties>(Error(HttpStatusCode.Forbidden)));
            client.Setup(item => item.GetContainer("flows", "states")).Returns(container.Object);

            var properties = new Mock<ContainerResponse>();
            properties.SetupGet(item => item.Resource).Returns(new ContainerProperties("states", "/flowId") { DefaultTimeToLive = -1 });
            container
                .Setup(item => item.ReadContainerAsync(It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(properties.Object);
            container
                .Setup(item => item.ReadItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns(() => Read());
            container
                .Setup(item => item.GetItemQueryIterator<CosmosLeaseProjection>(It.IsAny<QueryDefinition>(), It.IsAny<string?>(), It.IsAny<QueryRequestOptions>()))
                .Returns(() => QueryLease());
            container
                .Setup(item => item.ReplaceItemAsync(It.IsAny<CosmosFlowStateDocument>(), It.IsAny<string>(), It.IsAny<PartitionKey?>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CosmosFlowStateDocument document, string _, PartitionKey? _, ItemRequestOptions options, CancellationToken _) => ReplaceAsync(document, options.IfMatchEtag));
            container
                .Setup(item => item.PatchItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<IReadOnlyList<PatchOperation>>(), It.IsAny<PatchItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((string _, PartitionKey _, IReadOnlyList<PatchOperation> operations, PatchItemRequestOptions options, CancellationToken _) => PatchAsync(operations, options.IfMatchEtag));

            Store = new CosmosFlowStateStore(
                client.Object,
                Options.Create(new CosmosDurableFlowOptions
                {
                    DatabaseName = "flows",
                    ContainerName = "states",
                    AutoCreateContainer = false,
                    AllowUnsafeAccountConfiguration = allowUnsafe
                }),
                logger: logger)
            {
                Clock = new ImpatientClock()
            };
        }

        public CosmosFlowStateStore Store { get; }

        public CosmosFlowStateDocument Stored { get; private set; } = new()
        {
            Id = FlowId,
            FlowId = FlowId,
            StateJson = FlowStateJson.Serialize(Ledger(revision: 5)),
            ExpiresAtUtc = DateTime.UtcNow.AddHours(1),
            UpdatedAtUtc = DateTime.UtcNow,
            Revision = 5,
            LeaseId = LeaseId,
            LeaseExpiresAtUtc = DateTime.UtcNow.AddMinutes(1),
            Ttl = 3601
        };

        /// <summary>What becomes of the replaces, in order; the rest are applied.</summary>
        public Queue<Replace> Fates { get; init; } = new();

        /// <summary>What another writer does once the first replace has been answered.</summary>
        public Action? AfterReplace { get; set; }

        /// <summary>Point reads answer 404 although the ledger is there: a replica that has not applied the create.</summary>
        public bool ReadsMissTheLedger { get; set; }

        public int Reads { get; private set; }

        public int Replaces { get; private set; }

        public IReadOnlyList<PatchOperation>? LastPatch { get; private set; }

        public void Dispose() => Store.Dispose();

        private Task<ItemResponse<CosmosFlowStateDocument>> Read()
        {
            Reads++;
            if (ReadsMissTheLedger)
                return Task.FromException<ItemResponse<CosmosFlowStateDocument>>(Error(HttpStatusCode.NotFound));

            var response = new Mock<ItemResponse<CosmosFlowStateDocument>>();
            response.SetupGet(item => item.Resource).Returns(Copy(Stored));
            response.SetupGet(item => item.ETag).Returns($"etag-{_version}");
            return Task.FromResult(response.Object);
        }

        private Task<ItemResponse<CosmosFlowStateDocument>> ReplaceAsync(CosmosFlowStateDocument document, string etag)
        {
            Replaces++;
            Assert.Equal($"etag-{_version}", etag);
            var fate = Fates.TryDequeue(out var next) ? next : Replace.Applied;
            if (fate != Replace.LostToALeasePatch)
                Stored = Copy(document);
            _version++;
            AfterReplace?.Invoke();
            AfterReplace = null;
            return fate switch
            {
                Replace.Applied => Task.FromResult(Mock.Of<ItemResponse<CosmosFlowStateDocument>>()),
                Replace.AppliedThenNoPrimary => Task.FromException<ItemResponse<CosmosFlowStateDocument>>(Error(HttpStatusCode.ServiceUnavailable, 21015)),
                _ => Task.FromException<ItemResponse<CosmosFlowStateDocument>>(Error(HttpStatusCode.PreconditionFailed))
            };
        }

        private Task<ItemResponse<CosmosFlowStateDocument>> PatchAsync(IReadOnlyList<PatchOperation> operations, string etag)
        {
            if (etag != $"etag-{_version}")
                return Task.FromException<ItemResponse<CosmosFlowStateDocument>>(Error(HttpStatusCode.PreconditionFailed));

            // As the service patches: on the stored JSON, all operations or none, and no remove of a missing path.
            LastPatch = operations;
            var json = Newtonsoft.Json.Linq.JObject.FromObject(Stored);
            foreach (var operation in operations)
            {
                var path = operation.Path.TrimStart('/');
                if (operation.OperationType != PatchOperationType.Remove)
                {
                    var value = operation.GetType().GetProperty("Value")!.GetValue(operation);
                    json[path] = value is null ? Newtonsoft.Json.Linq.JValue.CreateNull() : Newtonsoft.Json.Linq.JToken.FromObject(value);
                }
                else if (!json.Remove(path))
                {
                    return Task.FromException<ItemResponse<CosmosFlowStateDocument>>(Error(HttpStatusCode.BadRequest));
                }
            }

            Stored = json.ToObject<CosmosFlowStateDocument>()!;
            _version++;
            return Task.FromResult(Mock.Of<ItemResponse<CosmosFlowStateDocument>>());
        }

        private FeedIterator<CosmosLeaseProjection> QueryLease()
        {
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
            var more = true;
            var iterator = new Mock<FeedIterator<CosmosLeaseProjection>>();
            iterator.SetupGet(item => item.HasMoreResults).Returns(() => more);
            iterator.Setup(item => item.ReadNextAsync(It.IsAny<CancellationToken>())).ReturnsAsync(() =>
            {
                more = false;
                return page.Object;
            });
            return iterator.Object;
        }

        private static CosmosFlowStateDocument Copy(CosmosFlowStateDocument document)
            => Newtonsoft.Json.JsonConvert.DeserializeObject<CosmosFlowStateDocument>(Newtonsoft.Json.JsonConvert.SerializeObject(document))!;

        private static CosmosException Error(HttpStatusCode status, int subStatus = 0) => new("test", status, subStatus, "activity", 0);

        // AccountProperties has no public constructor: built from the account JSON the SDK parses.
        private static AccountProperties Account(ConsistencyLevel level)
            => Newtonsoft.Json.JsonConvert.DeserializeObject<AccountProperties>(AccountJson.Replace("Session", level.ToString(), StringComparison.Ordinal))!;
    }

    private const string AccountJson =
        """
        {"id":"round69","_rid":"round69.documents.azure.com","addresses":"//addresses/",
         "writableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://round69.documents.azure.com:443/"}],
         "readableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://round69.documents.azure.com:443/"}],
         "enableMultipleWriteLocations":false,
         "userReplicationPolicy":{"asyncReplication":false,"minReplicaSetSize":3,"maxReplicasetSize":4},
         "systemReplicationPolicy":{"minReplicaSetSize":3,"maxReplicasetSize":4},
         "readPolicy":{"primaryReadCoefficient":1,"secondaryReadCoefficient":1},
         "userConsistencyPolicy":{"defaultConsistencyLevel":"Session"},
         "queryEngineConfiguration":"{}"}
        """;

    /// <summary>The account read of a real client; nothing else is there.</summary>
    private sealed class AccountEndpoint : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var isAccount = request.RequestUri!.AbsolutePath == "/";
            return Task.FromResult(new HttpResponseMessage(isAccount ? HttpStatusCode.OK : HttpStatusCode.NotFound)
            {
                RequestMessage = request,
                Content = new StringContent(isAccount ? AccountJson : """{"code":"NotFound","message":"round69"}""", Encoding.UTF8, "application/json")
            });
        }
    }

    /// <summary>A clock on which every wait is over at once.</summary>
    private sealed class ImpatientClock : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => System.CreateTimer(callback, state, TimeSpan.Zero, period);
    }

    /// <summary>A System.Text.Json serializer that writes each object as its runtime type, so it has none to write for a null.</summary>
    private sealed class RuntimeTypeSerializer : CosmosSerializer
    {
        public override T FromStream<T>(Stream stream)
        {
            using (stream)
                return System.Text.Json.JsonSerializer.Deserialize<T>(stream)!;
        }

        public override Stream ToStream<T>(T input)
            => new MemoryStream(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(input, input!.GetType()));
    }

    private static BsonDocument IdIndex(string? locale = null)
    {
        var index = new BsonDocument { ["v"] = 2, ["key"] = new BsonDocument("_id", 1), ["name"] = "_id_" };
        if (locale is not null)
            index["collation"] = new BsonDocument { ["locale"] = locale, ["strength"] = 2 };
        return index;
    }

    private static BsonDocument TtlIndex()
        => new() { ["name"] = "expires_at_utc_1", ["key"] = new BsonDocument("expires_at_utc", 1), ["expireAfterSeconds"] = 0 };

    private static MongoCommandException CommandFailure(int code)
        => new(
            MongoReplicationTimeouts.Connection,
            "listIndexes failed",
            new BsonDocument("listIndexes", "flows"),
            new BsonDocument { ["ok"] = 0, ["code"] = code, ["errmsg"] = $"code {code}" });

    /// <summary>A database with the flow collection's indexes and its entry in the ownership ledger.</summary>
    private sealed class MongoDeployment
    {
        private readonly Mock<IMongoIndexManager<MongoFlowStateDocument>> _indexes = new();
        private readonly Mock<IMongoCollection<MongoFlowStateDocument>> _flows = new Mock<IMongoCollection<MongoFlowStateDocument>>().SelfPinning();
        private readonly Mock<IMongoCollection<BsonDocument>> _ownership = new Mock<IMongoCollection<BsonDocument>>().SelfPinning();

        public BsonDocument[] Indexes { get; set; } = [];

        /// <summary>What listing the indexes fails with instead.</summary>
        public Exception? IndexListing { get; set; }

        public BsonDocument? Claim { get; set; }

        public Task StartHostAsync(bool autoCreateIndexes, CollectingLogger? logs = null)
            => Round69DocumentStoreTests.StartHostAsync(
                services =>
                {
                    services.AddSingleton(Database());
                    if (logs is not null)
                        services.AddSingleton(logs.For<MongoDbFlowStateStore>());
                },
                builder => builder.WithMongoDbDurableFlows(options =>
                {
                    options.CollectionName = "flows";
                    options.AutoCreateIndexes = autoCreateIndexes;
                }));

        /// <summary>A load, on a store that has not been used yet.</summary>
        public async Task FirstOperationAsync()
        {
            using var store = new MongoDbFlowStateStore(Database(), Options.Create(new MongoDbDurableFlowOptions { CollectionName = "flows" }));
            Assert.Null(await store.LoadAsync(FlowId));
        }

        private IMongoDatabase Database()
        {
            _indexes.Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>())).Returns(() => IndexListing is null
                ? Task.FromResult<IAsyncCursor<BsonDocument>>(new MongoListCursor<BsonDocument>(Indexes))
                : Task.FromException<IAsyncCursor<BsonDocument>>(IndexListing));
            _flows.SetupGet(collection => collection.Indexes).Returns(_indexes.Object);
            _flows.FindsReturning<MongoFlowStateDocument, MongoFlowStateDocument>();
            _ownership.FindsReturning<BsonDocument, BsonDocument>(Claim is null ? [] : [Claim]);
            _ownership
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => Claim!);

            var database = new Mock<IMongoDatabase>().WithTestNamespace();
            database
                .Setup(item => item.GetCollection<MongoFlowStateDocument>("flows", It.IsAny<MongoCollectionSettings>()))
                .Returns(_flows.Object);
            database
                .Setup(item => item.GetCollection<BsonDocument>("asyncresponse_ownership", It.IsAny<MongoCollectionSettings>()))
                .Returns(_ownership.Object);
            return database.Object;
        }

        public void VerifyNothingWritten()
        {
            _indexes.Verify(
                manager => manager.CreateOneAsync(It.IsAny<CreateIndexModel<MongoFlowStateDocument>>(), It.IsAny<CreateOneIndexOptions>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _ownership.Verify(
                collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()),
                Times.Never);
        }
    }
}

/// <summary>Runs inside <see cref="IsolatedBsonLoadContext"/>; returns plain strings so no driver type crosses the boundary.</summary>
internal static class HostRegisteredInt64SerializerProbe
{
    public static string[] Run()
    {
        BsonSerializer.RegisterSerializer(typeof(long), new PaddedInt64Serializer());

        var now = new DateTime(2031, 3, 14, 9, 26, 53, 589, DateTimeKind.Utc);
        var inserted = new MongoFlowStateDocument { FlowId = "flow", ExpiresAtUtc = now, UpdatedAtUtc = now, Revision = 1 }.ToBsonDocument();
        var render = new RenderArgs<MongoFlowStateDocument>(BsonSerializer.LookupSerializer<MongoFlowStateDocument>(), BsonSerializer.SerializerRegistry);
        var filter = MongoDbFlowStateStore.BuildCheckpointFilter("flow", 1, leaseId: null).Render(render);
        var update = MongoDbFlowStateStore.BuildStateUpdate("{}", 2, TimeSpan.FromHours(1), resetLease: false).Render(render);

        return
        [
            BsonSerializer.LookupSerializer<long>().GetType().Name,
            $"inserted: {inserted["revision"].BsonType}",
            $"looked for by a checkpoint: {filter["revision"].BsonType}",
            $"written by a checkpoint: {update.AsBsonArray[0]["$set"]["revision"].BsonType}",
            $"read back: {ReadBack(new BsonDocument(inserted) { ["revision"] = 1L })}"
        ];
    }

    private static string ReadBack(BsonDocument stored)
    {
        try
        {
            return $"{BsonSerializer.Deserialize<MongoFlowStateDocument>(stored).Revision}";
        }
        catch (Exception ex)
        {
            return ex.GetType().Name;
        }
    }

    /// <summary>A host's own <c>long</c> format of the kind that keeps text sortable. It reads nothing but text.</summary>
    internal sealed class PaddedInt64Serializer : SerializerBase<long>
    {
        public override long Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
            => long.Parse(context.Reader.ReadString(), CultureInfo.InvariantCulture);

        public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, long value)
            => context.Writer.WriteString(value.ToString("D20", CultureInfo.InvariantCulture));
    }
}
