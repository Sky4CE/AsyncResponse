using System.Reflection;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 70, the MongoDB durable-flow store: calls on a connection that ended without a word, and indexes that keep
/// the store's TTL index out of its collection. The time limits run on a virtual clock here; a real server behind a
/// silent proxy is in <c>Round70DocumentStoreIntegrationTests</c>.
/// </summary>
public sealed class Round70MongoFlowStoreTests
{
    private const string FlowId = "flow";
    private const string LeaseId = "mine";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ------------------------------------------------------------- calls that are never answered

    /// <summary>
    /// Every operation, with the driver call in it that gets no answer and the limit of that call: 30 s, and for a
    /// write also the 10 s the server may wait for its replication. The driver itself has no limit.
    /// </summary>
    [Theory]
    [InlineData("load", "find", 1, 30)]
    [InlineData("load", "confirm", 1, 30)]
    [InlineData("load", "count", 1, 30)]
    [InlineData("load current", "confirm", 1, 30)]
    [InlineData("observe", "find", 1, 30)]
    [InlineData("create", "update", 1, 40)]
    [InlineData("create", "clock", 1, 30)]
    [InlineData("create", "insert", 1, 40)]
    [InlineData("create under a taken id", "update", 2, 40)]
    [InlineData("checkpoint", "update", 1, 40)]
    [InlineData("acquire", "update", 1, 40)]
    [InlineData("renew", "update", 1, 40)]
    [InlineData("release", "update", 1, 40)]
    [InlineData("delete", "delete", 1, 40)]
    public async Task ACallThatIsNeverAnswered_EndsAtItsLimit(string operation, string silent, int number, int limitSeconds)
    {
        using var mongo = new SilentMongo { NeverAnswered = (call, made) => call == silent && made == number };

        await AssertEndsAtAsync(mongo, mongo.RunAsync(operation), limitSeconds);

        // The driver drops a connection whose call is cancelled, so the next call is not handed the dead one.
        await mongo.GivenUp.WaitAsync(HangGuard);
    }

    /// <summary>
    /// A write whose replication wait lapses is answered only then, and that answer says more than a limit of the
    /// client's would. So the limit follows the application's own <c>wtimeoutMS</c>.
    /// </summary>
    [Theory]
    [InlineData(5, 35)]
    [InlineData(60, 90)]
    public async Task AWritesLimit_LeavesTheServerItsReplicationWait(int wTimeoutSeconds, int limitSeconds)
    {
        using var mongo = new SilentMongo(inheritedWTimeout: TimeSpan.FromSeconds(wTimeoutSeconds)) { NeverAnswered = static (call, _) => call == "update" };

        await AssertEndsAtAsync(mongo, mongo.RunAsync("checkpoint"), limitSeconds);
    }

    /// <summary>
    /// What the limit is for, through the engine: the first renewal of a lease goes out on a dead connection. It has
    /// to fail for the next one to go out, and the run keeps its lease past the deadline the first one was to extend.
    /// </summary>
    [Fact]
    public async Task ARenewalWithoutAnAnswer_IsSentAgain_AndTheRunKeepsItsLease()
    {
        using var mongo = new SilentMongo { NeverAnswered = static (call, made) => call == "update" && made == 2 };
        var options = new DurableFlowOptions { ExecutionLeaseDuration = TimeSpan.FromMinutes(5) };
        var lease = await FlowStateConcurrency.TryAcquireExecutionLeaseAsync(mongo.Store, FlowId, options, NullLogger.Instance, mongo.Clock);
        Assert.NotNull(lease);
        var firstDeadline = mongo.Clock.GetUtcNow() + options.ExecutionLeaseDuration;

        mongo.Clock.Advance(options.ExecutionLeaseRenewInterval);
        await mongo.EventuallyAsync(() => mongo.Count("update") == 2, "the first renewal is on its way");
        await mongo.EventuallyAsync(() => mongo.NextWait == TimeSpan.FromSeconds(40), "the renewal has a limit");
        mongo.Clock.Advance(TimeSpan.FromSeconds(40));
        await mongo.EventuallyAsync(() => mongo.NextWait <= TimeSpan.FromSeconds(1), "the engine is about to try again");
        mongo.Clock.AdvanceTo(mongo.Clock.NextTimerDueAt!.Value);
        await mongo.EventuallyAsync(() => mongo.Count("update") == 3, "the renewal is sent again");
        await mongo.EventuallyAsync(() => mongo.NextWait == options.ExecutionLeaseRenewInterval, "the renewal has succeeded");

        mongo.Clock.AdvanceTo(firstDeadline + TimeSpan.FromSeconds(1));
        Assert.False(lease.IsLost);

        // The disposal waits for the renewal loop, on the same clock.
        var end = lease.DisposeAsync().AsTask();
        await mongo.EventuallyAsync(
            () =>
            {
                mongo.Clock.Advance(TimeSpan.FromSeconds(10));
                return end.IsCompleted;
            },
            "the lease has ended");
        await end;
    }

    /// <summary>
    /// A deployment that cannot be reached is reported by the driver itself, with the reason, but only after a time of
    /// its own. So the error of a call that lapses says what the driver knows of the servers. With the real driver, at a
    /// port where nobody listens.
    /// </summary>
    [Fact]
    public async Task ACallThatLapses_SaysWhatTheDriverKnowsOfTheServers()
    {
        var clock = new VirtualTimeProvider();
        using var client = new MongoClient("mongodb://127.0.0.1:1/?directConnection=true&serverSelectionTimeoutMS=600000");
        using var store = new MongoDbFlowStateStore(
            client.GetDatabase("unreachable"),
            Options.Create(new MongoDbDurableFlowOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }),
            ownedClient: null,
            namespaceRegistry: null)
        {
            Clock = clock
        };

        var load = store.LoadAsync(FlowId);
        Assert.Equal(TimeSpan.FromSeconds(30), clock.NextTimerDueAt - clock.GetUtcNow());
        clock.Advance(TimeSpan.FromSeconds(30));

        var lapsed = await Assert.ThrowsAsync<TimeoutException>(() => load.WaitAsync(HangGuard));
        Assert.Contains("did not finish within 30s", lapsed.Message, StringComparison.Ordinal);
        Assert.Contains("127.0.0.1:1", lapsed.Message, StringComparison.Ordinal);
    }

    // ------------------------------------------------------------------------------ the first use

    /// <summary>
    /// The first operation claims the collection and lists its indexes, and everybody who comes meanwhile waits for it.
    /// They fail with it, at the limit of the call that got no answer, and the next operation starts afresh.
    /// </summary>
    [Theory]
    [InlineData("claim the collection", 40)]
    [InlineData("list the indexes", 30)]
    public async Task AFirstUseThatIsNeverAnswered_EndsAtItsLimit_ForEverybodyWhoWaits(string silent, int limitSeconds)
    {
        using var mongo = new SilentMongo(useOwnershipLedger: true) { NeverAnswered = (call, made) => call == silent && made == 1 };

        var loads = Enumerable.Range(0, 3).Select(_ => mongo.RunAsync("load")).ToArray();

        await AssertEndsAtAsync(mongo, loads[0], limitSeconds);
        foreach (var load in loads[1..])
            await Assert.ThrowsAsync<TimeoutException>(() => load.WaitAsync(HangGuard));
        Assert.Equal(1, mongo.Count(silent));

        await mongo.RunAsync("load").WaitAsync(HangGuard);
        Assert.Equal(2, mongo.Count(silent));
    }

    /// <summary>
    /// The TTL index of a large collection takes as long as it takes, and no operation needs it: until it is there,
    /// expired ledgers only stay longer. So the store waits half a minute, says that it goes on, and does. A build that
    /// fails after that is reported and tried again by the next operation.
    /// </summary>
    [Fact]
    public async Task AnIndexBuildThatTakesLong_DoesNotHoldUpTheStore()
    {
        using var mongo = new SilentMongo(autoCreateIndexes: true)
        {
            AnsweredAfter = static (call, made) => call == "create the index" && made == 1 ? TimeSpan.FromMinutes(10) : null,
            Fails = static (call, made) => call == "create the index" && made == 1 ? new MongoConnectionException(MongoReplicationTimeouts.Connection, "the primary stepped down") : null
        };

        var load = mongo.RunAsync("load");
        Assert.Equal(TimeSpan.FromSeconds(30), mongo.NextWait);
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));

        await load.WaitAsync(HangGuard);
        await mongo.RunAsync("checkpoint").WaitAsync(HangGuard);
        Assert.Equal(1, mongo.Count("create the index"));
        Assert.Single(mongo.Log.Messages, static message => message.Contains("still being built", StringComparison.Ordinal));

        mongo.Clock.Advance(TimeSpan.FromMinutes(10));
        await mongo.EventuallyAsync(
            () => mongo.Log.Entries.Any(static entry => entry.Exception is MongoConnectionException && entry.Message.Contains("'flows'", StringComparison.Ordinal)),
            "the failed build is reported");
        await mongo.RunAsync("load").WaitAsync(HangGuard);
        Assert.Equal(2, mongo.Count("create the index"));
    }

    /// <summary>The build belongs to the store: it goes on when the operation that began it is cancelled, and nobody starts a second one.</summary>
    [Fact]
    public async Task AnIndexBuildThatTakesLong_IsNotStartedOver()
    {
        using var mongo = new SilentMongo(autoCreateIndexes: true)
        {
            AnsweredAfter = static (call, made) => call == "create the index" && made == 1 ? TimeSpan.FromMinutes(10) : null
        };

        using var leaves = new CancellationTokenSource();
        var first = mongo.Store.LoadAsync(FlowId, leaves.Token);
        mongo.Clock.Advance(TimeSpan.FromSeconds(5));
        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(HangGuard));

        var second = mongo.RunAsync("load");
        // The first one's wait had 25 s left, so this is the second one's.
        await mongo.EventuallyAsync(() => mongo.NextWait == TimeSpan.FromSeconds(30), "the second operation waits for the same build");
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));
        await second.WaitAsync(HangGuard);
        Assert.Equal(1, mongo.Count("create the index"));

        mongo.Clock.Advance(TimeSpan.FromMinutes(10));
        await mongo.EventuallyAsync(() => mongo.Log.Messages.Any(static message => message.EndsWith("is ready.", StringComparison.Ordinal)), "the end of the build is reported");
        await mongo.RunAsync("load").WaitAsync(HangGuard);
        Assert.Equal(1, mongo.Count("create the index"));
    }

    /// <summary>
    /// The build can fail in the moment the wait for it ends: a driver that finds no server gives up after the same 30 s.
    /// Here it does while the store is still writing that it goes on. That failure counts like a later one.
    /// </summary>
    [Fact]
    public async Task AnIndexBuildThatFailsAsItsWaitEnds_IsTriedAgain()
    {
        var noServer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mongo = new SilentMongo(autoCreateIndexes: true)
        {
            HeldUntil = (call, made) => call == "create the index" && made == 1 ? noServer.Task : null
        };
        var failedMeanwhile = false;
        mongo.Log.OnMessage = message =>
        {
            if (!message.Contains("still being built", StringComparison.Ordinal))
                return;
            noServer.SetException(new TimeoutException("no server was found"));
            failedMeanwhile = mongo.WaitForTheIndexWork();
        };

        var load = mongo.RunAsync("load");
        Assert.Equal(TimeSpan.FromSeconds(30), mongo.NextWait);
        mongo.Clock.Advance(TimeSpan.FromSeconds(30));

        await load.WaitAsync(HangGuard);
        Assert.True(failedMeanwhile);
        await mongo.RunAsync("load").WaitAsync(HangGuard);
        Assert.Equal(2, mongo.Count("create the index"));
    }

    // ------------------------------------------------------- indexes that keep the TTL index out

    private const string PlainIndex = """{ name: "expires_at_utc_1", key: { expires_at_utc: 1 } }""";
    private const string PartialTtlIndex =
        """{ name: "expires_at_utc_1", key: { expires_at_utc: 1 }, expireAfterSeconds: 0, partialFilterExpression: { revision: { $gt: 5 } } }""";

    /// <summary>
    /// Beside a plain index on <c>expires_at_utc</c> MongoDB does not take the TTL index that removes expired ledgers, and
    /// before 5.0 not beside one with any other options either: each operation of the store fails then. A TTL index with a
    /// filter removes only what matches it. The host start says so, and the first operation in the same words.
    /// </summary>
    [Theory]
    [InlineData(PlainIndex, true, "'expires_at_utc_1'")]
    [InlineData(PlainIndex, false, "'expires_at_utc_1'")]
    [InlineData("""{ name: "by expiry", key: { expires_at_utc: 1.0 } }""", true, "'by expiry'")] // as a shell stores it
    [InlineData("""{ name: "sparse", key: { expires_at_utc: 1 }, sparse: true }""", true, "'sparse'")]
    [InlineData("""{ name: "flows_expires_idx", key: { expires_at_utc: 1, revision: 1 } }""", true, "'flows_expires_idx'")] // the name the store gives its own
    [InlineData(PartialTtlIndex, true, "'expires_at_utc_1'")]
    [InlineData(PartialTtlIndex, false, "'expires_at_utc_1'")]
    public async Task ACollectionThatCannotHaveItsTtlIndex_FailsTheHostStart(string index, bool autoCreateIndexes, string reason)
    {
        using var mongo = new SilentMongo(autoCreateIndexes: autoCreateIndexes) { Indexes = [BsonDocument.Parse(index)] };

        var atHostStart = await Assert.ThrowsAsync<InvalidOperationException>(() => mongo.StartHostAsync().WaitAsync(HangGuard));
        var atFirstUse = await Assert.ThrowsAsync<InvalidOperationException>(() => mongo.RunAsync("load").WaitAsync(HangGuard));

        Assert.Contains(reason, atHostStart.Message, StringComparison.Ordinal);
        Assert.Contains("'flows'", atHostStart.Message, StringComparison.Ordinal);
        Assert.Equal(atHostStart.Message, atFirstUse.Message);
        Assert.Equal(0, mongo.Count("create the index"));
    }

    /// <summary>An index with another key is not in the way of the TTL index, so the store creates its own beside it.</summary>
    [Theory]
    [InlineData("""{ name: "expires_at_utc_-1", key: { expires_at_utc: -1 } }""")]
    [InlineData("""{ name: "expires_at_utc_hashed", key: { expires_at_utc: "hashed" } }""")]
    [InlineData("""{ name: "expires_at_utc_1_revision_1", key: { expires_at_utc: 1, revision: 1 } }""")]
    public async Task AnotherIndexOnTheExpiry_DoesNotStopTheStoreFromCreatingItsOwn(string index)
    {
        using var mongo = new SilentMongo(autoCreateIndexes: true) { Indexes = [BsonDocument.Parse(index)] };

        await mongo.StartHostAsync().WaitAsync(HangGuard);
        await mongo.RunAsync("load").WaitAsync(HangGuard);

        Assert.Equal(1, mongo.Count("create the index"));
    }

    // ------------------------------------------------------------------------------------ helpers

    private static async Task AssertEndsAtAsync(SilentMongo mongo, Task work, int limitSeconds)
    {
        // The only wait there is: nothing ends the call earlier, and without one nothing would end it at all.
        Assert.Equal(TimeSpan.FromSeconds(limitSeconds), mongo.NextWait);
        mongo.Clock.Advance(TimeSpan.FromSeconds(limitSeconds));

        var lapsed = await Assert.ThrowsAsync<TimeoutException>(() => work.WaitAsync(HangGuard));
        Assert.Contains($"did not finish within {limitSeconds}s", lapsed.Message, StringComparison.Ordinal);
    }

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

    /// <summary>
    /// The store over a mocked driver that counts its calls by name and leaves the ones that <see cref="NeverAnswered"/>
    /// picks without an answer, or answers them late. The collection holds no ledger: a load finds nothing, and every
    /// update but a create's finds what it looks for. The time limits of the store run on <see cref="Clock"/>.
    /// </summary>
    private sealed class SilentMongo : IDisposable
    {
        private readonly List<string> _calls = [];
        private readonly TaskCompletionSource _givenUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _creating;
        private bool _idTaken;

        public SilentMongo(bool autoCreateIndexes = false, bool useOwnershipLedger = false, TimeSpan? inheritedWTimeout = null)
        {
            Indexes = autoCreateIndexes ? [] : [BsonDocument.Parse("""{ name: "expires_at_utc_1", key: { expires_at_utc: 1 }, expireAfterSeconds: 0 }""")];

            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
            if (inheritedWTimeout is { } wTimeout)
                database.SetupGet(item => item.Settings).Returns(new MongoDatabaseSettings { WriteConcern = WriteConcern.W1.With(wTimeout: wTimeout) });
            database
                .Setup(item => item.GetCollection<MongoFlowStateDocument>("flows", It.IsAny<MongoCollectionSettings>()))
                .Returns(Flows().Object);
            database
                .Setup(item => item.GetCollection<BsonDocument>("asyncresponse_ownership", It.IsAny<MongoCollectionSettings>()))
                .Returns(Ownership().Object);
            database
                .Setup(item => item.RunCommandAsync(It.IsAny<Command<BsonDocument>>(), It.IsAny<ReadPreference>(), It.IsAny<CancellationToken>()))
                .Returns((Command<BsonDocument> _, ReadPreference _, CancellationToken token)
                    => Answer("clock", static () => new BsonDocument { ["ok"] = 1, ["localTime"] = DateTime.UtcNow }, token));

            Store = new MongoDbFlowStateStore(
                database.Object,
                Options.Create(new MongoDbDurableFlowOptions
                {
                    CollectionName = "flows",
                    AutoCreateIndexes = autoCreateIndexes,
                    UseOwnershipLedger = useOwnershipLedger
                }),
                ownedClient: null,
                namespaceRegistry: null,
                Log.For<MongoDbFlowStateStore>())
            {
                Clock = Clock
            };
        }

        public MongoDbFlowStateStore Store { get; }

        public VirtualTimeProvider Clock { get; } = new();

        public CollectingLogger Log { get; } = new();

        /// <summary>The collection's indexes beside the one on <c>_id</c>.</summary>
        public BsonDocument[] Indexes { get; set; }

        /// <summary>Picks the calls that are never answered, by name and number (from 1 for each name).</summary>
        public Func<string, int, bool> NeverAnswered { get; init; } = static (_, _) => false;

        /// <summary>The error a call ends with, by name and number.</summary>
        public Func<string, int, Exception?> Fails { get; init; } = static (_, _) => null;

        /// <summary>How long the server takes for a call, by name and number; at once when it says nothing.</summary>
        public Func<string, int, TimeSpan?> AnsweredAfter { get; init; } = static (_, _) => null;

        /// <summary>What a call waits for before it is answered, by name and number; it fails when that fails.</summary>
        public Func<string, int, Task?> HeldUntil { get; init; } = static (_, _) => null;

        /// <summary>Completes when the token of a call that was never answered is cancelled.</summary>
        public Task GivenUp => _givenUp.Task;

        /// <summary>How long until the next wait on <see cref="Clock"/> ends; <c>null</c> when there is none.</summary>
        public TimeSpan? NextWait => Clock.NextTimerDueAt - Clock.GetUtcNow();

        public int Count(string call)
        {
            lock (_calls)
                return _calls.Count(made => made == call);
        }

        public Task StartHostAsync() => ((IFlowStateStoreStartupProbe)Store).VerifyConfigurationAsync(CancellationToken.None);

        public async Task RunAsync(string operation)
        {
            switch (operation)
            {
                case "load":
                    Assert.Null(await Store.LoadAsync(FlowId));
                    break;
                case "load current":
                    Assert.Null(await Store.LoadCurrentAsync(FlowId));
                    break;
                case "observe":
                    Assert.Same(FlowLeaseObservation.Unheld, await Store.ObserveLeaseAsync(FlowId));
                    break;
                case "create under a taken id":
                    _idTaken = true;
                    goto case "create";
                case "create":
                    _creating = true;
                    Assert.True(await Store.TryCreateAsync(FlowId, Ledger(revision: 0), TimeSpan.FromDays(1)));
                    break;
                case "checkpoint":
                    Assert.True(await Store.TryUpdateAsync(FlowId, Ledger(revision: 1), expectedRevision: 0, TimeSpan.FromDays(1), LeaseId));
                    break;
                case "acquire":
                    Assert.True(await Store.TryAcquireLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)));
                    break;
                case "renew":
                    Assert.True(await Store.TryRenewLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)));
                    break;
                case "release":
                    await Store.ReleaseLeaseAsync(FlowId, LeaseId);
                    break;
                case "delete":
                    Assert.True(await Store.TryDeleteAsync(FlowId));
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(operation), operation, null);
            }
        }

        public async Task EventuallyAsync(Func<bool> condition, string what)
        {
            var deadline = DateTime.UtcNow + HangGuard;
            while (!condition())
            {
                if (DateTime.UtcNow > deadline)
                {
                    lock (_calls)
                        Assert.Fail($"Not in time: {what}. Next wait: {NextWait}. Calls so far: {string.Join(", ", _calls)}.");
                }

                await Task.Delay(5);
            }
        }

        /// <summary>Blocks until the store's index work has ended, for a logger that must not return before.</summary>
        public bool WaitForTheIndexWork()
        {
            var work = (IAsyncResult)typeof(MongoDbFlowStateStore).GetField("_indexWork", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Store)!;
            return work.AsyncWaitHandle.WaitOne(HangGuard);
        }

        public void Dispose() => Store.Dispose();

        private async Task<T> Answer<T>(string call, Func<T> result, CancellationToken cancellationToken)
        {
            int made;
            lock (_calls)
            {
                _calls.Add(call);
                made = _calls.Count(other => other == call);
            }

            // Like the driver on a dead connection, except that it does not even end when it is cancelled.
            if (NeverAnswered(call, made))
            {
                cancellationToken.Register(() => _givenUp.TrySetResult());
                return await new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously).Task;
            }

            if (AnsweredAfter(call, made) is { } wait)
                await Task.Delay(wait, Clock, cancellationToken);
            // Not back to the test's own context, which may be blocked in a logger (see WaitForTheIndexWork).
            if (HeldUntil(call, made) is { } held)
                await held.ConfigureAwait(false);
            return Fails(call, made) is { } failure ? throw failure : result();
        }

        private Mock<IMongoCollection<MongoFlowStateDocument>> Flows()
        {
            var flows = new Mock<IMongoCollection<MongoFlowStateDocument>>(MockBehavior.Loose).SelfPinning();
            var linearizable = new Mock<IMongoCollection<MongoFlowStateDocument>>(MockBehavior.Loose);
            flows.Setup(collection => collection.WithReadConcern(ReadConcern.Linearizable)).Returns(linearizable.Object);
            FindsNothing(flows, "find");
            FindsNothing(linearizable, "confirm");
            flows
                .Setup(collection => collection.CountDocumentsAsync(
                    It.IsAny<FilterDefinition<MongoFlowStateDocument>>(),
                    It.IsAny<CountOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoFlowStateDocument> _, CountOptions _, CancellationToken token) => Answer("count", static () => 0L, token));
            flows
                .Setup(collection => collection.UpdateOneAsync(
                    It.IsAny<FilterDefinition<MongoFlowStateDocument>>(),
                    It.IsAny<UpdateDefinition<MongoFlowStateDocument>>(),
                    It.IsAny<UpdateOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoFlowStateDocument> _, UpdateDefinition<MongoFlowStateDocument> _, UpdateOptions _, CancellationToken token)
                    => Answer<UpdateResult>("update", () => _creating ? new UpdateResult.Acknowledged(0, 0, BsonNull.Value) : new UpdateResult.Acknowledged(1, 1, BsonNull.Value), token));
            flows
                .Setup(collection => collection.InsertOneAsync(
                    It.IsAny<MongoFlowStateDocument>(),
                    It.IsAny<InsertOneOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((MongoFlowStateDocument _, InsertOneOptions _, CancellationToken token) => Answer(
                    "insert",
                    () => _idTaken
                        ? throw new MongoWriteException(MongoReplicationTimeouts.Connection, MongoReplicationTimeouts.DuplicateKeyError(), writeConcernError: null, innerException: null)
                        : true,
                    token));
            flows
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoFlowStateDocument>>(), It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoFlowStateDocument> _, CancellationToken token)
                    => Answer<DeleteResult>("delete", static () => new DeleteResult.Acknowledged(1), token));

            var indexes = new Mock<IMongoIndexManager<MongoFlowStateDocument>>();
            indexes
                .Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>()))
                .Returns((CancellationToken token) => Answer<IAsyncCursor<BsonDocument>>(
                    "list the indexes",
                    () => new MongoListCursor<BsonDocument>([BsonDocument.Parse("""{ name: "_id_", key: { _id: 1 } }"""), .. Indexes]),
                    token));
            indexes
                .Setup(manager => manager.CreateOneAsync(
                    It.IsAny<CreateIndexModel<MongoFlowStateDocument>>(),
                    It.IsAny<CreateOneIndexOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns((CreateIndexModel<MongoFlowStateDocument> model, CreateOneIndexOptions _, CancellationToken token) => Answer("create the index", () => model.Options.Name, token));
            flows.SetupGet(collection => collection.Indexes).Returns(indexes.Object);
            return flows;
        }

        private void FindsNothing(Mock<IMongoCollection<MongoFlowStateDocument>> collection, string call)
            => collection
                .Setup(item => item.FindAsync(
                    It.IsAny<FilterDefinition<MongoFlowStateDocument>>(),
                    It.IsAny<FindOptions<MongoFlowStateDocument, MongoFlowStateDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoFlowStateDocument> _, FindOptions<MongoFlowStateDocument, MongoFlowStateDocument> _, CancellationToken token)
                    => Answer<IAsyncCursor<MongoFlowStateDocument>>(call, static () => new MongoListCursor<MongoFlowStateDocument>([]), token));

        private Mock<IMongoCollection<BsonDocument>> Ownership()
        {
            var ownership = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
            ownership
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<BsonDocument> _, UpdateDefinition<BsonDocument> _, FindOneAndUpdateOptions<BsonDocument, BsonDocument> _, CancellationToken token)
                    => Answer<BsonDocument>("claim the collection", static () => null!, token));
            return ownership;
        }
    }
}
