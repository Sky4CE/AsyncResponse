using System.Diagnostics.Metrics;
using System.Net;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using Amazon.DynamoDBv2;
using Amazon.Runtime;
using AsyncResponse.DurableFlows.Cosmos;
using AsyncResponse.DurableFlows.DynamoDB;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.Testing;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Driver;
using Moq;
using Newtonsoft.Json.Linq;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 71, the Cosmos DB, DynamoDB and MongoDB durable-flow stores: ids that the gateway mode cannot address, ledgers
/// that the service itself does not take, the size that the growth warning judges, the container the store creates, and
/// a connection string that is not used.
/// </summary>
public sealed class Round71DocumentStoreTests
{
    private const string FlowId = "flow";
    private const string LeaseId = "mine";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Ttl = TimeSpan.FromHours(1);

    // --------------------------------------------------------- Cosmos DB: ids in gateway mode

    /// <summary>
    /// The SDK puts an id into the address of a gateway request without escaping it once more, so the service reads
    /// another id or another path. The create alone goes through, its id is in the body, and the run can never be read.
    /// </summary>
    [Theory]
    [InlineData("a%2Fb")]
    [InlineData("100%25")]
    [InlineData("%E9%B1%80")]
    [InlineData("order%3a7")]
    [InlineData(".")]
    [InlineData("..")]
    public async Task Cosmos_AnIdTheGatewayModeCannotAddress_IsRefusedBeforeTheStartIsPublished(string flowId)
    {
        var cosmos = new MemoryContainer(ConnectionMode.Gateway);
        var transport = new RecordingTransport();
        await using var provider = CosmosHost(cosmos, transport);

        var refusal = await Assert.ThrowsAsync<ArgumentException>(
            () => provider.GetRequiredService<IDurableFlows>().StartAsync<ParkNoopFlow, ParkInput>(new ParkInput(7), flowId));

        Assert.Contains("gateway mode", refusal.Message, StringComparison.Ordinal);
        Assert.Equal("flowId", refusal.ParamName);
        Assert.Equal(0, transport.Count);
        // A job that another host has published ends here in the same words, not in an error about the account's keys.
        var store = provider.GetRequiredService<IFlowStateStore>();
        await Assert.ThrowsAsync<ArgumentException>(() => store.TryCreateAsync(flowId, State(flowId), Ttl));
        Assert.Equal(0, cosmos.Writes);
    }

    [Theory]
    [InlineData(ConnectionMode.Direct, "a%2Fb")]
    [InlineData(ConnectionMode.Direct, "..")]
    [InlineData(ConnectionMode.Gateway, "100%")]
    [InlineData(ConnectionMode.Gateway, "5%-off")]
    [InlineData(ConnectionMode.Gateway, "%2")]
    [InlineData(ConnectionMode.Gateway, "%zz")]
    [InlineData(ConnectionMode.Gateway, "a..b")]
    [InlineData(ConnectionMode.Gateway, "ship-..")]
    [InlineData(ConnectionMode.Gateway, "a b+c:d;e=f")]
    public async Task Cosmos_AnyOtherId_IsAccepted(ConnectionMode mode, string flowId)
    {
        var cosmos = new MemoryContainer(mode);
        using var store = cosmos.CreateStore();

        store.ValidateCreate(flowId, State(flowId), Ttl);
        Assert.True(await store.TryCreateAsync(flowId, State(flowId), Ttl));
        Assert.Equal(flowId, (await store.LoadAsync(flowId))?.FlowId);
    }

    /// <summary>
    /// Another host may have created such a run, in direct mode. Asked at the wrong address the service answers 404 to an
    /// identity of Entra ID, and "no such run" gets a wake-up acknowledged.
    /// </summary>
    [Fact]
    public async Task Cosmos_ARunUnderSuchAnId_IsNotSaidToBeAbsent()
    {
        var cosmos = new MemoryContainer(ConnectionMode.Gateway);
        using var store = cosmos.CreateStore();

        await Assert.ThrowsAsync<ArgumentException>(() => store.LoadAsync("a%2Fb"));
        await Assert.ThrowsAsync<ArgumentException>(() => store.LoadCurrentAsync("a%2Fb"));
        // This one would name the container itself.
        await Assert.ThrowsAsync<ArgumentException>(() => store.TryDeleteAsync(".."));
    }

    // ------------------------------------------------------------- a ledger the service does not take

    /// <summary>
    /// With the budget switched off the service's own limit is what refuses a ledger. The engine ends the run on the
    /// store's word that no retry helps; any other exception it takes for an outage, and offers the same ledger again.
    /// </summary>
    [Fact]
    public async Task Cosmos_ADocumentOverTheServicesLimit_IsRefusedByName()
    {
        var cosmos = new MemoryContainer(ConnectionMode.Direct) { MaxItemBytes = 2 * 1024 * 1024 };
        using var store = cosmos.CreateStore(options => options.MaxStateBytes = null);
        var ledger = Large(2_100_000);

        AssertRefused(await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryCreateAsync(FlowId, ledger, Ttl)), "Cosmos DB", 2 * 1024 * 1024);

        Assert.True(await store.TryCreateAsync(FlowId, State(FlowId), Ttl));
        ledger.Revision = 1;
        AssertRefused(await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryUpdateAsync(FlowId, ledger, 0, Ttl)), "Cosmos DB", 2 * 1024 * 1024);
    }

    /// <summary>The answer of the service, as the SDK reads it off the wire.</summary>
    [Theory]
    [InlineData("Item size has exceeded the maximum allowed size")]
    [InlineData("Item size to update has exceeded the maximum allowed size")]
    public async Task DynamoDb_AnItemOverTheServicesLimit_IsRefusedByName(string message)
    {
        using var wire = new DynamoDbWire { Refusal = ("com.amazon.coral.validate#ValidationException", message) };
        using var store = wire.CreateStore(options => options.MaxStateBytes = null);
        var ledger = Large(420_000);

        AssertRefused(await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryCreateAsync(FlowId, ledger, Ttl)), "DynamoDB", 400 * 1024);
        ledger.Revision = 1;
        AssertRefused(await Assert.ThrowsAsync<FlowStateTooLargeException>(() => store.TryUpdateAsync(FlowId, ledger, 0, Ttl)), "DynamoDB", 400 * 1024);
    }

    /// <summary>DynamoDB calls many things a validation error, and none of the others is about the ledger's size.</summary>
    [Fact]
    public async Task DynamoDb_AnotherValidationError_StaysWhatItIs()
    {
        using var wire = new DynamoDbWire { Refusal = ("com.amazon.coral.validate#ValidationException", "One or more parameter values were invalid: Type mismatch for key flow_id") };
        using var store = wire.CreateStore(options => options.MaxStateBytes = null);

        await Assert.ThrowsAsync<AmazonDynamoDBException>(() => store.TryCreateAsync(FlowId, State(FlowId), Ttl));
    }

    /// <summary>The driver refuses to send such a document, with a FormatException, and the server to store one, with a code.</summary>
    [Theory]
    [InlineData("insert", "driver")]
    [InlineData("insert", "10334")]
    [InlineData("replace", "driver")]
    [InlineData("replace", "17420")]
    [InlineData("replace", "16493")]
    [InlineData("checkpoint", "driver")]
    [InlineData("checkpoint", "10334")]
    [InlineData("checkpoint", "17419")]
    [InlineData("checkpoint", "16493")]
    public async Task Mongo_ADocumentOverTheServersLimit_IsRefusedByName(string call, string refusal)
    {
        var failure = refusal == "driver" ? DriversSizeError() : ServersError(int.Parse(refusal), isWriteError: call == "checkpoint");
        using var store = MongoStore(insert: call == "insert" ? failure : null, update: call == "insert" ? null : failure);
        var ledger = Large(16_800_000);
        ledger.Revision = call == "checkpoint" ? 1 : 0;

        AssertRefused(
            await Assert.ThrowsAsync<FlowStateTooLargeException>(() => call == "checkpoint"
                ? store.TryUpdateAsync(FlowId, ledger, 0, Ttl)
                : store.TryCreateAsync(FlowId, ledger, Ttl)),
            "MongoDB",
            16 * 1024 * 1024);
    }

    [Fact]
    public async Task Mongo_AnyOtherFailureOfAWrite_StaysWhatItIs()
    {
        foreach (var failure in new[] { new FormatException("something else"), ServersError(2, isWriteError: false), ServersError(121, isWriteError: true) })
        {
            using var store = MongoStore(insert: failure, update: null);
            Assert.Same(failure, await Record.ExceptionAsync(() => store.TryCreateAsync(FlowId, State(FlowId), Ttl)));
        }
    }

    /// <summary>A budget above the provider's limit never refuses anything, and the message of a refusal would name a number that does not hold.</summary>
    [Fact]
    public void ABudgetAboveTheProvidersLimit_IsRefused()
    {
        new MongoDbDurableFlowOptions { MaxStateBytes = 16 * 1024 * 1024 }.Validate();
        new CosmosDurableFlowOptions { DatabaseName = "d", MaxStateBytes = 2 * 1024 * 1024 }.Validate();
        new DynamoDbDurableFlowOptions { MaxStateBytes = 400 * 1024 }.Validate();
        new MongoDbDurableFlowOptions { MaxStateBytes = null }.Validate();

        AssertNamesTheLimit(new MongoDbDurableFlowOptions { MaxStateBytes = 20_000_000 }.Validate, "MongoDbDurableFlowOptions.MaxStateBytes (20000000)", "16777216");
        AssertNamesTheLimit(new CosmosDurableFlowOptions { DatabaseName = "d", MaxStateBytes = 2_097_153 }.Validate, "CosmosDurableFlowOptions.MaxStateBytes (2097153)", "2097152");
        AssertNamesTheLimit(new DynamoDbDurableFlowOptions { MaxStateBytes = 409_601 }.Validate, "DynamoDbDurableFlowOptions.MaxStateBytes (409601)", "409600");

        static void AssertNamesTheLimit(Action validate, params string[] parts)
        {
            var refusal = Assert.Throws<InvalidOperationException>(validate);
            Assert.All(parts, part => Assert.Contains(part, refusal.Message, StringComparison.Ordinal));
        }
    }

    // --------------------------------------------------------- Cosmos DB: the size of a ledger

    /// <summary>
    /// The ledger travels as a string inside the document, so all its quotes and backslashes are escaped once more. The
    /// cap judges the document; the growth warning judged the ledger, and could come after the refusal.
    /// </summary>
    [Fact]
    public async Task Cosmos_AGrowingLedger_IsWarnedOfBeforeTheCapRefusesIt()
    {
        var options = new CosmosDurableFlowOptions
        {
            MaxStateBytes = 560_000,
            ExecutionLeaseDuration = TimeSpan.FromDays(30),
            ExecutionLeaseRenewInterval = TimeSpan.FromDays(10),
            MaxRetainedSteps = null
        };
        using var store = new MemoryContainer(ConnectionMode.Direct).CreateStore(options);
        var clock = new VirtualTimeProvider();
        var transport = new RecordingTransport();
        await using var provider = BuildProvider(transport, clock);
        var state = DurableFlowContextTestSupport.State(FlowId);
        Assert.True(await store.TryCreateAsync(FlowId, state, options.StateExpiry));
        await using var lease = await AcquireAsync(store, FlowId, options, clock);
        var logger = new CollectingLogger();
        var context = CreateContext(provider, state, store, lease, options, clock, transport, logger);
        var record = Enumerable.Range(0, 600).ToDictionary(static number => $"k{number}", static number => number);

        for (var step = 0; ; step++)
        {
            Assert.True(step < 200, "The ledger never reached the cap.");
            if (await Record.ExceptionAsync(() => context.StepAsync($"step-{step}", () => Task.FromResult(record))) is not { } refused)
                continue;

            Assert.IsType<FlowStateTooLargeException>(refused);
            break;
        }

        var warning = Assert.Single(logger.Messages, static message => message.Contains("LedgerSizeWarningBytes threshold", StringComparison.Ordinal));
        Assert.InRange(long.Parse(Regex.Match(warning, @"roughly (\d+) bytes").Groups[1].Value), 512 * 1024, 560_000);
    }

    /// <summary>
    /// The three readers of the size agree: the cap, the metric that operators set the cap by, and the warning, also for
    /// the ledger as an execution loads it. Otherwise each execution of a run between the two sizes would warn anew.
    /// </summary>
    [Fact]
    public async Task Cosmos_TheMetricAndTheWarning_JudgeTheDocumentThatIsSent()
    {
        // The digits of its instants, and the lease it gets meanwhile, are all a document may differ by.
        const int Tolerance = 200;
        var cosmos = new MemoryContainer(ConnectionMode.Direct);
        using var store = cosmos.CreateStore();
        var sizes = new List<long>();
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, all) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.flow_state.checkpoint.size")
                    all.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "provider" && Equals(tag.Value, "Cosmos DB"))
                    lock (sizes) sizes.Add(value);
            }
        });
        listener.Start();
        var ledger = State(FlowId);
        ledger.InputJson = Quotes(80_000);

        Assert.True(await store.TryCreateAsync(FlowId, ledger, Ttl));
        AssertMeasured(FlowStateSize.Take(ledger));

        ledger.Revision = 1;
        Assert.True(await store.TryAcquireLeaseAsync(FlowId, LeaseId, TimeSpan.FromMinutes(1)));
        Assert.True(await store.TryUpdateAsync(FlowId, ledger, 0, Ttl, LeaseId));
        AssertMeasured(FlowStateSize.Take(ledger));

        AssertMeasured(FlowStateSize.Take((await store.LoadAsync(FlowId))!));
        AssertMeasured(FlowStateSize.Take((await store.LoadCurrentAsync(FlowId))!));
        // The meter is the process's, and other tests write to Cosmos DB as well, but nothing of this size.
        lock (sizes)
            Assert.Equal(2, sizes.Count(size => Math.Abs(size - cosmos.DocumentBytes(FlowId)) <= Tolerance));

        void AssertMeasured(long size) => Assert.InRange(size, cosmos.DocumentBytes(FlowId) - Tolerance, cosmos.DocumentBytes(FlowId) + Tolerance);
    }

    /// <summary>A pair of surrogates may be cut in two by the writer that is measured, and still counts four bytes.</summary>
    [Fact]
    public void Cosmos_TheDefaultMeasurement_CountsEveryCharacterAsItIsSent()
    {
        var document = new CosmosFlowStateDocument
        {
            Id = "\"😀\\😀é漢",
            FlowId = "😀",
            StateJson = $"{{\"text\":\"😀\"}}{new string('漢', 5_000)}\"{new string('é', 5_000)}\"😀",
            ExpiresAtUtc = DateTime.UtcNow,
            UpdatedAtUtc = DateTime.UtcNow,
            Revision = 1
        };

        Assert.Equal(Encoding.UTF8.GetByteCount(Newtonsoft.Json.JsonConvert.SerializeObject(document)), CosmosFlowStateStore.MeasureDefaultDocumentBytes(document));
    }

    /// <summary>
    /// Every write to a container with the default policy pays for an index on each property. The store's one query asks
    /// for the id, which is indexed in any case; a container without any index cannot have the TTL the store needs.
    /// </summary>
    [Fact]
    public async Task Cosmos_TheContainerTheStoreCreates_HasNoIndexThatNobodyUses()
    {
        var cosmos = new MemoryContainer(ConnectionMode.Direct);
        using var store = cosmos.CreateStore(static options => options.AutoCreateContainer = true);

        Assert.Null(await store.LoadAsync(FlowId));

        var created = Assert.Single(cosmos.Created);
        Assert.Equal(-1, created.DefaultTimeToLive);
        Assert.Equal(IndexingMode.Consistent, created.IndexingPolicy.IndexingMode);
        Assert.True(created.IndexingPolicy.Automatic);
        Assert.Empty(created.IndexingPolicy.IncludedPaths);
        Assert.Equal("/*", Assert.Single(created.IndexingPolicy.ExcludedPaths).Path);
    }

    // ------------------------------------------------------------- a connection string that is not used

    /// <summary>The ledgers would be in another database than the one the option names, and nothing would say so.</summary>
    [Theory]
    [InlineData("mongo database", "MongoDbDurableFlowOptions.ConnectionString", "IMongoDatabase")]
    [InlineData("mongo client", "MongoDbDurableFlowOptions.ConnectionString", "IMongoClient")]
    [InlineData("cosmos client", "CosmosDurableFlowOptions.ConnectionString", "CosmosClient")]
    public async Task AConnectionStringNextToARegisteredClient_IsSaidToBeIgnored(string registered, string option, string service)
    {
        var log = new WarningLog();
        await using (var provider = ClientHost(registered, connectionString: "mongodb://user:s3cret@flows.invalid/", log))
            _ = provider.GetRequiredService<IFlowStateStore>();

        var warning = Assert.Single(log.Warnings);
        Assert.Contains($"{option} is set, but the application has registered its own {service}, which is used instead", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret", warning, StringComparison.Ordinal);

        log = new WarningLog();
        await using (var provider = ClientHost(registered, connectionString: null, log))
            _ = provider.GetRequiredService<IFlowStateStore>();
        Assert.Empty(log.Warnings);
    }

    /// <summary>The same for the database's name next to a database: named otherwise, it is ignored as well.</summary>
    [Fact]
    public async Task Mongo_ADatabaseNameNextToARegisteredDatabase_IsSaidToBeIgnored_WhenItIsAnotherOne()
    {
        var log = new WarningLog();
        await using (var provider = ClientHost("mongo database", connectionString: null, log, databaseName: "flows_db"))
            _ = provider.GetRequiredService<IFlowStateStore>();
        Assert.Contains("MongoDbDurableFlowOptions.DatabaseName is set", Assert.Single(log.Warnings), StringComparison.Ordinal);

        log = new WarningLog();
        await using (var provider = ClientHost("mongo database", connectionString: null, log, databaseName: "tests"))
            _ = provider.GetRequiredService<IFlowStateStore>();
        Assert.Empty(log.Warnings);
    }

    // ---------------------------------------------------------------------- what the docs say

    /// <summary>
    /// After an election a MySQL 8.0 group's new primary answers before it has applied what the old one had left, and is
    /// not read-only then: "no such run" from it is wrong and is believed.
    /// </summary>
    [Fact]
    public void TheDocumentation_SaysWhatAMySqlGroupNeeds()
        => Assert.Contains("group_replication_consistency = BEFORE_ON_PRIMARY_FAILOVER", Page("durable-flow-state-stores.md"), StringComparison.Ordinal);

    /// <summary>TTL needs an index, so there is no such container, and nobody should be told to provision one.</summary>
    [Fact]
    public void TheDocumentation_NamesNoContainerThatCannotExist()
    {
        var root = Round69FlowStoreDocsTests.FindRepoRoot();
        foreach (var text in new[] { Page("durable-flow-state-stores.md"), File.ReadAllText(Path.Combine(root, "README.md")) })
        {
            Assert.DoesNotContain("IndexingMode.None", text, StringComparison.Ordinal);
            Assert.DoesNotContain("AContainerWithoutIndexing", text, StringComparison.Ordinal);
        }

        Assert.Contains("\"excludedPaths\": [{ \"path\": \"/*\" }]", Page("durable-flow-state-stores.md"), StringComparison.Ordinal);
    }

    private static string Page(string name) => File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "docs", name));

    // ------------------------------------------------------------------------------- helpers

    private static FlowState State(string flowId) => new()
    {
        FlowId = flowId,
        FlowTypeName = "Round71.Flow",
        InputTypeName = "Round71.Input",
        InputJson = "{}",
        Status = FlowRunStatus.Running,
        CreatedAtUtc = DateTime.UtcNow,
        UpdatedAtUtc = DateTime.UtcNow
    };

    private static FlowState Large(int bytes)
    {
        var state = State(FlowId);
        state.InputJson = $"\"{new string('x', bytes)}\"";
        return state;
    }

    /// <summary>JSON of nothing but short strings: every quote grows with each time it is escaped.</summary>
    private static string Quotes(int strings) => $"[{string.Join(",", Enumerable.Repeat("\"\"", strings))}]";

    private static void AssertRefused(FlowStateTooLargeException refusal, string provider, long limit)
    {
        Assert.Contains(provider, refusal.Message, StringComparison.Ordinal);
        Assert.Contains("limit", refusal.Message, StringComparison.Ordinal);
        Assert.Equal(limit, refusal.MaxStateBytes);
        Assert.True(refusal.SerializedSizeBytes > limit, $"{refusal.SerializedSizeBytes} is not over {limit}.");
        Assert.Equal(FlowId, refusal.FlowId);
    }

    private static ServiceProvider CosmosHost(MemoryContainer cosmos, IWorkerTransport transport)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(cosmos.Client);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithCosmosDurableFlows(options =>
            {
                options.DatabaseName = "flows";
                options.ContainerName = "states";
                options.AutoCreateContainer = false;
            })
            .WithDurableFlow<ParkNoopFlow, ParkInput>();
        services.AddSingleton(transport);
        return services.BuildServiceProvider();
    }

    private static ServiceProvider ClientHost(string registered, string? connectionString, WarningLog log, string? databaseName = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(log);
        services.AddSingleton(typeof(ILogger<>), typeof(Logger<>));
        var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();
        if (registered == "cosmos client")
        {
            services.AddSingleton(new MemoryContainer(ConnectionMode.Direct).Client);
            builder.WithCosmosDurableFlows(options =>
            {
                options.ConnectionString = connectionString;
                options.DatabaseName = "flows";
            });
            return services.BuildServiceProvider();
        }

        var database = new Mock<IMongoDatabase>().WithTestNamespace();
        database
            .Setup(item => item.GetCollection<MongoFlowStateDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(new Mock<IMongoCollection<MongoFlowStateDocument>>().SelfPinning().Object);
        if (registered == "mongo database")
        {
            services.AddSingleton(database.Object);
        }
        else
        {
            var client = new Mock<IMongoClient>();
            client.Setup(item => item.GetDatabase(It.IsAny<string>(), It.IsAny<MongoDatabaseSettings>())).Returns(database.Object);
            services.AddSingleton(client.Object);
            databaseName ??= "flows_db";
        }

        builder.WithMongoDbDurableFlows(options =>
        {
            options.ConnectionString = connectionString;
            options.DatabaseName = databaseName;
        });
        return services.BuildServiceProvider();
    }

    /// <summary>What the driver throws when it is to write a document over its limit: the driver itself is asked for it.</summary>
    private static Exception DriversSizeError()
        => Assert.Throws<FormatException>(() => new BsonDocument("text", new string('x', 100)).ToBson(writerSettings: new BsonBinaryWriterSettings { MaxDocumentSize = 50 }));

    private static Exception ServersError(int code, bool isWriteError)
    {
        if (!isWriteError)
        {
            return new MongoCommandException(
                MongoReplicationTimeouts.Connection, "the command failed", new BsonDocument(), new BsonDocument { ["ok"] = 0, ["code"] = code, ["errmsg"] = "refused" });
        }

        var error = (WriteError)Activator.CreateInstance(
            typeof(WriteError),
            BindingFlags.Instance | BindingFlags.NonPublic,
            binder: null,
            [ServerErrorCategory.Uncategorized, code, "refused", new BsonDocument()],
            culture: null)!;
        return new MongoWriteException(MongoReplicationTimeouts.Connection, error, writeConcernError: null, innerException: null);
    }

    /// <summary>A collection without any ledger, whose writes can fail.</summary>
    private static MongoDbFlowStateStore MongoStore(Exception? insert, Exception? update)
    {
        var flows = new Mock<IMongoCollection<MongoFlowStateDocument>>().SelfPinning().WithProvisionedTtlIndex();
        flows
            .Setup(collection => collection.InsertOneAsync(It.IsAny<MongoFlowStateDocument>(), It.IsAny<InsertOneOptions>(), It.IsAny<CancellationToken>()))
            .Returns(insert is null ? Task.CompletedTask : Task.FromException(insert));
        flows
            .Setup(collection => collection.UpdateOneAsync(
                It.IsAny<FilterDefinition<MongoFlowStateDocument>>(),
                It.IsAny<UpdateDefinition<MongoFlowStateDocument>>(),
                It.IsAny<UpdateOptions>(),
                It.IsAny<CancellationToken>()))
            .Returns(update is null
                ? Task.FromResult<UpdateResult>(new UpdateResult.Acknowledged(0, 0, BsonNull.Value))
                : Task.FromException<UpdateResult>(update));
        var database = new Mock<IMongoDatabase>().WithTestNamespace();
        database
            .Setup(item => item.RunCommandAsync(It.IsAny<Command<BsonDocument>>(), It.IsAny<ReadPreference>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(static () => new BsonDocument { ["ok"] = 1, ["localTime"] = DateTime.UtcNow });
        database.Setup(item => item.GetCollection<MongoFlowStateDocument>("flows", It.IsAny<MongoCollectionSettings>())).Returns(flows.Object);
        return new MongoDbFlowStateStore(database.Object, MsOptions.Create(new MongoDbDurableFlowOptions
        {
            CollectionName = "flows",
            AutoCreateIndexes = false,
            UseOwnershipLedger = false,
            MaxStateBytes = null
        }));
    }

    /// <summary>What is logged at Warning and above.</summary>
    private sealed class WarningLog : ILoggerFactory, ILogger
    {
        private readonly List<string> _warnings = [];

        public IReadOnlyList<string> Warnings
        {
            get { lock (_warnings) return [.. _warnings]; }
        }

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                lock (_warnings) _warnings.Add(formatter(state, exception));
        }

        public void Dispose()
        {
        }
    }

    /// <summary>DynamoDB on the wire, behind the real client: a usable table, and one answer to every write of an item.</summary>
    private sealed class DynamoDbWire : HttpMessageHandler
    {
        private AmazonDynamoDBClient? _client;

        /// <summary>The type and the message of the error that every write ends with.</summary>
        public required (string Type, string Message) Refusal { get; init; }

        public DynamoDbFlowStateStore CreateStore(Action<DynamoDbDurableFlowOptions> configure)
        {
            _client = new AmazonDynamoDBClient(new BasicAWSCredentials("test", "test"), new AmazonDynamoDBConfig
            {
                ServiceURL = "http://dynamodb.round71.invalid:8000",
                AuthenticationRegion = "us-east-1",
                HttpClientFactory = new Factory(this)
            });
            var options = new DynamoDbDurableFlowOptions { TableName = "flows" };
            configure(options);
            return new DynamoDbFlowStateStore(_client, MsOptions.Create(options));
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(request.Headers.GetValues("X-Amz-Target").Single().Split('.')[^1] switch
            {
                "DescribeTable" => Json(HttpStatusCode.OK,
                    """{"Table":{"TableName":"flows","TableStatus":"ACTIVE","KeySchema":[{"AttributeName":"flow_id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"flow_id","AttributeType":"S"}]}}"""),
                "DescribeTimeToLive" => Json(HttpStatusCode.OK, """{"TimeToLiveDescription":{"AttributeName":"expires_at","TimeToLiveStatus":"ENABLED"}}"""),
                _ => Json(HttpStatusCode.BadRequest, $$"""{"__type":"{{Refusal.Type}}","message":"{{Refusal.Message}}"}""")
            });

        private static HttpResponseMessage Json(HttpStatusCode status, string body)
            => new(status) { Content = new StringContent(body, Encoding.UTF8, "application/x-amz-json-1.0") };

        protected override void Dispose(bool disposing)
        {
            if (disposing)
                _client?.Dispose();
            base.Dispose(disposing);
        }

        private sealed class Factory(HttpMessageHandler handler) : Amazon.Runtime.HttpClientFactory
        {
            public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new(handler, disposeHandler: false);

            public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;
        }
    }

    /// <summary>
    /// A Cosmos DB container in memory, with the service's answers to what the store asks: documents with their ETag,
    /// conditional writes and patches, the lease query, and its limit for a document.
    /// </summary>
    private sealed class MemoryContainer
    {
        private readonly Dictionary<string, (string Json, int Version)> _documents = [];
        private readonly Mock<CosmosClient> _client = new();

        public MemoryContainer(ConnectionMode mode)
        {
            var container = new Mock<Container>();
            container
                .Setup(item => item.ReadContainerAsync(It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(static () => Described(new ContainerProperties("states", "/flowId") { DefaultTimeToLive = -1 }));
            container
                .Setup(item => item.CreateItemAsync(It.IsAny<CosmosFlowStateDocument>(), It.IsAny<PartitionKey?>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CosmosFlowStateDocument document, PartitionKey? _, ItemRequestOptions _, CancellationToken _) => Do(() =>
                {
                    if (_documents.ContainsKey(document.Id))
                        throw Failure(HttpStatusCode.Conflict);
                    Store(document.Id, document, version: 1);
                    return Mock.Of<ItemResponse<CosmosFlowStateDocument>>();
                }));
            container
                .Setup(item => item.ReadItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((string id, PartitionKey _, ItemRequestOptions _, CancellationToken _) => Do(() => Read(id)));
            container
                .Setup(item => item.ReplaceItemAsync(It.IsAny<CosmosFlowStateDocument>(), It.IsAny<string>(), It.IsAny<PartitionKey?>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((CosmosFlowStateDocument document, string id, PartitionKey? _, ItemRequestOptions options, CancellationToken _) => Do(() =>
                {
                    Store(id, document, Expect(id, options.IfMatchEtag) + 1);
                    return Mock.Of<ItemResponse<CosmosFlowStateDocument>>();
                }));
            container
                .Setup(item => item.PatchItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<IReadOnlyList<PatchOperation>>(), It.IsAny<PatchItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((string id, PartitionKey _, IReadOnlyList<PatchOperation> operations, PatchItemRequestOptions options, CancellationToken _) => Do(() =>
                {
                    var version = Expect(id, options.IfMatchEtag);
                    var document = JObject.Parse(_documents[id].Json);
                    foreach (var operation in operations)
                    {
                        var name = operation.Path.TrimStart('/');
                        document.Remove(name);
                        if (operation.OperationType == PatchOperationType.Set)
                            document[name] = JToken.FromObject(operation.GetType().GetProperty("Value")!.GetValue(operation)!);
                    }

                    _documents[id] = (document.ToString(Newtonsoft.Json.Formatting.None), version + 1);
                    return Mock.Of<ItemResponse<CosmosFlowStateDocument>>();
                }));
            container
                .Setup(item => item.DeleteItemAsync<CosmosFlowStateDocument>(It.IsAny<string>(), It.IsAny<PartitionKey>(), It.IsAny<ItemRequestOptions>(), It.IsAny<CancellationToken>()))
                .Returns((string id, PartitionKey _, ItemRequestOptions _, CancellationToken _) => Do(() =>
                    _documents.Remove(id) ? Mock.Of<ItemResponse<CosmosFlowStateDocument>>() : throw Failure(HttpStatusCode.NotFound)));
            container
                .Setup(item => item.GetItemQueryIterator<CosmosLeaseProjection>(It.IsAny<QueryDefinition>(), It.IsAny<string?>(), It.IsAny<QueryRequestOptions>()))
                .Returns((QueryDefinition query, string? _, QueryRequestOptions _) => Query((string)query.GetQueryParameters().Single().Value));

            var database = new Mock<Database>();
            database
                .Setup(item => item.CreateContainerIfNotExistsAsync(It.IsAny<ContainerProperties>(), It.IsAny<int?>(), It.IsAny<ContainerRequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((ContainerProperties created, int? _, ContainerRequestOptions _, CancellationToken _) =>
                {
                    Created.Add(created);
                    return Described(created);
                });
            var databaseResponse = new Mock<DatabaseResponse>();
            databaseResponse.SetupGet(item => item.Database).Returns(database.Object);
            _client
                .Setup(item => item.CreateDatabaseIfNotExistsAsync("flows", It.IsAny<int?>(), It.IsAny<RequestOptions>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(databaseResponse.Object);
            _client.SetupGet(item => item.ClientOptions).Returns(new CosmosClientOptions { ConnectionMode = mode });
            _client.Setup(item => item.ReadAccountAsync()).ReturnsAsync(SessionAccount());
            _client.Setup(item => item.GetContainer("flows", "states")).Returns(container.Object);
        }

        public CosmosClient Client => _client.Object;

        /// <summary>The service's limit for a document, or none.</summary>
        public int? MaxItemBytes { get; init; }

        public int Writes { get; private set; }

        /// <summary>The containers the store has asked for.</summary>
        public List<ContainerProperties> Created { get; } = [];

        public long DocumentBytes(string id) => Encoding.UTF8.GetByteCount(_documents[id].Json);

        public CosmosFlowStateStore CreateStore(Action<CosmosDurableFlowOptions>? configure = null)
        {
            var options = new CosmosDurableFlowOptions { AutoCreateContainer = false };
            configure?.Invoke(options);
            return CreateStore(options);
        }

        public CosmosFlowStateStore CreateStore(CosmosDurableFlowOptions options)
        {
            options.DatabaseName = "flows";
            options.ContainerName = "states";
            return new CosmosFlowStateStore(Client, MsOptions.Create(options));
        }

        private static Task<T> Do<T>(Func<T> request)
        {
            try
            {
                return Task.FromResult(request());
            }
            catch (CosmosException ex)
            {
                return Task.FromException<T>(ex);
            }
        }

        private void Store(string id, CosmosFlowStateDocument document, int version)
        {
            var json = Newtonsoft.Json.JsonConvert.SerializeObject(document);
            if (Encoding.UTF8.GetByteCount(json) > MaxItemBytes)
                throw Failure(HttpStatusCode.RequestEntityTooLarge);
            _documents[id] = (json, version);
            Writes++;
        }

        private int Expect(string id, string? etag)
        {
            if (!_documents.TryGetValue(id, out var found))
                throw Failure(HttpStatusCode.NotFound);
            return $"etag-{found.Version}" == etag ? found.Version : throw Failure(HttpStatusCode.PreconditionFailed);
        }

        private ItemResponse<CosmosFlowStateDocument> Read(string id)
        {
            if (!_documents.TryGetValue(id, out var found))
                throw Failure(HttpStatusCode.NotFound);
            var response = new Mock<ItemResponse<CosmosFlowStateDocument>>();
            response.SetupGet(item => item.ETag).Returns($"etag-{found.Version}");
            response.SetupGet(item => item.Resource).Returns(Newtonsoft.Json.JsonConvert.DeserializeObject<CosmosFlowStateDocument>(found.Json)!);
            return response.Object;
        }

        private FeedIterator<CosmosLeaseProjection> Query(string id)
        {
            var more = true;
            var iterator = new Mock<FeedIterator<CosmosLeaseProjection>>();
            iterator.SetupGet(item => item.HasMoreResults).Returns(() => more);
            iterator.Setup(item => item.ReadNextAsync(It.IsAny<CancellationToken>())).ReturnsAsync(() =>
            {
                more = false;
                List<CosmosLeaseProjection> rows = [];
                if (_documents.TryGetValue(id, out var found))
                {
                    var row = Newtonsoft.Json.JsonConvert.DeserializeObject<CosmosLeaseProjection>(found.Json)!;
                    row.ETag = $"etag-{found.Version}";
                    rows.Add(row);
                }

                var page = new Mock<FeedResponse<CosmosLeaseProjection>>();
                page.Setup(item => item.GetEnumerator()).Returns(() => ((IEnumerable<CosmosLeaseProjection>)rows).GetEnumerator());
                return page.Object;
            });
            return iterator.Object;
        }

        private static ContainerResponse Described(ContainerProperties properties)
        {
            var response = new Mock<ContainerResponse>();
            response.SetupGet(item => item.Resource).Returns(properties);
            return response.Object;
        }

        private static CosmosException Failure(HttpStatusCode status) => new(status.ToString(), status, 0, "activity", 0);

        // AccountProperties has no public constructor: built from the account JSON the SDK parses.
        private static AccountProperties SessionAccount()
            => Newtonsoft.Json.JsonConvert.DeserializeObject<AccountProperties>(
                """
                {"id":"account","userConsistencyPolicy":{"defaultConsistencyLevel":"Session"},
                 "writableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}],
                 "readableLocations":[{"name":"West Europe","databaseAccountEndpoint":"https://account-westeurope.documents.azure.com:443/"}]}
                """)!;
    }
}
