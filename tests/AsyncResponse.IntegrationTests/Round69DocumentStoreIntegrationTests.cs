using System.Collections.Concurrent;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.DynamoDB;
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
/// Round 69 against a real DynamoDB endpoint and a real MongoDB: a checkpoint the AWS SDK sends twice,
/// tables and collections the stores refuse at host start, and a ledger an earlier release created with
/// a text revision.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69DocumentStoreIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    // ------------------------------------------------------------------------------ DynamoDB

    /// <summary>
    /// The server applies the checkpoint, its answer is lost on the way, and the SDK sends it again: that is the
    /// store's own write, not a lost race.
    /// </summary>
    [Fact]
    public async Task DynamoDb_ACheckpointWhoseAnswerWasLost_IsReportedAsWritten()
    {
        var network = new AnswerLosingHandler();
        using var client = DynamoDbClient(network);
        var table = NewTableName();
        try
        {
            using var store = DynamoDbStore(client, table);
            var ledger = CreateState("resent");
            Assert.True(await store.TryCreateAsync("resent", ledger, TimeSpan.FromMinutes(5)));
            Assert.True(await store.TryAcquireLeaseAsync("resent", "mine", TimeSpan.FromMinutes(1)));

            ledger.Revision = 1;
            ledger.LastMessage = "breadcrumb";
            network.LoseTheNextUpdatesAnswer();
            var before = network.Updates;
            var written = await store.TryUpdateAsync("resent", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine");

            Assert.Equal(2, network.Updates - before);
            Assert.Equal("breadcrumb", (await store.LoadAsync("resent"))!.LastMessage);
            if (!written)
            {
                // The store knows its own write by the item that comes back with the failed condition.
                var returned = await ReturnsTheItemOfAFailedConditionAsync(client, table, "resent");
                Assert.Fail(
                    "the store reported its own stored checkpoint as a lost race; this DynamoDB endpoint "
                    + (returned ? "returns" : "does not return")
                    + " the item with a failed condition (ReturnValuesOnConditionCheckFailure), as DynamoDB itself does");
            }

            // The execution goes on from it, and another writer's ledger still is a lost race.
            ledger.Revision = 2;
            Assert.True(await store.TryUpdateAsync("resent", ledger, expectedRevision: 1, TimeSpan.FromMinutes(5), "mine"));
            var late = CreateState("resent");
            late.Revision = 2;
            late.LastMessage = "a late write";
            Assert.False(await store.TryUpdateAsync("resent", late, expectedRevision: 1, TimeSpan.FromMinutes(5), "mine"));
        }
        finally
        {
            await DeleteTableAsync(client, table);
        }
    }

    /// <summary>
    /// Red before: the host started on each of these tables, accepted flow starts, and every job of
    /// theirs went to the dead-letter queue.
    /// </summary>
    [Fact]
    public async Task DynamoDb_ATableTheStoreRefuses_FailsTheHostStart()
    {
        using var client = DynamoDbClient(new AnswerLosingHandler());
        var table = NewTableName();
        try
        {
            Task StartAsync() => StartHostAsync(
                services => services.AddSingleton<IAmazonDynamoDB>(client),
                builder => builder.WithDynamoDbDurableFlows(options =>
                {
                    options.TableName = table;
                    options.AutoCreateTable = false;
                }));

            await AssertRefusedAsync(StartAsync, "does not exist");

            await CreateTableAsync(client, table, "id");
            await AssertRefusedAsync(StartAsync, "partition key named 'flow_id'");

            await DeleteTableAsync(client, table);
            await CreateTableAsync(client, table, "flow_id");
            await AssertRefusedAsync(StartAsync, "does not have TTL enabled");

            // Provisioned as the store wants it, the host starts.
            await client.UpdateTimeToLiveAsync(new UpdateTimeToLiveRequest
            {
                TableName = table,
                TimeToLiveSpecification = new TimeToLiveSpecification { AttributeName = "expires_at", Enabled = true }
            });
            await EventuallyAsync(StartAsync);
        }
        finally
        {
            await DeleteTableAsync(client, table);
        }
    }

    /// <summary>A missing table is no refusal while the store may create it, and the host start does not create it.</summary>
    [Fact]
    public async Task DynamoDb_AHostStart_LeavesTheTableToTheFirstOperation()
    {
        using var client = DynamoDbClient(new AnswerLosingHandler());
        var table = NewTableName();
        try
        {
            await StartHostAsync(
                services => services.AddSingleton<IAmazonDynamoDB>(client),
                builder => builder.WithDynamoDbDurableFlows(options => options.TableName = table));

            await Assert.ThrowsAsync<ResourceNotFoundException>(() => client.DescribeTableAsync(table));
        }
        finally
        {
            await DeleteTableAsync(client, table);
        }
    }

    // ------------------------------------------------------------------------------- MongoDB

    /// <summary>Red before: the host started on each of these collections and refused them at the first flow.</summary>
    [Fact]
    public async Task Mongo_ACollectionTheStoreRefuses_FailsTheHostStart()
    {
        await WithMongoAsync("df_mongo_start", async database =>
        {
            Task StartAsync(string collection, bool autoCreateIndexes) => StartHostAsync(
                services => services.AddSingleton(database),
                builder => builder.WithMongoDbDurableFlows(options =>
                {
                    options.CollectionName = collection;
                    options.AutoCreateIndexes = autoCreateIndexes;
                }));

            await database.CreateCollectionAsync("without_ttl");
            await AssertRefusedAsync(() => StartAsync("without_ttl", autoCreateIndexes: false), "has no TTL index");

            await database.CreateCollectionAsync("folding", new CreateCollectionOptions { Collation = new Collation("en", strength: CollationStrength.Secondary) });
            await AssertRefusedAsync(() => StartAsync("folding", autoCreateIndexes: true), "collation");

            await database.GetCollection<BsonDocument>("asyncresponse_ownership").InsertOneAsync(
                new BsonDocument { ["_id"] = "jobs_counters", ["component"] = "MongoDB channel", ["purpose"] = "MessageCollection counters" });
            await AssertRefusedAsync(() => StartAsync("jobs_counters", autoCreateIndexes: true), "already claimed by the MongoDB channel");

            // Usable ones start the host, which neither creates nor claims them.
            await StartAsync("fresh", autoCreateIndexes: true);
            await database.GetCollection<BsonDocument>("without_ttl").Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(
                Builders<BsonDocument>.IndexKeys.Ascending("expires_at_utc"),
                new CreateIndexOptions { ExpireAfter = TimeSpan.Zero }));
            await StartAsync("without_ttl", autoCreateIndexes: false);

            Assert.DoesNotContain("fresh", await (await database.ListCollectionNamesAsync()).ToListAsync());
            Assert.Equal(1, await database.GetCollection<BsonDocument>("asyncresponse_ownership").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        });
    }

    /// <summary>
    /// A server that takes the connection and says nothing: the driver would hold the start for its own
    /// 30 seconds. The store's shorter limit ends the wait, and the host starts.
    /// </summary>
    [Fact]
    public async Task Mongo_ASilentServer_DoesNotFailTheHostStart()
    {
        var target = new MongoUrl(Fixture.MongoDbConnectionString).Server;
        await using var proxy = new FaultProxy(target.Host, target.Port);
        proxy.Freeze();
        using var client = new MongoClient($"mongodb://{proxy.Host}:{proxy.Port}/?directConnection=true");
        var log = new WarningLogger<MongoDbFlowStateStore>();

        await StartHostAsync(
            services => services
                .AddSingleton(client.GetDatabase("df_mongo_silent"))
                .AddSingleton<ILogger<MongoDbFlowStateStore>>(log),
            builder => builder.WithMongoDbDurableFlows()).WaitAsync(TimeSpan.FromMinutes(2));

        var (message, exception) = Assert.Single(log.Warnings);
        Assert.Contains("while the host started", message, StringComparison.Ordinal);
        Assert.Contains("did not finish within 10s", Assert.IsType<TimeoutException>(exception).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// What a host with a string format for <c>long</c> stored under an earlier release. Red before: the
    /// number the store looked for never matched the text, so no checkpoint of this run succeeded.
    /// </summary>
    [Fact]
    public async Task Mongo_ALedgerCreatedWithATextRevision_IsCheckpointedOn()
    {
        await WithMongoAsync("df_mongo_text", async database =>
        {
            var documents = database.GetCollection<BsonDocument>("flow_state");
            using var store = new MongoDbFlowStateStore(database, Options.Create(new MongoDbDurableFlowOptions { CollectionName = "flow_state" }));
            Assert.True(await store.TryCreateAsync("text", CreateState("text"), TimeSpan.FromMinutes(5)));
            await documents.UpdateOneAsync(new BsonDocument("_id", "text"), new BsonDocument("$set", new BsonDocument("revision", "0")));

            var ledger = (await store.LoadAsync("text"))!;
            Assert.Equal(0, ledger.Revision);
            Assert.True(await store.TryAcquireLeaseAsync("text", "mine", TimeSpan.FromMinutes(1)));
            ledger.Revision = 1;
            Assert.True(await store.TryUpdateAsync("text", ledger, expectedRevision: 0, TimeSpan.FromMinutes(5), "mine"));
            ledger.Revision = 2;
            Assert.True(await store.TryUpdateAsync("text", ledger, expectedRevision: 1, TimeSpan.FromMinutes(5), "mine"));

            Assert.Equal(new BsonInt64(2), (await documents.Find(new BsonDocument("_id", "text")).SingleAsync())["revision"]);
        });
    }

    // ------------------------------------------------------------------------------- helpers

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

    private static async Task AssertRefusedAsync(Func<Task> start, string reason)
        => Assert.Contains(reason, (await Assert.ThrowsAsync<InvalidOperationException>(start)).Message, StringComparison.Ordinal);

    private static string NewTableName() => "AsyncResponseRound69" + Guid.NewGuid().ToString("N");

    private static DynamoDbFlowStateStore DynamoDbStore(IAmazonDynamoDB client, string table)
        => new(client, Options.Create(new DynamoDbDurableFlowOptions { TableName = table }));

    private AmazonDynamoDBClient DynamoDbClient(HttpMessageHandler network)
        => new(
            new BasicAWSCredentials("test", "test"),
            new AmazonDynamoDBConfig
            {
                ServiceURL = Fixture.LocalStackServiceUrl,
                AuthenticationRegion = "us-east-1",
                HttpClientFactory = new HandlerFactory(network)
            });

    private static async Task CreateTableAsync(IAmazonDynamoDB client, string table, string key)
    {
        await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = table,
            BillingMode = BillingMode.PAY_PER_REQUEST,
            AttributeDefinitions = [new AttributeDefinition(key, ScalarAttributeType.S)],
            KeySchema = [new KeySchemaElement(key, KeyType.HASH)]
        });
        await EventuallyAsync(async () => Assert.Equal(TableStatus.ACTIVE, (await client.DescribeTableAsync(table)).Table.TableStatus));
    }

    private static async Task DeleteTableAsync(IAmazonDynamoDB client, string table)
    {
        try
        {
            await client.DeleteTableAsync(table);
            await EventuallyAsync(async () => await Assert.ThrowsAsync<ResourceNotFoundException>(() => client.DescribeTableAsync(table)));
        }
        catch (ResourceNotFoundException)
        {
        }
    }

    private static async Task<bool> ReturnsTheItemOfAFailedConditionAsync(IAmazonDynamoDB client, string table, string flowId)
    {
        var refused = await Assert.ThrowsAsync<ConditionalCheckFailedException>(() => client.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = table,
            Key = new Dictionary<string, AttributeValue> { ["flow_id"] = new() { S = flowId } },
            UpdateExpression = "SET probe = :one",
            ConditionExpression = "attribute_not_exists(flow_id)",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":one"] = new() { N = "1" } },
            ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD
        }));
        return refused.Item is { Count: > 0 };
    }

    private async Task WithMongoAsync(string prefix, Func<IMongoDatabase, Task> test)
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        await EventuallyAsync(async () => await (await client.ListDatabaseNamesAsync()).AnyAsync());
        var databaseName = NewIdentifier(prefix, 63);
        try
        {
            await test(client.GetDatabase(databaseName));
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    /// <summary>The network between the SDK and the server: the answer to one UpdateItem gets lost after the server has sent it.</summary>
    private sealed class AnswerLosingHandler() : DelegatingHandler(new HttpClientHandler())
    {
        private int _armed;
        private int _updates;

        /// <summary>UpdateItem requests the server has answered.</summary>
        public int Updates => Volatile.Read(ref _updates);

        public void LoseTheNextUpdatesAnswer() => Volatile.Write(ref _armed, 1);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var response = await base.SendAsync(request, cancellationToken);
            if (!request.Headers.TryGetValues("X-Amz-Target", out var target) || !target.Single().EndsWith(".UpdateItem", StringComparison.Ordinal))
                return response;

            Interlocked.Increment(ref _updates);
            if (Interlocked.Exchange(ref _armed, 0) == 0)
                return response;

            response.Dispose();
            throw new HttpRequestException("The response ended prematurely.", new IOException("Connection reset by peer"));
        }
    }

    private sealed class HandlerFactory(HttpMessageHandler handler) : HttpClientFactory
    {
        public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new(handler, disposeHandler: false);

        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;

        public override bool DisposeHttpClientsAfterUse(IClientConfig clientConfig) => false;
    }

    private sealed class WarningLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(string Message, Exception? Exception)> Warnings { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                Warnings.Enqueue((formatter(state, exception), exception));
        }
    }
}
