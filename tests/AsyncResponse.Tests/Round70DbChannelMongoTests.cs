using System.Reflection;
using AsyncResponse.Channels.MongoDB;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Bson.Serialization.Conventions;
using MongoDB.Driver;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The store behind the MongoDB channel: the index its pages are read through, what it says about indexes
/// somebody else creates, and its string ids under mapping conventions of the host.
/// </summary>
public sealed class Round70DbChannelMongoTests
{
    private const string Messages = "asyncresponse_channel_messages";

    // ---------------------------------------------------------------------------------------
    // The index of a page
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A page is the next 64 responses of an id by <c>created_at</c> and <c>_id</c>. Only an index in exactly
    /// that order hands them out one by one; through a shorter one the server reads and sorts everything behind
    /// the cursor for each page, and a long history costs the square of its length.
    /// </summary>
    [Fact]
    public async Task TheLookupIndex_HasTheOrderOfAPage()
    {
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        var created = new List<CreateIndexModel<MongoChannelMessageDocument>>();
        var messages = Indexed(database, created);
        Indexed<MongoRecoveryStateDocument>(database, []);
        Indexed<MongoChannelSubscriberDocument>(database, []);
        SortDefinition<MongoChannelMessageDocument>? sort = null;
        messages
            .Setup(collection => collection.FindAsync(
                It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                It.IsAny<FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(),
                It.IsAny<CancellationToken>()))
            .Returns((FilterDefinition<MongoChannelMessageDocument> _, FindOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> options, CancellationToken _) =>
            {
                sort = options.Sort;
                return Task.FromResult<IAsyncCursor<MongoChannelMessageDocument>>(new MongoListCursor<MongoChannelMessageDocument>([]));
            });
        using var store = new MongoDbChannelStore(database.Object, Options.Create(new MongoDbAsyncResponseChannelOptions { UseOwnershipLedger = false }));

        Assert.Empty(await store.LoadMessagesAsync("corr", DateTimeOffset.UnixEpoch, 64, null, null, CancellationToken.None));

        var args = new RenderArgs<MongoChannelMessageDocument>(BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry);
        var lookup = Assert.Single(created, model => model.Keys.Render(args).Contains("correlation_id"));
        Assert.Equal(new BsonDocument { ["correlation_id"] = 1, ["created_at"] = 1, ["_id"] = 1 }, lookup.Keys.Render(args));
        Assert.Equal(lookup.Keys.Render(args).Skip(1), sort!.Render(args));
        // Under a name of its own: the shorter index of an earlier version stays for the hosts that still run it.
        Assert.Equal($"{Messages}_correlation_created_id_idx", lookup.Options.Name);
    }

    // ---------------------------------------------------------------------------------------
    // Indexes somebody else creates
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// With <c>AutoCreateIndexes = false</c> the store looks once and says what is missing and what that costs. The
    /// index of an earlier version serves every poll and only makes a long history slow, so it is worth a line but no
    /// warning. One on <c>correlation_id</c> alone makes each poll read everything the id has kept.
    /// </summary>
    [Theory]
    [InlineData("correlation_id, created_at, _id", null)]
    [InlineData("correlation_id, created_at, _id, acked_at", null)]
    [InlineData("correlation_id, created_at", LogLevel.Information)]
    [InlineData("correlation_id", LogLevel.Warning)]
    [InlineData("created_at, correlation_id", LogLevel.Warning)]
    public async Task AnIndexTheOperatorCreated_IsMeasuredByWhatAPageNeeds(string keys, LogLevel? remark)
    {
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        var ttl = new BsonDocument { ["name"] = "ttl", ["key"] = new BsonDocument("expires_at", 1), ["expireAfterSeconds"] = 0 };
        database.WithLooseCollection<MongoRecoveryStateDocument>().WithListedIndexes(ttl, Index("correlation_id"));
        database.WithLooseCollection<MongoChannelSubscriberDocument>().WithListedIndexes(ttl, Index("correlation_id"));
        database.WithLooseCollection<MongoChannelMessageDocument>().WithListedIndexes(ttl, Index(keys));
        var log = new LevelLogger();
        using var store = new MongoDbChannelStore(
            database.Object,
            Options.Create(new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }),
            logger: log);

        await store.EnsureCreatedAsync();

        if (remark is null)
        {
            Assert.Empty(log.Lines);
            return;
        }

        var (level, line) = Assert.Single(log.Lines);
        Assert.Equal(remark, level);
        Assert.Contains(Messages, line, StringComparison.Ordinal);
        Assert.Contains("{ correlation_id: 1, created_at: 1, _id: 1 }", line, StringComparison.Ordinal);

        static BsonDocument Index(string keys)
            => new() { ["name"] = "lookup", ["key"] = new BsonDocument(keys.Split(", ").Select(static key => new BsonElement(key, 1))) };
    }

    // ---------------------------------------------------------------------------------------
    // Conventions of the host
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Applications register conventions for all types, one that stores string ids as <c>ObjectId</c> among them. The ids of
    /// a registration and of a waiter are no such thing: converted, each of them fails as "not a valid 24 digit hex
    /// string", and with it every wait.
    /// </summary>
    [Fact]
    public void StringIds_StayStrings_UnderAConventionOfTheHost()
    {
        var context = new Round65IsolatedBsonLoadContext();
        string[] observed;
        try
        {
            var probe = context.LoadFromAssemblyPath(typeof(Round70DbChannelMongoTests).Assembly.Location)
                .GetType(typeof(Round70HostConventionProbe).FullName!, throwOnError: true)!
                .GetMethod(nameof(Round70HostConventionProbe.StringIdsAsObjectIds), BindingFlags.Static | BindingFlags.Public)!;
            observed = (string[])probe.Invoke(null, BindingFlags.DoNotWrapExceptions, binder: null, parameters: null, culture: null)!;
        }
        finally
        {
            context.Unload();
        }

        // The host's own document shows that its convention is in force.
        Assert.Equal(["ObjectId", "order-1:registration", "order-1:registration", "order-1:registration", "order-1:registration"], observed);
    }

    private static Mock<IMongoCollection<T>> Indexed<T>(Mock<IMongoDatabase> database, List<CreateIndexModel<T>> created)
    {
        var indexes = new Mock<IMongoIndexManager<T>>(MockBehavior.Loose);
        indexes
            .Setup(manager => manager.CreateOneAsync(It.IsAny<CreateIndexModel<T>>(), It.IsAny<CreateOneIndexOptions>(), It.IsAny<CancellationToken>()))
            .Returns((CreateIndexModel<T> model, CreateOneIndexOptions _, CancellationToken _) =>
            {
                created.Add(model);
                return Task.FromResult("index");
            });
        var collection = database.WithLooseCollection<T>();
        collection.SetupGet(item => item.Indexes).Returns(indexes.Object);
        return collection;
    }

    private sealed class LevelLogger : ILogger
    {
        public List<(LogLevel Level, string Line)> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel > LogLevel.Debug) // The mocked database cannot list its collections, which is said there.
                Lines.Add((logLevel, formatter(state, exception)));
        }
    }
}

/// <summary>
/// Runs inside <see cref="Round65IsolatedBsonLoadContext"/>, because conventions and class maps are process-wide: registers
/// the host's convention, then writes the ids of the channel's documents and looks for them. Returns plain strings, so that
/// nothing crosses the context's boundary as a type of the driver.
/// </summary>
internal static class Round70HostConventionProbe
{
    private const string Id = "order-1:registration";

    public static string[] StringIdsAsObjectIds()
    {
        ConventionRegistry.Register("host", new ConventionPack { new StringIdStoredAsObjectIdConvention() }, static _ => true);

        return
        [
            new HostDocument { Id = ObjectId.GenerateNewId().ToString() }.ToBsonDocument()["_id"].BsonType.ToString(),
            Written(new MongoRecoveryStateDocument { Id = Id }),
            LookedFor(Builders<MongoRecoveryStateDocument>.Filter.Eq(static document => document.Id, Id)),
            Written(new MongoChannelSubscriberDocument { Id = Id }),
            LookedFor(Builders<MongoChannelSubscriberDocument>.Filter.Eq(static document => document.Id, Id))
        ];

        static string Written<T>(T document) => document.ToBsonDocument()["_id"].ToString()!;

        static string LookedFor<T>(FilterDefinition<T> filter)
            => filter.Render(new RenderArgs<T>(BsonSerializer.LookupSerializer<T>(), BsonSerializer.SerializerRegistry))["_id"].ToString()!;
    }

    private sealed class HostDocument
    {
        [BsonElement("_id")]
        public string Id { get; set; } = "";
    }
}
