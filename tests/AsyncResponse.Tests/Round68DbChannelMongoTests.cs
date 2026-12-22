using System.Reflection;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.DurableFlows.MongoDB;
using AsyncResponse.Transports.MongoDB;
using Microsoft.Extensions.DependencyInjection;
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
/// Round 68, the MongoDB channel store and the source it shares with its siblings: the cluster key
/// names hosts and ports although the driver redacts a server address's text; the Guid ids are
/// standard BSON binary whatever Guid serializer the host registered; a throwing logging provider
/// cannot fail the managed-index check; and the sweep's page leaves out the envelope of a document
/// recovery already owns.
/// </summary>
public sealed class Round68DbChannelMongoTests
{
    private static readonly Guid Id = new("00112233-4455-6677-8899-aabbccddeeff");

    public static TheoryData<Type> MongoAnchors =>
    [
        typeof(MongoDbAsyncResponseChannelOptions),
        typeof(MongoDbAsyncResponseTransportOptions),
        typeof(MongoDbDurableFlowOptions)
    ];

    public static TheoryData<Type> GuidSerializerAnchors =>
    [
        typeof(MongoDbAsyncResponseChannelOptions),
        typeof(MongoDbAsyncResponseTransportOptions)
    ];

    /// <summary>
    /// Every package's copy of the key. Before: it was built from the address's text, which the
    /// driver answers with one fixed word for every server, so all clusters shared one key.
    /// </summary>
    [Theory]
    [MemberData(nameof(MongoAnchors))]
    public void ClusterKey_NamesEveryServersHostAndPort(Type anchor)
    {
        var clusterKey = anchor.Assembly
            .GetType("AsyncResponse.Internal.MongoNamespaceRegistry", throwOnError: true)!
            .GetMethod("ClusterKey", BindingFlags.Static | BindingFlags.NonPublic)!;

        string Key(params MongoServerAddress[] servers)
        {
            var client = new Mock<IMongoClient>();
            client.SetupGet(c => c.Settings).Returns(new MongoClientSettings { Servers = servers });
            var database = new Mock<IMongoDatabase>();
            database.SetupGet(d => d.Client).Returns(client.Object);
            return (string)clusterKey.Invoke(null, [database.Object])!;
        }

        var key = Key(new MongoServerAddress("mongo-b", 27018), new MongoServerAddress("mongo-a", 27017));

        Assert.Equal("mongo-a:27017,mongo-b:27018", key);
        // The order in the connection string does not matter, the servers do.
        Assert.Equal(key, Key(new MongoServerAddress("mongo-a", 27017), new MongoServerAddress("mongo-b", 27018)));
        Assert.NotEqual(key, Key(new MongoServerAddress("mongo-c", 27017), new MongoServerAddress("mongo-d", 27018)));
    }

    /// <summary>
    /// A channel and a transport on two clusters may use the same database and collection names.
    /// Before: with one key for all clusters, the store resolved second failed as a collision.
    /// </summary>
    [Fact]
    public void ChannelAndTransport_OnDifferentClusters_MayShareDatabaseAndCollectionNames()
    {
        // The clients are never used, so the names (reserved, never resolvable) are never contacted
        // for an operation.
        static ServiceProvider Build(string transportHost)
        {
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddAsyncResponse()
                .WithMongoDbChannel(options =>
                {
                    options.ConnectionString = "mongodb://cluster-a.invalid:27017";
                    options.DatabaseName = "app";
                    options.MessageCollection = "messages";
                })
                .WithMongoDbTransport(options =>
                {
                    options.ConnectionString = $"mongodb://{transportHost}:27017";
                    options.DatabaseName = "app";
                    options.MessageCollection = "messages";
                });
            return services.BuildServiceProvider();
        }

        using (var twoClusters = Build("cluster-b.invalid"))
        {
            Assert.NotNull(twoClusters.GetRequiredService<MongoDbChannelStore>());
            Assert.NotNull(twoClusters.GetRequiredService<MongoDbTransportStore>());
        }

        // Control: on one cluster the same names are still refused.
        using var oneCluster = Build("cluster-a.invalid");
        Assert.NotNull(oneCluster.GetRequiredService<MongoDbChannelStore>());
        var collision = Assert.Throws<InvalidOperationException>(oneCluster.GetRequiredService<MongoDbTransportStore>);
        Assert.Contains("'app.messages'", collision.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Under a host's own <c>IBsonSerializer&lt;Guid&gt;</c> the channel's documents still write,
    /// filter on, and read back standard binary ids. Before: the first use of any of them threw
    /// <see cref="NotSupportedException"/>, because the attribute on the member could only
    /// reconfigure the driver's own Guid serializer.
    /// </summary>
    [Fact]
    public void ChannelDocuments_UnderAHostOwnGuidSerializer_KeepStandardBinaryIds()
    {
        var observed = RunIsolated(nameof(Round68HostRegisteredGuidProbes.OwnGuidSerializer));

        // The host's serializer really is what the (private) registry answers for Guid…
        Assert.Equal(nameof(Round68HostRegisteredGuidProbes.HostGuidSerializer), observed[0]);
        // …the ids written by the three documents and compared by a claim are standard binary…
        Assert.Equal(["UuidStandard", "UuidStandard", "UuidStandard", "UuidStandard"], observed[1].Split(','));
        // …and each document reads its id back.
        Assert.Equal(["True", "True", "True"], observed[2].Split(','));
    }

    /// <summary>
    /// The two shared serializers, in both packages that compile them: subtype 4 with the id's
    /// big-endian bytes, which is what the stores have always written, and null for an absent
    /// optional id. Before: neither type existed.
    /// </summary>
    [Theory]
    [MemberData(nameof(GuidSerializerAnchors))]
    public void GuidSerializers_KeepTheStoredFormat(Type anchor)
    {
        IBsonSerializer Serializer(string name)
            => (IBsonSerializer)Activator.CreateInstance(anchor.Assembly.GetType($"AsyncResponse.Internal.{name}", throwOnError: true)!)!;

        var stored = new BsonBinaryData(Id, GuidRepresentation.Standard);
        Assert.Equal(BsonBinarySubType.UuidStandard, stored.SubType);
        Assert.Equal(Id.ToByteArray(bigEndian: true), stored.Bytes);

        Assert.Equal(stored, Serializer("StandardBsonGuidSerializer").ToBsonValue(Id));
        Assert.Equal(stored, Serializer("NullableStandardBsonGuidSerializer").ToBsonValue(Id));
        Assert.Equal(BsonNull.Value, Serializer("NullableStandardBsonGuidSerializer").ToBsonValue(null));
    }

    /// <summary>
    /// The check of operator-managed indexes is a diagnostic, so nothing it logs may fail the
    /// operation that triggered it. Before: the line in its catch was unguarded, and a throwing
    /// provider failed every channel operation, for good, because the check never latched.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ManagedIndexCheck_UnderAThrowingLoggingProvider_DoesNotFailTheOperation(bool indexesCanBeListed)
    {
        var indexes = new Mock<IMongoIndexManager<MongoRecoveryStateDocument>>(MockBehavior.Loose);
        var listing = indexes.Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>()));
        if (indexesCanBeListed)
            listing.ReturnsAsync(() => new MongoListCursor<BsonDocument>([])); // no indexes: both warnings are due
        else
            listing.ThrowsAsync(new TimeoutException("the server did not answer"));

        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database.WithLooseCollection<MongoRecoveryStateDocument>().SetupGet(collection => collection.Indexes).Returns(indexes.Object);
        database.WithLooseCollection<MongoChannelMessageDocument>().WithListedIndexes();
        database.WithLooseCollection<MongoChannelSubscriberDocument>().WithListedIndexes();

        // An empty fragment is contained in every message, so every line this provider gets throws.
        var logger = new RecordingThrowingLogger<MongoDbChannelStore> { ThrowOnMessageContaining = "" };
        using var store = new MongoDbChannelStore(
            database.Object,
            Options.Create(new MongoDbAsyncResponseChannelOptions { AutoCreateIndexes = false, UseOwnershipLedger = false }),
            logger: logger);

        await store.EnsureCreatedAsync();
        await store.EnsureCreatedAsync();

        // Latched after the first call, as it is under a provider that works.
        indexes.Verify(manager => manager.ListAsync(It.IsAny<CancellationToken>()), Times.Once);
    }

    /// <summary>
    /// The sweep re-reads a correlation id's rows on every pass, and a recovery-claimed one never
    /// gets an <c>acked_at</c>. Before: its whole envelope travelled again on each of those reads,
    /// although no waiter can be given it any more.
    /// </summary>
    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    public void SweepProjection_CarriesTheEnvelopeOnlyOfAnOpenDocument(bool acknowledged, bool recoveryClaimed, bool carriesEnvelope)
    {
        var projection = MongoDbChannelStore.SweepProjection
            .Render(new RenderArgs<MongoChannelMessageDocument>(
                BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(),
                BsonSerializer.SerializerRegistry))
            .Document;
        BsonValue envelope = new BsonString("{}");
        BsonValue nothing = BsonNull.Value;
        var document = new BsonDocument
        {
            ["envelope_json"] = envelope,
            ["acked_at"] = acknowledged ? new BsonDateTime(DateTime.UnixEpoch) : nothing,
            ["recovery_claimed"] = recoveryClaimed
        };

        Assert.Equal(carriesEnvelope ? envelope : nothing, Evaluate(projection["envelope_json"], document));

        // A document without an acked_at element at all counts as not acknowledged.
        document.Remove("acked_at");
        Assert.Equal(recoveryClaimed ? nothing : envelope, Evaluate(projection["envelope_json"], document));
    }

    /// <summary>The aggregation expressions the sweep's projection uses, as the server evaluates them.</summary>
    private static BsonValue Evaluate(BsonValue expression, BsonDocument document)
    {
        if (expression is BsonString text && text.Value.StartsWith('$'))
            return document.GetValue(text.Value[1..], BsonNull.Value);
        if (expression is not BsonDocument operation)
            return expression;

        var name = operation.GetElement(0).Name;
        var arguments = operation[0].AsBsonArray;
        switch (name)
        {
            case "$cond":
                return Evaluate(arguments[Evaluate(arguments[0], document).AsBoolean ? 1 : 2], document);
            case "$and":
                return arguments.All(argument => Evaluate(argument, document).AsBoolean);
            case "$eq":
                return Evaluate(arguments[0], document).Equals(Evaluate(arguments[1], document));
            case "$ne":
                return !Evaluate(arguments[0], document).Equals(Evaluate(arguments[1], document));
            case "$ifNull":
                var value = Evaluate(arguments[0], document);
                return value.IsBsonNull ? Evaluate(arguments[1], document) : value;
            default:
                throw new NotSupportedException($"The projection uses {name}, which this evaluator does not know.");
        }
    }

    /// <summary>
    /// Runs one <see cref="Round68HostRegisteredGuidProbes"/> method against private copies of the
    /// driver and the channel package (their process-wide serializer registry and class maps
    /// included), so the host's registration cannot leak into the rest of the run.
    /// </summary>
    private static string[] RunIsolated(string probeName)
    {
        var context = new Round65IsolatedBsonLoadContext();
        try
        {
            var probe = context.LoadFromAssemblyPath(typeof(Round68DbChannelMongoTests).Assembly.Location)
                .GetType(typeof(Round68HostRegisteredGuidProbes).FullName!, throwOnError: true)!
                .GetMethod(probeName, BindingFlags.Static | BindingFlags.Public)!;
            return (string[])probe.Invoke(null, BindingFlags.DoNotWrapExceptions, binder: null, parameters: null, culture: null)!;
        }
        finally
        {
            context.Unload();
        }
    }
}

/// <summary>
/// Runs inside <see cref="Round65IsolatedBsonLoadContext"/>: registers a host-wide Guid serializer,
/// then writes, filters on, and reads back the ids of every channel document. Returns plain strings
/// so nothing crosses the context boundary as a driver type.
/// </summary>
internal static class Round68HostRegisteredGuidProbes
{
    private static readonly Guid Id = new("00112233-4455-6677-8899-aabbccddeeff");
    private static readonly DateTime Now = new(2031, 3, 14, 9, 26, 53, 589, DateTimeKind.Utc);

    public static string[] OwnGuidSerializer()
    {
        BsonSerializer.RegisterSerializer(typeof(Guid), new HostGuidSerializer());

        var recovery = new MongoRecoveryStateDocument { Id = "r", RegistrationId = Id, ExpiresAtUtc = Now, RegisteredAtUtc = Now }.ToBsonDocument();
        var message = new MongoChannelMessageDocument { Id = Id, CreatedAtUtc = Now, ExpiresAtUtc = Now }.ToBsonDocument();
        var subscriber = new MongoChannelSubscriberDocument { Id = "s", RegistrationId = Id, ExpiresAtUtc = Now }.ToBsonDocument();
        var claim = MongoDbChannelStore.BuildDeliveryClaimFilter(Id)
            .Render(new RenderArgs<MongoChannelMessageDocument>(BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry));

        string[] written = [Describe(recovery["registration_id"]), Describe(message["_id"]), Describe(subscriber["registration_id"]), Describe(claim["_id"])];
        bool[] readBack =
        [
            BsonSerializer.Deserialize<MongoRecoveryStateDocument>(recovery).RegistrationId == Id,
            BsonSerializer.Deserialize<MongoChannelMessageDocument>(message).Id == Id,
            BsonSerializer.Deserialize<MongoChannelSubscriberDocument>(subscriber).RegistrationId == Id
        ];
        return
        [
            BsonSerializer.LookupSerializer<Guid>().GetType().Name,
            string.Join(",", written),
            string.Join(",", readBack)
        ];
    }

    /// <summary>The binary subtype of a value holding the id's big-endian bytes; otherwise what it holds instead.</summary>
    private static string Describe(BsonValue value)
        => value is BsonBinaryData binary && binary.Bytes.SequenceEqual(Id.ToByteArray(bigEndian: true))
            ? binary.SubType.ToString()
            : $"{value.BsonType} {value}";

    /// <summary>A host's own Guid serializer: anything but the driver's sealed one.</summary>
    internal sealed class HostGuidSerializer : SerializerBase<Guid>
    {
        public override Guid Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
            => new(context.Reader.ReadString());

        public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, Guid value)
            => context.Writer.WriteString(value.ToString());
    }
}
