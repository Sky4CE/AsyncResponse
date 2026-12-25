using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.NATS;
using AsyncResponse.Channels.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Moq;
using StackExchange.Redis;
using System.Net;
using System.Text.Json;
using Xunit;
using Log = AsyncResponse.Tests.Round71JobTrailTests.Log;

namespace AsyncResponse.Tests;

/// <summary>
/// What a recovery store logs when the watchdog scans registrations that this version cannot read. After a deploy that
/// raises the schema version these are all the new ones, for every host that still runs the old version. The MongoDB store
/// stands for the three database channels, which share the code.
/// </summary>
public sealed class Round71RecoveryScanLogTests
{
    private const int Newer = RecoveryStateSchema.Current + 1;

    public enum Store
    {
        MongoDb,
        Redis,
        Nats
    }

    [Theory]
    [InlineData(Store.MongoDb)]
    [InlineData(Store.Redis)]
    [InlineData(Store.Nats)]
    public async Task AScan_WritesOneWarning_AboutAllThatItCannotRead(Store kind)
    {
        var log = new Log();
        var rows = Enumerable.Range(1, 1_000).Select(number => ($"order-{number:0000}", State($"order-{number:0000}", Newer))).Append(("order-0000", State("order-0000")));
        var store = StoreOver(kind, log, rows);

        var scanned = new List<string?>();
        var thrown = await Assert.ThrowsAsync<RecoveryStateScanUnreadableException>(async () =>
        {
            await foreach (var state in store.ScanAsync())
                scanned.Add(state.CorrelationId);
        });

        Assert.Equal(["order-0000"], scanned);
        Assert.Equal(1_000, thrown.UnreadableCount);
        var line = Assert.Single(log.Loud);
        Assert.Equal(LogLevel.Warning, line.Level);
        Assert.Contains("1000 recovery state(s)", line.Message, StringComparison.Ordinal);

        // The first few are enough to look one up, and to see what is wrong with it.
        Assert.Contains(NameOf(kind, "order-0001"), line.Message, StringComparison.Ordinal);
        Assert.Contains($"schema version {Newer}", line.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(NameOf(kind, "order-0999"), line.Message, StringComparison.Ordinal);
        Assert.InRange(line.Message.Length, 1, 3_000);
    }

    /// <summary>The watchdog stops after so many registrations, and any read can fail. What was found by then is said all the same.</summary>
    [Theory]
    [InlineData(Store.MongoDb)]
    [InlineData(Store.Redis)]
    [InlineData(Store.Nats)]
    public async Task AScanThatEndsEarly_SaysWhatItHasFound(Store kind)
    {
        var log = new Log();
        var store = StoreOver(kind, log,
        [
            ("order-1", $$$"""{"SchemaVersion":1,"RegistrationId":"{{{Guid.NewGuid()}}}","CorrelationId":"order-1","Context":{"tenant-of-someone":123}}"""),
            ("order-2", State("order-2", registrationId: Guid.Empty)),
            ("order-3", State("order-3", Newer)),
            ("order-4", State("order-4")),
            ("order-5", State("order-5"))
        ]);

        await foreach (var state in store.ScanAsync())
        {
            Assert.Equal("order-4", state.CorrelationId);
            break;
        }

        var line = Assert.Single(log.Loud);
        Assert.Contains("3 recovery state(s)", line.Message, StringComparison.Ordinal);
        Assert.Contains(NameOf(kind, "order-2"), line.Message, StringComparison.Ordinal);
        Assert.Contains(NameOf(kind, "order-3"), line.Message, StringComparison.Ordinal);

        // Where in the text the reader gave up stands in the exception, and nothing out of the text.
        Assert.True(line.Error is JsonException or InvalidDataException, $"{line.Error}");
        Assert.DoesNotContain("tenant-of-someone", $"{line.Message} {line.Error}", StringComparison.Ordinal);
    }

    /// <summary>A look-up is made for a response that is there. Which registration keeps it from being delivered has its own line.</summary>
    [Theory]
    [InlineData(Store.Redis)]
    [InlineData(Store.Nats)]
    public async Task ALookUp_NamesTheRegistrationThatItCannotRead(Store kind)
    {
        var log = new Log();
        var store = (IRecoveryStateStore)StoreOver(kind, log, [("order-1", State("order-1", Newer))]);

        await Assert.ThrowsAsync<RecoveryStateUnreadableException>(() => store.GetAllAsync("order-1"));

        Assert.Contains(NameOf(kind, "order-1"), Assert.Single(log.Loud).Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Store.MongoDb)]
    [InlineData(Store.Redis)]
    [InlineData(Store.Nats)]
    public async Task AScanThatCanReadAll_LogsNothing(Store kind)
    {
        var log = new Log();

        await foreach (var _ in StoreOver(kind, log, [("order-1", State("order-1"))]).ScanAsync())
        {
        }

        Assert.Empty(log.Loud);
    }

    private static string State(string correlationId, int schemaVersion = RecoveryStateSchema.Current, Guid? registrationId = null)
        => JsonSerializer.Serialize(new RecoveryState { CorrelationId = correlationId, SchemaVersion = schemaVersion, RegistrationId = registrationId ?? Guid.NewGuid() });

    /// <summary>What a line calls a registration: by its key where it has one, and otherwise by its correlation id.</summary>
    private static string NameOf(Store kind, string correlationId) => kind switch
    {
        Store.Redis => RedisPrefix + correlationId,
        Store.Nats => NatsSubjectSchema.RecoveryKey(correlationId),
        _ => correlationId
    };

    private const string RedisPrefix = "asyncresponse:recovery:";

    /// <summary>A store that holds <paramref name="rows"/>, each a correlation id and what is stored under it.</summary>
    private static IRecoveryStateScanner StoreOver(Store kind, Log log, IEnumerable<(string CorrelationId, string State)> rows)
    {
        var loggers = new LoggerFactory([log]);
        var expires = JsonSerializer.Serialize(DateTimeOffset.UtcNow.AddDays(1));
        switch (kind)
        {
            case Store.MongoDb:
                var mongo = new Mock<IMongoDatabase>(MockBehavior.Loose).WithCounters();
                var recovery = mongo.WithLooseCollection<MongoRecoveryStateDocument>();
                mongo.WithLooseCollection<MongoChannelMessageDocument>();
                mongo.WithLooseCollection<MongoChannelSubscriberDocument>();
                recovery
                    .Setup(c => c.FindAsync(It.IsAny<FilterDefinition<MongoRecoveryStateDocument>>(), It.IsAny<FindOptions<MongoRecoveryStateDocument, string>>(), It.IsAny<CancellationToken>()))
                    .ReturnsAsync(() => new MongoListCursor<string>(rows.Select(row => row.State)));
                return new MongoDbRecoveryStateStore(
                    new MongoDbChannelStore(mongo.Object, Options.Create(new MongoDbAsyncResponseChannelOptions { UseOwnershipLedger = false, AutoCreateIndexes = false })),
                    loggers.CreateLogger<MongoDbRecoveryStateStore>());

            case Store.Redis:
                var values = rows.ToDictionary(row => RedisPrefix + row.CorrelationId, row => $$"""{"Registrations":[{"State":{{row.State}},"ExpiresAtUtc":{{expires}}}]}""");
                var endPoint = new IPEndPoint(IPAddress.Loopback, 6379);
                var server = new Mock<IServer>();
                server.SetupGet(s => s.EndPoint).Returns(endPoint);
                server.SetupGet(s => s.IsConnected).Returns(true);
                server.Setup(s => s.KeysAsync(It.IsAny<int>(), It.IsAny<RedisValue>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<int>(), It.IsAny<CommandFlags>()))
                    .Returns(() => EnumerateAsync(values.Keys));
                var database = new Mock<IDatabase>();
                database.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
                    .ReturnsAsync((RedisKey key, CommandFlags _) => (RedisValue)values[key.ToString()]);
                var client = new Mock<IConnectionMultiplexer>();
                client.Setup(m => m.GetDatabase(It.IsAny<int>(), It.IsAny<object?>())).Returns(database.Object);
                client.Setup(m => m.GetEndPoints(It.IsAny<bool>())).Returns([endPoint]);
                client.Setup(m => m.GetServer(endPoint, It.IsAny<object?>())).Returns(server.Object);
                return new RedisRecoveryStateStore(client.Object, Options.Create(new RedisAsyncResponseOptions()), loggers.CreateLogger<RedisRecoveryStateStore>());

            default:
                var bucket = new FakeNatsKvStore();
                foreach (var (correlationId, state) in rows)
                    bucket.Entries[NatsSubjectSchema.RecoveryKey(correlationId)] = $$"""{"States":[{{state}}],"ExpiresAtUtc":{{expires}}}""";
                return new NatsRecoveryStateStore(bucket, Options.Create(new NatsAsyncResponseChannelOptions()), loggers.CreateLogger<NatsRecoveryStateStore>());
        }

        static async IAsyncEnumerable<RedisKey> EnumerateAsync(IEnumerable<string> keys)
        {
            await Task.Yield();
            foreach (var key in keys)
                yield return key;
        }
    }
}
