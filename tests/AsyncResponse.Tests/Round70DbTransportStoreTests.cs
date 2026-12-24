using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Collections.Concurrent;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The queue tables of the database transports: a claim that had to wait, a row whose attempt count somebody
/// made up, the dead-letter copy of a job that was acknowledged early, and what a foreign document puts into the
/// log.
/// </summary>
public sealed class Round70DbTransportStoreTests
{
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- a claim that had to wait

    /// <summary>
    /// The lease counts from the moment the server began with the claim. One that waited for a lock for a third of
    /// it is renewed before its job starts, and if a peer has taken the row over meanwhile, it is that one's, and
    /// the next row is claimed.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    public async Task AClaimThatTookAThirdOfItsLease_IsConfirmedBeforeItsJobStarts(Provider provider, bool stillHeld)
    {
        var clock = new VirtualTimeProvider();
        await using var rig = DbQueueRig.Create(provider, new() { Clock = clock });
        rig.Enqueue("first");
        rig.Enqueue("second");
        rig.OnClaim = number =>
        {
            if (number == 1)
                clock.Advance(TimeSpan.FromSeconds(12));
        };
        rig.RenewalFinds = _ => stillHeld;

        var claimed = await rig.ClaimAsync().WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(1, rig.Renewals);
        Assert.Equal(stillHeld ? "first" : "second", rig.NameOf(claimed));
    }

    /// <summary>A shorter wait costs no round trip, but the first renewal is due that much earlier.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task TheFirstRenewal_IsDueAThirdOfTheLeaseAfterTheClaimWasSent(Provider provider)
    {
        var clock = new VirtualTimeProvider();
        await using var rig = DbQueueRig.Create(provider, new() { Clock = clock });
        rig.Enqueue("job");
        rig.OnClaim = _ => clock.Advance(TimeSpan.FromSeconds(9));
        var sent = clock.GetUtcNow();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var handling = rig.ClaimAndHandleAsync(() =>
        {
            started.SetResult();
            return release.Task;
        });
        await started.Task.WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(0, rig.Renewals);
        Assert.Equal(sent + (Lease / 3), clock.NextTimerDueAt);
        release.SetResult();
        await handling.WaitAsync(DbQueueRig.HangGuard);
    }

    // ---------------------------------------------------------------- a made-up attempt count

    /// <summary>
    /// Whoever may insert rows chooses their attempt count. The claim counts on without an overflow, which would
    /// fail every claim of the queue on that row, and from zero for a negative one, which would never reach its
    /// cap. What real servers do with it is in <c>Round70DbTransportIntegrationTests</c>.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "attempts = LEAST(GREATEST(message.attempts, 0), 2147483646) + 1")]
    [InlineData(Provider.SqlServer, "attempts = CASE WHEN attempts < 0 THEN 1 WHEN attempts < 2147483647 THEN attempts + 1 ELSE attempts END")]
    public async Task TheClaim_CountsOnFromAnyNumber(Provider provider, string expression)
    {
        string? claim = null;
        if (provider == Provider.PostgreSql)
        {
            await using var server = new PgServer { Respond = statement => { claim = statement.Sql; return Task.FromResult(PgServer.Reply.Rows([("id", PgServer.Uuid)])); } };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));
            DbQueueRig.Prelatch(store);
            Assert.Null(await store.TryClaimAsync("worker", Lease, CancellationToken.None));
        }
        else
        {
            await using var server = new TdsServer { Respond = statement => { claim = statement.Sql; return Task.FromResult(TdsServer.Reply.Rows([("id", TdsServer.Type.Guid)])); } };
            using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() }));
            DbQueueRig.Prelatch(store);
            Assert.Null(await store.TryClaimAsync("worker", Lease, CancellationToken.None));
        }

        Assert.Contains(expression, claim, StringComparison.Ordinal);
    }

    /// <summary>MongoDB counts past the largest int by itself, but a negative count would lift the cap there too.</summary>
    [Fact]
    public void TheMongoDbClaim_TakesANegativeCountForNone()
    {
        var claim = MongoDbTransportStore.BuildClaimUpdate(Guid.NewGuid(), Lease)
            .Render(new RenderArgs<BsonDocument>(BsonDocumentSerializer(), MongoDB.Bson.Serialization.BsonSerializer.SerializerRegistry))
            .AsBsonArray[0]["$set"]["attempts"]["$add"].AsBsonArray;

        Assert.Equal(0, claim[0]["$max"][0].AsInt32);
        Assert.Equal("$attempts", claim[0]["$max"][1]["$convert"]["input"].AsString);

        static MongoDB.Bson.Serialization.IBsonSerializer<BsonDocument> BsonDocumentSerializer()
            => MongoDB.Bson.Serialization.BsonSerializer.LookupSerializer<BsonDocument>();
    }

    // ---------------------------------------------------------------- the copy of an early-ACKed job

    /// <summary>
    /// The database that holds the queue is often what the jobs need as well, so an outage fails the job and the
    /// copy of it alike. The row is gone, so the copy is repeated for as long as a lease lasts: the job is on
    /// record, once, when the database is back after five seconds.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task TheCopyOfAnEarlyAckedJob_OutlastsADatabaseRestart(Provider provider)
    {
        await using var rig = CopyRig.Create(provider);
        rig.IsAway = elapsed => elapsed < TimeSpan.FromSeconds(5);

        var written = await rig.CopyAsync(CancellationToken.None);

        Assert.True(written, $"Given up after {rig.Tries.Length} tries and {rig.Elapsed}.");
        Assert.Single(rig.Written);
        Assert.Single(rig.Tries.Distinct()); // one id, so a try whose reply was lost cannot add a second copy
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(7));
    }

    /// <summary>
    /// The connection has died without a word, so the driver would wait for its own command timeout, which is as long
    /// as the lease. The copy is given up after a quarter of the lease and sent on another connection.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task TheCopyOfAnEarlyAckedJob_IsSentAgain_WhenItsConnectionGoesSilent(Provider provider)
    {
        await using var rig = CopyRig.Create(provider);
        rig.IsSilentOn = static number => number == 1;

        var written = await rig.CopyAsync(CancellationToken.None);

        Assert.True(written, $"Given up after {rig.Tries.Length} tries and {rig.Elapsed}.");
        Assert.Equal(2, rig.Tries.Length);
        Assert.Single(rig.Tries.Distinct());
        Assert.InRange(rig.Elapsed, Lease / 4, (Lease / 4) + TimeSpan.FromSeconds(1));
    }

    /// <summary>
    /// Once the drain of a stop has lapsed, 5 seconds are kept for such records with the default drain. A copy that
    /// gets nowhere takes half of them, so that the report has the other half, or all where nobody wants a report.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true, 2.5)]
    [InlineData(Provider.SqlServer, true, 2.5)]
    [InlineData(Provider.PostgreSql, false, 5)]
    [InlineData(Provider.SqlServer, false, 5)]
    public async Task TheCopyOfAStoppingSubscriber_LeavesTimeForTheReport(Provider provider, bool reports, double seconds)
    {
        await using var rig = CopyRig.Create(provider, reports);
        rig.IsAway = static _ => true;

        var written = await rig.CopyAsync(new CancellationToken(canceled: true));

        Assert.False(written);
        Assert.InRange(rig.Tries.Length, 3, 20);
        Assert.InRange(rig.Elapsed, TimeSpan.FromSeconds(seconds - 1.5), TimeSpan.FromSeconds(seconds));
    }

    /// <summary>
    /// What <c>OnBackgroundFailure</c> gets is a job's last record when no copy can be written, so it holds the
    /// job: its payload and its headers.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task TheReportOfABackgroundFailure_HoldsTheJob(Provider provider)
    {
        const string payload = """{"job":"to replay"}""";
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = "order-1", ["tenant"] = "a" };
        var reported = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using (var dispatcher = Dispatcher())
        {
            await dispatcher.HandleAsync();
            var report = await reported.Task.WaitAsync(DbQueueRig.HangGuard);

            Assert.Equal(payload, Read(report, "Payload"));
            Assert.Equal(headers, Read(report, "Headers"));
            Assert.Equal("order-1", Read(report, "CorrelationId"));
        }

        static object? Read(object report, string property) => report.GetType().GetProperty(property)?.GetValue(report);

        (IAsyncDisposable Resource, Func<Task> HandleAsync) Build()
        {
            static Task Fail() => throw new InvalidOperationException("handler failed");
            static ValueTask Settled() => ValueTask.CompletedTask;
            static ValueTask Released(TimeSpan delay) => ValueTask.CompletedTask;
            static ValueTask<bool> NoCopy(Exception exception, bool deleteOriginal, CancellationToken token) => ValueTask.FromResult(false);
            static ValueTask<bool> Renewed(CancellationToken token) => ValueTask.FromResult(true);
            var log = new CollectingLogger();
            switch (provider)
            {
                case Provider.PostgreSql:
                {
                    var subscriber = new PostgreSqlSubscriberOptions { OnBackgroundFailure = context => { reported.TrySetResult(context); return ValueTask.CompletedTask; } };
                    subscriber.UseAckAfterEnqueue(1, 8);
                    var dispatcher = new PostgreSqlMessageDispatcher((_, _) => Fail(), new(), subscriber, log, PostgreSqlSubscriberRole.Worker);
                    return (dispatcher, () => dispatcher.HandleAsync(new(Guid.NewGuid(), "worker", payload, headers, 1, Settled, Released, NoCopy, Renewed), CancellationToken.None));
                }

                case Provider.SqlServer:
                {
                    var subscriber = new SqlServerSubscriberOptions { OnBackgroundFailure = context => { reported.TrySetResult(context); return ValueTask.CompletedTask; } };
                    subscriber.UseAckAfterEnqueue(1, 8);
                    var dispatcher = new SqlServerMessageDispatcher((_, _) => Fail(), new() { ConnectionString = "Server=unused" }, subscriber, log, SqlServerSubscriberRole.Worker);
                    return (dispatcher, () => dispatcher.HandleAsync(new(Guid.NewGuid(), "worker", payload, headers, 1, Settled, Released, NoCopy, Renewed), CancellationToken.None));
                }

                default:
                {
                    var subscriber = new MongoDbSubscriberOptions { OnBackgroundFailure = context => { reported.TrySetResult(context); return ValueTask.CompletedTask; } };
                    subscriber.UseAckAfterEnqueue(1, 8);
                    var dispatcher = new MongoDbMessageDispatcher((_, _) => Fail(), new(), subscriber, log, MongoDbSubscriberRole.Worker);
                    return (dispatcher, () => dispatcher.HandleAsync(new(Guid.NewGuid(), "worker", payload, headers, 1, Settled, Released, NoCopy, Renewed), CancellationToken.None));
                }
            }
        }

        Owned Dispatcher()
        {
            var (resource, handleAsync) = Build();
            return new Owned(resource, handleAsync);
        }
    }

    // ---------------------------------------------------------------- a server that may not answer for the others

    /// <summary>
    /// With <c>AutoCreateSchema = false</c> a missing table is the operator's to create, and nothing is said about it.
    /// But a former primary that lags behind may just not have it yet, so its word does not count.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    public async Task AMissingTable_IsNotTakenFromAReadOnlyServer(Provider provider, bool readOnly)
    {
        Exception? refused;
        if (provider == Provider.PostgreSql)
        {
            await using var server = new PgServer
            {
                Respond = statement => Task.FromResult(
                    statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("read_only", PgServer.Bool)], [readOnly])
                    : statement.Contains("SELECT EXISTS") ? PgServer.Reply.Rows([("found", PgServer.Bool)], [false])
                    : PgServer.Reply.Command(statement.Sql))
            };
            await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions { AutoCreateSchema = false }));
            refused = await Record.ExceptionAsync(() => store.EnsureCreatedAsync());
        }
        else
        {
            await using var server = new TdsServer
            {
                Respond = statement => Task.FromResult(
                    statement.Contains("Updateability") ? TdsServer.Reply.Rows([("read_only", TdsServer.Type.Bit)], [readOnly])
                    : statement.Contains("sys.objects") ? TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [0])
                    : TdsServer.Reply.Affected(0))
            };
            using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString(), AutoCreateSchema = false }));
            refused = await Record.ExceptionAsync(() => store.EnsureCreatedAsync());
        }

        if (readOnly)
            Assert.Contains("asyncresponse_transport_messages", Assert.IsType<ReadOnlyServerException>(refused).Message, StringComparison.Ordinal);
        else
            Assert.Null(refused);
    }

    // ---------------------------------------------------------------- the price of a wake-up

    /// <summary>
    /// PostgreSQL commits the transactions that send a NOTIFY one after the other. A publisher that is held up by that
    /// can leave it out; its subscribers poll.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NotifyOnPublish_DecidesWhetherAPublishSendsANotify(bool notify)
    {
        var statements = new ConcurrentQueue<string>();
        await using var server = new PgServer { Respond = statement => { statements.Enqueue(statement.Sql); return Task.FromResult(PgServer.Reply.Command(statement.Sql)); } };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions { NotifyOnPublish = notify }));
        DbQueueRig.Prelatch(store);
        Assert.True(new PostgreSqlAsyncResponseTransportOptions().NotifyOnPublish);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", new Dictionary<string, string>(), CancellationToken.None);

        Assert.Contains(statements, static sql => sql.Contains("INSERT INTO", StringComparison.Ordinal));
        Assert.Equal(notify, statements.Any(static sql => sql.Contains("pg_notify", StringComparison.Ordinal)));
    }

    // ---------------------------------------------------------------- foreign text in the log

    /// <summary>
    /// The <c>_id</c> of a document the transport cannot read is whatever its writer chose. It is in the log so that
    /// somebody can find the document, escaped and cut, so it can neither forge a line nor flood the log.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task TheIdOfAnUnreadableDocument_IsLoggedOnOneShortLine(bool deadLetterEnabled, bool burialFails)
    {
        var id = "x\r\nERROR: forged line " + new string('y', 100_000);
        var raw = new BsonDocument { ["_id"] = id, ["queue"] = "worker", ["payload"] = "{}", ["attempts"] = 1 };
        var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database.Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>())).Returns(messages.Object);
        var claims = database.WithRawTransportMessages().ClaimsInOrder(raw, null);
        claims
            .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<CancellationToken>()))
            .Returns(burialFails
                ? Task.FromException<DeleteResult>(new MongoException("the removal was refused"))
                : Task.FromResult<DeleteResult>(new DeleteResult.Acknowledged(1)));
        var log = new CollectingLogger();
        using var store = new MongoDbTransportStore(
            database.Object,
            Options.Create(new MongoDbAsyncResponseTransportOptions { DeadLetterEnabled = deadLetterEnabled }),
            logger: log.For<MongoDbTransportStore>());
        DbQueueRig.Prelatch(store);

        var failure = await Record.ExceptionAsync(() => store.TryClaimAsync("worker", Lease, CancellationToken.None));

        Assert.Equal(burialFails, failure is not null);
        var line = Assert.Single(log.Messages, static message => message.Contains("could not be read as a transport message", StringComparison.Ordinal));
        Assert.Contains("ERROR: forged line", line, StringComparison.Ordinal); // it does name the document
        Assert.DoesNotContain('\n', line);
        Assert.DoesNotContain('\r', line);
        Assert.InRange(line.Length, 1, 2_000);
    }

    // ---------------------------------------------------------------- helpers

    private sealed record Owned(IAsyncDisposable Resource, Func<Task> HandleAsync) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => Resource.DisposeAsync();
    }

    /// <summary>
    /// A store that has claimed a job, over a scripted server that drops the connection on every INSERT while it is
    /// away. The pauses between the tries run on a virtual clock.
    /// </summary>
    private sealed class CopyRig : IAsyncDisposable
    {
        private readonly List<Func<ValueTask>> _resources = [];
        private readonly ConcurrentQueue<Guid> _tries = new();
        private readonly ConcurrentQueue<Guid> _written = new();
        private readonly DateTimeOffset _started;
        private volatile bool _isSilent;
        private Func<Task<Func<Exception, bool, CancellationToken, ValueTask<bool>>>> _claim = null!;

        private CopyRig() => _started = Clock.GetUtcNow();

        public VirtualTimeProvider Clock { get; } = new();

        /// <summary>Whether the server is away, given the time that has passed.</summary>
        public Func<TimeSpan, bool> IsAway { get; set; } = static _ => false;

        /// <summary>Whether a try, numbered from 1, gets no answer.</summary>
        public Func<int, bool> IsSilentOn { get; set; } = static _ => false;

        /// <summary>The ids the tries carried, in order, and those that were written.</summary>
        public Guid[] Tries => [.. _tries];

        public Guid[] Written => [.. _written];

        public TimeSpan Elapsed => Clock.GetUtcNow() - _started;

        /// <summary>
        /// Writes the copy. The statements travel in real time, so the clock only moves over the pauses between the
        /// tries, and up to the limit of a try that gets no answer.
        /// </summary>
        public async Task<bool> CopyAsync(CancellationToken stopping)
        {
            var bury = await _claim();
            var copy = bury(new InvalidOperationException("handler failed"), false, stopping).AsTask();
            var deadline = DateTime.UtcNow + DbQueueRig.HangGuard;
            while (!copy.IsCompleted)
            {
                Assert.True(DateTime.UtcNow < deadline, $"Not ended after {Tries.Length} tries and {Elapsed}.");
                if (Clock.NextTimerDueAt is { } due && (_isSilent || due - Clock.GetUtcNow() <= TimeSpan.FromSeconds(1)))
                {
                    _isSilent = false;
                    Clock.AdvanceTo(due);
                }

                await Task.Delay(1);
            }

            return await copy;
        }

        public static CopyRig Create(Provider provider, bool reports = false)
        {
            var rig = new CopyRig();
            if (provider == Provider.PostgreSql)
            {
                var server = new PgServer();
                server.Respond = statement => statement.Contains("INSERT INTO") && rig.IsSilent(statement.Uuid(0)) ? NeverAsync<PgServer.Reply>() : Task.FromResult(statement switch
                {
                    _ when statement.Contains("RETURNING") => PgServer.Reply.Rows(
                        [("id", PgServer.Uuid), ("queue", PgServer.Text), ("payload_json", PgServer.Text), ("headers_json", PgServer.Text), ("attempts", PgServer.Int4)],
                        [Guid.NewGuid(), "worker", "{}", "{}", 1]),
                    _ when statement.Contains("INSERT INTO") && !rig.Takes(statement.Uuid(0)) => PgServer.Reply.Close(),
                    _ => PgServer.Reply.Command(statement.Sql)
                });
                var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
                var options = new PostgreSqlAsyncResponseTransportOptions();
                if (reports)
                    options.WorkerSubscriber.OnBackgroundFailure = static _ => ValueTask.CompletedTask;
                var store = new PostgreSqlTransportStore(dataSource, Options.Create(options)) { Clock = rig.Clock };
                DbQueueRig.Prelatch(store);
                rig._claim = async () => (await store.TryClaimAsync("worker", Lease, CancellationToken.None))!.DeadLetterAsync;
                rig._resources.AddRange([server.DisposeAsync, dataSource.DisposeAsync]);
            }
            else
            {
                var server = new TdsServer();
                server.Respond = statement => statement.Contains("INSERT INTO") && rig.IsSilent((Guid)statement["id"]!) ? NeverAsync<TdsServer.Reply>() : Task.FromResult(statement switch
                {
                    _ when statement.Contains("WITH next AS") => TdsServer.Reply.Rows(
                        [("id", TdsServer.Type.Guid), ("payload_json", TdsServer.Type.NVarCharMax), ("headers_json", TdsServer.Type.NVarCharMax), ("attempts", TdsServer.Type.Int)],
                        [Guid.NewGuid(), "{}", "{}", 1]),
                    _ when statement.Contains("INSERT INTO") && !rig.Takes((Guid)statement["id"]!) => TdsServer.Reply.Close(),
                    _ => TdsServer.Reply.Affected(1)
                });
                var options = new SqlServerAsyncResponseTransportOptions { ConnectionString = server.ConnectionString() };
                if (reports)
                    options.WorkerSubscriber.OnBackgroundFailure = static _ => ValueTask.CompletedTask;
                var store = new SqlServerTransportStore(Options.Create(options)) { Clock = rig.Clock };
                DbQueueRig.Prelatch(store);
                rig._claim = async () => (await store.TryClaimAsync("worker", Lease, CancellationToken.None))!.DeadLetterAsync;
                rig._resources.Add(server.DisposeAsync);
            }

            return rig;
        }

        private bool IsSilent(Guid id)
        {
            if (!IsSilentOn(_tries.Count + 1))
                return false;
            _tries.Enqueue(id);
            _isSilent = true;
            return true;
        }

        private static Task<TReply> NeverAsync<TReply>() => new TaskCompletionSource<TReply>().Task;

        private bool Takes(Guid id)
        {
            _tries.Enqueue(id);
            if (IsAway(Elapsed))
                return false;
            _written.Enqueue(id);
            return true;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var dispose in _resources)
                await dispose();
        }
    }
}
