using AsyncResponse.Channels.MongoDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Moq;
using System.Collections.Concurrent;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>
    /// Round 69, a database that fails over, seen by the whole channel: what the ingress does with a
    /// response the store cannot take at the moment, how often a sweep knocks at a server that lets
    /// nobody in, and a MongoDB change stream that falls silent. Nested only to reach the shared harness.
    /// </summary>
    public sealed class Round69DbChannelFailoverTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        /// <summary>
        /// The channel's connection leads to a server that cannot take the write, for exactly as long as
        /// the ingress retries; the live-waiter count, a plain read, works there. The successful response
        /// goes back to the transport. Taken for a fault of the response, the error was stored in its
        /// place, and the waiter failed with "cannot execute INSERT in a read-only transaction".
        /// </summary>
        [Theory]
        [InlineData("25006", "cannot execute INSERT in a read-only transaction")]
        [InlineData("57014", "canceling statement due to statement timeout")]
        [InlineData("25P04", "terminating connection due to transaction timeout")]
        [InlineData("08P01", "server conn crashed?")]
        public async Task PostgreSql_WhileTheServerCannotTakeTheWrite_TheResponseIsLeftToTheTransport(string sqlState, string message)
        {
            await using var server = new PgServer();
            var inserts = 0;
            var stored = new ConcurrentQueue<string>();
            server.Respond = statement =>
            {
                if (statement.Contains("count(*)"))
                    return Task.FromResult(PgServer.Reply.Rows([("count", PgServer.Int8)], [1L]));
                if (statement.Contains("SELECT acked_at IS NOT NULL"))
                    return Task.FromResult(PgServer.Reply.Rows([("acked", PgServer.Bool)], [true]));
                if (!statement.Contains("WITH inserted AS"))
                    return Task.FromResult(PgServer.Reply.Command(statement.Sql));

                if (Interlocked.Increment(ref inserts) <= 4)
                    return Task.FromResult(PgServer.Reply.Error(sqlState, message));
                stored.Enqueue(statement.Text(2)!);
                return Task.FromResult(PgServer.Reply.Rows(
                    [("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)],
                    [ScriptedRelationalStore.Now(), null]));
            };
            await using var harness = Harness.Create(Provider.PostgreSql, failing: false, LongPoll, postgreSqlConnectionString: server.ConnectionString());
            harness.MarkStoreCreated();
            harness.SetOption("PublishMaxAttempts", 1); // The store's own retries, kept out of the count.

            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(harness));

            Assert.True(stored.IsEmpty, $"Stored for the waiter: {string.Join(" | ", stored)}");
            Assert.Equal(sqlState, Assert.IsType<Npgsql.PostgresException>(failure).SqlState);
        }

        /// <summary>
        /// The same with several hosts in the connection string while none of them is the primary: the middle
        /// of a failover, in which the driver has nobody to connect to. The second one is promoted as soon as
        /// the last of the ingress's four attempts has failed, so whatever is stored then would arrive.
        /// </summary>
        [Fact]
        public async Task PostgreSql_WhileNoHostIsThePrimary_TheResponseIsLeftToTheTransport()
        {
            await using var standby = new PgServer();
            await using var candidate = new PgServer();
            // 0: the driver asks a host for its state every time, instead of remembering it for ten seconds.
            await using var harness = Harness.Create(
                Provider.PostgreSql,
                failing: false,
                LongPoll,
                postgreSqlConnectionString: new Npgsql.NpgsqlConnectionStringBuilder(standby.ConnectionString())
                {
                    Host = $"127.0.0.1:{standby.Port},127.0.0.1:{candidate.Port}",
                    HostRecheckSeconds = 0
                }.ConnectionString);
            harness.MarkStoreCreated();
            harness.SetOption("PublishMaxAttempts", 1);
            var stored = new ConcurrentQueue<string>();
            standby.Respond = statement => Task.FromResult(StateOfAHost(statement, isPrimary: false) ?? PgServer.Reply.Command(statement.Sql));
            candidate.Respond = statement =>
            {
                var promoted = harness.Logger.Messages.Count(message => message.Contains("raw response for correlationId", StringComparison.Ordinal)) >= 4;
                if (StateOfAHost(statement, promoted) is { } state)
                    return Task.FromResult(state);
                if (statement.Contains("count(*)"))
                    return Task.FromResult(PgServer.Reply.Rows([("count", PgServer.Int8)], [1L]));
                if (statement.Contains("SELECT acked_at IS NOT NULL"))
                    return Task.FromResult(PgServer.Reply.Rows([("acked", PgServer.Bool)], [true]));
                if (!statement.Contains("WITH inserted AS"))
                    return Task.FromResult(PgServer.Reply.Command(statement.Sql));

                stored.Enqueue(statement.Text(2)!);
                return Task.FromResult(PgServer.Reply.Rows(
                    [("created_at", PgServer.TimestampTz), ("pg_notify", PgServer.Text)],
                    [ScriptedRelationalStore.Now(), null]));
            };

            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(harness));

            Assert.True(stored.IsEmpty, $"Stored for the waiter: {string.Join(" | ", stored)}");
            Assert.IsType<Npgsql.NpgsqlException>(failure);

            static PgServer.Reply? StateOfAHost(PgServer.Statement statement, bool isPrimary)
                => statement.Contains("pg_is_in_recovery") ? PgServer.Reply.Rows([("pg_is_in_recovery", PgServer.Bool)], [!isPrimary])
                    : statement.Contains("SHOW default_transaction_read_only") ? PgServer.Reply.Rows([("default_transaction_read_only", PgServer.Text)], ["off"])
                    : null;
        }

        /// <inheritdoc cref="PostgreSql_WhileTheServerCannotTakeTheWrite_TheResponseIsLeftToTheTransport"/>
        [Theory]
        [InlineData(3906, "Failed to update database \"app\" because the database is read-only.")]
        [InlineData(983, "Unable to access availability database \"app\" because the database replica is not in the PRIMARY or SECONDARY role.")]
        public async Task SqlServer_WhileTheServerCannotTakeTheWrite_TheResponseIsLeftToTheTransport(int number, string message)
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var store = fixture.Store!;
            fixture.Harness.SetOption("PublishMaxAttempts", 1);
            var inserts = 0;
            store.Count = _ => Task.FromResult(1L);
            store.IsAcknowledged = _ => Task.FromResult<bool?>(true);
            store.Insert = (_, _) => Interlocked.Increment(ref inserts) <= 4
                ? throw new ScriptedRelationalStore.Fault(transient: false, message, number)
                : Task.FromResult<DateTimeOffset?>(ScriptedRelationalStore.Now());

            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(fixture.Harness));

            Assert.True(store.StoredEnvelopes.Count == 0, $"Stored for the waiter: {string.Join(" | ", store.StoredEnvelopes)}");
            Assert.Equal(number, Assert.IsType<Microsoft.Data.SqlClient.SqlException>(failure).Number);
        }

        /// <summary>
        /// The driver refuses an operation at once when five hundred others already wait for a server or a
        /// connection, which is what an outage does to a client the application shares with the channel.
        /// </summary>
        [Theory]
        [InlineData("count")]
        [InlineData("insert")]
        public async Task MongoDb_WhileTheDriversWaitQueueIsFull_TheResponseIsLeftToTheTransport(string refused)
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.SetOption("PublishMaxAttempts", 1);
            var refusals = 0;
            var stored = new ConcurrentQueue<string>();
            bool Refuses(string operation) => operation == refused && Interlocked.Increment(ref refusals) <= 4;
            harness.MongoSubscribers!
                .Setup(collection => collection.CountDocumentsAsync(
                    It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<CountOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => Refuses("count") ? Task.FromException<long>(new MongoWaitQueueFullException("The wait queue for server selection is full.")) : Task.FromResult(1L));
            harness.MongoMessages!
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.Is<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(options => options != null && options.IsUpsert),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoChannelMessageDocument> _, UpdateDefinition<MongoChannelMessageDocument> insert, FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken _) =>
                {
                    if (Refuses("insert"))
                        return Task.FromException<MongoChannelMessageDocument>(new MongoWaitQueueFullException("The wait queue for acquiring a connection is full."));
                    stored.Enqueue(insert.Render(new RenderArgs<MongoChannelMessageDocument>(
                        BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry)).ToString()!);
                    return Task.FromResult(Stored(Guid.NewGuid(), "corr", DateTimeOffset.UtcNow));
                });

            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(harness));

            Assert.True(stored.IsEmpty, $"Stored for the waiter: {string.Join(" | ", stored)}");
            Assert.IsType<MongoWaitQueueFullException>(failure);
        }

        /// <summary>
        /// The database accepts what it is sent and answers nothing, as on a connection that a firewall
        /// dropped without a word. The publish ends after a while, and as an outage: the insert that was
        /// given up may still land, and its response is intact either way.
        /// </summary>
        [Theory]
        [InlineData("count")]
        [InlineData("insert")]
        public async Task MongoDb_WhileTheServerDoesNotAnswer_TheResponseIsLeftToTheTransport(string unanswered)
        {
            await using var harness = Harness.Create(Provider.MongoDb, failing: false, LongPoll);
            harness.SetOption("PublishMaxAttempts", 1);
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            ((MongoDbChannelStore)harness.ChannelField("_store")!).Clock = clock;
            var calls = 0;
            var stored = new ConcurrentQueue<string>();
            bool IsUnanswered(string operation) => operation == unanswered && Interlocked.Increment(ref calls) <= 4;
            harness.MongoSubscribers!
                .Setup(collection => collection.CountDocumentsAsync(
                    It.IsAny<FilterDefinition<MongoChannelSubscriberDocument>>(),
                    It.IsAny<CountOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => IsUnanswered("count") ? new TaskCompletionSource<long>().Task : Task.FromResult(1L));
            harness.MongoMessages!
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoChannelMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoChannelMessageDocument>>(),
                    It.Is<FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument>>(options => options != null && options.IsUpsert),
                    It.IsAny<CancellationToken>()))
                .Returns((FilterDefinition<MongoChannelMessageDocument> _, UpdateDefinition<MongoChannelMessageDocument> insert, FindOneAndUpdateOptions<MongoChannelMessageDocument, MongoChannelMessageDocument> _, CancellationToken _) =>
                {
                    if (IsUnanswered("insert"))
                        return new TaskCompletionSource<MongoChannelMessageDocument>().Task;
                    stored.Enqueue(insert.Render(new RenderArgs<MongoChannelMessageDocument>(
                        BsonSerializer.LookupSerializer<MongoChannelMessageDocument>(), BsonSerializer.SerializerRegistry)).ToString()!);
                    return Task.FromResult(Stored(Guid.NewGuid(), "corr", DateTimeOffset.UtcNow));
                });

            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(harness, clock));

            Assert.True(stored.IsEmpty, $"Stored for the waiter: {string.Join(" | ", stored)}");
            Assert.IsType<TimeoutException>(failure);
        }

        /// <summary>
        /// The server lets the channel's login in no longer: a database that is recovering, a replica
        /// without the login, a rotated password. The statement never ran, so whatever the error's number
        /// is, it is no fault of the response.
        /// </summary>
        [Fact]
        public async Task SqlServer_WhileTheServerLetsNobodyIn_TheResponseIsLeftToTheTransport()
        {
            await using var fixture = GapFixture.Create(Provider.SqlServer, LongPoll);
            var harness = fixture.Harness;
            var store = fixture.Store!;
            store.Count = _ => Task.FromResult(1L);
            store.IsAcknowledged = _ => Task.FromResult<bool?>(true);
            // Until the last of the ingress's four attempts has failed.
            store.Admit = () => Task.FromResult(harness.Logger.Messages.Count(message => message.Contains("raw response for correlationId", StringComparison.Ordinal)) >= 4);
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            ((AsyncResponse.Channels.SqlServer.SqlServerChannelSql)harness.ChannelField("_store")!).Clock = clock;

            // Every attempt comes long after the last one, so that each of them asks the server.
            var failure = await Record.ExceptionAsync(() => DeliverThroughIngressAsync(harness, clock));

            Assert.True(store.StoredEnvelopes.Count == 0, $"Stored for the waiter: {string.Join(" | ", store.StoredEnvelopes)}");
            Assert.Equal(18456, Assert.IsType<Microsoft.Data.SqlClient.SqlException>(failure).Number);
        }

        /// <summary>
        /// Five seconds of a process with forty waiters, at four sweeps a second, while the server lets
        /// nobody in. A sweep stops after its first wave, and the process tries one login at a time: a few
        /// in all, where one for each waiter of a wave would be thirty a second, from every host.
        /// </summary>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task SqlServer_PollsAgainstAServerThatLetsNobodyIn_CostAFewLogins(bool pooled)
        {
            await using var fixture = GapFixture.Create(
                Provider.SqlServer, LongPoll, connectionOptions: $";Pooling={pooled};Application Name=round69-{Guid.NewGuid():N}");
            var harness = fixture.Harness;
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            ((AsyncResponse.Channels.SqlServer.SqlServerChannelSql)harness.ChannelField("_store")!).Clock = clock;
            harness.AddWaiters([.. Enumerable.Range(0, 40).Select(index => $"corr-{index}")]);
            var logins = 0;
            fixture.Store!.Admit = () =>
            {
                Interlocked.Increment(ref logins);
                return Task.FromResult(false);
            };

            for (var sweep = 0; sweep < 20; sweep++)
            {
                var failure = await Assert.ThrowsAsync<AggregateException>(() => harness.InvokeAsync("DispatchPendingMessagesAsync", null, CancellationToken.None));
                Assert.Contains("the store looks unavailable", failure.Message, StringComparison.Ordinal);
                clock.Advance(TimeSpan.FromMilliseconds(250));
            }

            // Without a pool to hold them back the first wave tries all at once.
            Assert.InRange(Volatile.Read(ref logins), 3, pooled ? 8 : 16);
        }

        /// <summary>
        /// A change stream whose server vanished without closing the connection goes on being "open". Once
        /// a read of it has taken too long the channel sweeps at its wake-down pace, which delivers the
        /// responses of other processes in time, and opens a new stream.
        /// </summary>
        [Fact]
        public async Task MongoDb_AChangeStreamThatFallsSilent_IsReopened_AndTheSweepTakesOverMeanwhile()
        {
            await using var harness = Harness.Create(
                Provider.MongoDb, failing: false, LongPoll, fullSweepInterval: TimeSpan.FromMinutes(10), useChangeStreams: true);
            ((MongoDbChannelStore)harness.ChannelField("_store")!).WatchReadLimit = TimeSpan.FromMilliseconds(50);
            var silence = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var silent = new Mock<IChangeStreamCursor<ChangeStreamDocument<MongoChannelMessageDocument>>>();
            silent.Setup(cursor => cursor.MoveNextAsync(It.IsAny<CancellationToken>())).Returns(silence.Task);
            var watches = 0;
            var reopening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            harness.MongoMessages!
                .Setup(collection => collection.WatchAsync(
                    It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>>>(),
                    It.IsAny<ChangeStreamOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (PipelineDefinition<ChangeStreamDocument<MongoChannelMessageDocument>, ChangeStreamDocument<MongoChannelMessageDocument>> _, ChangeStreamOptions _, CancellationToken token) =>
                {
                    if (Interlocked.Increment(ref watches) == 1)
                        return silent.Object;
                    reopening.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    return silent.Object;
                });

            try
            {
                harness.Invoke("EnsureListenerStarted");
                await reopening.Task.WaitAsync(HangGuard);

                Assert.Equal(HarnessWakeDownInterval, harness.CurrentFullSweepInterval());
                Assert.Single(harness.Logger.Messages, message => message.Contains("change-stream loop failed", StringComparison.Ordinal));
            }
            finally
            {
                silence.TrySetCanceled(); // Lets the watch end when nothing else has.
            }
        }

        /// <summary>
        /// Delivers a response through the ingress, whose retry delays pass on a clock of their own.
        /// <paramref name="storeClock"/> moves on by a minute with each of them, and whenever a call of the
        /// store waits for its time limit.
        /// </summary>
        private static async Task DeliverThroughIngressAsync(Harness harness, AsyncResponse.Testing.VirtualTimeProvider? storeClock = null)
        {
            var clock = new AsyncResponse.Testing.VirtualTimeProvider();
            await using var services = new ServiceCollection().BuildServiceProvider();
            var ingress = new AsyncResponseIngress(
                (IRawAsyncResponsePublisher)harness.Channel,
                (IAsyncResponsePublisher)harness.Channel,
                new WorkerJobExecutor(services.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance),
                new AsyncResponseContextPropagation([]),
                NullLogger<AsyncResponseIngress>.Instance,
                _timeProvider: clock);

            var delivery = ingress.HandleResponseMessageAsync("""{"Status":2}""", "corr");
            using var guard = new CancellationTokenSource(HangGuard);
            while (!delivery.IsCompleted)
            {
                guard.Token.ThrowIfCancellationRequested();
                if (clock.NextTimerDueAt is not null)
                {
                    storeClock?.Advance(TimeSpan.FromMinutes(1));
                    clock.Advance(TimeSpan.FromSeconds(2));
                }
                else if (storeClock?.NextTimerDueAt is not null)
                {
                    storeClock.Advance(TimeSpan.FromMinutes(1));
                }
                else
                {
                    await Task.Delay(5, guard.Token);
                }
            }

            await delivery;
        }
    }
}
