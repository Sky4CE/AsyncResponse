using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Transactions;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 (dbtransport), the store half: what a publish drags into the caller's transaction, the
/// dead-letter copy that is an early-ACKed job's only record, and the push wake's reconnects. The
/// stores run over scripted wire servers and driver mocks; the transaction facts also run against
/// real servers in <c>Round68DbTransportIntegrationTests</c>.
/// </summary>
public sealed class Round68DbTransportStoreTests
{
    public enum Provider
    {
        SqlServer,
        PostgreSql,
        MongoDb
    }

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- the publisher's transaction

    private const string Commits = "commits";
    private const string RollsBack = "rolls back";
    private const string IsCompleteAlready = "is complete already";

    /// <summary>Each provider's copy of the prune helper, and how the publisher's scope ends.</summary>
    public static TheoryData<Type, string> PruneCallers
    {
        get
        {
            var data = new TheoryData<Type, string>();
            foreach (var anchor in new[]
                     {
                         typeof(PostgreSqlAsyncResponseTransportOptions),
                         typeof(SqlServerAsyncResponseTransportOptions),
                         typeof(MongoDbAsyncResponseTransportOptions)
                     })
            {
                data.Add(anchor, Commits);
                data.Add(anchor, RollsBack);
                data.Add(anchor, IsCompleteAlready);
            }

            return data;
        }
    }

    /// <summary>
    /// The dead-letter prune ran within the publish. On the publisher's connection, a failure it swallows
    /// had already aborted the caller's transaction; on a session of its own it could wait for the locks
    /// that transaction holds, with the caller waiting for the publish. Now it starts once the
    /// transaction has ended, whatever the outcome: outside it, on the store's token rather than the
    /// publish's, and not on the thread that ends it, which is still inside the caller's commit (the
    /// batch here waits until that thread is out). A scope that is complete but not disposed yet cannot be
    /// watched (reading Transaction.Current throws then, which must not fail a publish that has been
    /// written), so there the prune starts at once, and is not awaited either. Red before: the call ran
    /// the batch.
    /// </summary>
    [Theory]
    [MemberData(nameof(PruneCallers))]
    public async Task DeadLetterPrune_InsideThePublishersTransaction_StartsOnceItHasEnded(Type anchor, string outcome)
    {
        var batches = 0;
        CancellationToken pruneToken = default;
        using var scopeLeft = new ManualResetEventSlim();
        var pruned = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<TimeSpan, CancellationToken, Task<int>> pruneBatch = async (_, token) =>
        {
            Interlocked.Increment(ref batches);
            pruneToken = token;
            var onAnotherThread = scopeLeft.Wait(HangGuard);
            var outsideAtFirst = Transaction.Current is null;
            await Task.Yield();
            pruned.TrySetResult(onAnotherThread && outsideAtFirst && Transaction.Current is null);
            return 0;
        };
        using var store = new CancellationTokenSource();
        using var request = new CancellationTokenSource();

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            if (outcome == IsCompleteAlready)
                scope.Complete();

            var prune = RunPruneIfDue(anchor, pruneBatch, store.Token, request.Token);

            Assert.True(prune.IsCompletedSuccessfully);
            if (outcome != IsCompleteAlready)
            {
                Assert.Equal(0, Volatile.Read(ref batches));

                // The publisher keeps its own transaction.
                Assert.NotNull(Transaction.Current);
            }

            if (outcome == Commits)
                scope.Complete();
        }

        request.Cancel();
        scopeLeft.Set();
        Assert.True(await pruned.Task.WaitAsync(HangGuard));
        Assert.Equal(1, Volatile.Read(ref batches));
        Assert.False(pruneToken.IsCancellationRequested);
        store.Cancel();
        Assert.True(pruneToken.IsCancellationRequested);
    }

    /// <summary>
    /// A store disposed before the publisher's transaction ends starts no prune afterwards: the client it
    /// would use is gone. Red before: the call ran the batch.
    /// </summary>
    [Theory]
    [InlineData(typeof(PostgreSqlAsyncResponseTransportOptions))]
    [InlineData(typeof(SqlServerAsyncResponseTransportOptions))]
    [InlineData(typeof(MongoDbAsyncResponseTransportOptions))]
    public async Task DeadLetterPrune_LeftToATransactionThatOutlivesTheStore_NeverStarts(Type anchor)
    {
        var batches = 0;
        using var store = new CancellationTokenSource();

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await RunPruneIfDue(
                anchor,
                (_, _) =>
                {
                    Interlocked.Increment(ref batches);
                    return Task.FromResult(0);
                },
                store.Token,
                CancellationToken.None);
            store.Cancel();
            scope.Complete();
        }

        // Whatever the end of the transaction had given the pool would be ahead of these.
        for (var i = 0; i < 3; i++)
        {
            var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            ThreadPool.UnsafeQueueUserWorkItem(static state => state.SetResult(), reached, preferLocal: false);
            await reached.Task.WaitAsync(HangGuard);
        }

        Assert.Equal(0, Volatile.Read(ref batches));
    }

    /// <summary>
    /// The same from the outside, for every store: no prune is sent while the publisher's scope is open,
    /// and exactly one once it has ended. So too for a scope without async flow: it is current only on the
    /// thread that opened it, but the publish's connection does join it, so it holds the same locks. Red
    /// before: the publish sent the prune itself and waited for it.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    public async Task Publish_InsideAScope_LeavesItsPruneUntilTheScopeHasEnded(Provider provider, bool asyncFlow)
    {
        await using var rig = PruneRig.Create(provider);

        int whileOpen;
        if (asyncFlow)
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            await rig.PublishAsync();
            whileOpen = rig.Prunes;
            scope.Complete();
        }
        else
        {
            whileOpen = await Task.Run(() => rig.PublishInAScopeOfThisThread());
        }

        Assert.Equal(0, whileOpen);
        await EventuallyAsync(() => rig.Prunes > 0);
        Assert.Equal(1, rig.Prunes);
    }

    /// <summary>
    /// On the wire: the job's INSERT runs in the caller's transaction, and the prune after it, on a session
    /// of its own, where its failure (a lock timeout here) can abort nothing and is only logged. It skips
    /// locked rows, for the sake of the publish without a transaction, which does wait for its prune. Red
    /// before: the prune was sent while the scope was open.
    /// </summary>
    [Fact]
    public async Task PostgreSqlPublish_InsideAScope_PrunesOnASessionOfItsOwn_OnceTheScopeHasEnded()
    {
        await using var server = new PgServer();
        server.Respond = statement => Task.FromResult(statement.Contains("ctid")
            ? PgServer.Reply.Error("55P03", "canceling statement due to lock timeout")
            : PgServer.Reply.Command(statement.Sql));
        // Unpooled: a pool may hand the prune the very session the transaction has just given back.
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString() + ";Pooling=false");
        var log = new CollectingLogger();
        using var store = new PostgreSqlTransportStore(
            dataSource,
            Options.Create(new PostgreSqlAsyncResponseTransportOptions { DeadLetterRetention = TimeSpan.FromDays(1) }),
            log.For<PostgreSqlTransportStore>());
        Prelatch(store);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
            Assert.DoesNotContain(server.Statements, statement => statement.Contains("ctid"));
            scope.Complete();
        }

        await log.WaitForAsync("dead-letter prune failed");
        var insert = Assert.Single(server.Statements, statement => statement.Contains("INSERT INTO"));
        var prune = Assert.Single(server.Statements, statement => statement.Contains("ctid"));
        Assert.NotEqual(insert.Session, prune.Session);
        Assert.Contains("FOR UPDATE SKIP LOCKED", prune.Sql, StringComparison.Ordinal);
    }

    /// <summary>The SQL Server prune skips locked rows with the claim's own hints. Red before: no hints.</summary>
    [Fact]
    public async Task SqlServerPrune_SkipsRowsAnotherSessionHasLocked()
    {
        await using var server = new TdsServer();
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = server.ConnectionString(),
            DeadLetterRetention = TimeSpan.FromDays(1)
        }));
        Prelatch(store);

        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);

        var prune = Assert.Single(server.Statements, statement => statement.Contains("DELETE TOP"));
        Assert.Contains("WITH (UPDLOCK, ROWLOCK, READPAST)", prune.Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// READPAST is refused under SERIALIZABLE (error 650), and a pooled session keeps the level its last
    /// user set, so both batches that use the hint name the level it needs. Against a real server:
    /// <c>SqlServerClaimAndPrune_OnASessionLeftSerializable_StillWork</c>. Red before: neither does.
    /// </summary>
    [Fact]
    public async Task SqlServerClaimAndPrune_SetTheIsolationLevelReadPastNeeds()
    {
        await using var server = new TdsServer();
        server.Respond = statement => Task.FromResult(statement.Contains("WITH next AS")
            ? TdsServer.Reply.Rows([("id", TdsServer.Type.Int)])
            : TdsServer.Reply.Affected(0));
        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = server.ConnectionString(),
            DeadLetterRetention = TimeSpan.FromDays(1)
        }));
        Prelatch(store);

        Assert.Null(await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None));
        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);

        var hinted = server.Statements.Where(statement => statement.Contains("READPAST")).ToArray();
        Assert.Equal(2, hinted.Length);
        Assert.All(hinted, static statement => Assert.StartsWith("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;", statement.Sql, StringComparison.Ordinal));
        // The publish may be part of the caller's transaction, whose level is the caller's business.
        Assert.DoesNotContain("ISOLATION LEVEL", Assert.Single(server.Statements, statement => statement.Contains("INSERT INTO")).Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The startup DDL joined the transaction of whichever caller needed the table first: PostgreSQL
    /// refused it ("a transaction is already in progress"), SQL Server rolled the table back with the
    /// caller. The attempt runs outside it now, while the publish still joins, as documented. The
    /// ambient transaction here is an aborted one, which makes any attempt to enlist throw on the
    /// client. Red before: EnsureCreatedAsync threw that.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task StartupDdl_FirstNeededInsideATransaction_StaysOutOfIt_WhileThePublishJoins(Provider provider)
    {
        // An operator-managed schema whose table is not there yet: the shortest attempt that opens a
        // connection and asks the server something.
        await using var postgres = new PgServer();
        postgres.Respond = statement => Task.FromResult(statement.Contains("SELECT EXISTS")
            ? PgServer.Reply.Rows([("exists", PgServer.Bool)], [false])
            : PgServer.Reply.Command(statement.Sql));
        await using var dataSource = NpgsqlDataSource.Create(postgres.ConnectionString());
        using var postgresStore = new PostgreSqlTransportStore(
            dataSource,
            Options.Create(new PostgreSqlAsyncResponseTransportOptions { AutoCreateSchema = false }));

        await using var sqlServer = new TdsServer();
        sqlServer.Respond = statement => Task.FromResult(statement.Contains("sys.objects")
            ? TdsServer.Reply.Rows([("found", TdsServer.Type.Int)], [0])
            : TdsServer.Reply.Affected(1));
        using var sqlServerStore = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = sqlServer.ConnectionString(),
            AutoCreateSchema = false
        }));

        using (var transaction = new CommittableTransaction())
        using (new TransactionScope(transaction, TransactionScopeAsyncFlowOption.Enabled))
        {
            transaction.Rollback();

            if (provider == Provider.PostgreSql)
            {
                await postgresStore.EnsureCreatedAsync();
                Assert.NotEmpty(postgres.Statements);
                await Assert.ThrowsAnyAsync<TransactionException>(
                    () => postgresStore.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));
            }
            else
            {
                await sqlServerStore.EnsureCreatedAsync();
                Assert.NotEmpty(sqlServer.Statements);
                await Assert.ThrowsAnyAsync<TransactionException>(
                    () => sqlServerStore.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));
            }
        }
    }

    // ---------------------------------------------------------------- the dead-letter copy

    /// <summary>
    /// After an early ACK the copy is the job's only record, and it got one attempt: a deadlock or a
    /// connection a failover broke lost the job. A transient fault is retried now, under the same id so
    /// that a retry after a lost reply cannot write a second copy; a permanent one is not. Red before:
    /// <c>false</c> after a single insert.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckCopy_IsRetriedThroughATransientFault_UnderOneId(Provider provider)
    {
        await using var rig = await BurialRig.CreateAsync(provider);
        rig.Answer = static insert => insert switch
        {
            1 => Outcome.TransientFault,
            2 => Outcome.Written,
            _ => Outcome.PermanentFault
        };

        Assert.True(await rig.BuryAsync(new InvalidOperationException("handler failed")));
        Assert.Equal(2, rig.Copies.Count);
        Assert.Equal(rig.Copies[0].Id, rig.Copies[1].Id);

        Assert.False(await rig.BuryAsync(new InvalidOperationException("handler failed")));
        Assert.Equal(3, rig.Copies.Count);
        Assert.NotEqual(rig.Copies[0].Id, rig.Copies[2].Id);
    }

    /// <summary>
    /// The token says that the drain of a stop has lapsed: here while the second attempt is being answered.
    /// From then on there is what the stop keeps for such records, half a second here, and not the whole
    /// lease of 30 s, which is also how long this test waits.
    /// </summary>
    [Theory]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task EarlyAckCopy_StopsRetryingSoonAfterItsTokenFires(Provider provider)
    {
        using var reserve = new CancellationTokenSource();
        await using var rig = await BurialRig.CreateAsync(provider);
        rig.Answer = insert =>
        {
            if (insert == 2)
                reserve.Cancel();
            return Outcome.TransientFault;
        };

        Assert.False(await rig.BuryAsync(new InvalidOperationException("handler failed"), cancellationToken: reserve.Token));
        Assert.InRange(rig.Copies.Count, 2, 20);
    }

    /// <summary>Provider, what is wrong with the exception's message, and whether the original row is deleted with the copy.</summary>
    public static TheoryData<Provider, string, bool> AwkwardMessages
    {
        get
        {
            var data = new TheoryData<Provider, string, bool>();
            foreach (var kind in new[] { "throws", "null", "half a pair", "long" })
            {
                foreach (var deleteOriginal in new[] { false, true })
                {
                    data.Add(Provider.PostgreSql, kind, deleteOriginal);
                    data.Add(Provider.MongoDb, kind, deleteOriginal);
                }

                // SQL Server stores half a surrogate pair as it is, and its scripted server knows no
                // client transactions.
                if (kind != "half a pair")
                    data.Add(Provider.SqlServer, kind, false);
            }

            return data;
        }
    }

    /// <summary>
    /// The failure text is user code and user data. A <c>Message</c> that throws or answers
    /// <c>null</c>, or half a surrogate pair where a string was cut through an emoji, made the burial
    /// fail: after an early ACK the job was gone, otherwise it was released and failed again for good.
    /// And nothing bounded it. Red before: the burial threw or answered <c>false</c>, or stored the
    /// whole text.
    /// </summary>
    [Theory]
    [MemberData(nameof(AwkwardMessages))]
    public async Task DeadLetterCopy_IsWritten_WhateverTheExceptionsMessage(Provider provider, string kind, bool deleteOriginal)
    {
        await using var rig = await BurialRig.CreateAsync(provider);

        Assert.True(await rig.BuryAsync(new AwkwardException(kind), deleteOriginal));

        var expected = kind switch
        {
            "half a pair" => "cut here: \uFFFD",
            "long" => new string('x', 4095), // One short of the cap: the pair across it is not split.
            _ => nameof(AwkwardException)
        };
        var copy = Assert.Single(rig.Copies);
        Assert.Equal(expected, copy.Reason);
        Assert.Equal(expected, copy.ReasonHeader);
    }

    /// <summary>
    /// A document the class map cannot read was removed by <c>lock_id</c> alone, which no index
    /// serves: one collection scan per foreign document, past every dead letter kept. The filter names
    /// the document now, and still carries the fence. Red before: no <c>_id</c> in it.
    /// </summary>
    [Fact]
    public async Task MongoUnreadableDocument_IsRemovedByItsId_UnderTheClaimsLock()
    {
        var rawId = ObjectId.GenerateNewId();

        var (removal, _) = await BuryUnreadableAsync(new BsonDocument { ["_id"] = rawId, ["queue"] = "worker", ["payload"] = "{}" });

        Assert.Equal(rawId, removal["_id"].AsObjectId);
        Assert.True(removal["lock_id"].IsBsonBinaryData);
    }

    /// <summary>
    /// The reader's error quotes the value it could not read, and a foreign producer chooses that
    /// value: quoted whole, twice, next to the payload, it could take the copy past the document limit,
    /// and the burial then failed on every claim. Red before: the whole text was stored.
    /// </summary>
    [Fact]
    public async Task MongoUnreadableDocument_QuotingALargeValue_IsBuriedUnderABoundedReason()
    {
        var unreadable = new BsonDocument
        {
            ["_id"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
            ["queue"] = "worker",
            ["payload"] = "{}",
            ["created_at"] = new string('x', 100_000)
        };
        var readError = Assert.ThrowsAny<Exception>(() => BsonSerializer.Deserialize<MongoTransportMessageDocument>(unreadable));
        Assert.True(readError.Message.Length > 100_000, "the driver's error no longer quotes the value");

        var (_, copy) = await BuryUnreadableAsync(unreadable);

        Assert.StartsWith("The document could not be read as a transport message: ", copy.Reason, StringComparison.Ordinal);
        Assert.InRange(copy.Reason.Length, 4096, 4200);
        Assert.InRange(copy.ReasonHeader.Length, 4096, 4200);
    }

    // ---------------------------------------------------------------- the MongoDB document and index check

    /// <summary>
    /// The transport document's ids are standard BSON binary whatever Guid serializer the host
    /// registered. Under <c>[BsonGuidRepresentation]</c>, which only reconfigures the driver's own
    /// serializer, the class map could not be built and every store operation threw. Red before:
    /// NotSupportedException on the first serialization.
    /// </summary>
    [Fact]
    public void MongoDocument_UnderAHostsOwnGuidSerializer_StoresStandardIds()
    {
        var context = new Round65IsolatedBsonLoadContext();
        string[] observed;
        try
        {
            observed = (string[])context.LoadFromAssemblyPath(typeof(Round68HostGuidProbe).Assembly.Location)
                .GetType(typeof(Round68HostGuidProbe).FullName!, throwOnError: true)!
                .GetMethod(nameof(Round68HostGuidProbe.RoundTrip), BindingFlags.Static | BindingFlags.Public)!
                .Invoke(null, BindingFlags.DoNotWrapExceptions, binder: null, parameters: null, culture: null)!;
        }
        finally
        {
            context.Unload();
        }

        Assert.Equal(["HostGuidSerializer", "UuidStandard", "UuidStandard", "True"], observed);
    }

    /// <summary>
    /// The read-only index check must not fail the operation it precedes, and its own "skipped" line
    /// could: a logging provider that throws made EnsureCreated, and with it every operation, fail.
    /// Red before: "logger exploded".
    /// </summary>
    [Fact]
    public async Task MongoIndexCheck_WithAThrowingLogger_DoesNotFailTheStore()
    {
        var indexes = new Mock<IMongoIndexManager<MongoTransportMessageDocument>>(MockBehavior.Loose);
        indexes.Setup(manager => manager.ListAsync(It.IsAny<CancellationToken>())).ThrowsAsync(new MongoClientException("not authorized"));
        var collection = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        collection.SetupGet(messages => messages.Indexes).Returns(indexes.Object);
        var log = new CollectingLogger { ThrowOnMessageContaining = "Skipping index verification" };
        using var store = MongoStore(collection, new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning(), log);

        await store.EnsureCreatedAsync();

        Assert.Contains(log.Messages, message => message.Contains("Skipping index verification", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- the push wake

    /// <summary>
    /// The wake loops counted failures over the life of the process, since the listen call returns only
    /// on shutdown: unrelated drops days apart added up until every reconnect waited the maximum delay.
    /// A listener that is dropped straight away still escalates (no run counts as healthy while the
    /// threshold is an hour); one that had been up for a healthy run starts over (every run counts once
    /// the threshold is zero). Red before: the last delay was at least 160 ms.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task WakeListener_StartsItsBackoffOver_AfterAHealthyRunOnly(Provider provider)
    {
        await using var rig = FlappingWakeRig.Create(provider, retryBaseDelay: TimeSpan.FromMilliseconds(20));
        using var stop = new CancellationTokenSource();
        rig.HealthyRun = TimeSpan.FromHours(1);

        var loop = rig.RunListenLoopAsync(stop.Token);
        await rig.Log.WaitForAsync("retrying in", occurrences: 3);
        rig.HealthyRun = TimeSpan.Zero;
        await rig.Log.WaitForAsync("retrying in", occurrences: 5);
        await stop.CancelAsync();
        await loop.WaitAsync(HangGuard);

        // Half-jittered steps of 20, 40, 80, 160, 320 ms while the count keeps growing. The fourth
        // failure may have been judged before the threshold changed; the fifth cannot have been.
        var delays = rig.RetryDelays();
        Assert.InRange(delays[2], TimeSpan.FromMilliseconds(40), TimeSpan.FromMilliseconds(80));
        Assert.InRange(delays[4], TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(20));
    }

    /// <summary>
    /// What was published while no listener was up sends no wake afterwards, so it waited out
    /// EmptyPollDelay (ten minutes here). Each (re)connect asks for one claim now. The listener is
    /// dropped as soon as it is up, so claims keep coming, and never more than one per connect besides
    /// the subscriber's first. Red before: one claim, then nothing.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.MongoDb)]
    public async Task WakeListener_ClaimsOncePerReconnect(Provider provider)
    {
        await using var rig = FlappingWakeRig.Create(provider, retryBaseDelay: TimeSpan.FromMilliseconds(1));

        await rig.Subscriber.StartAsync(CancellationToken.None);
        try
        {
            using var hangGuard = new CancellationTokenSource(HangGuard);
            while (rig.Claims < 4)
                await Task.Delay(10, hangGuard.Token);

            // Claims are read first: a listener that came up in between can only widen the margin.
            var claims = rig.Claims;
            var connects = rig.Connects;
            Assert.True(claims <= connects + 1, $"{claims} claims for {connects} connects");
        }
        finally
        {
            await rig.Subscriber.StopAsync(CancellationToken.None);
        }
    }

    // ---------------------------------------------------------------- helpers

    private static void Prelatch(object store)
        => store.GetType().GetField("_created", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, true);

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!condition())
            await Task.Delay(10, hangGuard.Token);
    }

    /// <summary>
    /// Calls a provider's copy of the prune helper the way its store does after a publish. By name: a build
    /// whose helper takes fewer arguments is judged by what it does with those.
    /// </summary>
    private static Task RunPruneIfDue(
        Type anchor,
        Func<TimeSpan, CancellationToken, Task<int>> pruneBatch,
        CancellationToken storeLifetime,
        CancellationToken publish)
    {
        var runIfDue = anchor.Assembly
            .GetType("AsyncResponse.Transports.DbDeadLetterPrune", throwOnError: true)!
            .GetMethod("RunIfDueAsync", BindingFlags.Static | BindingFlags.Public)!;
        var arguments = runIfDue.GetParameters()
            .Select(parameter => parameter.Name switch
            {
                "lastStamp" => 0L,
                "retention" => TimeSpan.FromDays(1),
                "pruneBatch" => pruneBatch,
                "providerName" => "test",
                "ambient" => parameter.ParameterType.GetProperty("Current", BindingFlags.Static | BindingFlags.Public)!.GetValue(null),
                "storeLifetime" => storeLifetime,
                "cancellationToken" => publish,
                _ => (object?)null
            })
            .ToArray();
        return (Task)runIfDue.Invoke(null, arguments)!;
    }

    private static MongoDbTransportStore MongoStore(
        Mock<IMongoCollection<MongoTransportMessageDocument>> messages,
        Mock<IMongoCollection<BsonDocument>> raw,
        CollectingLogger? log = null,
        TimeSpan? deadLetterRetention = null)
    {
        var options = new MongoDbAsyncResponseTransportOptions
        {
            AutoCreateIndexes = false,
            UseOwnershipLedger = false,
            DeadLetterRetention = deadLetterRetention,
            PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1),
            WorkerSubscriber = { BackgroundDrainTimeout = TimeSpan.FromSeconds(2) }
        };
        var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
        database
            .Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
            .Returns(messages.Object);
        database
            .Setup(db => db.GetCollection<BsonDocument>(options.MessageCollection, It.IsAny<MongoCollectionSettings>()))
            .Returns(raw.Object);
        return new MongoDbTransportStore(database.Object, Options.Create(options), logger: log?.For<MongoDbTransportStore>());
    }

    /// <summary>Claims a queue holding only <paramref name="unreadable"/>; the filter it was removed with, and its copy.</summary>
    private static async Task<(BsonDocument Removal, Copy Copy)> BuryUnreadableAsync(BsonDocument unreadable)
    {
        var copies = new List<Copy>();
        var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        messages
            .Setup(collection => collection.FindOneAndUpdateAsync(
                It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                It.IsAny<CancellationToken>()))
            .Callback((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> _, CancellationToken _) => copies.Add(MongoCopy(filter, update)))
            .ReturnsAsync((BsonDocument)null!);
        var removals = new List<BsonDocument>();
        var raw = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning().ClaimsInOrder(unreadable, null);
        raw
            .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<CancellationToken>()))
            .Callback((FilterDefinition<BsonDocument> filter, CancellationToken _) => removals.Add(filter.Render(
                new RenderArgs<BsonDocument>(BsonSerializer.LookupSerializer<BsonDocument>(), BsonSerializer.SerializerRegistry))))
            .ReturnsAsync(new DeleteResult.Acknowledged(1));
        using var store = MongoStore(messages, raw);

        Assert.Null(await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None));

        return (Assert.Single(removals), Assert.Single(copies));
    }

    /// <summary>Reads a dead-letter copy back out of the upsert that writes it.</summary>
    private static Copy MongoCopy(FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update)
    {
        var arguments = new RenderArgs<MongoTransportMessageDocument>(
            BsonSerializer.LookupSerializer<MongoTransportMessageDocument>(),
            BsonSerializer.SerializerRegistry);
        var set = update.Render(arguments).AsBsonArray[0]["$set"].AsBsonDocument;
        return new Copy(
            filter.Render(arguments)["_id"].AsGuid,
            Literal("dead_letter_reason").AsString,
            Literal("headers").AsBsonArray.Single(static entry => entry["k"].AsString == "AR-DeadLetter-Reason")["v"].AsString);

        // The upsert of a copy keeps what is there already.
        BsonValue Literal(string field) => (set[field].AsBsonDocument.TryGetValue("$ifNull", out var either) ? either.AsBsonArray[1] : set[field])["$literal"];
    }

    private enum Outcome
    {
        Written,
        TransientFault,
        PermanentFault
    }

    /// <summary>One dead-letter insert as the database received it.</summary>
    private sealed record Copy(Guid Id, string Reason, string ReasonHeader);

    /// <summary>
    /// One claimed delivery of a provider's store over a scripted database. Every dead-letter insert is
    /// recorded in <see cref="Copies"/> and answered by <see cref="Answer"/>, given its number from 1.
    /// </summary>
    private sealed class BurialRig : IAsyncDisposable
    {
        private readonly ConcurrentQueue<Copy> _copies = new();
        private readonly List<Func<ValueTask>> _resources = [];
        private Func<Exception, bool, CancellationToken, ValueTask<bool>> _bury = null!;

        public Func<int, Outcome> Answer { get; set; } = static _ => Outcome.Written;

        public IReadOnlyList<Copy> Copies => _copies.ToArray();

        public Task<bool> BuryAsync(Exception error, bool deleteOriginal = false, CancellationToken cancellationToken = default)
            => _bury(error, deleteOriginal, cancellationToken).AsTask().WaitAsync(HangGuard);

        public static async Task<BurialRig> CreateAsync(Provider provider)
        {
            var rig = new BurialRig();
            switch (provider)
            {
                case Provider.PostgreSql:
                {
                    var server = new PgServer();
                    server.Respond = statement => Task.FromResult(rig.AnswerPostgreSql(statement));
                    var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
                    rig._resources.AddRange([dataSource.DisposeAsync, server.DisposeAsync]);
                    var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions
                    {
                        WorkerSubscriber = { BackgroundDrainTimeout = TimeSpan.FromSeconds(2) }
                    }));
                    Prelatch(store);
                    rig._bury = (await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None))!.DeadLetterAsync;
                    return rig;
                }

                case Provider.SqlServer:
                {
                    var server = new TdsServer();
                    server.Respond = statement => Task.FromResult(rig.AnswerSqlServer(statement));
                    rig._resources.Add(server.DisposeAsync);
                    var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
                    {
                        ConnectionString = server.ConnectionString(),
                        WorkerSubscriber = { BackgroundDrainTimeout = TimeSpan.FromSeconds(2) }
                    }));
                    Prelatch(store);
                    rig._bury = (await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None))!.DeadLetterAsync;
                    return rig;
                }

                default:
                {
                    var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
                    messages
                        .Setup(collection => collection.FindOneAndUpdateAsync(
                            It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                            It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                            It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                            It.IsAny<CancellationToken>()))
                        .Returns((FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> _, CancellationToken _)
                            => rig.AnswerMongo(filter, update));
                    messages
                        .Setup(collection => collection.UpdateOneAsync(
                            It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                            It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                            It.IsAny<UpdateOptions>(),
                            It.IsAny<CancellationToken>()))
                        .Returns(async (FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, UpdateOptions _, CancellationToken _) =>
                        {
                            await rig.AnswerMongo(filter, update);
                            return new UpdateResult.Acknowledged(1, 1, BsonNull.Value);
                        });
                    var raw = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning().ClaimsInOrder(
                        new MongoTransportMessageDocument { Id = Guid.NewGuid(), Queue = "worker", Payload = "{}", Attempts = 1 }.ToBsonDocument());
                    var store = MongoStore(messages, raw);
                    rig._bury = (await store.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None))!.DeadLetterAsync;
                    return rig;
                }
            }
        }

        private Outcome Record(Copy copy)
        {
            _copies.Enqueue(copy);
            return Answer(_copies.Count);
        }

        private PgServer.Reply AnswerPostgreSql(PgServer.Statement statement)
        {
            if (statement.Contains("WITH next AS"))
                return DbClaimReply.PostgreSql(statement, new(Guid.NewGuid(), "{}"));

            // Parameters arrive in the order the statement first names them. A burial changes the row, a copy adds one.
            var buries = statement.Contains("SET queue =");
            if (!buries && !statement.Contains("INSERT INTO"))
                return PgServer.Reply.Command(statement.Sql);

            return Record(buries
                ? new Copy(statement.Uuid(3), statement.Text(2)!, HeaderReason(statement.Text(1)!))
                : new Copy(statement.Uuid(0), statement.Text(4)!, HeaderReason(statement.Text(3)!))) switch
            {
                Outcome.TransientFault => PgServer.Reply.Error("40P01", "deadlock detected"),
                Outcome.PermanentFault => PgServer.Reply.Error("22P02", "invalid input syntax"),
                _ => PgServer.Reply.Command(statement.Sql)
            };
        }

        private TdsServer.Reply AnswerSqlServer(TdsServer.Statement statement)
        {
            if (statement.Contains("WITH next AS"))
                return DbClaimReply.SqlServer(statement, new(Guid.NewGuid(), "{}"));

            var buries = statement.Contains("SET queue =");
            if (!buries && !statement.Contains("INSERT INTO"))
                return TdsServer.Reply.Affected(1);

            return Record(new Copy((Guid)statement["id"]!, (string)statement["dead_letter_reason"]!, HeaderReason((string)statement["headers_json"]!))) switch
            {
                Outcome.TransientFault => TdsServer.Reply.Error(1205, "chosen as the deadlock victim"),
                Outcome.PermanentFault => TdsServer.Reply.Error(208, "Invalid object name"),
                _ => buries ? TdsServer.Reply.Rows([("rows", TdsServer.Type.Int)], [[1]]) : TdsServer.Reply.Affected(1)
            };
        }

        private Task<BsonDocument> AnswerMongo(FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update)
            => Record(MongoCopy(filter, update)) switch
            {
                Outcome.TransientFault => Task.FromException<BsonDocument>(new MongoConnectionException(MongoReplicationTimeouts.Connection, "connection reset")),
                Outcome.PermanentFault => Task.FromException<BsonDocument>(new MongoException("not allowed")),
                _ => Task.FromResult<BsonDocument>(null!)
            };

        private static string HeaderReason(string headersJson)
        {
            using var headers = JsonDocument.Parse(headersJson);
            return headers.RootElement.GetProperty("AR-DeadLetter-Reason").GetString()!;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var dispose in _resources)
                await dispose();
        }
    }

    /// <summary>
    /// A provider's store that keeps dead letters for a day, over a scripted database that counts the
    /// prunes it is sent.
    /// </summary>
    private sealed class PruneRig : IAsyncDisposable
    {
        private static readonly TimeSpan Retention = TimeSpan.FromDays(1);

        private readonly List<Func<ValueTask>> _resources = [];
        private Func<Task> _publish = null!;
        private Func<int> _prunes = null!;
        private int _mongoPrunes;

        public int Prunes => _prunes();

        public Task PublishAsync() => _publish();

        /// <summary>
        /// Publishes in a scope without async flow, the way synchronous code does. Returns how many
        /// prunes had been sent while it was open.
        /// </summary>
        public int PublishInAScopeOfThisThread()
        {
            using var scope = new TransactionScope();
            _publish().GetAwaiter().GetResult();
            var prunes = Prunes;
            scope.Complete();
            return prunes;
        }

        public static PruneRig Create(Provider provider)
        {
            var rig = new PruneRig();
            switch (provider)
            {
                case Provider.PostgreSql:
                {
                    var server = new PgServer();
                    var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
                    var store = new PostgreSqlTransportStore(
                        dataSource,
                        Options.Create(new PostgreSqlAsyncResponseTransportOptions { DeadLetterRetention = Retention }));
                    Prelatch(store);
                    rig.Use(store, store.PublishAsync, () => server.Statements.Count(statement => statement.Contains("ctid")));
                    rig._resources.AddRange([dataSource.DisposeAsync, server.DisposeAsync]);
                    return rig;
                }

                case Provider.SqlServer:
                {
                    // The scripted server knows no client transactions. The scope is the caller's all the
                    // same, whether or not the connection may join it.
                    var server = new TdsServer();
                    var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions
                    {
                        ConnectionString = server.ConnectionString() + ";Enlist=false",
                        DeadLetterRetention = Retention
                    }));
                    Prelatch(store);
                    rig.Use(store, store.PublishAsync, () => server.Statements.Count(statement => statement.Contains("DELETE TOP")));
                    rig._resources.Add(server.DisposeAsync);
                    return rig;
                }

                default:
                {
                    var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
                    messages.FindsReturning(Guid.NewGuid());
                    messages
                        .Setup(collection => collection.DeleteManyAsync(
                            It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                            It.IsAny<DeleteOptions>(),
                            It.IsAny<CancellationToken>()))
                        .Callback(() => Interlocked.Increment(ref rig._mongoPrunes))
                        .ReturnsAsync(new DeleteResult.Acknowledged(1));
                    var store = MongoStore(
                        messages,
                        new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning(),
                        deadLetterRetention: Retention);
                    rig.Use(store, (id, queue, payload, headers, token, delay) => store.PublishAsync(id, queue, payload, headers, token, delay), () => Volatile.Read(ref rig._mongoPrunes));
                    return rig;
                }
            }
        }

        private void Use(
            IDisposable store,
            Func<Guid, string, string, IReadOnlyDictionary<string, string>?, CancellationToken, TimeSpan?, Task> publish,
            Func<int> prunes)
        {
            _publish = () => publish(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None, null);
            _prunes = prunes;
            _resources.Add(() =>
            {
                store.Dispose();
                return ValueTask.CompletedTask;
            });
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var dispose in _resources)
                await dispose();
        }
    }

    /// <summary>An exception whose message is wrong in the way <paramref name="kind"/> names.</summary>
    private sealed class AwkwardException(string kind) : Exception
    {
        public override string Message => kind switch
        {
            "throws" => throw new InvalidOperationException("this message cannot be read"),
            "null" => null!,
            "half a pair" => "cut here: " + "\U0001F600"[..1],
            _ => new string('x', 4095) + "\U0001F600" + new string('y', 5000)
        };
    }

    /// <summary>
    /// A worker subscriber on an empty queue it polls every ten minutes, whose wake listener comes up
    /// and is dropped straight away, every time: a server that answers the LISTEN and closes the
    /// socket, or a change stream that opens and fails its first read.
    /// </summary>
    private sealed class FlappingWakeRig : IAsyncDisposable
    {
        private readonly List<Func<ValueTask>> _resources = [];
        private Func<int> _claims = null!;
        private Func<int> _connects = null!;
        private int _mongoClaims;
        private int _mongoConnects;

        public CollectingLogger Log { get; } = new();

        public BackgroundService Subscriber { get; private set; } = null!;

        public int Claims => _claims();

        public int Connects => _connects();

        /// <summary>How long a listener must have been up for its failure to start the backoff over.</summary>
        public TimeSpan HealthyRun
        {
            // Optional, so that a build without the field fails on what it logs.
            set => Subscriber.GetType().BaseType!
                .GetField("_wakeListenerHealthyRun", BindingFlags.Instance | BindingFlags.NonPublic)?
                .SetValue(Subscriber, value);
        }

        public Task RunListenLoopAsync(CancellationToken cancellationToken)
            => (Task)Subscriber.GetType().BaseType!
                .GetMethod("ListenLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(Subscriber, [cancellationToken])!;

        public List<TimeSpan> RetryDelays()
            => Log.Messages
                .Select(message => Regex.Match(message, @"retrying in (?<delay>[0-9:.]+) \(polling"))
                .Where(match => match.Success)
                .Select(match => TimeSpan.Parse(match.Groups["delay"].Value, CultureInfo.InvariantCulture))
                .ToList();

        public static FlappingWakeRig Create(Provider provider, TimeSpan retryBaseDelay)
        {
            var rig = new FlappingWakeRig();
            if (provider == Provider.PostgreSql)
                rig.UsePostgreSql(retryBaseDelay);
            else
                rig.UseMongo(retryBaseDelay);
            return rig;
        }

        private void UsePostgreSql(TimeSpan retryBaseDelay)
        {
            var server = new FakePostgresWireServer();
            server.Respond = static (_, sql) => Task.FromResult(
                FakePostgresWireServer.Reply.Complete(sql, closeAfter: sql.StartsWith("LISTEN", StringComparison.Ordinal)));
            var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            _resources.AddRange([dataSource.DisposeAsync, server.DisposeAsync]);
            _claims = () => server.Statements.Count(statement => statement.Sql.Contains("WITH next AS", StringComparison.Ordinal));
            _connects = () => server.Statements.Count(statement => statement.Sql.StartsWith("LISTEN", StringComparison.Ordinal));

            var options = Options.Create(new PostgreSqlAsyncResponseTransportOptions
            {
                SubscriberRetryBaseDelay = retryBaseDelay,
                WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMinutes(10) }
            });
            var store = new PostgreSqlTransportStore(dataSource, options);
            Prelatch(store);
            Subscriber = new PostgreSqlWorkerSubscriber(options, store, Mock.Of<IAsyncResponseIngress>(), Log.For<PostgreSqlWorkerSubscriber>());
        }

        private void UseMongo(TimeSpan retryBaseDelay)
        {
            _claims = () => Volatile.Read(ref _mongoClaims);
            _connects = () => Volatile.Read(ref _mongoConnects);

            var dropped = new Mock<IChangeStreamCursor<ChangeStreamDocument<MongoTransportMessageDocument>>>();
            dropped.Setup(cursor => cursor.MoveNextAsync(It.IsAny<CancellationToken>())).ThrowsAsync(new MongoException("stream dropped"));
            var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
            messages
                .Setup(collection => collection.WatchAsync(
                    It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                    It.IsAny<ChangeStreamOptions>(),
                    It.IsAny<CancellationToken>()))
                .Callback(() => Interlocked.Increment(ref _mongoConnects))
                .ReturnsAsync(dropped.Object);
            var raw = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
            raw
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, RawBsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Callback(() => Interlocked.Increment(ref _mongoClaims))
                .ReturnsAsync((RawBsonDocument)null!);
            var store = MongoStore(messages, raw);
            _resources.Add(() =>
            {
                store.Dispose();
                return ValueTask.CompletedTask;
            });

            var options = Options.Create(new MongoDbAsyncResponseTransportOptions
            {
                UseChangeStreamWake = true,
                SubscriberRetryBaseDelay = retryBaseDelay,
                WorkerSubscriber = { EmptyPollDelay = TimeSpan.FromMinutes(10) }
            });
            Subscriber = new MongoDbWorkerSubscriber(options, store, Mock.Of<IAsyncResponseIngress>(), Log.For<MongoDbWorkerSubscriber>());
        }

        public async ValueTask DisposeAsync()
        {
            Subscriber.Dispose();
            foreach (var dispose in _resources)
                await dispose();
        }
    }
}

/// <summary>
/// Runs inside <see cref="Round65IsolatedBsonLoadContext"/>, whose private copy of the driver keeps
/// the registration below out of the rest of the run: registers a host's own Guid serializer, then
/// writes and reads a transport document. Returns plain strings, so that no driver type crosses the
/// context boundary.
/// </summary>
internal static class Round68HostGuidProbe
{
    public static string[] RoundTrip()
    {
        BsonSerializer.RegisterSerializer(typeof(Guid), new HostGuidSerializer());
        var document = new MongoTransportMessageDocument { Id = Guid.NewGuid(), LockId = Guid.NewGuid() };

        var stored = document.ToBsonDocument();
        var read = BsonSerializer.Deserialize<MongoTransportMessageDocument>(stored);

        return
        [
            BsonSerializer.LookupSerializer<Guid>().GetType().Name,
            stored["_id"].AsBsonBinaryData.SubType.ToString(),
            stored["lock_id"].AsBsonBinaryData.SubType.ToString(),
            (read.Id == document.Id && read.LockId == document.LockId).ToString()
        ];
    }

    /// <summary>What a host registers to read ids it once stored as strings.</summary>
    private sealed class HostGuidSerializer : SerializerBase<Guid>
    {
        public override Guid Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
            => Guid.Parse(context.Reader.ReadString());

        public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, Guid value)
            => context.Writer.WriteString(value.ToString());
    }
}
