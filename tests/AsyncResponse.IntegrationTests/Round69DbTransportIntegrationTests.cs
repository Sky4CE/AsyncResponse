using AsyncResponse.Conformance;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using MongoDB.Driver.Core.Configuration;
using MongoDB.Driver.Core.Events;
using Npgsql;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Transactions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 (dbtransport) against real servers: a publish that fails, waits or is waited for inside a
/// caller's <see cref="TransactionScope"/>, the plans SQL Server keeps for the inserts, a role with data
/// rights only, and MongoDB on a connection that goes silent.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69DbTransportIntegrationTests(DataBatchFixture fixture)
{
    private const string EmptyJson = "{}";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>How long a statement may wait that must not have to wait at all.</summary>
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(15);

    // ---------------------------------------------------------------- a deadlock in the caller's transaction

    /// <summary>
    /// SQL Server rolls the caller's whole transaction back when it picks the publish as the victim of a
    /// deadlock, and SqlClient goes on using the connection without one. The publish was repeated on it, so the
    /// job, and everything the caller wrote after being told that all was well, committed statement by
    /// statement. Red before: the publish succeeds, with one job and the second order left behind.
    /// </summary>
    [Fact]
    public async Task SqlServerPublish_AsTheDeadlockVictimInAScope_LeavesNothingBehind()
    {
        await WithSqlServerAsync("victim", async (schema, options, store) =>
        {
            await store.EnsureCreatedAsync();
            var (queue, orders) = ($"[{schema}].[{options.MessageTable}]", $"[{schema}].[orders]");
            await SqlServerExecuteAsync($"CREATE TABLE {orders} (id int NOT NULL PRIMARY KEY, amount int NOT NULL); INSERT INTO {orders} VALUES (1, 0);");
            var transport = new SqlServerWorkerTransport(Options.Create(options), store);

            // Holds the queue table and then wants order 1, which the caller holds. Never the victim.
            await using var rival = await OpenOutsideAsync();
            var rivalSession = await ScalarAsync<int>(rival, null, "SELECT CAST(@@SPID AS int);");
            await using var rivalWork = (SqlTransaction)await rival.BeginTransactionAsync();
            await ScalarAsync<int>(rival, rivalWork, $"SET DEADLOCK_PRIORITY HIGH; SELECT COUNT(*) FROM {queue} WITH (TABLOCKX, HOLDLOCK);");

            Exception? failure;
            Task rivalUpdate;
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await SqlServerExecuteAsync($"UPDATE {orders} SET amount = 100 WHERE id = 1;");
                rivalUpdate = OutsideTheScope(async () =>
                {
                    await ScalarAsync<int>(rival, rivalWork, $"UPDATE {orders} SET amount = 1 WHERE id = 1; SELECT 1;");
                    await rivalWork.CommitAsync();
                });
                await EventuallyAsync(async () => await OutsideTheScope(() => BlockedSqlServerRequestsAsync($"session_id = {rivalSession}")) == 1);

                failure = await Record.ExceptionAsync(() => transport.PublishAsync(Job()));
                if (failure is null)
                {
                    // What a caller does that has been told that the job is published.
                    await SqlServerExecuteAsync($"INSERT INTO {orders} VALUES (2, 0);");
                }
            }

            await rivalUpdate.WaitAsync(HangGuard);
            Assert.Equal(1205, Assert.IsType<SqlException>(failure).Number);
            Assert.Equal(0, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {queue};"));
            Assert.Equal(0, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {orders} WHERE id = 2;"));
        });
    }

    /// <summary>
    /// PostgreSQL keeps such a job out, since it refuses every further statement of the transaction. But the
    /// second attempt put that refusal (25P02) in the place of the deadlock (40P01), which is what tells the
    /// caller to repeat its work. Red before: 25P02.
    /// </summary>
    [Fact]
    public async Task PostgreSqlPublish_AsTheDeadlockVictimInAScope_ReportsTheDeadlock()
    {
        await WithPostgreSqlAsync("victim", async (schema, dataSource, options) =>
        {
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(options));
            await store.EnsureCreatedAsync();
            await ExecuteAsync(dataSource, $"""CREATE TABLE "{schema}".orders (id int PRIMARY KEY, amount int NOT NULL); INSERT INTO "{schema}".orders VALUES (1, 0);""");
            var transport = new PostgreSqlWorkerTransport(Options.Create(options), store);

            // The rival never looks for a deadlock, so the publish is the one that finds it, and its victim.
            await using var rival = await dataSource.OpenConnectionAsync();
            await using var rivalWork = await rival.BeginTransactionAsync();
            await ExecuteAsync(rival, $"""SET LOCAL deadlock_timeout = '10min'; LOCK TABLE "{schema}"."{options.MessageTable}" IN ACCESS EXCLUSIVE MODE;""");

            Exception? failure;
            Task rivalUpdate;
            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await ExecuteAsync(dataSource, $"""UPDATE "{schema}".orders SET amount = 100 WHERE id = 1;""");
                rivalUpdate = OutsideTheScope(async () =>
                {
                    await ExecuteAsync(rival, $"""UPDATE "{schema}".orders SET amount = 1 WHERE id = 1;""");
                    await rivalWork.CommitAsync();
                });
                await EventuallyAsync(async () => await OutsideTheScope(() => CountAsync(
                    dataSource, $"SELECT count(*) FROM pg_stat_activity WHERE pid = {rival.ProcessID} AND wait_event_type = 'Lock';")) == 1L);

                failure = await Record.ExceptionAsync(() => transport.PublishAsync(Job()));
            }

            await rivalUpdate.WaitAsync(HangGuard);
            Assert.Equal(PostgresErrorCodes.DeadlockDetected, Assert.IsType<PostgresException>(failure).SqlState);
        });
    }

    // ---------------------------------------------------------------- a scope of the caller's thread

    /// <summary>
    /// Synchronous code publishes in a scope without async flow, and the first publish of the process creates
    /// the queue table first. By the time its INSERT runs, it runs on another thread, where no transaction is
    /// ambient. It must join the caller's all the same, on the caller's own connection: a second one could not
    /// commit with it. Red before: the job is there although the caller rolled back.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSqlPublish_ThatFirstCreatesItsTable_BelongsToTheCallersThreadBoundScope(bool commits)
    {
        await WithPostgreSqlAsync("thread", async (schema, dataSource, options) =>
        {
            await ExecuteAsync(dataSource, $"""CREATE SCHEMA "{schema}"; CREATE TABLE "{schema}".orders (id int PRIMARY KEY);""");
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(options));

            await Task.Run(() => InAScopeOfThisThread(
                commits,
                () => ExecuteAsync(dataSource, $"""INSERT INTO "{schema}".orders VALUES (1);"""),
                () => store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None)));

            var expected = commits ? 1L : 0L;
            Assert.Equal(expected, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}".orders;"""));
            Assert.Equal(expected, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}"."{options.MessageTable}";"""));
        });
    }

    /// <summary>The SQL Server half of <see cref="PostgreSqlPublish_ThatFirstCreatesItsTable_BelongsToTheCallersThreadBoundScope"/>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServerPublish_ThatFirstCreatesItsTable_BelongsToTheCallersThreadBoundScope(bool commits)
    {
        await WithSqlServerAsync("thread", async (schema, options, store) =>
        {
            await SqlServerExecuteAsync($"CREATE SCHEMA [{schema}];");
            await SqlServerExecuteAsync($"CREATE TABLE [{schema}].[orders] (id int NOT NULL PRIMARY KEY);");

            await Task.Run(() => InAScopeOfThisThread(
                commits,
                () => SqlServerExecuteAsync($"INSERT INTO [{schema}].[orders] VALUES (1);"),
                () => store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None)));

            var expected = commits ? 1 : 0;
            Assert.Equal(expected, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[orders];"));
            Assert.Equal(expected, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}];"));
        });
    }

    // ---------------------------------------------------------------- what a publish in a transaction holds up

    /// <summary>
    /// The publish's duplicate check locked the next key of the id index until the caller's transaction ended,
    /// and with it most of a queue that is nearly empty. Red before: the publishes of the others wait for the
    /// first scope until their patience ends.
    /// </summary>
    [Theory]
    [InlineData(System.Transactions.IsolationLevel.Serializable)]
    [InlineData(System.Transactions.IsolationLevel.ReadCommitted)]
    public async Task SqlServerPublish_NextToAnOpenScopeThatHasPublished_DoesNotWaitForIt(System.Transactions.IsolationLevel isolation)
    {
        await WithSqlServerAsync("gap", async (schema, options, store) =>
        {
            await PublishNextToAnOpenScopeAsync(store, options, isolation);

            Assert.Equal(4, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}];"));
        });
    }

    /// <summary>
    /// Guards the change above in a database with row versioning, which Azure SQL has unless told otherwise, and
    /// in a scope at SNAPSHOT, which needs it: the check then reads versions, and no isolation level refuses it.
    /// </summary>
    [Theory]
    [InlineData(System.Transactions.IsolationLevel.Serializable)]
    [InlineData(System.Transactions.IsolationLevel.ReadCommitted)]
    [InlineData(System.Transactions.IsolationLevel.Snapshot)]
    public async Task SqlServerPublish_InADatabaseWithRowVersioning_WorksInAnyScope(System.Transactions.IsolationLevel isolation)
    {
        var database = $"ar_versions_{Guid.NewGuid():N}";
        await SqlServerExecuteAsync($"CREATE DATABASE [{database}];");
        try
        {
            await SqlServerExecuteAsync($"ALTER DATABASE [{database}] SET ALLOW_SNAPSHOT_ISOLATION ON;");
            await SqlServerExecuteAsync($"ALTER DATABASE [{database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE;");
            var options = new SqlServerAsyncResponseTransportOptions
            {
                ConnectionString = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { InitialCatalog = database }.ConnectionString
            };
            using var store = new SqlServerTransportStore(Options.Create(options));

            await PublishNextToAnOpenScopeAsync(store, options, isolation);

            Assert.Equal(4, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{database}].[dbo].[{options.MessageTable}];"));
            // The sessions the scopes used are back in the pool, at their level.
            var delivery = await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromMinutes(5), CancellationToken.None);
            await delivery!.AckAsync();
            Assert.Equal(3, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{database}].[dbo].[{options.MessageTable}];"));
        }
        finally
        {
            await SqlServerExecuteAsync($"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];");
        }
    }

    /// <summary>
    /// The same key can be that of a job that is running: its renewals and its ACK waited for a stranger's
    /// commit. Its id sorts last here, so it is the next key of whatever is published. Red before: the renewal
    /// gives up.
    /// </summary>
    [Fact]
    public async Task SqlServerRenewalAndAck_NextToAnOpenScopeThatHasPublished_DoNotWaitForIt()
    {
        await WithSqlServerAsync("ack", async (schema, options, store) =>
        {
            await store.PublishAsync(Guid.Parse("FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF"), options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            var running = await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromMinutes(5), CancellationToken.None);
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None);

                using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
                {
                    using var patience = new CancellationTokenSource(Patience);
                    Assert.True(await running!.RenewAsync(patience.Token));
                    await running.AckAsync().AsTask().WaitAsync(Patience);
                }

                scope.Complete();
            }

            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}];"));
        });
    }

    /// <summary>
    /// Guards the change above. A publish whose reply was lost is sent again while its first attempt may still
    /// be running on the server: the second waits for the outcome and leaves one row either way.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServerPublish_WhoseFirstAttemptStillRuns_EndsWithOneRow(bool firstCommits)
    {
        await WithSqlServerAsync("twice", async (schema, options, store) =>
        {
            await store.EnsureCreatedAsync();
            var table = $"[{schema}].[{options.MessageTable}]";
            var id = Guid.NewGuid();
            await using var first = await OpenOutsideAsync();
            var firstSession = await ScalarAsync<int>(first, null, "SELECT CAST(@@SPID AS int);");
            await using var running = (SqlTransaction)await first.BeginTransactionAsync();
            await ScalarAsync<int>(first, running, $"INSERT INTO {table} (id, queue, payload_json) VALUES ('{id}', N'{options.WorkerQueue}', N'{EmptyJson}'); SELECT 1;");

            var second = store.PublishAsync(id, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            await EventuallyAsync(async () => await BlockedSqlServerRequestsAsync($"blocking_session_id = {firstSession}") == 1);
            if (firstCommits)
                await running.CommitAsync();
            else
                await running.RollbackAsync();

            await second.WaitAsync(HangGuard);
            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table} WHERE id = '{id}';"));
        });
    }

    /// <summary>Guards it too: attempts that all find the id free. The primary key lets one in, and every one of them reports success.</summary>
    [Fact]
    public async Task SqlServerPublish_OfOneIdFromManySidesAtOnce_EndsWithOneRow()
    {
        await WithSqlServerAsync("race", async (schema, options, store) =>
        {
            await store.EnsureCreatedAsync();
            const int rounds = 25;
            for (var round = 0; round < rounds; round++)
            {
                var id = Guid.NewGuid();
                await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => store.PublishAsync(id, options.WorkerQueue, EmptyJson, null, CancellationToken.None)));
            }

            Assert.Equal(rounds, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}];"));
        });
    }

    // ---------------------------------------------------------------- plans

    /// <summary>
    /// SQL Server compiles and keeps a plan for every parameter list it has not seen, and the lists named the
    /// length of each text. Red before: a plan per payload length, 200 of them with 22 MB.
    /// </summary>
    [Fact]
    public async Task SqlServerInserts_OfManyLengths_ShareTheirPlans()
    {
        await WithSqlServerAsync("plans", async (schema, options, store) =>
        {
            for (var length = 1; length <= 60; length++)
                await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, new string('x', length), null, CancellationToken.None);
            for (var length = 1; length <= 3; length++)
            {
                var delivery = await store.TryClaimAsync(options.WorkerQueue, options.LockTimeout, CancellationToken.None);
                Assert.True(await delivery!.DeadLetterAsync(new InvalidOperationException(new string('y', length)), true, CancellationToken.None));
            }

            var statements = new List<string>();
            await using var connection = await OpenOutsideAsync();
            await using var command = new SqlCommand(
                "SELECT t.text FROM sys.dm_exec_cached_plans p CROSS APPLY sys.dm_exec_sql_text(p.plan_handle) t " +
                $"WHERE (t.text LIKE N'%INSERT INTO [[]{schema}]%' OR t.text LIKE N'%UPDATE [[]{schema}]%SET queue =%') AND t.text NOT LIKE N'%dm_exec_cached_plans%';",
                connection);
            await using (var reader = await command.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                    statements.Add(reader.GetString(0));
            }

            Assert.NotEmpty(statements);
            Assert.DoesNotContain(statements, static text => Regex.IsMatch(text, @"@(payload_json|headers_json|dead_letter_reason) nvarchar\(\d"));
            // One for the publish and one for the burial.
            Assert.Equal(2, statements.Distinct(StringComparer.Ordinal).Count());
        });
    }

    // ---------------------------------------------------------------- a schema of the operator's

    /// <summary>
    /// The script in docs/postgresql.md and the rights it names are all the transport needs, whether
    /// or not it may create its own schema: with nothing missing there is nothing to create. Red before: the page
    /// had no script, and with the default options "permission denied for database".
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_ARoleWithDataRightsOnly_RunsOnTheDocumentedTable(bool autoCreateSchema)
    {
        await WithPostgreSqlAsync("rights", async (schema, owner, options) =>
        {
            var role = $"{schema}_role";
            const string password = "data-rights-only";
            await ExecuteAsync(owner, $"""CREATE SCHEMA "{schema}";""");
            await ExecuteAsync(owner, DocumentedPostgreSqlQueueTable().Replace("public.", $"\"{schema}\".", StringComparison.Ordinal));
            await ExecuteAsync(owner, $"""
                CREATE ROLE "{role}" LOGIN PASSWORD '{password}';
                GRANT USAGE ON SCHEMA "{schema}" TO "{role}";
                GRANT SELECT, INSERT, UPDATE, DELETE ON "{schema}"."{options.MessageTable}" TO "{role}";
                """);
            try
            {
                options.AutoCreateSchema = autoCreateSchema;
                await using var asRole = NpgsqlDataSource.Create(
                    new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Username = role, Password = password }.ConnectionString);
                using var store = new PostgreSqlTransportStore(asRole, Options.Create(options));
                using var stop = new CancellationTokenSource();
                var listening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var woken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var listen = store.ExecuteListenAsync(
                    () =>
                    {
                        woken.TrySetResult();
                        return Task.CompletedTask;
                    },
                    stop.Token,
                    options.WorkerQueue,
                    () => listening.TrySetResult());
                await await Task.WhenAny(listen, listening.Task).WaitAsync(HangGuard);

                var job = Guid.NewGuid();
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                await woken.Task.WaitAsync(HangGuard);
                var delivery = await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromMinutes(5), CancellationToken.None);
                Assert.Equal(job, delivery?.Id);
                Assert.True(await delivery!.RenewAsync(CancellationToken.None));
                await delivery.AckAsync();
                Assert.Null(await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromMinutes(5), CancellationToken.None));

                await stop.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => listen.WaitAsync(HangGuard));
            }
            finally
            {
                await ExecuteAsync(owner, $"""DROP OWNED BY "{role}"; DROP ROLE "{role}";""");
            }
        });
    }

    // ---------------------------------------------------------------- PostgreSQL on a silent connection

    /// <summary>
    /// The ACK of a finished job on a connection that goes silent. It waited for the command timeout, 30 s, and by
    /// then its lease was over and the job ran again. Now it is given up after a quarter of the lease and sent on
    /// another connection. Red before: the ACK takes half a minute.
    /// </summary>
    [Fact]
    public async Task PostgreSqlAck_OnAConnectionThatGoesSilent_IsSentAgain()
    {
        await WithPostgreSqlAsync("ack", async (schema, direct, options) =>
        {
            var address = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
            await using var proxy = new FaultProxy(address.Host!, address.Port);
            (address.Host, address.Port, address.SslMode) = (proxy.Host, proxy.Port, SslMode.Disable);
            await using var dataSource = NpgsqlDataSource.Create(address.ConnectionString);
            options.LockTimeout = TimeSpan.FromSeconds(20);
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(options));
            var runs = 0;
            await using var dispatcher = new PostgreSqlMessageDispatcher(
                (_, _) =>
                {
                    Interlocked.Increment(ref runs);
                    return Task.CompletedTask;
                },
                options,
                options.WorkerSubscriber,
                NullLogger.Instance,
                PostgreSqlSubscriberRole.Worker);
            await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            var delivery = await store.TryClaimAsync(options.WorkerQueue, options.LockTimeout, CancellationToken.None);

            proxy.FreezeNext("DELETE FROM");
            await dispatcher.HandleAsync(delivery!, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(15));

            Assert.False(proxy.FreezePending);
            Assert.Equal(1, runs);
            Assert.Equal(0L, await CountAsync(direct, $"""SELECT count(*) FROM "{schema}"."{options.MessageTable}";"""));
        });
    }

    // ---------------------------------------------------------------- MongoDB on a silent connection

    /// <summary>
    /// The first attempt of a publish gets lost on the way and is given up. The second one brings the job, which is
    /// run and acknowledged, and then the first arrives after all: TCP delivers what was sent before the connection
    /// was closed once the network is back. It must not bring the finished job back. Both ran in one session, whose
    /// writes the driver numbers, and the server refuses a number lower than one it has begun. What arrives late
    /// here is the very command of the first attempt. Red before: each attempt in a session of its own.
    /// </summary>
    [Fact]
    public async Task MongoDbPublish_WhoseFirstAttemptArrivesLate_DoesNotBringTheFinishedJobBack()
    {
        var attempts = new ConcurrentQueue<BsonDocument>();
        await WithProxiedMongoDbAsync(
            "late",
            async (proxy, store, options) =>
            {
                var limits = new HeldTimers();
                store.Clock = limits;
                var transport = new MongoDbWorkerTransport(Options.Create(options), store);

                proxy.FreezeNext("findAndModify");
                var publish = transport.PublishAsync(Job());
                await EventuallyAsync(() => Task.FromResult(!proxy.FreezePending && limits.Count > 0));
                limits.RunOut();
                await publish.WaitAsync(HangGuard);
                store.Clock = TimeProvider.System;
                var delivery = await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromMinutes(5), CancellationToken.None);
                await delivery!.AckAsync();

                Assert.Equal(2, attempts.Count);
                var late = new BsonDocument(attempts.First().Where(static element => element.Name is not ("$db" or "$clusterTime")));
                using var direct = new MongoClient(fixture.MongoDbConnectionString);
                var database = direct.GetDatabase(options.DatabaseName);
                var refusal = await Assert.ThrowsAsync<MongoCommandException>(() => database.RunCommandAsync<BsonDocument>(late));

                Assert.Equal("TransactionTooOld", refusal.CodeName);
                Assert.Equal(0L, await database.GetCollection<BsonDocument>(options.MessageCollection).CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
            },
            cluster => cluster.Subscribe<CommandStartedEvent>(started =>
            {
                // The writes to the queue; the claim of the collection is an upsert elsewhere. Copied, since the
                // event's document ends with the event.
                if (started.CommandName == "findAndModify"
                    && started.Command["findAndModify"] == new MongoDbAsyncResponseTransportOptions().MessageCollection
                    && started.Command.Contains("upsert"))
                {
                    attempts.Enqueue(BsonSerializer.Deserialize<BsonDocument>(started.Command.ToBson()));
                }
            }));
    }

    /// <summary>
    /// The connection of a claim goes silent, as one does that a firewall forgot: the command never arrives, and
    /// nothing comes back. The claim is given up soon after its lease would have ended, on a connection that is not
    /// used again, and the next claim takes the job. Red before: the claim waits for the operating system to
    /// give up, about 15 minutes on Linux.
    /// </summary>
    [Fact]
    public async Task MongoDbClaim_OnAConnectionThatGoesSilent_IsGivenUp_AndTheNextOneTakesTheJob()
    {
        var lease = TimeSpan.FromSeconds(6);
        await WithProxiedMongoDbAsync("claim", async (proxy, store, options) =>
        {
            var job = Guid.NewGuid();
            await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);

            proxy.FreezeNext("findAndModify");
            var failure = await Assert.ThrowsAsync<TimeoutException>(
                () => store.TryClaimAsync(options.WorkerQueue, lease, CancellationToken.None).WaitAsync(HangGuard));

            Assert.False(proxy.FreezePending);
            Assert.Contains("did not finish within 11s", failure.Message, StringComparison.Ordinal);
            var delivery = await store.TryClaimAsync(options.WorkerQueue, lease, CancellationToken.None).WaitAsync(HangGuard);
            Assert.Equal(job, delivery?.Id);
            Assert.Equal(1, delivery!.Attempt);
        });
    }

    /// <summary>
    /// The same for the ACK of a finished job. It is sent again within the lease, on another connection, so the
    /// job does not run twice. Red before: the ACK waits, the lease lapses, and the job comes back.
    /// </summary>
    [Fact]
    public async Task MongoDbAck_OnAConnectionThatGoesSilent_IsSentAgain()
    {
        await WithProxiedMongoDbAsync("ack", async (proxy, store, options) =>
        {
            options.LockTimeout = TimeSpan.FromSeconds(20);
            var runs = 0;
            await using var dispatcher = new MongoDbMessageDispatcher(
                (_, _) =>
                {
                    Interlocked.Increment(ref runs);
                    return Task.CompletedTask;
                },
                options,
                options.WorkerSubscriber,
                NullLogger.Instance,
                MongoDbSubscriberRole.Worker);
            await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            var delivery = await store.TryClaimAsync(options.WorkerQueue, options.LockTimeout, CancellationToken.None);

            proxy.FreezeNext("delete");
            await dispatcher.HandleAsync(delivery!, CancellationToken.None).WaitAsync(HangGuard);

            Assert.False(proxy.FreezePending);
            Assert.Equal(1, runs);
            // Asked of the server itself, not through the proxy.
            using var direct = new MongoClient(fixture.MongoDbConnectionString);
            var messages = direct.GetDatabase(options.DatabaseName).GetCollection<BsonDocument>(options.MessageCollection);
            Assert.Equal(0L, await messages.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        });
    }

    /// <summary>
    /// A change stream on which nothing happens is answered about once a second and stays open past its limit; one
    /// whose connection goes silent ends, so that the subscriber can open the next. Red before: it never ends.
    /// </summary>
    [Fact]
    public async Task MongoDbWatch_StaysOpenWhileQuiet_AndEndsWhenItsConnectionGoesSilent()
    {
        await WithProxiedMongoDbAsync("watch", async (proxy, store, options) =>
        {
            var watching = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watch = store.WatchQueueAsync(options.WorkerQueue, static () => Task.CompletedTask, CancellationToken.None, () => watching.TrySetResult());
            await await Task.WhenAny(watch, watching.Task).WaitAsync(HangGuard);

            Assert.NotSame(watch, await Task.WhenAny(watch, Task.Delay(TimeSpan.FromSeconds(12))));

            proxy.FreezeNext("getMore");
            var failure = await Assert.ThrowsAsync<TimeoutException>(() => watch.WaitAsync(HangGuard));
            Assert.False(proxy.FreezePending);
            Assert.Contains("did not finish within 10s", failure.Message, StringComparison.Ordinal);
        });
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>A clock whose timers run out when the test says so, and not before.</summary>
    private sealed class HeldTimers : TimeProvider
    {
        private readonly ConcurrentQueue<Action> _timers = new();

        public int Count => _timers.Count;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            _timers.Enqueue(() => callback(state));
            return new Mute();
        }

        // Only those there are: the next attempt brings its own, which must hold.
        public void RunOut()
        {
            for (var left = _timers.Count; left > 0 && _timers.TryDequeue(out var timer); left--)
                timer();
        }

        private sealed class Mute : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private static WorkerJobEnvelope Job() => new()
    {
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "IOrders", MethodName = "Ship", Params = [] }
    };

    /// <summary>The caller's write and its publish, the way synchronous code does it: one thread that waits for each.</summary>
    private static void InAScopeOfThisThread(bool commits, params Func<Task>[] steps)
    {
        using var scope = new TransactionScope();
        foreach (var step in steps)
            step().GetAwaiter().GetResult();
        if (commits)
            scope.Complete();
    }

    /// <summary>
    /// Two publishes in a scope and, while it is open, one without a transaction and one in a scope of its own.
    /// The last two give up when they have to wait.
    /// </summary>
    private static async Task PublishNextToAnOpenScopeAsync(
        SqlServerTransportStore store,
        SqlServerAsyncResponseTransportOptions options,
        System.Transactions.IsolationLevel isolation)
    {
        await store.EnsureCreatedAsync();
        var transaction = new System.Transactions.TransactionOptions { IsolationLevel = isolation };
        using var scope = new TransactionScope(TransactionScopeOption.Required, transaction, TransactionScopeAsyncFlowOption.Enabled);
        await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None);
        await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None, delay: TimeSpan.FromMinutes(1));

        using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
        {
            using var patience = new CancellationTokenSource(Patience);
            await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, patience.Token);
        }

        using (var other = new TransactionScope(TransactionScopeOption.RequiresNew, transaction, TransactionScopeAsyncFlowOption.Enabled))
        {
            using var patience = new CancellationTokenSource(Patience);
            await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, patience.Token);
            other.Complete();
        }

        scope.Complete();
    }

    /// <summary>Runs somebody else's work beside the caller's scope, which must not flow into it.</summary>
    private static async Task OutsideTheScope(Func<Task> work)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await work();
        scope.Complete();
    }

    private static async Task<T> OutsideTheScope<T>(Func<Task<T>> work)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        var result = await work();
        scope.Complete();
        return result;
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!await condition())
            await Task.Delay(50, hangGuard.Token);
    }

    /// <summary>The SQL block of docs/postgresql.md that creates the transport's table.</summary>
    private static string DocumentedPostgreSqlQueueTable()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        Assert.NotNull(directory);

        var page = File.ReadAllText(Path.Combine(directory.FullName, "docs", "postgresql.md"));
        return Assert.Single(
            Regex.Matches(page, "```sql(.*?)```", RegexOptions.Singleline).Select(static match => match.Groups[1].Value),
            static script => script.Contains("CREATE TABLE public.asyncresponse_transport_messages ", StringComparison.Ordinal));
    }

    private async Task WithPostgreSqlAsync(string prefix, Func<string, NpgsqlDataSource, PostgreSqlAsyncResponseTransportOptions, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        try
        {
            await body(schema, dataSource, new PostgreSqlAsyncResponseTransportOptions { SchemaName = schema, NotificationChannel = $"{schema}_transport" });
        }
        finally
        {
            await ExecuteAsync(dataSource, $"""DROP SCHEMA IF EXISTS "{schema}" CASCADE;""");
        }
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await ExecuteAsync(connection, sql);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> CountAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToInt64(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private async Task WithSqlServerAsync(string prefix, Func<string, SqlServerAsyncResponseTransportOptions, SqlServerTransportStore, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        var options = new SqlServerAsyncResponseTransportOptions { ConnectionString = fixture.SqlServerConnectionString, SchemaName = schema };
        using var store = new SqlServerTransportStore(Options.Create(options));
        try
        {
            await body(schema, options, store);
        }
        finally
        {
            await SqlServerExecuteAsync($"DROP TABLE IF EXISTS [{schema}].[orders]; DROP TABLE IF EXISTS [{schema}].[{options.MessageTable}]; DROP SCHEMA IF EXISTS [{schema}];");
        }
    }

    // The store's own connection string: inside a scope both get the one enlisted connection.
    private async Task SqlServerExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<int> SqlServerScalarAsync(string sql)
    {
        await using var connection = await OpenOutsideAsync();
        return await ScalarAsync<int>(connection, null, sql);
    }

    /// <summary>A session of its own that joins no transaction.</summary>
    private async Task<SqlConnection> OpenOutsideAsync()
    {
        var connection = new SqlConnection(new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { Enlist = false, Pooling = false }.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task<T> ScalarAsync<T>(SqlConnection connection, SqlTransaction? transaction, string sql)
    {
        await using var command = new SqlCommand(sql, connection, transaction);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    private Task<int> BlockedSqlServerRequestsAsync(string which)
        => SqlServerScalarAsync($"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND {which};");

    private async Task WithProxiedMongoDbAsync(
        string prefix,
        Func<FaultProxy, MongoDbTransportStore, MongoDbAsyncResponseTransportOptions, Task> body,
        Action<ClusterBuilder>? configure = null)
    {
        var name = $"ar_{prefix}_{Guid.NewGuid():N}"[..30];
        var url = new MongoUrlBuilder(fixture.MongoDbConnectionString);
        await using var proxy = new FaultProxy(url.Server.Host, url.Server.Port);
        url.Server = new MongoServerAddress(proxy.Host, proxy.Port);
        url.DirectConnection = true;
        var settings = MongoClientSettings.FromUrl(url.ToMongoUrl());
        settings.ClusterConfigurator = cluster => configure?.Invoke(cluster);
        using var client = new MongoClient(settings);
        var options = new MongoDbAsyncResponseTransportOptions { DatabaseName = name };
        using var store = new MongoDbTransportStore(client.GetDatabase(name), Options.Create(options));
        try
        {
            await store.EnsureCreatedAsync();
            await body(proxy, store, options);
        }
        finally
        {
            using var direct = new MongoClient(fixture.MongoDbConnectionString);
            await direct.DropDatabaseAsync(name);
        }
    }
}
