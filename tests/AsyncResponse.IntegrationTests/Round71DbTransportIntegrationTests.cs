using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Driver;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Transactions;
using Xunit;
using DelegateIngress = AsyncResponse.IntegrationTests.Round70DbTransportIntegrationTests.DelegateIngress;
using TestQueue = AsyncResponse.IntegrationTests.Round70DbTransportIntegrationTests.TestQueue;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The database transports against real servers: messages that a process cannot take in, a claim that is not one's own any more,
/// what a first use needs, and how the queue does beside a long transaction, on a silent connection and after an outage.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71DbTransportIntegrationTests(DataBatchFixture fixture)
{
    private const string PostgreSql = "postgresql";
    private const string SqlServer = "sqlserver";
    private const string MongoDb = "mongodb";
    private const string Id = "order-1";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(5);

    // ---------------------------------------------------------------- messages a process cannot take in

    /// <summary>
    /// The claim says how large a message is, and brings it only when it is wanted. One that is too large is acknowledged by its
    /// id alone, one that has used up its attempts becomes a dead letter where it lies, with its payload and under its id. On code
    /// that brings whatever it finds, the claim has the payload.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task WhatIsNotWanted_StaysInTheDatabase(string provider)
    {
        const int limit = 1_000;
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();

        // Three bytes a character in UTF-8, and still within the limit.
        await InsertAsync(queue, new string('€', limit));
        var allowed = (await ClaimAsync(queue, provider, maxAttempts: 3, maxChars: limit))!;
        Assert.Equal((limit, false), (allowed.Payload.Length, allowed.IsTooLarge));
        await allowed.AckAsync();

        await InsertAsync(queue, new string('x', 50_000));
        var tooLarge = (await ClaimAsync(queue, provider, maxAttempts: 3, maxChars: limit))!;
        Assert.Equal(("", true, Id), (tooLarge.Payload, tooLarge.IsTooLarge, tooLarge.Headers["AR-Correlation-Id"]));
        await tooLarge.AckAsync();
        Assert.Equal(0, await queue.CountAsync("worker"));

        await InsertAsync(queue, "short", headers: $$"""{"AR-Correlation-Id":"{{Id}}","note":"{{new string('x', 50_000)}}"}""");
        var largeHeaders = (await ClaimAsync(queue, provider, maxAttempts: 3, maxChars: limit))!;
        Assert.Equal(("", true, 0), (largeHeaders.Payload, largeHeaders.IsTooLarge, largeHeaders.Headers.Count));
        Assert.True(await largeHeaders.DeadLetterAsync(new InvalidOperationException("nobody could be told"), true, CancellationToken.None));

        await InsertAsync(queue, "worn out", attempts: 3);
        var wornOut = (await ClaimAsync(queue, provider, maxAttempts: 3, maxChars: limit))!;
        Assert.Equal(("", false, 4), (wornOut.Payload, wornOut.IsTooLarge, wornOut.Attempt));
        Assert.True(await wornOut.DeadLetterAsync(new InvalidOperationException("too many attempts"), true, CancellationToken.None));

        Assert.Equal(2, await queue.CountAsync("deadletter"));
        Assert.Equal("worn out", await queue.ScalarAsync<string>($"SELECT payload_json FROM {queue.Table} WHERE id = '{wornOut.Id}' AND queue = 'deadletter';"));
        Assert.Contains("too many attempts", await queue.ScalarAsync<string>($"SELECT dead_letter_reason FROM {queue.Table} WHERE id = '{wornOut.Id}';"), StringComparison.Ordinal);
        var kept = await queue.ScalarAsync<string>($"SELECT headers_json FROM {queue.Table} WHERE id = '{wornOut.Id}';");
        Assert.Contains(Id, kept, StringComparison.Ordinal);
        Assert.Contains("AR-DeadLetter-Reason", kept, StringComparison.Ordinal);

        // Headers that were never read are not kept: the coordinates and the reason take their place.
        Assert.DoesNotContain("note", await queue.ScalarAsync<string>($"SELECT headers_json FROM {queue.Table} WHERE id = '{largeHeaders.Id}';"), StringComparison.Ordinal);
    }

    /// <summary>A message of the largest size that is allowed is read in a moment. On code that asks SqlClient for the text at once it takes most of a minute.</summary>
    [Fact]
    public async Task SqlServer_AMessageOfTheLargestSize_IsReadAsAStream()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        var store = queue.SqlServerStore();
        await store.EnsureCreatedAsync();
        var payload = string.Create(8 * 1024 * 1024, 0, static (text, _) =>
        {
            for (var at = 0; at < text.Length; at++)
                text[at] = (char)('a' + (at % 26));
        });
        await store.PublishAsync(Guid.NewGuid(), "worker", payload, null, CancellationToken.None);

        var claimed = await store.TryClaimAsync("worker", Lease, CancellationToken.None).WaitAsync(HangGuard);

        Assert.True(claimed!.Payload == payload);
    }

    /// <summary>
    /// A byte that the database's encoding does not define cannot be sent to a client that speaks UTF-8, and PostgreSQL takes the
    /// whole claim back for it. The row is buried where it lies, and the next one is run. On code that only repeats the claim the
    /// queue stands still.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARowThatTheServerCannotSend_IsBuried()
    {
        await WithDatabaseAsync("WIN1252", async dataSource =>
        {
            var options = new PostgreSqlAsyncResponseTransportOptions();
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(options));
            await store.EnsureCreatedAsync();
            await ExecuteAsync(dataSource, $"INSERT INTO {store.MessageTable} (id, queue, payload_json) VALUES (gen_random_uuid(), 'worker', convert_from('\\x81'::bytea, 'WIN1252'));");
            await store.PublishAsync(Guid.NewGuid(), "worker", "good", null, CancellationToken.None);

            var claimed = await store.TryClaimAsync("worker", Lease, CancellationToken.None).WaitAsync(HangGuard);

            Assert.Equal("good", claimed?.Payload);
            await using var count = dataSource.CreateCommand($"SELECT count(*) FROM {store.MessageTable} WHERE queue = 'deadletter' AND dead_letter_reason LIKE '%22P05%';");
            Assert.Equal(1L, await count.ExecuteScalarAsync());
        });
    }

    /// <summary>A database that checks no text at all is refused at the first use.</summary>
    [Fact]
    public async Task PostgreSql_ASqlAsciiDatabase_IsRefused()
    {
        await WithDatabaseAsync("SQL_ASCII", async dataSource =>
        {
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(new PostgreSqlAsyncResponseTransportOptions()));

            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));

            Assert.Contains("SQL_ASCII", refused.Message, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// Documents that the driver cannot decode, that have no payload, that are nested more deeply than the driver writes, whose
    /// dead letter does not fit into a document, or that have no room for the fields of a claim. Each ends as a dead letter, and
    /// the good one behind them is run at once. On code that lets the driver decode the claim, fourteen of the first kind are enough
    /// to stop the queue for good.
    /// </summary>
    [Fact]
    public async Task MongoDb_DocumentsThatCannotBeTakenIn_DoNotStopTheQueue()
    {
        const int cut = 14;
        await using var queue = new TestQueue(MongoDb, fixture);
        await queue.CreateAsync();
        var collection = queue.Collection.Database.GetCollection<RawBsonDocument>(queue.Collection.CollectionNamespace.CollectionName);
        for (var document = 0; document < cut; document++)
            await collection.InsertOneAsync(Cut(Document("a text that was cut @ here")));
        var cutId = Document("{}");
        cutId["_id"] = "id @";
        await collection.InsertOneAsync(Cut(cutId));
        await collection.InsertOneAsync(Raw(Document(BsonNull.Value)));
        await collection.InsertOneAsync(Raw(Document(new BsonDocument("data", new BsonBinaryData(new byte[12_600_000])))));
        await collection.InsertOneAsync(Raw(Document(Nested(150))));
        var full = Document("");
        full["payload"] = new string('x', (16 * 1024 * 1024) - full.ToBson().Length);
        await collection.InsertOneAsync(Raw(full));
        await queue.InsertAsync("good", attempts: 0);

        var log = new Lines();
        var ran = new ConcurrentQueue<string>();
        var worker = queue.CreateWorker(
            new DelegateIngress(job =>
            {
                ran.Enqueue(job);
                return Task.CompletedTask;
            }),
            log);
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(async () => await queue.CountAsync("worker") == 0);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.Equal(["good"], ran);
        Assert.Equal(cut + 5, await queue.CountAsync("deadletter"));
        Assert.DoesNotContain(log.All, static line => line.Contains("subscriber failed", StringComparison.Ordinal));
        var letters = await queue.Collection.Find(new BsonDocument("queue", "deadletter")).Project(new BsonDocument { ["payload"] = 1, ["headers"] = 1, ["dead_letter_reason"] = 1 }).ToListAsync();
        Assert.All(letters, static letter => Assert.Contains("AR-DeadLetter-Source-Id", letter["headers"].ToJson(), StringComparison.Ordinal));
        Assert.Contains(letters, static letter => letter["payload"].AsString.Contains('\uFFFD'));
        Assert.Contains(letters, static letter => letter["payload"].AsString == "" && letter["dead_letter_reason"].AsString.Contains("did not fit", StringComparison.Ordinal));
        Assert.Contains(letters, static letter => letter["dead_letter_reason"].AsString.Contains("no room", StringComparison.Ordinal));

        static RawBsonDocument Raw(BsonDocument document) => new(document.ToBson(writerSettings: new BsonBinaryWriterSettings { MaxSerializationDepth = 1_000 }));

        // The first byte of a two-byte character, and nothing after it.
        static RawBsonDocument Cut(BsonDocument document)
        {
            var bytes = document.ToBson();
            for (var at = 0; at < bytes.Length; at++)
            {
                if (bytes[at] == '@')
                    bytes[at] = 0xC3;
            }

            return new RawBsonDocument(bytes);
        }

        static BsonDocument Nested(int levels)
        {
            var document = new BsonDocument("level", levels);
            for (var level = levels - 1; level > 0; level--)
                document = new BsonDocument("level", document);
            return document;
        }
    }

    // ---------------------------------------------------------------- a claim that is not one's own any more

    /// <summary>
    /// A peer has taken the message meanwhile. Its former holder can neither delete it, nor release it, nor keep it, nor bury it.
    /// On code without the lock's id in the statement each of them changes the row in the peer's hands.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task AClaimThatAPeerHasTakenOver_ChangesNothing(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        await queue.InsertAsync("job", attempts: 0);
        var stale = (await ClaimAsync(queue, provider, lease: TimeSpan.FromSeconds(1)))!;
        Claim? current = null;
        await EventuallyAsync(async () => (current = await ClaimAsync(queue, provider)) is not null);
        var before = await RowAsync(queue, provider);

        await stale.AckAsync();
        Assert.Equal(before, await RowAsync(queue, provider));
        await stale.NakAsync(TimeSpan.Zero);
        Assert.Equal(before, await RowAsync(queue, provider));
        Assert.False(await stale.RenewAsync(CancellationToken.None));
        Assert.Equal(before, await RowAsync(queue, provider));
        Assert.False(await stale.DeadLetterAsync(new InvalidOperationException("stale"), true, CancellationToken.None));
        Assert.Equal(before, await RowAsync(queue, provider));
        Assert.Equal(0, await queue.CountAsync("deadletter"));

        Assert.True(await current!.RenewAsync(CancellationToken.None));
        await current.AckAsync();
        Assert.Equal(0, await queue.CountAsync("worker"));
    }

    // ---------------------------------------------------------------- the first use

    /// <summary>
    /// A role that may create in its own schema, and nothing else. On code that always sends CREATE SCHEMA every operation fails with
    /// "permission denied for database".
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARoleThatMayCreateInItsSchemaOnly_CreatesItsTable()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        var role = queue.LoginName("own");
        await queue.ExecuteAsync($"""
            CREATE SCHEMA "{queue.Name}";
            CREATE ROLE "{role}" LOGIN PASSWORD 'For-1-test-only';
            GRANT USAGE, CREATE ON SCHEMA "{queue.Name}" TO "{role}";
            """);
        await using var dataSource = NpgsqlDataSource.Create(queue.As(role));
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));

        await store.PublishAsync(Guid.NewGuid(), "worker", "job", null, CancellationToken.None);

        Assert.Equal("job", (await store.TryClaimAsync("worker", Lease, CancellationToken.None))?.Payload);
    }

    /// <summary>
    /// One host stands still in the middle of its start, with the lock that every DDL step on the schema takes. Hosts that find
    /// everything in place start all the same. On code that takes the lock first they wait for a minute and fail.
    /// </summary>
    [Fact]
    public async Task SqlServer_WithACompleteTable_StartsBesideAHostThatHoldsTheDdlLock()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        await queue.CreateAsync();
        await using var holder = new SqlConnection(new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { Pooling = false }.ConnectionString);
        await holder.OpenAsync();
        await using var hold = new SqlCommand(
            $"BEGIN TRANSACTION; EXEC sp_getapplock @Resource = N'asyncresponse:ddl:{queue.Name}', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 0;", holder);
        await hold.ExecuteNonQueryAsync();

        await queue.SqlServerStore().EnsureCreatedAsync().WaitAsync(HangGuard);
    }

    /// <summary>
    /// SQL Server refuses the claim on a table with an UPDATE trigger. The first use says so, by the trigger's name. On code
    /// that does not look, publishes work and nothing is ever run.
    /// </summary>
    [Fact]
    public async Task SqlServer_ATriggerThatStopsTheClaims_IsRefusedAtTheFirstUse()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync($"CREATE TRIGGER [{queue.Name}].audit_insert ON {queue.Table} AFTER INSERT AS SET NOCOUNT ON;");
        await queue.SqlServerStore().EnsureCreatedAsync();
        await queue.ExecuteAsync($"CREATE TRIGGER [{queue.Name}].audit_update ON {queue.Table} AFTER UPDATE AS SET NOCOUNT ON;");

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => queue.SqlServerStore().EnsureCreatedAsync());

        Assert.Contains("audit_update", refused.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- what the claims cost

    /// <summary>
    /// 200,000 finished jobs that a long transaction keeps in the table and its indexes. While no more come, the subscriber looks from the front
    /// after 1, 2, 4, 8 and 16 seconds, so twice in the twelve that are measured. On code that begins at the front each time, or that joins the row
    /// it has found to a table that the statistics call empty, every poll reads all of them.
    /// </summary>
    [Fact]
    public async Task PostgreSql_BesideALongTransaction_AnIdlePollDoesNotReadAllFinishedJobs()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync($"ALTER TABLE {queue.Table} SET (autovacuum_enabled = false);");
        await using var old = new NpgsqlConnection(fixture.PostgreSqlConnectionString);
        await old.OpenAsync();
        await using (var begin = new NpgsqlCommand("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class;", old))
            await begin.ExecuteNonQueryAsync();

        // The inserts read many pages as well, and the server hears of that when their session ends. ANALYZE is what autovacuum does.
        await using (var loader = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Pooling = false }.ConnectionString))
        {
            await ExecuteAsync(loader, $$"""
                INSERT INTO {{queue.Table}} (id, queue, payload_json, available_at)
                SELECT gen_random_uuid(), 'worker', '{}', clock_timestamp() - interval '1 hour' + job * interval '15 ms' FROM generate_series(1, 200000) AS job;
                DELETE FROM {{queue.Table}};
                """);
            await ExecuteAsync(loader, $"ANALYZE {queue.Table};");
        }

        queue.PostgreSqlOptions.WorkerSubscriber.EmptyPollDelay = TimeSpan.FromMilliseconds(50);
        await queue.InsertAsync("job", attempts: 0);
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = queue.CreateWorker(new DelegateIngress(_ =>
        {
            ran.TrySetResult();
            return Task.CompletedTask;
        }));
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await ran.Task.WaitAsync(HangGuard);
            await Task.Delay(TimeSpan.FromSeconds(5));
            var before = await StatisticsAsync();
            await Task.Delay(TimeSpan.FromSeconds(12)); // sessions report what they have read about once a second
            var after = await StatisticsAsync();

            var (scans, looks) = (after.Scans - before.Scans, (after.Read - before.Read) / (double)after.Pages);
            Assert.True(scans > 20, $"The subscriber has polled {scans} times.");
            Assert.True(looks < 4, $"The rows of the finished jobs were read {looks:0.0} times in {scans} scans.");
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        // How often an index was used, what was read of the table and all of its indexes, and how many pages the table and the claim index have.
        async Task<(long Scans, long Read, long Pages)> StatisticsAsync()
        {
            var statistics = (await queue.ScalarAsync<string>($"""
                SELECT concat(uses.idx_scan, '|', heap_blks_hit + heap_blks_read + idx_blks_hit + idx_blks_read, '|', (pg_relation_size(ready.relid) + pg_relation_size(ready.indexrelid)) / 8192)
                FROM pg_stat_user_indexes AS ready JOIN pg_statio_user_tables AS jobs ON jobs.relid = ready.relid JOIN pg_stat_user_tables AS uses ON uses.relid = ready.relid
                WHERE ready.schemaname = '{queue.Name}' AND ready.indexrelname = '{queue.PostgreSqlOptions.MessageTable}_ready_idx';
                """)).Split('|').Select(static number => long.Parse(number, CultureInfo.InvariantCulture)).ToArray();
            return (statistics[0], statistics[1], statistics[2]);
        }
    }

    /// <summary>
    /// The same on SQL Server, in a database that keeps row versions, as Azure SQL does. There the claims also need the hint that makes them seek:
    /// the table has few rows and many pages, and the server would rather read and sort all of it. On code without the hint every poll does that.
    /// </summary>
    [Fact]
    public async Task SqlServer_BesideALongTransaction_AnIdlePollDoesNotReadAllFinishedJobs()
    {
        var name = $"ar_versions_{Guid.NewGuid():N}";
        var address = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { InitialCatalog = name }.ConnectionString;
        await ExecuteAsync(fixture.SqlServerConnectionString, $"CREATE DATABASE [{name}];");
        try
        {
            await ExecuteAsync(fixture.SqlServerConnectionString, $"ALTER DATABASE [{name}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [{name}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE;");

            // A name of its own, by which the server's statistics are found.
            var options = new SqlServerAsyncResponseTransportOptions { ConnectionString = address, MessageTable = name };
            using var store = new SqlServerTransportStore(Options.Create(options));
            await store.EnsureCreatedAsync();
            await using var old = new SqlConnection(new SqlConnectionStringBuilder(address) { Pooling = false }.ConnectionString);
            await old.OpenAsync();
            await using (var begin = new SqlCommand($"SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION; SELECT COUNT(*) FROM [{name}];", old))
                await begin.ExecuteNonQueryAsync();
            await ExecuteAsync(address, $"""
                INSERT INTO [{name}] (id, queue, payload_json, available_at)
                SELECT TOP (200000) NEWID(), N'worker', N'x', DATEADD(ms, 15 * CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS int), DATEADD(hour, -1, SYSUTCDATETIME()))
                FROM sys.all_columns AS one CROSS JOIN sys.all_columns AS other;
                DELETE FROM [{name}];
                """);
            await store.PublishAsync(Guid.NewGuid(), "worker", "job", null, CancellationToken.None);
            var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var worker = new SqlServerWorkerSubscriber(
                Options.Create(options),
                store,
                new DelegateIngress(_ =>
                {
                    ran.TrySetResult();
                    return Task.CompletedTask;
                }),
                Microsoft.Extensions.Logging.Abstractions.NullLogger<SqlServerWorkerSubscriber>.Instance);
            await worker.StartAsync(CancellationToken.None);
            try
            {
                await ran.Task.WaitAsync(HangGuard);
                await Task.Delay(TimeSpan.FromSeconds(5));
                var before = await StatisticsAsync();
                await Task.Delay(TimeSpan.FromSeconds(12));
                var after = await StatisticsAsync();

                var (claims, looks) = (after.Claims - before.Claims, (after.Reads - before.Reads) / (double)after.Pages);
                Assert.True(claims > 20, $"The subscriber has polled {claims} times.");
                Assert.True(looks < 4, $"The entries of the finished jobs were read {looks:0.0} times in {claims} polls.");
            }
            finally
            {
                await worker.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await ExecuteAsync(fixture.SqlServerConnectionString, $"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}];");
        }

        async Task<(long Claims, long Reads, long Pages)> StatisticsAsync()
        {
            await using var connection = new SqlConnection(address);
            await connection.OpenAsync();
            await using var command = new SqlCommand(
                $"""
                SELECT SUM(s.execution_count), SUM(s.total_logical_reads),
                    (SELECT SUM(p.used_page_count) FROM sys.dm_db_partition_stats p JOIN sys.indexes i ON i.object_id = p.object_id AND i.index_id = p.index_id WHERE i.name = '{SqlServerTransportStore.IndexName(name, "ready")}')
                FROM sys.dm_exec_query_stats s CROSS APPLY sys.dm_exec_sql_text(s.sql_handle) t
                WHERE t.text LIKE '%WITH next AS%{name}%' AND t.text NOT LIKE '%dm_exec%' AND s.total_logical_reads > 0;
                """,
                connection);
            await using var reader = await command.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }

        static async Task ExecuteAsync(string connectionString, string sql)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>
    /// An operator who manages the schema may have left the claim index out. The server cannot seek in it then, and refuses a claim that insists.
    /// The claims do without, and work.
    /// </summary>
    [Fact]
    public async Task SqlServer_WithoutTheClaimIndex_JobsAreClaimedAllTheSame()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync($"DROP INDEX [{SqlServerTransportStore.IndexName(queue.SqlServerOptions.MessageTable, "ready")}] ON {queue.Table};");
        queue.SqlServerOptions.AutoCreateSchema = false;
        await queue.InsertAsync("job", attempts: 0);

        Assert.Equal("job", await queue.ClaimAsync(exceptFor: null));
        Assert.Null(await queue.ClaimAsync(exceptFor: null));
    }

    /// <summary>
    /// The caller's transaction has been open for a while when it publishes. The job is available from its insert on, and not from the time at
    /// which the transaction began: there it would lie behind jobs that were claimed since.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AJobPublishedLateInATransaction_IsAvailableFromItsInsertOn()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));
        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await ExecuteAsync(dataSource, "SELECT 1;"); // the transaction begins, and its connection goes back for the publish
            await Task.Delay(TimeSpan.FromSeconds(1.5));
            await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
            scope.Complete();
        }

        // created_at has the default of its column, now().
        Assert.InRange(await queue.ScalarAsync<double>($"SELECT extract(epoch FROM available_at - created_at)::float8 FROM {queue.Table};"), 1.4, 30);
    }

    /// <summary>
    /// With the connection string that the documentation shows, on a queue that was empty for a while. The plan that PostgreSQL keeps for the
    /// empty table reads all of it. On code that lets it keep one, every claim and every ACK of the burst does that.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WithAutomaticPreparation_ABurstAfterAnIdleTimeIsReadByIndex()
    {
        const int jobs = 20;
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync($"ALTER TABLE {queue.Table} SET (autovacuum_enabled = false);");
        await queue.ExecuteAsync($"VACUUM ANALYZE {queue.Table};");
        var address = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { MaxAutoPrepare = 20, MaxPoolSize = 1 };
        await using var dataSource = NpgsqlDataSource.Create(address.ConnectionString);
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));
        for (var poll = 0; poll < 40; poll++)
            Assert.Null(await store.TryClaimAsync("worker", Lease, CancellationToken.None));
        await queue.ExecuteAsync($$"""
            INSERT INTO {{queue.Table}} (id, queue, payload_json, available_at)
            SELECT gen_random_uuid(), 'worker', '{}', clock_timestamp() - interval '1 hour' + job * interval '1 ms' FROM generate_series(1, 50000) AS job;
            """);
        await Task.Delay(TimeSpan.FromSeconds(1.5));
        await store.TryClaimAsync("empty", Lease, CancellationToken.None); // reports what the polls have read
        var before = await SequentialScansAsync();

        for (var job = 0; job < jobs; job++)
        {
            var claimed = (await store.TryClaimAsync("worker", Lease, CancellationToken.None))!;
            Assert.True(await claimed.RenewAsync(CancellationToken.None));
            await claimed.AckAsync();
        }

        await Task.Delay(TimeSpan.FromSeconds(1.5));
        await store.TryClaimAsync("empty", Lease, CancellationToken.None);
        await Task.Delay(TimeSpan.FromSeconds(1.5));
        Assert.InRange(await SequentialScansAsync() - before, 0, 5);

        async Task<long> SequentialScansAsync()
            => await queue.ScalarAsync<long>($"SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = '{queue.Name}' AND relname = '{queue.PostgreSqlOptions.MessageTable}';");
    }

    /// <summary>
    /// On a server whose commits take 2 ms to be on disk. Publishes with a NOTIFY share their flushes nearly as well as those without, because the
    /// NOTIFY has a transaction of its own. In one transaction with the insert they come one after the other, at a twentieth of the rate.
    /// </summary>
    [Fact]
    public async Task PostgreSql_PublishesWithANotify_ShareTheirFlushes()
    {
        const int publishers = 64, each = 20, rounds = 3;
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        var address = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Options = "-c commit_delay=2000 -c commit_siblings=0", MaxPoolSize = publishers };
        await using var dataSource = NpgsqlDataSource.Create(address.ConnectionString);

        // The best of a few rounds each: whatever else the server does in one of them says nothing about the commits.
        var (without, with) = (TimeSpan.MaxValue, TimeSpan.MaxValue);
        for (var round = 0; round < rounds; round++)
        {
            without = TimeSpan.FromTicks(Math.Min(without.Ticks, (await TimeAsync(notify: false)).Ticks));
            with = TimeSpan.FromTicks(Math.Min(with.Ticks, (await TimeAsync(notify: true)).Ticks));
        }

        Assert.True(with < 10 * without, $"{publishers * each} publishes take {with} with a NOTIFY and {without} without.");
        Assert.Equal(2 * rounds * publishers * (each + 1), await queue.CountAsync("worker"));

        async Task<TimeSpan> TimeAsync(bool notify)
        {
            queue.PostgreSqlOptions.NotifyOnPublish = notify;
            using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));
            await Task.WhenAll(Enumerable.Range(0, publishers).Select(_ => PublishAsync())); // opens the connections
            var clock = Stopwatch.StartNew();
            await Task.WhenAll(Enumerable.Range(0, publishers).Select(async _ =>
            {
                for (var job = 0; job < each; job++)
                    await PublishAsync();
            }));
            return clock.Elapsed;

            Task PublishAsync() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
        }
    }

    /// <summary>PostgreSQL takes no notification of more than 8,000 bytes. The job is stored by then, so the publish has succeeded.</summary>
    [Fact]
    public async Task PostgreSql_ANotifyThatIsRefused_IsNoFailedPublish()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        queue.PostgreSqlOptions.NotifyOnPublish = true;
        var name = new string('q', 8_001);

        await queue.PostgreSqlStore().PublishAsync(Guid.NewGuid(), name, "{}", null, CancellationToken.None);

        Assert.Equal(1, await queue.CountAsync(name));
    }

    // ---------------------------------------------------------------- hosts that compete, connections that fail

    /// <summary>
    /// Four hosts on one queue, in a database whose default isolation level refuses a claim that comes second. On code that takes
    /// that for a failure each refusal ends a claim loop, with a Warning and a pause. Every commit takes 3 ms, as on network storage, so
    /// that the claims overlap: at SERIALIZABLE one in forty was then refused ten times in a row, on code that only made it again.
    /// </summary>
    [Theory]
    [InlineData("read committed")]
    [InlineData(@"repeatable\ read")]
    [InlineData("serializable")]
    public async Task PostgreSql_HostsThatCompete_AtAnyIsolationLevel(string level)
    {
        const int hosts = 4, jobs = 600;
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync(
            $"INSERT INTO {queue.Table} (id, queue, payload_json, available_at) SELECT gen_random_uuid(), 'worker', job::text, clock_timestamp() - interval '1 minute' + job * interval '1 ms' FROM generate_series(1, {jobs}) AS job;");
        var log = new Lines();
        var runs = new ConcurrentQueue<string>();
        var workers = new List<BackgroundService>();
        await using var dataSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Options = $"-c default_transaction_isolation={level.Replace("read committed", @"read\ committed", StringComparison.Ordinal)} -c commit_delay=3000 -c commit_siblings=0" }.ConnectionString);
        var stores = new List<PostgreSqlTransportStore>();
        try
        {
            for (var host = 0; host < hosts; host++)
            {
                stores.Add(new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions)));
                workers.Add(new PostgreSqlWorkerSubscriber(
                    Options.Create(queue.PostgreSqlOptions),
                    stores[^1],
                    new DelegateIngress(job =>
                    {
                        runs.Enqueue(job);
                        return Task.CompletedTask;
                    }),
                    log.CreateLogger<PostgreSqlWorkerSubscriber>()));
            }

            await Task.WhenAll(workers.Select(static worker => worker.StartAsync(CancellationToken.None)));
            await EventuallyAsync(async () => await queue.CountAsync("worker") == 0);
        }
        finally
        {
            await Task.WhenAll(workers.Select(static worker => worker.StopAsync(CancellationToken.None)));
            workers.ForEach(static worker => worker.Dispose());
            stores.ForEach(static store => store.Dispose());
        }

        Assert.DoesNotContain(log.All, static line => line.Contains("subscriber failed", StringComparison.Ordinal));
        Assert.Equal(jobs, runs.Count);
        Assert.Equal(jobs, runs.Distinct().Count());
    }

    /// <summary>
    /// The application allows statements of any length, and the pooled connection has died without a word. The claim that goes out on it
    /// ends after as long as its lease would last, and the next one gets another connection. On code without a limit of its own it ends
    /// when the operating system gives the connection up.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task AClaimOnASilentConnection_EndsByItself(string provider)
    {
        await using var queue = new TestQueue(provider, fixture, behindProxy: true);
        var lease = TimeSpan.FromSeconds(5);
        Func<Task<object?>> claimAsync;
        await using var ownDataSource = provider == PostgreSql
            ? NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Host = queue.Proxy!.Host, Port = queue.Proxy.Port, SslMode = SslMode.Disable, CommandTimeout = 0 }.ConnectionString)
            : null;
        IDisposable store;
        if (provider == PostgreSql)
        {
            var postgreSql = new PostgreSqlTransportStore(ownDataSource!, Options.Create(queue.PostgreSqlOptions));
            (store, claimAsync) = (postgreSql, async () => await postgreSql.TryClaimAsync("worker", lease, CancellationToken.None));
        }
        else
        {
            queue.SqlServerOptions.ConnectionString = new SqlConnectionStringBuilder(queue.SqlServerOptions.ConnectionString) { CommandTimeout = 0 }.ConnectionString;
            var sqlServer = new SqlServerTransportStore(Options.Create(queue.SqlServerOptions));
            (store, claimAsync) = (sqlServer, async () => await sqlServer.TryClaimAsync("worker", lease, CancellationToken.None));
        }

        using (store)
        {
            Assert.Null(await claimAsync()); // the pool has a connection now
            queue.Proxy!.Freeze();
            queue.Proxy.Restore(); // for new connections only

            var silent = claimAsync();
            Assert.Same(silent, await Task.WhenAny(silent, Task.Delay(HangGuard)));
            var error = await Record.ExceptionAsync(() => silent);
            Assert.NotNull(error);

            // The connection was dead. That is no reason to give the next claim more time.
            Assert.DoesNotContain("The next one gets", error.Message, StringComparison.Ordinal);

            await queue.InsertAsync("job", attempts: 0);
            object? claimed = null;
            await EventuallyAsync(async () => (claimed = await claimAsync()) is not null);
        }
    }

    /// <summary>
    /// Something holds the table for longer than a claim may take, so the server ends the claim, and says so. The next one gets twice the time:
    /// where a claim takes long for want of its index, the queue would stand still on code with a fixed limit.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task AClaimThatTheServerHasEnded_GivesTheNextOneMoreTime(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        (queue.PostgreSqlOptions.LockTimeout, queue.SqlServerOptions.LockTimeout) = (TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)); // the shortest limit is 5 s
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new Lines();
        var worker = queue.CreateWorker(
            new DelegateIngress(_ =>
            {
                ran.TrySetResult();
                return Task.CompletedTask;
            }),
            log);
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(() => Task.FromResult(log.All.Any(static line => line.Contains("subscriber started", StringComparison.Ordinal))));
            await using (await queue.LockTheTableAsync())
                await EventuallyAsync(() => Task.FromResult(log.All.Any(static line => line.Contains("within 5 s, and the server has ended it. The next one gets 10 s", StringComparison.Ordinal))));

            await queue.InsertAsync("job", attempts: 0);
            await ran.Task.WaitAsync(HangGuard);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// Somebody holds a page of the queue table that has dead letters on it. On code whose clean-up has no limit for that, the publish that brings
    /// it along comes back after the command timeout, half a minute later. Once the page is free they go, and a waiting job of the same age stays.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALockedPage_DoesNotHoldUpAPublish()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        await queue.CreateAsync();
        await queue.ExecuteAsync($"""
            INSERT INTO {queue.Table} (id, queue, payload_json, created_at)
            SELECT TOP (500) NEWID(), N'deadletter', REPLICATE(N'x', 100), DATEADD(day, -2, SYSUTCDATETIME()) FROM sys.all_columns;
            INSERT INTO {queue.Table} (id, queue, payload_json, created_at, available_at) VALUES (NEWID(), N'worker', N'waits', DATEADD(day, -2, SYSUTCDATETIME()), DATEADD(day, 1, SYSUTCDATETIME()));
            """);
        queue.SqlServerOptions.DeadLetterRetention = TimeSpan.FromDays(1);
        var log = new Lines();
        using (var store = new SqlServerTransportStore(Options.Create(queue.SqlServerOptions), log.CreateLogger<SqlServerTransportStore>()))
        {
            await store.EnsureCreatedAsync();
            await using var report = new SqlConnection(new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { Pooling = false }.ConnectionString);
            await report.OpenAsync();
            await using (var hold = new SqlCommand($"BEGIN TRANSACTION; SELECT TOP (1) id FROM {queue.Table} WITH (XLOCK, PAGLOCK, INDEX(0));", report))
                await hold.ExecuteScalarAsync();

            var clock = Stopwatch.StartNew();
            await store.PublishAsync(Guid.NewGuid(), "worker", "job", null, CancellationToken.None);

            Assert.InRange(clock.Elapsed, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(15));
            Assert.Single(log.All, static line => line.Contains("holds a lock on their page", StringComparison.Ordinal));
        }

        // Nothing of the limit stays with the pooled session.
        await using (var pooled = new SqlConnection(SqlServerTransportStore.PoolsOf(queue.SqlServerOptions.ConnectionString!)[0]))
        {
            await pooled.OpenAsync();
            await using var limit = new SqlCommand("SELECT @@LOCK_TIMEOUT;", pooled);
            Assert.Equal(-1, await limit.ExecuteScalarAsync());
        }

        using var next = new SqlServerTransportStore(Options.Create(queue.SqlServerOptions), log.CreateLogger<SqlServerTransportStore>());
        await next.PublishAsync(Guid.NewGuid(), "worker", "another", null, CancellationToken.None);
        Assert.Equal((0, 3), (await queue.CountAsync("deadletter"), await queue.CountAsync("worker")));
    }

    /// <summary>
    /// Every dead letter goes back with the statement of docs/dead-letters.md, and runs. The reason of one has a NUL character. PostgreSQL's JSON
    /// functions fail over that, so on code that leaves it in the headers the statement puts back none of them.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task DeadLetters_GoBackWithTheDocumentedStatement(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        queue.PostgreSqlOptions.WorkerSubscriber.MaxDeliveryAttempts = 1;
        queue.SqlServerOptions.WorkerSubscriber.MaxDeliveryAttempts = 1;
        queue.MongoDbOptions.WorkerSubscriber.MaxDeliveryAttempts = 1;
        await queue.InsertAsync("one", attempts: 0);
        await queue.InsertAsync("two", attempts: 0);
        var (fails, ran) = (true, new ConcurrentQueue<string>());
        var worker = queue.CreateWorker(new DelegateIngress(job =>
        {
            if (Volatile.Read(ref fails))
                throw new InvalidOperationException(job == "one" ? "a\0b" : "it failed");
            ran.Enqueue(job);
            return Task.CompletedTask;
        }));
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(async () => await queue.CountAsync("deadletter") == 2);
            Volatile.Write(ref fails, false);
            await (provider switch
            {
                PostgreSql => queue.ExecuteAsync($"""
                    UPDATE {queue.Table}
                    SET queue = headers_json::json ->> 'AR-DeadLetter-Source-Queue',
                        available_at = now(), attempts = 0, dead_letter_reason = NULL
                    WHERE queue = 'deadletter'
                    ;
                    """),
                SqlServer => queue.ExecuteAsync($"""
                    UPDATE {queue.Table}
                    SET queue = JSON_VALUE(headers_json, '$."AR-DeadLetter-Source-Queue"'),
                        available_at = SYSUTCDATETIME(), attempts = 0, dead_letter_reason = NULL
                    WHERE queue = N'deadletter'
                    ;
                    """),
                _ => queue.Collection.UpdateManyAsync(
                    new BsonDocument("queue", "deadletter"),
                    Builders<BsonDocument>.Update.Pipeline(new[]
                    {
                        BsonDocument.Parse("""
                            { $set: {
                              queue: { $reduce: { input: "$headers", initialValue: "$queue", in: {
                                $cond: [{ $eq: ["$$this.k", "AR-DeadLetter-Source-Queue"] }, "$$this.v", "$$value"] } } },
                              available_at: "$$NOW", attempts: 0, dead_letter_reason: null
                            } }
                            """)
                    }))
            });

            await EventuallyAsync(() => Task.FromResult(ran.Count == 2));
            Assert.Equal(["one", "two"], ran.Order());
            await EventuallyAsync(async () => await queue.CountAsync("deadletter") + await queue.CountAsync("worker") == 0);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// After failed logins SqlClient refuses every open for up to a minute, whether or not the server is back. The transport's
    /// own connections do without that. On code that leaves the setting to the driver, the job waits for another quarter of a minute.
    /// </summary>
    [Fact]
    public async Task SqlServer_OnceTheServerIsBack_JobsRunWithinSeconds()
    {
        await using var queue = new TestQueue(SqlServer, fixture, behindProxy: true);
        await queue.CreateAsync();
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new Lines();
        var worker = queue.CreateWorker(
            new DelegateIngress(_ =>
            {
                ran.TrySetResult();
                return Task.CompletedTask;
            }),
            log);
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(() => Task.FromResult(log.All.Any(static line => line.Contains("subscriber started", StringComparison.Ordinal))));
            queue.Proxy!.Cut();
            await Task.Delay(TimeSpan.FromSeconds(18)); // the pauses are 5, 10 and 20 s: the third one has just begun
            await queue.InsertAsync("job", attempts: 0);
            queue.Proxy.Restore();

            await ran.Task.WaitAsync(TimeSpan.FromSeconds(9)); // the subscriber's own pauses are 5 s at most
            Assert.Single(log.All, static line => line.Contains("works again", StringComparison.Ordinal));
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// The application's connection string names a read concern that a change stream cannot have. On code that hands it on, the server
    /// refuses the stream for good, and the queue is found by polling only.
    /// </summary>
    [Theory]
    [InlineData("local")]
    [InlineData("available")]
    public async Task MongoDb_TheWakeUp_WorksWithAnyReadConcernOfTheApplication(string readConcern)
    {
        await using var queue = new TestQueue(MongoDb, fixture);
        var address = new MongoUrlBuilder(fixture.MongoDbConnectionString) { ReadConcernLevel = Enum.Parse<ReadConcernLevel>(readConcern, ignoreCase: true) };
        using var client = new MongoClient(address.ToMongoUrl());
        using var store = new MongoDbTransportStore(client.GetDatabase(queue.Name), Options.Create(queue.MongoDbOptions));
        var (watching, woken) = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        using var stop = new CancellationTokenSource();
        var watch = store.WatchQueueAsync(
            "worker",
            () =>
            {
                woken.TrySetResult();
                return Task.CompletedTask;
            },
            stop.Token,
            () => watching.TrySetResult());

        await await Task.WhenAny(watching.Task, watch).WaitAsync(HangGuard);
        await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
        await woken.Task.WaitAsync(HangGuard);

        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => watch.WaitAsync(HangGuard));
    }

    // ---------------------------------------------------------------- helpers

    /// <summary>One claimed message, whichever store it comes from.</summary>
    private sealed record Claim(
        Guid Id,
        string Payload,
        IReadOnlyDictionary<string, string> Headers,
        int Attempt,
        bool IsTooLarge,
        Func<ValueTask> AckAsync,
        Func<TimeSpan, ValueTask> NakAsync,
        Func<CancellationToken, ValueTask<bool>> RenewAsync,
        Func<Exception, bool, CancellationToken, ValueTask<bool>> DeadLetterAsync);

    private static async Task<Claim?> ClaimAsync(TestQueue queue, string provider, TimeSpan? lease = null, int maxAttempts = 0, int? maxChars = null)
    {
        switch (provider)
        {
            case PostgreSql:
                return await queue.PostgreSqlStore().TryClaimAsync("worker", lease ?? Lease, CancellationToken.None, new(maxAttempts, maxChars)) is { } row
                    ? new Claim(row.Id, row.Payload, row.Headers, row.Attempt, row.TooLarge is not null, row.AckAsync, row.NakAsync, row.RenewAsync, row.DeadLetterAsync)
                    : null;
            case SqlServer:
                return await queue.SqlServerStore().TryClaimAsync("worker", lease ?? Lease, CancellationToken.None, new(maxAttempts, maxChars)) is { } record
                    ? new Claim(record.Id, record.Payload, record.Headers, record.Attempt, record.TooLarge is not null, record.AckAsync, record.NakAsync, record.RenewAsync, record.DeadLetterAsync)
                    : null;
            default:
                return await queue.MongoDbStore().TryClaimAsync("worker", lease ?? Lease, CancellationToken.None) is { } document
                    ? new Claim(document.Id, document.Payload, document.Headers, document.Attempt, false, document.AckAsync, document.NakAsync, document.RenewAsync, document.DeadLetterAsync)
                    : null;
        }
    }

    private static Task InsertAsync(TestQueue queue, string payload, int attempts = 0, string headers = $$"""{"AR-Correlation-Id":"{{Id}}"}""")
        => queue.ExecuteAsync($"INSERT INTO {queue.Table} (id, queue, payload_json, headers_json, attempts) VALUES ('{Guid.NewGuid()}', 'worker', N'{payload}', '{headers}', {attempts});");

    /// <summary>What the server has in the only row: whose it is, until when, and how often it was attempted.</summary>
    private static async Task<string> RowAsync(TestQueue queue, string provider)
    {
        if (provider == MongoDb)
            return (await queue.Collection.Find(FilterDefinition<BsonDocument>.Empty).SingleAsync()).ToJson();

        var text = provider == PostgreSql ? "text" : "nvarchar(100)";
        return await queue.ScalarAsync<string>(
            $"SELECT CONCAT(queue, '|', CAST(lock_id AS {text}), '|', CAST(locked_until AS {text}), '|', CAST(available_at AS {text}), '|', CAST(attempts AS {text})) FROM {queue.Table};");
    }

    private static BsonDocument Document(BsonValue payload) => new()
    {
        ["_id"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
        ["queue"] = "worker",
        ["payload"] = payload,
        ["available_at"] = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        ["created_at"] = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        ["attempts"] = 0
    };

    /// <summary>Runs <paramref name="test"/> on a database of its own with another encoding.</summary>
    private async Task WithDatabaseAsync(string encoding, Func<NpgsqlDataSource, Task> test)
    {
        var name = $"ar_r71_{Guid.NewGuid():N}"[..28];
        await using var server = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        await ExecuteAsync(server, $"CREATE DATABASE {name} ENCODING '{encoding}' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;");
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Database = name }.ConnectionString);
            await test(dataSource);
        }
        finally
        {
            await ExecuteAsync(server, $"DROP DATABASE {name} WITH (FORCE);");
        }
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!await condition())
            await Task.Delay(50, hangGuard.Token);
    }

    /// <summary>Keeps every line that is logged, with its level.</summary>
    private sealed class Lines : ILoggerFactory, ILogger
    {
        private readonly ConcurrentQueue<string> _lines = new();

        public string[] All => [.. _lines];

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _lines.Enqueue(string.Create(CultureInfo.InvariantCulture, $"[{logLevel}] {formatter(state, exception)} {exception?.Message}"));

        public void Dispose()
        {
        }
    }
}
