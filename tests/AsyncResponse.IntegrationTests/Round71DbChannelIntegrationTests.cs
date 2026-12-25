using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using Npgsql;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 71 against real servers: how the engine that the PostgreSQL, SQL Server and MongoDB channels share asks for
/// the responses of many waits at once, and what becomes of the responses behind one that cannot be claimed. Two
/// service providers stand for two processes, the waiter's and the publisher's.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71DbChannelIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    public enum Database
    {
        PostgreSql,
        SqlServer,
        MongoDb
    }

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The one query for many waits brings what a query for each of them brings: the same rows in the same order, taken
    /// ones included, and no more than a page of a wait. Only the envelopes stay behind. It takes a thousand waits.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task TheQueryForManyWaits_BringsWhatAQueryForEachBrings(Database database)
    {
        const int pageSize = 4;
        var name = $"itest_pages_{Guid.NewGuid():N}";
        try
        {
            await using var store = StoreOf(database, name);
            var kept = TimeSpan.FromMinutes(5);
            var start = (await store.InsertAsync("before", kept)).AddSeconds(-1);
            for (var i = 0; i < 3; i++)
                await store.InsertAsync("three", kept);
            await store.InsertAsync("Three", kept); // Another id.
            // Many of these share a tick of the server's clock: the page ends in the middle of one.
            await Task.WhenAll(Enumerable.Range(0, 24).Select(_ => store.InsertAsync("many", kept)));
            await store.InsertAsync("expired", TimeSpan.FromMilliseconds(1));
            await store.InsertAsync("expired", kept);
            await Task.Delay(50);
            var three = await store.ReadAsync("three", start, 64);
            Assert.True(await store.ClaimAsync(three[1].Id));

            var requests = new List<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)>
            {
                ("three", start, false),
                ("nobody", start, false),
                ("many", start, false),
                ("Three", start, false),
                ("three", three[0].CreatedAtUtc, true),
                ("three", three[2].CreatedAtUtc, true),
                ("expired", start, true),
                ("many", start, true)
            };
            while (requests.Count < 1000)
                requests.Add(($"idle-{requests.Count}", start, requests.Count % 2 == 0));
            var pages = await store.ReadTogetherAsync(requests, pageSize);

            Assert.Equal(requests.Count, pages.Count);
            for (var i = 0; i < 8; i++)
                Assert.Equal(await store.ReadAsync(requests[i].CorrelationId, requests[i].AfterUtc, pageSize), pages[i]);

            Assert.Equal(3, pages[0].Count);
            Assert.NotNull(pages[0][1].AckedAtUtc);
            Assert.Equal(pageSize, pages[2].Count);
            Assert.Single(pages[6]);
            Assert.All(pages.Skip(8), Assert.Empty);
        }
        finally
        {
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// A process has sixty open waits, and nothing pushes its responses to it. Idle, they cost the server about one query per
    /// sweep. Then another process answers all of them, and each gets its response. A server that refuses the query for many
    /// waits is only worth a warning to the channel, which asks for each of them then. Here it fails the test.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task SixtyIdleWaits_CostAQueryPerSweep_AndEachGetsItsResponse(Database database)
    {
        const int waits = 60;
        var name = $"itest_idle_{Guid.NewGuid():N}";
        using var statements = new Statements(name);
        var refusals = new Lines("could not ask for the responses of all its waits in one query", LogLevel.Warning);
        try
        {
            await using var waiterProcess = StartProcess(database, name, statements, refusals, hearsOfNothing: true);
            await using var publisherProcess = StartProcess(database, name);
            var subscriber = waiterProcess.GetRequiredService<IAsyncResponseSubscriber>();
            var waiters = new List<(string CorrelationId, IAsyncResponseWaiter<ConformanceResult> Waiter)>();
            for (var i = 0; i < waits; i++)
            {
                var correlationId = NewId("idle");
                waiters.Add((correlationId, await subscriber.CreateResponseWaiter<ConformanceResult>(correlationId, timeout: TimeSpan.FromMinutes(5))));
            }

            // What the registrations have set off is over.
            await Task.Delay(TimeSpan.FromSeconds(2));
            var reads = statements.Reads;
            await Task.Delay(TimeSpan.FromSeconds(5));
            reads = statements.Reads - reads;

            // Twenty sweeps at most, and a few for a sweep that the server has kept waiting. One query for each wait would
            // make 1,200.
            Assert.Empty(refusals.Seen);
            Assert.InRange(reads, 1, 200);

            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();
            await Parallel.ForEachAsync(waiters, new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (wait, token) =>
                await publisher.SetResponse(new ConformanceResult { Status = ConformanceStatus.Completed, Message = wait.CorrelationId }, wait.CorrelationId, token));
            foreach (var (correlationId, waiter) in waiters)
            {
                Assert.Equal(correlationId, (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
                await waiter.DisposeAsync();
            }

            Assert.Empty(refusals.Seen);
        }
        finally
        {
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// The database refuses the claim of "part 1" for a while, and would accept those of the responses behind it. They wait
    /// for "part 1", so the predicate sees all of them in the order in which they were published.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task ResponsesBehindOneThatCannotBeClaimed_WaitForIt(Database database)
    {
        var name = $"itest_behind_{Guid.NewGuid():N}";
        var correlationId = NewId("behind");
        var seen = new ConcurrentQueue<string?>();
        var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var free = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failedClaims = new Lines("response dispatch failed for correlationId", LogLevel.Debug);
        try
        {
            await using var waiterProcess = StartProcess(database, name, logger: failedClaims);
            // Short, because each publish waits that long for a waiter that is busy.
            await using var publisherProcess = StartProcess(database, name, confirmationTimeout: TimeSpan.FromSeconds(2));
            await using var waiter = await waiterProcess.GetRequiredService<IAsyncResponseSubscriber>()
                .CreateResponseWaiter<ConformanceResult>(
                    correlationId,
                    async payload =>
                    {
                        seen.Enqueue(payload.Message);
                        if (payload.Message == "part 0")
                        {
                            busy.TrySetResult();
                            await free.Task.ConfigureAwait(false);
                        }

                        return payload.Status == ConformanceStatus.Completed;
                    },
                    timeout: TimeSpan.FromMinutes(5));
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();

            foreach (var part in new[] { "part 0", "part 1", "part 2", "done" })
            {
                var status = part == "done" ? ConformanceStatus.Completed : ConformanceStatus.Running;
                await publisher.SetResponse(new ConformanceResult { Status = status, Message = part }, correlationId).WaitAsync(HangGuard);
                await busy.Task.WaitAsync(HangGuard);
            }

            await RefuseTheFirstClaimAsync(database, name);
            free.TrySetResult();
            await failedClaims.ReachAsync(3);
            Assert.Equal(["part 0"], seen);

            await AcceptAllClaimsAsync(database, name);
            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
            Assert.Equal(["part 0", "part 1", "part 2", "done"], seen);
        }
        finally
        {
            free.TrySetResult();
            await DropAsync(database, name);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Processes
    // ---------------------------------------------------------------------------------------

    private ServiceProvider StartProcess(
        Database database,
        string name,
        Statements? statements = null,
        ILoggerProvider? logger = null,
        TimeSpan? confirmationTimeout = null,
        bool hearsOfNothing = false)
    {
        // Not what is tested unless a test says so, and a loaded server may be slow to hand a response over.
        var confirmation = confirmationTimeout ?? TimeSpan.FromSeconds(20);
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.SetMinimumLevel(LogLevel.Debug);
            if (logger is not null)
                logging.AddProvider(logger);
        });
        var channel = services.AddAsyncResponse();
        switch (database)
        {
            case Database.PostgreSql:
                services.AddSingleton(_ =>
                {
                    var source = new NpgsqlDataSourceBuilder(Fixture.PostgreSqlConnectionString);
                    if (statements is not null)
                        source.UseLoggerFactory(LoggerFactory.Create(logging => logging.SetMinimumLevel(LogLevel.Information).AddProvider(statements)));
                    return source.Build();
                });
                channel.WithPostgreSqlChannel(options =>
                {
                    options.SchemaName = name;
                    // A host that listens on another channel finds the responses of the others with its sweeps alone.
                    options.NotificationChannel = hearsOfNothing ? $"{name}_alone" : $"{name}_channel";
                    if (hearsOfNothing)
                        options.FullSweepInterval = null;
                    options.DeliveryConfirmationTimeout = confirmation;
                });
                break;
            case Database.SqlServer:
                channel.WithSqlServerChannel(options =>
                {
                    options.ConnectionString = Fixture.SqlServerConnectionString;
                    options.SchemaName = name;
                    options.DeliveryConfirmationTimeout = confirmation;
                });
                break;
            default:
                services.AddSingleton<IMongoClient>(_ =>
                {
                    var settings = MongoClientSettings.FromConnectionString(Fixture.MongoDbConnectionString);
                    if (statements is not null)
                        settings.ClusterConfigurator = cluster => cluster.Subscribe<CommandStartedEvent>(statements.Add);
                    return new MongoClient(settings);
                });
                channel.WithMongoDbChannel(options =>
                {
                    options.DatabaseName = name;
                    options.UseChangeStreams = false; // Nothing but the sweeps brings a response of another process.
                    options.DeliveryConfirmationTimeout = confirmation;
                });
                break;
        }

        return services.BuildServiceProvider();
    }

    /// <summary>Counts the queries for messages that this test's channel sends. Its name keeps those of other tests out.</summary>
    private sealed class Statements : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, ILoggerProvider, ILogger
    {
        private readonly string _name;
        private readonly ConcurrentQueue<IDisposable> _subscriptions = new();
        private int _reads;

        public Statements(string name)
        {
            _name = name;
            _subscriptions.Enqueue(DiagnosticListener.AllListeners.Subscribe(this));
        }

        public int Reads => Volatile.Read(ref _reads);

        public void Add(CommandStartedEvent command)
        {
            if (command.CommandName == "find" && command.DatabaseNamespace.DatabaseName == _name && command.Command["find"] == "asyncresponse_channel_messages")
                Interlocked.Increment(ref _reads);
        }

        public void OnNext(DiagnosticListener listener)
        {
            if (listener.Name == "SqlClientDiagnosticListener")
                _subscriptions.Enqueue(listener.Subscribe(this));
        }

        public void OnNext(KeyValuePair<string, object?> written)
        {
            if (written.Key != "Microsoft.Data.SqlClient.WriteCommandBefore"
                || written.Value?.GetType().GetProperty("Command")?.GetValue(written.Value) is not SqlCommand { CommandText: { } text })
            {
                return;
            }

            if (text.TrimStart().StartsWith("SELECT", StringComparison.Ordinal))
                CountIfItReadsMessages(text);
        }

        /// <summary>Npgsql writes the text of each command, or batch of them, that has ended into its log.</summary>
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var line = formatter(state, exception);
            if (line.Contains(" execution completed", StringComparison.Ordinal) && line.Contains("SELECT", StringComparison.Ordinal))
                CountIfItReadsMessages(line);
        }

        private void CountIfItReadsMessages(string text)
        {
            if (text.Contains(_name, StringComparison.Ordinal) && text.Contains("asyncresponse_channel_messages", StringComparison.Ordinal))
                Interlocked.Increment(ref _reads);
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void OnCompleted()
        {
        }

        public void OnError(Exception error)
        {
        }

        public void Dispose()
        {
            while (_subscriptions.TryDequeue(out var subscription))
                subscription.Dispose();
        }
    }

    /// <summary>The lines of a process's log that contain <paramref name="text"/>, from <paramref name="level"/> on.</summary>
    private sealed class Lines(string text, LogLevel level) : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<string> _seen = new();

        public IReadOnlyCollection<string> Seen => _seen;

        public async Task ReachAsync(int count)
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while (_seen.Count < count)
                await Task.Delay(20, guard.Token);
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= level && formatter(state, exception) is var line && line.Contains(text, StringComparison.Ordinal))
                _seen.Enqueue($"{line} {exception}");
        }

        public void Dispose()
        {
        }
    }

    // ---------------------------------------------------------------------------------------
    // The stores, each with its own message type
    // ---------------------------------------------------------------------------------------

    private readonly record struct Header(Guid Id, string CorrelationId, DateTimeOffset CreatedAtUtc, DateTimeOffset? AckedAtUtc, long? AckedSeq, DateTimeOffset? ExpiresAtUtc);

    /// <summary>What the sweeps ask a store.</summary>
    private sealed class Store(
        Func<string, TimeSpan, Task<DateTimeOffset>> insert,
        Func<Guid, Task<bool>> claim,
        Func<string, DateTimeOffset, int, Task<IReadOnlyList<Header>>> read,
        Func<IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)>, int, Task<IReadOnlyList<IReadOnlyList<Header>>>> readTogether,
        IAsyncDisposable? connection = null) : IAsyncDisposable
    {
        public Task<DateTimeOffset> InsertAsync(string correlationId, TimeSpan retention) => insert(correlationId, retention);
        public Task<bool> ClaimAsync(Guid id) => claim(id);
        public Task<IReadOnlyList<Header>> ReadAsync(string correlationId, DateTimeOffset after, int limit) => read(correlationId, after, limit);
        public Task<IReadOnlyList<IReadOnlyList<Header>>> ReadTogetherAsync(IReadOnlyList<(string CorrelationId, DateTimeOffset AfterUtc, bool HasOlderRows)> requests, int pageSize)
            => readTogether(requests, pageSize);
        public ValueTask DisposeAsync() => connection?.DisposeAsync() ?? ValueTask.CompletedTask;
    }

    private Store StoreOf(Database database, string name)
    {
        const string envelope = """{"Success":true}""";
        var since = DateTimeOffset.UnixEpoch;
        var lastId = new Guid("ffffffff-ffff-ffff-ffff-ffffffffffff");
        switch (database)
        {
            case Database.PostgreSql:
            {
                var source = NpgsqlDataSource.Create(Fixture.PostgreSqlConnectionString);
                var sql = new PostgreSqlChannelSql(source, Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = name, NotificationChannel = $"{name}_channel" }));
                static Header From(PostgreSqlChannelMessage row) => new(row.Id, row.CorrelationId, row.CreatedAtUtc, row.AckedAtUtc, row.AckedSeq, row.ExpiresAtUtc);
                return new Store(
                    async (id, retention) => (await sql.InsertMessageAsync(Guid.NewGuid(), id, envelope, retention, CancellationToken.None)).CreatedAtUtc,
                    id => sql.TryClaimForDeliveryAsync(id, CancellationToken.None),
                    async (id, after, limit) => [.. (await sql.LoadMessagesAsync(id, since, limit, after, lastId, CancellationToken.None)).Select(From)],
                    async (requests, pageSize) => [.. (await sql.LoadFirstPagesAsync(requests, pageSize, CancellationToken.None)).Select(page => (IReadOnlyList<Header>)[.. page!.Select(From)])],
                    source);
            }
            case Database.SqlServer:
            {
                var sql = new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = Fixture.SqlServerConnectionString, SchemaName = name }));
                static Header From(SqlServerChannelMessage row) => new(row.Id, row.CorrelationId, row.CreatedAtUtc, row.AckedAtUtc, row.AckedSeq, row.ExpiresAtUtc);
                return new Store(
                    async (id, retention) => (await sql.InsertMessageAsync(Guid.NewGuid(), id, envelope, retention, CancellationToken.None)).CreatedAtUtc,
                    id => sql.TryClaimForDeliveryAsync(id, CancellationToken.None),
                    async (id, after, limit) => [.. (await sql.LoadMessagesAsync(id, since, limit, after, lastId, CancellationToken.None)).Select(From)],
                    async (requests, pageSize) => [.. (await sql.LoadFirstPagesAsync(requests, pageSize, CancellationToken.None)).Select(page => (IReadOnlyList<Header>)[.. page!.Select(From)])]);
            }
            default:
            {
                var client = new MongoClient(Fixture.MongoDbConnectionString);
                var store = new MongoDbChannelStore(client.GetDatabase(name), Options.Create(new MongoDbAsyncResponseChannelOptions { DatabaseName = name }));
                static Header From(MongoDbChannelMessage row) => new(row.Id, row.CorrelationId, row.CreatedAtUtc, row.AckedAtUtc, row.AckedSeq, row.ExpiresAtUtc);
                return new Store(
                    async (id, retention) => (await store.InsertMessageAsync(Guid.NewGuid(), id, envelope, retention, CancellationToken.None)).CreatedAtUtc,
                    id => store.TryClaimForDeliveryAsync(id, CancellationToken.None),
                    async (id, after, limit) => [.. (await store.LoadMessagesAsync(id, since, limit, after, lastId, CancellationToken.None)).Select(From)],
                    async (requests, pageSize) => [.. (await store.LoadFirstPagesAsync(requests, pageSize, CancellationToken.None)).Select(page => (IReadOnlyList<Header>)[.. page!.Select(From)])],
                    new Closing(store, client));
            }
        }
    }

    private sealed class Closing(params IDisposable[] owned) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            foreach (var item in owned)
                item.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // ---------------------------------------------------------------------------------------
    // The servers
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// From now on the server refuses to mark the oldest open response as taken, and no other: a constraint holds for that
    /// row alone. (A trigger would not do. SQL Server refuses every claim on a table that has one.)
    /// </summary>
    private async Task RefuseTheFirstClaimAsync(Database database, string name)
    {
        switch (database)
        {
            case Database.PostgreSql:
            {
                var id = await ExecuteAsync(database, $"SELECT id FROM \"{name}\".asyncresponse_channel_messages WHERE acked_at IS NULL AND NOT recovery_claimed ORDER BY created_at, id LIMIT 1;");
                await ExecuteAsync(database, $"ALTER TABLE \"{name}\".asyncresponse_channel_messages ADD CONSTRAINT refuses CHECK (acked_at IS NULL OR id <> '{Assert.IsType<Guid>(id)}') NOT VALID;");
                break;
            }
            case Database.SqlServer:
            {
                var id = await ExecuteAsync(database, $"SELECT TOP (1) id FROM [{name}].asyncresponse_channel_messages WHERE acked_at IS NULL AND recovery_claimed = 0 ORDER BY created_at, id;");
                await ExecuteAsync(database, $"ALTER TABLE [{name}].asyncresponse_channel_messages WITH NOCHECK ADD CONSTRAINT refuses CHECK (acked_at IS NULL OR id <> '{Assert.IsType<Guid>(id)}');");
                break;
            }
            default:
            {
                using var client = new MongoClient(Fixture.MongoDbConnectionString);
                var filter = Builders<BsonDocument>.Filter;
                var first = await client.GetDatabase(name).GetCollection<BsonDocument>("asyncresponse_channel_messages")
                    .Find(filter.Eq("acked_at", BsonNull.Value) & filter.Ne("recovery_claimed", true))
                    .Sort(Builders<BsonDocument>.Sort.Ascending("created_at").Ascending("_id"))
                    .FirstAsync();
                await SetValidatorAsync(client, name, new BsonDocument("$or", new BsonArray
                {
                    new BsonDocument("acked_at", BsonNull.Value),
                    new BsonDocument("_id", new BsonDocument("$ne", first["_id"]))
                }));
                break;
            }
        }
    }

    private async Task AcceptAllClaimsAsync(Database database, string name)
    {
        if (database == Database.MongoDb)
        {
            using var client = new MongoClient(Fixture.MongoDbConnectionString);
            await SetValidatorAsync(client, name, []);
            return;
        }

        await ExecuteAsync(database, database == Database.PostgreSql
            ? $"ALTER TABLE \"{name}\".asyncresponse_channel_messages DROP CONSTRAINT refuses;"
            : $"ALTER TABLE [{name}].asyncresponse_channel_messages DROP CONSTRAINT refuses;");
    }

    private static Task SetValidatorAsync(MongoClient client, string name, BsonDocument validator)
        => client.GetDatabase(name).RunCommandAsync<BsonDocument>(new BsonDocument { { "collMod", "asyncresponse_channel_messages" }, { "validator", validator } });

    private async Task DropAsync(Database database, string name)
    {
        if (database == Database.MongoDb)
        {
            using var client = new MongoClient(Fixture.MongoDbConnectionString);
            await client.DropDatabaseAsync(name);
            return;
        }

        await ExecuteAsync(database, database == Database.PostgreSql
            ? $"DROP SCHEMA IF EXISTS \"{name}\" CASCADE;"
            // SQL Server has no DROP SCHEMA ... CASCADE.
            : $"""
              DECLARE @drop nvarchar(max) = N'';
              SELECT @drop += N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';'
              FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = N'{name}';
              SELECT @drop += N'DROP SEQUENCE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(q.name) + N';'
              FROM sys.sequences q JOIN sys.schemas s ON s.schema_id = q.schema_id WHERE s.name = N'{name}';
              IF SCHEMA_ID(N'{name}') IS NOT NULL
                  SET @drop += N'DROP SCHEMA ' + QUOTENAME(N'{name}') + N';';
              EXEC sp_executesql @drop;
              """);
    }

    private async Task<object?> ExecuteAsync(Database database, string sql)
    {
        await using DbConnection connection = database == Database.PostgreSql
            ? new NpgsqlConnection(Fixture.PostgreSqlConnectionString)
            : new SqlConnection(Fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync();
    }
}
