using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Driver;
using Npgsql;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 70 against real servers: what the engine that the PostgreSQL, SQL Server and MongoDB channels share does
/// with a response that no recovery callback takes, with a database that goes away while a publish waits, and with one
/// that is silent when the host stops. Two service providers stand for two processes, the waiter's and the
/// publisher's: they share nothing but the database, and each reaches it through a <see cref="FaultProxy"/> of its own.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70DbChannelIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    public enum Database
    {
        PostgreSql,
        SqlServer,
        MongoDb
    }

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The waiter's predicate works on "part 1" for longer than the publisher's confirmation timeout. What comes behind
    /// it is progress, which no callback takes, or a failure where only a resume callback is registered. The publisher
    /// takes it back for recovery, finds nobody for it there, and gives it to the waiter again, who gets it once.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql, false)]
    [InlineData(Database.PostgreSql, true)]
    [InlineData(Database.SqlServer, false)]
    [InlineData(Database.SqlServer, true)]
    [InlineData(Database.MongoDb, false)]
    [InlineData(Database.MongoDb, true)]
    public async Task AResponseThatNoCallbackTakes_ReachesItsBusyWaiter(Database database, bool failure)
    {
        var name = $"itest_busy_{Guid.NewGuid():N}";
        var correlationId = NewId("busy");
        var spy = new ConformanceRecoverySpy();
        var seen = new ConcurrentQueue<string?>();
        var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var free = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var waiterLink = LinkTo(database);
        await using var publisherLink = LinkTo(database);
        try
        {
            await using var waiterProcess = StartProcess(database, waiterLink, name, spy);
            // Long enough for a predicate that is ready, and over soon for one that is not.
            await using var publisherProcess = StartProcess(database, publisherLink, name, spy, confirmationTimeout: TimeSpan.FromSeconds(5));
            await using var waiter = await waiterProcess.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
                .CreateRecoverableResponseWaiter<ConformanceResult>(
                    correlationId,
                    CallTo(nameof(IConformanceRecoverySpy.OnResume), PlaceholderType.Payload),
                    failure ? null : CallTo(nameof(IConformanceRecoverySpy.OnFailure), PlaceholderType.Exception),
                    async payload =>
                    {
                        seen.Enqueue(payload.Message);
                        if (payload.Message == "part 1")
                        {
                            busy.TrySetResult();
                            await free.Task.ConfigureAwait(false);
                        }

                        return payload.Status == ConformanceStatus.Completed;
                    },
                    timeout: TimeSpan.FromMinutes(5));
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();

            await publisher.SetResponse(Result(ConformanceStatus.Running, "part 1"), correlationId).WaitAsync(HangGuard);
            await busy.Task.WaitAsync(HangGuard);
            await (failure
                ? publisher.SetException(new InvalidOperationException("the job failed"), correlationId)
                : publisher.SetResponse(Result(ConformanceStatus.Running, "part 2"), correlationId)).WaitAsync(HangGuard);
            Assert.Equal(["part 1"], seen);

            free.TrySetResult();
            if (failure)
            {
                var error = await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(HangGuard));
                Assert.Equal("the job failed", error.Message);
                Assert.Equal(["part 1"], seen);
            }
            else
            {
                await publisher.SetResponse(Result(ConformanceStatus.Completed, "done"), correlationId).WaitAsync(HangGuard);
                Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
                Assert.Equal(["part 1", "part 2", "done"], seen);
            }

            Assert.Empty(spy.Resumed);
            Assert.Empty(spy.Failures);
        }
        finally
        {
            free.TrySetResult();
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// The waiter is cut off from the database for longer than its row lasts, and meanwhile its responses are only stored,
    /// one right after the other. The server's clock advances by some milliseconds at a time, and responses with the same
    /// time are in no order. The waiter gets all of them, in the order in which they were published.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task ResponsesStoredWhileTheWaiterIsCutOff_ReachItInTheirOrder(Database database)
    {
        var name = $"itest_order_{Guid.NewGuid():N}";
        var correlationId = NewId("order");
        var spy = new ConformanceRecoverySpy();
        var seen = new ConcurrentQueue<string?>();
        string[] published = [.. Enumerable.Range(1, 15).Select(static part => $"part {part}"), "done"];
        await using var waiterLink = LinkTo(database);
        await using var publisherLink = LinkTo(database);
        try
        {
            await using var waiterProcess = StartProcess(database, waiterLink, name, spy, heartbeatTimeout: TimeSpan.FromSeconds(4));
            await using var publisherProcess = StartProcess(database, publisherLink, name, spy, heartbeatTimeout: TimeSpan.FromSeconds(4));
            await using var waiter = await waiterProcess.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
                .CreateRecoverableResponseWaiter<ConformanceResult>(
                    correlationId,
                    null,
                    null,
                    payload =>
                    {
                        seen.Enqueue(payload.Message);
                        return ValueTask.FromResult(payload.Status == ConformanceStatus.Completed);
                    },
                    timeout: TimeSpan.FromMinutes(5));

            waiterLink.Cut();
            await UntilAsync(async () => await LiveSubscriberRowsAsync(database, name) == 0);
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();
            foreach (var message in published)
                await publisher.SetResponse(Result(message == "done" ? ConformanceStatus.Completed : ConformanceStatus.Running, message), correlationId).WaitAsync(HangGuard);
            Assert.Empty(seen);
            waiterLink.Restore();

            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
            Assert.Equal(published, seen);
            Assert.Empty(spy.Resumed);
            Assert.Empty(spy.Failures);
        }
        finally
        {
            waiterLink.Restore();
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// The database goes away right after a response has been stored for a waiter in another process, and the
    /// publisher's process gets through again first, before its confirmation timeout ends. The waiter's process is back
    /// after that. It gets the response, and the callback of a waiter that is alive does not run.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task ADatabaseThatGoesAwayDuringTheConfirmationWait_LeavesTheWaiterItsTime(Database database)
    {
        var confirmationTimeout = TimeSpan.FromSeconds(15);
        var name = $"itest_standstill_{Guid.NewGuid():N}";
        var correlationId = NewId("standstill");
        var spy = new ConformanceRecoverySpy();
        await using var waiterLink = LinkTo(database);
        await using var publisherLink = LinkTo(database);
        try
        {
            // The waiter's row outlasts all of this: what is tested begins once it has been counted.
            await using var waiterProcess = StartProcess(database, waiterLink, name, spy, confirmationTimeout, heartbeatTimeout: TimeSpan.FromMinutes(2));
            await using var publisherProcess = StartProcess(database, publisherLink, name, spy, confirmationTimeout, heartbeatTimeout: TimeSpan.FromMinutes(2));
            await using var waiter = await waiterProcess.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
                .CreateRecoverableResponseWaiter<ConformanceResult>(
                    correlationId,
                    CallTo(nameof(IConformanceRecoverySpy.OnResume), PlaceholderType.Payload),
                    CallTo(nameof(IConformanceRecoverySpy.OnFailure), PlaceholderType.Exception),
                    timeout: TimeSpan.FromMinutes(5));
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();
            // The publisher's process has its connections.
            await publisher.SetResponse(Result(ConformanceStatus.Completed, "nobody"), NewId("nobody")).WaitAsync(HangGuard);

            waiterLink.Cut();
            var publish = publisher.SetResponse(Result(ConformanceStatus.Completed, "done"), correlationId);
            await UntilAsync(async () => await StoredResponsesAsync(database, name) > 0);
            var storedAt = Stopwatch.GetTimestamp();
            await Task.Delay(TimeSpan.FromMilliseconds(500)); // The insert's reply has to be through as well.
            publisherLink.Cut();

            await SleepUntilAsync(TimeSpan.FromSeconds(10));
            publisherLink.Restore();
            await SleepUntilAsync(confirmationTimeout + TimeSpan.FromSeconds(1));
            Assert.Empty(spy.Resumed);
            Assert.False(publish.IsCompleted, "The publish has given the waiter up before it could reach the database.");
            waiterLink.Restore();

            await publish.WaitAsync(HangGuard);
            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
            Assert.Empty(spy.Resumed);
            Assert.Empty(spy.Failures);

            async Task SleepUntilAsync(TimeSpan sinceStored)
            {
                var left = sinceStored - Stopwatch.GetElapsedTime(storedAt);
                if (left > TimeSpan.Zero)
                    await Task.Delay(left);
            }
        }
        finally
        {
            waiterLink.Restore();
            publisherLink.Restore();
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// The waiter's process is gone for good, its row lapses while the database is away for the publisher's too, and a
    /// job publishes its own response as soon as that is back. The one publish waits until a live waiter would have
    /// renewed its row, and then runs the callback, once. Refused, the job would be run again.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task RightAfterAnOutage_OnePublishIsEnough_ForAWaiterThatIsGone(Database database)
    {
        var name = $"itest_gone_{Guid.NewGuid():N}";
        var correlationId = NewId("gone");
        var spy = new ConformanceRecoverySpy();
        await using var waiterLink = LinkTo(database);
        await using var publisherLink = LinkTo(database);
        try
        {
            await using var waiterProcess = StartProcess(database, waiterLink, name, spy);
            await using var publisherProcess = StartProcess(database, publisherLink, name, spy);
            await using var waiter = await waiterProcess.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
                .CreateRecoverableResponseWaiter<ConformanceResult>(
                    correlationId,
                    CallTo(nameof(IConformanceRecoverySpy.OnResume), PlaceholderType.Payload),
                    CallTo(nameof(IConformanceRecoverySpy.OnFailure), PlaceholderType.Exception),
                    timeout: TimeSpan.FromMinutes(5));
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();
            // The publisher's process has reached the database before.
            await publisher.SetResponse(Result(ConformanceStatus.Completed, "nobody"), NewId("nobody")).WaitAsync(HangGuard);

            waiterLink.Cut();
            publisherLink.Cut();
            await UntilAsync(async () =>
            {
                // What tells the publisher's process of the outage: calls that fail.
                await Assert.ThrowsAnyAsync<Exception>(() => publisher.SetResponse(Result(ConformanceStatus.Completed, "too early"), correlationId).WaitAsync(HangGuard));
                return await LiveSubscriberRowsAsync(database, name) == 0;
            });

            publisherLink.Restore();
            // After a failed login the SQL Server channel waits up to a second before the next one.
            await Task.Delay(TimeSpan.FromSeconds(1));
            await publisher.SetResponse(Result(ConformanceStatus.Completed, "done"), correlationId).WaitAsync(HangGuard);

            Assert.Equal("done", Assert.IsType<ConformanceResult>(Assert.Single(spy.Resumed)).Message);
            Assert.Empty(spy.Failures);
        }
        finally
        {
            waiterLink.Restore();
            publisherLink.Restore();
            await DropAsync(database, name);
        }
    }

    /// <summary>
    /// The database host goes silent, and the host of the waiters stops. The drivers cannot even cancel their calls
    /// then: Npgsql waits on another connection to the same host for that. The waits end all the same, within the
    /// budgets of the channel's own shutdown.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    [InlineData(Database.MongoDb)]
    public async Task ASilentDatabaseHost_DoesNotKeepTheWaitsFromEnding_WhenTheHostStops(Database database)
    {
        var name = $"itest_silent_{Guid.NewGuid():N}";
        await using var link = LinkTo(database);
        try
        {
            var process = StartProcess(database, link, name, new ConformanceRecoverySpy(), drainTimeout: TimeSpan.FromSeconds(2));
            var subscriber = process.GetRequiredService<IAsyncResponseSubscriber>();
            var waiters = new List<IAsyncResponseWaiter<ConformanceResult>>();
            for (var i = 0; i < 8; i++)
                waiters.Add(await subscriber.CreateResponseWaiter<ConformanceResult>(NewId("silent"), timeout: TimeSpan.FromMinutes(5)));

            link.Freeze();
            // The loops of the channel are inside a call that does not come back.
            await Task.Delay(TimeSpan.FromSeconds(3));
            var disposal = process.DisposeAsync().AsTask();
            var ended = Task.WhenAll(waiters.Select(waiter => (Task)waiter.ResponseTask));

            // The loops get two seconds, the waits' own work two more, and their rows' deletes two.
            await Task.WhenAny(ended, Task.Delay(TimeSpan.FromSeconds(20)));
            Assert.True(ended.IsCompleted, "The waits were still open 20 s after the host began to stop.");

            // With the connections closed the drivers let go of the rest.
            link.Cut();
            await disposal.WaitAsync(HangGuard);
        }
        finally
        {
            link.Restore();
            await DropAsync(database, name);
        }
    }

    private static ConformanceResult Result(ConformanceStatus status, string message) => new() { Status = status, Message = message };

    private static ReflectionCallDto CallTo(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IConformanceRecoverySpy).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument)]
    };

    private static async Task UntilAsync(Func<Task<bool>> reached)
    {
        var guard = DateTime.UtcNow + HangGuard;
        while (!await reached())
        {
            Assert.True(DateTime.UtcNow < guard, "The state that the test waits for was never reached.");
            await Task.Delay(100);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Processes and servers
    // ---------------------------------------------------------------------------------------

    /// <summary>One process's way to the database, which a test can cut or silence.</summary>
    private sealed class Link(FaultProxy proxy, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString => connectionString;
        public void Cut() => proxy.Cut();
        public void Freeze() => proxy.Freeze();
        public void Restore() => proxy.Restore();
        public ValueTask DisposeAsync() => proxy.DisposeAsync();
    }

    private Link LinkTo(Database database)
    {
        switch (database)
        {
            case Database.PostgreSql:
            {
                var postgreSql = new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString);
                var proxy = new FaultProxy(postgreSql.Host!, postgreSql.Port);
                (postgreSql.Host, postgreSql.Port) = (proxy.Host, proxy.Port);
                // For as long the driver waits for a silent host, also when it cancels a call. One that is cut off
                // refuses at once.
                postgreSql.Timeout = 60;
                return new Link(proxy, postgreSql.ConnectionString);
            }
            case Database.SqlServer:
            {
                var sqlServer = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString);
                var address = sqlServer.DataSource.Split(',');
                var proxy = new FaultProxy(address[0], int.Parse(address[1], CultureInfo.InvariantCulture));
                sqlServer.DataSource = $"{proxy.Host},{proxy.Port}";
                // Both would keep a process away from a database that is back, for up to a minute, whatever the
                // channel does: after failures the pool refuses to open connections, and a command on a broken
                // connection waits ten seconds between its own attempts to reconnect.
                sqlServer.PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock;
                sqlServer.ConnectRetryCount = 0;
                return new Link(proxy, sqlServer.ConnectionString);
            }
            default:
            {
                var mongoDb = new MongoUrlBuilder(Fixture.MongoDbConnectionString);
                var proxy = new FaultProxy(mongoDb.Server.Host, mongoDb.Server.Port);
                mongoDb.Server = new MongoServerAddress(proxy.Host, proxy.Port);
                // A call finds out that the server is away in seconds, not after half a minute.
                mongoDb.ServerSelectionTimeout = TimeSpan.FromSeconds(2);
                return new Link(proxy, mongoDb.ToString());
            }
        }
    }

    private static ServiceProvider StartProcess(
        Database database,
        Link link,
        string name,
        ConformanceRecoverySpy spy,
        TimeSpan? confirmationTimeout = null,
        TimeSpan? heartbeatTimeout = null,
        TimeSpan? drainTimeout = null)
    {
        // Rows that last for seconds instead of half a minute, so that an outage can be short.
        var rowsLast = heartbeatTimeout ?? TimeSpan.FromSeconds(8);
        // Not what is tested unless a test says so, and a loaded server may be slow to hand a response over.
        var confirmation = confirmationTimeout ?? TimeSpan.FromSeconds(20);
        var drain = drainTimeout ?? TimeSpan.FromSeconds(10);
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IConformanceRecoverySpy>(spy);
        var channel = services.AddAsyncResponse();
        switch (database)
        {
            case Database.PostgreSql:
                services.AddSingleton(_ => NpgsqlDataSource.Create(link.ConnectionString));
                channel.WithPostgreSqlChannel(options =>
                {
                    options.SchemaName = name;
                    options.NotificationChannel = $"{name}_channel";
                    options.SubscriberHeartbeatInterval = TimeSpan.FromSeconds(1);
                    options.SubscriberHeartbeatTimeout = rowsLast;
                    options.DeliveryConfirmationTimeout = confirmation;
                    options.DisposalDrainTimeout = drain;
                });
                break;
            case Database.SqlServer:
                channel.WithSqlServerChannel(options =>
                {
                    options.ConnectionString = link.ConnectionString;
                    options.SchemaName = name;
                    options.SubscriberHeartbeatInterval = TimeSpan.FromSeconds(1);
                    options.SubscriberHeartbeatTimeout = rowsLast;
                    options.DeliveryConfirmationTimeout = confirmation;
                    options.DisposalDrainTimeout = drain;
                });
                break;
            default:
                services.AddSingleton<IMongoClient>(_ => new MongoClient(link.ConnectionString));
                channel.WithMongoDbChannel(options =>
                {
                    options.DatabaseName = name;
                    options.SubscriberHeartbeatInterval = TimeSpan.FromSeconds(1);
                    options.SubscriberHeartbeatTimeout = rowsLast;
                    options.DeliveryConfirmationTimeout = confirmation;
                    options.DisposalDrainTimeout = drain;
                });
                break;
        }

        return services.BuildServiceProvider();
    }

    // ---------------------------------------------------------------------------------------
    // Past the links, which may be cut
    // ---------------------------------------------------------------------------------------

    private Task<long> LiveSubscriberRowsAsync(Database database, string name) => database switch
    {
        Database.PostgreSql => CountAsync(database, $"SELECT count(*) FROM \"{name}\".asyncresponse_channel_subscribers WHERE expires_at > clock_timestamp();"),
        Database.SqlServer => CountAsync(database, $"SELECT COUNT(*) FROM [{name}].asyncresponse_channel_subscribers WHERE expires_at > SYSUTCDATETIME();"),
        _ => CountDocumentsAsync(name, "asyncresponse_channel_subscribers", Builders<BsonDocument>.Filter.Gt("expires_at", DateTime.UtcNow))
    };

    /// <summary>The responses that are stored for "done": the one before it was for nobody, and is not stored.</summary>
    private Task<long> StoredResponsesAsync(Database database, string name) => database switch
    {
        Database.PostgreSql => CountAsync(database, $"SELECT count(*) FROM \"{name}\".asyncresponse_channel_messages;"),
        Database.SqlServer => CountAsync(database, $"SELECT COUNT(*) FROM [{name}].asyncresponse_channel_messages;"),
        _ => CountDocumentsAsync(name, "asyncresponse_channel_messages", Builders<BsonDocument>.Filter.Empty)
    };

    private async Task<long> CountAsync(Database database, string sql)
        => Convert.ToInt64(await ExecuteAsync(database, sql), CultureInfo.InvariantCulture);

    private async Task<long> CountDocumentsAsync(string name, string collection, FilterDefinition<BsonDocument> filter)
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        return await client.GetDatabase(name).GetCollection<BsonDocument>(collection).CountDocumentsAsync(filter);
    }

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
