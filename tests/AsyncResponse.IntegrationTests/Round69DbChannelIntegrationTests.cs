using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using System.Data.Common;
using System.Globalization;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 against real servers: a database channel after its database has been away. Two service
/// providers stand for two processes, the waiter's and the publisher's: they share nothing but the
/// database, and each reaches it through a <see cref="FaultProxy"/> of its own.
/// <para>
/// The other half, a response published while the waiter's predicate is busy for longer than the
/// confirmation timeout, is a contract of every channel:
/// <c>ChannelConformanceSuite.Contract_ResponseBehindABusyPredicate_CompletesTheWaiter</c>.
/// </para>
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69DbChannelIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    public enum Database
    {
        PostgreSql,
        SqlServer
    }

    // Rows that last for seconds instead of half a minute, so that the outage can be short. The publisher waits for
    // the difference between the two, in which the waiter's process has to get through again.
    private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan HeartbeatTimeout = TimeSpan.FromSeconds(12);

    // Not what is tested, and a loaded server may be slow to hand a response over.
    private static readonly TimeSpan ConfirmationTimeout = TimeSpan.FromSeconds(20);

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The database is away for longer than a waiter's row lasts, and the publisher's process gets through
    /// before the waiter's has renewed its row. The waiter is alive, so it gets the response, and its
    /// recovery callback does not run. Before: the publisher counted no waiter and ran the callback of one
    /// that was still waiting; without a callback it dropped the response, and the wait timed out.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql, true)]
    [InlineData(Database.PostgreSql, false)]
    [InlineData(Database.SqlServer, true)]
    [InlineData(Database.SqlServer, false)]
    public async Task ALiveWaiterWhoseRowLapsedInAnOutage_StillGetsItsResponse(Database database, bool withCallback)
    {
        var schema = $"itest_outage_{Guid.NewGuid():N}";
        var correlationId = NewId("outage");
        var spy = new ConformanceRecoverySpy();
        await using var waiterLink = LinkTo(database);
        await using var publisherLink = LinkTo(database);
        try
        {
            await using var waiterProcess = StartProcess(database, waiterLink, schema, spy);
            await using var publisherProcess = StartProcess(database, publisherLink, schema, spy);
            await using var waiter = await waiterProcess.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
                .CreateRecoverableResponseWaiter<ConformanceResult>(
                    correlationId,
                    withCallback ? CallTo(nameof(IConformanceRecoverySpy.OnResume), PlaceholderType.Payload) : null,
                    withCallback ? CallTo(nameof(IConformanceRecoverySpy.OnFailure), PlaceholderType.Exception) : null,
                    timeout: TimeSpan.FromMinutes(5));
            var publisher = publisherProcess.GetRequiredService<IAsyncResponsePublisher>();
            // The publisher's process has reached the database before.
            await publisher.SetResponse(new ConformanceResult(), NewId("nobody")).WaitAsync(HangGuard);

            // One delivery by the response transport, which delivers again for as long as the publish fails.
            async Task<bool> DeliverAsync()
            {
                try
                {
                    await publisher.SetResponse(
                        new ConformanceResult { Status = ConformanceStatus.Completed, Message = "done" },
                        correlationId).WaitAsync(HangGuard);
                    return true;
                }
                catch (Exception ex) when (ex is not TimeoutException)
                {
                    await Task.Delay(200);
                    return false;
                }
            }

            waiterLink.Cut();
            publisherLink.Cut();
            var guard = DateTime.UtcNow + HangGuard;
            do
            {
                Assert.False(await DeliverAsync(), "The publish succeeded although the database was cut off.");
                Assert.True(DateTime.UtcNow < guard, "The waiter's row did not lapse.");
            }
            while (await LiveSubscriberRowsAsync(database, schema) > 0);

            publisherLink.Restore();
            // After a failed login the SQL Server channel waits up to a second before the next one.
            await Task.Delay(TimeSpan.FromSeconds(1));
            // Without a callback the response is stored for the waiter at once. With one the same publish waits until
            // the waiter's row is back.
            var delivery = DeliverAsync();
            if (!withCallback)
                Assert.True(await delivery, "The response was refused although no callback can take it from its waiter.");
            await Task.Delay(TimeSpan.FromSeconds(1));
            Assert.Empty(spy.Resumed);

            waiterLink.Restore();
            Assert.True(await delivery, "The response was refused although its waiter was only cut off.");
            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
            Assert.Empty(spy.Resumed);
            Assert.Empty(spy.Failures);
        }
        finally
        {
            waiterLink.Restore();
            publisherLink.Restore();
            await DropSchemaAsync(database, schema);
        }
    }

    private static ReflectionCallDto CallTo(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IConformanceRecoverySpy).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument)]
    };

    // ---------------------------------------------------------------------------------------
    // Processes and servers
    // ---------------------------------------------------------------------------------------

    /// <summary>One process's way to the database, which a test can cut.</summary>
    private sealed class Link(FaultProxy proxy, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString => connectionString;
        public void Cut() => proxy.Cut();
        public void Restore() => proxy.Restore();
        public ValueTask DisposeAsync() => proxy.DisposeAsync();
    }

    private Link LinkTo(Database database)
    {
        if (database == Database.PostgreSql)
        {
            var postgreSql = new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString);
            var proxy = new FaultProxy(postgreSql.Host!, postgreSql.Port);
            (postgreSql.Host, postgreSql.Port) = (proxy.Host, proxy.Port);
            return new Link(proxy, postgreSql.ConnectionString);
        }
        else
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
    }

    private static ServiceProvider StartProcess(Database database, Link link, string schema, ConformanceRecoverySpy spy)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IConformanceRecoverySpy>(spy);
        var channel = services.AddAsyncResponse();
        if (database == Database.PostgreSql)
        {
            services.AddSingleton(_ => NpgsqlDataSource.Create(link.ConnectionString));
            channel.WithPostgreSqlChannel(options =>
            {
                options.SchemaName = schema;
                options.NotificationChannel = $"{schema}_channel";
                options.SubscriberHeartbeatInterval = HeartbeatInterval;
                options.SubscriberHeartbeatTimeout = HeartbeatTimeout;
                options.DeliveryConfirmationTimeout = ConfirmationTimeout;
            });
        }
        else
        {
            channel.WithSqlServerChannel(options =>
            {
                options.ConnectionString = link.ConnectionString;
                options.SchemaName = schema;
                options.SubscriberHeartbeatInterval = HeartbeatInterval;
                options.SubscriberHeartbeatTimeout = HeartbeatTimeout;
                options.DeliveryConfirmationTimeout = ConfirmationTimeout;
            });
        }

        return services.BuildServiceProvider();
    }
    private async Task<long> LiveSubscriberRowsAsync(Database database, string schema)
        => Convert.ToInt64(
            await ExecuteAsync(database, database == Database.PostgreSql
                ? $"SELECT count(*) FROM \"{schema}\".asyncresponse_channel_subscribers WHERE expires_at > clock_timestamp();"
                : $"SELECT COUNT(*) FROM [{schema}].asyncresponse_channel_subscribers WHERE expires_at > SYSUTCDATETIME();"),
            CultureInfo.InvariantCulture);

    private Task DropSchemaAsync(Database database, string schema)
        => ExecuteAsync(database, database == Database.PostgreSql
            ? $"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;"
            // SQL Server has no DROP SCHEMA ... CASCADE.
            : $"""
              DECLARE @drop nvarchar(max) = N'';
              SELECT @drop += N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';'
              FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = N'{schema}';
              SELECT @drop += N'DROP SEQUENCE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(q.name) + N';'
              FROM sys.sequences q JOIN sys.schemas s ON s.schema_id = q.schema_id WHERE s.name = N'{schema}';
              IF SCHEMA_ID(N'{schema}') IS NOT NULL
                  SET @drop += N'DROP SCHEMA ' + QUOTENAME(N'{schema}') + N';';
              EXEC sp_executesql @drop;
              """);

    /// <summary>Runs one statement past the links, which may be cut.</summary>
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
