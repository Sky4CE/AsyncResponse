using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Npgsql;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The stores behind the PostgreSQL, SQL Server and MongoDB channels against real servers: sessions on a
/// server that takes no writes, many hosts that create their waiters' rows again at the same time, the pages of
/// a long history, and who hears the notifications of a schema. <c>Round70DbChannelSqlTests</c> scripts its
/// servers; how the real ones answer, plan and lock is what these are for.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70DbChannelSqlIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(30);

    // ---------------------------------------------------------------------------------------
    // A server that takes no writes
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// What a failover behind one name leaves behind: a pooled session that stays on a read-only server, while new
    /// ones lead to a server that takes writes. Here a setting of the role makes the difference, which is read when
    /// a session starts. A process that only waits begins with the draw of a sequence number; it is refused once,
    /// and the next wait is registered on a new session. Without a way out all of them are refused for as long as
    /// the pool keeps the session.
    /// </summary>
    [Fact]
    public async Task PostgreSql_APooledSessionOnAFormerPrimary_IsLeftWithTheFirstRefusal()
    {
        await WithPostgreSqlSchemaAsync("former", async (schema, owner) =>
        {
            var options = Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema });
            await new PostgreSqlChannelSql(owner, options).EnsureCreatedAsync();
            var role = $"{schema}_role";
            await ExecutePostgreSqlAsync(owner, $"CREATE ROLE {role} LOGIN SUPERUSER PASSWORD 'pooled';");
            try
            {
                await ExecutePostgreSqlAsync(owner, $"ALTER ROLE {role} SET default_transaction_read_only = on;");
                await using var pool = NpgsqlDataSource.Create(
                    new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Username = role, Password = "pooled" }.ConnectionString);
                await (await pool.OpenConnectionAsync()).DisposeAsync(); // The session that stays.
                await ExecutePostgreSqlAsync(owner, $"ALTER ROLE {role} SET default_transaction_read_only = off;");
                var channel = new PostgreSqlChannelSql(pool, options);

                var refused = await Assert.ThrowsAsync<PostgresException>(() => channel.GetSubscriptionStartAsync(CancellationToken.None));
                Assert.Equal(PostgresErrorCodes.ReadOnlySqlTransaction, refused.SqlState);

                Assert.True((await channel.GetSubscriptionStartAsync(CancellationToken.None)).StartSeq > 0);
            }
            finally
            {
                await ExecutePostgreSqlAsync(owner, $"DROP ROLE {role};");
            }
        });
    }

    /// <summary>
    /// The questions whose answer ends a publish, put to a server that takes no writes: it answers none of them. That a
    /// waiter is there it may say, because the publish that follows is a write.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AServerWithoutWrites_AnswersNoQuestionThatEndsAPublish()
    {
        await WithPostgreSqlSchemaAsync("asked", async (schema, owner) =>
        {
            var options = Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema });
            var primary = new PostgreSqlChannelSql(owner, options);
            var stored = Guid.NewGuid();
            await primary.UpsertSubscriberAsync("somebody", Guid.NewGuid(), "host", Ttl, CancellationToken.None);
            await primary.SaveRecoveryStateAsync("somebody", new RecoveryState { CorrelationId = "somebody", RegistrationId = Guid.NewGuid() }, Ttl, CancellationToken.None);
            await primary.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None);
            await using var readOnly = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Options = "-c default_transaction_read_only=on" }.ConnectionString);
            var standby = new PostgreSqlChannelSql(readOnly, options);

            await AssertNoAnswerAsync(() => standby.CountActiveSubscribersAsync("nobody", CancellationToken.None), PostgreSqlChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => standby.LoadRecoveryStatesAsync("nobody", CancellationToken.None), PostgreSqlChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => standby.LoadRecoveryStatesAsync("somebody", CancellationToken.None), PostgreSqlChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => standby.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None), PostgreSqlChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => standby.MessageExistsAsync(stored, CancellationToken.None), PostgreSqlChannelSql.IsTransient);
            Assert.Equal(1, await standby.CountActiveSubscribersAsync("somebody", CancellationToken.None));

            Assert.Equal(0, await primary.CountActiveSubscribersAsync("nobody", CancellationToken.None));
            Assert.Empty(await primary.LoadRecoveryStatesAsync("nobody", CancellationToken.None));
            Assert.Single(await primary.LoadRecoveryStatesAsync("somebody", CancellationToken.None));
            Assert.False(await primary.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None));
            Assert.True(await primary.MessageExistsAsync(stored, CancellationToken.None));
        });
    }

    /// <inheritdoc cref="PostgreSql_AServerWithoutWrites_AnswersNoQuestionThatEndsAPublish"/>
    [Fact]
    public async Task SqlServer_ADatabaseWithoutWrites_AnswersNoQuestionThatEndsAPublish()
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            var primary = SqlServerStore(connectionString, "asking-before");
            var stored = Guid.NewGuid();
            await primary.UpsertSubscriberAsync("somebody", Guid.NewGuid(), "host", Ttl, CancellationToken.None);
            await primary.SaveRecoveryStateAsync("somebody", new RecoveryState { CorrelationId = "somebody", RegistrationId = Guid.NewGuid() }, Ttl, CancellationToken.None);
            await primary.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None);
            Assert.Equal(0, await primary.CountActiveSubscribersAsync("nobody", CancellationToken.None));
            Assert.Empty(await primary.LoadRecoveryStatesAsync("nobody", CancellationToken.None));
            Assert.Single(await primary.LoadRecoveryStatesAsync("somebody", CancellationToken.None));
            Assert.False(await primary.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None));
            Assert.True(await primary.MessageExistsAsync(stored, CancellationToken.None));
            await MakeReadOnlyAsync(connectionString);
            var secondary = SqlServerStore(connectionString, "asking-after", autoCreateSchema: false);

            await AssertNoAnswerAsync(() => secondary.CountActiveSubscribersAsync("nobody", CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.LoadRecoveryStatesAsync("nobody", CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.LoadRecoveryStatesAsync("somebody", CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.MessageExistsAsync(Guid.NewGuid(), CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.MessageExistsAsync(stored, CancellationToken.None), SqlServerChannelSql.IsTransient);
            Assert.Equal(1, await secondary.CountActiveSubscribersAsync("somebody", CancellationToken.None));

            // The first write of a registration, which every other statement here is behind.
            var refused = await Assert.ThrowsAsync<SqlException>(() => secondary.GetSubscriptionStartAsync(CancellationToken.None));
            Assert.Equal(3906, refused.Number);
        });
    }

    /// <summary>
    /// What a real server does with a write that finds no row. A read-only database refuses a write only when there is a row to
    /// change, so "no row" comes without an error, and the store has to ask whether it may be believed. The draw of a sequence
    /// number, a renewal and a registration always have something to write, and are refused (3906).
    /// </summary>
    [Fact]
    public async Task SqlServer_ADatabaseWithoutWrites_IsNotBelievedAboutARowThatAWriteDoesNotFind()
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            var registration = new RecoveryState { CorrelationId = "somebody", RegistrationId = Guid.NewGuid() };
            var stored = Guid.NewGuid();
            var primary = SqlServerStore(connectionString, "writing-before");
            await primary.GetSubscriptionStartAsync(CancellationToken.None); // The server keeps numbers in stock after the first draw.
            await primary.UpsertSubscriberAsync("somebody", registration.RegistrationId, "host", Ttl, CancellationToken.None);
            await primary.SaveRecoveryStateAsync("somebody", registration, Ttl, CancellationToken.None);
            await primary.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None);
            await MakeReadOnlyAsync(connectionString);
            var secondary = SqlServerStore(connectionString, "writing-after", autoCreateSchema: false);

            await AssertNoAnswerAsync(() => secondary.DeleteRecoveryStateAsync("somebody", Guid.NewGuid(), CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.DeleteSubscriberAsync("somebody", Guid.NewGuid(), CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => secondary.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None), SqlServerChannelSql.IsTransient);
            await AssertNoAnswerAsync(() => ScanAsync(secondary), SqlServerChannelSql.IsTransient);
            // It has the row, so there is nothing to insert. Whether the server or the store refuses that is all the same.
            var duplicate = await Record.ExceptionAsync(() => secondary.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None));
            Assert.True(duplicate is not null && SqlServerChannelSql.IsTransient(duplicate), $"The response counts as stored: {duplicate}");

            Func<Task>[] alwaysWrite =
            [
                () => secondary.TryClaimForDeliveryAsync(Guid.NewGuid(), CancellationToken.None),
                () => secondary.HeartbeatSubscribersAsync("host", [("nobody", Guid.NewGuid())], Ttl, CancellationToken.None),
                () => secondary.HeartbeatSubscribersAsync("host", [("somebody", registration.RegistrationId)], Ttl, CancellationToken.None),
                () => secondary.UpsertSubscriberAsync("nobody", Guid.NewGuid(), "host", Ttl, CancellationToken.None),
                () => secondary.SaveRecoveryStateAsync("somebody", registration, Ttl, CancellationToken.None),
                () => secondary.DeleteRecoveryStateAsync("somebody", registration.RegistrationId, CancellationToken.None)
            ];
            foreach (var write in alwaysWrite)
                Assert.Equal(3906, (await Assert.ThrowsAsync<SqlException>(write)).Number);

            // The same from a server that takes writes is believed.
            await ExecuteSqlServerAsync(
                Fixture.SqlServerConnectionString,
                $"ALTER DATABASE [{new SqlConnectionStringBuilder(connectionString).InitialCatalog}] SET READ_WRITE WITH ROLLBACK IMMEDIATE;");
            var again = SqlServerStore(connectionString, "writing-again");
            Assert.False(await again.DeleteRecoveryStateAsync("somebody", Guid.NewGuid(), CancellationToken.None));
            await again.DeleteSubscriberAsync("somebody", Guid.NewGuid(), CancellationToken.None);
            Assert.False(await again.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None));
            Assert.Equal(stored, (await again.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None)).Id);
            Assert.Equal(1, await ScanAsync(again));
            Assert.True(await again.TryClaimForRecoveryAsync(stored, CancellationToken.None));
            Assert.True(await again.DeleteRecoveryStateAsync("somebody", registration.RegistrationId, CancellationToken.None));
        });

        static async Task<int> ScanAsync(SqlServerChannelSql store)
        {
            var rows = 0;
            await foreach (var _ in store.ScanRecoveryStateJsonAsync(CancellationToken.None))
                rows++;
            return rows;
        }
    }

    /// <summary>PostgreSQL refuses a write as such, whether or not it would find a row, so none of them can come back with "no row".</summary>
    [Fact]
    public async Task PostgreSql_AServerWithoutWrites_RefusesAWriteThatWouldFindNoRow()
    {
        await WithPostgreSqlSchemaAsync("norow", async (schema, owner) =>
        {
            var options = Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema });
            var stored = Guid.NewGuid();
            await new PostgreSqlChannelSql(owner, options).InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None);
            await using var readOnly = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Options = "-c default_transaction_read_only=on" }.ConnectionString);
            var standby = new PostgreSqlChannelSql(readOnly, options);

            Func<Task>[] writes =
            [
                () => standby.DeleteRecoveryStateAsync("nobody", Guid.NewGuid(), CancellationToken.None),
                () => standby.DeleteSubscriberAsync("nobody", Guid.NewGuid(), CancellationToken.None),
                () => standby.TryClaimForRecoveryAsync(Guid.NewGuid(), CancellationToken.None),
                () => standby.TryClaimForDeliveryAsync(Guid.NewGuid(), CancellationToken.None),
                () => standby.HeartbeatSubscribersAsync("host", [("nobody", Guid.NewGuid())], Ttl, CancellationToken.None),
                () => standby.InsertMessageAsync(stored, "somebody", "\"x\"", Ttl, CancellationToken.None) // Is there already.
            ];
            foreach (var write in writes)
                Assert.Equal(PostgresErrorCodes.ReadOnlySqlTransaction, (await Assert.ThrowsAsync<PostgresException>(write)).SqlState);
        });
    }

    private static async Task AssertNoAnswerAsync(Func<Task> ask, Func<Exception, bool> isTransient)
    {
        var refused = await Record.ExceptionAsync(ask);
        Assert.True(refused is not null, "A server that takes no writes was believed.");
        Assert.True(isTransient(refused), refused.ToString());
        Assert.Contains("takes no writes", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Two processes: the waiter's is on the primary, and the publisher's still talks to a standby that has the tables but
    /// not the waiter's rows. Its publish fails, so the transport keeps the response, and the next delivery, by then to
    /// the primary, completes the waiter. Taken for "nobody waits", the response would be acknowledged and gone.
    /// </summary>
    [Fact]
    public async Task PostgreSql_APublisherOnAStandbyThatLags_DoesNotGiveTheResponseUp()
    {
        await WithPostgreSqlSchemaAsync("lags", async (schema, owner) =>
        {
            var behind = $"{schema}_b"; // The standby's state: another schema, on sessions that take no writes.
            try
            {
                await new PostgreSqlChannelSql(owner, Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = behind })).EnsureCreatedAsync();
                await using var primary = Process(Fixture.PostgreSqlConnectionString, schema);
                await using var standby = Process(
                    new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Options = "-c default_transaction_read_only=on" }.ConnectionString,
                    behind);

                await AssertTheResponseIsKeptAsync(primary, standby);
            }
            finally
            {
                await ExecutePostgreSqlAsync(owner, $"DROP SCHEMA IF EXISTS {behind} CASCADE;");
            }
        });

        static ServiceProvider Process(string connectionString, string schema)
        {
            var services = Services();
            services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
            services.AddAsyncResponse().WithPostgreSqlChannel(options => options.SchemaName = schema);
            return services.BuildServiceProvider();
        }
    }

    /// <inheritdoc cref="PostgreSql_APublisherOnAStandbyThatLags_DoesNotGiveTheResponseUp"/>
    [Fact]
    public async Task SqlServer_APublisherOnASecondaryThatLags_DoesNotGiveTheResponseUp()
    {
        await WithSqlServerDatabaseAsync(primaryDatabase => WithSqlServerDatabaseAsync(async secondaryDatabase =>
        {
            await SqlServerStore(secondaryDatabase, "lagging-before").EnsureCreatedAsync();
            await MakeReadOnlyAsync(secondaryDatabase);
            await using var primary = Process(primaryDatabase, autoCreateSchema: true);
            await using var secondary = Process(secondaryDatabase, autoCreateSchema: false);

            await AssertTheResponseIsKeptAsync(primary, secondary);
        }));

        static ServiceProvider Process(string connectionString, bool autoCreateSchema)
        {
            var services = Services();
            services.AddAsyncResponse().WithSqlServerChannel(options =>
            {
                options.ConnectionString = connectionString;
                options.AutoCreateSchema = autoCreateSchema;
            });
            return services.BuildServiceProvider();
        }
    }

    private static ServiceCollection Services()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        return services;
    }

    private static async Task AssertTheResponseIsKeptAsync(ServiceProvider primary, ServiceProvider standby)
    {
        var correlationId = NewId("standby");
        var response = new ConformanceResult { Status = ConformanceStatus.Completed, Message = "done" };
        await using var waiter = await primary.GetRequiredService<IRecoverableAsyncResponseSubscriber>()
            .CreateRecoverableResponseWaiter<ConformanceResult>(correlationId, null, null, timeout: TimeSpan.FromMinutes(5));

        var refused = await Record.ExceptionAsync(
            () => standby.GetRequiredService<IAsyncResponsePublisher>().SetResponse(response, correlationId).WaitAsync(DefaultTimeout));
        Assert.True(refused is not null, "The publish ended as if nobody were waiting, so the transport acknowledges the response.");
        Assert.Contains("takes no writes", refused.Message, StringComparison.Ordinal);
        Assert.False(waiter.ResponseTask.IsCompleted);

        await primary.GetRequiredService<IAsyncResponsePublisher>().SetResponse(response, correlationId).WaitAsync(DefaultTimeout);
        Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(DefaultTimeout)).Message);
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: many hosts, one table
    // ---------------------------------------------------------------------------------------

    /// <summary>What an outage that lasted longer than the rows of the waiters has left of them.</summary>
    public enum Rows
    {
        Gone,
        HalfGone,
        Expired
    }

    /// <summary>
    /// After such an outage all hosts write the rows of their waiters again at the same moment: eight of them with 1,000 waiters
    /// each, while new waiters register and other processes clean up. No statement that writes such a row ends as the victim
    /// of a deadlock (1205), and each waiter has a valid row afterwards. With range locks on the missing keys the hosts wait
    /// for each other in a circle, whatever the order of their rows: up to 40 calls failed in a round, and the last host had
    /// its rows back after up to 15 s.
    /// </summary>
    [Theory]
    [InlineData(Rows.Gone)]
    [InlineData(Rows.HalfGone)]
    [InlineData(Rows.Expired)]
    public async Task SqlServer_HostsThatAllCreateTheirRowsAgain_DoNotDeadlock(Rows left)
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            const int waitersPerHost = 1000;
            const int newWaitersPerHost = 10;
            var hosts = Enumerable.Range(0, 8).Select(host => SqlServerStore(connectionString, $"host-{host}")).ToArray();
            var others = Enumerable.Range(0, 4).Select(other => SqlServerStore(connectionString, $"other-{other}", pruneInterval: TimeSpan.Zero)).ToArray();
            foreach (var store in hosts.Concat(others))
                await store.EnsureCreatedAsync();
            var table = hosts[0].SubscriberTable;
            var waiters = hosts
                .Select(_ => Enumerable.Range(0, waitersPerHost).Select(_ => (Guid.NewGuid().ToString("N"), Guid.NewGuid())).ToArray())
                .ToArray();
            for (var host = 0; host < hosts.Length; host++) // One after the other, so that there are rows to lose.
                await hosts[host].HeartbeatSubscribersAsync($"host-{host}", waiters[host], Ttl, CancellationToken.None);

            for (var round = 0; round < 12; round++)
            {
                await ExecuteSqlServerAsync(connectionString, left switch
                {
                    Rows.Gone => $"DELETE FROM {table};",
                    Rows.HalfGone => $"DELETE FROM {table} WHERE CHECKSUM(registration_id) % 2 = 0;",
                    _ => $"UPDATE {table} SET expires_at = DATEADD(MINUTE, -1, SYSUTCDATETIME());"
                });

                var calls = new List<Task>();
                calls.AddRange(hosts.Select((host, index) => host.HeartbeatSubscribersAsync($"host-{index}", waiters[index], Ttl, CancellationToken.None)));
                calls.AddRange(hosts.SelectMany(host => Enumerable.Range(0, newWaitersPerHost).Select(
                    _ => host.UpsertSubscriberAsync(Guid.NewGuid().ToString("N"), Guid.NewGuid(), $"new-{round}", Ttl, CancellationToken.None))));
                calls.AddRange(others.Select(other => other.CountActiveSubscribersAsync("nobody", CancellationToken.None))); // Cleans up first.
                await Task.WhenAll(calls);

                Assert.Equal(hosts.Length * waitersPerHost, await ValidRowsAsync("host-%"));
                Assert.Equal(hosts.Length * newWaitersPerHost, await ValidRowsAsync($"new-{round}"));
            }

            Task<object?> ValidRowsAsync(string instances)
                => SqlServerScalarAsync(connectionString, $"SELECT COUNT(*) FROM {table} WHERE instance_id LIKE N'{instances}' AND expires_at > SYSUTCDATETIME();");
        });
    }

    /// <summary>
    /// What the missing range lock lets happen, forced on a real server: another statement of the same process, such as a
    /// heartbeat whose answer was lost, inserts the key after this one has looked for it. The insert is refused as a
    /// violation of the key (2627), and the statement is run again and renews the row that is there now.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_AWaitersRowThatAnotherStatementInsertsFirst_IsRenewed(bool heartbeat)
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            var store = SqlServerStore(connectionString, "second");
            await store.EnsureCreatedAsync();
            var (correlationId, registrationId) = (NewId("late"), Guid.NewGuid());
            await using var first = new SqlConnection(connectionString);
            await first.OpenAsync();
            await using var transaction = (SqlTransaction)await first.BeginTransactionAsync();
            // While this range is locked everybody can see that the key is missing, and nobody else can insert it.
            await RunFirstAsync($"SELECT 1 FROM {store.SubscriberTable} WITH (HOLDLOCK) WHERE correlation_id = N'{correlationId}' AND registration_id = '{registrationId}';");

            var second = heartbeat
                ? store.HeartbeatSubscribersAsync("second", [(correlationId, registrationId)], Ttl, CancellationToken.None)
                : store.UpsertSubscriberAsync(correlationId, registrationId, "second", Ttl, CancellationToken.None);
            var held = await PollAsync(
                async () => (int)(await SqlServerScalarAsync(connectionString, $"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id = {first.ServerProcessId};"))!,
                count => count > 0 || second.IsCompleted,
                DefaultTimeout);
            Assert.Equal(1, held); // It has looked, and waits with its insert.
            await RunFirstAsync(
                $"INSERT INTO {store.SubscriberTable} (correlation_id, registration_id, instance_id, expires_at) VALUES (N'{correlationId}', '{registrationId}', N'first', SYSUTCDATETIME());");
            await transaction.CommitAsync();
            await second.WaitAsync(DefaultTimeout);

            Assert.Equal(1, await SqlServerScalarAsync(connectionString, $"SELECT COUNT(*) FROM {store.SubscriberTable};"));
            Assert.Equal("second", await SqlServerScalarAsync(connectionString, $"SELECT instance_id FROM {store.SubscriberTable} WHERE expires_at > SYSUTCDATETIME();"));

            async Task RunFirstAsync(string sql)
            {
                await using var command = new SqlCommand(sql, first, transaction);
                await command.ExecuteNonQueryAsync();
            }
        });
    }

    /// <summary>
    /// A clean-up that the server ends in a deadlock does not get as far as the statements that take its settings back. The pool
    /// does it: whoever is given the session next, a heartbeat maybe, has neither the low priority nor the short lock timeout.
    /// </summary>
    [Fact]
    public async Task SqlServer_APooledSession_KeepsNoSettingOfACleanUpThatWasCutShort()
    {
        const string settings = "SELECT CONCAT(session_id, N'|', deadlock_priority, N'|', lock_timeout) FROM sys.dm_exec_sessions WHERE session_id = @@SPID;";
        var onlySession = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString) { ApplicationName = NewId("reset"), MaxPoolSize = 1 }.ConnectionString;

        var before = Assert.IsType<string>(await SqlServerScalarAsync(onlySession, settings));
        var cutShort = Assert.IsType<string>(await SqlServerScalarAsync(onlySession, $"SET LOCK_TIMEOUT 500; SET DEADLOCK_PRIORITY LOW; {settings}"));
        var next = Assert.IsType<string>(await SqlServerScalarAsync(onlySession, settings));

        Assert.EndsWith("|0|-1", before, StringComparison.Ordinal);
        Assert.EndsWith("|-5|500", cutShort, StringComparison.Ordinal);
        Assert.Equal(before, next); // The session's number is in it: it is the same one.
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: the pages of a long history
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// 5,000 consumed responses of one id, three to a tick of the clock, read page by page as the history pass does. The
    /// server looks at what it returns and hardly anything else, although the index of an earlier version is there as well:
    /// it stays while that version's hosts are replaced. Through that one alone it looks at some 200,000 documents and sorts them.
    /// </summary>
    [Fact]
    public async Task MongoDb_ThePagesOfALongHistory_CostWhatTheyReturn()
    {
        const int history = 5_000;
        const string collection = "asyncresponse_channel_messages";
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        var databaseName = $"itest_pages_{Guid.NewGuid():N}";
        var database = client.GetDatabase(databaseName);
        try
        {
            var messages = database.GetCollection<BsonDocument>(collection);
            await messages.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(
                new BsonDocument { ["correlation_id"] = 1, ["created_at"] = 1 },
                new CreateIndexOptions { Name = $"{collection}_correlation_created_idx" }));
            using var store = new MongoDbChannelStore(database, Options.Create(new MongoDbAsyncResponseChannelOptions()));
            await store.EnsureCreatedAsync();
            var start = DateTime.UtcNow.AddMinutes(-20);
            await messages.InsertManyAsync(Enumerable.Range(0, history).Select(index => new BsonDocument
            {
                ["_id"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                ["correlation_id"] = "history",
                ["envelope_json"] = $"\"{new string('x', 1_000)}\"",
                ["created_at"] = start.AddMilliseconds(index / 3 * 200),
                ["expires_at"] = DateTime.UtcNow.AddHours(1),
                ["acked_at"] = start.AddMilliseconds(index / 3 * 200 + 50),
                ["acked_seq"] = index + 1L,
                ["recovery_claimed"] = false
            }));

            await database.RunCommandAsync<BsonDocument>(new BsonDocument("profile", 2));
            var read = new List<Guid>();
            DateTimeOffset? after = null;
            Guid? afterId = null;
            while (true)
            {
                var page = await store.LoadMessagesAsync("history", new DateTimeOffset(start, TimeSpan.Zero).AddSeconds(-1), 64, after, afterId, CancellationToken.None);
                if (page.Count == 0)
                    break;
                read.AddRange(page.Select(message => message.Id));
                (after, afterId) = (page[^1].CreatedAtUtc, page[^1].Id);
            }

            await database.RunCommandAsync<BsonDocument>(new BsonDocument("profile", 0));
            var finds = await database.GetCollection<BsonDocument>("system.profile")
                .Find(new BsonDocument { ["ns"] = $"{databaseName}.{collection}", ["op"] = "query" })
                .ToListAsync();

            Assert.Equal(history, read.Distinct().Count());
            Assert.Equal(history, read.Count);
            Assert.InRange(finds.Count, history / 64, history / 64 + 2);
            Assert.All(finds, find => Assert.False(find.GetValue("hasSortStage", false).ToBoolean(), find["planSummary"].ToString()));
            Assert.InRange(finds.Sum(find => find["docsExamined"].ToInt64()), history, history + 3 * finds.Count);
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: who hears the notifications
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The hosts of a schema wake each other on a channel of their own. A tenant with another schema in the same database, who
    /// listens to the name that <c>public</c> has, does not learn the correlation ids of this one.
    /// </summary>
    [Fact]
    public async Task PostgreSql_TheNotificationsOfASchema_AreNotSentToTheOthers()
    {
        await WithPostgreSqlSchemaAsync("tenant", async (schema, dataSource) =>
        {
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema }));
            var correlationId = NewId("order");
            await channel.EnsureCreatedAsync();
            var heard = new ConcurrentQueue<string>();
            await using var tenant = await dataSource.OpenConnectionAsync();
            tenant.Notification += (_, notification) => heard.Enqueue(notification.Payload);
            await using (var listen = new NpgsqlCommand("LISTEN asyncresponse_channel_notify;", tenant))
                await listen.ExecuteNonQueryAsync();
            using var stop = new CancellationTokenSource();
            var listening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var woken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var host = channel.ExecuteListenAsync(
                payload =>
                {
                    if (payload == correlationId)
                        woken.TrySetResult();
                    return Task.CompletedTask;
                },
                stop.Token,
                () => listening.TrySetResult());
            try
            {
                await listening.Task.WaitAsync(DefaultTimeout);

                await channel.InsertMessageAsync(Guid.NewGuid(), correlationId, "\"x\"", Ttl, CancellationToken.None);
                await woken.Task.WaitAsync(DefaultTimeout);

                // Notifications come in the order in which they were committed, so nothing of the publish can follow this one.
                await ExecutePostgreSqlAsync(dataSource, $"NOTIFY asyncresponse_channel_notify, '{schema}';");
                using var guard = new CancellationTokenSource(DefaultTimeout);
                while (!heard.Contains(schema))
                    await tenant.WaitAsync(guard.Token);
                Assert.DoesNotContain(correlationId, heard);
            }
            finally
            {
                await stop.CancelAsync();
                await host.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing); // Ends as cancelled.
            }
        });
    }

    // ---------------------------------------------------------------------------------------
    // Servers
    // ---------------------------------------------------------------------------------------

    private static async Task ExecutePostgreSqlAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    // The name leaves room for the endings that tests put behind it (63 characters are the limit).
    private async Task WithPostgreSqlSchemaAsync(string prefix, Func<string, NpgsqlDataSource, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        await using var dataSource = NpgsqlDataSource.Create(Fixture.PostgreSqlConnectionString);
        try
        {
            await body(schema, dataSource);
        }
        finally
        {
            await ExecutePostgreSqlAsync(dataSource, $"DROP SCHEMA IF EXISTS {schema} CASCADE;");
        }
    }

    /// <summary>A store with a pool of its own: SqlClient keeps one per connection string.</summary>
    private static SqlServerChannelSql SqlServerStore(string connectionString, string pool, bool autoCreateSchema = true, TimeSpan? pruneInterval = null)
    {
        var options = new SqlServerAsyncResponseChannelOptions
        {
            ConnectionString = new SqlConnectionStringBuilder(connectionString) { ApplicationName = pool }.ConnectionString,
            AutoCreateSchema = autoCreateSchema
        };
        options.PruneInterval = pruneInterval ?? options.PruneInterval;
        return new(Options.Create(options));
    }

    /// <summary>A database of its own, because being read-only and being locked are matters of a whole database.</summary>
    private async Task WithSqlServerDatabaseAsync(Func<string, Task> body)
    {
        var database = $"ar_round70_{Guid.NewGuid():N}";
        await ExecuteSqlServerAsync(Fixture.SqlServerConnectionString, $"CREATE DATABASE [{database}];");
        try
        {
            await body(new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString) { InitialCatalog = database }.ConnectionString);
        }
        finally
        {
            await ExecuteSqlServerAsync(
                Fixture.SqlServerConnectionString,
                $"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];");
        }
    }

    private Task MakeReadOnlyAsync(string connectionString)
        => ExecuteSqlServerAsync(
            Fixture.SqlServerConnectionString,
            $"ALTER DATABASE [{new SqlConnectionStringBuilder(connectionString).InitialCatalog}] SET READ_ONLY WITH ROLLBACK IMMEDIATE;");

    private static async Task ExecuteSqlServerAsync(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> SqlServerScalarAsync(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return await command.ExecuteScalarAsync();
    }
}
