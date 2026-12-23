using System.Diagnostics;
using System.Globalization;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69 against real servers, for what the scripted ones of <c>Round69DbChannelSqlTests</c> cannot
/// prove: how many pages a poll reads, whom a prune and a heartbeat make wait, how many plans a
/// statement leaves behind, what a role with data rights only can do, which errors a read-only server
/// really answers with, and how soon a channel notices a server that is back or a stream that is silent.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69DbChannelSqlIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private const int History = 5_000;
    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(30);

    // The drivers' command timeout is 30 s: a statement that waits for somebody's lock takes that long.
    private static readonly TimeSpan LongerThanAnyWait = TimeSpan.FromSeconds(10);
    private static readonly Guid LastMessageId = new("ffffffff-ffff-ffff-ffff-ffffffffffff");

    // ---------------------------------------------------------------------------------------
    // The poll
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// One id has kept 5,000 consumed messages among 20,000 of other ids. A poll that has seen them all
    /// reads a handful of pages, on its first executions as well as later, when the server has a plan
    /// for any parameters. Before: every such poll read all 5,000 rows (737 blocks).
    /// </summary>
    [Fact]
    public async Task PostgreSql_APoll_ReadsWhatIsNew_NotTheRetainedHistory()
    {
        await WithPostgreSqlSchemaAsync("poll", async (schema, dataSource) =>
        {
            // The table is touched by one session alone. A session reports what it has read when it likes,
            // up to ten seconds later, unless it is told to; and only its own statements may count.
            var single = new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { MaxPoolSize = 1 };
            await using var polling = NpgsqlDataSource.Create(single.ConnectionString);
            var channel = new PostgreSqlChannelSql(polling, Options.Create(PostgreSqlChannelOptions(schema)));
            await channel.EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(polling, $"ALTER TABLE {channel.MessageTable} SET (autovacuum_enabled = false);");
            await SeedAsync("gen_random_uuid()::text", 20_000);
            await SeedAsync("'history'", History);
            await ExecutePostgreSqlAsync(polling, $"ANALYZE {channel.MessageTable};");
            var newest = new DateTimeOffset((DateTime)(await PostgreSqlScalarAsync(polling, $"SELECT max(created_at) FROM {channel.MessageTable} WHERE correlation_id = 'history';"))!);

            const int polls = 20;
            var before = await BlocksReadAsync();
            // What the sweep sends once it has seen everything: the last tick again.
            for (var poll = 0; poll < polls; poll++)
                Assert.Single(await channel.LoadMessagesAsync("history", newest.AddHours(-1), 64, newest.AddTicks(-1), LastMessageId, CancellationToken.None));
            Assert.InRange(await BlocksReadAsync() - before, polls, 99 * polls);

            Task SeedAsync(string correlationId, int rows) => ExecutePostgreSqlAsync(
                polling,
                $"""
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at, acked_at, acked_seq)
                SELECT gen_random_uuid(), {correlationId}, repeat('x', 1000), now() - interval '30 minutes' + n * interval '1 millisecond',
                       now() + interval '1 hour', now(), n
                FROM generate_series(1, {rows}) AS n;
                """);

            async Task<long> BlocksReadAsync()
            {
                await ExecutePostgreSqlAsync(polling, "SELECT pg_stat_force_next_flush();");
                return Convert.ToInt64(
                    await PostgreSqlScalarAsync(
                        dataSource,
                        $"""
                        SELECT heap_blks_read + heap_blks_hit + idx_blks_read + idx_blks_hit
                        FROM pg_statio_user_tables WHERE schemaname = '{schema}' AND relname = 'asyncresponse_channel_messages';
                        """),
                    CultureInfo.InvariantCulture);
            }
        });
    }

    /// <summary>
    /// The SQL Server half, where the server preferred to scan the whole table, bound or no bound.
    /// Before: 8,708 pages for the poll and for each page of the history.
    /// </summary>
    [Fact]
    public async Task SqlServer_APoll_ReadsWhatIsNew_NotTheRetainedHistory()
    {
        await WithSqlServerSchemaAsync("poll", async schema =>
        {
            var channel = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await channel.EnsureCreatedAsync();
            await SeedAsync("LOWER(CONVERT(nvarchar(36), NEWID()))", 20_000);
            await SeedAsync("N'history'", History);
            await ExecuteSqlServerAsync($"UPDATE STATISTICS {channel.MessageTable};");
            var newest = new DateTimeOffset((DateTime)(await SqlServerScalarAsync($"SELECT MAX(created_at) FROM {channel.MessageTable} WHERE correlation_id = N'history';"))!, TimeSpan.Zero);

            // What the sweep sends once it has seen everything: the last tick again.
            Assert.Single(await channel.LoadMessagesAsync("history", newest.AddHours(-1), 64, newest.AddTicks(-1), LastMessageId, CancellationToken.None));
            var caughtUp = await PagesReadAsync();
            Assert.InRange(caughtUp, 1, 99);

            var ids = await ReadPagesAsync((after, afterId) => LoadAsync(channel, "history", newest.AddHours(-1), 64, after, afterId), 64);
            Assert.Equal(History, ids.Count);
            Assert.InRange(await PagesReadAsync() - caughtUp, 1, 3 * History);

            Task SeedAsync(string correlationId, int rows) => ExecuteSqlServerAsync(
                $"""
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at, acked_at, acked_seq)
                SELECT NEWID(), {correlationId}, REPLICATE(N'x', 1000), DATEADD(MILLISECOND, n, DATEADD(MINUTE, -30, SYSUTCDATETIME())),
                       DATEADD(HOUR, 1, SYSUTCDATETIME()), SYSUTCDATETIME(), n
                FROM (SELECT TOP ({rows}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_columns a CROSS JOIN sys.all_columns b) AS numbers;
                """);

            // Every poll so far: the schema's name is in the text of its statements and of nobody else's.
            async Task<long> PagesReadAsync() => Convert.ToInt64(
                await SqlServerScalarAsync(
                    $"""
                    SELECT SUM(qs.total_logical_reads)
                    FROM sys.dm_exec_query_stats qs CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
                    WHERE CHARINDEX(N'{schema}', st.text) > 0 AND CHARINDEX(N'created_at >= @since', st.text) > 0 AND CHARINDEX(N'dm_exec_query_stats', st.text) = 0;
                    """),
                CultureInfo.InvariantCulture);
        });
    }

    /// <summary>
    /// Pages cut through messages of one clock tick lose none and repeat none, and come in the order of
    /// the table's own <c>ORDER BY created_at, id</c>, however the statement gets there.
    /// </summary>
    [Fact]
    public async Task PostgreSql_Pages_KeepTheirOrderAcrossEqualTimestamps()
    {
        await WithPostgreSqlSchemaAsync("order", async (schema, dataSource) =>
        {
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema)));
            await channel.EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(
                dataSource,
                $"""
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at)
                SELECT gen_random_uuid(), 'corr', '"x"', date_trunc('second', now()) + (n / 7) * interval '1 millisecond', now() + interval '1 hour'
                FROM generate_series(0, 99) AS n;
                """);
            var ordered = new List<Guid>();
            await using (var connection = await dataSource.OpenConnectionAsync())
            await using (var command = new NpgsqlCommand($"SELECT id FROM {channel.MessageTable} ORDER BY created_at, id;", connection))
            await using (var reader = await command.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                    ordered.Add(reader.GetGuid(0));
            }

            foreach (var pageSize in new[] { 1, 5, 7, 64 })
                Assert.Equal(ordered, await ReadPagesAsync((after, afterId) => LoadAsync(channel, "corr", DateTimeOffset.UtcNow.AddHours(-1), pageSize, after, afterId), pageSize));
        });
    }

    /// <inheritdoc cref="PostgreSql_Pages_KeepTheirOrderAcrossEqualTimestamps"/>
    [Fact]
    public async Task SqlServer_Pages_KeepTheirOrderAcrossEqualTimestamps()
    {
        await WithSqlServerSchemaAsync("order", async schema =>
        {
            var channel = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await channel.EnsureCreatedAsync();
            await ExecuteSqlServerAsync(
                $"""
                DECLARE @start datetime2 = SYSUTCDATETIME();
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at)
                SELECT NEWID(), N'corr', N'"x"', DATEADD(MILLISECOND, n / 7, @start), DATEADD(HOUR, 1, @start)
                FROM (SELECT TOP (100) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_columns) AS numbers;
                """);
            var ordered = new List<Guid>();
            await using (var connection = new SqlConnection(Fixture.SqlServerConnectionString))
            {
                await connection.OpenAsync();
                await using var command = new SqlCommand($"SELECT id FROM {channel.MessageTable} ORDER BY created_at, id;", connection);
                await using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                    ordered.Add(reader.GetGuid(0));
            }

            foreach (var pageSize in new[] { 1, 5, 7, 64 })
                Assert.Equal(ordered, await ReadPagesAsync((after, afterId) => LoadAsync(channel, "corr", DateTimeOffset.UtcNow.AddHours(-1), pageSize, after, afterId), pageSize));
        });
    }

    private static async Task<List<(Guid Id, DateTimeOffset CreatedAt)>> LoadAsync(PostgreSqlChannelSql channel, string correlationId, DateTimeOffset since, int pageSize, DateTimeOffset? after, Guid? afterId)
        => [.. (await channel.LoadMessagesAsync(correlationId, since, pageSize, after, afterId, CancellationToken.None)).Select(message => (message.Id, message.CreatedAtUtc))];

    private static async Task<List<(Guid Id, DateTimeOffset CreatedAt)>> LoadAsync(SqlServerChannelSql channel, string correlationId, DateTimeOffset since, int pageSize, DateTimeOffset? after, Guid? afterId)
        => [.. (await channel.LoadMessagesAsync(correlationId, since, pageSize, after, afterId, CancellationToken.None)).Select(message => (message.Id, message.CreatedAtUtc))];

    /// <summary>Reads page after page from the start, as the sweep does, and returns the ids in the order they came.</summary>
    private static async Task<List<Guid>> ReadPagesAsync(Func<DateTimeOffset?, Guid?, Task<List<(Guid Id, DateTimeOffset CreatedAt)>>> load, int pageSize)
    {
        var ids = new List<Guid>();
        DateTimeOffset? after = null;
        Guid? afterId = null;
        while (true)
        {
            var page = await load(after, afterId);
            Assert.InRange(page.Count, 0, pageSize);
            ids.AddRange(page.Select(message => message.Id));
            if (page.Count < pageSize)
                return ids;
            (afterId, after) = page[^1];
        }
    }

    // ---------------------------------------------------------------------------------------
    // The prunes
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Somebody's open transaction holds one expired message. A publish, whose prune meets it, is not
    /// held up, and the other expired message is pruned. Before: the publish took the whole command
    /// timeout, and so did the next one.
    /// </summary>
    [Fact]
    public async Task PostgreSql_APublish_DoesNotWaitForAnExpiredRowSomebodyHolds()
    {
        await WithPostgreSqlSchemaAsync("prune", async (schema, dataSource) =>
        {
            var options = PostgreSqlChannelOptions(schema);
            options.PruneInterval = TimeSpan.Zero;
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(options));
            var (held, free) = (Guid.NewGuid(), Guid.NewGuid());
            await channel.InsertMessageAsync(held, "old", "\"old\"", Retention, CancellationToken.None);
            await channel.InsertMessageAsync(free, "old", "\"old\"", Retention, CancellationToken.None);
            await ExecutePostgreSqlAsync(dataSource, $"UPDATE {channel.MessageTable} SET expires_at = now() - interval '1 minute';");

            await using var holder = await dataSource.OpenConnectionAsync();
            await using var transaction = await holder.BeginTransactionAsync();
            await using (var hold = new NpgsqlCommand($"UPDATE {channel.MessageTable} SET acked_seq = 1 WHERE id = '{held}';", holder, transaction))
                Assert.Equal(1, await hold.ExecuteNonQueryAsync());

            var startedAt = Stopwatch.GetTimestamp();
            await channel.InsertMessageAsync(Guid.NewGuid(), "new", "\"new\"", Retention, CancellationToken.None);
            var took = Stopwatch.GetElapsedTime(startedAt);
            await transaction.RollbackAsync();

            Assert.True(took < LongerThanAnyWait, $"The publish took {took}.");
            Assert.Equal(held, await PostgreSqlScalarAsync(dataSource, $"SELECT id FROM {channel.MessageTable} WHERE expires_at <= now();"));
        });
    }

    /// <summary>
    /// The SQL Server half. A row being deleted is locked in every index and is skipped; one that is
    /// merely updated may be found through an index entry nobody holds, and then the wait for the row
    /// itself has to be short.
    /// </summary>
    [Theory]
    [InlineData("DELETE FROM {0} WHERE id = '{1}';", true)]
    [InlineData("UPDATE {0} SET acked_seq = 1 WHERE id = '{1}';", false)]
    public async Task SqlServer_APublish_DoesNotWaitForAnExpiredRowSomebodyHolds(string statement, bool prunesTheOther)
    {
        await WithSqlServerSchemaAsync("prune", async schema =>
        {
            var options = SqlServerChannelOptions(schema);
            options.PruneInterval = TimeSpan.Zero;
            var channel = new SqlServerChannelSql(Options.Create(options));
            // Below every id a publish draws: the insert's own check locks the range up to the next id, and
            // that must not be the one that is held.
            var (held, free) = (new Guid("00000000-0000-0000-0000-000000000001"), new Guid("00000000-0000-0000-0000-000000000002"));
            await channel.InsertMessageAsync(held, "old", "\"old\"", Retention, CancellationToken.None);
            await channel.InsertMessageAsync(free, "old", "\"old\"", Retention, CancellationToken.None);
            await ExecuteSqlServerAsync($"UPDATE {channel.MessageTable} SET expires_at = DATEADD(MINUTE, -1, SYSUTCDATETIME());");

            await using var holder = new SqlConnection(Fixture.SqlServerConnectionString);
            await holder.OpenAsync();
            await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync();
            await using (var hold = new SqlCommand(string.Format(CultureInfo.InvariantCulture, statement, channel.MessageTable, held), holder, transaction))
                Assert.Equal(1, await hold.ExecuteNonQueryAsync());

            var startedAt = Stopwatch.GetTimestamp();
            await channel.InsertMessageAsync(Guid.NewGuid(), "new", "\"new\"", Retention, CancellationToken.None);
            var took = Stopwatch.GetElapsedTime(startedAt);
            await transaction.RollbackAsync();

            Assert.True(took < LongerThanAnyWait, $"The publish took {took}.");
            if (prunesTheOther)
                Assert.Equal(held, await SqlServerScalarAsync($"SELECT id FROM {channel.MessageTable} WHERE expires_at <= SYSUTCDATETIME();"));
        });
    }

    /// <summary>
    /// The registration of a host that crashed expires, and nobody asks for its id again. The next lookup
    /// or registration of any id on another host removes it. Before: only the watchdog's scan did.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_AnotherIdsOperation_RemovesTheExpiredRegistrationOfACrashedHost(bool lookup)
    {
        await WithPostgreSqlSchemaAsync("orphan", async (schema, dataSource) =>
        {
            var crashed = new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema)));
            await crashed.SaveRecoveryStateAsync("crashed", Registration("crashed"), Retention, CancellationToken.None);
            await ExecutePostgreSqlAsync(dataSource, $"UPDATE {crashed.RecoveryTable} SET expires_at = now() - interval '1 minute';");

            var survivor = new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema)));
            if (lookup)
                Assert.Empty(await survivor.LoadRecoveryStatesAsync("another", CancellationToken.None));
            else
                await survivor.SaveRecoveryStateAsync("another", Registration("another"), Retention, CancellationToken.None);

            Assert.Equal(0L, await PostgreSqlScalarAsync(dataSource, $"SELECT count(*) FROM {crashed.RecoveryTable} WHERE correlation_id = 'crashed';"));
        });
    }

    /// <inheritdoc cref="PostgreSql_AnotherIdsOperation_RemovesTheExpiredRegistrationOfACrashedHost"/>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_AnotherIdsOperation_RemovesTheExpiredRegistrationOfACrashedHost(bool lookup)
    {
        await WithSqlServerSchemaAsync("orphan", async schema =>
        {
            var crashed = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await crashed.SaveRecoveryStateAsync("crashed", Registration("crashed"), Retention, CancellationToken.None);
            await ExecuteSqlServerAsync($"UPDATE {crashed.RecoveryTable} SET expires_at = DATEADD(MINUTE, -1, SYSUTCDATETIME());");

            var survivor = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            if (lookup)
                Assert.Empty(await survivor.LoadRecoveryStatesAsync("another", CancellationToken.None));
            else
                await survivor.SaveRecoveryStateAsync("another", Registration("another"), Retention, CancellationToken.None);

            Assert.Equal(0, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {crashed.RecoveryTable} WHERE correlation_id = N'crashed';"));
        });
    }

    private static RecoveryState Registration(string correlationId) => new() { CorrelationId = correlationId, RegistrationId = Guid.NewGuid() };

    // ---------------------------------------------------------------------------------------
    // SQL Server: plans and locks
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// 200 responses that differ in length only, and heartbeats of 1 to 50 waiters. Before: a plan per
    /// length (200 plans, 22 MB) and one per number of waiters.
    /// </summary>
    [Fact]
    public async Task SqlServer_OneStatement_LeavesOnePlan()
    {
        await WithSqlServerSchemaAsync("plans", async schema =>
        {
            var channel = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            for (var length = 1; length <= 200; length++)
                await channel.InsertMessageAsync(Guid.NewGuid(), new string('c', length), $"\"{new string('x', 20 * length)}\"", Retention, CancellationToken.None);
            for (var waiters = 1; waiters <= 50; waiters++)
            {
                var live = Enumerable.Range(0, waiters).Select(index => (new string('c', index + 1), Guid.NewGuid())).ToList();
                await channel.HeartbeatSubscribersAsync(new string('h', waiters), live, Retention, CancellationToken.None);
            }

            // Two are allowed for each: a plan may be compiled again after the table's statistics changed.
            Assert.InRange(await PlansAsync("OUTPUT inserted.created_at"), 1, 2);
            Assert.InRange(await PlansAsync("OPTION (LOOP JOIN)"), 1, 2 * 3);

            async Task<int> PlansAsync(string fragment) => (int)(await SqlServerScalarAsync(
                $"""
                SELECT COUNT(*)
                FROM sys.dm_exec_cached_plans cp CROSS APPLY sys.dm_exec_sql_text(cp.plan_handle) st
                WHERE cp.cacheobjtype = N'Compiled Plan' AND CHARINDEX(N'{schema}', st.text) > 0
                  AND CHARINDEX(N'{fragment}', st.text) > 0 AND CHARINDEX(N'dm_exec_cached_plans', st.text) = 0;
                """))!;
        });
    }

    /// <summary>
    /// A host with 900 waiters renews their rows among 5,000 of other hosts, and is stopped half way by
    /// somebody who holds one of them. A waiter that registers on another host meanwhile is not held up.
    /// Before: the statement was joined to a scan of the whole table, and under HOLDLOCK that locks every
    /// row, or the table.
    /// </summary>
    [Fact]
    public async Task SqlServer_TheHeartbeatOfABusyHost_DoesNotHoldUpARegistrationOnAnother()
    {
        await WithSqlServerSchemaAsync("heartbeat", async schema =>
        {
            var busy = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await busy.EnsureCreatedAsync();
            var elsewhere = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await elsewhere.EnsureCreatedAsync();
            await ExecuteSqlServerAsync(
                $"""
                INSERT INTO {busy.SubscriberTable} (correlation_id, registration_id, instance_id, expires_at)
                SELECT LOWER(CONVERT(nvarchar(36), NEWID())), NEWID(), N'other-host', DATEADD(HOUR, 1, SYSUTCDATETIME())
                FROM (SELECT TOP (5000) 1 AS n FROM sys.all_columns a CROSS JOIN sys.all_columns b) AS numbers;
                """);
            var waiters = Enumerable.Range(0, 900).Select(_ => (CorrelationId: Guid.NewGuid().ToString(), RegistrationId: Guid.NewGuid())).ToList();
            await busy.HeartbeatSubscribersAsync("busy-host", waiters, Retention, CancellationToken.None);
            await ExecuteSqlServerAsync($"UPDATE STATISTICS {busy.SubscriberTable};");

            // The last of its rows, so that whatever the statement locks in key order it has locked by then.
            var held = waiters.Select(waiter => waiter.CorrelationId).Max(StringComparer.Ordinal)!;
            await using var holder = new SqlConnection(Fixture.SqlServerConnectionString);
            await holder.OpenAsync();
            await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync();
            await using (var hold = new SqlCommand($"UPDATE {busy.SubscriberTable} SET instance_id = N'held' WHERE correlation_id = N'{held}';", holder, transaction))
                Assert.Equal(1, await hold.ExecuteNonQueryAsync());
            var heartbeat = busy.HeartbeatSubscribersAsync("busy-host", waiters, Retention, CancellationToken.None);
            var blocked = await PollAsync(
                async () => (int)(await SqlServerScalarAsync($"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id = {holder.ServerProcessId};"))!,
                count => count > 0 || heartbeat.IsCompleted,
                DefaultTimeout);
            Assert.Equal(1, blocked);

            // Each new row belongs right in front of a row of the other hosts, which the heartbeat has no business with.
            var neighbours = new List<string>();
            await using (var connection = new SqlConnection(Fixture.SqlServerConnectionString))
            {
                await connection.OpenAsync();
                await using var command = new SqlCommand(
                    $"SELECT TOP (20) correlation_id FROM {busy.SubscriberTable} WITH (READUNCOMMITTED) WHERE instance_id = N'other-host' AND correlation_id < N'{held}' ORDER BY registration_id;",
                    connection);
                await using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                    neighbours.Add(reader.GetString(0));
            }

            var registering = Task.WhenAll(neighbours.Select(
                neighbour => elsewhere.UpsertSubscriberAsync(neighbour[..^1], Guid.NewGuid(), "another-host", Retention, CancellationToken.None)));
            var registered = await Task.WhenAny(registering, Task.Delay(LongerThanAnyWait)) == registering;
            var stillRunning = !heartbeat.IsCompleted;
            await transaction.RollbackAsync();
            await heartbeat;
            await registering;

            Assert.Equal(20, neighbours.Count);
            Assert.True(stillRunning, "The heartbeat was over before the registrations were judged.");
            Assert.True(registered, "The registrations waited for the heartbeat of another host.");
        });
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: starting, and the rights that takes
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The rights docs/postgresql.md lists are enough to run the channel on a complete schema, whether or
    /// not it may create one. Before: with the default options every operation of such a role failed with
    /// "permission denied for database", although nothing had to be created.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_ARoleWithDataRightsOnly_RunsTheChannel(bool autoCreateSchema)
    {
        await WithPostgreSqlRoleAsync(async (schema, owner, role, asRole) =>
        {
            await new PostgreSqlChannelSql(owner, Options.Create(PostgreSqlChannelOptions(schema))).EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(owner, DocumentedGrants().Replace("SCHEMA public", $"SCHEMA {schema}", StringComparison.Ordinal).Replace("public.", $"{schema}.", StringComparison.Ordinal).Replace("app_user", role, StringComparison.Ordinal));
            var options = PostgreSqlChannelOptions(schema);
            options.AutoCreateSchema = autoCreateSchema;
            options.PruneInterval = TimeSpan.Zero;
            var channel = new PostgreSqlChannelSql(asRole, Options.Create(options));

            await UseEveryChannelTableAsync(channel);

            // The clean-up never fails the operation it rides on, so a right it lacks shows only in what it leaves.
            await ExecutePostgreSqlAsync(owner, $"UPDATE {channel.MessageTable} SET expires_at = now() - interval '1 minute';");
            await channel.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Retention, CancellationToken.None);
            Assert.Equal(1L, await PostgreSqlScalarAsync(owner, $"SELECT count(*) FROM {channel.MessageTable};"));
        });
    }

    /// <summary>
    /// A forgotten GRANT is PostgreSQL's own "permission denied for …", which names the object. Before:
    /// the store reported the column <c>acked_seq</c> as missing and asked for a migration, or ran an
    /// ALTER TABLE of its own and failed with "must be owner of table".
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_AForgottenGrant_IsReportedAsOne(bool autoCreateSchema)
    {
        await WithPostgreSqlRoleAsync(async (schema, owner, role, asRole) =>
        {
            await new PostgreSqlChannelSql(owner, Options.Create(PostgreSqlChannelOptions(schema))).EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(owner, $"GRANT USAGE ON SCHEMA {schema} TO {role};");
            var options = PostgreSqlChannelOptions(schema);
            options.AutoCreateSchema = autoCreateSchema;
            var channel = new PostgreSqlChannelSql(asRole, Options.Create(options));

            var failure = await Assert.ThrowsAsync<PostgresException>(() => channel.CountActiveSubscribersAsync("corr", CancellationToken.None));

            Assert.Equal("42501", failure.SqlState);
            Assert.Contains("asyncresponse_channel_subscribers", failure.Message, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A role that may create in its own schema, but not in the database, creates the channel's tables.
    /// Before: CREATE SCHEMA IF NOT EXISTS was refused although the schema was there.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARoleThatMayCreateInItsSchema_CreatesTheChannel()
    {
        await WithPostgreSqlRoleAsync(async (schema, owner, role, asRole) =>
        {
            await ExecutePostgreSqlAsync(owner, $"CREATE SCHEMA {schema};");
            await ExecutePostgreSqlAsync(owner, $"GRANT USAGE, CREATE ON SCHEMA {schema} TO {role};");
            var channel = new PostgreSqlChannelSql(asRole, Options.Create(PostgreSqlChannelOptions(schema)));

            await UseEveryChannelTableAsync(channel);
        });
    }

    /// <summary>
    /// Another host is busy with the schema's DDL and holds its lock. A host that starts on a complete
    /// schema has nothing to do there. Before: it waited 5 s for the lock, lost, and refused every channel
    /// operation for the next 30 to 60 s; a large fleet that starts together does that to itself.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AStartOnACompleteSchema_DoesNotQueueForTheSchemasLock()
    {
        await WithPostgreSqlSchemaAsync("fleet", async (schema, dataSource) =>
        {
            await new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema))).EnsureCreatedAsync();
            await using var busy = await dataSource.OpenConnectionAsync();
            await using var transaction = await busy.BeginTransactionAsync();
            await using (var hold = new NpgsqlCommand($"SELECT pg_advisory_xact_lock({PostgreSqlChannelSql.SchemaAdvisoryLockKey(schema)});", busy, transaction))
                await hold.ExecuteNonQueryAsync();

            var hosts = Enumerable.Range(0, 20).Select(_ => new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema)))).ToArray();
            await Task.WhenAll(hosts.Select(host => host.EnsureCreatedAsync()));

            Assert.All(await Task.WhenAll(hosts.Select(host => host.CountActiveSubscribersAsync("corr", CancellationToken.None))), count => Assert.Equal(0, count));
        });
    }

    private static async Task UseEveryChannelTableAsync(PostgreSqlChannelSql channel)
    {
        var (startedAt, startSeq) = await channel.GetSubscriptionStartAsync(CancellationToken.None);
        Assert.True(startSeq > 0);

        var registration = Registration("corr");
        await channel.SaveRecoveryStateAsync("corr", registration, Retention, CancellationToken.None);
        await channel.SaveRecoveryStateAsync("corr", registration, Retention, CancellationToken.None);
        Assert.Single(await channel.LoadRecoveryStatesAsync("corr", CancellationToken.None));
        Assert.True(await channel.DeleteRecoveryStateAsync("corr", registration.RegistrationId, CancellationToken.None));

        await channel.UpsertSubscriberAsync("corr", registration.RegistrationId, "instance", Retention, CancellationToken.None);
        await channel.HeartbeatSubscribersAsync("instance", [("corr", registration.RegistrationId)], Retention, CancellationToken.None);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr", CancellationToken.None));
        await channel.DeleteSubscriberAsync("corr", registration.RegistrationId, CancellationToken.None);

        var id = Guid.NewGuid();
        await channel.InsertMessageAsync(id, "corr", "\"x\"", Retention, CancellationToken.None);
        Assert.Single(await channel.LoadMessagesAsync("corr", startedAt.AddSeconds(-1), 16, null, null, CancellationToken.None));
        Assert.True(await channel.TryClaimForDeliveryAsync(id, CancellationToken.None));
        Assert.False(await channel.TryClaimForRecoveryAsync(id, CancellationToken.None));
    }

    /// <summary>The GRANT block of the page's section "Rights of the runtime role".</summary>
    private static string DocumentedGrants()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        var text = File.ReadAllText(Path.Combine(directory!.FullName, "docs", "postgresql.md"));
        var section = text.IndexOf("### Rights of the runtime role", StringComparison.Ordinal);
        Assert.True(section >= 0, "docs/postgresql.md has no section 'Rights of the runtime role'.");
        var start = text.IndexOf("```sql", section, StringComparison.Ordinal) + "```sql".Length;
        return text[start..text.IndexOf("```", start, StringComparison.Ordinal)];
    }

    // ---------------------------------------------------------------------------------------
    // A server that cannot take the write
    // ---------------------------------------------------------------------------------------

    /// <summary>What a read-only PostgreSQL and one with a statement_timeout really answer, and that the channel takes both for an outage.</summary>
    [Fact]
    public async Task PostgreSql_AReadOnlyServer_AndAStatementTimeout_AreOutages()
    {
        await WithPostgreSqlSchemaAsync("outage", async (schema, dataSource) =>
        {
            await new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema))).EnsureCreatedAsync();

            await using var readOnly = NpgsqlDataSource.Create(With("-c default_transaction_read_only=on"));
            var demoted = new PostgreSqlChannelSql(readOnly, Options.Create(PostgreSqlChannelOptions(schema)));
            var refused = await Assert.ThrowsAsync<PostgresException>(() => demoted.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Retention, CancellationToken.None));
            Assert.Equal("25006", refused.SqlState);
            Assert.True(PostgreSqlChannelSql.IsTransient(refused));

            await using var limited = NpgsqlDataSource.Create(With("-c statement_timeout=1000"));
            var slow = new PostgreSqlChannelSql(limited, Options.Create(PostgreSqlChannelOptions(schema)));
            await slow.EnsureCreatedAsync();
            await using var holder = await dataSource.OpenConnectionAsync();
            await using var transaction = await holder.BeginTransactionAsync();
            await using (var hold = new NpgsqlCommand($"LOCK TABLE {slow.MessageTable} IN ACCESS EXCLUSIVE MODE;", holder, transaction))
                await hold.ExecuteNonQueryAsync();
            var cutShort = await Assert.ThrowsAsync<PostgresException>(() => slow.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Retention, CancellationToken.None));
            Assert.Equal("57014", cutShort.SqlState);
            Assert.True(PostgreSqlChannelSql.IsTransient(cutShort));

            string With(string options) => new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Options = options }.ConnectionString;
        });
    }

    /// <summary>What a SQL Server database that has become read-only really answers, and that the channel takes it for an outage.</summary>
    [Fact]
    public async Task SqlServer_AReadOnlyDatabase_IsAnOutage()
    {
        var database = $"ar_read_only_{Guid.NewGuid():N}";
        await ExecuteSqlServerAsync($"CREATE DATABASE [{database}];");
        try
        {
            SqlServerChannelSql Channel(string pool) => new(Options.Create(new SqlServerAsyncResponseChannelOptions
            {
                ConnectionString = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString) { InitialCatalog = database, ApplicationName = pool, Pooling = false }.ConnectionString
            }));
            await Channel("before").InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Retention, CancellationToken.None);
            await ExecuteSqlServerAsync($"ALTER DATABASE [{database}] SET READ_ONLY WITH ROLLBACK IMMEDIATE;");

            var refused = await Assert.ThrowsAsync<SqlException>(() => Channel("after").InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Retention, CancellationToken.None));

            Assert.Equal(3906, refused.Number);
            Assert.True(SqlServerChannelSql.IsTransient(refused));
        }
        finally
        {
            await ExecuteSqlServerAsync($"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];");
        }
    }

    /// <summary>
    /// The server was away and is back: about a second later a channel operation reaches it. SqlClient
    /// alone goes on answering from its pool with the error of the outage, for 5 s at first and up to a
    /// minute later.
    /// </summary>
    [Fact]
    public async Task SqlServer_AboutASecondAfterTheServerIsBack_TheChannelGetsThrough()
    {
        await WithSqlServerSchemaAsync("back", async schema =>
        {
            await using var proxy = ProxyOfSqlServer(out var server);
            server.ApplicationName = schema; // A pool of its own.
            server.ConnectRetryCount = 0;
            server.ConnectTimeout = 2;
            var options = SqlServerChannelOptions(schema);
            options.ConnectionString = server.ConnectionString;
            var channel = new SqlServerChannelSql(Options.Create(options));
            Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr", CancellationToken.None));

            proxy.Cut();
            // The first meets the connection that broke and then finds nobody to connect to, for two seconds.
            await Assert.ThrowsAnyAsync<Exception>(() => channel.CountActiveSubscribersAsync("corr", CancellationToken.None));
            proxy.Restore();

            var restoredAt = Stopwatch.GetTimestamp();
            var failure = await PollAsync(
                async () => await Record.ExceptionAsync(() => channel.CountActiveSubscribersAsync("corr", CancellationToken.None)),
                failure => failure is null,
                DefaultTimeout);
            Assert.Null(failure);
            Assert.InRange(Stopwatch.GetElapsedTime(restoredAt), TimeSpan.Zero, TimeSpan.FromSeconds(4));
        });
    }

    /// <summary>
    /// The server refuses the login, and eight callers ask four times a second for five seconds. It sees
    /// a handful of attempts, not one per call, which would be 160: each is an entry in its error log and
    /// counts for a lock-out policy.
    /// </summary>
    [Fact]
    public async Task SqlServer_ARefusedLogin_IsTriedAFewTimes_NotOncePerCall()
    {
        await using var proxy = ProxyOfSqlServer(out var server);
        server.UserID = $"nobody_{Guid.NewGuid():N}"; // Not the shared login: no policy may lock that one.
        var options = SqlServerChannelOptions("dbo");
        options.ConnectionString = server.ConnectionString;
        var channel = new SqlServerChannelSql(Options.Create(options));

        for (var round = 0; round < 20; round++)
        {
            var failures = await Task.WhenAll(Enumerable.Range(0, 8).Select(
                _ => Record.ExceptionAsync(() => channel.CountActiveSubscribersAsync("corr", CancellationToken.None)).AsTask()));
            Assert.All(failures, failure => Assert.Equal(18456, Assert.IsType<SqlException>(failure).Number));
            await Task.Delay(TimeSpan.FromMilliseconds(250));
        }

        Assert.InRange(proxy.Accepted, 2, 15);
    }

    /// <summary>A proxy in front of SQL Server, and the connection string that leads through it.</summary>
    private FaultProxy ProxyOfSqlServer(out SqlConnectionStringBuilder server)
    {
        server = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString);
        var address = server.DataSource.Split(',');
        var proxy = new FaultProxy(address[0], int.Parse(address[1], CultureInfo.InvariantCulture));
        server.DataSource = $"{proxy.Host},{proxy.Port}";
        return proxy;
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: connections that fall silent
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// A real change stream answers every second or so while nothing happens, so it outlives its read
    /// limit; one whose connection went silent without being closed ends at the limit. Before: the watch
    /// waited on, until the driver's own monitor missed the server (about 40 s).
    /// </summary>
    [Fact]
    public async Task MongoDb_AQuietChangeStreamStaysOpen_AndASilentOneEnds()
    {
        var address = new MongoUrlBuilder(Fixture.MongoDbConnectionString);
        await using var proxy = new FaultProxy(address.Server.Host, address.Server.Port);
        address.Server = new MongoServerAddress(proxy.Host, proxy.Port);
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        using var proxied = new MongoClient(address.ToMongoUrl());
        var databaseName = $"itest_silent_{Guid.NewGuid():N}";
        try
        {
            var options = Options.Create(new MongoDbAsyncResponseChannelOptions());
            using var publisher = new MongoDbChannelStore(client.GetDatabase(databaseName), options);
            await publisher.EnsureCreatedAsync();
            using var watcher = new MongoDbChannelStore(proxied.GetDatabase(databaseName), options) { WatchReadLimit = TimeSpan.FromSeconds(4) };
            var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var woken = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var watch = watcher.WatchMessagesAsync(
                correlationId =>
                {
                    woken.TrySetResult(correlationId);
                    return Task.CompletedTask;
                },
                CancellationToken.None,
                () => opened.TrySetResult());
            await opened.Task.WaitAsync(DefaultTimeout);

            await Task.Delay(TimeSpan.FromSeconds(6));
            Assert.False(watch.IsCompleted, $"The quiet stream ended: {watch.Exception?.GetBaseException().Message}");
            await publisher.InsertMessageAsync(Guid.NewGuid(), "corr", """{"Success":true}""", Retention, CancellationToken.None);
            Assert.Equal("corr", await woken.Task.WaitAsync(DefaultTimeout));

            proxy.Freeze();
            Assert.Same(watch, await Task.WhenAny(watch, Task.Delay(TimeSpan.FromSeconds(20))));
            var ended = await Assert.ThrowsAsync<TimeoutException>(() => watch);
            Assert.Contains("change stream", ended.Message, StringComparison.Ordinal);
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    /// <summary>
    /// The connection falls silent at the insert, as behind a firewall that forgot it, and the driver alone
    /// would wait until the operating system gives up, about 15 minutes on Linux. The publish gives the
    /// insert up and repeats it on another connection under the same message id: one message is stored.
    /// </summary>
    [Fact]
    public async Task MongoDb_AnInsertOnASilentConnection_IsRepeated_AndStoredOnce()
    {
        var address = new MongoUrlBuilder(Fixture.MongoDbConnectionString);
        await using var proxy = new FaultProxy(address.Server.Host, address.Server.Port);
        address.Server = new MongoServerAddress(proxy.Host, proxy.Port);
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        using var proxied = new MongoClient(address.ToMongoUrl());
        var databaseName = $"itest_insert_{Guid.NewGuid():N}";
        try
        {
            var options = new MongoDbAsyncResponseChannelOptions();
            // Plus the replication wait of the write, 10 s.
            using var store = new MongoDbChannelStore(proxied.GetDatabase(databaseName), Options.Create(options)) { CommandTimeLimit = TimeSpan.FromSeconds(3) };
            await store.EnsureCreatedAsync();
            var id = Guid.NewGuid();

            proxy.FreezeNext("findAndModify");
            var stored = await store.InsertMessageAsync(id, "corr", """{"Success":true}""", Retention, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(35));

            Assert.False(proxy.FreezePending, "The insert did not go over the silent connection.");
            Assert.Equal(id, stored.Id);
            var messages = client.GetDatabase(databaseName).GetCollection<MongoDB.Bson.BsonDocument>(options.MessageCollection);
            Assert.Equal(1, await messages.CountDocumentsAsync(FilterDefinition<MongoDB.Bson.BsonDocument>.Empty));
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Servers
    // ---------------------------------------------------------------------------------------

    private SqlServerAsyncResponseChannelOptions SqlServerChannelOptions(string schema)
        => new() { ConnectionString = Fixture.SqlServerConnectionString, SchemaName = schema };

    private static PostgreSqlAsyncResponseChannelOptions PostgreSqlChannelOptions(string schema)
        => new() { SchemaName = schema, NotificationChannel = $"{schema}_channel" };

    private async Task ExecuteSqlServerAsync(string sql)
    {
        await using var connection = new SqlConnection(Fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync();
    }

    private async Task<object?> SqlServerScalarAsync(string sql)
    {
        await using var connection = new SqlConnection(Fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return await command.ExecuteScalarAsync();
    }

    private static async Task ExecutePostgreSqlAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> PostgreSqlScalarAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        return await command.ExecuteScalarAsync();
    }

    private async Task WithSqlServerSchemaAsync(string prefix, Func<string, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        try
        {
            await body(schema);
        }
        finally
        {
            // SQL Server has no DROP SCHEMA ... CASCADE.
            await ExecuteSqlServerAsync(
                $"""
                DECLARE @drop nvarchar(max) = N'';
                SELECT @drop += N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';'
                FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = N'{schema}';
                SELECT @drop += N'DROP SEQUENCE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(q.name) + N';'
                FROM sys.sequences q JOIN sys.schemas s ON s.schema_id = q.schema_id WHERE s.name = N'{schema}';
                IF SCHEMA_ID(N'{schema}') IS NOT NULL
                    SET @drop += N'DROP SCHEMA ' + QUOTENAME(N'{schema}') + N';';
                EXEC sp_executesql @drop;
                """);
        }
    }

    // The schema's name stays short enough for the notification channel and the role derived from it.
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

    /// <summary>A schema name, its owner's data source, a role without any right, and a data source that logs in as it.</summary>
    private async Task WithPostgreSqlRoleAsync(Func<string, NpgsqlDataSource, string, NpgsqlDataSource, Task> body)
        => await WithPostgreSqlSchemaAsync("rights", async (schema, owner) =>
        {
            var role = $"{schema}_role";
            const string password = "no-rights-yet";
            await ExecutePostgreSqlAsync(owner, $"CREATE ROLE {role} LOGIN PASSWORD '{password}';");
            try
            {
                var login = new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { Username = role, Password = password, Pooling = false };
                await using var asRole = NpgsqlDataSource.Create(login.ConnectionString);
                await body(schema, owner, role, asRole);
            }
            finally
            {
                await ExecutePostgreSqlAsync(owner, $"DROP OWNED BY {role};");
                await ExecutePostgreSqlAsync(owner, $"DROP ROLE {role};");
            }
        });
}
