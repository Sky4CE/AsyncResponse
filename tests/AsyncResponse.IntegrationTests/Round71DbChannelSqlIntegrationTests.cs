using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The statements of the PostgreSQL, SQL Server and MongoDB channels on real servers: what their catalogs say about tables on
/// which the channel cannot work, how many rows a statement reads once the table has filled, what happens to claims at a raised
/// isolation level, who waits for whose commit and whose lock, and what a large response costs. The scripted servers of
/// <c>Round71DbChannelSqlTests</c> answer what the tests tell them.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71DbChannelSqlIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(30);
    private static readonly CancellationToken None = CancellationToken.None;

    /// <summary>As docs/postgresql.md has it: the pool resets a session before its next use. The fixture's pools do not.</summary>
    private string PostgreSqlConnectionString
        => new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString) { NoResetOnClose = false }.ConnectionString;

    // ---------------------------------------------------------------------------------------
    // Tables on which the channel cannot work
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Somebody has changed one of the tables. The channel could store nothing in it, or would read the whole table for every
    /// page, so its first use says what is wrong, whoever manages the schema.
    /// </summary>
    [Theory]
    [InlineData("the key of the responses is deferrable", "has a DEFERRABLE primary key")]
    [InlineData("the key of the waiters is deferrable", "has a DEFERRABLE primary key")]
    [InlineData("a generated column", ".expires_at' is GENERATED ALWAYS")]
    [InlineData("an index under another collation", "over (correlation_id COLLATE \"C\", created_at)")]
    [InlineData("an index on an expression", "over ((expression), created_at)")]
    public async Task PostgreSql_ATableTheChannelCannotWorkOn_IsRefusedAtTheFirstUse(string change, string refusal)
    {
        await WithPostgreSqlSchemaAsync("refused", async (schema, dataSource) =>
        {
            var owner = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema));
            await owner.EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(dataSource, change switch
            {
                "the key of the responses is deferrable" =>
                    $"ALTER TABLE {owner.MessageTable} DROP CONSTRAINT asyncresponse_channel_messages_pkey, ADD PRIMARY KEY (id) DEFERRABLE;",
                "the key of the waiters is deferrable" =>
                    $"ALTER TABLE {owner.SubscriberTable} DROP CONSTRAINT asyncresponse_channel_subscribers_pkey, ADD PRIMARY KEY (correlation_id, registration_id) DEFERRABLE;",
                "a generated column" =>
                    $"""
                    ALTER TABLE {owner.MessageTable} DROP COLUMN expires_at;
                    ALTER TABLE {owner.MessageTable} ADD COLUMN expires_at timestamptz GENERATED ALWAYS AS (created_at) STORED NOT NULL;
                    CREATE INDEX asyncresponse_channel_messages_expires_idx ON {owner.MessageTable} (expires_at);
                    """,
                "an index under another collation" => Index("correlation_id COLLATE \"C\", created_at"),
                _ => Index("(correlation_id || ''), created_at")
            });

            foreach (var autoCreateSchema in new[] { true, false })
            {
                var channel = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema, autoCreateSchema));
                var refused = await Record.ExceptionAsync(() => channel.CountActiveSubscribersAsync("corr", None));
                Assert.True(refused is not null, "The first use accepts the table.");
                Assert.Contains(refusal, Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
            }

            string Index(string keys)
                => $"DROP INDEX {schema}.asyncresponse_channel_messages_correlation_created_idx; CREATE INDEX asyncresponse_channel_messages_correlation_created_idx ON {owner.MessageTable} ({keys});";
        });
    }

    /// <summary>
    /// What an operator may add: columns of any kind, a covering or a descending index. The check has to go on accepting them,
    /// and every operation to work.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WhatAnOperatorMayAdd_IsAccepted()
    {
        await WithPostgreSqlSchemaAsync("accepted", async (schema, dataSource) =>
        {
            var owner = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema));
            await owner.EnsureCreatedAsync();
            await ExecutePostgreSqlAsync(
                dataSource,
                $"""
                ALTER TABLE {owner.MessageTable} ADD COLUMN size int GENERATED ALWAYS AS (length(envelope_json)) STORED, ADD COLUMN n int GENERATED ALWAYS AS IDENTITY;
                DROP INDEX {schema}.asyncresponse_channel_messages_correlation_created_idx;
                CREATE INDEX asyncresponse_channel_messages_correlation_created_idx ON {owner.MessageTable} (correlation_id, created_at DESC) INCLUDE (acked_at);
                """);

            await UseEverythingAsync(new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema, autoCreateSchema: false)));
        });
    }

    /// <summary>
    /// The channel runs on a data source of the slim builder that native AOT applications use, with arrays asked for. Without
    /// them its first use says what is missing.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ASlimDataSource_NeedsArraysAndNothingElse()
    {
        await WithPostgreSqlSchemaAsync("slim", async (schema, _) =>
        {
            await using var without = new NpgsqlSlimDataSourceBuilder(PostgreSqlConnectionString).Build();
            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => new PostgreSqlChannelSql(without, PostgreSqlOptions(schema)).EnsureCreatedAsync());
            Assert.Contains("EnableArrays()", refused.Message, StringComparison.Ordinal);

            var builder = new NpgsqlSlimDataSourceBuilder(PostgreSqlConnectionString);
            builder.EnableArrays();
            await using var with = builder.Build();
            var channel = new PostgreSqlChannelSql(with, PostgreSqlOptions(schema));
            await UseEverythingAsync(channel);
            await ListenAsync(channel, async heard =>
            {
                await channel.InsertMessageAsync(Guid.NewGuid(), "heard", "\"x\"", Ttl, None);
                await heard("heard");
            });
        });
    }

    /// <summary>
    /// An audit trigger on the responses, for what the channel's statements read from their OUTPUT clause: SQL Server refuses
    /// every one of them (334). A computed column takes no value (271). Both are refused at first use, also for a login that has
    /// the data rights of docs/sqlserver.md alone.
    /// </summary>
    [Theory]
    [InlineData("INSERT")]
    [InlineData("UPDATE")]
    [InlineData("a computed column")]
    [InlineData("a disabled key")]
    public async Task SqlServer_ATableTheChannelCannotWorkOn_IsRefusedAtTheFirstUse(string change)
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            var owner = SqlServerStore(connectionString, "owner");
            await owner.EnsureCreatedAsync();
            foreach (var statement in change switch
            {
                "a computed column" => new[]
                {
                    $"DROP INDEX asyncresponse_channel_messages_expires_idx ON {owner.MessageTable};",
                    $"ALTER TABLE {owner.MessageTable} DROP COLUMN expires_at;",
                    $"ALTER TABLE {owner.MessageTable} ADD expires_at AS CAST(DATEADD(hour, 1, created_at) AS datetime2(7)) PERSISTED NOT NULL;",
                    $"CREATE INDEX asyncresponse_channel_messages_expires_idx ON {owner.MessageTable} (expires_at);"
                },
                "a disabled key" =>
                [
                    $"DECLARE @key sysname = (SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(N'{owner.MessageTable}') AND type = 'PK'); " +
                    $"EXEC(N'ALTER INDEX ' + @key + N' ON {owner.MessageTable} DISABLE;');"
                ],
                _ => [AuditTrigger("audit_responses", owner.MessageTable, change)]
            })
            {
                await ExecuteSqlServerAsync(connectionString, statement);
            }

            var runtime = await DataRightsOnlyAsync(connectionString, owner);
            try
            {
                foreach (var (connection, autoCreateSchema) in new[] { (connectionString, true), (connectionString, false), (runtime, true), (runtime, false) })
                {
                    var channel = SqlServerStore(connection, $"refused-{autoCreateSchema}", autoCreateSchema);
                    var refused = await Record.ExceptionAsync(() => channel.CountActiveSubscribersAsync("corr", None));
                    Assert.True(refused is not null, "The first use accepts the table.");
                    Assert.Contains(change switch
                    {
                        "a computed column" => ".expires_at' is computed",
                        "a disabled key" => "has no primary key, or only a disabled one",
                        _ => $"has the enabled trigger 'audit_responses' for {change}"
                    }, Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
                }
            }
            finally
            {
                await DropLoginAsync(runtime);
            }
        });
    }

    /// <summary>
    /// Triggers that do no harm: for deletes of responses, on the other two tables, and a disabled one. The first use accepts
    /// them and every operation works, with the rows that the triggers write.
    /// </summary>
    [Fact]
    public async Task SqlServer_TriggersThatDoNoHarm_AreAccepted()
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            var owner = SqlServerStore(connectionString, "owner");
            await owner.EnsureCreatedAsync();
            await ExecuteSqlServerAsync(connectionString, AuditTrigger("audit_deletes", owner.MessageTable, "DELETE"));
            await ExecuteSqlServerAsync(connectionString, AuditTrigger("audit_nothing", owner.MessageTable, "INSERT, UPDATE"));
            await ExecuteSqlServerAsync(connectionString, $"DISABLE TRIGGER dbo.audit_nothing ON {owner.MessageTable};");
            await ExecuteSqlServerAsync(connectionString, AuditTrigger("audit_waiters", owner.SubscriberTable, "INSERT, UPDATE, DELETE"));
            await ExecuteSqlServerAsync(connectionString, AuditTrigger("audit_registrations", owner.RecoveryTable, "INSERT, UPDATE, DELETE"));

            await UseEverythingAsync(SqlServerStore(connectionString, "accepted"));

            Assert.True((int)(await SqlServerScalarAsync(connectionString, "SELECT COUNT(*) FROM dbo.audit;"))! > 0, "No trigger has fired.");
        });
    }

    // ---------------------------------------------------------------------------------------
    // The first use of a finished schema
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// One host stands still in its own start and keeps the lock of the schema: a paused machine, a container without CPU. The
    /// others find a finished schema and need no lock, so they start.
    /// </summary>
    [Fact]
    public async Task SqlServer_AFinishedSchema_IsUsed_WhileAnotherHostHoldsItsLock()
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            await SqlServerStore(connectionString, "first").EnsureCreatedAsync();
            await using var frozen = new SqlConnection(connectionString);
            await frozen.OpenAsync();
            await using var transaction = (SqlTransaction)await frozen.BeginTransactionAsync();
            await using (var hold = new SqlCommand("EXEC sp_getapplock @Resource = @lock, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 0;", frozen, transaction))
            {
                hold.Parameters.AddWithValue("@lock", SqlServerChannelSql.SchemaLockResource("dbo"));
                await hold.ExecuteNonQueryAsync();
            }

            // Whoever asked for the lock would wait until the command's limit, 15 s here.
            var started = await Record.ExceptionAsync(() => SqlServerStore(connectionString + ";Command Timeout=15", "late").CountActiveSubscribersAsync("corr", None));

            Assert.True(started is null, started?.ToString());
        });
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: how many rows a statement reads
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The quiet hours, and then a burst: the statements have been prepared while the tables were empty, for which reading all of
    /// a table is the best plan. With automatic preparation in the connection string PostgreSQL would go on with that plan until
    /// the statistics are renewed. Each statement has to find its few rows in the filled tables all the same.
    /// <para>
    /// Tables that have been busy before the quiet hours keep their pages, and by the statistics hardly a row is in them, however
    /// many come. All indexes cost the same then, also the one on the expiry, by which a statement would read what is there for all others.
    /// </para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PostgreSql_AfterABurst_NoStatementReadsTheWholeTable(bool haveBeenBusy)
    {
        await WithPostgreSqlSchemaAsync("plans", async (schema, _) =>
        {
            const int burst = 100_000;
            var single = new NpgsqlConnectionStringBuilder(PostgreSqlConnectionString) { MaxPoolSize = 1, MaxAutoPrepare = 50, AutoPrepareMinUsages = 2 };
            await using var dataSource = NpgsqlDataSource.Create(single.ConnectionString);
            // The clean-ups, which run now and then, may well read a whole table that has no statistics yet.
            var options = new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema, PruneInterval = TimeSpan.FromHours(1) };
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(options));
            await channel.EnsureCreatedAsync();
            string[] tables = [channel.MessageTable, channel.SubscriberTable, channel.RecoveryTable];
            foreach (var table in tables)
                await ExecutePostgreSqlAsync(dataSource, $"ALTER TABLE {table} SET (autovacuum_enabled = false);");
            if (haveBeenBusy)
                await FillAsync(Guid.NewGuid());
            foreach (var table in tables)
                await ExecutePostgreSqlAsync(dataSource, $"DELETE FROM {table};");
            foreach (var table in tables)
                await ExecutePostgreSqlAsync(dataSource, $"VACUUM (ANALYZE, TRUNCATE false) {table};");

            var known = Guid.NewGuid();
            for (var quiet = 0; quiet < 12; quiet++)
                await LookEverythingUpAsync("nobody", Guid.NewGuid());
            await FillAsync(known);
            var before = await RowsReadAsync();

            await LookEverythingUpAsync("id-1", known);

            var read = await RowsReadAsync() - before;
            Assert.True(read < burst, $"The statements have read {read} rows of {burst} in each table.");

            Task FillAsync(Guid first) => ExecutePostgreSqlAsync(
                dataSource,
                $"""
                CREATE TEMP TABLE coming AS
                SELECT n, CASE WHEN n = 1 THEN 'id-1' ELSE 'id-' || md5(n::text) END AS correlation_id, now() + interval '1 hour' + n * interval '1 millisecond' AS expires_at FROM generate_series(1, {burst}) AS n;
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at)
                SELECT CASE WHEN n = 1 THEN '{first}'::uuid ELSE gen_random_uuid() END, correlation_id, repeat('x', 300), now(), expires_at FROM coming;
                INSERT INTO {channel.SubscriberTable} (correlation_id, registration_id, instance_id, expires_at)
                SELECT correlation_id, gen_random_uuid(), 'host', expires_at FROM coming;
                INSERT INTO {channel.RecoveryTable} (correlation_id, registration_id, state_json, expires_at)
                SELECT correlation_id, gen_random_uuid(), repeat('s', 300), expires_at FROM coming;
                DROP TABLE coming;
                """);

            async Task LookEverythingUpAsync(string correlationId, Guid id)
            {
                var since = DateTimeOffset.UtcNow.AddHours(-1);
                await channel.CountActiveSubscribersAsync(correlationId, None);
                await channel.LoadRecoveryStatesAsync(correlationId, None);
                await channel.InsertMessageAsync(Guid.NewGuid(), "burst", "\"x\"", Ttl, None);
                await channel.LoadMessagesAsync(correlationId, since, 64, null, null, None);
                await channel.LoadMessagesAsync(correlationId, since, 64, since, Guid.Empty, None);
                await channel.LoadFirstPagesAsync([(correlationId, since, true), ("nobody", since, false)], 64, None);
                await channel.LoadMessagesByIdAsync(correlationId, [id], None);
                await channel.MessageExistsAsync(id, None);
                await channel.IsMessageAcknowledgedAsync(id, None);
                await channel.TryClaimForRecoveryAsync(Guid.NewGuid(), None);
                await channel.TryClaimForDeliveryAsync(id, None);
                await channel.DeleteSubscriberAsync(correlationId, Guid.NewGuid(), None);
                await channel.DeleteRecoveryStateAsync(correlationId, Guid.NewGuid(), None);
            }

            async Task<long> RowsReadAsync()
            {
                // A session reports what it has read when it likes, unless it is told to. This pool has only one.
                await ExecutePostgreSqlAsync(dataSource, "SELECT pg_stat_force_next_flush();");
                return Convert.ToInt64(
                    await PostgreSqlScalarAsync(
                        dataSource,
                        $"""
                        SELECT (SELECT sum(seq_tup_read) FROM pg_stat_user_tables WHERE schemaname = '{schema}')
                             + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE schemaname = '{schema}');
                        """),
                    CultureInfo.InvariantCulture);
            }
        });
    }

    /// <summary>
    /// A stream of progress under one correlation id, longer than the statistics know. What one of its responses costs to fetch
    /// by id must not depend on how many the correlation id has kept, with a kept plan as well as with a new one.
    /// </summary>
    [Fact]
    public async Task PostgreSql_OneResponseByItsId_CostsTheSameHoweverManyItsCorrelationIdHasKept()
    {
        await WithPostgreSqlSchemaAsync("by_id", async (schema, _) =>
        {
            const int kept = 20_000;
            foreach (var planCache in new[] { "auto", "force_generic_plan" })
            {
                // Without automatic preparation, so that this setting is what counts.
                var single = new NpgsqlConnectionStringBuilder(PostgreSqlConnectionString) { MaxPoolSize = 1, MaxAutoPrepare = 0, Options = $"-c plan_cache_mode={planCache}" };
                await using var dataSource = NpgsqlDataSource.Create(single.ConnectionString);
                var channel = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema));
                await channel.EnsureCreatedAsync();
                await ExecutePostgreSqlAsync(dataSource, $"ALTER TABLE {channel.MessageTable} SET (autovacuum_enabled = false); DELETE FROM {channel.MessageTable};");
                await SeedAsync("'id-' || n", 5_000);
                await ExecutePostgreSqlAsync(dataSource, $"ANALYZE {channel.MessageTable};");
                await SeedAsync("'progress'", kept);
                var last = (Guid)(await PostgreSqlScalarAsync(dataSource, $"SELECT id FROM {channel.MessageTable} WHERE correlation_id = 'progress' ORDER BY created_at DESC LIMIT 1;"))!;
                var before = await RowsReadAsync();

                for (var read = 0; read < 10; read++)
                    Assert.Equal(last, Assert.Single(await channel.LoadMessagesByIdAsync("progress", [last], None)).Id);

                Assert.InRange(await RowsReadAsync() - before, 0, 1_000);

                Task SeedAsync(string correlationId, int rows) => ExecutePostgreSqlAsync(
                    dataSource,
                    $"""
                    INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, created_at, expires_at, acked_at, acked_seq)
                    SELECT gen_random_uuid(), {correlationId}, repeat('x', 100), now() - interval '30 minutes' + n * interval '1 millisecond', now() + interval '1 hour', now(), n
                    FROM generate_series(1, {rows}) AS n;
                    """);

                async Task<long> RowsReadAsync()
                {
                    await ExecutePostgreSqlAsync(dataSource, "SELECT pg_stat_force_next_flush();");
                    return Convert.ToInt64(
                        await PostgreSqlScalarAsync(
                            dataSource, $"SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_user_tables WHERE schemaname = '{schema}' AND relname = 'asyncresponse_channel_messages';"),
                        CultureInfo.InvariantCulture);
                }
            }
        });
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: claims at a raised isolation level
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The role raises the default isolation level, and the waiters of one correlation id in several processes claim each
    /// response at the same moment. PostgreSQL refuses all but one of the claims that meet (40001). Each of them has to win in
    /// the end, since every waiter gets the response.
    /// </summary>
    [Theory]
    [InlineData("repeatable read")]
    [InlineData("serializable")]
    public async Task PostgreSql_ClaimsThatMeet_AllSucceed_AtARaisedIsolationLevel(string isolation)
    {
        await WithPostgreSqlSchemaAsync("isolation", async (schema, _) =>
        {
            await using var raised = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(PostgreSqlConnectionString) { Options = $"-c default_transaction_isolation={isolation.Replace(" ", "\\ ", StringComparison.Ordinal)}" }.ConnectionString);
            var channel = new PostgreSqlChannelSql(raised, PostgreSqlOptions(schema));
            await channel.EnsureCreatedAsync();
            Assert.Equal(isolation, await PostgreSqlScalarAsync(raised, "SELECT current_setting('transaction_isolation');"));

            for (var response = 0; response < 60; response++)
            {
                var id = Guid.NewGuid();
                await channel.InsertMessageAsync(id, "fan-out", "\"f\"", Ttl, None);
                // Each can lose once to each of the others.
                var claims = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => channel.TryClaimForDeliveryAsync(id, None)));
                Assert.All(claims, Assert.True);
            }
        });
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: a response and its notification
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Every flush of this server's log takes 20 ms, as on slow storage or behind a synchronous standby. Publishers that commit at
    /// the same time share one. With the NOTIFY in the transaction of the insert none of them can: each would hold up the next
    /// until its commit is on disk, and this many would take six seconds.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ManyPublishers_ShareTheFlushesOfTheirCommits()
    {
        await WithPostgreSqlSchemaAsync("flush", async (schema, _) =>
        {
            const int publishers = 30;
            const int each = 10;
            var flush = TimeSpan.FromMilliseconds(20);
            await using var slow = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(PostgreSqlConnectionString) { Options = $"-c commit_delay={flush.TotalMicroseconds} -c commit_siblings=0" }.ConnectionString);
            var channel = new PostgreSqlChannelSql(slow, PostgreSqlOptions(schema));
            await Task.WhenAll(Enumerable.Range(0, publishers).Select(async _ => await channel.InsertMessageAsync(Guid.NewGuid(), "warm", "\"w\"", Ttl, None)));

            var startedAt = Stopwatch.GetTimestamp();
            await Task.WhenAll(Enumerable.Range(0, publishers).Select(async _ =>
            {
                for (var response = 0; response < each; response++)
                    await channel.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Ttl, None);
            }));
            var took = Stopwatch.GetElapsedTime(startedAt);

            var oneAfterTheOther = publishers * each * flush;
            Assert.True(took < oneAfterTheOther / 2, $"{publishers * each} responses took {took}; one flush after the other takes {oneAfterTheOther}.");
        });
    }

    /// <summary>A stored response still wakes the hosts that listen, and the notification finds the response in the table.</summary>
    [Fact]
    public async Task PostgreSql_TheNotification_FindsItsResponseStored()
    {
        await WithPostgreSqlSchemaAsync("notified", async (schema, dataSource) =>
        {
            var channel = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema));
            await ListenAsync(channel, async heard =>
            {
                for (var response = 0; response < 20; response++)
                {
                    var correlationId = $"corr-{response}";
                    var stored = await channel.InsertMessageAsync(Guid.NewGuid(), correlationId, "\"x\"", Ttl, None);
                    await heard(correlationId);
                    Assert.Equal(stored.Id, Assert.Single(await channel.LoadMessagesAsync(correlationId, stored.CreatedAtUtc.AddMinutes(-1), 16, null, null, None)).Id);
                }
            });
        });
    }

    // ---------------------------------------------------------------------------------------
    // PostgreSQL: what proves that notifications arrive
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// Behind a pooler in transaction mode the LISTEN stays with a server connection that the channel gets back for a moment
    /// only. Everything else works there, and the channel has to notice that this does not: taken for proven, a response of
    /// another process would come with the full sweep, as late as its publisher gives the waiter up.
    /// </summary>
    [Fact]
    public async Task PostgreSql_BehindATransactionModePooler_EverythingWorks_ButTheListenIsNotEstablished()
    {
        await WithPostgreSqlSchemaAsync("pooler", async (schema, direct) =>
        {
            await new PostgreSqlChannelSql(direct, PostgreSqlOptions(schema)).EnsureCreatedAsync();
            await using var pooler = new TransactionModePooler(PostgreSqlConnectionString);
            await using var pooled = NpgsqlDataSource.Create(pooler.ConnectionString);
            var channel = new PostgreSqlChannelSql(pooled, PostgreSqlOptions(schema));
            await UseEverythingAsync(channel);
            var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var stop = new CancellationTokenSource();

            var listen = channel.ExecuteListenAsync(static _ => Task.CompletedTask, stop.Token, () => established.TrySetResult());
            var first = await Task.WhenAny(established.Task, listen).WaitAsync(DefaultTimeout);
            await stop.CancelAsync();
            await listen.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);

            Assert.True(first == listen, "The LISTEN counts as established although no notification of another process can arrive.");
            Assert.IsType<TimeoutException>(listen.Exception?.InnerException);
        });
    }

    /// <summary>
    /// The pool has one connection, which the LISTEN takes. The probe finds no other one to go over, and the LISTEN works all
    /// the same: a notification of another host arrives.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WithAPoolOfOneConnection_TheListenIsEstablished()
    {
        await WithPostgreSqlSchemaAsync("one", async (schema, dataSource) =>
        {
            var publisher = new PostgreSqlChannelSql(dataSource, PostgreSqlOptions(schema));
            await publisher.EnsureCreatedAsync();
            await using var single = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(PostgreSqlConnectionString) { MaxPoolSize = 1 }.ConnectionString);

            await ListenAsync(new PostgreSqlChannelSql(single, PostgreSqlOptions(schema)), async heard =>
            {
                await publisher.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Ttl, None);
                await heard("corr");
            });
        });
    }

    /// <summary>
    /// What PgBouncer does with <c>pool_mode = transaction</c>, in front of the real server: a client has a server connection
    /// for the length of a transaction, the one that was given back last, and what a server sends while nobody has it, a
    /// notification, is lost. Each client brings a server connection along when it logs in, so there is always a free one.
    /// </summary>
    private sealed class TransactionModePooler : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly NpgsqlConnectionStringBuilder _server;
        private readonly ConcurrentBag<TcpClient> _connections = [];
        private readonly Stack<Link> _free = new();

        public TransactionModePooler(string connectionString)
        {
            _server = new NpgsqlConnectionStringBuilder(connectionString);
            _listener.Start();
            _ = AcceptAsync();
        }

        /// <summary>Without what a client may not use behind such a pooler: prepared statements, and a reset of "its" session.</summary>
        public string ConnectionString => new NpgsqlConnectionStringBuilder(_server.ConnectionString)
        {
            Host = "127.0.0.1",
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
            SslMode = SslMode.Disable,
            GssEncryptionMode = GssEncryptionMode.Disable,
            MaxAutoPrepare = 0,
            NoResetOnClose = true
        }.ConnectionString;

        public ValueTask DisposeAsync()
        {
            _listener.Stop();
            foreach (var connection in _connections)
                connection.Dispose();
            return ValueTask.CompletedTask;
        }

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                    _ = ServeAsync(Opened(await _listener.AcceptTcpClientAsync()));
            }
            catch (Exception ex) when (ex is SocketException or InvalidOperationException)
            {
                // The end of the test: the listener has been stopped.
            }
        }

        private TcpClient Opened(TcpClient connection)
        {
            connection.NoDelay = true;
            _connections.Add(connection);
            return connection;
        }

        private async Task ServeAsync(TcpClient connection)
        {
            using (connection)
            {
                try
                {
                    var client = connection.GetStream();
                    if (await LogInAsync(client) is not { } brought)
                        return;
                    lock (_free)
                        _free.Push(brought);

                    Link? link = null;
                    while (true)
                    {
                        var message = await ReadAsync(client, hasType: true);
                        if (message[0] == 'X')
                            return;
                        lock (_free)
                        {
                            if (link?.Client != client)
                            {
                                link = _free.Pop();
                                link.Client = client;
                            }

                            // A Sync or a simple query ends a request; everything else belongs to one that goes on.
                            link.IsMidRequest = message[0] is not ((byte)'S' or (byte)'Q');
                            if (!link.IsMidRequest)
                                link.AnswersToCome++;
                        }

                        await link.Server.WriteAsync(message);
                    }
                }
                catch (Exception ex) when (ex is IOException or ObjectDisposedException)
                {
                    // The client has gone, or the test has ended.
                }
            }
        }

        /// <summary>Has the client log in on a new connection to the server, which then belongs to all of them.</summary>
        private async Task<Link?> LogInAsync(NetworkStream client)
        {
            var startup = await ReadAsync(client, hasType: false);
            if (BinaryPrimitives.ReadInt32BigEndian(startup.AsSpan(4)) == 80877102)
                return null; // The request to cancel a statement.

            var connection = Opened(new TcpClient());
            await connection.ConnectAsync(_server.Host!, _server.Port);
            var server = connection.GetStream();
            await server.WriteAsync(startup);
            while (true)
            {
                var message = await ReadAsync(server, hasType: true);
                await client.WriteAsync(message);
                if (message[0] == 'E')
                    return null;
                if (message[0] == 'Z')
                    break;
                // The server asks for a password (3, 5) or a step of SCRAM (10, 11).
                if (message[0] == 'R' && BinaryPrimitives.ReadInt32BigEndian(message.AsSpan(5)) is 3 or 5 or 10 or 11)
                    await server.WriteAsync(await ReadAsync(client, hasType: true));
            }

            var link = new Link(server);
            _ = PassAnswersOnAsync(link);
            return link;
        }

        private async Task PassAnswersOnAsync(Link link)
        {
            try
            {
                while (true)
                {
                    var message = await ReadAsync(link.Server, hasType: true);
                    NetworkStream? client;
                    lock (_free)
                        client = link.Client;
                    if (client is null)
                        continue;

                    await client.WriteAsync(message);
                    if (message[0] != 'Z')
                        continue;

                    lock (_free)
                    {
                        // Between two transactions, with nothing more to answer: the next client may have it.
                        if (--link.AnswersToCome == 0 && !link.IsMidRequest && message[5] == 'I')
                        {
                            link.Client = null;
                            _free.Push(link);
                        }
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                // The server or the test has ended the connection.
            }
        }

        private static async Task<byte[]> ReadAsync(NetworkStream stream, bool hasType)
        {
            var header = new byte[hasType ? 5 : 4];
            await stream.ReadExactlyAsync(header);
            var length = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(hasType ? 1 : 0)) - 4;
            var message = new byte[header.Length + length];
            header.CopyTo(message, 0);
            await stream.ReadExactlyAsync(message.AsMemory(header.Length));
            return message;
        }

        /// <summary>A connection to the server, and the client that has it.</summary>
        private sealed class Link(NetworkStream server)
        {
            public NetworkStream Server => server;
            public NetworkStream? Client { get; set; }
            public int AnswersToCome { get; set; }
            public bool IsMidRequest { get; set; }
        }
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: how many pages the query for many waits reads
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The quiet hours, and then a burst, on SQL Server: it goes on with the plan that it has made for a table without rows, and
    /// makes the next one by the statistics of then. What the query for many waits reads depends on the waits that it asks for,
    /// not on the responses of all others.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SqlServer_AfterABurst_TheQueryForManyWaitsReadsNoResponsesOfOthers(bool withANewPlan)
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            const int waits = 400;
            var table = $"messages_{Guid.NewGuid():N}"[..24]; // Its name finds the statement among those of other tests.
            var channel = new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = connectionString, MessageTable = table }));
            await channel.EnsureCreatedAsync();
            await ExecuteSqlServerAsync(connectionString, $"ALTER DATABASE CURRENT SET AUTO_UPDATE_STATISTICS OFF; UPDATE STATISTICS {channel.MessageTable} WITH FULLSCAN;");
            await AskAsync();
            await ExecuteSqlServerAsync(
                connectionString,
                $"""
                INSERT INTO {channel.MessageTable} (id, correlation_id, envelope_json, expires_at)
                SELECT TOP (50000) NEWID(), CONCAT('other-', ROW_NUMBER() OVER (ORDER BY (SELECT NULL))), REPLICATE('x', 300), DATEADD(hour, 1, SYSUTCDATETIME())
                FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
                {(withANewPlan ? $"EXEC sp_recompile N'{channel.MessageTable}';" : "")}
                """);

            await AskAsync();

            // The way down the index for each of the waits, and for the empty rows that fill the statement up.
            Assert.InRange(await PagesReadAsync(), 1, 5 * 512);

            async Task AskAsync()
            {
                var since = DateTimeOffset.UtcNow.AddHours(-1);
                var pages = await channel.LoadFirstPagesAsync([.. Enumerable.Range(0, waits).Select(n => ($"wait-{n}", since, true))], 64, None);
                Assert.All(pages, static page => Assert.Empty(page!));
            }

            async Task<long> PagesReadAsync()
            {
                await using var connection = new SqlConnection(connectionString);
                await connection.OpenAsync();
                await using var command = new SqlCommand(
                    """
                    SELECT TOP (1) stats.last_logical_reads
                    FROM sys.dm_exec_query_stats AS stats CROSS APPLY sys.dm_exec_sql_text(stats.sql_handle) AS statement
                    WHERE statement.text LIKE N'%AS asked (n%' + @table + N'%' AND statement.text NOT LIKE N'%dm_exec%'
                    ORDER BY stats.last_execution_time DESC;
                    """,
                    connection);
                command.Parameters.AddWithValue("@table", table);
                return Assert.IsType<long>(await command.ExecuteScalarAsync());
            }
        });
    }

    // ---------------------------------------------------------------------------------------
    // SQL Server: a large response
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The largest response the ingress takes, 8 Mi characters. Read at once, its time grows with the square of its size; the
    /// channel must not take much longer for it than a plain stream reader does.
    /// </summary>
    [Fact]
    public async Task SqlServer_ALargeResponse_CostsWhatItsSizeDoes()
    {
        await WithSqlServerDatabaseAsync(async connectionString =>
        {
            const int characters = 8 * 1024 * 1024;
            var channel = SqlServerStore(connectionString, "large");
            var id = Guid.NewGuid();
            var envelope = "\"" + new string('x', characters - 2) + "\"";
            await channel.InsertMessageAsync(id, "large", envelope, Ttl, None);
            var since = DateTimeOffset.UtcNow.AddHours(-1);

            var (byItself, page, one) = (TimeSpan.MaxValue, TimeSpan.MaxValue, TimeSpan.MaxValue);
            for (var attempt = 0; attempt < 3; attempt++)
            {
                byItself = await FasterAsync(byItself, async () => Assert.Equal(characters, (await StreamAsync()).Length));
                page = await FasterAsync(page, async () => Assert.Equal(envelope, Assert.Single(await channel.LoadMessagesAsync("large", since, 64, null, null, None)).EnvelopeJson));
                one = await FasterAsync(one, async () => Assert.Equal(envelope, Assert.Single(await channel.LoadMessagesByIdAsync("large", [id], None)).EnvelopeJson));
            }

            Assert.True(page < 5 * byItself && one < 5 * byItself, $"As a stream {byItself}, in a page {page}, by its id {one}.");

            async Task<string> StreamAsync()
            {
                await using var connection = new SqlConnection(connectionString);
                await connection.OpenAsync();
                await using var command = new SqlCommand($"SELECT envelope_json FROM {channel.MessageTable} WHERE id = @id;", connection);
                command.Parameters.AddWithValue("@id", id);
                await using var reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess);
                Assert.True(await reader.ReadAsync());
                using var text = reader.GetTextReader(0);
                var whole = new StringBuilder();
                var buffer = new char[8192];
                int read;
                while ((read = await text.ReadAsync(buffer)) > 0)
                    whole.Append(buffer, 0, read);
                return whole.ToString();
            }
        });

        static async Task<TimeSpan> FasterAsync(TimeSpan best, Func<Task> run)
        {
            var startedAt = Stopwatch.GetTimestamp();
            await run();
            var took = Stopwatch.GetElapsedTime(startedAt);
            return took < best ? took : best;
        }
    }

    // ---------------------------------------------------------------------------------------
    // MongoDB: the change stream
    // ---------------------------------------------------------------------------------------

    /// <summary>
    /// The application's connection string names a read concern, <c>local</c> being the server's own default. A change stream
    /// reads at majority alone and is refused with any other, so the channel would find the responses of other processes with its
    /// sweep only, more than a second late, and warn every few seconds.
    /// </summary>
    [Theory]
    [InlineData("local")]
    [InlineData("available")]
    [InlineData("majority")]
    public async Task MongoDb_TheChangeStream_WorksWithTheReadConcernOfTheApplication(string level)
    {
        var databaseName = $"ar_round71_{Guid.NewGuid():N}";
        var client = new MongoClient(Fixture.MongoDbConnectionString + $"&readConcernLevel={level}");
        try
        {
            using var store = new MongoDbChannelStore(client.GetDatabase(databaseName), Options.Create(new MongoDbAsyncResponseChannelOptions()));
            await store.EnsureCreatedAsync();
            using var stop = new CancellationTokenSource();
            var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var heard = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var watching = store.WatchMessagesAsync(
                correlationId =>
                {
                    heard.TrySetResult(correlationId);
                    return Task.CompletedTask;
                },
                stop.Token,
                () => opened.TrySetResult());
            try
            {
                var first = await Task.WhenAny(opened.Task, watching).WaitAsync(DefaultTimeout);
                Assert.True(first == opened.Task, $"The change stream was not opened: {watching.Exception?.InnerException?.Message}");
                await store.InsertMessageAsync(Guid.NewGuid(), "corr", "\"x\"", Ttl, None);
                Assert.Equal("corr", await heard.Task.WaitAsync(DefaultTimeout));
            }
            finally
            {
                await stop.CancelAsync();
                await watching.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
            }
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Everything a channel does
    // ---------------------------------------------------------------------------------------

    private static async Task UseEverythingAsync(PostgreSqlChannelSql channel)
    {
        var (first, second, registration) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var start = await channel.GetSubscriptionStartAsync(None);
        await channel.UpsertSubscriberAsync("corr", registration, "host", Ttl, None);
        await channel.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = registration }, Ttl, None);
        await channel.HeartbeatSubscribersAsync("host", [("corr", registration), ("other", Guid.NewGuid())], Ttl, None);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr", None));
        Assert.Single(await channel.LoadRecoveryStatesAsync("corr", None));
        var stored = await channel.InsertMessageAsync(first, "corr", "\"x\"", Ttl, None);
        Assert.Equal(stored.CreatedAtUtc, (await channel.InsertMessageAsync(first, "corr", "\"x\"", Ttl, None)).CreatedAtUtc);
        await channel.InsertMessageAsync(second, "corr", "\"y\"", Ttl, None);
        Assert.Equal(["\"x\"", "\"y\""], (await channel.LoadMessagesAsync("corr", start.ServerTimeUtc.AddSeconds(-1), 64, null, null, None)).Select(static message => message.EnvelopeJson));
        Assert.True(await channel.TryClaimForDeliveryAsync(first, None));
        Assert.False(await channel.TryClaimForRecoveryAsync(first, None));
        Assert.True(await channel.TryClaimForRecoveryAsync(second, None));
        Assert.False(await channel.TryClaimForDeliveryAsync(second, None));
        Assert.True(await channel.IsMessageAcknowledgedAsync(first, None));
        Assert.False(await channel.IsMessageAcknowledgedAsync(second, None));
        Assert.True(await channel.MessageExistsAsync(first, None));
        Assert.Equal([first, second], (await channel.LoadMessagesByIdAsync("corr", [second, first], None)).Select(static message => message.Id));
        Assert.True(await channel.DeleteRecoveryStateAsync("corr", registration, None));
        Assert.False(await channel.DeleteRecoveryStateAsync("corr", registration, None));
        await channel.DeleteSubscriberAsync("corr", registration, None);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr", None));
    }

    private static async Task UseEverythingAsync(SqlServerChannelSql channel)
    {
        var (first, second, registration) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var start = await channel.GetSubscriptionStartAsync(None);
        await channel.UpsertSubscriberAsync("corr", registration, "host", Ttl, None);
        await channel.SaveRecoveryStateAsync("corr", new RecoveryState { CorrelationId = "corr", RegistrationId = registration }, Ttl, None);
        await channel.HeartbeatSubscribersAsync("host", [("corr", registration), ("other", Guid.NewGuid())], Ttl, None);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr", None));
        Assert.Single(await channel.LoadRecoveryStatesAsync("corr", None));
        await channel.InsertMessageAsync(first, "corr", "\"x\"", Ttl, None);
        await channel.InsertMessageAsync(second, "corr", "\"y\"", Ttl, None);
        Assert.Equal(2, (await channel.LoadMessagesAsync("corr", start.ServerTimeUtc.AddSeconds(-1), 64, null, null, None)).Count);
        Assert.True(await channel.TryClaimForDeliveryAsync(first, None));
        Assert.True(await channel.TryClaimForRecoveryAsync(second, None));
        Assert.True(await channel.IsMessageAcknowledgedAsync(first, None));
        Assert.Equal(2, (await channel.LoadMessagesByIdAsync("corr", [first, second], None)).Count);
        var scanned = 0;
        await foreach (var _ in channel.ScanRecoveryStateJsonAsync(None))
            scanned++;
        Assert.Equal(1, scanned);
        Assert.True(await channel.DeleteRecoveryStateAsync("corr", registration, None));
        Assert.False(await channel.DeleteRecoveryStateAsync("corr", registration, None));
        await channel.DeleteSubscriberAsync("corr", registration, None);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("corr", None));
    }

    /// <summary>Runs <paramref name="body"/> while the channel listens; what it is given waits for a payload.</summary>
    private static async Task ListenAsync(PostgreSqlChannelSql channel, Func<Func<string, Task>, Task> body)
    {
        var heard = new ConcurrentDictionary<string, TaskCompletionSource>();
        TaskCompletionSource Of(string payload) => heard.GetOrAdd(payload, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
        var listening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();
        var host = channel.ExecuteListenAsync(
            payload =>
            {
                Of(payload!).TrySetResult();
                return Task.CompletedTask;
            },
            stop.Token,
            () => listening.TrySetResult());
        try
        {
            Assert.Same(listening.Task, await Task.WhenAny(listening.Task, host).WaitAsync(DefaultTimeout));
            await body(payload => Of(payload).Task.WaitAsync(DefaultTimeout));
        }
        finally
        {
            await stop.CancelAsync();
            await host.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext); // Ends as cancelled.
        }
    }

    // ---------------------------------------------------------------------------------------
    // Servers
    // ---------------------------------------------------------------------------------------

    private static IOptions<PostgreSqlAsyncResponseChannelOptions> PostgreSqlOptions(string schema, bool autoCreateSchema = true)
        => Options.Create(new PostgreSqlAsyncResponseChannelOptions { SchemaName = schema, AutoCreateSchema = autoCreateSchema });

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

    private async Task WithPostgreSqlSchemaAsync(string prefix, Func<string, NpgsqlDataSource, Task> body)
    {
        var schema = $"ar71_{prefix}_{Guid.NewGuid():N}"[..40];
        await using var dataSource = NpgsqlDataSource.Create(PostgreSqlConnectionString);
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
    private static SqlServerChannelSql SqlServerStore(string connectionString, string pool, bool autoCreateSchema = true)
        => new(Options.Create(new SqlServerAsyncResponseChannelOptions
        {
            ConnectionString = new SqlConnectionStringBuilder(connectionString) { ApplicationName = pool }.ConnectionString,
            AutoCreateSchema = autoCreateSchema
        }));

    /// <summary>A database of its own: these tests change the tables of the default schema and create logins.</summary>
    private async Task WithSqlServerDatabaseAsync(Func<string, Task> body)
    {
        var database = $"ar_round71_{Guid.NewGuid():N}";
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

    /// <summary>A trigger that writes a row elsewhere, as those of auditing tools do. The first one creates that table.</summary>
    private static string AuditTrigger(string name, string table, string actions)
        => $"""
           IF OBJECT_ID(N'dbo.audit') IS NULL CREATE TABLE dbo.audit (at datetime2 NOT NULL, what sysname NOT NULL);
           EXEC(N'CREATE TRIGGER dbo.{name} ON {table} AFTER {actions} AS BEGIN SET NOCOUNT ON; INSERT INTO dbo.audit SELECT SYSUTCDATETIME(), N''{name}''; END');
           """;

    /// <summary>The connection string of a login with the rights that docs/sqlserver.md lists for the channel, and no others.</summary>
    private static async Task<string> DataRightsOnlyAsync(string connectionString, SqlServerChannelSql owner)
    {
        var login = $"{new SqlConnectionStringBuilder(connectionString).InitialCatalog}_login";
        const string password = "Data-Rights-Only-1!";
        await ExecuteSqlServerAsync(
            connectionString,
            $"""
            CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;
            CREATE USER [{login}] FOR LOGIN [{login}];
            GRANT SELECT, INSERT, UPDATE, DELETE ON {owner.RecoveryTable} TO [{login}];
            GRANT SELECT, INSERT, UPDATE, DELETE ON {owner.MessageTable} TO [{login}];
            GRANT SELECT, INSERT, UPDATE, DELETE ON {owner.SubscriberTable} TO [{login}];
            GRANT UPDATE ON {owner.AckSequence} TO [{login}];
            """);
        return new SqlConnectionStringBuilder(connectionString) { UserID = login, Password = password }.ConnectionString;
    }

    private async Task DropLoginAsync(string connectionString)
    {
        var login = new SqlConnectionStringBuilder(connectionString).UserID;
        SqlConnection.ClearAllPools(); // A login with a session, pooled ones included, cannot be dropped.
        await ExecuteSqlServerAsync(
            Fixture.SqlServerConnectionString,
            $"""
            DECLARE @kill nvarchar(max) = N'';
            SELECT @kill += N'KILL ' + CONVERT(nvarchar(10), session_id) + N';' FROM sys.dm_exec_sessions WHERE login_name = N'{login}';
            EXEC(@kill);
            DROP LOGIN [{login}];
            """);
    }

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
