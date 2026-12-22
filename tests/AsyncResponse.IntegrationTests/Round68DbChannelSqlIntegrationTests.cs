using System.Net;
using System.Net.Sockets;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 68 against real servers, for what the scripted wire servers of
/// <c>Round68DbChannelSqlTests</c> cannot prove: which metadata SQL Server shows a login that has
/// only data rights, that the documented scripts are all a manually managed channel schema needs,
/// when PostgreSQL stamps a response whose envelope is still uploading, and that a recovery-claimed
/// row comes back from the sweep's page without its envelope.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round68DbChannelSqlIntegrationTests(DataBatchFixture fixture) : IntegrationTestBase(fixture)
{
    private const string OpenEnvelope = """{"Success":true,"Payload":"open"}""";
    private const string ClaimedEnvelope = """{"Success":true,"Payload":"claimed"}""";
    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The rights docs/sqlserver.md lists for the runtime login are enough, granted one by one or
    /// through the two fixed roles, whether or not the stores may create their schema. Before:
    /// SQL Server hides the text of column defaults from such a login, the stores read that as "no
    /// default", and every operation failed.
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task SqlServer_ALoginWithDataRightsOnly_RunsTheChannelAndTheTransport(bool autoCreateSchema, bool throughRoles)
    {
        await WithSqlServerSchemaAsync("data_rights", async schema =>
        {
            var channelOwner = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            await channelOwner.EnsureCreatedAsync();
            using var transportOwner = new SqlServerTransportStore(Options.Create(SqlServerTransportOptions(schema)));
            await transportOwner.EnsureCreatedAsync();

            var login = $"{schema}_login";
            const string password = "Data-Rights-Only-1!";
            await ExecuteSqlServerAsync($"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;");
            await ExecuteSqlServerAsync($"CREATE USER [{login}] FOR LOGIN [{login}];");
            try
            {
                await ExecuteSqlServerAsync(throughRoles
                    ? $"""
                       ALTER ROLE db_datareader ADD MEMBER [{login}];
                       ALTER ROLE db_datawriter ADD MEMBER [{login}];
                       """
                    : $"""
                       GRANT SELECT, INSERT, UPDATE, DELETE ON {channelOwner.RecoveryTable} TO [{login}];
                       GRANT SELECT, INSERT, UPDATE, DELETE ON {channelOwner.MessageTable} TO [{login}];
                       GRANT SELECT, INSERT, UPDATE, DELETE ON {channelOwner.SubscriberTable} TO [{login}];
                       GRANT SELECT, INSERT, UPDATE, DELETE ON {transportOwner.MessageTable} TO [{login}];
                       GRANT UPDATE ON {channelOwner.AckSequence} TO [{login}];
                       """);
                var connectionString = new SqlConnectionStringBuilder(Fixture.SqlServerConnectionString)
                {
                    UserID = login,
                    Password = password,
                    Pooling = false
                }.ConnectionString;

                // The premise: this login sees that columns have defaults, but not what they are.
                var hiddenDefaults = await SqlServerScalarAsync(
                    connectionString,
                    $"""
                    SELECT COUNT(*)
                    FROM sys.columns c
                    JOIN sys.tables t ON t.object_id = c.object_id
                    JOIN sys.schemas s ON s.schema_id = t.schema_id
                    LEFT JOIN sys.default_constraints dc ON dc.object_id = c.default_object_id
                    WHERE s.name = N'{schema}' AND c.default_object_id <> 0 AND dc.definition IS NULL;
                    """);
                Assert.True((int)hiddenDefaults! > 0, "The login was expected not to see the text of the column defaults.");

                var channelOptions = SqlServerChannelOptions(schema);
                channelOptions.ConnectionString = connectionString;
                channelOptions.AutoCreateSchema = autoCreateSchema;
                var channel = new SqlServerChannelSql(Options.Create(channelOptions));
                await UseEveryChannelTableAsync(channel);

                var transportOptions = SqlServerTransportOptions(schema);
                transportOptions.ConnectionString = connectionString;
                transportOptions.AutoCreateSchema = autoCreateSchema;
                using var transport = new SqlServerTransportStore(Options.Create(transportOptions));
                var jobId = Guid.NewGuid();
                await transport.PublishAsync(jobId, transportOptions.WorkerQueue, "{}", null, CancellationToken.None);
                var delivery = await transport.TryClaimAsync(transportOptions.WorkerQueue, transportOptions.LockTimeout, CancellationToken.None);
                Assert.NotNull(delivery);
                Assert.Equal(jobId, delivery.Id);
                await delivery.AckAsync();
            }
            finally
            {
                await ExecuteSqlServerAsync($"DROP USER IF EXISTS [{login}];");
                await ExecuteSqlServerAsync($"IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];");
            }
        });
    }

    /// <summary>
    /// While the tables are absent the channel names them and the script to run; once the script of
    /// docs/sqlserver.md has run, the same store works, without a restart and also without the one
    /// default the page calls optional. Before: the message asked for an ALTER TABLE of a table that
    /// was not there, the page had no script, and the optional default was required.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SqlServer_TheDocumentedChannelScript_IsAllAManualSchemaNeeds(bool withOptionalDefault)
    {
        await WithSqlServerSchemaAsync("docs_script", async schema =>
        {
            var options = SqlServerChannelOptions(schema);
            options.AutoCreateSchema = false;
            var channel = new SqlServerChannelSql(Options.Create(options));

            var absent = await Assert.ThrowsAsync<InvalidOperationException>(() => channel.GetSubscriptionStartAsync(CancellationToken.None));
            AssertNamesTheAbsentTables(absent.Message, "docs/sqlserver.md", channel.RecoveryTable, channel.MessageTable, channel.SubscriberTable);

            var script = DocumentedChannelScript("sqlserver.md", withOptionalDefault, "registered_at datetime2 NOT NULL", " DEFAULT SYSUTCDATETIME()")
                .Replace("dbo.", $"[{schema}].", StringComparison.Ordinal);
            await ExecuteSqlServerAsync($"CREATE SCHEMA [{schema}];");
            await ExecuteSqlServerAsync(script);

            await UseEveryChannelTableAsync(channel);
        });
    }

    /// <summary>The PostgreSQL half of <see cref="SqlServer_TheDocumentedChannelScript_IsAllAManualSchemaNeeds"/>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostgreSql_TheDocumentedChannelScript_IsAllAManualSchemaNeeds(bool withOptionalDefault)
    {
        await WithPostgreSqlSchemaAsync("docs", async (schema, dataSource) =>
        {
            var options = PostgreSqlChannelOptions(schema);
            options.AutoCreateSchema = false;
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(options));

            var absent = await Assert.ThrowsAsync<InvalidOperationException>(() => channel.GetSubscriptionStartAsync(CancellationToken.None));
            AssertNamesTheAbsentTables(absent.Message, "docs/postgresql.md", channel.RecoveryTable, channel.MessageTable, channel.SubscriberTable);

            var script = DocumentedChannelScript("postgresql.md", withOptionalDefault, "registered_at timestamptz NOT NULL", " DEFAULT now()")
                .Replace("public.", $"\"{schema}\".", StringComparison.Ordinal);
            await ExecutePostgreSqlAsync(dataSource, $"CREATE SCHEMA \"{schema}\";");
            await ExecutePostgreSqlAsync(dataSource, script);

            await UseEveryChannelTableAsync(channel);
        });
    }

    /// <summary>
    /// A response is stamped when its row is written, not when its statement began: the upload of
    /// the envelope is held half way while the server already has the statement's text, and the row
    /// written after that is stamped after it. Before: the stamp was <c>now()</c>, the start of the
    /// transaction the server opened on the statement's text, so a large response on a slow link
    /// was seconds old when it became visible, behind the cursor of a waiter that had read a later one.
    /// </summary>
    [Fact]
    public async Task PostgreSql_AResponse_IsStampedAfterItsEnvelopeHasArrived()
    {
        await WithPostgreSqlSchemaAsync("upload", async (schema, direct) =>
        {
            var database = new NpgsqlConnectionStringBuilder(Fixture.PostgreSqlConnectionString);
            await using var gate = new UploadGate(database.Host!, database.Port);
            database.Host = IPAddress.Loopback.ToString();
            database.Port = gate.Port;
            // The text of a prepared statement is not sent again, and its transaction starts later.
            database.MaxAutoPrepare = 0;
            await using var gated = NpgsqlDataSource.Create(database.ConnectionString);
            var channel = new PostgreSqlChannelSql(gated, Options.Create(PostgreSqlChannelOptions(schema)));
            await channel.EnsureCreatedAsync();

            // The statement's text is in the first kilobyte; the envelope is far larger than what is let through.
            gate.HoldAfter(64 * 1024);
            var id = Guid.NewGuid();
            var insert = channel.InsertMessageAsync(id, "upload", $"\"{new string('x', 1024 * 1024)}\"", Retention, CancellationToken.None);
            var waiting = await PollAsync(
                async () => (long)(await PostgreSqlScalarAsync(
                    direct,
                    $"""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE pid <> pg_backend_pid() AND state = 'active' AND xact_start IS NOT NULL
                      AND query LIKE '%inserted AS%' AND query LIKE '%{schema}%';
                    """))!,
                count => count > 0,
                DefaultTimeout);
            Assert.True(waiting > 0, $"The insert never reached the server: {insert.Exception?.GetBaseException().Message ?? "it is still running"}");
            var whileUploading = new DateTimeOffset((DateTime)(await PostgreSqlScalarAsync(direct, "SELECT clock_timestamp();"))!);
            Assert.False(insert.IsCompleted);

            gate.Release();
            var message = await insert.WaitAsync(DefaultTimeout);

            Assert.True(
                message.CreatedAtUtc >= whileUploading,
                $"created_at is {message.CreatedAtUtc:O}, but the envelope was still uploading at {whileUploading:O}.");
            // The retention counts from the same moment, not from the start of the upload.
            var expiresAt = new DateTimeOffset((DateTime)(await PostgreSqlScalarAsync(direct, $"SELECT expires_at FROM {channel.MessageTable} WHERE id = '{id}';"))!);
            Assert.True(expiresAt >= whileUploading + Retention, $"expires_at is {expiresAt:O}, less than {Retention} after {whileUploading:O}.");
        });
    }

    /// <summary>
    /// The sweep's page carries the envelope of open rows only; the by-id read carries it for any.
    /// Before: a recovery-claimed row, which never gets an <c>acked_at</c>, shipped its envelope on
    /// every pass of the sweep.
    /// </summary>
    [Fact]
    public async Task PostgreSql_ARecoveryClaimedRow_IsHeaderOnlyInThePage_AndHydratedById()
    {
        await WithPostgreSqlSchemaAsync("claimed", async (schema, dataSource) =>
        {
            var channel = new PostgreSqlChannelSql(dataSource, Options.Create(PostgreSqlChannelOptions(schema)));
            var since = (await channel.GetServerTimeUtcAsync(CancellationToken.None)).AddSeconds(-1);
            var (open, claimed) = (Guid.NewGuid(), Guid.NewGuid());
            await channel.InsertMessageAsync(open, "corr", OpenEnvelope, Retention, CancellationToken.None);
            await channel.InsertMessageAsync(claimed, "corr", ClaimedEnvelope, Retention, CancellationToken.None);
            Assert.True(await channel.TryClaimForRecoveryAsync(claimed, CancellationToken.None));

            var page = await channel.LoadMessagesAsync("corr", since, 16, null, null, CancellationToken.None);
            Assert.Equal(OpenEnvelope, Assert.Single(page, message => message.Id == open).EnvelopeJson);
            Assert.Null(Assert.Single(page, message => message.Id == claimed).EnvelopeJson);

            var hydrated = Assert.Single(await channel.LoadMessagesByIdAsync("corr", [claimed], CancellationToken.None));
            Assert.Equal(ClaimedEnvelope, hydrated.EnvelopeJson);
        });
    }

    /// <inheritdoc cref="PostgreSql_ARecoveryClaimedRow_IsHeaderOnlyInThePage_AndHydratedById"/>
    [Fact]
    public async Task SqlServer_ARecoveryClaimedRow_IsHeaderOnlyInThePage_AndHydratedById()
    {
        await WithSqlServerSchemaAsync("claimed", async schema =>
        {
            var channel = new SqlServerChannelSql(Options.Create(SqlServerChannelOptions(schema)));
            var since = (await channel.GetServerTimeUtcAsync(CancellationToken.None)).AddSeconds(-1);
            var (open, claimed) = (Guid.NewGuid(), Guid.NewGuid());
            await channel.InsertMessageAsync(open, "corr", OpenEnvelope, Retention, CancellationToken.None);
            await channel.InsertMessageAsync(claimed, "corr", ClaimedEnvelope, Retention, CancellationToken.None);
            Assert.True(await channel.TryClaimForRecoveryAsync(claimed, CancellationToken.None));

            var page = await channel.LoadMessagesAsync("corr", since, 16, null, null, CancellationToken.None);
            Assert.Equal(OpenEnvelope, Assert.Single(page, message => message.Id == open).EnvelopeJson);
            Assert.Null(Assert.Single(page, message => message.Id == claimed).EnvelopeJson);

            var hydrated = Assert.Single(await channel.LoadMessagesByIdAsync("corr", [claimed], CancellationToken.None));
            Assert.Equal(ClaimedEnvelope, hydrated.EnvelopeJson);
        });
    }

    /// <inheritdoc cref="PostgreSql_ARecoveryClaimedRow_IsHeaderOnlyInThePage_AndHydratedById"/>
    [Fact]
    public async Task MongoDb_ARecoveryClaimedDocument_IsHeaderOnlyInThePage_AndHydratedById()
    {
        using var client = new MongoClient(Fixture.MongoDbConnectionString);
        var databaseName = $"itest_claimed_{Guid.NewGuid():N}";
        try
        {
            using var channel = new MongoDbChannelStore(client.GetDatabase(databaseName), Options.Create(new MongoDbAsyncResponseChannelOptions()));
            var since = (await channel.GetServerTimeUtcAsync(CancellationToken.None)).AddSeconds(-1);
            var (open, claimed) = (Guid.NewGuid(), Guid.NewGuid());
            await channel.InsertMessageAsync(open, "corr", OpenEnvelope, Retention, CancellationToken.None);
            await channel.InsertMessageAsync(claimed, "corr", ClaimedEnvelope, Retention, CancellationToken.None);
            Assert.True(await channel.TryClaimForRecoveryAsync(claimed, CancellationToken.None));

            var page = await channel.LoadMessagesAsync("corr", since, 16, null, null, CancellationToken.None);
            Assert.Equal(OpenEnvelope, Assert.Single(page, message => message.Id == open).EnvelopeJson);
            Assert.Null(Assert.Single(page, message => message.Id == claimed).EnvelopeJson);

            var hydrated = Assert.Single(await channel.LoadMessagesByIdAsync("corr", [claimed], CancellationToken.None));
            Assert.Equal(ClaimedEnvelope, hydrated.EnvelopeJson);
        }
        finally
        {
            await client.DropDatabaseAsync(databaseName);
        }
    }

    // ---------------------------------------------------------------------------------------
    // One operation on every channel table and on the sequence
    // ---------------------------------------------------------------------------------------

    private static async Task UseEveryChannelTableAsync(SqlServerChannelSql channel)
    {
        var (startedAt, startSeq) = await channel.GetSubscriptionStartAsync(CancellationToken.None);
        Assert.True(startSeq > 0);

        var registration = new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() };
        await channel.SaveRecoveryStateAsync("corr", registration, Retention, CancellationToken.None);
        Assert.Single(await channel.LoadRecoveryStatesAsync("corr", CancellationToken.None));
        Assert.True(await channel.DeleteRecoveryStateAsync("corr", registration.RegistrationId, CancellationToken.None));

        await channel.UpsertSubscriberAsync("corr", registration.RegistrationId, "instance", Retention, CancellationToken.None);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr", CancellationToken.None));
        await channel.DeleteSubscriberAsync("corr", registration.RegistrationId, CancellationToken.None);

        var id = Guid.NewGuid();
        await channel.InsertMessageAsync(id, "corr", OpenEnvelope, Retention, CancellationToken.None);
        Assert.Single(await channel.LoadMessagesAsync("corr", startedAt.AddSeconds(-1), 16, null, null, CancellationToken.None));
        Assert.True(await channel.TryClaimForDeliveryAsync(id, CancellationToken.None));
    }

    private static async Task UseEveryChannelTableAsync(PostgreSqlChannelSql channel)
    {
        var (startedAt, startSeq) = await channel.GetSubscriptionStartAsync(CancellationToken.None);
        Assert.True(startSeq > 0);

        var registration = new RecoveryState { CorrelationId = "corr", RegistrationId = Guid.NewGuid() };
        await channel.SaveRecoveryStateAsync("corr", registration, Retention, CancellationToken.None);
        Assert.Single(await channel.LoadRecoveryStatesAsync("corr", CancellationToken.None));
        Assert.True(await channel.DeleteRecoveryStateAsync("corr", registration.RegistrationId, CancellationToken.None));

        await channel.UpsertSubscriberAsync("corr", registration.RegistrationId, "instance", Retention, CancellationToken.None);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("corr", CancellationToken.None));
        await channel.DeleteSubscriberAsync("corr", registration.RegistrationId, CancellationToken.None);

        var id = Guid.NewGuid();
        await channel.InsertMessageAsync(id, "corr", OpenEnvelope, Retention, CancellationToken.None);
        Assert.Single(await channel.LoadMessagesAsync("corr", startedAt.AddSeconds(-1), 16, null, null, CancellationToken.None));
        Assert.True(await channel.TryClaimForDeliveryAsync(id, CancellationToken.None));
    }

    // ---------------------------------------------------------------------------------------
    // The documented scripts
    // ---------------------------------------------------------------------------------------

    private static void AssertNamesTheAbsentTables(string message, string page, params string[] tables)
    {
        Assert.Contains("do not exist", message, StringComparison.Ordinal);
        Assert.Contains(page, message, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER TABLE", message, StringComparison.Ordinal);
        foreach (var table in tables)
            Assert.Contains(table, message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The SQL block of a docs page's section "Creating the channel tables yourself", optionally
    /// without the default (<paramref name="defaultClause"/>) of <paramref name="column"/>.
    /// </summary>
    private static string DocumentedChannelScript(string page, bool withOptionalDefault, string column, string defaultClause)
    {
        var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "docs", page));
        var section = text.IndexOf("### Creating the channel tables yourself", StringComparison.Ordinal);
        Assert.True(section >= 0, $"docs/{page} has no section 'Creating the channel tables yourself'.");
        var start = text.IndexOf("```sql", section, StringComparison.Ordinal) + "```sql".Length;
        var script = text[start..text.IndexOf("```", start, StringComparison.Ordinal)];
        Assert.Contains(column + defaultClause, script, StringComparison.Ordinal);
        return withOptionalDefault ? script : script.Replace(column + defaultClause, column, StringComparison.Ordinal);
    }

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
            directory = directory.Parent!;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }

    // ---------------------------------------------------------------------------------------
    // Servers
    // ---------------------------------------------------------------------------------------

    private SqlServerAsyncResponseChannelOptions SqlServerChannelOptions(string schema)
        => new() { ConnectionString = Fixture.SqlServerConnectionString, SchemaName = schema };

    private SqlServerAsyncResponseTransportOptions SqlServerTransportOptions(string schema)
        => new() { ConnectionString = Fixture.SqlServerConnectionString, SchemaName = schema };

    private static PostgreSqlAsyncResponseChannelOptions PostgreSqlChannelOptions(string schema)
        => new() { SchemaName = schema, NotificationChannel = $"{schema}_channel" };

    private async Task ExecuteSqlServerAsync(string sql)
    {
        await using var connection = new SqlConnection(Fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> SqlServerScalarAsync(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync();
    }

    private static async Task ExecutePostgreSqlAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> PostgreSqlScalarAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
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
            await ExecutePostgreSqlAsync(dataSource, $"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
        }
    }

    /// <summary>
    /// A loopback TCP relay to the database that can stop forwarding what its clients upload, so a
    /// statement is seen half sent for as long as the test needs.
    /// </summary>
    private sealed class UploadGate : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly string _host;
        private readonly int _port;
        private readonly Task _accepting;
        private long _allowed = long.MaxValue;

        public UploadGate(string host, int port)
        {
            (_host, _port) = (host, port);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _accepting = AcceptAsync();
        }

        public int Port { get; }

        /// <summary>Lets about <paramref name="bytes"/> more through from the clients, then holds the rest until <see cref="Release"/>.</summary>
        public void HoldAfter(long bytes) => Interlocked.Exchange(ref _allowed, bytes);

        public void Release() => _released.TrySetResult();

        private async Task AcceptAsync()
        {
            var relays = new List<Task>();
            try
            {
                while (true)
                    relays.Add(RelayAsync(await _listener.AcceptTcpClientAsync(_stop.Token)));
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
            }

            await Task.WhenAll(relays);
        }

        private async Task RelayAsync(TcpClient client)
        {
            using var _ = client;
            using var server = new TcpClient();
            try
            {
                await server.ConnectAsync(_host, _port, _stop.Token);
                await Task.WhenAny(
                    PumpAsync(client.GetStream(), server.GetStream(), upload: true),
                    PumpAsync(server.GetStream(), client.GetStream(), upload: false));
            }
            catch (Exception)
            {
                // The client sees its connection close, which is all a relay can tell it.
            }
        }

        private async Task PumpAsync(NetworkStream from, NetworkStream to, bool upload)
        {
            var buffer = new byte[16 * 1024];
            try
            {
                int read;
                while ((read = await from.ReadAsync(buffer, _stop.Token)) > 0)
                {
                    if (upload && Interlocked.Add(ref _allowed, -read) < 0)
                        await _released.Task.WaitAsync(_stop.Token);
                    await to.WriteAsync(buffer.AsMemory(0, read), _stop.Token);
                }
            }
            catch (Exception)
            {
                // One side closed, or the test is over: this direction ends.
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            await _accepting;
            _stop.Dispose();
        }
    }
}
