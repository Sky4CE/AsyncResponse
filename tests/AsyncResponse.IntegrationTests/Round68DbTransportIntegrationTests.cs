using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using System.Collections.Concurrent;
using System.Globalization;
using System.Transactions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 68 (dbtransport) against real servers: a publish made inside the caller's
/// <see cref="TransactionScope"/> joins its transaction, and the two pieces of work that ride on that
/// publish — the dead-letter prune and the startup DDL — do not. The prune starts once the transaction
/// has ended.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round68DbTransportIntegrationTests(DataBatchFixture fixture)
{
    private const string EmptyJson = "{}";

    /// <summary>
    /// The prune ran on the publisher's enlisted connection. When its DELETE failed (a trigger refuses
    /// it here; a lock timeout or a missing DELETE permission does the same), PostgreSQL aborted the
    /// caller's transaction, the failure was swallowed as housekeeping, and Complete() then ended in a
    /// COMMIT the server answers with a rollback and Npgsql reports as success. Red before: no
    /// exception anywhere, and both rows missing.
    /// </summary>
    [Fact]
    public async Task PostgreSqlPublish_InAScope_CommitsWithTheCallersWork_WhenThePruneFails()
    {
        await WithPostgreSqlAsync("scope_prune", async (schema, dataSource, options) =>
        {
            var log = new WarningLogger<PostgreSqlTransportStore>();
            var store = new PostgreSqlTransportStore(dataSource, Options.Create(options), log);
            await store.EnsureCreatedAsync();
            var table = $"\"{schema}\".\"{options.MessageTable}\"";
            await ExecuteAsync(dataSource, $"""
                CREATE TABLE "{schema}".orders (id uuid PRIMARY KEY);
                INSERT INTO {table} (id, queue, payload_json, created_at)
                VALUES (gen_random_uuid(), '{options.DeadLetterQueue}', '{EmptyJson}', now() - interval '1 hour');
                CREATE FUNCTION "{schema}".refuse_delete() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'deletes are failing';
                END $$;
                CREATE TRIGGER refuse_delete BEFORE DELETE ON {table}
                    FOR EACH ROW EXECUTE FUNCTION "{schema}".refuse_delete();
                """);

            var order = Guid.NewGuid();
            var job = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await ExecuteAsync(dataSource, $"""INSERT INTO "{schema}".orders (id) VALUES ('{order}');""");
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                scope.Complete();
            }

            // The prune has run and failed by the time it is logged.
            await EventuallyAsync(() => Task.FromResult(log.Warnings.Count > 0));
            Assert.Equal(1L, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}".orders WHERE id = '{order}';"""));
            Assert.Equal(1L, await CountAsync(dataSource, $"SELECT count(*) FROM {table} WHERE id = '{job}';"));
        });
    }

    /// <summary>
    /// Guards the arrangement above, not the old defect: with a session of its own, the prune must not
    /// wait for a dead letter the publisher's open transaction has touched while the publisher waits for
    /// the prune. It runs once the scope has ended, and takes the dead letter that was left alone.
    /// </summary>
    [Fact]
    public async Task PostgreSqlPublish_InAScopeThatHoldsADeadLetter_DoesNotWaitForItself()
    {
        await WithPostgreSqlAsync("scope_lock", async (schema, dataSource, options) =>
        {
            var log = new WarningLogger<PostgreSqlTransportStore>();
            var store = new PostgreSqlTransportStore(dataSource, Options.Create(options), log);
            await store.EnsureCreatedAsync();
            var table = $"\"{schema}\".\"{options.MessageTable}\"";
            var replayed = Guid.NewGuid();
            await ExecuteAsync(dataSource, $"""
                INSERT INTO {table} (id, queue, payload_json, created_at)
                VALUES ('{replayed}', '{options.DeadLetterQueue}', '{EmptyJson}', now() - interval '1 hour'),
                       (gen_random_uuid(), '{options.DeadLetterQueue}', '{EmptyJson}', now() - interval '1 hour');
                """);

            var job = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                // Replaying a dead letter: take it out of the queue and publish its job again.
                await ExecuteAsync(dataSource, $"DELETE FROM {table} WHERE id = '{replayed}';");
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                scope.Complete();
            }

            await EventuallyAsync(async () => await CountAsync(dataSource, $"SELECT count(*) FROM {table};") == 1L);
            Assert.Equal(1L, await CountAsync(dataSource, $"SELECT count(*) FROM {table} WHERE id = '{job}';"));
            Assert.Empty(log.Warnings);
        });
    }

    /// <summary>
    /// The startup DDL joined the transaction of the publish that needed the table first, where Npgsql
    /// cannot begin the DDL's own. Red before: "A transaction is already in progress".
    /// </summary>
    [Fact]
    public async Task PostgreSqlStartupDdl_FirstNeededInAScope_Runs()
    {
        await WithPostgreSqlAsync("scope_ddl", async (schema, dataSource, options) =>
        {
            var store = new PostgreSqlTransportStore(dataSource, Options.Create(options));
            var job = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                scope.Complete();
            }

            Assert.Equal(1L, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}"."{options.MessageTable}" WHERE id = '{job}';"""));
        });
    }

    /// <summary>
    /// On SQL Server the DDL could join the caller's transaction, and the caller's rollback then took
    /// the table away from a store that had latched it as created. The job of the rolled-back scope is
    /// gone, as documented; the table is not. Red before: error 208 (invalid object name) from the
    /// second publish.
    /// </summary>
    [Fact]
    public async Task SqlServerStartupDdl_FirstNeededInAScopeThatRollsBack_KeepsTheTable()
    {
        await WithSqlServerAsync("scope_ddl", async (schema, options) =>
        {
            var store = new SqlServerTransportStore(Options.Create(options));
            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                // No Complete(): the caller rolls back.
                await store.PublishAsync(Guid.NewGuid(), options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            }

            var job = Guid.NewGuid();
            await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);

            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}];"));
            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM [{schema}].[{options.MessageTable}] WHERE id = '{job}';"));
        });
    }

    /// <summary>
    /// A SERIALIZABLE read in the caller's transaction keeps the next key of the id index locked until that
    /// transaction ends, and nothing sorts after the id of the expired dead letter here, so that is always
    /// the one. The prune ran within the publish, on a session of its own, and deleting the row takes that
    /// key as well, where READPAST does not help: the prune waited for the caller's transaction, the caller
    /// for the publish, and the publish for the prune. Red before: a publish that lasts until the command
    /// timeout, and the prune's failure in the log.
    /// </summary>
    [Fact]
    public async Task SqlServerPublish_InAScopeThatHasLockedADeadLettersKey_DoesNotWaitForItself()
    {
        await WithSqlServerAsync("scope_key", async (schema, options) =>
        {
            var log = new WarningLogger<SqlServerTransportStore>();
            var store = new SqlServerTransportStore(Options.Create(options), log);
            await store.EnsureCreatedAsync();
            var table = $"[{schema}].[{options.MessageTable}]";
            await SqlServerExecuteAsync($"""
                INSERT INTO {table} (id, queue, payload_json, created_at)
                VALUES ('FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF', N'{options.DeadLetterQueue}', N'{EmptyJson}', DATEADD(hour, -1, SYSUTCDATETIME()));
                """);

            var job = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await SqlServerExecuteAsync($"SELECT 1 FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE id = '{job}';");
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                Assert.Empty(log.Warnings);
                scope.Complete();
            }

            await EventuallyAsync(async () => await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table};") == 1);
            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table} WHERE id = '{job}';"));
            Assert.Empty(log.Warnings);
        });
    }

    /// <summary>The SQL Server twin of the PostgreSQL guard above.</summary>
    [Fact]
    public async Task SqlServerPublish_InAScopeThatHoldsADeadLetter_DoesNotWaitForItself()
    {
        await WithSqlServerAsync("scope_lock", async (schema, options) =>
        {
            var log = new WarningLogger<SqlServerTransportStore>();
            var store = new SqlServerTransportStore(Options.Create(options), log);
            await store.EnsureCreatedAsync();
            var table = $"[{schema}].[{options.MessageTable}]";
            var replayed = Guid.NewGuid();
            await SqlServerExecuteAsync($"""
                INSERT INTO {table} (id, queue, payload_json, created_at)
                VALUES ('{replayed}', N'{options.DeadLetterQueue}', N'{EmptyJson}', DATEADD(hour, -1, SYSUTCDATETIME())),
                       (NEWID(), N'{options.DeadLetterQueue}', N'{EmptyJson}', DATEADD(hour, -1, SYSUTCDATETIME()));
                """);

            var job = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await SqlServerExecuteAsync($"DELETE FROM {table} WHERE id = '{replayed}';");
                await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
                scope.Complete();
            }

            await EventuallyAsync(async () => await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table};") == 1);
            Assert.Equal(1, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table} WHERE id = '{job}';"));
            Assert.Empty(log.Warnings);
        });
    }

    /// <summary>
    /// SQL Server keeps a pooled session's isolation level from one user to the next, and refuses
    /// READPAST under SERIALIZABLE, which a <see cref="TransactionScope"/> has unless told otherwise. A
    /// pool of one hands the claim the very session the transaction used, as the last-in-first-out pool
    /// of a host does. Red before: error 650 from the claim, and a prune that never deletes.
    /// </summary>
    [Fact]
    public async Task SqlServerClaimAndPrune_OnASessionLeftSerializable_StillWork()
    {
        await WithSqlServerAsync("scope_level", async (schema, options) =>
        {
            options.ConnectionString = new SqlConnectionStringBuilder(options.ConnectionString) { MaxPoolSize = 1 }.ConnectionString;
            var log = new WarningLogger<SqlServerTransportStore>();
            var store = new SqlServerTransportStore(Options.Create(options), log);
            await store.EnsureCreatedAsync();
            var table = $"[{schema}].[{options.MessageTable}]";
            await SqlServerExecuteAsync($"""
                INSERT INTO {table} (id, queue, payload_json, created_at)
                VALUES (NEWID(), N'{options.DeadLetterQueue}', N'{EmptyJson}', DATEADD(hour, -1, SYSUTCDATETIME()));
                """);

            await LeaveSerializableAsync(options.ConnectionString);
            var job = Guid.NewGuid();
            await store.PublishAsync(job, options.WorkerQueue, EmptyJson, null, CancellationToken.None);
            Assert.Empty(log.Warnings);
            Assert.Equal(0, await SqlServerScalarAsync($"SELECT COUNT(*) FROM {table} WHERE queue = N'{options.DeadLetterQueue}';"));

            await LeaveSerializableAsync(options.ConnectionString);
            var delivery = await store.TryClaimAsync(options.WorkerQueue, TimeSpan.FromSeconds(30), CancellationToken.None);
            Assert.Equal(job, delivery?.Id);
        });

        static async Task LeaveSerializableAsync(string connectionString)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var transaction = connection.BeginTransaction(System.Data.IsolationLevel.Serializable);
            await transaction.CommitAsync();
        }
    }

    private async Task WithPostgreSqlAsync(string prefix, Func<string, NpgsqlDataSource, PostgreSqlAsyncResponseTransportOptions, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        try
        {
            await body(schema, dataSource, new PostgreSqlAsyncResponseTransportOptions
            {
                SchemaName = schema,
                NotificationChannel = $"{schema}_transport",
                DeadLetterRetention = TimeSpan.FromSeconds(30)
            });
        }
        finally
        {
            await ExecuteAsync(dataSource, $"""DROP SCHEMA IF EXISTS "{schema}" CASCADE;""");
        }
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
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

    private async Task WithSqlServerAsync(string prefix, Func<string, SqlServerAsyncResponseTransportOptions, Task> body)
    {
        var schema = $"ar_{prefix}_{Guid.NewGuid():N}";
        var options = new SqlServerAsyncResponseTransportOptions
        {
            ConnectionString = fixture.SqlServerConnectionString,
            SchemaName = schema,
            DeadLetterRetention = TimeSpan.FromSeconds(30)
        };
        try
        {
            await body(schema, options);
        }
        finally
        {
            await SqlServerExecuteAsync($"DROP TABLE IF EXISTS [{schema}].[{options.MessageTable}]; DROP SCHEMA IF EXISTS [{schema}];");
        }
    }

    // The store's own connection string: inside a scope SqlClient then hands both the one enlisted
    // connection, where a second one would need a distributed transaction.
    private async Task SqlServerExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    private async Task<int> SqlServerScalarAsync(string sql)
    {
        await using var connection = new SqlConnection(fixture.SqlServerConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return (int)(await command.ExecuteScalarAsync())!;
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        using var hangGuard = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        while (!await condition())
            await Task.Delay(50, hangGuard.Token);
    }

    /// <summary>Keeps the lines at Warning and above.</summary>
    private sealed class WarningLogger<T> : ILogger<T>
    {
        private readonly ConcurrentQueue<string> _warnings = new();

        public IReadOnlyCollection<string> Warnings => _warnings;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                _warnings.Enqueue(formatter(state, exception));
        }
    }
}
