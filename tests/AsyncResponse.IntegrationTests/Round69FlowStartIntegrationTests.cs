using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using System.Collections.Concurrent;
using System.Globalization;
using System.Transactions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 69: a flow started inside the caller's <see cref="TransactionScope"/>, against real PostgreSQL and SQL
/// Server. The start job and the caller's own writes share one fate, and nothing the engine does on the side
/// may undo those writes or outlive them.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69FlowStartIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    public enum Database
    {
        PostgreSql,
        SqlServer
    }

    public sealed record ShipInput(int Order);

    /// <summary>The orders the flow has shipped.</summary>
    public sealed class Shipments
    {
        public ConcurrentDictionary<int, bool> Orders { get; } = new();
    }

    public sealed class ShipFlow(Shipments shipments) : IDurableFlow<ShipInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ShipInput input)
            => flow.StepAsync("ship", () =>
            {
                shipments.Orders[input.Order] = true;
                return Task.CompletedTask;
            });
    }

    /// <summary>
    /// A broker that is faster than the caller: the worker has created and run the flow by the time the publish
    /// returns, in a transaction of its own, as on any broker that does not join the caller's.
    /// </summary>
    private sealed class ImmediateTransport(Func<IServiceProvider> worker) : IWorkerTransport
    {
        public async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            using var workersOwn = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await worker().GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(AsyncResponseJson.Serialize(job));
            workersOwn.Complete();
        }
    }

    /// <summary>
    /// The starter's own create met the ledger the worker had just written, which the caller's snapshot cannot
    /// see. PostgreSQL aborted the transaction (40001), the failure was logged away, and the commit was
    /// answered with a rollback that Npgsql does not report. Red before on PostgreSQL: no exception, no order.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    public async Task AStartWhoseWorkerIsFaster_KeepsTheCallersOrder(Database database)
    {
        await using var app = await App.StartAsync(this, database, services =>
            services.AddSingleton<IWorkerTransport>(provider => new ImmediateTransport(() => provider)));

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await app.InsertOrderAsync(1);
            await app.Flows.StartAsync<ShipFlow, ShipInput>(new ShipInput(1), "ship-1").WaitAsync(HangGuard);
            scope.Complete();
        }

        Assert.Equal(1, await app.CountOrdersAsync());
        Assert.Equal(FlowRunStatus.Succeeded, (await app.Flows.GetStateAsync("ship-1"))!.Status);
    }

    /// <summary>
    /// With a transport on the same database the flow exists if, and only if, the order does. The flow started
    /// afterwards shows that the queue has been worked off when the rolled-back one is looked for.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql, true)]
    [InlineData(Database.PostgreSql, false)]
    [InlineData(Database.SqlServer, true)]
    [InlineData(Database.SqlServer, false)]
    public async Task AnOrderAndItsFlow_ShareTheFateOfTheTransaction(Database database, bool commits)
    {
        await using var app = await App.StartAsync(this, database);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await app.InsertOrderAsync(1);
            await app.Flows.StartAsync<ShipFlow, ShipInput>(new ShipInput(1), "ship-1").WaitAsync(HangGuard);
            if (commits)
                scope.Complete();
        }

        await app.Flows.StartAsync<ShipFlow, ShipInput>(new ShipInput(2), "ship-2");
        await app.UntilSucceededAsync("ship-2");
        if (commits)
            await app.UntilSucceededAsync("ship-1");

        Assert.Equal(commits ? 1 : 0, await app.CountOrdersAsync());
        Assert.Equal(commits, app.Shipments.Orders.ContainsKey(1));
        Assert.Equal(commits, await app.Flows.GetStateAsync("ship-1") is not null);
    }

    /// <summary>
    /// SQL Server picks the start's publish as deadlock victim and rolls the whole transaction back. A second
    /// attempt inside the scope, whether the starter's or the transport's, committed the job by itself, and
    /// so did every later statement of the caller. Red before: the start reports success, one job, one later row.
    /// </summary>
    [Fact]
    public async Task ADeadlockedStart_LeavesNothingOutsideTheTransaction()
    {
        await using var app = await App.StartAsync(this, Database.SqlServer, runWorkers: false);
        await app.InsertOrderAsync(1);
        var connectionString = app.ConnectionString;

        // The rival never enlists and is never the victim. It holds the queue, then wants order 1.
        await using var rival = new SqlConnection(new SqlConnectionStringBuilder(connectionString) { Enlist = false, Pooling = false }.ConnectionString);
        await rival.OpenAsync();
        var rivalId = Convert.ToInt32(await ScalarAsync(rival, null, "SELECT @@SPID;"), CultureInfo.InvariantCulture);
        await using var rivalWork = (SqlTransaction)await rival.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted);
        await ScalarAsync(rival, rivalWork, $"SET DEADLOCK_PRIORITY HIGH; SELECT COUNT(*) FROM {app.Queue} WITH (TABLOCKX, HOLDLOCK);");

        Exception? start = null;
        Task? rivalUpdate = null;
        _ = await Record.ExceptionAsync(async () =>
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            await app.ExecuteAsync($"UPDATE {app.Orders} SET shipped = 1 WHERE id = 1;");
            rivalUpdate = Task.Run(async () =>
            {
                await ScalarAsync(rival, rivalWork, $"UPDATE {app.Orders} SET shipped = 2 WHERE id = 1; SELECT 1;");
                await rivalWork.CommitAsync();
            });
            await EventuallyAsync(async () => await app.CountAsync($"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = {rivalId} AND blocking_session_id <> 0;") > 0);

            start = await Record.ExceptionAsync(() => app.Flows.StartAsync<ShipFlow, ShipInput>(new ShipInput(1), "ship-1").WaitAsync(HangGuard));
            if (start is null)
            {
                await app.InsertOrderAsync(2);
                scope.Complete();
            }
        });
        await rivalUpdate!.WaitAsync(HangGuard);

        Assert.Equal((0, 0), (await app.CountAsync($"SELECT COUNT(*) FROM {app.Queue};"), await app.CountAsync($"SELECT COUNT(*) FROM {app.Orders} WHERE id = 2;")));
        var refused = Assert.IsType<DurableFlowNotDispatchedException>(start);
        Assert.Equal(1205, Assert.IsType<SqlException>(refused.InnerException).Number);
    }

    private static async Task<object?> ScalarAsync(SqlConnection connection, SqlTransaction? transaction, string sql)
    {
        await using var command = new SqlCommand(sql, connection, transaction);
        return await command.ExecuteScalarAsync();
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!await condition())
            await Task.Delay(50, hangGuard.Token);
    }

    /// <summary>An application with its orders, its transport and its flow store in one database, in a schema of its own.</summary>
    private sealed class App : IAsyncDisposable
    {
        private readonly IHost _host;
        private readonly Database _database;
        private readonly string _schema;
        private readonly NpgsqlDataSource? _dataSource;

        private App(IHost host, Database database, string schema, string connectionString, NpgsqlDataSource? dataSource)
        {
            _host = host;
            _database = database;
            _schema = schema;
            ConnectionString = connectionString;
            _dataSource = dataSource;
        }

        public string ConnectionString { get; }

        public IDurableFlows Flows => _host.Services.GetRequiredService<IDurableFlows>();

        public Shipments Shipments => _host.Services.GetRequiredService<Shipments>();

        public string Orders => _database == Database.PostgreSql ? $"\"{_schema}\".orders" : $"[{_schema}].orders";

        public string Queue => $"[{_schema}].[{new SqlServerAsyncResponseTransportOptions().MessageTable}]";

        public static async Task<App> StartAsync(
            Round69FlowStartIntegrationTests test,
            Database database,
            Action<IServiceCollection>? transport = null,
            bool runWorkers = true)
        {
            var schema = $"ar_r69_start_{Guid.NewGuid():N}";
            var connectionString = database == Database.PostgreSql ? test.PostgreSql : test.SqlServer;
            var dataSource = database == Database.PostgreSql ? NpgsqlDataSource.Create(connectionString) : null;
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton<Shipments>();
            if (dataSource is not null)
                builder.Services.AddSingleton(dataSource);
            transport?.Invoke(builder.Services);

            var chain = builder.Services.AddAsyncResponse().WithInMemoryChannel().WithDurableFlow<ShipFlow, ShipInput>();
            if (transport is not null)
                chain.WithInMemoryTransport(); // for the marker; the transport above is the one in use
            else if (database == Database.PostgreSql)
                chain.WithPostgreSqlTransport(options => (options.SchemaName, options.NotificationChannel) = (schema, $"{schema}_n"));
            else
                chain.WithSqlServerTransport(options => (options.ConnectionString, options.SchemaName) = (connectionString, schema));
            if (database == Database.PostgreSql)
                chain.WithPostgreSqlDurableFlows(options => options.SchemaName = schema);
            else
                chain.WithSqlServerDurableFlows(options => (options.ConnectionString, options.SchemaName) = (connectionString, schema));

            var app = new App(builder.Build(), database, schema, connectionString, dataSource);
            // The tables exist before any scope is opened, as on a host that has been running.
            Assert.Null(await app.Flows.GetStateAsync("warm-up"));
            if (transport is null && database == Database.SqlServer)
                await app._host.Services.GetRequiredService<SqlServerTransportStore>().EnsureCreatedAsync();
            await app.ExecuteAsync($"CREATE TABLE {app.Orders} (id int PRIMARY KEY, shipped int NOT NULL DEFAULT 0);");
            if (runWorkers)
                await app._host.StartAsync();
            return app;
        }

        public Task InsertOrderAsync(int id) => ExecuteAsync($"INSERT INTO {Orders} (id) VALUES ({id});");

        public Task<int> CountOrdersAsync() => CountAsync($"SELECT COUNT(*) FROM {Orders};");

        public Task UntilSucceededAsync(string flowId)
            => EventuallyAsync(async () => (await Flows.GetStateAsync(flowId))?.Status == FlowRunStatus.Succeeded);

        // The application's own connection string: inside a scope it gets the connection the transport uses,
        // where a second one would need a distributed transaction.
        public async Task ExecuteAsync(string sql)
        {
            if (_dataSource is not null)
            {
                await using var command = _dataSource.CreateCommand(sql);
                await command.ExecuteNonQueryAsync();
                return;
            }

            await using var connection = new SqlConnection(ConnectionString);
            await connection.OpenAsync();
            await using var statement = new SqlCommand(sql, connection);
            await statement.ExecuteNonQueryAsync();
        }

        /// <summary>Counts what is committed, outside any ambient transaction.</summary>
        public async Task<int> CountAsync(string sql)
        {
            using var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            if (_dataSource is not null)
            {
                await using var command = _dataSource.CreateCommand(sql);
                return Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            }

            await using var connection = new SqlConnection(ConnectionString);
            await connection.OpenAsync();
            return Convert.ToInt32(await ScalarAsync(connection, null, sql), CultureInfo.InvariantCulture);
        }

        public async ValueTask DisposeAsync()
        {
            await _host.StopAsync();
            if (_host is IAsyncDisposable host)
                await host.DisposeAsync();

            if (_dataSource is not null)
            {
                await ExecuteAsync($"DROP SCHEMA IF EXISTS \"{_schema}\" CASCADE;");
                await _dataSource.DisposeAsync();
                return;
            }

            await ExecuteAsync(
                $"""
                DECLARE @drop nvarchar(max) = N'';
                SELECT @drop += N'DROP TABLE [{_schema}].[' + name + N'];' FROM sys.tables WHERE schema_id = SCHEMA_ID(N'{_schema}');
                EXEC (@drop);
                DROP SCHEMA IF EXISTS [{_schema}];
                """);
        }
    }

    private string PostgreSql => fixture.PostgreSqlConnectionString;

    private string SqlServer => fixture.SqlServerConnectionString;
}
