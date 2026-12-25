using System.Transactions;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// An operator sets a run aside and resumes it, on real databases: while an execution holds the lease of the run, and from inside a
/// transaction of the operator's application.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71FlowApiIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    public enum Database
    {
        PostgreSql,
        SqlServer
    }

    /// <summary>What the flow has done, and the id that its answer needs.</summary>
    public sealed class Shop
    {
        public int Asked;
        public int Shipped;

        public TaskCompletionSource<string> CorrelationId { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class Paid : IAsyncResponsePayload
    {
        public string? By { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class PaidFlow(Shop shop) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            await flow.AwaitStepAsync<Paid>("pay", correlationId =>
            {
                Interlocked.Increment(ref shop.Asked);
                shop.CorrelationId.TrySetResult(correlationId);
                return Task.CompletedTask;
            });
            await flow.StepAsync("ship", () =>
            {
                Interlocked.Increment(ref shop.Shipped);
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>
    /// The endpoint looks at the run first and changes it then, in a serializable transaction. Both changes take effect although that is
    /// rolled back, and neither waits for a lock that the look has left behind. The answer that comes in between is kept, and the run
    /// goes on from it.
    /// </summary>
    [Theory]
    [InlineData(Database.PostgreSql)]
    [InlineData(Database.SqlServer)]
    public async Task ARunIsSetAsideAndResumed_FromInsideATransaction(Database database)
    {
        var schema = $"ar_r71_aside_{Guid.NewGuid():N}";
        var connectionString = database == Database.PostgreSql ? fixture.PostgreSqlConnectionString : fixture.SqlServerConnectionString;
        await using var postgreSql = database == Database.PostgreSql ? NpgsqlDataSource.Create(connectionString) : null;
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<Shop>();
        if (postgreSql is not null)
            builder.Services.AddSingleton(postgreSql);
        var chain = builder.Services.AddAsyncResponse().WithInMemoryChannel().WithDurableFlow<PaidFlow, string>();
        if (database == Database.PostgreSql)
        {
            chain
                .WithPostgreSqlTransport(options =>
                {
                    (options.SchemaName, options.NotificationChannel) = (schema, $"{schema}_n");
                    options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(200);
                })
                .WithPostgreSqlDurableFlows(options => options.SchemaName = schema);
        }
        else
        {
            chain
                .WithSqlServerTransport(options =>
                {
                    (options.ConnectionString, options.SchemaName) = (connectionString, schema);
                    options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(200);
                })
                .WithSqlServerDurableFlows(options => (options.ConnectionString, options.SchemaName) = (connectionString, schema));
        }

        using var host = builder.Build();
        try
        {
            await host.StartAsync();
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var shop = host.Services.GetRequiredService<Shop>();
            await flows.StartAsync<PaidFlow, string>("order", "order-1");
            var correlationId = await shop.CorrelationId.Task.WaitAsync(Guard);

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                Assert.Equal(FlowRunStatus.Running, (await flows.GetStateAsync("order-1"))!.Status);
                Assert.True(await flows.SuspendAsync("order-1").WaitAsync(Guard));
            }

            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Paid { By = "kim" }, correlationId);

            var aside = await EventuallyAsync(flows, static state => state.Steps!["pay"].Completed);
            Assert.Equal((FlowRunStatus.Suspended, 0), (aside.Status, Volatile.Read(ref shop.Shipped)));

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                Assert.Equal(FlowRunStatus.Suspended, (await flows.GetStateAsync("order-1"))!.Status);
                await flows.ResumeAsync("order-1").WaitAsync(Guard);
            }

            await EventuallyAsync(flows, static state => state.Status is FlowRunStatus.Succeeded);
            Assert.Equal((1, 1), (Volatile.Read(ref shop.Asked), Volatile.Read(ref shop.Shipped)));
        }
        finally
        {
            await host.StopAsync();
            await DropAsync(postgreSql, connectionString, schema);
        }
    }

    private static async Task<FlowState> EventuallyAsync(IDurableFlows flows, Func<FlowState, bool> reached)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (true)
        {
            var state = await flows.GetStateAsync("order-1");
            if (state is not null && reached(state))
                return state;

            await Task.Delay(50, guard.Token);
        }
    }

    private static async Task DropAsync(NpgsqlDataSource? postgreSql, string connectionString, string schema)
    {
        if (postgreSql is not null)
        {
            await using var drop = postgreSql.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
            return;
        }

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            $"""
            DECLARE @drop nvarchar(max) = N'';
            SELECT @drop += N'DROP TABLE [{schema}].[' + name + N'];' FROM sys.tables WHERE schema_id = SCHEMA_ID(N'{schema}');
            EXEC (@drop);
            DROP SCHEMA IF EXISTS [{schema}];
            """,
            connection);
        await command.ExecuteNonQueryAsync();
    }
}
