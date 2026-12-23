using AsyncResponse.Transports.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using System.Globalization;
using System.Transactions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Work that a publisher sets off is not part of the publisher's <see cref="TransactionScope"/>: neither
/// a job on the in-memory transport nor the recovery of a flow.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round69CoreIntegrationTests(DataBatchFixture fixture)
{
    public interface IMailJobs
    {
        Task SendAsync(Guid order);
    }

    private sealed class MailLog(string schema)
    {
        public string Schema { get; } = schema;

        public TaskCompletionSource Sent { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class MailJobs(NpgsqlDataSource dataSource, MailLog log) : IMailJobs
    {
        public async Task SendAsync(Guid order)
        {
            try
            {
                await ExecuteAsync(dataSource, $"""INSERT INTO "{log.Schema}".mails (order_id) VALUES ('{order}');""");
                log.Sent.TrySetResult();
            }
            catch (Exception ex)
            {
                log.Sent.TrySetException(ex);
                throw;
            }
        }
    }

    /// <summary>
    /// The job runs to its end while the publisher's scope is still open. Its row stays whether the
    /// publisher then commits or gives up: it used to be written in the publisher's transaction and to
    /// vanish with it, although the job had reported success.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobPublishedInAScope_KeepsWhatItWrote_WhateverBecomesOfTheScope(bool commit)
    {
        var schema = $"ar_ambient_{Guid.NewGuid():N}";
        await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        try
        {
            await ExecuteAsync(dataSource, $"""
                CREATE SCHEMA "{schema}";
                CREATE TABLE "{schema}".orders (id uuid PRIMARY KEY);
                CREATE TABLE "{schema}".mails (order_id uuid PRIMARY KEY);
                """);

            var log = new MailLog(schema);
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(dataSource);
            builder.Services.AddSingleton(log);
            builder.Services.AddScoped<IMailJobs, MailJobs>();
            builder.Services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
            using var host = builder.Build();
            await host.StartAsync();

            var order = Guid.NewGuid();
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await ExecuteAsync(dataSource, $"""INSERT INTO "{schema}".orders (id) VALUES ('{order}');""");
                await host.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IMailJobs>(jobs => jobs.SendAsync(order));
                await log.Sent.Task.WaitAsync(TimeSpan.FromSeconds(30));
                if (commit)
                    scope.Complete();
            }

            Assert.Equal(1L, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}".mails WHERE order_id = '{order}';"""));
            Assert.Equal(commit ? 1L : 0L, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}".orders WHERE id = '{order}';"""));
            await host.StopAsync();
        }
        finally
        {
            await ExecuteAsync(dataSource, $"""DROP SCHEMA IF EXISTS "{schema}" CASCADE;""");
        }
    }

    public sealed class RemoteResult : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>
    /// A webhook publishes a response inside its own transaction, nobody is waiting any more, and the
    /// transaction rolls back. The registration is consumed by then, so the wake-up that the flow engine has
    /// published is the only one the run will ever get. This transport joins the ambient transaction, and the
    /// wake-up used to be rolled back with it.
    /// </summary>
    [Fact]
    public async Task AFlowRecoveredInAScopeThatRollsBack_StillHasItsWakeUp()
    {
        const string FlowId = "recovered-in-a-scope";
        const string CorrelationId = "recovered-in-a-scope-step";
        var schema = $"ar_recovered_{Guid.NewGuid():N}";
        await using var dataSource = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        try
        {
            var services = new ServiceCollection();
            services.AddLogging(logging => logging.ClearProviders());
            services.AddSingleton(dataSource);
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithPostgreSqlTransport(options =>
                {
                    options.SchemaName = schema;
                    options.NotificationChannel = $"{schema}_transport";
                })
                .WithInMemoryDurableFlows();
            await using var provider = services.BuildServiceProvider();

            await provider.GetRequiredService<IFlowStateStore>().TryCreateAsync(
                FlowId, new FlowState { FlowId = FlowId, Status = FlowRunStatus.Running }, TimeSpan.FromHours(1));
            await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
                CorrelationId,
                new RecoveryState
                {
                    RegistrationId = Guid.NewGuid(),
                    CorrelationId = CorrelationId,
                    PayloadTypeFullName = typeof(RemoteResult).FullName,
                    RegisteredAtUtc = DateTime.UtcNow,
                    ResumeCallback = new ReflectionCallDto
                    {
                        ServiceInterfaceFullName = typeof(IDurableFlowExecutor).FullName!,
                        MethodName = nameof(IDurableFlowExecutor.ResumeAsync),
                        Params = [CallbackParam.ForValue(FlowId)]
                    }
                },
                TimeSpan.FromHours(1));

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                // No Complete(): the webhook gives up.
                await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new RemoteResult(), CorrelationId);
            }

            Assert.Empty(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(CorrelationId));
            Assert.Equal(1L, await CountAsync(dataSource, $"""SELECT count(*) FROM "{schema}"."{new PostgreSqlAsyncResponseTransportOptions().MessageTable}";"""));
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
}
