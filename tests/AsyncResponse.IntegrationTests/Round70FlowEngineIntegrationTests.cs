using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Round 70, the flow engine against a real server: the lease of a run whose renewal is sent on a connection that has
/// gone silent.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70FlowEngineIntegrationTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    private const string FlowId = "long-step";

    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>Renewed every third of it. A healthy renewal takes milliseconds.</summary>
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(15);

    /// <summary>
    /// A step runs for longer than the lease, and the first renewal gets no answer: the driver waits 30 s for one. The
    /// next renewal takes another connection, so the step is stored, and runs once. With no time limit of its own the
    /// first renewal outlasts the lease.
    /// </summary>
    [Fact]
    public async Task ARenewalOnASilentConnection_DoesNotCostALongStepItsLease()
    {
        var schema = $"r70_lease_{Guid.NewGuid():N}";
        var behindTheProxy = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
        await using var proxy = new FaultProxy(behindTheProxy.Host!, behindTheProxy.Port);
        behindTheProxy.Host = proxy.Host;
        behindTheProxy.Port = proxy.Port;

        await using var direct = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        var ledgers = new PostgreSqlFlowStateStore(direct, Options.Create(new PostgreSqlDurableFlowOptions { SchemaName = schema }));
        var step = new LongStep();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(step);
        services
            .AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithPostgreSqlDurableFlows(options =>
            {
                options.ConnectionString = behindTheProxy.ConnectionString;
                options.SchemaName = schema;
                options.ExecutionLeaseDuration = Lease;
                options.ExecutionLeaseRenewInterval = Lease / 3;
            })
            .WithDurableFlow<LongStepFlow, string>();
        await using var provider = services.BuildServiceProvider();
        try
        {
            // No host runs here, so the job of the start stays in the queue.
            await provider.GetRequiredService<IDurableFlows>().StartAsync<LongStepFlow, string>("input", FlowId);
            var execution = provider.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(FlowId);
            await step.Running.Task.WaitAsync(Guard);
            var acquiredUntil = (await ledgers.ObserveLeaseAsync(FlowId))!.ExpiresAtUtc!.Value;
            proxy.FreezeNext("lease_expires_at_utc = now() +");

            var renewed = await EventuallyAsync(async () => (await ledgers.ObserveLeaseAsync(FlowId))!.ExpiresAtUtc > acquiredUntil);
            output.WriteLine($"a renewal was swallowed: {!proxy.FreezePending}; one after it got through: {renewed}");
            Assert.False(proxy.FreezePending, "no renewal was sent");
            Assert.True(renewed, "no renewal has got through since the one that went unanswered");

            // Until the lease that was acquired would be over.
            if (acquiredUntil - DateTime.UtcNow is var left && left > TimeSpan.Zero)
                await Task.Delay(left + TimeSpan.FromSeconds(1));
            step.Finish.TrySetResult();
            await execution.WaitAsync(Guard);

            Assert.Equal(1, step.Runs);
            Assert.Equal(FlowRunStatus.Succeeded, (await ledgers.LoadAsync(FlowId))!.Status);
        }
        finally
        {
            step.Finish.TrySetResult();
            await using var drop = direct.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }

    private static async Task<bool> EventuallyAsync(Func<Task<bool>> condition)
    {
        var until = DateTime.UtcNow + Guard;
        while (DateTime.UtcNow < until)
        {
            if (await condition())
                return true;
            await Task.Delay(100);
        }

        return false;
    }

    internal sealed class LongStep
    {
        public int Runs;

        public TaskCompletionSource Running { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Finish { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class LongStepFlow(LongStep step) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input)
            => flow.StepAsync("long", async () =>
            {
                Interlocked.Increment(ref step.Runs);
                step.Running.TrySetResult();
                await step.Finish.Task;
            });
    }
}
