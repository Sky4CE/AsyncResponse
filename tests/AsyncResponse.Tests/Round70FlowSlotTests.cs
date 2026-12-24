using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A durable flow and its subscriber's places: a run that waits in process lets the next job run, and its own
/// code goes on only when no other job is running.
/// </summary>
public sealed class Round70FlowSlotTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Text { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>What the flow under test does, and what it has done so far.</summary>
    public sealed class Script
    {
        public required Func<IDurableFlowContext, Script, Task> Body { get; init; }
        public ConcurrentQueue<string> Seen { get; } = new();
        public TaskCompletionSource<string> Asked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Running;
    }

    public sealed class ScriptedFlow(Script script) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
        {
            Interlocked.Increment(ref script.Running);
            try
            {
                await script.Body(flow, script);
            }
            finally
            {
                Interlocked.Decrement(ref script.Running);
            }
        }
    }

    private static async Task<(ServiceProvider Services, IDurableFlowExecutor Executor)> StartRunAsync(Script script, TimeProvider? clock = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        if (clock is not null)
            services.AddSingleton(clock);
        services.AddSingleton(script);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", "run"); // its job stays queued: no host runs here
        return (provider, provider.GetRequiredService<IDurableFlowExecutor>());
    }

    private static Func<Task> Job(IDurableFlowExecutor executor) => async () =>
    {
        await DeliverySlot.TakeTurnAsync();
        await executor.ExecuteAsync("run");
    };

    [Fact]
    public async Task WhileAStepWaitsForItsAnswer_TheNextJobRuns_AndTheFlowGoesOnAfterIt()
    {
        var script = new Script
        {
            Body = async (flow, script) =>
            {
                var answer = await flow.AwaitStepAsync<Answer>("ask", id =>
                {
                    script.Asked.SetResult(id);
                    return Task.CompletedTask;
                });
                script.Seen.Enqueue("flow went on with " + answer.Text);
            }
        };
        var (services, executor) = await StartRunAsync(script);
        await using var _ = services;
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        await slots.RunAsync(Job(executor)).WaitAsync(HangGuard); // the subscriber may take its next job

        var id = await script.Asked.Task.WaitAsync(HangGuard);
        var otherRuns = new TaskCompletionSource();
        var otherEnds = new TaskCompletionSource();
        var other = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            otherRuns.SetResult();
            await otherEnds.Task;
            script.Seen.Enqueue("other job ended");
        });
        await otherRuns.Task.WaitAsync(HangGuard);
        await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Text = "yes" }, id);

        // The answer is stored although the flow's turn has not come yet.
        var store = services.GetRequiredService<IFlowStateStore>();
        await Eventually(async () => (await store.LoadAsync("run"))!.Steps!["ask"].Completed);
        Assert.Empty(script.Seen);

        otherEnds.SetResult();
        await other.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["other job ended", "flow went on with yes"], script.Seen);
        Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync("run"))!.Status);
    }

    [Fact]
    public async Task AStepMayWaitForAJobOfItsOwnSubscriber()
    {
        var script = new Script
        {
            Body = async (flow, script) => script.Seen.Enqueue((await flow.AwaitStepAsync<Answer>("ask", id =>
            {
                script.Asked.SetResult(id);
                return Task.CompletedTask;
            })).Text!)
        };
        var (services, executor) = await StartRunAsync(script);
        await using var _ = services;
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        await slots.RunAsync(Job(executor)).WaitAsync(HangGuard);
        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Text = "from the next job" }, await script.Asked.Task);
        }).WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["from the next job"], script.Seen);
    }

    /// <summary>A second delivery of the wake-up waits for the lease, and finds the run over. It has never executed it.</summary>
    [Fact]
    public async Task TheEngineSays_UnderWhichDeliveryTheRunIsExecuted()
    {
        var script = new Script
        {
            Body = async (flow, script) => await flow.AwaitStepAsync<Answer>("ask", id =>
            {
                script.Asked.SetResult(id);
                return Task.CompletedTask;
            })
        };
        var (services, executor) = await StartRunAsync(script);
        await using var _ = services;
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var deliveries = new List<DeliverySlot>();
        Func<Task> Delivery() => async () =>
        {
            deliveries.Add(DeliverySlot.Current!);
            await Job(executor)();
        };

        await slots.RunAsync(Delivery()).WaitAsync(HangGuard);
        var id = await script.Asked.Task.WaitAsync(HangGuard);
        await slots.RunAsync(Delivery()).WaitAsync(HangGuard); // until it waits for the lease
        Assert.Equal([true, false], deliveries.Select(delivery => delivery.ExecutesRun));

        await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer(), id);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal([true, false], deliveries.Select(delivery => delivery.ExecutesRun));
    }

    [Fact]
    public async Task AShortTimer_LetsTheNextJobRun_AndTheFlowGoesOnAfterIt()
    {
        var clock = new VirtualTimeProvider();
        var script = new Script
        {
            Body = async (flow, script) =>
            {
                await flow.DelayAsync("nap", TimeSpan.FromSeconds(5));
                script.Seen.Enqueue("flow went on");
            }
        };
        var (services, executor) = await StartRunAsync(script, clock);
        await using var _ = services;
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        await slots.RunAsync(Job(executor)).WaitAsync(HangGuard);

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            clock.Advance(TimeSpan.FromSeconds(6));
            script.Seen.Enqueue("other job ended");
        }).WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["other job ended", "flow went on"], script.Seen);
    }

    [Fact]
    public async Task AWakeUpThatWaitsForTheLeaseOfItsRun_LetsTheNextJobRun()
    {
        var script = new Script { Body = (flow, script) => { script.Seen.Enqueue("flow ran"); return Task.CompletedTask; } };
        var (services, executor) = await StartRunAsync(script);
        await using var _ = services;
        var store = services.GetRequiredService<IFlowStateStore>();
        Assert.True(await store.TryAcquireLeaseAsync("run", "someone-else", TimeSpan.FromMinutes(5)));

        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        await slots.RunAsync(Job(executor)).WaitAsync(HangGuard);
        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            script.Seen.Enqueue("other job ran");
            await store.ReleaseLeaseAsync("run", "someone-else");
        }).WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["other job ran", "flow ran"], script.Seen);
    }

    private static async Task Eventually(Func<Task<bool>> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!await condition())
            await Task.Delay(10, guard.Token);
    }
}
