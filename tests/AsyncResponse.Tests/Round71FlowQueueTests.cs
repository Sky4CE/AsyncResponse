using Microsoft.Extensions.DependencyInjection;
using System.Collections.Concurrent;
using Xunit;
using Hosts = AsyncResponse.Tests.Round70FlowQueueTests.Hosts;

namespace AsyncResponse.Tests;

/// <summary>
/// Durable flows that wait, over an SQS queue whose messages nobody renews: how many copies there are of a wake-up when the
/// queue does not carry out every delete, and what becomes of it when the run is set aside for a while.
/// </summary>
public sealed class Round71FlowQueueTests
{
    /// <summary>
    /// For an hour the queue refuses one delete in ten. Each look at a waiting flow publishes a copy of its message and deletes the
    /// one it came with, so a refused delete leaves two. They become one again, or both would have copies of their own at
    /// every look: a few minutes after the last refusal no flow has more of them than there are processes, and none is without.
    /// </summary>
    [Theory]
    [InlineData("workers", 4)]
    [InlineData("workers.fifo", 1)] // a flow that waits keeps the only place of its process there, and the other process looks at it
    public async Task WhileDeletesFail_TheMessagesOfWaitingFlowsDoNotMultiply(string queue, int waiting)
    {
        var flows = Enumerable.Range(1, waiting).Select(static flow => $"r71-copies-{flow}").ToArray();
        var requests = new ConcurrentDictionary<string, string>();
        await using var hosts = new Hosts(flow => flow.AwaitStepAsync<OperationResult>("ask", request =>
        {
            Assert.True(requests.TryAdd(flow.FlowId, request), "the request was sent twice");
            return Task.CompletedTask;
        }, timeout: TimeSpan.FromDays(1)));
        await hosts.StartAsync(queue, hosts: 2, flows);

        hosts.Queue.KeepsOneIn = 10;
        await hosts.AdvanceAsync(TimeSpan.FromHours(1));
        hosts.Queue.KeepsOneIn = 0;
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(5));

        Assert.All(flows, flow => Assert.InRange(hosts.Queue.CountOf(flow), 1, 2));
        Assert.Equal(0, hosts.Queue.DeadLetters);
        foreach (var flow in flows)
            await AnswerAsync(hosts, requests[flow]);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(5));
        foreach (var flow in flows)
            Assert.Equal(FlowRunStatus.Succeeded, (await hosts.LedgerAsync(flow)).Status);
        Assert.Equal(0, hosts.Queue.Left);
    }

    /// <summary>
    /// The queue delays a message for a quarter of an hour at most, so the wake-up of a longer sleep comes ahead of its time and is sent
    /// on, again and again. For three hours every third delete is refused, and each flow still has no more wake-ups than there are processes.
    /// </summary>
    [Fact]
    public async Task WhileDeletesFail_TheMessagesOfSleepingFlowsDoNotMultiply()
    {
        string[] flows = ["r71-sleeps-1", "r71-sleeps-2"];
        await using var hosts = new Hosts(static flow => flow.DelayAsync("sleep", TimeSpan.FromHours(4)));
        await hosts.StartAsync("workers", hosts: 2, flows);

        hosts.Queue.KeepsOneIn = 3;
        await hosts.AdvanceAsync(TimeSpan.FromHours(3), step: TimeSpan.FromSeconds(30));
        hosts.Queue.KeepsOneIn = 0;
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(40), step: TimeSpan.FromSeconds(30));

        Assert.All(flows, flow => Assert.InRange(hosts.Queue.CountOf(flow), 1, 2));
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(40), step: TimeSpan.FromSeconds(30));
        foreach (var flow in flows)
            Assert.Equal(FlowRunStatus.Succeeded, (await hosts.LedgerAsync(flow)).Status);
        Assert.Equal((0, 0), (hosts.Queue.Left, hosts.Queue.DeadLetters));
    }

    /// <summary>
    /// An operator sets a run aside that waits for its answer, lets it go on some minutes later and resumes it, as the guide
    /// says. The waiting execution may not have noticed. Whatever ends its wait, the run gets to its end.
    /// </summary>
    [Theory]
    [InlineData("workers", 4, true)]
    [InlineData("workers", 4, false)]
    [InlineData("workers.fifo", 4, true)]
    [InlineData("workers", 20, true)] // here it has: it looks at the ledger every 15 minutes
    public async Task ARunThatIsSetAsideForSomeMinutes_GetsToItsEnd(string queue, int minutes, bool isAnswered)
    {
        string? request = null;
        string? outcome = null;
        await using var hosts = new Hosts(async flow =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("approve", id =>
                {
                    request = id;
                    return Task.CompletedTask;
                }, timeout: TimeSpan.FromHours(1));
                outcome = "approved";
            }
            catch (TimeoutException)
            {
                outcome = "nobody has answered";
            }
        });
        await hosts.StartAsync(queue, hosts: 2);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(31));
        var ledger = await hosts.LedgerAsync();

        await SetAsync(FlowRunStatus.Suspended);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(minutes));
        await SetAsync(FlowRunStatus.Running);
        await hosts.Services[0].GetRequiredService<IDurableFlows>().ResumeAsync(ledger.FlowId!);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(1));
        if (isAnswered)
            await AnswerAsync(hosts, request!);
        for (var minute = 0; minute < 40 && (await hosts.LedgerAsync()).Status is FlowRunStatus.Running; minute++)
            await hosts.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(FlowRunStatus.Succeeded, (await hosts.LedgerAsync()).Status);
        Assert.Equal(isAnswered ? "approved" : "nobody has answered", outcome);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(5));
        Assert.Equal((0, 0), (hosts.Queue.Left, hosts.Queue.DeadLetters));

        async Task SetAsync(FlowRunStatus status)
            => Assert.True(await FlowStateConcurrency.MutateAsync(hosts.Ledgers, ledger.FlowId!, TimeSpan.FromDays(14), hosts.Clock, state =>
            {
                state.Status = status;
                return true;
            }));
    }

    /// <summary>The remote system answers, and whichever process waits gets it.</summary>
    private static async Task AnswerAsync(Hosts hosts, string request)
    {
        var listening = hosts.Services[0];
        foreach (var host in hosts.Services)
        {
            if (await host.GetRequiredService<IActiveSubscriberProbe>().CountActiveSubscribersAsync(request) > 0)
                listening = host;
        }

        await listening.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult { Status = OperationStatus.Completed }, request);
    }
}
