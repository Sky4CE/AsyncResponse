using System.Reflection;
using System.Text.Json;
using AsyncResponse.DurableFlows.MySql;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the durable-flow context: a response taken while the flow store is down, failed calls on a
/// child's or a parent's ledger, the registrations a restart leaves behind, and step names, results and
/// nested steps that a later call has to find again. Host stop is in <see cref="Round69FlowHostStopTests"/>.
/// </summary>
public sealed class Round69FlowContextTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------------------------------------
    // The response is here, and the flow store is not.

    /// <summary>
    /// The channel has handed the response over and forgotten it, so the execution holds the only copy.
    /// Before, one failed attempt to store it dropped it: the step stayed pending on an answered id until
    /// its timeout, seven days here, and then sent its request again.
    /// <para>
    /// The flow goes on with it where the engine can tell that the store is only away. Any other failure costs the
    /// lease, and the next execution finds the stored response.
    /// </para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatArrivesWhileTheStoreIsDown_IsStoredOnceTheStoreIsBack(bool reportedAsDisposed)
    {
        await using var run = await StartRunAsync("r69-outage");
        // What MongoDB's driver throws for a server that has left the replica set, during a fail-over.
        run.Store.DownWith = reportedAsDisposed ? Disposed : null;
        var sent = 0;
        Task SendAsync(string _)
        {
            sent++;
            return Task.CompletedTask;
        }

        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", SendAsync, timeout: TimeSpan.FromDays(7));
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 6);
        run.Store.Down = false;
        await DriveAsync(run.Clock, awaiting);

        if (reportedAsDisposed)
            Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        else
            Assert.Equal("the answer", (await awaiting).Message);
        var step = await run.StepAsync("remote");
        Assert.True(step.Completed, $"the answer is gone: the step still waits for {step.PendingCorrelationId} until {step.AwaitDeadlineUtc:O}");
        Assert.Contains("the answer", step.ResultJson, StringComparison.Ordinal);

        var next = await run.NextExecutionAsync();
        Assert.Equal("the answer", (await next.AwaitStepAsync<OperationResult>("remote", SendAsync)).Message);
        Assert.Equal(1, sent);
    }

    /// <summary>
    /// A response over the store's size limit is refused however often it is offered, and asking for it again
    /// would only repeat the remote operation. So the run ends, and says why. Before, the step waited out its
    /// timeout for the answered id, and then sent its request again.
    /// </summary>
    [Fact]
    public async Task AResponseTheStoreCanNeverTake_EndsTheRun()
    {
        await using var run = await StartRunAsync("r69-too-large", maxStateBytes: 16 * 1024);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Channel.Last<OperationResult>().Respond(Answer(new string('x', 64 * 1024)));
        await DriveAsync(run.Clock, awaiting);

        var outcome = await Record.ExceptionAsync(() => awaiting);
        var ledger = await run.PersistedAsync();
        Assert.True(ledger.Status == FlowRunStatus.Failed, "the run goes on, and asks for the same response again at every delivery");
        Assert.Contains("'remote'", ledger.LastMessage, StringComparison.Ordinal);
        Assert.Matches(@"serialized to 6\d{4} bytes, exceeding the InMemory MaxStateBytes limit of 16384 bytes", ledger.LastMessage);
        Assert.False(ledger.Steps!["remote"].Completed);
        Assert.Equal(ledger.LastMessage, Assert.IsType<DurableFlowFailedException>(outcome).Message);
        Assert.IsType<FlowStateTooLargeException>(outcome!.InnerException);
    }

    /// <summary>
    /// What that comes to over many deliveries: one request, a run that has failed, and a parent that hears of
    /// it. With a response that is delivered live, and with one that goes through recovery. Before, it was one request per
    /// delivery, for as long as the transport delivered.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOversizedResponse_IsAskedForOnce_HoweverOftenTheRunIsDelivered(bool recovered)
    {
        const string flowId = "r69-oversized";
        var clock = new VirtualTimeProvider();
        var broker = new RecordingTransport();
        var ledgers = new InMemoryFlowStateStore(clock) { MaxStateBytes = 16 * 1024 };
        var requests = new List<string>();
        await using var provider = BuildHost(
            broker,
            clock,
            services => services.AddSingleton<IFlowStateStore>(ledgers).AddSingleton(requests),
            builder => builder.WithDurableFlow<LargeAnswerFlow, ParkInput>());
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var state = State(flowId, parent: World.ParentId);
        state.FlowTypeName = typeof(LargeAnswerFlow).FullName;
        Assert.True(await ledgers.TryCreateAsync(flowId, state, TimeSpan.FromDays(14)));
        var large = Answer(new string('x', 64 * 1024));

        for (var delivery = 1; delivery <= 10; delivery++)
        {
            var asked = requests.Count;
            var execution = executor.ExecuteAsync(flowId);
            if (requests.Count > asked)
            {
                if (recovered)
                    await executor.RecoverAsync(flowId, large, requests[^1]);
                else
                    await publisher.SetResponse(large, requests[^1]);
            }

            // One that went through recovery is found in the ledger, a minute into the wait.
            await DriveAsync(clock, execution, within: TimeSpan.FromMinutes(1));
            var outcome = await Record.ExceptionAsync(() => execution);
            if (delivery == 1 && !recovered)
            {
                // Told and acknowledged at once: there may be no other delivery.
                Assert.Null(outcome);
                Assert.Single(broker.Jobs);
            }
        }

        Assert.True(requests.Count == 1, $"the remote operation was repeated {requests.Count - 1} times");
        var ledger = (await ledgers.LoadAsync(flowId))!;
        Assert.Equal(FlowRunStatus.Failed, ledger.Status);
        Assert.Contains($"MaxStateBytes limit of {16 * 1024}", ledger.LastMessage, StringComparison.Ordinal);
        Assert.Contains(broker.Jobs, job => job.Call.Params![0]!.Value as string == World.ParentId);
    }

    /// <summary>
    /// The limit is not always the option's. MySQL's store derives it from the server, and says how to lift it.
    /// That has to be what the ledger of the ended run says. Before, it blamed an option that nobody had set.
    /// </summary>
    [Fact]
    public void ARunEndedByTheServersLimit_SaysHowToLiftIt()
    {
        var store = new MySqlFlowStateStore(Microsoft.Extensions.Options.Options.Create(new MySqlDurableFlowOptions
        {
            ConnectionString = "Server=127.0.0.1;Port=1;Database=none;Uid=none;Connection Timeout=1",
            AutoCreateSchema = false
        }));
        typeof(MySqlFlowStateStore).GetField("_packetLedgerBudget", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, 1024L * 1024);
        var ledger = State("r69-packet");
        ledger.InputJson = $"\"{new string('x', 2 * 1024 * 1024)}\"";
        var tooLarge = Assert.Throws<FlowStateTooLargeException>(() => store.ValidateCreate("r69-packet", ledger, TimeSpan.FromDays(1)));

        var message = DurableFlowContext.NeverStorable("provision", tooLarge);

        Assert.Contains("'provision'", message, StringComparison.Ordinal);
        Assert.Contains("max_allowed_packet", message, StringComparison.Ordinal);
        Assert.Contains("Raise it on the server", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An operator has suspended the run, and nothing ends a suspended run. So a response that is too large
    /// for its ledger goes back to the transport, which keeps it. Before, it was acknowledged and gone, and the
    /// log said that the run had failed.
    /// </summary>
    [Fact]
    public async Task AnOversizedResponse_ForASuspendedRun_GoesBackToTheTransport()
    {
        const string flowId = "r69-oversized-suspended";
        var clock = new VirtualTimeProvider();
        var ledgers = new InMemoryFlowStateStore(clock) { MaxStateBytes = 16 * 1024 };
        var requests = new List<string>();
        var log = new RecordingThrowingLogger<DurableFlowExecutor>();
        await using var provider = BuildHost(
            new RecordingTransport(),
            clock,
            services => services.AddSingleton<IFlowStateStore>(ledgers).AddSingleton(requests).AddSingleton<ILogger<DurableFlowExecutor>>(log),
            builder => builder.WithDurableFlow<LargeAnswerFlow, ParkInput>());
        var state = State(flowId);
        state.FlowTypeName = typeof(LargeAnswerFlow).FullName;
        Assert.True(await ledgers.TryCreateAsync(flowId, state, TimeSpan.FromDays(14)));
        var execution = provider.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
        Assert.True(await FlowStateConcurrency.MutateAsync(ledgers, flowId, TimeSpan.FromDays(14), clock, ledger =>
        {
            ledger.Status = FlowRunStatus.Suspended;
            return true;
        }));

        // The execution finds the run suspended at its next look, and leaves its registration for the answer.
        await DriveAsync(clock, execution, within: TimeSpan.FromMinutes(1));
        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => execution));
        var registrations = provider.GetRequiredService<IRecoveryStateStore>();
        Assert.Single(await registrations.GetAllAsync(requests[0]));

        var publishing = provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Answer(new string('x', 64 * 1024)), requests[0]);
        await DriveAsync(clock, publishing);

        Assert.NotNull(await Record.ExceptionAsync(() => publishing));
        Assert.Single(await registrations.GetAllAsync(requests[0]));
        Assert.Equal(FlowRunStatus.Suspended, (await ledgers.LoadAsync(flowId))!.Status);
        Assert.Equal(0, log.CountEntries(LogLevel.Error, "ends as failed"));
    }

    /// <summary>
    /// An answer that can never be stored, held by an execution that has lost the run to another one. That one waits for this very
    /// answer, which does not come a second time, so the run ends all the same: it would send the request again at the step's
    /// deadline, and get the same answer. Where it has sent a request of its own by now, the answer is lost, and a warning says so.
    /// </summary>
    [Theory]
    [InlineData("the ledger has no room for it", false)]
    [InlineData("the ingress has refused it", false)]
    [InlineData("the ledger has no room for it", true)]
    [InlineData("the ingress has refused it", true)]
    public async Task AnUnstorableResponse_OfAnExecutionThatLostTheRun_EndsIt_UnlessTheStepHasBegunAnew(string because, bool begunAnew)
    {
        var logger = new RecordingThrowingLogger<DurableFlowContext>();
        await using var run = await StartRunAsync("r69-unstorable-superseded", maxStateBytes: 16 * 1024, logger: logger);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        await run.ChangeAsync(state =>
        {
            state.Attempts++;
            if (begunAnew)
                state.Steps!["remote"].PendingCorrelationId = "of-the-other-execution";
        });
        if (because == "the ledger has no room for it")
            run.Channel.Last<OperationResult>().Respond(Answer(new string('x', 64 * 1024)));
        else
            run.Channel.Last<OperationResult>().Fail(OversizedResponse.Mark(new Exception("the response is too large")));
        await DriveAsync(run.Clock, awaiting);

        var outcome = await Record.ExceptionAsync(() => awaiting);
        var ledger = await run.PersistedAsync();
        Assert.Equal(begunAnew ? FlowRunStatus.Running : FlowRunStatus.Failed, ledger.Status);
        Assert.Equal(begunAnew ? 1 : 0, logger.CountEntries(LogLevel.Warning, "the response was discarded"));
        if (begunAnew)
        {
            Assert.IsType<DurableFlowLeaseLostException>(outcome);
            return;
        }

        Assert.IsType<DurableFlowFailedException>(outcome);
        Assert.Contains("'remote' has received a response that can never be stored", ledger.LastMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// The lease goes while the predicate has a message in hand. The message may have been the answer, and it
    /// is gone, so somebody has to be told. Before, nothing was logged at all.
    /// </summary>
    [Fact]
    public async Task AMessageLostInThePredicate_IsLogged()
    {
        var logger = new RecordingThrowingLogger<DurableFlowContext>();
        await using var run = await StartRunAsync("r69-lost-in-the-predicate", logger: logger);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "remote",
            _ => Task.CompletedTask,
            until: async _ =>
            {
                run.Store.DownWith = Disposed;
                run.Store.Down = true;
                await flow.SetValueAsync("seen", 1);
                return true;
            },
            timeout: TimeSpan.FromDays(7));

        Assert.False(await run.Channel.Last<OperationResult>().JudgeAsync(Answer("the answer")));
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, "the message is lost"));
    }

    /// <summary>
    /// The same for a payload whose type cannot be written back to JSON: with the lease held, when flow code
    /// gets a terminal failure, and with a store that is down at that moment.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatCannotBeSerialized_EndsTheRun(bool storeIsDown)
    {
        await using var run = await StartRunAsync($"r69-unserializable-{storeIsDown}");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<SelfReferring>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.Down = storeIsDown;
        run.Channel.Last<SelfReferring>().Respond(new SelfReferring());
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 4);
        run.Store.Down = false;
        await DriveAsync(run.Clock, awaiting);

        var outcome = await Record.ExceptionAsync(() => awaiting);
        Assert.Contains("'remote'", Assert.IsType<DurableFlowFailedException>(outcome).Message, StringComparison.Ordinal);
        Assert.IsType<JsonException>(outcome!.InnerException);

        // With the lease held, the executor records the terminal failure.
        var ledger = await run.PersistedAsync();
        Assert.Equal(storeIsDown ? FlowRunStatus.Failed : FlowRunStatus.Running, ledger.Status);
        Assert.True(ledger.Steps!["remote"].Faulted);
        Assert.False(ledger.Steps["remote"].Completed);
    }

    /// <summary>
    /// The remote system reports a failure while the store is down. The channel forgets that answer like any
    /// other, so the step must not stay pending on it. Before, one failed attempt to record the failure left
    /// it so, until its timeout.
    /// </summary>
    [Fact]
    public async Task AFailureThatArrivesWhileTheStoreIsDown_RestartsTheStepOnceTheStoreIsBack()
    {
        await using var run = await StartRunAsync("r69-outage-failure");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Fail(new Exception("declined"));
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 6);
        run.Store.Down = false;
        await DriveAsync(run.Clock, awaiting);

        var outcome = await Record.ExceptionAsync(() => awaiting);
        var step = await run.StepAsync("remote");
        Assert.True(step.Faulted, $"the step still waits for {step.PendingCorrelationId}, which has been answered, until {step.AwaitDeadlineUtc:O}");
        Assert.Contains("declined", step.Message, StringComparison.Ordinal);
        Assert.Equal("declined", Assert.IsType<DurableFlowLeaseLostException>(outcome).InnerException?.Message);

        // The next delivery sends the request again, under an id of its own.
        var next = await run.NextExecutionAsync();
        var again = next.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
        Assert.Equal(2, run.Channel.CorrelationIds.Distinct().Count());
        run.Channel.Last<OperationResult>().Respond(Answer("accepted"));
        Assert.Equal("accepted", (await again.WaitAsync(Guard)).Message);
    }

    /// <summary>
    /// The same answer, which an execution finds only as it ends its wait, its lease already lost. Before,
    /// it told nobody. It is told as well when another execution has the run by then: that one waits for this answer, which
    /// will not come a second time. But whether the step has failed for any other reason, a message that the predicate
    /// choked on for example, is that execution's to judge. (The last row passes before.)
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task AFailureFoundAfterTheLeaseWasLost_IsRecorded_IfTheRemoteSystemHasSentIt(bool takenOver, bool refused)
    {
        await using var run = await StartRunAsync($"r69-late-failure-{takenOver}-{refused}");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Channel.Last<OperationResult>().FoundByTheDrain = refused ? new Exception("declined") : new FormatException("not a number");
        if (takenOver)
            await run.ChangeAsync(state => state.Attempts++);
        run.LoseTheLease();
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        var step = await run.StepAsync("remote");
        Assert.Equal(refused, step.Faulted);
        Assert.NotNull(step.PendingCorrelationId);
    }

    /// <summary>
    /// A step whose time is up needs no record, the next execution sees that by itself. So once the lease is lost, a store
    /// that fails does not hold the delivery then; the clock stands still here. (Pins the limit; passes before.)
    /// </summary>
    [Fact]
    public async Task ATimeoutWhileTheStoreIsDown_EndsTheAttemptAtOnce()
    {
        await using var run = await StartRunAsync("r69-outage-timeout");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromMinutes(2));
        run.Clock.Advance(TimeSpan.FromMinutes(2));
        run.Store.DownWith = Disposed;
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Fail(new TimeoutException("Timed out waiting for the response."));

        await Task.WhenAny(awaiting, Task.Delay(Guard));
        Assert.True(awaiting.IsCompleted, "a step that has timed out holds its delivery until the store is back");
    }

    /// <summary>
    /// The store applies the checkpoint that says "waiting", but its reply is lost, or a client library has
    /// sent the write twice and hears of the second. The request has not gone out, and this process knows
    /// it. Before, the next execution waited for the answer to it until the step's timeout.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepWhoseRequestNeverWentOut_DoesNotWaitForAnAnswer(bool sentTwice)
    {
        await using var run = await StartRunAsync($"r69-never-sent-{sentTwice}");
        var sent = 0;
        Task SendAsync(string _)
        {
            sent++;
            return Task.CompletedTask;
        }

        var flow = await run.NextExecutionAsync();
        run.Store.DownWith = Disposed;
        run.Store.ApplyNextFencedWriteAndThen = sentTwice ? AfterWrite.Refuse : AfterWrite.LoseTheReply;
        var outcome = await Record.ExceptionAsync(
            () => flow.AwaitStepAsync<OperationResult>("remote", SendAsync, timeout: TimeSpan.FromDays(7)).WaitAsync(Guard));
        Assert.IsType<DurableFlowLeaseLostException>(outcome);
        Assert.Equal(0, sent);

        var next = await run.NextExecutionAsync();
        var awaiting = next.AwaitStepAsync<OperationResult>("remote", SendAsync, timeout: TimeSpan.FromDays(7));
        Assert.True(sent == 1, "the step waits for the answer to a request that was never sent");
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        Assert.Equal("the answer", (await awaiting.WaitAsync(Guard)).Message);
    }

    /// <summary>
    /// The store fails before or while an attempt sends its request. The ledger may say that the step waits, and only this
    /// execution knows that nobody was asked, so it holds its delivery until that is recorded. The next one sends the
    /// request. Before, it made one attempt, and the step waited until its timeout, seven days here.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAttemptThatHasSentNothing_HoldsItsDelivery_UntilTheStoreKnows(bool sending)
    {
        await using var run = await StartRunAsync($"r69-nothing-sent-{sending}");
        var flow = await run.NextExecutionAsync();
        run.Store.DownWith = Disposed;
        run.Store.Down = !sending;
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "remote",
            _ =>
            {
                run.Store.Down = true;
                return Task.FromException(new HttpRequestException("no route to the remote system"));
            },
            timeout: TimeSpan.FromDays(7));
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 6);
        Assert.False(awaiting.IsCompleted, "nobody knows that the request was not sent");
        run.Store.Down = false;
        await DriveAsync(run.Clock, awaiting);
        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));

        var sent = 0;
        var next = await run.NextExecutionAsync();
        var again = next.AwaitStepAsync<OperationResult>("remote", _ =>
        {
            sent++;
            return Task.CompletedTask;
        });
        Assert.True(sent == 1, "the step waits for the answer to a request that was never sent");
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        Assert.Equal("the answer", (await again.WaitAsync(Guard)).Message);
    }

    /// <summary>
    /// A timer or a child flow inside a trigger would suspend the run with the step marked as waiting. It is
    /// refused before anything is armed or created, and the next execution, of a corrected flow say, runs the
    /// trigger at once. Before, the run was suspended, and then waited out the step's timeout for the answer
    /// to a request that had never been sent.
    /// </summary>
    [Theory]
    [InlineData("timer")]
    [InlineData("timer in hops")]
    [InlineData("timer in a step inside the trigger")]
    [InlineData("child flow")]
    public async Task ATriggerThatWouldSuspendTheRun_IsRefused_AndRunsAgainAtOnce(string kind)
    {
        var hops = kind == "timer in hops";
        await using var run = await StartRunAsync("r69-park-in-trigger", transport: hops ? new CeilingTransport(TimeSpan.FromMinutes(30)) : new RecordingDelayedTransport());
        var flow = await run.NextExecutionAsync();
        await flow.StepAsync("before", () => Task.FromResult(42));

        var outcome = await Record.ExceptionAsync(() => flow.AwaitStepAsync<OperationResult>(
            "remote",
            _ => kind switch
            {
                "child flow" => flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("nested", new ParkInput(7)),
                "timer in a step inside the trigger" => flow.StepAsync("outer", () => flow.DelayAsync("nested", TimeSpan.FromDays(3))),
                _ => flow.DelayAsync("nested", TimeSpan.FromDays(3))
            },
            timeout: TimeSpan.FromDays(7)).WaitAsync(Guard));

        Assert.False(flow.IsSuspended, "the run is suspended, and its next execution waits for the answer to a request that was never sent");
        Assert.Contains("trigger of step 'remote'", Assert.IsType<InvalidOperationException>(outcome).Message, StringComparison.Ordinal);
        // Whatever flow code makes of it: the attempt ends as a retriable failure.
        Assert.Same(outcome, await Record.ExceptionAsync(flow.FlushProgressAsync));
        var steps = (await run.PersistedAsync()).Steps!;
        Assert.True(steps["remote"].Faulted);
        Assert.Null(steps.GetValueOrDefault("nested")?.WakeAtUtc);
        Assert.Null(await run.Store.LoadAsync("r69-park-in-trigger:nested"));

        var next = await run.NextExecutionAsync();
        Assert.Equal(42, await next.StepAsync<int>("before", () => throw new InvalidOperationException("the step before is lost")));
        var sent = false;
        var awaiting = next.AwaitStepAsync<OperationResult>("remote", _ =>
        {
            sent = true;
            return Task.CompletedTask;
        });
        Assert.True(sent, "the step waits for the answer to a request that was never sent");
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        Assert.Equal("the answer", (await awaiting.WaitAsync(Guard)).Message);
    }

    /// <summary>
    /// What does not suspend the run goes on working inside a trigger: a timer short enough to be waited out
    /// in process, and a child flow that has finished. (Pins the limit; passes before.)
    /// </summary>
    [Fact]
    public async Task AShortTimerAndAFinishedChild_InsideATrigger_WorkAsBefore()
    {
        await using var run = await StartRunAsync("r69-short-wait-in-trigger", transport: new RecordingDelayedTransport());
        var child = State("r69-short-wait-in-trigger:child", parent: "r69-short-wait-in-trigger", status: FlowRunStatus.Succeeded);
        child.ParentStepName = "child";
        Assert.True(await run.Store.TryCreateAsync(child.FlowId!, child, TimeSpan.FromDays(1)));
        var flow = await run.NextExecutionAsync();
        var sent = false;

        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", async _ =>
        {
            await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("child", new ParkInput(7));
            await flow.DelayAsync("pause", TimeSpan.FromSeconds(1));
            sent = true;
        }, timeout: TimeSpan.FromDays(7));
        await DriveAsync(run.Clock, awaiting, until: () => sent);
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));

        Assert.Equal("the answer", (await awaiting.WaitAsync(Guard)).Message);
    }

    /// <summary>
    /// While the store was down another worker took the run over and sent the request again. The response
    /// held here answers the old request, so it is dropped. (Pins the limit of the retry.)
    /// </summary>
    [Fact]
    public async Task AHeldResponse_IsDropped_OnceTheStepWaitsForAnotherId()
    {
        await using var run = await StartRunAsync("r69-superseded");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Respond(Answer("the old answer"));
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 4);
        await run.ChangeAsync(state => state.Steps!["remote"].PendingCorrelationId = "the-takeovers-id");
        run.Store.Down = false;
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        var step = await run.StepAsync("remote");
        Assert.False(step.Completed);
        Assert.False(step.Faulted);
        Assert.Equal("the-takeovers-id", step.PendingCorrelationId);
    }

    /// <summary>
    /// A store that stays down does not hold the delivery for ever: once the step's own deadline has
    /// passed, the next execution restarts it whatever is stored now. One line is logged when the trouble
    /// starts and one when the response is lost, however many attempts lie between. Before, it is lost at
    /// the first failure.
    /// </summary>
    [Fact]
    public async Task AHeldResponse_IsGivenUp_AtTheStepsDeadline_AndLoggedTwice()
    {
        var logger = new RecordingThrowingLogger<DurableFlowContext>();
        await using var run = await StartRunAsync("r69-no-store", logger: logger);
        var flow = await run.NextExecutionAsync();
        var deadline = run.Clock.GetUtcNow() + TimeSpan.FromMinutes(2);
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromMinutes(2));
        run.Store.DownWith = Disposed;
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        Assert.InRange(run.Clock.GetUtcNow(), deadline, deadline + TimeSpan.FromSeconds(10));
        // Never more than ten seconds apart, and never a tight loop.
        Assert.InRange(run.Store.Refused, 14, 40);
        Assert.Equal(1, logger.CountEntries(LogLevel.Warning, "holds a response"));
        Assert.Equal(1, logger.CountEntries(LogLevel.Error, "is lost"));
        Assert.False((await run.StepAsync("remote")).Completed);
    }

    /// <summary>
    /// A host stop does not wait for the next attempt's turn: the response gets one more at once, and the
    /// execution ends whatever becomes of it. The clock stands still from the stop on. Before, the
    /// response has been given up by then.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AHostStop_GivesAHeldResponseOneLastAttempt(bool storeIsBack)
    {
        using var host = new StoppingHost();
        await using var run = await StartRunAsync($"r69-last-attempt-{storeIsBack}", hostStopping: host.ApplicationStopping);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.Down = true;
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        await DriveAsync(run.Clock, awaiting, until: () => run.Store.Refused >= 4);
        Assert.False(awaiting.IsCompleted, "the response was given up at the first failure");
        await WaitForArmedTimerAsync(run.Clock, TimeSpan.FromSeconds(10));
        var refused = run.Store.Refused;

        run.Store.Down = !storeIsBack;
        host.StopApplication();

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));
        Assert.Equal(storeIsBack, (await run.StepAsync("remote")).Completed);
        Assert.InRange(run.Store.Refused, refused, refused + 1);
    }

    /// <summary>
    /// A store call that is never answered is given up after half a minute, and the next attempt stores the
    /// response. (New surface: before, there was no next attempt.)
    /// </summary>
    [Fact]
    public async Task AStoreThatNeverAnswers_CostsOneAttempt()
    {
        await using var run = await StartRunAsync("r69-hung-store");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.LoseNextReplies = 1;
        run.Store.HangNextLoad = true;
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        // As far as that only for the attempt that hangs, and from there on for pauses: the timer of the wait
        // that has just ended, a minute away, can still be armed for an instant.
        var givenUp = run.Clock.GetUtcNow() + TimeSpan.FromSeconds(30);
        await DriveAsync(run.Clock, awaiting, until: () => run.Clock.GetUtcNow() >= givenUp, within: TimeSpan.FromSeconds(30));
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        Assert.False(run.Store.HangNextLoad);
        Assert.True((await run.StepAsync("remote")).Completed);
        Assert.InRange(run.Clock.GetUtcNow() - VirtualTimeProvider.DefaultStartTime, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(31));
    }

    /// <summary>
    /// A write that failed may have landed all the same. The next attempt finds the step completed by its
    /// own hand and does not report the response as discarded. Before, the log says that it could not be
    /// stored and that the step will restart, and neither is true.
    /// </summary>
    [Fact]
    public async Task AWriteThatLandedAlthoughItFailed_IsRecognisedAsOurOwn()
    {
        var logger = new CollectingLogger();
        await using var run = await StartRunAsync("r69-unknown-outcome", logger: logger);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(7));
        run.Store.DownWith = Disposed;
        run.Store.LoseNextReplies = 2; // the fenced write's (nothing written), then the lease-less one's (written)
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        await DriveAsync(run.Clock, awaiting);

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting));
        Assert.True((await run.StepAsync("remote")).Completed);
        Assert.Contains(logger.Messages, message => message.Contains("checkpointed without the lease", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("discarded", StringComparison.Ordinal) || message.Contains("will restart", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------------------------------------
    // Failed calls on somebody else's ledger.

    /// <summary>
    /// The child has succeeded, and one read of its ledger fails. That is no failure of the step, but it
    /// passes the filter of the documented compensation code. Before, a healthy run is refunded and ends
    /// Failed for good.
    /// </summary>
    [Fact]
    public async Task AFailedReadOfTheChildsLedger_IsNotCompensatedAsAFailedChild()
    {
        await using var world = await World.StartAsync(parentStep: true, childStatus: FlowRunStatus.Succeeded);
        world.Store.FailNextCurrentReadOf = World.ChildId;

        var (refunded, surfaced) = await WithDocumentedCompensationAsync(
            world.Parent,
            () => world.Parent.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("charge", new ParkInput(7)));

        Assert.False(refunded, "a healthy run was refunded: its child had succeeded, one read of the child's ledger failed");
        Assert.IsType<TimeoutException>(surfaced);
        Assert.Same(surfaced, await Record.ExceptionAsync(world.Parent.FlushProgressAsync));
    }

    /// <summary>
    /// The same for the write that keeps the parent's ledger alive while its child waits: on a step that
    /// sends its request now, and on one whose request went out in an earlier execution. Before, both are
    /// refunded, the second with the charge in flight.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedWriteOfTheParentsLedger_IsNotCompensatedAsAFailedStep(bool reattaching)
    {
        await using var world = await World.StartAsync(childStep: reattaching
            ? new FlowStepState
            {
                PendingCorrelationId = "cid-in-flight",
                PendingPayloadTypeFullName = typeof(OperationResult).FullName,
                AwaitDeadlineUtc = VirtualTimeProvider.DefaultStartTime.UtcDateTime.AddHours(1)
            }
            : null);
        world.Store.FailNextUnfencedWriteOf = World.ParentId;

        var (refunded, surfaced) = await WithDocumentedCompensationAsync(
            world.Child,
            () => world.Child.AwaitStepAsync<OperationResult>("charge", _ => Task.CompletedTask, timeout: TimeSpan.FromHours(1)));

        Assert.False(refunded, "one failed write of the parent's ledger was compensated as a failed charge");
        Assert.IsType<TimeoutException>(surfaced);
    }

    /// <summary>
    /// A timer that could not be parked because the parent's ledger could not be written has not elapsed.
    /// Before, flow code that swallowed the failure went on with the next step at once.
    /// </summary>
    [Fact]
    public async Task ATimerThatCouldNotBeParked_IsNotSkipped_WhenFlowCodeSwallowsTheFailure()
    {
        await using var world = await World.StartAsync();
        world.Store.FailNextUnfencedWriteOf = World.ParentId;
        await Assert.ThrowsAsync<TimeoutException>(() => world.Child.DelayAsync("cooling-off", TimeSpan.FromDays(3)).EndsAsync());

        var ranEarly = false;
        await Assert.ThrowsAsync<TimeoutException>(() => world.Child.StepAsync("after-three-days", () =>
        {
            ranEarly = true;
            return Task.CompletedTask;
        }));

        Assert.False(ranEarly, "the step behind a three-day timer ran at once");
    }

    /// <summary>
    /// The request is out, and the channel cannot take the wait back up. The step has not failed. Before,
    /// the charge in flight is refunded.
    /// </summary>
    [Fact]
    public async Task AWaitThatCannotBeTakenUpAgain_IsNotCompensatedAsAFailedStep()
    {
        await using var run = await StartRunAsync("r69-reattach-refused", state => state.Steps = new()
        {
            ["charge"] = new FlowStepState
            {
                PendingCorrelationId = "cid-in-flight",
                PendingPayloadTypeFullName = typeof(OperationResult).FullName,
                AwaitDeadlineUtc = VirtualTimeProvider.DefaultStartTime.UtcDateTime.AddHours(1)
            }
        });
        var flow = await run.NextExecutionAsync();
        run.Channel.FailNextWith = new IOException("the channel is down");

        var (refunded, surfaced) = await WithDocumentedCompensationAsync(
            flow,
            () => flow.AwaitStepAsync<OperationResult>("charge", _ => Task.CompletedTask));

        Assert.False(refunded, "a charge in flight was refunded because the channel was down for a moment");
        Assert.IsType<IOException>(surfaced);
    }

    /// <summary>
    /// Some failures of the same calls are the step's own: a child whose input no store takes, a caller who
    /// cancels, a child that has failed. Flow code acts on those as before. (Pins the limit; passes before.)
    /// </summary>
    [Theory]
    [InlineData("input too large")]
    [InlineData("caller cancelled")]
    [InlineData("child failed")]
    public async Task AFailureThatIsTheStepsOwn_LeavesTheFlowToGoOn(string failure)
    {
        using var caller = new CancellationTokenSource();
        await using var world = failure == "child failed"
            ? await World.StartAsync(parentStep: true, childStatus: FlowRunStatus.Failed)
            : await World.StartAsync(maxStateBytes: 16 * 1024);
        if (failure == "caller cancelled")
        {
            world.Store.BeforeCurrentReadOf = (World.ChildId, () =>
            {
                caller.Cancel();
                caller.Token.ThrowIfCancellationRequested();
            });
        }

        var thrown = await Record.ExceptionAsync(() => failure == "input too large"
            ? world.Parent.AwaitChildFlowAsync<TextFlow, string>("charge", new string('x', 64 * 1024))
            : world.Parent.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("charge", new ParkInput(7), cancellationToken: caller.Token));

        Assert.IsType(
            failure switch
            {
                "input too large" => typeof(FlowStateTooLargeException),
                "caller cancelled" => typeof(OperationCanceledException),
                _ => typeof(DurableFlowFailedException)
            },
            thrown);
        var wentOn = false;
        await world.Parent.StepAsync("after", () =>
        {
            wentOn = true;
            return Task.CompletedTask;
        });
        Assert.True(wentOn);
    }

    /// <summary>
    /// Flow code that turns such a failure into a failed run, without another call on the context in
    /// between, is overruled like one that converts a park, and so is one that does it to a park whose
    /// wake-up could not be published. Before, the run ends Failed, with its child running or already
    /// succeeded. On both ways the executor runs a flow.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AFailureOfTheEngines_TurnedIntoAFailedRun_IsRetriedInstead(bool reflective, bool wakeUpCannotBePublished)
    {
        var clock = new VirtualTimeProvider();
        var broker = new RecordingTransport();
        var store = new FlakyStore(new InMemoryFlowStateStore(clock));
        await using var provider = BuildHost(broker, clock, services =>
        {
            services.AddSingleton<IFlowStateStore>(store);
            services.AddSingleton<ConvertingParentFlow>();
            services.AddSingleton<UnregisteredConvertingParentFlow>();
        }, builder => builder.WithDurableFlow<ConvertingParentFlow, ParkInput>());
        var parent = State(World.ParentId);
        parent.FlowTypeName = (reflective ? typeof(UnregisteredConvertingParentFlow) : typeof(ConvertingParentFlow)).FullName;
        parent.Steps = new() { ["charge"] = new FlowStepState { ChildFlowId = World.ChildId } };
        var child = State(World.ChildId, parent: World.ParentId, status: wakeUpCannotBePublished ? FlowRunStatus.Running : FlowRunStatus.Succeeded);
        child.ParentStepName = "charge";
        Assert.True(await store.TryCreateAsync(World.ParentId, parent, TimeSpan.FromDays(1)));
        Assert.True(await store.TryCreateAsync(World.ChildId, child, TimeSpan.FromDays(1)));
        var executor = provider.GetRequiredService<IDurableFlowExecutor>();

        if (wakeUpCannotBePublished)
        {
            broker.FailPublishesWith = new IOException("the broker is down");
            await Assert.ThrowsAsync<IOException>(() => executor.ExecuteAsync(World.ParentId).WaitAsync(Guard));
            broker.FailPublishesWith = null;
            Assert.True(await FlowStateConcurrency.MutateAsync(store, World.ChildId, TimeSpan.FromDays(1), clock, state =>
            {
                state.Status = FlowRunStatus.Succeeded;
                return true;
            }));
        }
        else
        {
            store.FailNextCurrentReadOf = World.ChildId;
            await Assert.ThrowsAsync<TimeoutException>(() => executor.ExecuteAsync(World.ParentId).EndsAsync());
        }

        Assert.Equal(FlowRunStatus.Running, (await store.LoadAsync(World.ParentId))!.Status);

        // The redelivery finds the child's outcome.
        await executor.ExecuteAsync(World.ParentId).WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync(World.ParentId))!.Status);
    }

    // ---------------------------------------------------------------------------------------------
    // Registrations that earlier executions left behind.

    /// <summary>
    /// Each restart in the middle of a step registers the wait anew, and the registration of the dead
    /// process stayed until it expired. Before, two restarts leave two of them, and a day later the health
    /// check reports a stuck flow that has finished. On stores that delete registrations one by one, and on
    /// those that keep an id's registrations in one value.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARestartInTheMiddleOfAStep_LeavesNoRegistrationBehind(bool inOneValue)
    {
        WireRecoveryStore? registrations = null;
        await using var harness = await StartHarnessAsync(store => registrations = store, inOneValue);
        var run = await harness.StartFlowAsync<RemoteFlow, ParkInput>(new ParkInput(1));
        var correlationId = await run.WaitForAwaitingStepAsync("remote");
        for (var restart = 0; restart < 2; restart++)
        {
            await harness.Engine.SimulateRestartAsync();
            await run.ResumeAsync();
            Assert.Equal(correlationId, await run.WaitForAwaitingStepAsync("remote"));
            Assert.Single(await registrations!.GetAllAsync(correlationId));
            // Never a moment without one: the new registration is stored before the old one goes.
            Assert.Equal(["save", inOneValue ? "delete 1 of 1" : "delete"], registrations.Changes.TakeLast(2));
        }

        await run.ReplyAsync(Answer("done"));
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());

        Assert.Empty(await registrations!.GetAllAsync(correlationId));
        await harness.AdvanceAsync(TimeSpan.FromHours(31));

        // Nobody waits for the watchdog, so on a busy machine the clock may have overtaken it.
        var checks = harness.Engine.Services.GetRequiredService<HealthCheckService>();
        var health = await checks.CheckHealthAsync();
        var started = TimeProvider.System.GetTimestamp();
        while (health.Entries.Values.Any(static entry =>
                entry.Description?.Contains("stopped reporting", StringComparison.Ordinal) is true
                || entry.Description?.Contains("never completed its first scan", StringComparison.Ordinal) is true)
            && TimeProvider.System.GetElapsedTime(started) < TimeSpan.FromSeconds(30))
        {
            await harness.AdvanceAsync(TimeSpan.FromHours(6));
            health = await checks.CheckHealthAsync();
        }

        Assert.All(health.Entries.Values, entry => Assert.True(entry.Status == HealthStatus.Healthy, entry.Description));
    }

    /// <summary>
    /// The step's deadline passes while the application is down. The next execution fails the step without
    /// waiting, so nothing replaces the old registration. Before, it stays.
    /// </summary>
    [Fact]
    public async Task ADeadlineThatPassesDuringTheDowntime_LeavesNoRegistrationBehind()
    {
        WireRecoveryStore? registrations = null;
        await using var harness = await StartHarnessAsync(store => registrations = store);
        var run = await harness.StartFlowAsync<RemoteFlow, ParkInput>(new ParkInput(1));
        var correlationId = await run.WaitForAwaitingStepAsync("remote");

        await harness.Engine.SimulateRestartAsync(() => harness.Clock.Advance(RemoteFlow.Timeout));
        await run.ResumeAsync();

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.True((await run.GetStateAsync())!.Steps!["remote"].Faulted);
        Assert.Empty(await registrations!.GetAllAsync(correlationId));
    }

    /// <summary>
    /// Somebody else may listen on the step's correlation id with a callback of their own, and a recovery
    /// store that cannot be read is no reason not to wait. (Pins the limits; passes before.)
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARegistrationThatIsNotTheSteps_AndAStoreThatCannotBeRead_AreLeftAlone(bool unreadable)
    {
        WireRecoveryStore? registrations = null;
        await using var harness = await StartHarnessAsync(store => registrations = store);
        var run = await harness.StartFlowAsync<RemoteFlow, ParkInput>(new ParkInput(1));
        var correlationId = await run.WaitForAwaitingStepAsync("remote");
        var foreign = new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = correlationId,
            PayloadTypeFullName = typeof(OperationResult).FullName,
            ResumeCallback = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IDurableFlowExecutor).FullName!,
                MethodName = nameof(IDurableFlowExecutor.RecoverAsync),
                Params =
                [
                    CallbackParam.ForValue("another-run"),
                    CallbackParam.ForPlaceholder(PlaceholderType.Payload),
                    CallbackParam.ForPlaceholder(PlaceholderType.CorrelationId)
                ]
            }
        };
        await registrations!.SaveAsync(correlationId, foreign, TimeSpan.FromDays(1));

        await harness.Engine.SimulateRestartAsync();
        registrations.Unreadable = unreadable;
        await run.ResumeAsync();
        await run.WaitForAwaitingStepAsync("remote");
        registrations.Unreadable = false;

        Assert.Contains(await registrations.GetAllAsync(correlationId), entry => entry.RegistrationId == foreign.RegistrationId);
        await run.ReplyAsync(Answer("done"));
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    // ---------------------------------------------------------------------------------------------
    // Names, results and nested steps that a later call has to find again.

    /// <summary>
    /// JSON has no form for half a surrogate pair: it is stored as U+FFFD, and the step's checkpoint is
    /// then never found under the name it was asked for. Before, the body runs again on every replay.
    /// </summary>
    [Theory]
    [InlineData("local")]
    [InlineData("typed")]
    [InlineData("awaited")]
    [InlineData("timer")]
    [InlineData("due time")]
    [InlineData("child")]
    [InlineData("value")]
    public async Task ANameCutInsideAnEmoji_IsRefused_BeforeAnythingIsDone(string kind)
    {
        // Built here: test data attributes store such a string as U+FFFD.
        var name = string.Concat("notify-", "\U0001F600".AsSpan(0, 1));
        await using var run = await StartRunAsync("r69-name");
        var flow = await run.NextExecutionAsync();
        var ran = false;
        Task Body()
        {
            ran = true;
            return Task.CompletedTask;
        }

        var refused = await Record.ExceptionAsync(() => kind switch
        {
            "local" => flow.StepAsync(name, Body),
            "typed" => flow.StepAsync(name, async () =>
            {
                await Body();
                return 1;
            }),
            "awaited" => flow.AwaitStepAsync<OperationResult>(name, _ =>
            {
                run.Channel.Last<OperationResult>().Respond(Answer("done"));
                return Body();
            }),
            "timer" => flow.DelayAsync(name, TimeSpan.Zero),
            "due time" => flow.DelayUntilAsync(name, run.Clock.GetUtcNow()),
            "child" => flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>(name, new ParkInput(1), flowId: "a-valid-child-id"),
            _ => flow.SetValueAsync(name, 1)
        });

        Assert.False(ran, "the body ran, and it runs again on every replay");
        var argument = Assert.IsType<ArgumentException>(refused);
        Assert.Contains("surrogate", argument.Message, StringComparison.Ordinal);
        Assert.Equal(0, (await run.PersistedAsync()).Revision);
    }

    /// <summary>A whole emoji is an ordinary name. (Pins the limit; passes before.)</summary>
    [Fact]
    public async Task ANameWithAWholeEmoji_FindsItsCheckpointAgain()
    {
        const string name = "notify-\U0001F600";
        await using var run = await StartRunAsync("r69-emoji");
        await (await run.NextExecutionAsync()).StepAsync(name, () => Task.CompletedTask);

        await (await run.NextExecutionAsync()).StepAsync(name, () => throw new InvalidOperationException("a completed step does not run again"));
    }

    /// <summary>
    /// A flow is edited: the step returned nothing when this run passed it, and returns an id now. Before,
    /// the run goes on with an empty id, and nothing says so.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepThatCompletedWithoutAResult_DoesNotAnswerATypedCallWithADefaultValue(bool awaited)
    {
        await using var run = await StartRunAsync("r69-untyped");
        await (await run.NextExecutionAsync()).StepAsync("create-workspace", () => Task.CompletedTask);

        var edited = await run.NextExecutionAsync();
        object? handedOut = "nothing";
        var refused = await Record.ExceptionAsync(async () => handedOut = awaited
            ? await edited.AwaitStepAsync<OperationResult>("create-workspace", _ => Task.CompletedTask)
            : await edited.StepAsync("create-workspace", () => Task.FromResult(Guid.NewGuid())));

        Assert.True(refused is not null, $"the run went on with '{handedOut}' as the step's result");
        Assert.IsType<InvalidOperationException>(refused);
        Assert.Contains("'create-workspace'", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>A step that returned null has a result, which is null. (Pins the limit; passes before.)</summary>
    [Fact]
    public async Task AStepThatReturnedNull_AnswersWithNull()
    {
        await using var run = await StartRunAsync("r69-null-result");
        Assert.Null(await (await run.NextExecutionAsync()).StepAsync("lookup", () => Task.FromResult<string?>(null)));

        Assert.Null(await (await run.NextExecutionAsync()).StepAsync<string?>("lookup", () => throw new InvalidOperationException("a completed step does not run again")));
    }

    /// <summary>
    /// A step whose body has steps of its own fails behind one that has completed, and the flow tries it
    /// again. Before, the retry fails on the inner step's name, "already used in this execution", and
    /// never reaches the call that failed.
    /// </summary>
    [Fact]
    public async Task AFailedStepWithACompletedStepInside_CanBeTriedAgain()
    {
        await using var run = await StartRunAsync("r69-nested-retry");
        var flow = await run.NextExecutionAsync();
        var (inner, charges) = (0, 0);
        Task OrderAsync() => flow.StepAsync("order", async () =>
        {
            await flow.StepAsync("prepare", () => flow.StepAsync("reserve", () =>
            {
                inner++;
                return Task.CompletedTask;
            }));
            if (++charges < 3)
                throw new HttpRequestException("a connection reset");
        });

        await Assert.ThrowsAsync<HttpRequestException>(OrderAsync);
        await Assert.ThrowsAsync<HttpRequestException>(OrderAsync);
        await OrderAsync();

        Assert.Equal(1, inner);
        Assert.Equal(3, charges);
        Assert.True((await run.StepAsync("order")).Completed);
    }

    /// <summary>
    /// Two steps of one name are still refused, inside a step and after it: the second would be handed the
    /// first one's result. (Pins the limit; passes before.)
    /// </summary>
    [Fact]
    public async Task AStepNameUsedTwice_IsStillRefused()
    {
        await using var run = await StartRunAsync("r69-reuse");
        var flow = await run.NextExecutionAsync();
        Task SendTwiceAsync() => flow.StepAsync("send-all", async () =>
        {
            await flow.StepAsync("send", () => Task.CompletedTask);
            await flow.StepAsync("send", () => Task.CompletedTask);
        });

        Assert.Contains("already used", (await Assert.ThrowsAsync<InvalidOperationException>(SendTwiceAsync)).Message, StringComparison.Ordinal);
        Assert.Contains("already used", (await Assert.ThrowsAsync<InvalidOperationException>(SendTwiceAsync)).Message, StringComparison.Ordinal);

        await flow.StepAsync("outer", () => flow.StepAsync("inner", () => Task.CompletedTask));
        await Assert.ThrowsAsync<InvalidOperationException>(() => flow.StepAsync("inner", () => Task.CompletedTask));
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static OperationResult Answer(string message) => new() { Status = OperationStatus.Completed, Message = message };

    /// <summary>The recipe of docs/durable-flows.md, "Compensation", with its filter.</summary>
    private static async Task<(bool Refunded, Exception? Surfaced)> WithDocumentedCompensationAsync(DurableFlowContext flow, Func<Task> charge)
    {
        var refunded = false;
        var surfaced = await Record.ExceptionAsync(async () =>
        {
            try
            {
                await charge().WaitAsync(Guard);
            }
            catch (Exception ex) when (ex is not (OperationCanceledException or DurableFlowLeaseLostException))
            {
                await flow.StepAsync("refund", () =>
                {
                    refunded = true;
                    return Task.CompletedTask;
                });
                throw new DurableFlowFailedException("Charge failed; refunded.", ex);
            }
        });
        return (refunded, surfaced);
    }

    /// <summary>
    /// Moves the clock from one short wait of <paramref name="execution"/> to its next, until
    /// <paramref name="until"/> holds or the execution has ended. The lease of these runs is renewed days
    /// apart, so a short wait is always the execution's own.
    /// </summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Task execution, Func<bool>? until = null, TimeSpan? within = null)
    {
        var guard = Task.Delay(Guard);
        while (!execution.IsCompleted && until?.Invoke() != true)
        {
            Assert.False(guard.IsCompleted, $"the execution neither ends nor waits for the clock (next timer: {clock.NextTimerDueAt:O})");
            if (clock.NextTimerDueAt is { } due && due <= clock.GetUtcNow() + (within ?? TimeSpan.FromSeconds(10)))
                clock.AdvanceTo(due);
            else
                await Task.Delay(1);
        }
    }

    private static async Task<Run> StartRunAsync(
        string flowId,
        Action<FlowState>? shape = null,
        long? maxStateBytes = null,
        ILogger? logger = null,
        CancellationToken hostStopping = default,
        IWorkerTransport? transport = null)
    {
        var clock = new VirtualTimeProvider();
        var run = new Run(clock, new FlakyStore(new InMemoryFlowStateStore(clock) { MaxStateBytes = maxStateBytes }), flowId, logger ?? NullLogger.Instance, hostStopping, transport);
        var state = State(flowId);
        shape?.Invoke(state);
        Assert.True(await run.Store.TryCreateAsync(flowId, state, TimeSpan.FromDays(14)));
        return run;
    }

    /// <summary>One run, whose executions the test starts one after the other, as redeliveries do.</summary>
    private sealed class Run(
        VirtualTimeProvider clock,
        FlakyStore store,
        string flowId,
        ILogger logger,
        CancellationToken hostStopping,
        IWorkerTransport? transport) : IAsyncDisposable
    {
        private readonly DurableFlowOptions _options = Options();
        private FlowExecutionLease? _lease;

        public VirtualTimeProvider Clock => clock;

        public FlakyStore Store => store;

        public ScriptedChannel Channel { get; } = new();

        public async Task<DurableFlowContext> NextExecutionAsync()
        {
            await DisposeAsync();
            _lease = await AcquireAsync(store, flowId, _options, clock);
            return new DurableFlowContext(
                await PersistedAsync(),
                store,
                Mock.Of<IAsyncResponseBuilder>(),
                new AsyncResponseContextPropagation([]),
                _options,
                Channel,
                recoverableSubscriber: null,
                logger,
                _lease,
                clock,
                workerTransport: transport,
                hostStopping: hostStopping);
        }

        public async Task<FlowState> PersistedAsync()
            => await store.Ledgers.LoadAsync(flowId) ?? throw new InvalidOperationException($"The ledger of '{flowId}' is gone.");

        public async Task<FlowStepState> StepAsync(string name) => (await PersistedAsync()).Steps![name];

        public void LoseTheLease() => _lease!.MarkLost();

        /// <summary>Another process changes the ledger.</summary>
        public async Task ChangeAsync(Action<FlowState> change)
            => Assert.True(await FlowStateConcurrency.MutateAsync(store.Ledgers, flowId, TimeSpan.FromDays(14), clock, state =>
            {
                change(state);
                return true;
            }));

        public ValueTask DisposeAsync() => _lease?.DisposeAsync() ?? default;
    }

    /// <summary>A parent and its child, each with an execution of its own to drive.</summary>
    private sealed class World : IAsyncDisposable
    {
        public const string ParentId = "r69-parent";
        public const string ChildId = "r69-parent:charge";

        private readonly List<IAsyncDisposable> _owned = [];

        private World(FlakyStore store) => Store = store;

        public FlakyStore Store { get; }

        public DurableFlowContext Parent { get; private set; } = null!;

        public DurableFlowContext Child { get; private set; } = null!;

        /// <param name="parentStep">Whether the parent already waits for the child in its step "charge".</param>
        /// <param name="childStatus">The child's status; without one, no child exists when the parent has no such step.</param>
        /// <param name="childStep">The child's step "charge", when it has got that far.</param>
        /// <param name="maxStateBytes">The store's size limit.</param>
        public static async Task<World> StartAsync(bool parentStep = false, FlowRunStatus? childStatus = null, FlowStepState? childStep = null, long? maxStateBytes = null)
        {
            var clock = new VirtualTimeProvider();
            var transport = new RecordingTransport();
            var provider = BuildProvider(transport, clock);
            var world = new World(new FlakyStore(new InMemoryFlowStateStore(clock) { MaxStateBytes = maxStateBytes }));
            var parent = State(ParentId);
            if (parentStep)
                parent.Steps = new() { ["charge"] = new FlowStepState { ChildFlowId = ChildId } };
            world.Parent = await ExecuteAsync(parent);

            // A run of its own for the tests that start in the child: the parent's step would create it under ChildId.
            var child = State(parentStep ? ChildId : $"{ParentId}:already-running", parent: ParentId, status: childStatus ?? FlowRunStatus.Running);
            child.ParentStepName = "charge";
            if (childStep is not null)
                child.Steps = new() { ["charge"] = childStep };
            world.Child = await ExecuteAsync(child);
            world._owned.Add(provider);
            return world;

            async Task<DurableFlowContext> ExecuteAsync(FlowState state)
            {
                var options = Options();
                Assert.True(await world.Store.TryCreateAsync(state.FlowId!, state, options.StateExpiry));
                var lease = await AcquireAsync(world.Store, state.FlowId!, options, clock);
                world._owned.Add(lease);
                return CreateContext(provider, state, world.Store, lease, options, clock, transport);
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var owned in _owned)
                await owned.DisposeAsync();
        }
    }

    /// <summary>What a driver may say during a fail-over, too, and what does not sound like an outage to the engine.</summary>
    private static Exception Disposed() => new ObjectDisposedException("Server");

    /// <summary>What the caller of a write that was applied gets to hear.</summary>
    private enum AfterWrite
    {
        Nothing,
        LoseTheReply,
        Refuse
    }

    /// <summary>A flow store that is down, loses replies or fails one call when the test says so.</summary>
    private sealed class FlakyStore(InMemoryFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private int _refused;
        private int _loseNextReplies;

        /// <summary>What is really stored, readable while the store is down.</summary>
        public InMemoryFlowStateStore Ledgers => inner;

        public volatile bool Down;

        /// <summary>
        /// What it says while it is <see cref="Down"/>, and of a reply that was lost; a time-out by default. The engine knows
        /// that for an outage and waits, with the lease in hand. After any other exception the lease is lost at once
        /// (<see cref="Disposed"/>).
        /// </summary>
        public Func<Exception>? DownWith { get; set; }

        /// <summary>Loads and writes refused so far because the store was <see cref="Down"/>.</summary>
        public int Refused => Volatile.Read(ref _refused);

        /// <summary>So many writes answer with a time-out; one without a lease has been applied all the same.</summary>
        public int LoseNextReplies { set => Volatile.Write(ref _loseNextReplies, value); }

        /// <summary>The next write under a lease is applied, and reported as something else.</summary>
        public AfterWrite ApplyNextFencedWriteAndThen { get; set; }

        /// <summary>The next plain load is never answered.</summary>
        public volatile bool HangNextLoad;

        public volatile string? FailNextCurrentReadOf;

        public volatile string? FailNextUnfencedWriteOf;

        public (string FlowId, Action Act)? BeforeCurrentReadOf { get; set; }

        private Exception Blip() => DownWith?.Invoke() ?? new TimeoutException("the flow store does not answer");

        private Task<T>? Refuse<T>()
        {
            if (!Down)
                return null;
            Interlocked.Increment(ref _refused);
            return Task.FromException<T>(Blip());
        }

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (HangNextLoad)
            {
                HangNextLoad = false;
                return new TaskCompletionSource<FlowState?>().Task;
            }

            return Refuse<FlowState?>() ?? base.LoadAsync(flowId, cancellationToken);
        }

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (BeforeCurrentReadOf is { } before && before.FlowId == flowId)
                before.Act();
            if (FailNextCurrentReadOf == flowId)
            {
                FailNextCurrentReadOf = null;
                return Task.FromException<FlowState?>(Blip());
            }

            return Refuse<FlowState?>() ?? base.LoadCurrentAsync(flowId, cancellationToken);
        }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (Refuse<bool>() is { } refused)
                return await refused;
            if (leaseId is null && FailNextUnfencedWriteOf == flowId)
            {
                FailNextUnfencedWriteOf = null;
                throw Blip();
            }

            if (leaseId is not null && ApplyNextFencedWriteAndThen is var after and not AfterWrite.Nothing)
            {
                ApplyNextFencedWriteAndThen = AfterWrite.Nothing;
                Assert.True(await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken));
                return after is AfterWrite.Refuse ? false : throw Blip();
            }

            if (Volatile.Read(ref _loseNextReplies) > 0)
            {
                Interlocked.Decrement(ref _loseNextReplies);
                if (leaseId is null)
                    await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
                throw Blip();
            }

            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    /// <summary>A channel whose waits the test settles by hand, and that remembers the ids it was asked for.</summary>
    private sealed class ScriptedChannel : IAsyncResponseSubscriber
    {
        private object? _last;

        public List<string> CorrelationIds { get; } = [];

        public Exception? FailNextWith { get; set; }

        public ScriptedWait<T> Last<T>() where T : IAsyncResponsePayload
            => (ScriptedWait<T>)(_last ?? throw new InvalidOperationException("Nothing waits for a response."));

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
        {
            if (FailNextWith is { } failure)
            {
                FailNextWith = null;
                return Task.FromException<IAsyncResponseWaiter<T>>(failure);
            }

            CorrelationIds.Add(correlationId);
            var wait = new ScriptedWait<T> { Until = completionPredicate };
            _last = wait;
            return Task.FromResult<IAsyncResponseWaiter<T>>(wait);
        }
    }

    private sealed class ScriptedWait<T> : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter where T : IAsyncResponsePayload
    {
        private readonly TaskCompletionSource<T> _response = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<T> ResponseTask => _response.Task;

        public Func<T, ValueTask<bool>>? Until { get; init; }

        /// <summary>Has the predicate judge a message, as the channel does. The outcome is the test's to use.</summary>
        public async Task<bool> JudgeAsync(T message) => await Until!(message);

        /// <summary>The failure that is on its way when the wait is ended.</summary>
        public Exception? FoundByTheDrain { get; set; }

        public void Respond(T response) => _response.TrySetResult(response);

        public void Fail(Exception failure) => _response.TrySetException(failure);

        public ValueTask DisposeAsync()
        {
            if (FoundByTheDrain is { } failure)
                _response.TrySetException(failure);
            _response.TrySetCanceled();
            return default;
        }

        public ValueTask DisposeKeepingRecoveryAsync() => DisposeAsync();
    }

    /// <summary>A response that was read from JSON once and cannot be written back.</summary>
    public sealed class SelfReferring : IAsyncResponsePayload
    {
        public SelfReferring Self => this;

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    private static ServiceProvider BuildHost(
        IWorkerTransport transport,
        TimeProvider clock,
        Action<IServiceCollection> configure,
        Action<AsyncResponseRegistrationBuilder> register)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(clock);
        var builder = services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryDurableFlows(options =>
            {
                options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
            });
        register(builder);
        services.AddSingleton(transport);
        configure(services);
        return services.BuildServiceProvider();
    }

    /// <summary>Asks for something whose answer is larger than its ledger may be.</summary>
    internal sealed class LargeAnswerFlow(List<string> requests) : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
            => await flow.AwaitStepAsync<OperationResult>(
                "provision",
                correlationId =>
                {
                    requests.Add(correlationId);
                    return Task.CompletedTask;
                },
                timeout: TimeSpan.FromDays(7));
    }

    /// <summary>Fails the run for whatever its child step throws, without asking the context anything in between.</summary>
    internal class ConvertingParentFlow : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            try
            {
                await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("charge", input);
            }
            catch (Exception ex) when (ex is not (OperationCanceledException or DurableFlowLeaseLostException))
            {
                throw new DurableFlowFailedException("The charge failed.", ex);
            }
        }
    }

    /// <summary>In DI only, never registered with <c>WithDurableFlow</c>: executed on the reflection path.</summary>
    internal sealed class UnregisteredConvertingParentFlow : ConvertingParentFlow;

    private sealed class TextFlow : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => Task.CompletedTask;
    }

    /// <summary>One remote call that may time out.</summary>
    internal sealed class RemoteFlow : IDurableFlow<ParkInput>
    {
        public static readonly TimeSpan Timeout = TimeSpan.FromDays(2);

        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask, timeout: Timeout);
            }
            catch (TimeoutException)
            {
                // The flow goes on without it.
            }
        }
    }

    private static Task<FlowTestHarness> StartHarnessAsync(Action<WireRecoveryStore> created, bool inOneValue = false)
    {
        WireRecoveryStore? store = null;
        return FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            // What the durable channels keep a registration by default.
            options.Channel = channel => channel.RecoveryStateExpiry = TimeSpan.FromDays(7);
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<RemoteFlow, ParkInput>();
            options.ConfigureServices = services =>
            {
                services.AddHealthChecks().AddAsyncResponseRecoveryCheck();
                // One instance for every incarnation, like the store of a durable channel.
                services.AddSingleton<IRecoveryStateStore>(provider =>
                {
                    if (store is null)
                    {
                        var registrations = provider.GetRequiredService<InMemoryRecoveryStateStore>();
                        created(store = inOneValue ? new OneValueRecoveryStore(registrations) : new WireRecoveryStore(registrations));
                    }

                    return store;
                });
            };
        });
    }

    /// <summary>
    /// The in-memory recovery store behind a durable one's wire: what is read back has been through JSON,
    /// so a string argument of a callback comes back as a <see cref="JsonElement"/>.
    /// </summary>
    private class WireRecoveryStore(InMemoryRecoveryStateStore inner) : IRecoveryStateStore, IRecoveryStateScanner
    {
        private readonly List<string> _changes = [];

        /// <summary>The saves and successful deletes so far, in order.</summary>
        public IReadOnlyList<string> Changes
        {
            get { lock (_changes) return [.. _changes]; }
        }

        public volatile bool Unreadable;

        public async Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
        {
            await inner.SaveAsync(correlationId, state, ttl, cancellationToken);
            Note("save");
        }

        public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
        {
            if (Unreadable)
                throw new RecoveryStateUnreadableException(correlationId, 1);
            return [.. (await inner.GetAllAsync(correlationId, cancellationToken)).Select(state => JsonSerializer.Deserialize<RecoveryState>(JsonSerializer.Serialize(state))!)];
        }

        public async Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
        {
            var deleted = await inner.TryDeleteAsync(correlationId, registrationId, cancellationToken);
            if (deleted)
                Note("delete");
            return deleted;
        }

        public IAsyncEnumerable<RecoveryState> ScanAsync(CancellationToken cancellationToken = default) => inner.ScanAsync(cancellationToken);

        protected void Note(string change)
        {
            lock (_changes)
                _changes.Add(change);
        }
    }

    /// <summary>A store that removes several registrations of one id in one write, like Redis and NATS.</summary>
    private sealed class OneValueRecoveryStore(InMemoryRecoveryStateStore inner) : WireRecoveryStore(inner), IRecoveryStateBatchDeletion
    {
        private readonly InMemoryRecoveryStateStore _inner = inner;

        public async Task<int> TryDeleteManyAsync(string correlationId, IReadOnlyCollection<Guid> registrationIds, CancellationToken cancellationToken = default)
        {
            var removed = 0;
            foreach (var registration in registrationIds)
            {
                if (await _inner.TryDeleteAsync(correlationId, registration, cancellationToken))
                    removed++;
            }

            Note($"delete {removed} of {registrationIds.Count}");
            return removed;
        }
    }
}
