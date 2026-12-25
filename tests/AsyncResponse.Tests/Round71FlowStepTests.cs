using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// What a step of a durable flow makes of failures, answers and results: observers that throw, an answer that is here
/// although its trigger has failed, steps in a trigger beside steps in its predicate, results that come back as another
/// type, steps left running at a host stop, a ledger that somebody else in the process has written, and runs that are stored
/// under an id which a new one may not have.
/// </summary>
public sealed class Round71FlowStepTests
{
    private const string FlowId = "r71-steps";

    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>The filter of docs/durable-flows.md: whether what a context call threw is a failure of the step.</summary>
    private static bool StepHasFailed(Exception ex) => ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException);

    // ---------------------------------------------------------------------------------------------
    // Observers that throw.

    public static TheoryData<string, string, bool> Announcements()
    {
        var rows = new TheoryData<string, string, bool>();
        foreach (var (kind, at) in new[]
        {
            ("local", "starting"), ("local", "completed"), ("typed", "starting"), ("typed", "completed"),
            ("timer", "starting"), ("timer", "waiting"), ("timer", "completed"),
            ("child", "starting"), ("child", "waiting"), ("child", "completed"),
            ("awaited", "starting"), ("awaited", "waiting"), ("awaited", "completed")
        })
        {
            rows.Add(kind, at, false);
            rows.Add(kind, at, true);
        }

        return rows;
    }

    /// <summary>
    /// The filter of the documented patterns takes what an observer throws for a failed step. Whether the flow then
    /// undoes the work or goes on without it: no step has failed, so the attempt ends as retriable, and the next one
    /// goes on from the last checkpoint.
    /// </summary>
    [Theory]
    [MemberData(nameof(Announcements))]
    public async Task AnObserverThatThrows_EndsTheAttempt_WhateverTheFlowMakesOfIt(string kind, string at, bool compensates)
    {
        var (worked, refunded) = (0, 0);
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                switch (kind)
                {
                    case "local":
                        await flow.StepAsync("work", () =>
                        {
                            worked++;
                            return Task.CompletedTask;
                        });
                        break;
                    case "typed":
                        await flow.StepAsync("work", () => Task.FromResult(++worked));
                        break;
                    case "timer":
                        await flow.DelayAsync("work", TimeSpan.FromSeconds(5));
                        break;
                    case "child":
                        await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("work", new ParkInput(1));
                        break;
                    default:
                        await flow.AwaitStepAsync<OperationResult>("work", id =>
                        {
                            worked++;
                            world.Requests.Enqueue(id);
                            return Task.CompletedTask;
                        }, timeout: TimeSpan.FromDays(7));
                        break;
                }
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                if (!compensates)
                    return;

                await flow.StepAsync("refund", () =>
                {
                    refunded++;
                    return Task.CompletedTask;
                });
                throw new DurableFlowFailedException($"Refunded: {ex.Message}");
            }
        });
        await world.CreateAsync();
        if (kind == "child" && at != "waiting")
            await world.EndChildAsync("work");
        var failure = new InvalidOperationException("telemetry is down");
        var throws = true;
        world.Observer.On = (now, step) => throws && now == at && step.StepName == "work" ? throw failure : Task.CompletedTask;

        var first = await Record.ExceptionAsync(() => world.DriveAsync(world.DeliverAsync(), answers: at != "waiting"));

        Assert.True(refunded == 0, "a run was refunded although no step has failed");
        Assert.Same(failure, first);
        Assert.Equal(FlowRunStatus.Running, (await world.LedgerAsync()).Status);

        throws = false;
        if (kind == "child" && at == "waiting")
            await world.EndChildAsync("work");
        _ = world.Observer.WaitsFor("work"); // that was the first execution; the answer is for the second, once that waits
        await world.DriveAsync(world.DeliverAsync());

        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, 0), (ledger.Status, refunded));
        Assert.True(ledger.Steps!["work"].Completed);
        Assert.Equal(kind is "timer" or "child" ? 0 : 1, worked);
    }

    /// <summary>
    /// The same in the step of a predicate. The message in hand says nothing about the request, which is out and stays
    /// out: the next execution waits for the same answer.
    /// </summary>
    [Fact]
    public async Task AnObserverThatThrowsInsideAPredicate_LeavesTheRequestOut()
    {
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>(
            "ask",
            world.SendAsync,
            until: async message =>
            {
                await flow.StepAsync($"announce-{message.Message}", () => Task.CompletedTask);
                return message.Status != OperationStatus.Running;
            },
            timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();
        var failure = new InvalidOperationException("telemetry is down");
        world.Observer.On = (now, step) => (now, step.StepName) == ("starting", "announce-50%") ? throw failure : Task.CompletedTask;

        var first = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 1);
        await world.Publisher.SetResponse(Progress("50%"), world.Requests.First()).WaitAsync(Guard);
        Assert.Same(failure, await Record.ExceptionAsync(() => first.WaitAsync(Guard)));

        var second = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 2);
        Assert.Single(world.Requests);
        await world.Publisher.SetResponse(Answer("done"), world.Requests.First()).WaitAsync(Guard);
        await second.WaitAsync(Guard);

        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    // ---------------------------------------------------------------------------------------------
    // Somebody else in the process writes the ledger.

    /// <summary>
    /// The answer goes to lost-subscriber recovery while the run waits for it in this very process, as after a restart
    /// whose resumed run is only about to wait. Nobody publishes the answer again, and the first look at the ledger is a
    /// minute away. The write may come before the wait has quite begun, or later.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAnswerRecoveredInThisProcess_EndsTheWaitAtOnce(bool beforeTheWaitBegins)
    {
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "ask", world.SendAsync, timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync(ledger => ledger.Steps = Pending("ask"));
        var mayWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (beforeTheWaitBegins)
            world.Observer.On = (now, _) => now == "waiting" ? mayWait.Task : Task.CompletedTask;

        var delivery = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 1);
        await world.Executor.RecoverAsync(FlowId, Answer("42"), InFlight).WaitAsync(Guard);
        mayWait.SetResult();

        await EndsWithoutTheClockAsync(world, delivery);
        Assert.Equal(["42"], world.Seen);
        Assert.Empty(world.Requests);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// A failure is reported for the run while it waits here, or an operator sets it aside. The wait would hold a delivery
    /// and a place among the waiting flows for nothing.
    /// </summary>
    [Theory]
    [InlineData(FlowRunStatus.Failed)]
    [InlineData(FlowRunStatus.Suspended)]
    public async Task ARunThatIsEndedOrSetAsideInThisProcess_StopsWaitingAtOnce(FlowRunStatus status)
    {
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>("ask", world.SendAsync, timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();
        var delivery = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 1);

        if (status == FlowRunStatus.Failed)
        {
            await world.Executor.FailAsync(FlowId, new InvalidOperationException("the operator gives it up")).WaitAsync(Guard);
        }
        else
        {
            Assert.True(await world.Flows.SuspendAsync(FlowId).WaitAsync(Guard));
        }

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => EndsWithoutTheClockAsync(world, delivery)));
        Assert.Equal(status, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// A late response to an id that the run has long settled is announced as well. That costs the wait one look at the
    /// ledger, and it goes on.
    /// </summary>
    [Fact]
    public async Task ASignalThatChangesNothing_CostsTheWaitOneLook()
    {
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>("ask", world.SendAsync, timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();
        var delivery = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 1);

        await world.Executor.RecoverAsync(FlowId, Answer("late"), "cid-of-another-time").WaitAsync(Guard);
        await Eventually(() => world.Store.CurrentReads == 2); // recovery's own, and the look
        await world.Publisher.SetResponse(Answer("done"), world.Requests.First()).WaitAsync(Guard);
        await delivery.WaitAsync(Guard);

        Assert.Equal(2, world.Store.CurrentReads);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// An execution that has lost the run still stores the answer it holds, and the one that has the run by now waits for
    /// that answer in the same process.
    /// </summary>
    [Fact]
    public async Task AnAnswerStoredByAnExecutionThatHasLostTheRun_EndsTheWaitOfItsSuccessorAtOnce()
    {
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "ask", world.SendAsync, timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();
        var first = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 1);

        // The answer is here, its checkpoint fails, and what is offered without the lease has to wait.
        var held = world.Store.HoldNextWriteWithoutLease();
        world.Store.RefuseNextFencedWrite = true;
        await world.Publisher.SetResponse(Answer("42"), world.Requests.First()).WaitAsync(Guard);
        await held.Reached.WaitAsync(Guard);

        // Another delivery takes the run over.
        var lease = await world.Store.Ledgers.ObserveLeaseAsync(FlowId);
        await world.Store.Ledgers.ReleaseLeaseAsync(FlowId, lease!.LeaseId!);
        var second = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "ask", times: 2);
        held.Release();

        await EndsWithoutTheClockAsync(world, second);
        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => first.WaitAsync(Guard)));
        Assert.Equal(["42"], world.Seen);
        Assert.Single(world.Requests);
    }

    /// <summary>The wait of <paramref name="delivery"/> ends, and nobody has moved the clock for it.</summary>
    private static async Task EndsWithoutTheClockAsync(World world, Task delivery)
    {
        var now = world.Clock.GetUtcNow();
        Assert.True(await Task.WhenAny(delivery, Task.Delay(Guard)) == delivery, "the run waits for its next look at the ledger, a minute away at the least");
        Assert.Equal(now, world.Clock.GetUtcNow());
        await delivery;
    }

    // ---------------------------------------------------------------------------------------------
    // A forged count of executions that led nowhere.

    /// <summary>A new run has no such count. Taken over, it would switch off the limit for a run that gets no further.</summary>
    [Theory]
    [InlineData(int.MinValue)]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(int.MaxValue)]
    public async Task AStartJobThatClaimsExecutionsWithoutProgress_IsRefused(int claimed)
    {
        var runs = 0;
        await using var world = new World((_, _) =>
        {
            runs++;
            return Task.CompletedTask;
        });
        var carried = NewLedger();
        carried.AttemptsWithoutProgress = claimed;

        var refusal = await Record.ExceptionAsync(() => world.Executor.CreateAndExecuteAsync(FlowId, FlowStateJson.Serialize(carried)).WaitAsync(Guard));

        Assert.Equal(0, runs);
        Assert.Contains(FlowId, Assert.IsType<InvalidOperationException>(refusal).Message, StringComparison.Ordinal);
        Assert.Null(await world.Store.Ledgers.LoadAsync(FlowId));
    }

    /// <summary>
    /// A ledger can hold such a count all the same: somebody has edited it, or an earlier build has accepted it. No
    /// number that the engine never writes gives a run a fresh message, nor does one more execution bring it back into range.
    /// </summary>
    [Theory]
    [InlineData(int.MinValue)]
    [InlineData(-3)]
    [InlineData(-1)]
    [InlineData(int.MaxValue)]
    public async Task ACountOutOfRange_GivesARunNoFreshMessage(int stored)
    {
        await using var world = new World((_, _) => throw new IOException("the attempt fails"));
        await world.CreateAsync(ledger => ledger.AttemptsWithoutProgress = stored);
        Assert.False(DurableFlowExecutor.MayHaveFreshMessage(await world.LedgerAsync()));

        for (var execution = 0; execution < 3; execution++)
        {
            Assert.IsType<IOException>(await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard)));
            Assert.False(DurableFlowExecutor.MayHaveFreshMessage(await world.LedgerAsync()), $"after execution {execution + 1}");
        }
    }

    // ---------------------------------------------------------------------------------------------
    // The trigger fails, and the wait has an outcome.

    /// <summary>
    /// The remote system does the work within the call and publishes its answer, and then the reply to the call is lost.
    /// The answer is here, so the request is not sent again. The predicate may still be busy with it when the call fails.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAnswerThatIsHere_CompletesTheStep_AlthoughItsTriggerFails(bool stillBeingJudged)
    {
        var lost = new TaskCanceledException("The request was canceled due to the configured HttpClient.Timeout of 100 seconds elapsing.");
        var judging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var triggerFails = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? publishing = null;
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "charge",
            async id =>
            {
                world.Requests.Enqueue(id);
                publishing = world.Publisher.SetResponse(Answer("charged"), id);
                await (stillBeingJudged ? judging.Task : publishing);
                triggerFails.SetResult();
                throw lost;
            },
            until: async _ =>
            {
                judging.TrySetResult();
                if (stillBeingJudged)
                {
                    await triggerFails.Task;
                    await Task.Yield();
                }

                return true;
            },
            timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();

        var ended = await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard));

        Assert.True(ended is null, $"the answer was thrown away, and the request goes out again: {ended?.GetType().Name}");
        await publishing!.WaitAsync(Guard);
        Assert.Equal(["charged"], world.Seen);
        Assert.Single(world.Requests);
        var step = (await world.LedgerAsync()).Steps!["charge"];
        Assert.Equal((true, false), (step.Completed, step.Faulted));
        Assert.Equal(1, world.Observer.Count("completed", "charge"));
        Assert.Contains(world.Log.Entries, entry => ReferenceEquals(entry.Exception, lost) && entry.Message.Contains("'charge'", StringComparison.Ordinal));
        Assert.Empty(await world.Registrations.GetAllAsync(world.Requests.First()));
    }

    /// <summary>The same, and the store refuses the answer under the lease: it is stored without, and the next delivery finds it.</summary>
    [Fact]
    public async Task AnAnswerThatIsHereWhenItsTriggerFails_IsKept_WhenTheLeaseIsLostOverIt()
    {
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "charge",
            async id =>
            {
                world.Requests.Enqueue(id);
                await world.Publisher.SetResponse(Answer("charged"), id);
                world.Store.RefuseNextFencedWrite = true;
                throw new HttpRequestException("connection reset");
            },
            timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard)));
        await world.DeliverAsync().WaitAsync(Guard);

        Assert.Equal(["charged"], world.Seen);
        Assert.Single(world.Requests);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// The answer comes while the failure of its trigger is being stored, and the store refuses the write after that. The step
    /// has failed by then, but only by this execution's own record, and flow code has not heard of it. So the answer is stored
    /// without the lease here, too, and one that is too large ends the run. Nothing is asked a second time.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAnswerThatComesWhileTheFailureOfItsTriggerIsStored_IsKept_WhenTheLeaseIsLostOverIt(bool isTooLarge)
    {
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "charge",
            id =>
            {
                world.Requests.Enqueue(id);
                throw new HttpRequestException("connection reset");
            },
            timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();
        var held = world.Store.HoldNextFault();

        var delivery = world.DeliverAsync();
        await held.Reached.WaitAsync(Guard);
        world.Store.RefuseNextFencedWrite = true;
        var id = world.Requests.First();
        await (isTooLarge
            ? world.Publisher.SetException(OversizedResponse.Mark(new InvalidDataException("the response is too large")), id)
            : world.Publisher.SetResponse(Answer("charged"), id)).WaitAsync(Guard);
        held.Release();
        await Record.ExceptionAsync(() => delivery.WaitAsync(Guard));
        Assert.False(world.Store.RefuseNextFencedWrite, "the store was not asked to take the answer");
        var step = (await world.LedgerAsync()).Steps!["charge"];
        await world.DeliverAsync().WaitAsync(Guard);

        Assert.Single(world.Requests);
        var ledger = await world.LedgerAsync();
        if (isTooLarge)
        {
            Assert.Empty(world.Seen);
            Assert.Equal(FlowRunStatus.Failed, ledger.Status);
            Assert.Contains("the response is too large", ledger.LastMessage, StringComparison.Ordinal);
            return;
        }

        Assert.Equal(["charged"], world.Seen);
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.Equal((true, false, null), (step.Completed, step.Faulted, step.Message));
    }

    /// <summary>
    /// A message that is too large may have been a report of progress, and the answer is yet to come. This process cannot tell
    /// the ledger: a newer build has the run by now, and has written what this one cannot read. So it leaves the registration
    /// of that one alone, which catches the answer while no process waits.
    /// </summary>
    [Fact]
    public async Task AResponseThatIsTooLarge_AndCannotBeRecorded_LeavesTheRegistrationOfWhoeverHasTheRun()
    {
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "charge", world.SendAsync, timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();
        var delivery = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "charge", times: 1);
        var id = world.Requests.First();
        Assert.True(await FlowStateConcurrency.MutateAsync(world.Store.Ledgers, FlowId, TimeSpan.FromDays(60), world.Clock, static ledger =>
        {
            ledger.Attempts++;
            return true;
        }));
        var ours = Assert.Single(await world.Registrations.GetAllAsync(id));
        var theirs = new RecoveryState
        {
            RegistrationId = Guid.NewGuid(),
            CorrelationId = id,
            PayloadTypeFullName = ours.PayloadTypeFullName,
            ResumeCallback = ours.ResumeCallback,
            FailureCallback = ours.FailureCallback
        };
        await world.Registrations.SaveAsync(id, theirs, TimeSpan.FromDays(7));

        world.Store.IsOfANewerBuild = true;
        await world.Publisher.SetException(OversizedResponse.Mark(new InvalidDataException("the response is too large")), id).WaitAsync(Guard);
        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => delivery.WaitAsync(Guard)));
        world.Store.IsOfANewerBuild = false;

        Assert.Equal([theirs.RegistrationId], (await world.Registrations.GetAllAsync(id)).Select(static registration => registration.RegistrationId));
        await world.Publisher.SetResponse(Answer("charged"), id).WaitAsync(Guard);
        await world.DeliverAsync().WaitAsync(Guard);
        Assert.Equal(["charged"], world.Seen);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// The remote system refuses, publishes why, and answers the call with an error. Flow code decides by the refusal,
    /// which nobody would publish again, and the log has the error of the call.
    /// </summary>
    [Fact]
    public async Task ARefusalThatIsHere_IsTheStepsFailure_AlthoughItsTriggerFailsToo()
    {
        var error = new HttpRequestException("Response status code does not indicate success: 500.");
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("charge", async id =>
                {
                    world.Requests.Enqueue(id);
                    await world.Publisher.SetException(new InvalidOperationException("card declined"), id);
                    throw error;
                }, timeout: TimeSpan.FromDays(7));
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                world.Seen.Enqueue(ex.Message);
            }
        });
        await world.CreateAsync();

        await world.DeliverAsync().WaitAsync(Guard);

        Assert.Equal(["card declined"], world.Seen);
        var step = (await world.LedgerAsync()).Steps!["charge"];
        Assert.Equal((true, "card declined"), (step.Faulted, step.Message));
        Assert.Contains(world.Log.Entries, entry => ReferenceEquals(entry.Exception, error) && entry.Message.Contains("'charge'", StringComparison.Ordinal));
    }

    /// <summary>
    /// Nothing has come of the request, or the trigger has decided the run: then the trigger's own exception counts, the
    /// next execution asks again, and no registration is left behind for the id that was given up.
    /// </summary>
    [Theory]
    [InlineData("nothing is here")]
    [InlineData("the wait has timed out")]
    [InlineData("the trigger decides the run")]
    public async Task ATriggersOwnFailure_StaysTheStepsFailure(string when)
    {
        Exception failure = when == "the trigger decides the run"
            ? new DurableFlowFailedException("no such customer")
            : new HttpRequestException("connection refused");
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>("charge", async id =>
        {
            world.Requests.Enqueue(id);
            if (when == "the wait has timed out")
                world.Clock.Advance(TimeSpan.FromMinutes(6));
            else if (when == "the trigger decides the run")
                await world.Publisher.SetResponse(Answer("charged"), id);
            throw failure;
        }, timeout: TimeSpan.FromMinutes(5)));
        await world.CreateAsync();

        var ended = await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard));

        var ledger = await world.LedgerAsync();
        Assert.Empty(await world.Registrations.GetAllAsync(world.Requests.First()));
        if (when == "the trigger decides the run")
        {
            Assert.Null(ended);
            Assert.Equal((FlowRunStatus.Failed, "no such customer"), (ledger.Status, ledger.LastMessage));
            return;
        }

        Assert.Same(failure, ended);
        Assert.Equal((true, "connection refused"), (ledger.Steps!["charge"].Faulted, ledger.Steps["charge"].Message));
        _ = await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard));
        Assert.Equal(2, world.Requests.Distinct().Count());
    }

    /// <summary>
    /// A step behind the request fails, and the answer is here. The step goes on with that, and the trigger does not run again, so
    /// what failed in it stays undone. The log names it, also when a step of the predicate has run since.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WhatATriggerLeavesUndone_IsNamed_WhenTheAnswerIsHere(bool thePredicateHasAStep)
    {
        var (audits, judging) = (0, Signal());
        Task? publishing = null;
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                world.Requests.Enqueue(id);
                await flow.StepAsync("audit", async () =>
                {
                    audits++;
                    publishing = Task.Run(() => world.Publisher.SetResponse(Answer("built"), id));
                    await judging.Task;
                    throw new InvalidOperationException("deadlock victim");
                });
            },
            until: async _ =>
            {
                judging.SetResult();
                if (thePredicateHasAStep)
                    await flow.StepAsync("announce", () => Task.CompletedTask);
                return true;
            },
            timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();

        await world.DeliverAsync().WaitAsync(Guard);
        await publishing!.WaitAsync(Guard);

        Assert.Equal(["built"], world.Seen);
        Assert.Equal((1, 1), (world.Requests.Count, audits));
        Assert.False((await world.LedgerAsync()).Steps!["audit"].Completed);
        var warning = Assert.Single(world.Log.Entries, static entry => entry.Exception is InvalidOperationException { Message: "deadlock victim" });
        Assert.Contains("'build'", warning.Message, StringComparison.Ordinal);
        Assert.Contains("'audit'", warning.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The remote system answers the call with an error, and what it publishes arrives a moment later, while the failure of the
    /// trigger is being stored. The execution is alive, so flow code hears a refusal and can undo its work: recovery would end
    /// the run without that. And an answer completes the step.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WhatArrivesWhileTheFailureOfATriggerIsStored_ReachesTheFlow(bool refusal)
    {
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>("charge", id =>
                {
                    world.Requests.Enqueue(id);
                    throw new HttpRequestException("Response status code does not indicate success: 500.");
                }, timeout: TimeSpan.FromDays(7))).Message!);
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                world.Seen.Enqueue($"undone after: {ex.Message}");
            }
        });
        await world.CreateAsync();
        var held = world.Store.HoldNextFault();

        var delivery = world.DeliverAsync();
        await held.Reached.WaitAsync(Guard);
        var id = world.Requests.First();
        await (refusal
            ? world.Publisher.SetException(new InvalidOperationException("card declined"), id)
            : world.Publisher.SetResponse(Answer("charged"), id)).WaitAsync(Guard);
        held.Release();
        await Record.ExceptionAsync(() => delivery.WaitAsync(Guard));

        Assert.Equal([refusal ? "undone after: card declined" : "charged"], world.Seen);
        Assert.Single(world.Requests);
        var ledger = await world.LedgerAsync();
        Assert.Equal((FlowRunStatus.Succeeded, !refusal, refusal), (ledger.Status, ledger.Steps!["charge"].Completed, ledger.Steps["charge"].Faulted));
        Assert.Equal(refusal ? "card declined" : null, ledger.Steps["charge"].Message);
        Assert.Empty(await world.Registrations.GetAllAsync(id));
    }

    /// <summary>
    /// The same while the end of the wait has to wait for a predicate that is still busy with a message. A refusal that comes
    /// now may be too late, but it does not end the run past the flow.
    /// </summary>
    [Fact]
    public async Task ARefusalThatComesWhileAPredicateIsBusy_DoesNotEndTheRunPastTheFlow()
    {
        var (judging, mayGoOn) = (Signal(), Signal());
        Task? progress = null;
        await using var world = new World(async (flow, world) =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>(
                    "charge",
                    async id =>
                    {
                        progress = Task.Run(() => world.Publisher.SetResponse(Progress("accepted"), id));
                        await judging.Task;
                        world.Requests.Enqueue(id);
                        throw new HttpRequestException("Response status code does not indicate success: 500.");
                    },
                    until: async message =>
                    {
                        judging.TrySetResult();
                        await mayGoOn.Task;
                        return message.Status != OperationStatus.Running;
                    },
                    timeout: TimeSpan.FromDays(7));
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                world.Seen.Enqueue("undone");
            }
        });
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        try
        {
            await Eventually(() => !world.Requests.IsEmpty);
            await UntilAsync(
                async () => (await world.LedgerAsync()).Steps!["charge"].Faulted,
                "nobody listens any more, and by the ledger the step is still waiting");
            var refusing = Task.Run(() => world.Publisher.SetException(new InvalidOperationException("card declined"), world.Requests.First()));
            await Task.WhenAny(refusing, Task.Delay(200)); // it may have to queue up behind the message that is being judged
            mayGoOn.SetResult();
            await refusing.WaitAsync(Guard);
        }
        finally
        {
            mayGoOn.TrySetResult();
        }

        await Record.ExceptionAsync(() => delivery.WaitAsync(Guard));
        await progress!.WaitAsync(Guard);
        Assert.Equal(["undone"], world.Seen);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>
    /// The store does not take the failure of the trigger under the lease, and takes it without. The step has failed on its id
    /// then, and starts again with another. What is registered for the old one would be reported as a stuck flow for weeks.
    /// </summary>
    [Fact]
    public async Task AFailureThatIsStoredWithoutTheLease_LeavesNoRegistrationBehind()
    {
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>("charge", id =>
        {
            world.Requests.Enqueue(id);
            if (world.Requests.Count > 1)
                return Task.CompletedTask;

            world.Store.RefuseNextFencedWrite = true;
            throw new HttpRequestException("connection refused");
        }, timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();

        Assert.NotNull(await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard)));

        var step = (await world.LedgerAsync()).Steps!["charge"];
        Assert.Equal((true, world.Requests.First()), (step.Faulted, step.PendingCorrelationId));
        Assert.Empty(await world.Registrations.GetAllAsync(world.Requests.First()));

        var second = world.DeliverAsync();
        await world.Observer.HasSeenAsync("waiting", "charge", times: 1);
        Assert.Equal(2, world.Requests.Distinct().Count());
        Assert.Single(await world.Registrations.GetAllAsync(world.Requests.Last()));
        await world.Publisher.SetResponse(Answer("charged"), world.Requests.Last()).WaitAsync(Guard);
        await second.WaitAsync(Guard);
    }

    // ---------------------------------------------------------------------------------------------
    // A step of the trigger beside a step of the predicate.

    /// <summary>
    /// A quick remote system answers while the trigger is still writing its audit record, or the trigger comes to that
    /// record while the predicate is announcing something. The two are no mistake of the flow: each step runs once, one
    /// after the other, and there is a single request.
    /// </summary>
    [Theory]
    [InlineData("the trigger is in its step when the answer comes", false)]
    [InlineData("the trigger is in its step when the answer comes", true)]
    [InlineData("the trigger is in a timer when the answer comes", false)]
    [InlineData("the predicate is in its step when the trigger comes to its own", false)]
    [InlineData("the predicate is in its step when the trigger comes to its own", true)]
    [InlineData("the predicate is in its step when the trigger comes to a timer", false)]
    [InlineData("one after the other", false)]
    public async Task StepsInATriggerAndInItsPredicate_TakeTurns(string order, bool typed)
    {
        var predicateFirst = order.StartsWith("the predicate", StringComparison.Ordinal);
        var triggerFirst = order.StartsWith("the trigger", StringComparison.Ordinal);
        var timer = order.EndsWith("timer", StringComparison.Ordinal) || order.Contains("a timer when", StringComparison.Ordinal);
        var (auditing, auditMayEnd, announcing, announceMayEnd) = (Signal(), Signal(), Signal(), Signal());
        var (audited, announced, together, most) = (0, 0, 0, 0);

        async Task RunAsync(Action count, TaskCompletionSource runs, Task mayEnd)
        {
            most = Math.Max(most, Interlocked.Increment(ref together));
            count();
            runs.TrySetResult();
            await mayEnd;
            Interlocked.Decrement(ref together);
        }

        Task StepAsync(IDurableFlowContext flow, string name, Func<Task> body)
            => typed
                ? flow.StepAsync(name, async () =>
                {
                    await body();
                    return 1;
                })
                : flow.StepAsync(name, body);

        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                world.Requests.Enqueue(id);
                if (predicateFirst)
                    await announcing.Task;
                if (timer)
                {
                    auditing.TrySetResult();
                    await flow.DelayAsync("audit", TimeSpan.FromSeconds(5));
                }
                else
                {
                    await StepAsync(flow, "audit", () => RunAsync(() => audited++, auditing, triggerFirst ? auditMayEnd.Task : Task.CompletedTask));
                }
            },
            until: async message =>
            {
                await StepAsync(flow, "announce", () => RunAsync(() => announced++, announcing, predicateFirst ? announceMayEnd.Task : Task.CompletedTask));
                return message.Status != OperationStatus.Running;
            },
            timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        if (triggerFirst)
            await auditing.Task.WaitAsync(Guard);
        if (timer && triggerFirst)
            await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromSeconds(5));
        await Eventually(() => !world.Requests.IsEmpty);
        if (order == "one after the other")
            await world.Observer.HasSeenAsync("waiting", "build", times: 1);
        var publishing = Task.Run(() => world.Publisher.SetResponse(Answer("built"), world.Requests.First()));

        // Time for the later step to come up against the other one. It cannot get past it.
        if (order != "one after the other")
        {
            if (predicateFirst)
                await announcing.Task.WaitAsync(Guard);
            await Task.WhenAny(publishing, delivery, Task.Delay(200));
        }

        auditMayEnd.TrySetResult();
        announceMayEnd.TrySetResult();
        var ended = await Record.ExceptionAsync(() => world.DriveAsync(delivery));
        await Record.ExceptionAsync(() => publishing.WaitAsync(Guard));

        Assert.True(ended is null, $"the step has failed, and its request goes out again: {ended?.Message}");
        Assert.Single(world.Requests);
        Assert.Equal((timer ? 0 : 1, 1, 1), (audited, announced, most));
        var steps = (await world.LedgerAsync()).Steps!;
        Assert.All(new[] { "build", "audit", "announce" }, name => Assert.True(steps[name].Completed, name));
    }

    /// <summary>
    /// What a step in a predicate waits for is the trigger's step, not the trigger: that one may be waiting for the
    /// predicate, as here, where it goes on once its message has been judged.
    /// </summary>
    [Fact]
    public async Task ATriggerThatWaitsForItsPredicate_DoesNotHoldItUp()
    {
        var ran = new ConcurrentQueue<string>();
        Task Note(string step)
        {
            ran.Enqueue(step);
            return Task.CompletedTask;
        }

        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                await flow.StepAsync("before", () => Note("before"));
                world.Requests.Enqueue(id);
                await world.Publisher.SetResponse(Progress("accepted"), id);
                await flow.StepAsync("after", () => Note("after"));
                await world.Publisher.SetResponse(Answer("built"), id);
            },
            until: async message =>
            {
                await flow.StepAsync($"announce-{message.Message}", () => Note(message.Message!));
                return message.Status != OperationStatus.Running;
            },
            timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();

        await world.DeliverAsync().WaitAsync(Guard);

        Assert.Equal(["before", "accepted", "after", "built"], ran);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// The trigger's step waits for the one of the predicate, and its caller gives it up. The trigger fails then, and
    /// the answer the predicate was busy with counts all the same.
    /// </summary>
    [Fact]
    public async Task AStepThatWaitsForTheOneOfThePredicate_EndsWithItsToken()
    {
        var (announcing, announceMayEnd, givenUp) = (Signal(), Signal(), Signal());
        var audited = false;
        using var limit = new CancellationTokenSource();
        await using var world = new World(async (flow, world) => world.Seen.Enqueue((await flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                world.Requests.Enqueue(id);
                await announcing.Task;
                try
                {
                    await flow.StepAsync("audit", () =>
                    {
                        audited = true;
                        return Task.CompletedTask;
                    }, limit.Token);
                }
                catch (OperationCanceledException)
                {
                    givenUp.SetResult();
                    throw;
                }
            },
            until: async _ =>
            {
                await flow.StepAsync("announce", async () =>
                {
                    announcing.SetResult();
                    await announceMayEnd.Task;
                });
                return true;
            },
            timeout: TimeSpan.FromDays(7))).Message!));
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        await Eventually(() => !world.Requests.IsEmpty);
        var publishing = Task.Run(() => world.Publisher.SetResponse(Answer("built"), world.Requests.First()));
        await announcing.Task.WaitAsync(Guard);
        await limit.CancelAsync();
        await givenUp.Task.WaitAsync(Guard);
        announceMayEnd.SetResult();
        await delivery.WaitAsync(Guard);
        await publishing.WaitAsync(Guard);

        Assert.False(audited);
        Assert.Equal(["built"], world.Seen);
        Assert.Single(world.Requests);
    }

    /// <summary>
    /// The flow returns without the step, whose trigger hangs in a step of its own. The predicate's step, which waits for
    /// that one, lets go at once and does not run.
    /// </summary>
    [Fact]
    public async Task AFlowThatEnds_LetsAWaitingStepOfThePredicateGo()
    {
        var (auditing, auditMayEnd, judging, enough) = (Signal(), Signal(), Signal(), Signal());
        var announced = false;
        await using var world = new World(async (flow, world) =>
        {
            var asked = flow.AwaitStepAsync<OperationResult>(
                "build",
                async id =>
                {
                    world.Requests.Enqueue(id);
                    await flow.StepAsync("audit", async () =>
                    {
                        auditing.SetResult();
                        await auditMayEnd.Task;
                    });
                },
                until: async _ =>
                {
                    judging.SetResult();
                    await flow.StepAsync("announce", () =>
                    {
                        announced = true;
                        return Task.CompletedTask;
                    });
                    return true;
                },
                timeout: TimeSpan.FromDays(7));
            await Task.WhenAny(asked, enough.Task);
        });
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        await auditing.Task.WaitAsync(Guard);
        var publishing = Task.Run(() => world.Publisher.SetResponse(Answer("built"), world.Requests.First()));
        await judging.Task.WaitAsync(Guard);
        enough.SetResult();

        await publishing.WaitAsync(Guard);
        Assert.False(delivery.IsCompleted, "the trigger was not waited for");
        auditMayEnd.SetResult();
        await delivery.WaitAsync(Guard);
        Assert.False(announced);
    }

    /// <summary>
    /// The body of the trigger's step waits for the predicate, whose own step waits for that body: neither can go on. That
    /// ends after some minutes with a refusal that names both steps, not only at the deadline of the awaited step.
    /// </summary>
    [Fact]
    public async Task StepsThatWaitForEachOther_AreRefusedAfterAWhile()
    {
        var (auditing, judged) = (Signal(), Signal());
        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                world.Requests.Enqueue(id);
                await flow.StepAsync("audit", async () =>
                {
                    auditing.SetResult();
                    await judged.Task;
                });
            },
            until: async _ =>
            {
                try
                {
                    await flow.StepAsync("announce", () => Task.CompletedTask);
                    return true;
                }
                finally
                {
                    judged.SetResult();
                }
            },
            timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        await auditing.Task.WaitAsync(Guard);
        var publishing = Task.Run(() => world.Publisher.SetResponse(Answer("built"), world.Requests.First()));
        await WaitForArmedTimerAsync(world.Clock, TimeSpan.FromMinutes(5));
        world.Clock.Advance(TimeSpan.FromMinutes(5));

        var refusal = Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => delivery.WaitAsync(Guard)));
        await publishing.WaitAsync(Guard);
        Assert.Contains("'announce'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("'audit'", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A step returns without the one it has started inside it, and that is still at work. The step on the other side waits
    /// for it to end, and is refused after some minutes: it does not ask again and again after the one that has returned.
    /// </summary>
    [Theory]
    [InlineData("trigger", true)]
    [InlineData("trigger", false)]
    [InlineData("predicate", true)]
    [InlineData("predicate", false)]
    public async Task WhatAStepHasLeftRunning_HoldsUpTheOtherSide_UntilItEndsOrTheLimit(string side, bool ends)
    {
        var (left, leftMayEnd, triggerMayEnd) = (Signal(), Signal(), Signal());
        var ran = new ConcurrentQueue<string>();
        Exception? refusal = null;

        async Task LeaveOneRunningAsync(IDurableFlowContext flow)
        {
            await flow.StepAsync("outer", () =>
            {
                _ = flow.StepAsync("inner", async () =>
                {
                    await leftMayEnd.Task;
                    ran.Enqueue("inner");
                });
                return Task.CompletedTask;
            });
            left.SetResult();
        }

        async Task AuditAsync(IDurableFlowContext flow)
        {
            try
            {
                await flow.StepAsync("audit", () =>
                {
                    ran.Enqueue("audit");
                    return Task.CompletedTask;
                });
            }
            catch (Exception ex)
            {
                refusal = ex;
                throw;
            }
        }

        await using var world = new World((flow, world) => flow.AwaitStepAsync<OperationResult>(
            "build",
            async id =>
            {
                world.Requests.Enqueue(id);
                if (side == "trigger")
                {
                    await LeaveOneRunningAsync(flow);
                }
                else
                {
                    await left.Task;
                    await AuditAsync(flow);
                }

                await triggerMayEnd.Task;
            },
            until: async message =>
            {
                if (message.Status != OperationStatus.Running)
                    return true;

                await (side == "trigger" ? AuditAsync(flow) : LeaveOneRunningAsync(flow));
                return false;
            },
            timeout: TimeSpan.FromDays(7)));
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        try
        {
            if (side == "trigger")
                await left.Task.WaitAsync(Guard);
            await Eventually(() => !world.Requests.IsEmpty);
            var progress = Task.Run(() => world.Publisher.SetResponse(Progress("accepted"), world.Requests.First()));
            await UntilAsync(
                () => Task.FromResult(world.Clock.TimersDueAt(world.Clock.GetUtcNow() + DurableFlowContext.StepAheadLimit) > 0),
                "the step on the other side does not wait: no timer limits it");
            Assert.Empty(ran);

            if (ends)
                leftMayEnd.SetResult();
            else
                world.Clock.Advance(DurableFlowContext.StepAheadLimit);
            await Eventually(() => ends ? ran.Count == 2 : Volatile.Read(ref refusal) is not null);
            triggerMayEnd.SetResult();
            await progress.WaitAsync(Guard);
        }
        finally
        {
            leftMayEnd.TrySetResult();
            triggerMayEnd.TrySetResult();
        }

        if (ends)
        {
            await world.Publisher.SetResponse(Answer("built"), world.Requests.First()).WaitAsync(Guard);
            await delivery.WaitAsync(Guard);
            Assert.Equal(["inner", "audit"], ran);
            Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
        }
        else
        {
            Assert.Equal(refusal!.Message, (await Record.ExceptionAsync(() => delivery.WaitAsync(Guard)))?.Message);
            Assert.Contains("for step 'inner' to end", refusal.Message, StringComparison.Ordinal);
            Assert.Contains("the trigger of step 'build'", refusal.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("audit", ran);
        }

        Assert.Single(world.Requests);
    }

    /// <summary>Two steps at once on the same side are a mistake of the flow as ever, and refused at once.</summary>
    [Theory]
    [InlineData("trigger")]
    [InlineData("predicate")]
    public async Task TwoStepsAtOnceOnOneSide_AreRefused(string side)
    {
        var release = Signal();
        await using var world = new World((flow, world) =>
        {
            Task TwoAsync() => Task.WhenAll(flow.StepAsync("a", () => release.Task), flow.StepAsync("b", () => release.Task).ContinueWith(second =>
            {
                release.TrySetResult();
                return second;
            }, TaskScheduler.Default).Unwrap());

            return flow.AwaitStepAsync<OperationResult>(
                "build",
                async id =>
                {
                    world.Requests.Enqueue(id);
                    if (side == "trigger")
                        await TwoAsync();
                    else
                        await world.Publisher.SetResponse(Answer("built"), id);
                },
                until: async _ =>
                {
                    await TwoAsync();
                    return true;
                },
                timeout: TimeSpan.FromDays(7));
        });
        await world.CreateAsync();

        var refusal = Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => world.DeliverAsync().WaitAsync(Guard)));

        Assert.Contains("while another step of the same run was still executing", refusal.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // Results that come back as another type.

    public record Verdict(string Reason);

    public sealed record Declined(string Reason, int Code) : Verdict(Reason);

    [JsonPolymorphic]
    [JsonDerivedType(typeof(Circle), "circle")]
    public abstract record Shape;

    public sealed record Circle(double Radius) : Shape;

    /// <summary>
    /// The execution that runs a step's body goes on with the body's own object, every later one with what its JSON holds.
    /// Where that is an object of another type, a branch on the type goes the other way after a restart, so it is worth a
    /// warning, once, that names the step. No type that flow code cannot ask for is.
    /// </summary>
    [Theory]
    [InlineData("a derived type", true)]
    [InlineData("a string behind an object", true)]
    [InlineData("a list behind an object", true)]
    [InlineData("the declared type", false)]
    [InlineData("a polymorphic type", false)]
    [InlineData("an array behind a list interface", false)]
    [InlineData("a lazy sequence", false)]
    [InlineData("an anonymous type", false)]
    [InlineData("a value", false)]
    [InlineData("nothing", false)]
    public async Task AResultThatComesBackAsAnotherType_IsWarnedAbout(string what, bool warns)
    {
        await using var world = new World(async (flow, _) =>
        {
            switch (what)
            {
                case "a derived type":
                    Assert.IsType<Declined>(await flow.StepAsync<Verdict>("check", () => Task.FromResult<Verdict>(new Declined("no income", 51))));
                    break;
                case "a string behind an object":
                    await flow.StepAsync<object>("check", () => Task.FromResult<object>("declined"));
                    break;
                case "a list behind an object":
                    await flow.StepAsync<object>("check", () => Task.FromResult<object>(new List<int> { 1 }));
                    break;
                case "the declared type":
                    await flow.StepAsync("check", () => Task.FromResult(new Declined("no income", 51)));
                    break;
                case "a polymorphic type":
                    await flow.StepAsync<Shape>("check", () => Task.FromResult<Shape>(new Circle(2)));
                    break;
                case "an array behind a list interface":
                    await flow.StepAsync<IReadOnlyList<int>>("check", () => Task.FromResult<IReadOnlyList<int>>(new[] { 1, 2 }));
                    break;
                case "a lazy sequence":
                    await flow.StepAsync("check", () => Task.FromResult(Enumerable.Range(1, 3).Where(static n => n > 1)));
                    break;
                case "an anonymous type":
                    await flow.StepAsync<object>("check", () => Task.FromResult<object>(new { Reason = "no income" }));
                    break;
                case "a value":
                    await flow.StepAsync<int?>("check", () => Task.FromResult<int?>(7));
                    break;
                default:
                    await flow.StepAsync<Verdict?>("check", () => Task.FromResult<Verdict?>(null));
                    break;
            }
        });
        await world.CreateAsync();

        await world.DeliverAsync().WaitAsync(Guard);

        var warnings = world.Log.Messages.Where(static message => message.Contains("re-run", StringComparison.Ordinal)).ToArray();
        Assert.Equal(warns ? 1 : 0, warnings.Length);
        if (!warns)
            return;

        Assert.Contains("'check'", warnings[0], StringComparison.Ordinal);
        if (what == "a derived type")
        {
            Assert.Contains(typeof(Declined).FullName!, warnings[0], StringComparison.Ordinal);
            Assert.Contains(typeof(Verdict).FullName!, warnings[0], StringComparison.Ordinal);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // A flow that returns while its own step is at work.

    /// <summary>
    /// The flow has not awaited its step, swallows the host's stop and returns. The step's body is at work, so the delivery
    /// is only given back once it has ended and its result is stored. Otherwise the next process would do the same beside it.
    /// </summary>
    [Fact]
    public async Task AFlowThatSwallowsAHostStop_KeepsItsDeliveryUntilTheStepItLeftHasEnded()
    {
        var (working, mayEnd) = (Signal(), Signal());
        await using var world = new World(async (flow, world) =>
        {
            _ = flow.StepAsync("ship", async () =>
            {
                working.SetResult();
                await mayEnd.Task;
            });
            await working.Task;
            world.Host.StopApplication();
            Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => flow.ReportProgressAsync("shipping", world.Host.ApplicationStopping)));
        });
        await world.CreateAsync();

        var delivery = world.DeliverAsync();
        await working.Task.WaitAsync(Guard);
        await Task.WhenAny(delivery, Task.Delay(200));
        Assert.False(delivery.IsCompleted, "the delivery was given back while the step's body was still at work");
        mayEnd.SetResult();

        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => delivery.WaitAsync(Guard)));
        Assert.True((await world.LedgerAsync()).Steps!["ship"].Completed);
    }

    // ---------------------------------------------------------------------------------------------
    // Runs that are stored under an id which a new run may not have.

    /// <summary>With a mark for the writing direction, as text copied from Hebrew or Arabic has it. An older build accepts it.</summary>
    private const string OldId = "order-\u200e4711";

    /// <summary>A run under such an id is under way. Its child has ended, or runs, or has yet to be started: the run goes on with it.</summary>
    [Theory]
    [InlineData("has completed")]
    [InlineData("is running")]
    [InlineData("is yet to be started")]
    public async Task AStoredRunWithSuchAnId_GoesOnWithItsChild(string child)
    {
        Assert.NotNull(FlowStateConcurrency.FlowIdNotPortable(OldId));
        await using var world = new World(async (flow, world) =>
            world.Seen.Enqueue((await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("ship", new ParkInput(7))).Status.ToString()));
        var stored = State($"{OldId}:ship", parent: OldId, status: child == "has completed" ? FlowRunStatus.Succeeded : FlowRunStatus.Running);
        stored.ParentStepName = "ship";
        if (child == "is running")
            Assert.True(await world.Store.TryCreateAsync(stored.FlowId!, stored, TimeSpan.FromDays(60)));
        await world.CreateAsync(ledger =>
        {
            if (child == "has completed")
                ledger.Steps = new() { ["ship"] = new FlowStepState { Completed = true, ChildFlowId = stored.FlowId, ResultJson = FlowStateJson.SerializeSnapshot(stored) } };
            else if (child == "is running")
                ledger.Steps = new() { ["ship"] = new FlowStepState { ChildFlowId = stored.FlowId } };
        }, OldId);

        await world.DeliverAsync(OldId).WaitAsync(Guard);

        var ledger = await world.LedgerAsync(OldId);
        if (child != "has completed")
        {
            Assert.True(ledger.Status == FlowRunStatus.Running, $"the run has ended: {ledger.LastMessage}");
            var childId = ledger.Steps!["ship"].ChildFlowId!;
            Assert.Equal(child == "is running", childId == stored.FlowId);
            Assert.Equal((OldId, "ship"), ((await world.LedgerAsync(childId)).ParentFlowId, (await world.LedgerAsync(childId)).ParentStepName));
            Assert.True(await FlowStateConcurrency.MutateAsync(world.Store.Ledgers, childId, TimeSpan.FromDays(60), world.Clock, state =>
            {
                state.Status = FlowRunStatus.Succeeded;
                return true;
            }));
            await world.DeliverAsync(OldId).WaitAsync(Guard);
            ledger = await world.LedgerAsync(OldId);
        }

        Assert.True(ledger.Status == FlowRunStatus.Succeeded, $"the run has ended: {ledger.LastMessage}");
        Assert.Equal(["Succeeded"], world.Seen);
    }

    /// <summary>
    /// The start job of a run is its wake-up as well, and comes again when the process ends that held it. It brings the run on that
    /// is stored under such an id. A run that does not exist is not created under it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStartJobWithSuchAnId_BringsAStoredRunOn_AndCreatesNone(bool isStored)
    {
        await using var world = new World((_, world) =>
        {
            world.Seen.Enqueue("ran");
            return Task.CompletedTask;
        });
        if (isStored)
            await world.CreateAsync(flowId: OldId);
        var job = FlowStateJson.Serialize(NewLedger(OldId));

        var refused = await Record.ExceptionAsync(() => world.Executor.CreateAndExecuteAsync(OldId, job).WaitAsync(Guard));

        var ledger = await world.Store.Ledgers.LoadAsync(OldId);
        if (isStored)
        {
            Assert.True(refused is null, $"the run has lost its wake-up: {refused?.Message}");
            Assert.Equal(["ran"], world.Seen);
            Assert.Equal(FlowRunStatus.Succeeded, ledger?.Status);
        }
        else
        {
            Assert.IsType<ArgumentException>(refused);
            Assert.Empty(world.Seen);
            Assert.Null(ledger);
        }
    }

    /// <summary>
    /// Whoever started the run did so under a correlation id with such a mark, which came along with every wake-up since. No
    /// response is published for those, so the id is in nobody's way: the run does not lose its wake-up over it.
    /// </summary>
    [Fact]
    public async Task AWakeUpThatCarriesSuchACorrelationId_BringsTheRunOn()
    {
        await using var world = new World((_, world) =>
        {
            world.Seen.Enqueue($"ran under {AsyncResponseContext.CorrelationId ?? "no id"}");
            return Task.CompletedTask;
        });
        await world.CreateAsync();

        await world.Jobs.ExecuteAsync(new WorkerJobEnvelope
        {
            Call = CallbackExpressionConverter.ToReflectionCall<IDurableFlowExecutor>(static executor => executor.ExecuteAsync(FlowId)),
            CorrelationId = OldId
        }).WaitAsync(Guard);

        Assert.Equal(["ran under no id"], world.Seen);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync()).Status);
    }

    /// <summary>What an operator and recovery do to a stored run they do whatever its id holds.</summary>
    [Fact]
    public async Task AStoredRunWithSuchAnId_CanBeLookedAfter()
    {
        await using var world = new World((_, _) => Task.CompletedTask);
        await world.CreateAsync(ledger => ledger.Steps = Pending("ask"), OldId);

        Assert.True(await world.Flows.SuspendAsync(OldId));
        await world.Flows.ResumeAsync(OldId);
        Assert.Equal(FlowRunStatus.Running, (await world.Flows.GetStateAsync(OldId))?.Status);
        await world.Executor.RecoverAsync(OldId, Answer("42"), InFlight);
        Assert.True((await world.LedgerAsync(OldId)).Steps!["ask"].Completed);
        await world.Executor.FailAsync(OldId, new InvalidOperationException("the operator gives it up"));
        Assert.Equal(FlowRunStatus.Failed, (await world.LedgerAsync(OldId)).Status);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private const string InFlight = "cid-in-flight";

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static OperationResult Answer(string message) => new() { Status = OperationStatus.Completed, Message = message };

    private static OperationResult Progress(string message) => new() { Status = OperationStatus.Running, Message = message };

    /// <summary>A step whose request has gone out in an earlier execution.</summary>
    private static Dictionary<string, FlowStepState> Pending(string name) => new()
    {
        [name] = new FlowStepState
        {
            PendingCorrelationId = InFlight,
            PendingPayloadTypeFullName = typeof(OperationResult).FullName,
            AwaitDeadlineUtc = VirtualTimeProvider.DefaultStartTime.UtcDateTime.AddDays(7)
        }
    };

    private static FlowState NewLedger(string flowId = FlowId)
    {
        var ledger = State(flowId);
        ledger.FlowTypeName = typeof(ScriptedFlow).FullName;
        return ledger;
    }

    private static async Task Eventually(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (!condition())
            await Task.Delay(1, guard.Token);
    }

    private static async Task UntilAsync(Func<Task<bool>> condition, string otherwise)
    {
        var guard = Task.Delay(Guard);
        while (!await condition())
        {
            if (guard.IsCompleted)
                Assert.Fail(otherwise);
            await Task.Delay(1);
        }
    }

    /// <summary>What the flow under test does, given by its test.</summary>
    internal sealed class FlowScript(Func<IDurableFlowContext, Task> body)
    {
        public Task RunAsync(IDurableFlowContext flow) => body(flow);
    }

    internal sealed class ScriptedFlow(FlowScript script) : IDurableFlow<ParkInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ParkInput input) => script.RunAsync(flow);
    }

    /// <summary>The whole engine over the in-memory channel and store, with a broker that only remembers its jobs: the test delivers.</summary>
    private sealed class World : IAsyncDisposable
    {
        private readonly ServiceProvider _services;

        public World(Func<IDurableFlowContext, World, Task> flow)
        {
            Store = new ScriptedStore(new InMemoryFlowStateStore(Clock));
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton(Log.For<DurableFlowExecutor>());
            services.AddSingleton<TimeProvider>(Clock);
            services.AddSingleton<IHostApplicationLifetime>(Host);
            services.AddSingleton(new FlowScript(context => flow(context, this)));
            services.AddSingleton<IDurableFlowExecutionObserver>(Observer);
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options =>
                {
                    options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                    options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
                    options.ProgressPersistenceInterval = TimeSpan.Zero;
                })
                .WithDurableFlow<ScriptedFlow, ParkInput>();
            services.AddSingleton<IWorkerTransport>(new RecordingDelayedTransport());
            services.AddSingleton<IFlowStateStore>(Store);
            _services = services.BuildServiceProvider();
        }

        public VirtualTimeProvider Clock { get; } = new();

        public StoppingHost Host { get; } = new();

        public ScriptedStore Store { get; }

        public StepObserver Observer { get; } = new();

        public CollectingLogger Log { get; } = new();

        /// <summary>The correlation ids of the requests the flow has sent.</summary>
        public ConcurrentQueue<string> Requests { get; } = new();

        /// <summary>What the flow has got to see.</summary>
        public ConcurrentQueue<string> Seen { get; } = new();

        public IAsyncResponsePublisher Publisher => _services.GetRequiredService<IAsyncResponsePublisher>();

        public IDurableFlowExecutor Executor => _services.GetRequiredService<IDurableFlowExecutor>();

        public IRecoveryStateStore Registrations => _services.GetRequiredService<IRecoveryStateStore>();

        public IDurableFlows Flows => _services.GetRequiredService<IDurableFlows>();

        /// <summary>What every transport hands its jobs to.</summary>
        public WorkerJobExecutor Jobs => _services.GetRequiredService<WorkerJobExecutor>();

        public Task SendAsync(string correlationId)
        {
            Requests.Enqueue(correlationId);
            return Task.CompletedTask;
        }

        public async Task CreateAsync(Action<FlowState>? shape = null, string flowId = FlowId)
        {
            var ledger = NewLedger(flowId);
            shape?.Invoke(ledger);
            Assert.True(await Store.TryCreateAsync(flowId, ledger, TimeSpan.FromDays(60)));
        }

        /// <summary>The child flow of a step has ended, whether the step has started it already or not.</summary>
        public async Task EndChildAsync(string step)
        {
            var id = $"{FlowId}:{step}";
            var child = State(id, parent: FlowId, status: FlowRunStatus.Succeeded);
            child.ParentStepName = step;
            child.InputJson = AsyncResponseJson.Serialize(new ParkInput(1));
            await Store.TryDeleteAsync(id);
            Assert.True(await Store.TryCreateAsync(id, child, TimeSpan.FromDays(60)));
        }

        public Task DeliverAsync(string flowId = FlowId) => Task.Run(() => Executor.ExecuteAsync(flowId));

        /// <summary>
        /// Until <paramref name="delivery"/> has ended: answers the request of step "work" once that waits, unless told not to, and
        /// moves the clock from one short timer to the next. (The leases are renewed days apart, so a short timer is the flow's own.)
        /// </summary>
        public async Task DriveAsync(Task delivery, bool answers = true)
        {
            using var guard = new CancellationTokenSource(Guard);
            while (!delivery.IsCompleted)
            {
                if (Clock.NextTimerDueAt is { } due && due <= Clock.GetUtcNow() + TimeSpan.FromSeconds(10))
                    Clock.AdvanceTo(due);
                else if (answers && Observer.WaitsFor("work") is { } id)
                    await Publisher.SetResponse(Answer("done"), id);
                else
                    await Task.Delay(1, guard.Token);
            }

            await delivery;
        }

        public async Task<FlowState> LedgerAsync(string flowId = FlowId)
            => await Store.Ledgers.LoadAsync(flowId) ?? throw new InvalidOperationException($"The ledger of '{flowId}' is gone.");

        public async ValueTask DisposeAsync()
        {
            await _services.DisposeAsync();
            Host.Dispose();
        }
    }

    private sealed class StepObserver : IDurableFlowExecutionObserver
    {
        private readonly List<(string At, DurableFlowStepEvent Step)> _events = [];

        /// <summary>What happens at an event, after it has been noted.</summary>
        public Func<string, DurableFlowStepEvent, Task>? On { get; set; }

        public int Count(string at, string step)
        {
            lock (_events)
                return _events.Count(entry => entry.At == at && entry.Step.StepName == step);
        }

        /// <summary>The correlation id that awaited step <paramref name="step"/> was last seen waiting for, once.</summary>
        public string? WaitsFor(string step)
        {
            lock (_events)
            {
                var index = _events.FindLastIndex(entry => entry.At == "waiting" && entry.Step.StepName == step && entry.Step.Kind == DurableFlowStepKind.Awaited);
                if (index < 0 || index != _events.Count - 1)
                    return null;

                _events.Add(("answered", _events[index].Step));
                return _events[index].Step.CorrelationId;
            }
        }

        public Task HasSeenAsync(string at, string step, int times) => Eventually(() => Count(at, step) >= times);

        public ValueTask OnStepStartingAsync(DurableFlowStepEvent step) => NoteAsync("starting", step);

        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step) => NoteAsync("waiting", step);

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step) => NoteAsync("completed", step);

        private async ValueTask NoteAsync(string at, DurableFlowStepEvent step)
        {
            lock (_events)
                _events.Add((at, step));
            if (On is { } then)
                await then(at, step);
        }
    }

    /// <summary>The in-memory store, one write of which fails, or waits, when the test says so.</summary>
    private sealed class ScriptedStore(InMemoryFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private HeldWrite? _held;
        private HeldWrite? _heldFault;
        private int _currentReads;

        /// <summary>How often somebody has asked for the ledger as it is, as a wait's look does.</summary>
        public int CurrentReads => Volatile.Read(ref _currentReads);

        /// <summary>What is really stored.</summary>
        public InMemoryFlowStateStore Ledgers => inner;

        /// <summary>The store refuses the next write under a lease for good, and nothing is written. (A write that is held has got past this.)</summary>
        public volatile bool RefuseNextFencedWrite;

        /// <summary>Whether a newer build has written the ledger, so that this one cannot read it.</summary>
        public volatile bool IsOfANewerBuild;

        public HeldWrite HoldNextWriteWithoutLease() => _held = new HeldWrite();

        /// <summary>The next write under a lease that marks a step as failed has to wait.</summary>
        public HeldWrite HoldNextFault() => _heldFault = new HeldWrite();

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
            => IsOfANewerBuild ? Unreadable(flowId) : base.LoadAsync(flowId, cancellationToken);

        public override Task<FlowState?> LoadCurrentAsync(string flowId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _currentReads);
            return IsOfANewerBuild ? Unreadable(flowId) : base.LoadCurrentAsync(flowId, cancellationToken);
        }

        private static Task<FlowState?> Unreadable(string flowId)
            => Task.FromException<FlowState?>(new FlowStateUnreadableException(flowId, "a newer build has written it"));

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (leaseId is null && Interlocked.Exchange(ref _held, null) is { } held)
                await held.PassAsync().WaitAsync(cancellationToken);

            if (leaseId is not null && RefuseNextFencedWrite)
            {
                RefuseNextFencedWrite = false;
                throw new InvalidOperationException("the flow store refuses the write");
            }

            if (leaseId is not null && state.Steps?.Values.Any(static step => step.Faulted) is true && Interlocked.Exchange(ref _heldFault, null) is { } fault)
                await fault.PassAsync().WaitAsync(cancellationToken);

            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    private sealed class HeldWrite
    {
        private readonly TaskCompletionSource _reached = Signal();
        private readonly TaskCompletionSource _released = Signal();

        public Task Reached => _reached.Task;

        public void Release() => _released.SetResult();

        public Task PassAsync()
        {
            _reached.TrySetResult();
            return _released.Task;
        }
    }
}
