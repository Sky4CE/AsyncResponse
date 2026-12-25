using System.Collections.Concurrent;
using System.Reflection;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;
using FlowBodies = AsyncResponse.Tests.Round68HarnessTests.FlowBodies;
using RunInput = AsyncResponse.Tests.Round68HarnessTests.RunInput;
using ScriptedFlow = AsyncResponse.Tests.Round68HarnessTests.ScriptedFlow;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, the testing package: what it must not keep quiet about (a crash that never fired, a run
/// the worker holds), and where it was not deterministic (replies in a row, the scheduler's first look
/// at the clock, the stop of a test's own services).
/// </summary>
public sealed class Round69TestkitTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>The real-time guard of a harness whose wait is meant to time out.</summary>
    private static readonly TimeSpan ShortGuard = TimeSpan.FromMilliseconds(200);

    // ---------------------------------------------------------------------------------------------
    // A crash that never fired.

    /// <summary>
    /// The step is called "create-workspace", so this crash cannot fire and the run just succeeds. The
    /// test would be green without having tested any recovery.
    /// </summary>
    [Theory]
    [InlineData(true, null, "before step 'create-workspce'")]
    [InlineData(false, null, "after step 'create-workspce'")]
    [InlineData(true, "run-b", "before step 'create-workspce' of flow 'run-b'")]
    public async Task ACrashThatNeverFired_FailsTheDisposal_AndIsNamed(bool before, string? flowId, string named)
    {
        var harness = await StartAsync(OneStep());
        if (before)
            harness.CrashBeforeStep("create-workspce", flowId);
        else
            harness.CrashAfterStep("create-workspce", flowId);
        var run = await RunAsync(harness, "works");
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());

        var disposal = await Assert.ThrowsAsync<InvalidOperationException>(() => harness.DisposeAsync().AsTask());

        Assert.Contains(named, disposal.Message, StringComparison.Ordinal);
        Assert.Null(disposal.InnerException);

        // Everything is down all the same, and it is reported once.
        Assert.Throws<ObjectDisposedException>(() => harness.Engine.Services.GetService<IDurableFlows>());
        await harness.DisposeAsync();
    }

    /// <summary>
    /// An <c>await using</c> lets the disposal's exception replace the one the test is failing with. What
    /// the harness knows of that one, it hands on.
    /// </summary>
    [Fact]
    public async Task ACrashThatNeverFired_DoesNotHideTheWaitTheTestFailedOn()
    {
        var disposal = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var harness = await StartAsync(OneStep(), options => options.RealTimeGuard = ShortGuard);
            harness.CrashBeforeStep("create-workspace");
            await harness.Attach("no such run").WaitForFinishedAsync();
        });

        Assert.Contains("before step 'create-workspace'", disposal.Message, StringComparison.Ordinal);
        var wait = Assert.IsType<TimeoutException>(disposal.InnerException);
        Assert.Contains("no such run", wait.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACrashThatNeverFired_AndAServiceThatCannotStop_AreBothReported()
    {
        var harness = await StartAsync(OneStep(), options => options.ConfigureServices = services =>
            services.AddSingleton<IHostedService>(new OwnService { OnStop = _ => throw new NotSupportedException("this service cannot stop") }));
        harness.CrashAfterStep("create-workspce");

        var disposal = await Assert.ThrowsAsync<AggregateException>(() => harness.DisposeAsync().AsTask());

        Assert.Contains(disposal.InnerExceptions, error => error is InvalidOperationException && error.Message.Contains("after step 'create-workspce'", StringComparison.Ordinal));
        Assert.Contains(disposal.InnerExceptions, error => error is NotSupportedException);
    }

    // ---------------------------------------------------------------------------------------------
    // Which wait a reply is for.

    /// <summary>
    /// The wait of "first" is over, but its execution has not come round to saying so: it goes on when a
    /// thread is free for it, and here it is held until the test has replied again. That reply used to go
    /// to the correlation id of "first", where nobody listens any more, and the run never finished.
    /// </summary>
    [Theory]
    [InlineData("a reply")]
    [InlineData("a failure")]
    [InlineData("its timeout")]
    public async Task AReply_GoesToTheNextWait_BeforeTheFlowHasReportedTheEndOfTheLastOne(string endedBy)
    {
        var timeout = TimeSpan.FromMinutes(5);
        using var release = new ManualResetEventSlim();
        var held = new HeldEnd("first", release);
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["asks twice"] = async (flow, _) =>
                {
                    try
                    {
                        await flow.AwaitStepAsync<OperationResult>("first", _ => Task.CompletedTask, timeout: timeout);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        // A best-effort step.
                    }

                    await flow.AwaitStepAsync<OperationResult>("second", _ => Task.CompletedTask);
                }
            },
            options => options.FlowObservers.Add(held));
        try
        {
            var run = await RunAsync(harness, "asks twice");
            await run.WaitForAwaitingStepAsync("first");
            if (endedBy == "a reply")
                await run.ReplyAsync(Done());
            else if (endedBy == "a failure")
                await run.ReplyExceptionAsync(new InvalidOperationException("the remote system is down"));
            else
                await harness.AdvanceAsync(timeout);
            await held.Reached;

            var reply = run.ReplyAsync(Done());
            Assert.False(reply.IsCompleted, "the reply went to the wait that was already over");

            release.Set();
            await reply.WaitAsync(Guard);
            Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        }
        finally
        {
            release.Set();
        }
    }

    /// <summary>
    /// "second" is answered by its own trigger, so it is over before the harness hears that it waits. A
    /// reply made earlier, for whatever the flow waits on next, is for "third".
    /// </summary>
    [Fact]
    public async Task AReply_SkipsAStepThatItsOwnTriggerAnswers()
    {
        var loading = new Gate();
        await using var harness = await StartAsync(new FlowBodies
        {
            ["asks a fast system"] = async (flow, services) =>
            {
                await flow.StepAsync("load", () => loading.PassAsync());
                await flow.AwaitStepAsync<OperationResult>("second", id => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Done(), id));
                await flow.AwaitStepAsync<OperationResult>("third", _ => Task.CompletedTask);
            }
        });
        var run = await RunAsync(harness, "asks a fast system");
        await loading.Entered;

        var reply = run.ReplyAsync(Done());
        loading.Open();

        await reply.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    // ---------------------------------------------------------------------------------------------
    // The same moment, seen by the clock and by a restart: the flow has its answer, and has yet to go on.

    /// <summary>
    /// Counted as parked still, the flow did not keep the clock: it moved, and the timer the flow set next
    /// ended that much later than the test expects. (The harness counts a spent grace before it lets the
    /// clock go, so the order shows, and no real time is measured.)
    /// </summary>
    [Fact]
    public async Task TheClock_WaitsForAFlow_ThatHasItsAnswer()
    {
        using var release = new ManualResetEventSlim();
        var held = new HeldEnd("remote", release);
        await using var harness = await StartAsync(ParkedFlow(), options => options.FlowObservers.Add(held));
        try
        {
            var run = await RunAsync(harness, "waits");
            await run.WaitForAwaitingStepAsync("remote");
            var start = harness.Clock.GetUtcNow();
            await run.ReplyAsync(Done());
            await held.Reached;

            var advance = harness.AdvanceAsync(TimeSpan.FromMinutes(1));
            await WaitUntilAsync(
                () => harness.Clock.GetUtcNow() != start || harness.Engine.SettleBudgetLapses > 0,
                "the clock neither moved nor did the harness give up on the flow");
            Assert.True(harness.Engine.SettleBudgetLapses > 0, "the clock moved under a flow that has its answer");

            release.Set();
            await advance.WaitAsync(Guard);
            Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        }
        finally
        {
            release.Set();
        }
    }

    /// <summary>
    /// The restart took the flow for a parked one and went on: the answer was lost with the old
    /// incarnation, and nothing would ever finish the run.
    /// </summary>
    [Fact]
    public async Task ARestart_WaitsForAFlow_ThatHasItsAnswer()
    {
        using var release = new ManualResetEventSlim();
        var held = new HeldEnd("remote", release);
        await using var harness = await StartAsync(ParkedFlow(), options => options.FlowObservers.Add(held));
        try
        {
            var run = await RunAsync(harness, "waits");
            await run.WaitForAwaitingStepAsync("remote");
            await run.ReplyAsync(Done());
            await held.Reached;

            var restart = harness.Engine.SimulateRestartAsync();
            await LetTheHarnessLookAsync();
            Assert.False(restart.IsCompleted, "the restart did not wait for the flow");

            release.Set();
            await restart.WaitAsync(Guard);
            Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        }
        finally
        {
            release.Set();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // The stop of a test's own services, next to a parked flow.

    /// <summary>
    /// A stop ends early once nothing is left but flows only the test can wake. That is about the engine's
    /// own worker host. The test's services got the same token, already cancelled when their turn came.
    /// </summary>
    [Theory]
    [InlineData("a restart")]
    [InlineData("the disposal")]
    public async Task AParkedFlow_LeavesTheTestsOwnServices_TheirTimeToStop(string stoppedBy)
    {
        var calls = new ConcurrentQueue<string>();
        void Record(string call, CancellationToken token) => calls.Enqueue(token.IsCancellationRequested ? $"{call}, with no time left" : call);
        var cleaning = new Gate();
        var harness = await StartAsync(ParkedFlow(), options => options.ConfigureServices = services => services.AddSingleton<IHostedService>(new OwnService
        {
            OnStopping = token => Record("stopping", token),
            OnStop = async token =>
            {
                Record("stop", token);
                await cleaning.PassAsync();
            },
            OnStopped = token => Record("stopped", token)
        }));
        await using var _ = harness;
        var run = await RunAsync(harness, "waits");
        await run.WaitForAwaitingStepAsync("remote");

        var stop = stoppedBy == "a restart" ? harness.Engine.SimulateRestartAsync() : harness.DisposeAsync().AsTask();
        await cleaning.Entered;
        cleaning.Open();
        await stop.WaitAsync(Guard);

        Assert.Equal(["stopping", "stop", "stopped"], calls.Take(3));
    }

    /// <summary>
    /// The harness cuts the stop of its worker host short for the waits it knows of. A job that waits in
    /// another way, here on the injected clock, uses the host's time up, and the test's own services, which
    /// stop behind it, used to get what was left of it: nothing.
    /// </summary>
    [Fact]
    public async Task AJobThatUsesUpTheStop_LeavesTheTestsOwnServices_TheirTimeToStop()
    {
        var calls = new ConcurrentQueue<string>();
        void Record(string call, CancellationToken token) => calls.Enqueue(token.IsCancellationRequested ? $"{call}, with no time left" : call);
        var job = new JobOnTheClock();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = ShortGuard;
            options.AbandonLingeringExecutionsOnRestart = true;
            options.ConfigureServices = services => services
                .AddSingleton(job)
                .AddSingleton<IJobOnTheClock>(provider =>
                {
                    job.Clock = provider.GetRequiredService<TimeProvider>();
                    return job;
                })
                .AddSingleton<IHostedService>(new OwnService
                {
                    // The worker host's time runs by now, and is short. Whatever the services behind it are
                    // given must not run out on a slow machine before this one has looked at it.
                    OnStopping = _ => options.RealTimeGuard = Guard,
                    OnStop = token =>
                    {
                        Record("stop", token);
                        return Task.CompletedTask;
                    },
                    OnStopped = token => Record("stopped", token)
                });
        });
        await harness.Builder.EnqueueWorkerAsync<IJobOnTheClock>(target => target.RunAsync());
        await job.Waiting.WaitAsync(Guard);

        await harness.SimulateRestartAsync();

        Assert.Equal(["stop", "stopped"], calls.Take(2));
    }

    /// <summary>
    /// The same for a background service, whose <c>StopAsync</c> gives up on its body when the token does:
    /// the restart went on beside a body that was still cleaning up, and started the next one next to it.
    /// </summary>
    [Fact]
    public async Task ARestart_NextToAParkedFlow_WaitsForABackgroundServiceToCleanUp()
    {
        var log = new ConcurrentQueue<string>();
        var flushing = new Gate();
        var started = new SemaphoreSlim(0);
        await using var harness = await StartAsync(ParkedFlow(), options => options.ConfigureServices = services =>
            services.AddSingleton<IHostedService>(new OutboxService(log, started, flushing)));
        Assert.True(await started.WaitAsync(Guard));
        var run = await RunAsync(harness, "waits");
        await run.WaitForAwaitingStepAsync("remote");

        var restart = harness.Engine.SimulateRestartAsync();
        try
        {
            await flushing.Entered;
            await LetTheHarnessLookAsync();
            Assert.False(restart.IsCompleted, "the restart went on while the service was still cleaning up");
        }
        finally
        {
            flushing.Open();
        }

        await restart.WaitAsync(Guard);
        Assert.True(await started.WaitAsync(Guard));
        Assert.Equal(["started", "flushed", "started"], log);
    }

    /// <summary>
    /// The service sends an outstanding answer while it stops, after the worker host's own stop has ended
    /// on the parked flow. The flow runs on in the old incarnation, which is not a reason to refuse the
    /// restart: it comes to rest like any other job of a graceful stop.
    /// </summary>
    [Fact]
    public async Task ARestart_LetsAFlowFinish_ThatAServiceAnswersWhileItStops()
    {
        var booking = new Gate();
        FlowRunHandle? run = null;
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["books"] = async (flow, _) =>
                {
                    await flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
                    await flow.StepAsync("book", () => booking.PassAsync());
                }
            },
            options => options.ConfigureServices = services => services.AddSingleton<IHostedService>(new OwnService
            {
                OnStop = _ => Interlocked.Exchange(ref run, null)?.ReplyAsync(Done()) ?? Task.CompletedTask
            }));
        var booked = await RunAsync(harness, "books");
        await booked.WaitForAwaitingStepAsync("remote");
        run = booked;

        var restart = harness.Engine.SimulateRestartAsync();
        try
        {
            await booking.Entered;
            await LetTheHarnessLookAsync();
            Assert.False(restart.IsCompleted, $"the restart did not wait for the flow: {restart.Exception?.InnerException?.Message}");
        }
        finally
        {
            booking.Open();
        }

        await restart.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await booked.WaitForFinishedAsync());
    }

    /// <summary>
    /// A background service that ignores its stopping token outlives the stop. The next incarnation was
    /// started beside it without a word, although a step body in the same place refuses the restart.
    /// </summary>
    [Fact]
    public async Task ARestart_IsRefused_NextToABackgroundServiceThatDoesNotStop()
    {
        var flushing = new Gate();
        var started = new SemaphoreSlim(0);
        await using var harness = await StartAsync(OneStep(), options =>
        {
            options.RealTimeGuard = ShortGuard;
            options.ConfigureServices = services => services.AddSingleton<IHostedService>(new OutboxService(new ConcurrentQueue<string>(), started, flushing));
        });
        Assert.True(await started.WaitAsync(Guard));
        try
        {
            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => harness.Engine.SimulateRestartAsync());

            Assert.Contains("could not establish quiescence", refused.Message, StringComparison.Ordinal);
            Assert.Contains(nameof(OutboxService), refused.Message, StringComparison.Ordinal);
        }
        finally
        {
            flushing.Open();
        }
    }

    /// <summary>
    /// Only the test's own services count there. One of the engine's that is late for its stop, on a machine
    /// short of threads, runs none of the test's code.
    /// </summary>
    [Fact]
    public async Task ARestart_IsNotRefused_ForABackgroundServiceOfTheEngine()
    {
        using var release = new ManualResetEventSlim();
        var held = new SemaphoreSlim(0);
        var schedulers = new List<ScheduledFlowService>();
        IEnumerable<ScheduledFlowRegistration> HeldBack()
        {
            held.Release();
            Assert.True(release.Wait(Guard));
            yield break;
        }

        await using var harness = await StartAsync(OneStep(), options =>
        {
            options.RealTimeGuard = ShortGuard;
            options.ConfigureAsyncResponse += builder => builder.Services.AddSingleton<IHostedService>(provider =>
            {
                schedulers.Add(new ScheduledFlowService(
                    provider.GetRequiredService<IDurableFlows>(),
                    HeldBack(),
                    NullLogger<ScheduledFlowService>.Instance,
                    provider.GetRequiredService<TimeProvider>()));
                return schedulers[^1];
            });
        });
        try
        {
            Assert.True(await held.WaitAsync(Guard));

            await harness.Engine.SimulateRestartAsync();

            Assert.Equal(2, schedulers.Count);
            Assert.False(schedulers[0].ExecuteTask!.IsCompleted, "the scheduler was not late, so this proves nothing");
        }
        finally
        {
            release.Set();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Schedules, and the clock.

    /// <summary>
    /// A background service's body starts on the thread pool, after the host has started. This one is held
    /// back until the clock has passed 01:00. It then looked at the clock for the first time, took 02:00 for
    /// its first occurrence, and the run of 01:00 never existed.
    /// </summary>
    [Fact]
    public async Task AnOccurrenceDueBeforeTheSchedulersThreadGotGoing_StillRuns()
    {
        var clock = new VirtualTimeProvider(HalfPastMidnight);
        var starts = new ConcurrentQueue<string>();
        using var release = new ManualResetEventSlim();
        IEnumerable<ScheduledFlowRegistration> HeldBack()
        {
            Assert.True(release.Wait(Guard));
            yield return Hourly((_, flowId, _) =>
            {
                starts.Enqueue(flowId);
                return Task.CompletedTask;
            });
        }

        using var scheduler = new ScheduledFlowService(Mock.Of<IDurableFlows>(), HeldBack(), NullLogger<ScheduledFlowService>.Instance, clock);
        await scheduler.StartAsync(CancellationToken.None);
        clock.Advance(TimeSpan.FromMinutes(31));
        release.Set();

        // It sleeps only once nothing is due any more.
        await WaitUntilAsync(() => clock.NextTimerDueAt is not null, "the schedule never came to its first wait");
        Assert.Equal([Occurrence(1)], starts);
        await scheduler.StopAsync(CancellationToken.None);
    }

    /// <summary>
    /// A test moves the clock as soon as the harness has started, and here the scheduler's thread comes
    /// round only after that. It found three occurrences due and, as after an outage, started the latest
    /// one only.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheFirstAdvance_RunsEveryOccurrence_HoweverLateTheSchedulersThreadIs(bool afterARestart)
    {
        var starts = new ConcurrentQueue<string>();
        IEnumerable<ScheduledFlowRegistration> Late(TimeProvider clock)
        {
            // Until the clock has passed all three, or for a while when the harness waits for this thread.
            SpinWait.SpinUntil(() => clock.GetUtcNow() >= HalfPastMidnight.AddHours(3), TimeSpan.FromMilliseconds(300));
            yield return Hourly((flows, flowId, cancellationToken) =>
            {
                starts.Enqueue(flowId);
                return StartRunAsync(flows, flowId, cancellationToken);
            });
        }

        await using var harness = await StartWithSchedulesAsync(Late);
        if (afterARestart)
            await harness.Engine.SimulateRestartAsync();

        await harness.AdvanceAsync(TimeSpan.FromHours(3));

        Assert.Equal(FlowRunStatus.Succeeded, await harness.Attach(Occurrence(3)).WaitForFinishedAsync());
        Assert.Equal([Occurrence(1), Occurrence(2), Occurrence(3)], starts);
    }

    /// <summary>
    /// The same for a later occurrence: the schedule is still starting the run of 01:00 when the clock could
    /// move on to the next one. (The harness counts a spent grace before it lets the clock go, so the order
    /// shows, and no real time is measured.)
    /// </summary>
    [Fact]
    public async Task TheClock_WaitsForASchedule_ThatIsStartingARun()
    {
        var starting = new Gate();
        await using var harness = await StartWithSchedulesAsync(_ =>
        [
            Hourly(async (flows, flowId, cancellationToken) =>
            {
                await starting.PassAsync();
                await StartRunAsync(flows, flowId, cancellationToken);
            })
        ]);
        try
        {
            var advance = harness.AdvanceAsync(TimeSpan.FromHours(3));
            await starting.Entered;
            await WaitUntilAsync(
                () => harness.Clock.GetUtcNow() > HalfPastMidnight.AddMinutes(30) || harness.Engine.SettleBudgetLapses > 0,
                "the clock neither moved nor did the harness give up on the schedule");
            Assert.True(harness.Engine.SettleBudgetLapses > 0, "the clock moved under a schedule that was starting a run");

            starting.Open();
            await advance.WaitAsync(Guard);
        }
        finally
        {
            starting.Open();
        }
    }

    /// <summary>
    /// The limit of that wait. A start whose publish fails waits for the clock before it tries again, and
    /// taken for running code it would cost real time at every step of an outage a test plays through.
    /// </summary>
    [Fact]
    public async Task AScheduleThatRepeatsAFailedPublish_WaitsForTheClock_AndDoesNotHoldIt()
    {
        PublishFailsOnce? transport = null;
        await using var harness = await StartWithSchedulesAsync(
            _ => [Hourly(StartRunAsync)],
            options => options.ConfigureServices = services => services.AddSingleton<IWorkerTransport>(provider =>
                transport = new PublishFailsOnce(provider.GetRequiredService<InMemoryWorkerTransport>())));

        await harness.AdvanceAsync(TimeSpan.FromMinutes(30));

        Assert.Equal(1, transport?.Failures);
        await WaitUntilAsync(() => harness.Engine.SchedulesRunning == 0, "the schedule counts as running while it waits for the clock");

        await harness.AdvanceAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(FlowRunStatus.Succeeded, await harness.Attach(Occurrence(1)).WaitForFinishedAsync());
    }

    /// <summary>
    /// Another limit. A parked run keeps the only worker, the queue behind it is full, and the next start of
    /// the schedule waits for room: without a timer, until the test answers the run. The harness waited half a
    /// second of real time for it at every further step of the clock. (It counts the times it gave up, so
    /// nothing here is measured. The second schedule only sleeps: its timers must not renew the first one's
    /// grace.)
    /// </summary>
    [Fact]
    public async Task AScheduleThatWaitsForRoomInTheQueue_HoldsTheClockOnce()
    {
        await using var harness = await StartWithSchedulesAsync(
            _ => [Schedule("every-minute", "* * * * *", StartRunAsync), Schedule("yearly", "0 0 1 1 *", StartRunAsync)],
            options =>
            {
                options.Transport = transport =>
                {
                    transport.QueueCapacity = 1;
                    transport.MaxWaitingJobs = 0;
                };
                options.DurableFlows = flows =>
                {
                    // The parked run renews its lease, and each renewal is a step of the clock.
                    flows.ExecutionLeaseDuration = TimeSpan.FromMinutes(30);
                    flows.ExecutionLeaseRenewInterval = TimeSpan.FromMinutes(10);
                };
            });
        await RunAsync(harness, "waits");
        await WaitUntilAsync(() => ParkedCount(harness) == 1, "the run never parked");
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(3); // no stall of this machine is to be taken for a job that runs

        await harness.AdvanceAsync(TimeSpan.FromHours(3));

        // Once, or a time or two more on a slow machine; never at each of the 18 renewals on the way.
        Assert.InRange(harness.Engine.SettleBudgetLapses, 1, 5);
    }

    /// <summary>
    /// What the harness gives up on is one start, not the schedules: the next start of the same schedule, once
    /// it has slept again, and that of another one while the first still hangs, are waited for like any other.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheClock_WaitsForTheNextStart_AfterItWasLetGoUnderOne(bool ofTheSameSchedule)
    {
        var first = new Gate();
        var next = new Gate();
        await using var harness = await StartWithSchedulesAsync(_ => ofTheSameSchedule
            ? [Hourly((_, flowId, _) => (flowId == Occurrence(1) ? first : next).PassAsync())]
            : [Schedule("at-one", "0 1 * * *", (_, _, _) => first.PassAsync()), Schedule("at-two", "0 2 * * *", (_, _, _) => next.PassAsync())]);
        try
        {
            await harness.AdvanceAsync(TimeSpan.FromHours(1));
            var lapses = harness.Engine.SettleBudgetLapses;
            Assert.True(lapses > 0, "the harness did not wait for the first start, so this proves nothing");
            if (ofTheSameSchedule)
            {
                first.Open();
                await WaitUntilAsync(() => harness.Engine.SchedulesRunning == 0, "the schedule never slept again");
            }

            var advance = harness.AdvanceAsync(TimeSpan.FromHours(1));
            await next.Entered;
            await WaitUntilAsync(
                () => harness.Clock.GetUtcNow() > HalfPastMidnight.AddMinutes(90) || harness.Engine.SettleBudgetLapses > lapses,
                "the clock neither moved nor did the harness give up on the schedule");
            Assert.True(harness.Engine.SettleBudgetLapses > lapses, "the clock moved under the next start");

            first.Open();
            next.Open();
            await advance.WaitAsync(Guard);
        }
        finally
        {
            first.Open();
            next.Open();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Runs the worker holds.

    /// <summary>
    /// Starting a flow publishes its job, so the worker executes the run and holds its lease. An inline
    /// execution polls for that lease on the virtual clock, which stands still while the test awaits the
    /// call: it hung, and nothing said why.
    /// </summary>
    [Fact]
    public async Task AnInlineExecution_OfARunTheWorkerHolds_GivesUp_AndSaysWhy()
    {
        var working = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies { ["works"] = (flow, _) => flow.StepAsync("work", () => working.PassAsync()) },
            options => options.RealTimeGuard = ShortGuard);
        var run = await RunAsync(harness, "works");
        await working.Entered;
        try
        {
            var attempt = run.ExecuteDirectAsync();
            Assert.True(await Task.WhenAny(attempt, Task.Delay(Guard)) == attempt, "the inline execution hangs");

            var refused = await Assert.ThrowsAsync<TimeoutException>(() => attempt);
            Assert.Contains(run.FlowId, refused.Message, StringComparison.Ordinal);
            Assert.Contains("the worker is executing this run", refused.Message, StringComparison.Ordinal);
        }
        finally
        {
            working.Open();
        }
    }

    /// <summary>
    /// The other side of that limit: it ends an attempt that gets nowhere, not one the test takes its time
    /// over. (The code before had no limit and passes.)
    /// </summary>
    [Fact]
    public async Task AnInlineExecution_IsNotCutShort_WhileTheTestMovesTheClock()
    {
        var limit = TimeSpan.FromSeconds(1);
        await using var harness = await StartAsync(ParkedFlow(), options => options.RealTimeGuard = limit);
        var run = await RunAsync(harness, "waits");
        await WaitUntilAsync(() => ParkedCount(harness) == 1, "the run never parked");
        await harness.Engine.SimulateRestartAsync(); // the worker's execution is gone, and nothing resumes it

        var attempt = run.ExecuteDirectAsync();

        // On a thread of its own, and to the end of the attempt: a machine whose thread pool is short of
        // threads must not stop the clock for as long as the limit.
        var moving = true;
        var clock = Task.Factory.StartNew(
            () =>
            {
                while (Volatile.Read(ref moving))
                {
                    harness.Clock.Advance(TimeSpan.FromMilliseconds(1));
                    Thread.Sleep(1);
                }
            },
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        try
        {
            await WaitUntilAsync(() => ParkedCount(harness) == 1, "the inline execution never parked");
            await Task.Delay(2.2 * limit);
            Assert.False(attempt.IsCompleted, $"the inline execution was given up: {attempt.Exception?.InnerException?.Message}");
            await run.ReplyAsync(Done());
            await attempt.WaitAsync(Guard);
        }
        finally
        {
            Volatile.Write(ref moving, false);
            await clock;
        }

        Assert.Equal(FlowRunStatus.Succeeded, (await run.GetStateAsync())!.Status);
    }

    /// <summary>
    /// One run is parked and keeps the only worker, because no run may wait without one, and the other is still
    /// queued. The advice to move the clock does not help there: it takes the parked run to its timeout.
    /// </summary>
    [Fact]
    public async Task ATimedOutWait_NamesTheRunThatHoldsTheOnlyWorker()
    {
        await using var harness = await StartAsync(ParkedFlow(), options =>
        {
            options.RealTimeGuard = ShortGuard;
            options.Transport = transport => transport.MaxWaitingJobs = 0;
        });
        await RunAsync(harness, "waits", "holder");
        await WaitUntilAsync(() => ParkedCount(harness) == 1, "the first run never parked");
        var queued = await RunAsync(harness, "waits", "behind it");

        var wait = await Assert.ThrowsAsync<TimeoutException>(() => queued.WaitForAwaitingStepAsync("remote"));

        Assert.Contains("'holder'", wait.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs), wait.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // Ambient state, which no broker carries.

    /// <summary>
    /// The application keeps its tenant in an AsyncLocal. The in-memory transport hands that to every job,
    /// a simulated restart included, so a test could not tell that no propagator was registered. With the
    /// ambient context dropped, only a propagator gets the tenant to a step, whatever wakes the run, and
    /// however early the test had set it.
    /// </summary>
    [Theory]
    [InlineData(false, null)]
    [InlineData(true, "acme")]
    public async Task WithoutTheAmbientContext_OnlyAPropagatorBringsTheTenantToAStep(bool propagated, string? expected)
    {
        var seen = new ConcurrentQueue<string>();
        void Note(string step) => seen.Enqueue($"{step}: {TenantPropagator.Current ?? "no tenant"}");
        TenantPropagator.Set("acme");
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["charges"] = async (flow, _) =>
                {
                    await flow.StepAsync("started", () => Task.Run(() => Note("started")));
                    await flow.DelayAsync("window", TimeSpan.FromHours(1));
                    await flow.StepAsync("woken after a restart", () => Task.Run(() => Note("woken after a restart")));
                    await flow.AwaitStepAsync<OperationResult>("approval", _ => Task.CompletedTask);
                    await flow.StepAsync("answered", () => Task.Run(() => Note("answered")));
                }
            },
            options =>
            {
                options.DropAmbientContext = true;
                if (propagated)
                    options.ConfigureAsyncResponse += builder => builder.WithContextPropagator<TenantPropagator>();
            });
        var run = await RunAsync(harness, "charges");
        await run.WaitForTimerStepAsync("window");
        await harness.Engine.WaitForWorkerIdleAsync();

        await harness.Engine.SimulateRestartAsync();
        await harness.AdvanceAsync(TimeSpan.FromHours(1));
        await run.WaitForAwaitingStepAsync("approval");
        await run.ReplyAsync(Done());

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        var tenant = expected ?? "no tenant";
        Assert.Equal([$"started: {tenant}", $"woken after a restart: {tenant}", $"answered: {tenant}"], seen);
    }

    /// <summary>
    /// The same for a plain job and for a recovery callback: that one runs inside the reply, and so under
    /// whatever the test that makes the reply has set.
    /// </summary>
    [Theory]
    [InlineData(false, null)]
    [InlineData(true, "acme")]
    public async Task WithoutTheAmbientContext_OnlyAPropagatorBringsTheTenantToAJobAndACallback(bool propagated, string? expected)
    {
        var notes = new TenantNotes();
        TenantPropagator.Set("acme");
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.DropAmbientContext = true;
            options.ConfigureServices = services => services.AddSingleton<ITenantNotes>(notes);
            if (propagated)
                options.ConfigureAsyncResponse = builder => builder.WithContextPropagator<TenantPropagator>();
        });

        await harness.Builder.EnqueueWorkerAsync<ITenantNotes>(target => target.NoteAsync("job"));
        await harness.Builder.EnqueueWorkerAsync<ITenantNotes>(target => target.NoteAsync("delayed job"), TimeSpan.FromMinutes(1));
        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));
        await harness.WaitForWorkerIdleAsync();
        _ = await harness.Services.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<OperationResult>(
            "order-7",
            resumeCallback: CallbackExpressionConverter.ToReflectionCall<ITenantNotes>(target => target.NoteAsync("callback")));
        await harness.SimulateRestartAsync();
        await harness.PublishAsync(Done(), "order-7");

        var tenant = expected ?? "no tenant";
        Assert.Equal([$"job: {tenant}", $"delayed job: {tenant}", $"callback: {tenant}"], notes.Seen);
        Assert.Equal("acme", TenantPropagator.Current); // the test's own flow keeps what it had
    }

    /// <summary>
    /// What a propagator restores for a job is there until the job is done, and only then taken back, as at
    /// a broker: a trace or a logging scope that had ended before would read as a missing propagator.
    /// </summary>
    [Fact]
    public async Task WithoutTheAmbientContext_WhatAPropagatorRestored_LastsAsLongAsTheJob()
    {
        var log = new ConcurrentQueue<string>();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.DropAmbientContext = true;
            options.ConfigureServices = services => services
                .AddSingleton<ILoggedJob>(new LoggedJob(log))
                .AddSingleton<IAsyncResponseContextPropagator>(new LoggedPropagator(log));
        });

        await harness.Builder.EnqueueWorkerAsync<ILoggedJob>(target => target.RunAsync());
        await harness.WaitForWorkerIdleAsync();

        Assert.Equal(["restored", "job", "taken back"], log);
    }

    // ---------------------------------------------------------------------------------------------
    // Harness.

    private static readonly DateTimeOffset HalfPastMidnight = new(2030, 1, 1, 0, 30, 0, TimeSpan.Zero);

    /// <summary>The run of <see cref="Hourly"/> at this hour of the first day.</summary>
    private static string Occurrence(int hour) => $"sched:hourly:20300101T{hour:00}0000Z";

    private static ScheduledFlowRegistration Hourly(Func<IDurableFlows, string, CancellationToken, Task> start)
        => Schedule("hourly", "0 * * * *", start);

    private static ScheduledFlowRegistration Schedule(string name, string cron, Func<IDurableFlows, string, CancellationToken, Task> start) => new()
    {
        Name = name,
        CronExpression = cron,
        Options = new ScheduledFlowOptions(),
        StartOccurrenceAsync = (flows, flowId, _, cancellationToken) => start(flows, flowId, cancellationToken)
    };

    private static Task StartRunAsync(IDurableFlows flows, string flowId, CancellationToken cancellationToken)
        => flows.StartAsync<ScriptedFlow, RunInput>(new RunInput("works"), flowId, cancellationToken);

    /// <summary>
    /// Starts at 00:30 with a scheduler that takes its schedules from the test, which can hold it up that way.
    /// Its flows are those of <see cref="OneStep"/> and <see cref="ParkedFlow"/>.
    /// </summary>
    private static Task<FlowTestHarness> StartWithSchedulesAsync(
        Func<TimeProvider, IEnumerable<ScheduledFlowRegistration>> schedules,
        Action<AsyncResponseTestHarnessOptions>? configure = null)
        => StartAsync(new FlowBodies { ["works"] = OneStep()["works"], ["waits"] = ParkedFlow()["waits"] }, options =>
        {
            options.StartTime = HalfPastMidnight;
            options.ConfigureAsyncResponse += builder => builder.Services.AddSingleton<IHostedService>(provider =>
            {
                var clock = provider.GetRequiredService<TimeProvider>();
                return new ScheduledFlowService(provider.GetRequiredService<IDurableFlows>(), schedules(clock), NullLogger<ScheduledFlowService>.Instance, clock);
            });
            configure?.Invoke(options);
        });

    private sealed class PublishFailsOnce(InMemoryWorkerTransport _inner) : IDelayedWorkerTransport
    {
        private int _failures;

        public int Failures => _failures;

        public TimeSpan MaxPublishDelay => _inner.MaxPublishDelay;

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
            => Interlocked.CompareExchange(ref _failures, 1, 0) == 0
                ? Task.FromException(new IOException("the broker is not there"))
                : _inner.PublishAsync(job, cancellationToken);

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => _inner.PublishAsync(job, delay, cancellationToken);
    }

    public interface IJobOnTheClock
    {
        Task RunAsync();
    }

    /// <summary>A job that waits on the injected clock, which the harness cannot tell from running code.</summary>
    public sealed class JobOnTheClock : IJobOnTheClock
    {
        private readonly TaskCompletionSource _waiting = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TimeProvider Clock { get; set; } = TimeProvider.System;

        public Task Waiting => _waiting.Task;

        public Task RunAsync()
        {
            var wait = Task.Delay(TimeSpan.FromDays(1), Clock);
            _waiting.TrySetResult();
            return wait;
        }
    }

    /// <summary>Notes the tenant each of its calls runs under; one instance for every incarnation.</summary>
    public interface ITenantNotes
    {
        Task NoteAsync(string call);
    }

    public sealed class TenantNotes : ITenantNotes
    {
        private readonly ConcurrentQueue<string> _seen = new();

        public IEnumerable<string> Seen => _seen;

        public Task NoteAsync(string call)
        {
            _seen.Enqueue($"{call}: {TenantPropagator.Current ?? "no tenant"}");
            return Task.CompletedTask;
        }
    }

    public interface ILoggedJob
    {
        Task RunAsync();
    }

    public sealed class LoggedJob(ConcurrentQueue<string> _log) : ILoggedJob
    {
        public async Task RunAsync()
        {
            await Task.Yield();
            _log.Enqueue("job");
        }
    }

    private sealed class LoggedPropagator(ConcurrentQueue<string> _log) : IAsyncResponseContextPropagator
    {
        public void Capture(IDictionary<string, string> carrier) => carrier["logged"] = "yes";

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            _log.Enqueue("restored");
            return new Scope(_log);
        }

        private sealed class Scope(ConcurrentQueue<string> _log) : IDisposable
        {
            public void Dispose() => _log.Enqueue("taken back");
        }
    }

    private static FlowBodies OneStep() => new()
    {
        ["works"] = (flow, _) => flow.StepAsync("create-workspace", () => Task.CompletedTask)
    };

    private static FlowBodies ParkedFlow() => new()
    {
        ["waits"] = (flow, _) => flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask)
    };

    private static OperationResult Done() => new() { Status = OperationStatus.Completed };

    private static Task<FlowTestHarness> StartAsync(FlowBodies flows, Action<AsyncResponseTestHarnessOptions>? configure = null)
        => FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureAsyncResponse = builder =>
            {
                builder.Services.AddSingleton(flows);
                builder.WithDurableFlow<ScriptedFlow, RunInput>();
            };
            configure?.Invoke(options);
        });

    private static Task<FlowRunHandle> RunAsync(FlowTestHarness harness, string body, string? flowId = null)
        => harness.StartFlowAsync<ScriptedFlow, RunInput>(new RunInput(body), flowId);

    /// <summary>A place where the code under test reports in, and waits until the test lets it go on.</summary>
    private sealed class Gate
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task.WaitAsync(Guard);

        public void Open() => _open.TrySetResult();

        public Task PassAsync()
        {
            _entered.TrySetResult();
            return _open.Task;
        }
    }

    /// <summary>
    /// Holds an execution at the point where it reports that the wait of a step is over. Observers hear of
    /// it in the order they were added, and the harness's own come last.
    /// </summary>
    private sealed class HeldEnd(string _stepName, ManualResetEventSlim _release) : IDurableFlowExecutionObserver, IInProcessTimerParkObserver
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => _reached.Task.WaitAsync(Guard);

        public void OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
        {
        }

        public void OnAwaitedStepWaitEnded(string flowId, string stepName)
        {
            if (stepName != _stepName)
                return;

            _reached.TrySetResult();
            _release.Wait(Guard);
        }
    }

    /// <summary>A hosted service of the test's own.</summary>
    private sealed class OwnService : IHostedLifecycleService
    {
        public Action<CancellationToken>? OnStopping { get; init; }

        public Func<CancellationToken, Task>? OnStop { get; init; }

        public Action<CancellationToken>? OnStopped { get; init; }

        public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken)
        {
            OnStopping?.Invoke(cancellationToken);
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => OnStop?.Invoke(cancellationToken) ?? Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken)
        {
            OnStopped?.Invoke(cancellationToken);
            return Task.CompletedTask;
        }
    }

    /// <summary>Runs until it is stopped, then flushes what it still holds.</summary>
    private sealed class OutboxService(ConcurrentQueue<string> _log, SemaphoreSlim _started, Gate _flushing) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _log.Enqueue("started");
            _started.Release();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                // Stopping.
            }

            await _flushing.PassAsync();
            _log.Enqueue("flushed");
        }
    }

    private static int ParkedCount(FlowTestHarness harness)
    {
        var quiesce = typeof(AsyncResponseTestHarness)
            .GetField("_quiesce", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(harness.Engine)!;
        return (int)quiesce.GetType().GetProperty("ParkedCount")!.GetValue(quiesce)!;
    }

    /// <summary>A few turns of the harness's own polling loops. Only the old code's failure depends on it.</summary>
    private static async Task LetTheHarnessLookAsync()
    {
        for (var look = 0; look < 20; look++)
            await Task.Delay(1);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string failure)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!condition())
        {
            Assert.True(TimeProvider.System.GetElapsedTime(started) < Guard, failure);
            await Task.Delay(1);
        }
    }
}
