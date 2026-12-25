using System.Collections.Concurrent;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, the testing package: when the harness may move the virtual clock, which wait and which
/// run its flow probe answers for, and what a hosted service meets in a harness.
/// </summary>
public sealed class Round68HarnessTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan ShortTimeout = TimeSpan.FromSeconds(10);

    // ---------------------------------------------------------------------------------------------
    // The clock never moves under code that is running, until the settle has spent its real-time grace
    // on it. Every test of this group holds that code at a gate and looks at the ORDER: the harness
    // counts a spent grace before it lets the clock go, so no real time is measured.

    /// <summary>
    /// Arming a timer does not mean waiting for it: an awaited step, and any wait made through the
    /// builder, arms its response timeout and only then runs the trigger. Before, the settle read that
    /// arm as "the job began to wait" and moved the clock to the timeout while the trigger was running,
    /// so the step failed and its request was sent twice.
    /// </summary>
    [Theory]
    [InlineData("an awaited step")]
    [InlineData("a builder wait in a step")]
    [InlineData("a timeout of its own in a step")]
    [InlineData("a builder wait in a worker job")]
    public async Task TheClock_StaysPut_WhileCodeWorksUnderATimeoutItJustArmed(string shape)
    {
        var loading = new Gate();
        var sending = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["an awaited step"] = async (flow, services) =>
                {
                    await flow.StepAsync("load", () => loading.PassAsync());
                    await flow.AwaitStepAsync<OperationResult>("charge", id => SendAsync(services, id), timeout: ShortTimeout);
                },
                ["a builder wait in a step"] = async (flow, services) =>
                {
                    await flow.StepAsync("load", () => loading.PassAsync());
                    await flow.StepAsync("charge", () => WaitThroughTheBuilderAsync(services));
                },
                ["a timeout of its own in a step"] = async (flow, services) =>
                {
                    await flow.StepAsync("load", () => loading.PassAsync());
                    await flow.StepAsync("charge", async () =>
                    {
                        using var timeout = new CancellationTokenSource(ShortTimeout, services.GetRequiredService<TimeProvider>());
                        await sending.PassAsync();
                    });
                }
            },
            job: async services =>
            {
                await loading.PassAsync();
                await WaitThroughTheBuilderAsync(services);
            });
        var start = harness.Clock.GetUtcNow();
        if (shape == "a builder wait in a worker job")
            await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        else
            await RunAsync(harness, shape);
        await loading.Entered;

        var advance = harness.AdvanceAsync(ShortTimeout);
        try
        {
            await LetTheHarnessLookAsync();
            loading.Open();
            await sending.Entered;

            await AssertTheClockWaitsAsync(harness, start);
        }
        finally
        {
            loading.Open();
            sending.Open();
        }

        await advance.WaitAsync(Guard);

        async Task SendAsync(IServiceProvider services, string correlationId)
        {
            await sending.PassAsync();
            await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Done(), correlationId);
        }

        async Task WaitThroughTheBuilderAsync(IServiceProvider services)
        {
            try
            {
                await services.GetRequiredService<IAsyncResponseBuilder>()
                    .For<OperationResult>()
                    .WithTimeout(ShortTimeout)
                    .WaitAsync(context => SendAsync(services, context.CorrelationId));
            }
            catch (TimeoutException)
            {
                // Once the grace is spent the clock does move, past this timeout.
            }
        }
    }

    /// <summary>
    /// A run that suspends, parks or fails arms a timer while another run is still working (or still
    /// queued: with one worker it starts only then). Before, that timer ended the settle, and the second
    /// run set its own timers 20 or 30 seconds late.
    /// </summary>
    [Theory]
    [InlineData("suspends", 1)]
    [InlineData("suspends", 2)]
    [InlineData("parks", 2)]
    [InlineData("fails", 2)]
    public async Task TheClock_StaysPut_WhileOneRunWorks_WhateverAnotherDoes(string other, int workerCount)
    {
        var first = new Gate();
        var second = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["suspends"] = async (flow, _) =>
                {
                    await flow.StepAsync("prepare", () => first.PassAsync());
                    await flow.DelayAsync("nap", TimeSpan.FromMinutes(1));
                },
                ["parks"] = async (flow, _) =>
                {
                    await flow.StepAsync("prepare", () => first.PassAsync());
                    await flow.DelayAsync("nap", TimeSpan.FromSeconds(5));
                },
                ["fails"] = async (flow, _) =>
                {
                    await flow.StepAsync("prepare", () => first.PassAsync());
                    throw new InvalidOperationException("the remote system is down");
                },
                ["works"] = (flow, _) => flow.StepAsync("prepare", () => second.PassAsync())
            },
            options => options.Transport = transport => transport.WorkerCount = workerCount);
        var start = harness.Clock.GetUtcNow();
        await RunAsync(harness, other);
        await first.Entered;
        await RunAsync(harness, "works");
        if (workerCount > 1)
            await second.Entered;

        var advance = harness.AdvanceAsync(TimeSpan.FromMinutes(1));
        try
        {
            await LetTheHarnessLookAsync();
            first.Open();
            await second.Entered;

            await AssertTheClockWaitsAsync(harness, start);
        }
        finally
        {
            first.Open();
            second.Open();
        }

        await advance.WaitAsync(Guard);
    }

    /// <summary>
    /// The documented best-effort step: its failure is caught and the flow goes on. No event reports that,
    /// and before, the step went on counting as parked for the rest of the run, so every later settle
    /// ended at once and the clock ran ahead of whatever the flow did next.
    /// </summary>
    [Fact]
    public async Task TheClock_StaysPut_ForWhatAFlowDoesAfterCatchingAFailedStep()
    {
        var escalating = new Gate();
        await using var harness = await StartAsync(new FlowBodies
        {
            ["best effort"] = async (flow, services) =>
            {
                try
                {
                    await flow.AwaitStepAsync<OperationResult>("primary", _ => Task.CompletedTask, timeout: TimeSpan.FromMinutes(5));
                }
                catch (TimeoutException)
                {
                }

                await flow.StepAsync("escalate", () => escalating.PassAsync());
            }
        });
        var run = await RunAsync(harness, "best effort");
        await run.WaitForAwaitingStepAsync("primary");

        var advance = harness.AdvanceAsync(TimeSpan.FromHours(1));
        try
        {
            await escalating.Entered;

            // The timed-out wait ends on the thread pool, a moment after the clock got there, so a settle
            // looking just then may let one more lease renewal pass. The old code let all of them pass.
            await AssertTheClockWaitsAsync(harness, harness.Clock.GetUtcNow(), tolerance: TimeSpan.FromMinutes(1));
        }
        finally
        {
            escalating.Open();
        }

        await advance.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// A step whose answer is already there is running code again: it saves its result. Before, it counted
    /// as parked until that save was done, so with any store latency the clock moved under it and the
    /// flow's next timer started late.
    /// </summary>
    [Fact]
    public async Task TheClock_StaysPut_WhileAnAnsweredStepSavesItsResult()
    {
        var saving = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["answered at once"] = (flow, services) => flow.AwaitStepAsync<OperationResult>(
                    "charge",
                    id => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Done(), id))
            },
            options => options.ConfigureAsyncResponse += builder => builder.Services.AddSingleton<IFlowStateStore>(
                provider => new GatedResultStore(provider.GetRequiredService<InMemoryFlowStateStore>(), saving)));
        var start = harness.Clock.GetUtcNow();
        var run = await RunAsync(harness, "answered at once");
        await saving.Entered;

        var advance = harness.AdvanceAsync(TimeSpan.FromMinutes(1));
        try
        {
            await AssertTheClockWaitsAsync(harness, start);
        }
        finally
        {
            saving.Open();
        }

        await advance.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// The same step at a restart, whose graceful stop ends early once only parked executions are left.
    /// Before, the stop cut the save off and broke the execution's lease: the answer was lost, and the run
    /// never finished.
    /// </summary>
    [Fact]
    public async Task ARestart_LetsAnAnsweredStepSaveItsResult()
    {
        var saving = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["answered at once"] = (flow, services) => flow.AwaitStepAsync<OperationResult>(
                    "charge",
                    id => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Done(), id))
            },
            options => options.ConfigureAsyncResponse += builder => builder.Services.AddSingleton<IFlowStateStore>(
                provider => new GatedResultStore(provider.GetRequiredService<InMemoryFlowStateStore>(), saving)));
        var run = await RunAsync(harness, "answered at once");
        await saving.Entered;

        var restart = harness.Engine.SimulateRestartAsync();
        try
        {
            await LetTheHarnessLookAsync();
            Assert.False(restart.IsCompleted, "the restart cut off an execution that was running code");
        }
        finally
        {
            saving.Open();
        }

        await restart.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// A step's wait begins once every observer has heard of it. Before, the harness counted the park as
    /// soon as it had heard itself, first of all observers: the clock moved while another one was still
    /// running, and a timer armed only after that ended late.
    /// </summary>
    [Theory]
    [InlineData("a timer")]
    [InlineData("an awaited step")]
    public async Task TheClock_StaysPut_WhileAnObserverHearsOfTheWait(string step)
    {
        var observing = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["a timer"] = (flow, _) => flow.DelayAsync("pause", TimeSpan.FromSeconds(5)),
                ["an awaited step"] = (flow, services) => flow.AwaitStepAsync<OperationResult>("pause", _ => Task.CompletedTask)
            },
            options => options.FlowObservers.Add(new GatedObserver(observing)));
        var start = harness.Clock.GetUtcNow();
        await RunAsync(harness, step);
        await observing.Entered;

        var advance = harness.AdvanceAsync(TimeSpan.FromSeconds(6));
        try
        {
            await AssertTheClockWaitsAsync(harness, start);
        }
        finally
        {
            observing.Open();
        }

        await advance.WaitAsync(Guard);
    }

    /// <summary>
    /// A timer the flow cancels and goes on from ends without any event. Before, it counted as parked
    /// until its due time, and the clock moved under the flow's next step.
    /// </summary>
    [Fact]
    public async Task TheClock_StaysPut_AfterAFlowCancelsItsOwnTimer()
    {
        var working = new Gate();
        using var cancel = new CancellationTokenSource();
        await using var harness = await StartAsync(new FlowBodies
        {
            ["cancels"] = async (flow, _) =>
            {
                try
                {
                    await flow.DelayAsync("nap", TimeSpan.FromSeconds(5), cancel.Token);
                }
                catch (OperationCanceledException)
                {
                }

                await flow.StepAsync("work", () => working.PassAsync());
            }
        });
        var start = harness.Clock.GetUtcNow();
        var run = await RunAsync(harness, "cancels");
        await run.WaitForTimerStepAsync("nap");
        await cancel.CancelAsync();
        await working.Entered;

        var advance = harness.AdvanceAsync(TimeSpan.FromSeconds(1));
        try
        {
            await AssertTheClockWaitsAsync(harness, start);
        }
        finally
        {
            working.Open();
        }

        await advance.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    // ---------------------------------------------------------------------------------------------
    // And it does move for everything that waits.

    /// <summary>
    /// The harness has no count of these waits, so they look like running code and cost the grace at each
    /// step of the clock, but no more than that. (Pins the other side of the rule; the old code passes.)
    /// </summary>
    [Theory]
    [InlineData("a trigger")]
    [InlineData("a step body")]
    [InlineData("a worker job awaiting a response")]
    public async Task CodeTheHarnessCannotSeeWaiting_StillGetsWhereItIsGoing(string shape)
    {
        var wait = TimeSpan.FromSeconds(30);
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["a trigger"] = async (flow, services) =>
                {
                    await flow.AwaitStepAsync<OperationResult>("charge", async id =>
                    {
                        await Task.Delay(wait, services.GetRequiredService<TimeProvider>());
                        await services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Done(), id);
                    });
                    finished.TrySetResult();
                },
                ["a step body"] = async (flow, services) =>
                {
                    await flow.StepAsync("charge", () => Task.Delay(wait, services.GetRequiredService<TimeProvider>()));
                    finished.TrySetResult();
                }
            },
            job: async services =>
            {
                await Assert.ThrowsAsync<TimeoutException>(() => services.GetRequiredService<IAsyncResponseBuilder>()
                    .For<OperationResult>()
                    .WithTimeout(wait)
                    .WaitAsync(_ => Task.CompletedTask));
                finished.TrySetResult();
            });
        if (shape == "a worker job awaiting a response")
            await harness.Engine.Builder.EnqueueWorkerAsync<IScriptedJob>(job => job.RunAsync());
        else
            await RunAsync(harness, shape);

        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        await finished.Task.WaitAsync(Guard);
    }

    /// <summary>
    /// A job queued behind a park that keeps the only worker runs nothing and cannot start before the test ends
    /// that park. Counted as running code, it would cost the settle its whole grace at every step of the clock.
    /// </summary>
    [Fact]
    public async Task AJobQueuedBehindAPark_CostsTheSettleNothing()
    {
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["waits"] = (flow, services) => flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask)
            },
            options => options.Transport = transport => transport.MaxWaitingJobs = 0);
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(10); // no stall of this machine is to be taken for a job that runs
        var parked = await RunAsync(harness, "waits");
        await parked.WaitForAwaitingStepAsync("remote");
        var queued = await RunAsync(harness, "waits");

        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(0, harness.Engine.SettleBudgetLapses);
        await parked.ReplyAsync(Done());
        await queued.ReplyAsync(Done());
        Assert.Equal(FlowRunStatus.Succeeded, await parked.WaitForFinishedAsync());
        Assert.Equal(FlowRunStatus.Succeeded, await queued.WaitForFinishedAsync());
    }

    /// <summary>
    /// Before, the first scan came after five minutes plus a random share of 36, and with it the timers a
    /// test met differed from run to run: some of the settle's faults showed only in one run out of five.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheWatchdogsFirstScan_IsDueAtTheSameInstantInEveryRun(bool withOptionsOfItsOwn)
    {
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            if (withOptionsOfItsOwn)
                options.ConfigureServices = services => services.Configure<AsyncResponseOptions>(engine => engine.Watchdog = new AsyncResponseWatchdogOptions());
        });

        await WaitUntilAsync(() => harness.Clock.NextTimerDueAt is not null, "the watchdog never armed its first scan");

        Assert.Equal(harness.Clock.GetUtcNow() + new AsyncResponseWatchdogOptions().StartupDelay, harness.Clock.NextTimerDueAt);
    }

    /// <summary>The harness only sets a default. (Pins that; the old code passes.)</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWatchdogJitterTheTestConfigures_Wins(bool throughTheBuilder)
    {
        var jitter = TimeSpan.FromMinutes(1);
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            void Configure(IServiceCollection services)
                => services.Configure<AsyncResponseOptions>(engine => engine.Watchdog.IntervalJitter = jitter);

            if (throughTheBuilder)
                options.ConfigureAsyncResponse = builder => Configure(builder.Services);
            else
                options.ConfigureServices = Configure;
        });

        Assert.Equal(jitter, harness.Services.GetRequiredService<IOptions<AsyncResponseOptions>>().Value.Watchdog.IntervalJitter);
    }

    // ---------------------------------------------------------------------------------------------
    // The flow probe: which wait is live, and which run an id names.

    /// <summary>
    /// "primary" has timed out and was caught, and "fallback" is not waiting yet. Before, the reply went to
    /// the correlation id of "primary", which nobody listens to any more: it was dropped, and the test
    /// timed out waiting for the run.
    /// </summary>
    [Fact]
    public async Task AReply_AfterACaughtFailure_GoesToTheStepTheFlowWaitsOnNext()
    {
        var sending = new Gate();
        await using var harness = await StartAsync(new FlowBodies
        {
            ["falls back"] = async (flow, services) =>
            {
                try
                {
                    await flow.AwaitStepAsync<OperationResult>("primary", _ => Task.CompletedTask, timeout: TimeSpan.FromMinutes(5));
                }
                catch (TimeoutException)
                {
                }

                await flow.AwaitStepAsync<OperationResult>("fallback", _ => sending.PassAsync());
            }
        });
        var run = await RunAsync(harness, "falls back");
        await run.WaitForAwaitingStepAsync("primary");

        var advance = harness.AdvanceAsync(TimeSpan.FromMinutes(5));
        try
        {
            await sending.Entered;
            var reply = run.ReplyAsync(Done());
            Assert.False(reply.IsCompleted, "the reply went to the wait that had already failed");

            sending.Open();
            await reply.WaitAsync(Guard);
        }
        finally
        {
            sending.Open();
        }

        await advance.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// The flow catches the timeout and asks again under the same step name. Before, the barrier handed
    /// back the first, dead correlation id while the second request was still on its way.
    /// </summary>
    [Fact]
    public async Task ABarrier_AfterACaughtFailure_WaitsForTheStepToParkAgain()
    {
        var resending = new Gate();
        var requests = 0;
        await using var harness = await StartAsync(new FlowBodies
        {
            ["asks again"] = async (flow, services) =>
            {
                while (true)
                {
                    try
                    {
                        await flow.AwaitStepAsync<OperationResult>(
                            "charge",
                            _ => Interlocked.Increment(ref requests) == 1 ? Task.CompletedTask : resending.PassAsync(),
                            timeout: TimeSpan.FromMinutes(5));
                        return;
                    }
                    catch (TimeoutException)
                    {
                    }
                }
            }
        });
        var run = await RunAsync(harness, "asks again");
        var first = await run.WaitForAwaitingStepAsync("charge");

        string second;
        var advance = harness.AdvanceAsync(TimeSpan.FromMinutes(5));
        try
        {
            await resending.Entered;
            var barrier = run.WaitForAwaitingStepAsync("charge");
            Assert.False(barrier.IsCompleted, "the barrier returned the wait that had already failed");

            resending.Open();
            second = await barrier.WaitAsync(Guard);
        }
        finally
        {
            resending.Open();
        }

        Assert.NotEqual(first, second);
        await advance.WaitAsync(Guard);
        await run.ReplyAsync(Done());
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());

        // A step that has completed still answers a late barrier from its history.
        Assert.Equal(second, await run.WaitForAwaitingStepAsync("charge"));
    }

    /// <summary>
    /// An <c>Until</c> predicate may run local steps of its own, and the awaited step around it goes on waiting.
    /// Taken for "the flow went on from the wait", such a step would make the harness see running code for ever:
    /// every advance would spend its grace, a restart be refused, and the barrier not find the wait.
    /// </summary>
    [Fact]
    public async Task AStepInsideTheUntilPredicate_LeavesTheAwaitedStepParked()
    {
        var notes = 0;
        await using var harness = await StartAsync(new FlowBodies
        {
            ["imports"] = (flow, services) => flow.AwaitStepAsync<OperationResult>("import", _ => Task.CompletedTask, until: async reply =>
            {
                if (reply.Status != OperationStatus.Running)
                    return true;

                await flow.StepAsync($"note {reply.Message}", () =>
                {
                    Interlocked.Increment(ref notes);
                    return Task.CompletedTask;
                });
                return false;
            })
        });
        harness.Engine.SettleGrace = TimeSpan.FromSeconds(10); // no stall of this machine is to be taken for a job that runs
        var run = await RunAsync(harness, "imports");
        var correlationId = await run.WaitForAwaitingStepAsync("import");

        await run.ReplyAsync(new OperationResult { Status = OperationStatus.Running, Message = "half" });

        Assert.Equal(1, notes);
        Assert.Equal(correlationId, await run.WaitForAwaitingStepAsync("import").WaitAsync(Guard));
        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));
        Assert.Equal(0, harness.Engine.SettleBudgetLapses);
        await harness.Engine.SimulateRestartAsync();
        await run.ReplyAsync(Done()).WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// A predicate cannot wait itself. The attempt ends over it, and the request stays out: the redelivery waits for
    /// the same answer.
    /// </summary>
    [Fact]
    public async Task AnAwaitInsideTheUntilPredicate_IsRefused_AndTheRedeliveryWaitsForTheSameAnswer()
    {
        var requests = 0;
        await using var harness = await StartAsync(new FlowBodies
        {
            ["asks back"] = (flow, services) => flow.AwaitStepAsync<OperationResult>(
                "import",
                _ =>
                {
                    Interlocked.Increment(ref requests);
                    return Task.CompletedTask;
                },
                until: async reply =>
                {
                    if (reply.Status != OperationStatus.Running)
                        return true;

                    await flow.AwaitStepAsync<OperationResult>("approval", _ => Task.CompletedTask);
                    return false;
                })
        });
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        var run = await RunAsync(harness, "asks back");
        var import = await run.WaitForAwaitingStepAsync("import");

        await run.ReplyAsync(new OperationResult { Status = OperationStatus.Running }, "import").WaitAsync(Guard);
        await WaitUntilAsync(() => transport.BackingOffJobs == 1, "the attempt did not end over the step inside the predicate");
        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(import, await run.WaitForAwaitingStepAsync("import").WaitAsync(Guard));
        await run.ReplyAsync(Done(), "import").WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, requests);
    }

    /// <summary>
    /// A reused id is a new run once the old one's ledger has expired. Before, the probe answered for the
    /// old run: a test waiting for the second one read "Succeeded" at once, although that run failed.
    /// </summary>
    [Fact]
    public async Task AReusedId_AnswersForTheNewRun_OnceTheOldOneIsGoneFromTheStore()
    {
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["works"] = (flow, _) => flow.StepAsync("work", () => Task.CompletedTask),
                ["fails"] = async (flow, _) =>
                {
                    await flow.StepAsync("work", () => Task.CompletedTask);
                    throw new DurableFlowFailedException("out of stock");
                }
            },
            options => options.DurableFlows = flows => flows.StateExpiry = TimeSpan.FromHours(1));
        var first = await RunAsync(harness, "works", "daily");
        Assert.Equal(FlowRunStatus.Succeeded, await first.WaitForFinishedAsync());

        // While the ledger is there, the same start is the same run, and keeps its history.
        var again = await RunAsync(harness, "works", "daily");
        Assert.Equal(1, again.StepExecutions("work"));

        await harness.AdvanceAsync(TimeSpan.FromHours(1) + TimeSpan.FromMinutes(1));
        var second = await RunAsync(harness, "fails", "daily");

        Assert.Equal(FlowRunStatus.Failed, await second.WaitForFinishedAsync());
        Assert.Equal(1, second.StepExecutions("work"));
    }

    // ---------------------------------------------------------------------------------------------
    // Harness waits: their bound, and what a timed-out one says.

    /// <summary>
    /// A clock that moved under a slow job explains why a timer is late, and nothing said so: the count was
    /// internal to the library's own tests.
    /// </summary>
    [Fact]
    public async Task ATimedOutWait_SaysHowOftenTheHarnessGaveUpOnAJob()
    {
        var working = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies { ["works"] = (flow, _) => flow.StepAsync("work", () => working.PassAsync()) },
            options => options.RealTimeGuard = TimeSpan.FromMilliseconds(200));
        var run = await RunAsync(harness, "works");
        await working.Entered;
        try
        {
            await harness.AdvanceAsync(TimeSpan.FromSeconds(1));
            var lapses = harness.Engine.SettleBudgetLapses;
            Assert.True(lapses > 0, "the gated step cannot come to rest");

            var finish = await Assert.ThrowsAsync<TimeoutException>(() => run.WaitForFinishedAsync());
            Assert.Contains($"gave up {lapses} time(s)", finish.Message, StringComparison.Ordinal);
            var idle = await Assert.ThrowsAsync<TimeoutException>(() => harness.Engine.WaitForWorkerIdleAsync());
            Assert.Contains($"gave up {lapses} time(s)", idle.Message, StringComparison.Ordinal);
        }
        finally
        {
            working.Open();
        }
    }

    /// <summary>
    /// "No limit", for stepping through a test. Before, <c>now + (-1 ms)</c> was a deadline already past, so
    /// the wait failed at once.
    /// </summary>
    [Fact]
    public async Task AnInfiniteRealTimeGuard_LetsAWaitRunUntilItEnds()
    {
        var working = new Gate();
        await using var harness = await StartAsync(
            new FlowBodies { ["works"] = (flow, _) => flow.StepAsync("work", () => working.PassAsync()) },
            options => options.RealTimeGuard = Timeout.InfiniteTimeSpan);
        var run = await RunAsync(harness, "works");
        await working.Entered;
        try
        {
            var idle = harness.Engine.WaitForWorkerIdleAsync();
            Assert.False(idle.IsCompleted, "the wait gave up at once");

            working.Open();
            await idle.WaitAsync(Guard);
        }
        finally
        {
            working.Open();
        }

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>Before, a zero guard failed every wait at once, and another negative one only the disposal.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    [InlineData(50 * 24 * 60 * 60)] // 50 days, past what a .NET timer takes
    public async Task ARealTimeGuardNoTimerCanArm_FailsTheStart(int seconds)
    {
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(
            () => AsyncResponseTestHarness.StartAsync(options => options.RealTimeGuard = TimeSpan.FromSeconds(seconds)));

        Assert.Contains(nameof(AsyncResponseTestHarnessOptions.RealTimeGuard), refused.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------------------------------------
    // Hosted services the test registers.

    /// <summary>Before, a harness only made the two plain calls, so a service relying on the others passed here and failed deployed.</summary>
    [Fact]
    public async Task HostedServices_GetTheCallsTheGenericHostMakes_InItsOrder()
    {
        var calls = new ConcurrentQueue<string>();
        var harness = await AsyncResponseTestHarness.StartAsync(options => options.ConfigureServices = services =>
        {
            services.AddSingleton<IHostedService>(new RecordingService("a", calls));
            services.AddSingleton<IHostedService>(new RecordingService("b", calls));
        });
        Assert.Equal(["a starting", "b starting", "a start", "b start", "a started", "b started"], calls.ToArray());
        calls.Clear();

        await harness.DisposeAsync();

        Assert.Equal(["b stopping", "a stopping", "b stop", "a stop", "b stopped", "a stopped"], calls.ToArray());
    }

    /// <summary>Before, nothing ran the validation: the harness started on options that keep a real host from starting.</summary>
    [Fact]
    public async Task OptionsValidatedOnStart_FailTheHarness_BeforeAnythingStarts()
    {
        var calls = new ConcurrentQueue<string>();

        var refused = await Assert.ThrowsAsync<OptionsValidationException>(() => AsyncResponseTestHarness.StartAsync(
            options => options.ConfigureServices = services =>
            {
                services.AddSingleton<IHostedService>(new RecordingService("a", calls));
                services.AddOptions<PollerOptions>()
                    .Validate(poller => poller.IntervalSeconds > 0, "the polling interval must be positive")
                    .ValidateOnStart();
            }));

        Assert.Contains("the polling interval must be positive", refused.Message, StringComparison.Ordinal);
        Assert.Empty(calls);
    }

    /// <summary>
    /// A background service whose ExecuteAsync throws stops a real host. Before, nothing in the harness read
    /// that task, and the test passed. A restart replaces the service, not the failure.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABackgroundServiceThatFails_IsNamedByATimedOutWait_AndByTheDisposal(bool restarted)
    {
        var incarnation = 0;
        var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = TimeSpan.FromMilliseconds(200);
            options.ConfigureServices = services => services.AddSingleton<IHostedService>(new Poller(fails: ++incarnation == 1));
        });
        var poller = Assert.Single(harness.Engine.Services.GetServices<IHostedService>().OfType<Poller>());
        await WaitUntilAsync(() => poller.ExecuteTask is { IsCompleted: true }, "the poller never failed");
        if (restarted)
            await harness.Engine.SimulateRestartAsync();

        var wait = await Assert.ThrowsAsync<TimeoutException>(() => harness.Attach("no such run").WaitForFinishedAsync());
        Assert.Contains("cannot reach its queue", wait.Message, StringComparison.Ordinal);

        var disposal = await Assert.ThrowsAsync<InvalidOperationException>(() => harness.DisposeAsync().AsTask());
        Assert.Contains(nameof(Poller), disposal.Message, StringComparison.Ordinal);
        Assert.Equal("the poller cannot reach its queue", disposal.InnerException?.Message);

        // Reported once, and the harness is down: disposing it again is quiet.
        await harness.DisposeAsync();
    }

    // ---------------------------------------------------------------------------------------------
    // Harness.

    /// <summary>A flow body, written in the test that drives it.</summary>
    public delegate Task FlowBody(IDurableFlowContext flow, IServiceProvider services);

    /// <summary>The flow bodies of one test, by the name a run is started with.</summary>
    public sealed class FlowBodies : Dictionary<string, FlowBody>;

    public sealed record RunInput(string Body);

    public sealed class ScriptedFlow(FlowBodies _bodies, IServiceProvider _services) : IDurableFlow<RunInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, RunInput input) => _bodies[input.Body](flow, _services);
    }

    public interface IScriptedJob
    {
        Task RunAsync();
    }

    /// <summary>A plain worker job with the body its test gives it.</summary>
    public sealed class ScriptedJob(Func<IServiceProvider, Task> _body, IServiceProvider _services) : IScriptedJob
    {
        public Task RunAsync() => _body(_services);
    }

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

    /// <summary>Holds the save that completes a step, like a store with real latency.</summary>
    private sealed class GatedResultStore(IFlowStateStore inner, Gate _saving) : DurableFlowContextTestSupport.DelegatingFlowStateStore(inner)
    {
        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (state.Steps is { } steps && steps.Values.Any(static step => step.Completed))
                await _saving.PassAsync();

            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }

    /// <summary>Holds the job inside its Waiting notification.</summary>
    private sealed class GatedObserver(Gate _observing) : IDurableFlowExecutionObserver
    {
        public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step) => new(_observing.PassAsync());
    }

    public sealed class PollerOptions
    {
        public int IntervalSeconds { get; set; }
    }

    /// <summary>Fails at once, or runs until it is stopped.</summary>
    private sealed class Poller(bool fails) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (fails)
                throw new InvalidOperationException("the poller cannot reach its queue");

            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
    }

    /// <summary>Records every call a host makes to it.</summary>
    private sealed class RecordingService(string _name, ConcurrentQueue<string> _calls) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => Record("starting");

        public Task StartAsync(CancellationToken cancellationToken) => Record("start");

        public Task StartedAsync(CancellationToken cancellationToken) => Record("started");

        public Task StoppingAsync(CancellationToken cancellationToken) => Record("stopping");

        public Task StopAsync(CancellationToken cancellationToken) => Record("stop");

        public Task StoppedAsync(CancellationToken cancellationToken) => Record("stopped");

        private Task Record(string call)
        {
            _calls.Enqueue($"{_name} {call}");
            return Task.CompletedTask;
        }
    }

    private static OperationResult Done() => new() { Status = OperationStatus.Completed };

    private static Task<FlowTestHarness> StartAsync(
        FlowBodies flows,
        Action<AsyncResponseTestHarnessOptions>? configure = null,
        Func<IServiceProvider, Task>? job = null)
        => FlowTestHarness.StartAsync(options =>
        {
            options.ConfigureAsyncResponse = builder =>
            {
                builder.Services.AddSingleton(flows);
                if (job is not null)
                    builder.Services.AddSingleton<IScriptedJob>(services => new ScriptedJob(job, services));
                builder.WithDurableFlow<ScriptedFlow, RunInput>();
            };
            configure?.Invoke(options);
        });

    private static Task<FlowRunHandle> RunAsync(FlowTestHarness harness, string body, string? flowId = null)
        => harness.StartFlowAsync<ScriptedFlow, RunInput>(new RunInput(body), flowId);

    /// <summary>
    /// The clock may leave <paramref name="from"/> (by more than <paramref name="tolerance"/>) only after a
    /// settle has spent its whole grace on the job that is still running. The harness counts that before it
    /// lets the clock go, so whichever is seen first tells which happened first.
    /// </summary>
    private static async Task AssertTheClockWaitsAsync(FlowTestHarness harness, DateTimeOffset from, TimeSpan tolerance = default)
    {
        await WaitUntilAsync(
            () => harness.Clock.GetUtcNow() - from > tolerance || harness.Engine.SettleBudgetLapses > 0,
            "the clock neither moved nor did the settle give up");

        Assert.True(
            harness.Engine.SettleBudgetLapses > 0,
            $"the clock moved by {harness.Clock.GetUtcNow() - from} under code that was still running");
    }

    /// <summary>
    /// A few turns of the harness's own polling loops, so that what follows happens while they look. Only
    /// the old code's failure depends on it: the settle, for one, compared the armed timers from look to look.
    /// </summary>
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
