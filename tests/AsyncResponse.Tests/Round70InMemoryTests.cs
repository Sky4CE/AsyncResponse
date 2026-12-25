using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The in-memory transport and channel: what a waiting flow holds up, what a stop leaves behind, who may
/// publish before the workers run, and where a response goes whose wait is just being given up.
/// </summary>
public sealed class Round70InMemoryTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    // ----- a flow that waits does not hold up the queue -----

    [Fact]
    public async Task WhileAFlowWaitsForItsAnswer_JobsAndOtherFlowsRun()
    {
        var mailed = NewSignal();
        await using var app = await App.StartAsync(new Script
        {
            Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
            Jobs = { ["mail"] = _ => { mailed.SetResult(); return Task.CompletedTask; } }
        });

        await app.StartFlowAsync("asks", "first");
        var first = await app.AskedByAsync("first");
        await app.EnqueueAsync("mail");
        await app.StartFlowAsync("asks", "second");
        await mailed.Task.WaitAsync(HangGuard);
        var second = await app.AskedByAsync("second");

        await app.AnswerAsync(second);
        await app.FinishedAsync("second");
        await app.AnswerAsync(first);
        await app.FinishedAsync("first");
    }

    [Fact]
    public async Task AFlowMayWaitForAJobOfItsOwnApplication()
    {
        await using var app = await App.StartAsync(new Script
        {
            Flows = { ["asks"] = (flow, app) => app.AskAsync(flow, _ => app.EnqueueAsync("answer")) },
            Jobs = { ["answer"] = async app => await app.AnswerAsync(await app.AskedByAsync("run")) }
        });

        await app.StartFlowAsync("asks", "run");

        await app.FinishedAsync("run");
    }

    /// <summary>
    /// A job runs in the context of the code that enqueued it. Where that is another job, the flow it starts
    /// has to give away its own place among the workers, and not that job's.
    /// </summary>
    [Fact]
    public async Task AFlowThatAJobStarted_GivesItsOwnPlaceAway()
    {
        var mailed = NewSignal();
        await using var app = await App.StartAsync(new Script
        {
            Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
            Jobs =
            {
                ["start a flow"] = app => app.StartFlowAsync("asks", "run"),
                ["mail"] = _ => { mailed.SetResult(); return Task.CompletedTask; }
            }
        });

        await app.EnqueueAsync("start a flow");
        var question = await app.AskedByAsync("run");
        await app.EnqueueAsync("mail");

        await mailed.Task.WaitAsync(HangGuard);
        await app.AnswerAsync(question);
        await app.FinishedAsync("run");
    }

    /// <summary>While the host stops as well: the transport goes on with its jobs until all of them have ended.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFlowThatHasItsAnswer_GoesOnWhenTheRunningJobHasEnded(bool hostStops)
    {
        var working = new Gate();
        var order = new ConcurrentQueue<string>();
        await using var app = await App.StartAsync(new Script
        {
            Flows =
            {
                ["asks"] = async (flow, app) =>
                {
                    await app.AskAsync(flow);
                    order.Enqueue("the flow went on");
                }
            },
            Jobs =
            {
                ["works"] = async _ =>
                {
                    await working.PassAsync();
                    order.Enqueue("the job ended");
                }
            }
        });
        await app.StartFlowAsync("asks", "run");
        var question = await app.AskedByAsync("run");
        await app.EnqueueAsync("works");
        await working.Entered;
        var stop = Task.CompletedTask;
        if (hostStops)
        {
            app.Host.StopApplication();
            stop = app.Workers.StopAsync(CancellationToken.None);
        }

        await app.AnswerAsync(question);
        await app.UntilAsync(() => app.Transport.CountPlaces().Wanted == 1 || !order.IsEmpty, "the flow never wanted to go on");
        working.Open();

        await app.FinishedAsync("run");
        await stop.WaitAsync(HangGuard);
        Assert.Equal(["the job ended", "the flow went on"], order);
    }

    /// <summary>
    /// The workers beside a waiting flow are all there for others, and they run side by side even if a job never
    /// gives its thread away.
    /// </summary>
    [Fact]
    public async Task BesideAWaitingFlow_AsManyJobsRunAtOnceAsThereAreWorkers()
    {
        using var together = new Barrier(2);
        var met = new ConcurrentQueue<bool>();
        await using var app = await App.StartAsync(
            new Script
            {
                Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
                Jobs =
                {
                    ["blocks"] = _ =>
                    {
                        met.Enqueue(together.SignalAndWait(HangGuard));
                        return Task.CompletedTask;
                    }
                }
            },
            options => options.WorkerCount = 2);
        await app.StartFlowAsync("asks", "run");
        var question = await app.AskedByAsync("run");

        await app.EnqueueAsync("blocks");
        await app.EnqueueAsync("blocks");

        await app.UntilAsync(() => met.Count == 2, "the two jobs never ended");
        Assert.Equal([true, true], met);
        await app.AnswerAsync(question);
        await app.FinishedAsync("run");
    }

    /// <summary>
    /// A run whose turn does not come in five minutes makes way, and goes on through the queue. That one is full: the
    /// wake-up is held past it, or refused where nothing may be, and then the attempt is repeated. Either way
    /// the run goes on once the worker is free, and its request is not sent again.
    /// </summary>
    [Theory]
    [InlineData(4096)]
    [InlineData(0)]
    public async Task ARunWhoseTurnDoesNotCome_IsNotLost_WhenTheQueueIsFull(int overflow)
    {
        var clock = new VirtualTimeProvider();
        var working = new Gate();
        var order = new ConcurrentQueue<string>();
        await using var app = await App.StartAsync(
            new Script
            {
                Flows =
                {
                    ["asks"] = async (flow, app) =>
                    {
                        await app.AskAsync(flow, _ => { order.Enqueue("the request"); return Task.CompletedTask; });
                        order.Enqueue("the flow went on");
                    }
                },
                Jobs =
                {
                    ["works"] = async _ =>
                    {
                        await working.PassAsync();
                        order.Enqueue("the job ended");
                    },
                    ["mail"] = _ => { order.Enqueue("mail"); return Task.CompletedTask; }
                }
            },
            options =>
            {
                options.QueueCapacity = 1;
                options.InJobOverflowCapacity = overflow;
            },
            clock: clock,
            flows: options =>
            {
                // No timer of the lease within the time that passes here.
                options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
            });
        await app.StartFlowAsync("asks", "run");
        var question = await app.AskedByAsync("run");
        await app.EnqueueAsync("works");
        await working.Entered;
        await app.EnqueueAsync("mail");
        await app.AnswerAsync(question);
        await app.UntilAsync(() => app.Transport.CountPlaces().Wanted == 1, "the flow never wanted to go on");

        // The limit starts a moment after the run has asked for its turn.
        await app.UntilAsync(() => clock.NextTimerDueAtFor(EngineGuardTimers.Owner) == clock.GetUtcNow() + DurableFlowContext.TurnLimit, "the limit never started");
        clock.Advance(DurableFlowContext.TurnLimit);
        if (overflow > 0)
        {
            // Its old delivery has to be over too, or the wake-up finds the run still taken, and the mail goes first.
            await app.UntilAsync(() => app.Transport is { OverflowDepth: 1, OutstandingJobs: 3 }, "the run never made way");
        }
        else
        {
            await app.UntilAsync(() => app.Transport.BackingOffJobs == 1, "the run was never refused");
            await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, app.Transport.Options.RetryBaseDelay);
            clock.Advance(app.Transport.Options.RetryBaseDelay);
            await app.UntilAsync(() => app.Transport.CountPlaces().Wanted == 1, "the next attempt never came");
        }

        working.Open();
        await app.UntilAsync(() => app.Transport.OutstandingJobs == 0, "a job never ended");
        Assert.Equal(["the request", "the job ended", "the flow went on", "mail"], order);
        await app.FinishedAsync("run");
    }

    /// <summary>What the flows wait for may be a job behind them in the queue, so waits never hold it up.</summary>
    [Fact]
    public async Task PastMaxWaitingJobs_TheQueueGoesOn_AndTheOperatorHearsOfIt()
    {
        var order = new ConcurrentQueue<string>();
        await using var app = await App.StartAsync(
            new Script
            {
                Flows =
                {
                    ["asks"] = async (flow, app) =>
                    {
                        await app.AskAsync(flow);
                        order.Enqueue($"{flow.FlowId} went on");
                    }
                },
                Jobs = { ["mail"] = _ => { order.Enqueue("mail"); return Task.CompletedTask; } }
            },
            options => options.MaxWaitingJobs = 1);
        await app.StartFlowAsync("asks", "first");
        var first = await app.AskedByAsync("first");
        await app.StartFlowAsync("asks", "second");
        var second = await app.AskedByAsync("second");

        await app.Log.WaitForAsync(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs));
        await app.EnqueueAsync("mail");
        await app.UntilAsync(() => order.Count == 1, "the queued job never ran");
        Assert.Equal(["mail"], order);

        await app.AnswerAsync(first);
        await app.FinishedAsync("first");
        await app.AnswerAsync(second);
        await app.FinishedAsync("second");
        Assert.Single(app.Log.Messages, message => message.Contains(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs), StringComparison.Ordinal));
    }

    /// <summary>With a limit of 0 the application wants every wait to keep its worker. It is not told so at each of them.</summary>
    [Fact]
    public async Task WithMaxWaitingJobsZero_EveryWaitHoldsUpTheQueue_AndNothingIsLogged()
    {
        var order = new ConcurrentQueue<string>();
        await using var app = await App.StartAsync(
            new Script
            {
                Flows =
                {
                    ["asks"] = async (flow, app) =>
                    {
                        await app.AskAsync(flow);
                        order.Enqueue("the flow went on");
                    }
                },
                Jobs = { ["mail"] = _ => { order.Enqueue("mail"); return Task.CompletedTask; } }
            },
            options => options.MaxWaitingJobs = 0);
        await app.StartFlowAsync("asks", "run");
        var question = await app.AskedByAsync("run");
        await app.UntilAsync(() => app.Transport.CountPlaces().KeptByWaits == 1, "the flow never waited");
        await app.EnqueueAsync("mail");

        await app.AnswerAsync(question);

        await app.UntilAsync(() => order.Count == 2, "the queued job never ran");
        Assert.Equal(["the flow went on", "mail"], order);
        Assert.DoesNotContain(app.Log.Messages, message => message.Contains(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs), StringComparison.Ordinal));
    }

    /// <summary>
    /// An attempt can end while its job has no place: it gave up waiting for the lease of its run, or it had lost
    /// that lease when its wait was over, and did not wait for a place any more. The next attempt runs the
    /// application's code again, and not beside another job.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobWhoseAttemptEndedWithoutAPlace_TakesOneForTheNext(bool gaveItUpForGood)
    {
        var clock = new VirtualTimeProvider();
        var working = new Gate();
        var attempts = 0;
        await using var app = await App.StartAsync(
            new Script
            {
                Jobs =
                {
                    ["waits"] = async _ =>
                    {
                        if (Interlocked.Increment(ref attempts) > 1)
                            return;

                        var slot = DeliverySlot.Current!;
                        slot.Leave();
                        await working.Entered; // another job has the place now
                        if (gaveItUpForGood)
                            await slot.ReturnAsync(new CancellationToken(canceled: true));
                        throw new InvalidOperationException("the first attempt fails");
                    },
                    ["works"] = _ => working.PassAsync()
                }
            },
            clock: clock);
        await app.EnqueueAsync("waits");
        await app.EnqueueAsync("works");
        await app.UntilAsync(() => app.Transport.BackingOffJobs == 1, "the first attempt never failed");
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, app.Transport.Options.RetryBaseDelay);

        clock.Advance(app.Transport.Options.RetryBaseDelay);
        await app.UntilAsync(() => app.Transport.CountPlaces().Wanted == 1 || Volatile.Read(ref attempts) == 2, "the next attempt never came");
        Assert.Equal(1, attempts);

        working.Open();
        await app.UntilAsync(() => app.Transport.OutstandingJobs == 0, "a job never ended");
        Assert.Equal(2, attempts);
        await app.UntilAsync(() => app.Transport.Slots.Room == 1, "a place was lost");
    }

    /// <summary>
    /// A flow that waits in its place can fail there, when it has lost its lease. Its job sleeps in the backoff on
    /// the same worker, which is one and not two: the other is free.
    /// </summary>
    [Fact]
    public async Task AJobThatFailsWhileItWaitsInItsPlace_HoldsOneWorkerThroughItsBackoff()
    {
        await using var app = await App.StartAsync(
            new Script
            {
                Jobs =
                {
                    ["waits"] = _ =>
                    {
                        DeliverySlot.Current!.Leave();
                        throw new InvalidOperationException("the attempt fails");
                    }
                }
            },
            options =>
            {
                options.WorkerCount = 2;
                options.MaxWaitingJobs = 0;
            },
            clock: new VirtualTimeProvider());

        await app.EnqueueAsync("waits");
        await app.UntilAsync(() => app.Transport.BackingOffJobs == 1, "the attempt never failed");

        Assert.Equal(1, app.Transport.CountPlaces().HeldByWaits);
    }

    /// <summary>Jobs that wait in between, and jobs that publish others behind a queue that is full all the time.</summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(1, 2)]
    [InlineData(3, 2)]
    [InlineData(3, 256)]
    public async Task UnderLoad_EveryJobRunsOnce_AndNoMoreAtOnceThanThereAreWorkers(int workers, int maxWaiting)
    {
        const int publishers = 4;
        const int jobsEach = 150;
        var runs = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var running = 0;
        var most = 0;
        await using var app = await App.StartAsync(
            new Script
            {
                OtherJobs = async (app, name) =>
                {
                    Work(1);
                    var run = runs.AddOrUpdate(name, 1, static (_, count) => count + 1);
                    if (name.Length % 2 == 0)
                    {
                        var slot = DeliverySlot.Current!;
                        Work(-1);
                        slot.Leave();
                        await Task.Yield();
                        await slot.ReturnAsync(CancellationToken.None);
                        Work(1);
                    }

                    if (run == 1 && !name.EndsWith("+++", StringComparison.Ordinal))
                        await app.EnqueueAsync(name + "+");
                    Work(-1);
                }
            },
            options =>
            {
                options.WorkerCount = workers;
                options.MaxWaitingJobs = maxWaiting;
                options.QueueCapacity = 2;
            });

        await Task.WhenAll(Enumerable.Range(0, publishers).Select(publisher => Task.Run(async () =>
        {
            for (var job = 0; job < jobsEach; job++)
                await app.EnqueueAsync($"{publisher}/{job}");
        }))).WaitAsync(HangGuard);
        await app.Workers.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(publishers * jobsEach * 4, runs.Count); // each publishes "+", "++" and "+++" behind it
        Assert.All(runs.Values, count => Assert.Equal(1, count));
        Assert.InRange(most, 1, workers);
        Assert.Equal(0, app.Transport.OutstandingJobs);

        void Work(int by)
        {
            var now = Interlocked.Add(ref running, by);
            int seen;
            while (now > (seen = Volatile.Read(ref most)) && Interlocked.CompareExchange(ref most, now, seen) != seen)
            {
            }
        }
    }

    [Fact]
    public void MaxWaitingJobs_BelowZero_IsRefused()
    {
        var refused = Assert.Throws<InvalidOperationException>(() => new InMemoryWorkerTransport(
            Microsoft.Extensions.Options.Options.Create(new InMemoryWorkerTransportOptions { MaxWaitingJobs = -1 })));

        Assert.Contains(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs), refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The flow takes the only room in the queue and then waits. What was held back behind the full queue has
    /// nobody left whose end would bring it on.
    /// </summary>
    [Fact]
    public async Task AFollowUpHeldBackBehindAFlowThatWaits_StillRuns()
    {
        var ran = NewSignal();
        await using var app = await App.StartAsync(
            new Script
            {
                Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
                Jobs =
                {
                    ["page 1"] = async app =>
                    {
                        await app.StartFlowAsync("asks", "run");
                        await app.EnqueueAsync("page 2");
                    },
                    ["page 2"] = app => app.EnqueueAsync("page 3"),
                    ["page 3"] = _ => { ran.SetResult(); return Task.CompletedTask; }
                }
            },
            options => options.QueueCapacity = 1);

        await app.EnqueueAsync("page 1");
        var question = await app.AskedByAsync("run");

        await ran.Task.WaitAsync(HangGuard);
        await app.AnswerAsync(question);
        await app.FinishedAsync("run");
    }

    [Fact]
    public async Task AStop_WaitsForAFlowThatWaits_AndRunsTheQueuedJobsMeanwhile()
    {
        var mailed = NewSignal();
        await using var app = await App.StartAsync(new Script
        {
            Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
            Jobs = { ["mail"] = _ => { mailed.SetResult(); return Task.CompletedTask; } }
        });
        await app.StartFlowAsync("asks", "run");
        var question = await app.AskedByAsync("run");
        await app.EnqueueAsync("mail");

        var stop = app.Workers.StopAsync(CancellationToken.None);
        await mailed.Task.WaitAsync(HangGuard);
        Assert.False(stop.IsCompleted, "the stop did not wait for the flow that waits");

        await app.AnswerAsync(question);
        await stop.WaitAsync(HangGuard);
        await app.FinishedAsync("run");
        Assert.Equal(0, app.Transport.OutstandingJobs);
    }

    // ----- what a stop leaves behind -----

    /// <summary>
    /// One job runs and does not end, two are queued, and one is held back behind the full queue. When the stop
    /// may wait no longer, nothing will ever run them, and nobody else knows that they were accepted.
    /// </summary>
    [Fact]
    public async Task JobsThatAStopLeavesUnstarted_AreReportedOnce_AndCountedAsDropped()
    {
        var working = new Gate();
        var mailed = 0;
        var script = new Script
        {
            Jobs =
            {
                ["works"] = async app =>
                {
                    for (var mail = 0; mail < 3; mail++)
                        await app.EnqueueAsync("mail");
                    await working.PassAsync();
                },
                ["mail"] = _ => { Interlocked.Increment(ref mailed); return Task.CompletedTask; }
            }
        };
        using var outcomes = new WorkerOutcomes();
        await using var app = await App.StartAsync(script, options => options.QueueCapacity = 2);
        await app.EnqueueAsync("works");
        await working.Entered;

        await app.StopAtOnceAsync();

        var report = Assert.Single(app.Log.Entries, entry => entry.Message.Contains("never started", StringComparison.Ordinal)).Message;
        Assert.Contains("2 job(s) queued", report, StringComparison.Ordinal);
        Assert.Contains("1 follow-up job(s) held back", report, StringComparison.Ordinal);
        Assert.Contains("1 job(s) running", report, StringComparison.Ordinal);
        Assert.Equal(["dropped", "dropped", "dropped"], outcomes.Seen);

        // Dropped means dropped: they do not run after all when the running job ends, and no job joins them.
        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => app.EnqueueAsync("mail").WaitAsync(HangGuard));
        working.Open();
        await app.UntilAsync(() => app.Transport.OutstandingJobs == 0, "the running job never ended");
        await app.StopAtOnceAsync();
        Assert.Equal(0, mailed);
        Assert.Single(app.Log.Messages, message => message.Contains("never started", StringComparison.Ordinal));
    }

    /// <summary>It is told so: it could not know otherwise that nobody makes the room it waits for any more.</summary>
    [Fact]
    public async Task APublisherThatStillWaitsForRoom_WhenAStopMayWaitNoLonger_IsRefused()
    {
        var working = new Gate();
        await using var app = await App.StartAsync(
            new Script { Jobs = { ["works"] = _ => working.PassAsync(), ["mail"] = _ => Task.CompletedTask } },
            options => options.QueueCapacity = 1);
        await app.EnqueueAsync("works");
        await working.Entered;
        await app.EnqueueAsync("mail");
        var waiting = app.EnqueueAsync("mail");
        Assert.False(waiting.IsCompleted);

        await app.StopAtOnceAsync();

        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => waiting.WaitAsync(HangGuard));
        Assert.Contains("1 job(s) queued", Assert.Single(app.Log.Messages, message => message.Contains("never started", StringComparison.Ordinal)), StringComparison.Ordinal);
        working.Open();
    }

    [Fact]
    public async Task AStopThatDrainsTheQueue_ReportsNothing()
    {
        var mailed = 0;
        await using var app = await App.StartAsync(new Script
        {
            Jobs = { ["mail"] = _ => { Interlocked.Increment(ref mailed); return Task.CompletedTask; } }
        });
        for (var mail = 0; mail < 3; mail++)
            await app.EnqueueAsync("mail");

        await app.Workers.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(3, mailed);
        Assert.DoesNotContain(app.Log.Messages, message => message.Contains("never started", StringComparison.Ordinal));
    }

    // ----- publishing before the workers run -----

    public enum Publish
    {
        Now,
        Delayed,
        FromAPredicate
    }

    /// <summary>
    /// Resumes what the last process left behind, and so comes first among the hosted services. It is started
    /// before the workers are, so the room it would wait for never comes, and with it the host's start.
    /// </summary>
    private sealed class Reviver(IServiceProvider services, Publish publish, int jobs) : IHostedService
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            for (var job = 0; job < jobs; job++)
            {
                switch (publish)
                {
                    case Publish.Now:
                        await Builder.EnqueueWorkerAsync<IScriptedJobs>(scripted => scripted.RunAsync("revive"), CancellationToken.None);
                        break;
                    case Publish.Delayed:
                        await Builder.EnqueueWorkerAsync<IScriptedJobs>(scripted => scripted.RunAsync("revive"), TimeSpan.FromHours(1), CancellationToken.None);
                        break;
                    default:
                        await Builder.For<Answer>()
                            .Until(async _ =>
                            {
                                await Builder.EnqueueWorkerAsync<IScriptedJobs>(scripted => scripted.RunAsync("revive"), CancellationToken.None);
                                return true;
                            })
                            .WaitAsync(context => services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer(), context.CorrelationId));
                        break;
                }
            }
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        private IAsyncResponseBuilder Builder => services.GetRequiredService<IAsyncResponseBuilder>();
    }

    [Theory]
    [InlineData(Publish.Now)]
    [InlineData(Publish.Delayed)]
    [InlineData(Publish.FromAPredicate)]
    public async Task AServiceThatPublishesMoreThanFits_BeforeTheWorkersStart_FailsTheStart_AndSaysWhy(Publish publish)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostedService>(provider => new Reviver(provider, publish, jobs: 3));
        App.AddTo(services, new Script { Jobs = { ["revive"] = _ => Task.CompletedTask } }, options =>
        {
            options.QueueCapacity = 2;
            options.DelayedJobCapacity = 2;
        });
        await using var provider = services.BuildServiceProvider();
        var clock = new VirtualTimeProvider();
        provider.GetRequiredService<InMemoryWorkerTransport>().WorkerStartClock = clock;

        var starting = StartInOrderAsync(provider);
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, InMemoryWorkerTransport.WorkerStartLimit);
        clock.Advance(InMemoryWorkerTransport.WorkerStartLimit);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => starting);

        Assert.Contains(publish == Publish.Delayed ? "DelayedJobCapacity = 2" : "QueueCapacity = 2", refused.Message, StringComparison.Ordinal);
        Assert.Contains("hosted service", refused.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(nameof(IScriptedJobs), refused.Message, StringComparison.Ordinal);
    }

    /// <summary>What a host does with its services: one after the other, in the order of their registration.</summary>
    private static async Task StartInOrderAsync(IServiceProvider provider)
    {
        foreach (var service in provider.GetServices<IHostedService>())
            await service.StartAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    /// <summary>
    /// A background service that is started first finds the queue full before the workers run as well. But the
    /// host does not wait for it: they start beside it, and make the room, however long their jobs take.
    /// </summary>
    [Fact]
    public async Task APublisherThatTheStartDoesNotWaitFor_GetsItsRoomOnceTheWorkersRun()
    {
        var clock = new VirtualTimeProvider();
        var working = new Gate();
        var ran = 0;
        await using var app = await App.StartAsync(
            new Script { Jobs = { ["works"] = async _ => { await working.PassAsync(); Interlocked.Increment(ref ran); } } },
            options => options.QueueCapacity = 1,
            started: false);
        app.Transport.WorkerStartClock = clock;
        var publishing = Task.WhenAll(Enumerable.Range(0, 4).Select(_ => app.EnqueueAsync("works")));
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, InMemoryWorkerTransport.WorkerStartLimit);

        // One job runs, one is queued, and two publishers still wait when the limit would have been over.
        await app.Workers.StartAsync(CancellationToken.None);
        await working.Entered;
        clock.Advance(InMemoryWorkerTransport.WorkerStartLimit);
        Assert.False(publishing.IsCompleted, "a publisher did not wait for room");

        working.Open();
        await publishing.WaitAsync(HangGuard);
        await app.UntilAsync(() => ran == 4, "a job was lost");
    }

    /// <summary>What fits is taken before the workers run, and once they do a publisher waits for room as ever.</summary>
    [Fact]
    public async Task WhatFits_IsTakenBeforeTheWorkersStart_AndLaterAPublisherWaitsForRoom()
    {
        var working = new Gate();
        var ran = 0;
        await using var app = await App.StartAsync(
            new Script { Jobs = { ["works"] = async _ => { await working.PassAsync(); Interlocked.Increment(ref ran); } } },
            options => options.QueueCapacity = 2,
            started: false);
        await app.EnqueueAsync("works");
        await app.EnqueueAsync("works");
        await app.Workers.StartAsync(CancellationToken.None);
        await working.Entered;
        await app.EnqueueAsync("works");

        var waiting = app.EnqueueAsync("works");
        Assert.False(waiting.IsCompleted, "the publisher did not wait for room");

        working.Open();
        await waiting.WaitAsync(HangGuard);
        await app.UntilAsync(() => ran == 4, "a job was lost");
    }

    // ----- a response whose wait is just being given up -----

    public enum Signal
    {
        Response,
        RawResponse,
        Failure
    }

    /// <summary>
    /// The publisher has looked up who waits. Then a flow execution that has lost its lease gives its wait up and
    /// leaves the registration for the answer. (Another wait on the same id holds the publisher between the two.)
    /// </summary>
    [Theory]
    [InlineData(Signal.Response)]
    [InlineData(Signal.RawResponse)]
    [InlineData(Signal.Failure)]
    public async Task ASignalThatMeetsAWaitGivenUpForRecovery_ReachesItsRegistration(Signal signal)
    {
        using var publisher = new Halt();
        await using var waits = new Waits();
        await using var first = await waits.WaitAsync(_ => { publisher.Pass(); return true; });
        var leaving = await waits.WaitForRecoveryAsync();
        var publish = Task.Run(() => waits.PublishAsync(signal, "the answer", publisher.Pass));
        publisher.WaitUntilThere();

        await GiveUpAsync(leaving);
        publisher.LetGo();
        await publish.WaitAsync(HangGuard);

        Assert.Equal(["the answer"], waits.Recovered);
        Assert.Equal(0, await waits.RegistrationsAsync());
        Assert.True(leaving.ResponseTask.IsCanceled);
    }

    /// <summary>The next execution of the flow waits for the same id already: the answer is its, and not recovery's.</summary>
    [Theory]
    [InlineData(Signal.Response)]
    [InlineData(Signal.RawResponse)]
    [InlineData(Signal.Failure)]
    public async Task ASignalThatMeetsAWaitGivenUpForRecovery_GoesToTheWaitThatHasTakenOver(Signal signal)
    {
        using var publisher = new Halt();
        await using var waits = new Waits();
        await using var first = await waits.WaitAsync(_ => { publisher.Pass(); return true; });
        var leaving = await waits.WaitForRecoveryAsync();
        var publish = Task.Run(() => waits.PublishAsync(signal, "the answer", publisher.Pass));
        publisher.WaitUntilThere();

        await GiveUpAsync(leaving);
        await using var next = await waits.WaitForRecoveryAsync();
        publisher.LetGo();
        await publish.WaitAsync(HangGuard);

        var received = signal is Signal.Failure
            ? (await Assert.ThrowsAsync<Exception>(() => next.ResponseTask.WaitAsync(HangGuard))).Message
            : (await next.ResponseTask.WaitAsync(HangGuard)).Text;
        Assert.Equal("the answer", received);
        Assert.Empty(waits.Recovered);
    }

    /// <summary>
    /// A wait that goes on has the message by now. It is not handed to it once more because another one could not
    /// take it.
    /// </summary>
    [Fact]
    public async Task AMessageThatMeetsAWaitGivenUpForRecovery_ReachesTheOthersOnce()
    {
        using var publisher = new Halt();
        var looks = 0;
        await using var waits = new Waits();
        await using var staying = await waits.WaitAsync(answer =>
        {
            looks++;
            publisher.Pass();
            return answer.Text == "the answer";
        });
        var leaving = await waits.WaitForRecoveryAsync();
        var publish = Task.Run(() => waits.PublishAsync(Signal.Response, "progress"));
        publisher.WaitUntilThere();

        await GiveUpAsync(leaving);
        publisher.LetGo();
        await publish.WaitAsync(HangGuard);

        Assert.Equal(1, looks);
        await waits.PublishAsync(Signal.Response, "the answer").WaitAsync(HangGuard);
        Assert.Equal("the answer", (await staying.ResponseTask.WaitAsync(HangGuard)).Text);
    }

    /// <summary>
    /// The predicate hangs on a progress message, and the answer is in line behind it when the wait is given up.
    /// The wait ends without it once its drain has taken too long, and the registration that stays is the
    /// answer's.
    /// </summary>
    [Theory]
    [InlineData(Signal.Response)]
    [InlineData(Signal.RawResponse)]
    [InlineData(Signal.Failure)]
    public async Task ASignalInLineBehindAPredicateThatHangs_ReachesTheRegistration_WhenTheWaitIsGivenUp(Signal signal)
    {
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource<bool>();
        await using var waits = new Waits(clock);
        var leaving = await waits.WaitForRecoveryAsync(_ => new ValueTask<bool>(never.Task));
        var progress = waits.PublishAsync(Signal.Response, "progress");
        var publish = waits.PublishAsync(signal, "the answer");

        var givingUp = GiveUpAsync(leaving);
        clock.Advance(new InMemoryAsyncResponseOptions().DisposalDrainTimeout);

        await givingUp.WaitAsync(HangGuard);
        await progress.WaitAsync(HangGuard);
        await publish.WaitAsync(HangGuard);
        Assert.Equal(["the answer"], waits.Recovered);
        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => leaving.ResponseTask);
    }

    /// <summary>
    /// Whenever it comes, a response reaches the wait or, once that has been given up, its registration. The
    /// predicate gives its thread away, so the end of the wait can fall into the middle of it.
    /// </summary>
    [Fact]
    public async Task AResponseAtTheMomentAWaitIsGivenUp_IsNeverLost()
    {
        var lost = 0;
        for (var round = 0; round < 300; round++)
        {
            await using var waits = new Waits();
            var leaving = await waits.WaitForRecoveryAsync(async _ => { await Task.Yield(); return true; });
            using var together = new Barrier(2);
            var publish = Task.Run(() => { together.SignalAndWait(); return waits.PublishAsync(Signal.Response, "the answer"); });
            var givingUp = Task.Run(() => { together.SignalAndWait(); return GiveUpAsync(leaving); });
            await Task.WhenAll(publish, givingUp).WaitAsync(HangGuard);

            if (!leaving.ResponseTask.IsCompletedSuccessfully && waits.Recovered.IsEmpty)
                lost++;
        }

        Assert.Equal(0, lost);
    }

    /// <summary>What comes after the answer is a late duplicate, and nobody's.</summary>
    [Fact]
    public async Task ASecondAnswerInLine_IsDropped_WithTheRegistrationGone()
    {
        var judging = new Gate();
        await using var waits = new Waits();
        await using var waiter = await waits.WaitForRecoveryAsync(async _ => { await judging.PassAsync(); return true; });
        var first = waits.PublishAsync(Signal.Response, "the answer");
        await judging.Entered;
        var second = waits.PublishAsync(Signal.Response, "the answer again");

        judging.Open();
        await Task.WhenAll(first, second).WaitAsync(HangGuard);

        Assert.Equal("the answer", (await waiter.ResponseTask.WaitAsync(HangGuard)).Text);
        Assert.Empty(waits.Recovered);
        Assert.Equal(0, await waits.RegistrationsAsync());
    }

    /// <summary>What a flow execution does with its wait when it has lost its lease.</summary>
    private static Task GiveUpAsync(IAsyncResponseWaiter<Answer> waiter)
        => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();

    // ----- helpers -----

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Text { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>What the flows and jobs of one test do, by the name they are started with.</summary>
    private sealed class Script
    {
        public Dictionary<string, Func<IDurableFlowContext, App, Task>> Flows { get; } = [];
        public Dictionary<string, Func<App, Task>> Jobs { get; } = [];

        /// <summary>What a job does whose name is not among <see cref="Jobs"/>.</summary>
        public Func<App, string, Task>? OtherJobs { get; init; }

        public App? App { get; set; }
    }

    private sealed class ScriptedFlow(Script script) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => script.Flows[input](flow, script.App!);
    }

    public interface IScriptedJobs
    {
        Task RunAsync(string name);
    }

    private sealed class ScriptedJobs(Script script) : IScriptedJobs
    {
        public Task RunAsync(string name)
            => script.Jobs.TryGetValue(name, out var job) ? job(script.App!) : script.OtherJobs!(script.App!, name);
    }

    /// <summary>A place where the code under test reports in, and waits until the test lets it go on.</summary>
    private sealed class Gate
    {
        private readonly TaskCompletionSource _entered = NewSignal();
        private readonly TaskCompletionSource _open = NewSignal();

        public Task Entered => _entered.Task.WaitAsync(HangGuard);

        public void Open() => _open.TrySetResult();

        public Task PassAsync()
        {
            _entered.TrySetResult();
            return _open.Task;
        }
    }

    /// <summary>The same for code that cannot await: its thread stops, once.</summary>
    private sealed class Halt : IDisposable
    {
        private readonly ManualResetEventSlim _there = new();
        private readonly ManualResetEventSlim _go = new();

        public void Pass()
        {
            _there.Set();
            Assert.True(_go.Wait(HangGuard), "the test never let it go on");
        }

        public void WaitUntilThere() => Assert.True(_there.Wait(HangGuard), "nobody came here");

        public void LetGo() => _go.Set();

        public void Dispose()
        {
            _there.Dispose();
            _go.Dispose();
        }
    }

    /// <summary>An exception whose message takes the time <paramref name="reading"/> takes.</summary>
    private sealed class SlowToRead(string message, Action? reading) : Exception
    {
        public override string Message
        {
            get
            {
                reading?.Invoke();
                return message;
            }
        }
    }

    /// <summary>An application on the in-memory channel, transport and flow store, with one worker unless told otherwise.</summary>
    private sealed class App : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _questions = new(StringComparer.Ordinal);

        private App(ServiceProvider services, CollectingLogger log, DurableFlowContextTestSupport.StoppingHost host)
        {
            Services = services;
            Log = log;
            Host = host;
            Transport = services.GetRequiredService<InMemoryWorkerTransport>();
            Transport.WatchPlaces();
            Workers = services.GetServices<IHostedService>().OfType<InMemoryWorkerHost>().Single();
        }

        public ServiceProvider Services { get; }

        /// <summary>What the workers log.</summary>
        public CollectingLogger Log { get; }

        public InMemoryWorkerTransport Transport { get; }

        public InMemoryWorkerHost Workers { get; }

        public DurableFlowContextTestSupport.StoppingHost Host { get; }

        public static void AddTo(IServiceCollection services, Script script, Action<InMemoryWorkerTransportOptions>? transport, Action<DurableFlowOptions>? flows = null)
        {
            services.AddSingleton(script);
            services.AddScoped<IScriptedJobs, ScriptedJobs>();
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryTransport(transport)
                .WithInMemoryDurableFlows(flows)
                .WithDurableFlow<ScriptedFlow, string>();
        }

        public static async Task<App> StartAsync(
            Script script, Action<InMemoryWorkerTransportOptions>? transport = null, TimeProvider? clock = null, bool started = true, Action<DurableFlowOptions>? flows = null)
        {
            var log = new CollectingLogger();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<ILogger<InMemoryWorkerHost>>(log.For<InMemoryWorkerHost>());
            if (clock is not null)
                services.AddSingleton(clock);
            var host = new DurableFlowContextTestSupport.StoppingHost();
            services.AddSingleton<IHostApplicationLifetime>(host);
            AddTo(services, script, transport, flows);
            var app = new App(services.BuildServiceProvider(), log, host);
            script.App = app;
            if (started)
                await app.Workers.StartAsync(CancellationToken.None);
            return app;
        }

        public Task EnqueueAsync(string job)
            => Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IScriptedJobs>(jobs => jobs.RunAsync(job));

        public Task StartFlowAsync(string flow, string id)
            => Services.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>(flow, id);

        /// <summary>For a flow: asks, and waits for the answer of the test.</summary>
        public Task<Answer> AskAsync(IDurableFlowContext flow, Func<string, Task>? also = null)
            => flow.AwaitStepAsync<Answer>("ask", async id =>
            {
                Question(flow.FlowId).TrySetResult(id);
                if (also is not null)
                    await also(id);
            });

        public Task<string> AskedByAsync(string flowId) => Question(flowId).Task.WaitAsync(HangGuard);

        public Task AnswerAsync(string question)
            => Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Text = "yes" }, question);

        public async Task<FlowState> StateAsync(string flowId)
            => (await Services.GetRequiredService<IDurableFlows>().GetStateAsync(flowId))!;

        public Task FinishedAsync(string flowId)
            => UntilAsync(async () => (await StateAsync(flowId)).Status == FlowRunStatus.Succeeded, $"flow '{flowId}' never succeeded");

        public Task UntilAsync(Func<bool> condition, string otherwise) => UntilAsync(() => Task.FromResult(condition()), otherwise);

        public async Task UntilAsync(Func<Task<bool>> condition, string otherwise)
        {
            var started = TimeProvider.System.GetTimestamp();
            while (!await condition())
            {
                Assert.True(TimeProvider.System.GetElapsedTime(started) < HangGuard, otherwise);
                await Task.Delay(5);
            }
        }

        /// <summary>A stop whose budget is used up once it has begun.</summary>
        public async Task StopAtOnceAsync()
        {
            using var budget = new CancellationTokenSource();
            var stop = Workers.StopAsync(budget.Token);
            await budget.CancelAsync();
            await stop.WaitAsync(HangGuard);
        }

        public async ValueTask DisposeAsync()
        {
            await StopAtOnceAsync();
            await Services.DisposeAsync();
        }

        private TaskCompletionSource<string> Question(string flowId)
            => _questions.GetOrAdd(flowId, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    /// <summary>The outcomes the worker-job counter got from this test's own flow: the meter is one for all tests.</summary>
    private sealed class WorkerOutcomes : IDisposable
    {
        private readonly AsyncLocal<bool> _thisFlow = new() { Value = true };
        private readonly ConcurrentQueue<string?> _seen = new();
        private readonly MeterListener _listener;

        public WorkerOutcomes()
        {
            _listener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.worker.jobs")
                        listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (!_thisFlow.Value)
                    return;

                foreach (var tag in tags)
                {
                    for (var i = 0; tag.Key == "outcome" && i < value; i++)
                        _seen.Enqueue(tag.Value as string);
                }
            });
            _listener.Start();
        }

        public string?[] Seen => [.. _seen];

        public void Dispose() => _listener.Dispose();
    }

    public interface IRecoveryTarget
    {
        Task ResumeAsync(Answer answer);

        Task FailAsync(Exception exception);
    }

    /// <summary>Waits on one correlation id of the in-memory channel, and what recovery made of their responses.</summary>
    private sealed class Waits : IAsyncDisposable, IRecoveryTarget
    {
        private const string CorrelationId = "round70";
        private readonly ServiceProvider _services;

        public Waits(TimeProvider? clock = null)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            if (clock is not null)
                services.AddSingleton(clock);
            services.AddSingleton<IRecoveryTarget>(this);
            services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();
            _services = services.BuildServiceProvider();
        }

        public ConcurrentQueue<string?> Recovered { get; } = new();

        public Task<IAsyncResponseWaiter<Answer>> WaitAsync(Func<Answer, bool> until)
            => _services.GetRequiredService<IAsyncResponseSubscriber>()
                .CreateResponseWaiter<Answer>(CorrelationId, answer => new ValueTask<bool>(until(answer)), TimeSpan.FromMinutes(5));

        public Task<IAsyncResponseWaiter<Answer>> WaitForRecoveryAsync(Func<Answer, ValueTask<bool>>? until = null)
            => _services.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter(
                CorrelationId,
                Call(nameof(IRecoveryTarget.ResumeAsync), PlaceholderType.Payload),
                Call(nameof(IRecoveryTarget.FailAsync), PlaceholderType.Exception),
                until,
                TimeSpan.FromMinutes(5));

        /// <param name="signal">What is published.</param>
        /// <param name="text">The answer's text, or the failure's message.</param>
        /// <param name="reading">Runs where the publisher reads that message, before a wait gets it.</param>
        public Task PublishAsync(Signal signal, string text, Action? reading = null)
            => signal switch
            {
                Signal.Response => _services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer { Text = text }, CorrelationId),
                Signal.RawResponse => _services.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync($$"""{"Text":"{{text}}"}""", CorrelationId),
                _ => _services.GetRequiredService<IAsyncResponsePublisher>().SetException(new SlowToRead(text, reading), CorrelationId)
            };

        public async Task<int> RegistrationsAsync()
            => (await _services.GetRequiredService<IRecoveryStateStore>().GetAllAsync(CorrelationId)).Count;

        public Task ResumeAsync(Answer answer)
        {
            Recovered.Enqueue(answer.Text);
            return Task.CompletedTask;
        }

        public Task FailAsync(Exception exception)
        {
            Recovered.Enqueue(exception.Message);
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => _services.DisposeAsync();

        private static ReflectionCallDto Call(string method, PlaceholderType parameter) => new()
        {
            ServiceInterfaceFullName = typeof(IRecoveryTarget).FullName!,
            MethodName = method,
            Params = [CallbackParam.ForPlaceholder(parameter)]
        };
    }
}
