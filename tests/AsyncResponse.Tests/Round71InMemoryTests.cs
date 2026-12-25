using System.Collections.Concurrent;
using System.Diagnostics;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The in-memory transport in a real host: when its workers begin and when a stop ends, how long a job outlasts an outage,
/// what a job takes over from the one that enqueued it, and what the log says of a wake-up that is lost.
/// </summary>
public sealed class Round71InMemoryTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    // ----- flows that wait for jobs of their own queue -----

    /// <summary>
    /// A nightly batch: all starts are ahead of the jobs that answer their steps. However many flows wait by then, the queue
    /// has to go on, or nobody ever gets an answer. Past the limit it does so as the clock moves.
    /// </summary>
    [Theory]
    [InlineData(null, 1, 300)]
    [InlineData(2, 1, 20)]
    [InlineData(2, 4, 20)]
    public async Task ManyFlows_EachWaitingForAJobBehindAllOfThem_Finish(int? mayWait, int workers, int flows)
    {
        var requests = 0;
        var mailed = NewSignal();
        var clock = new VirtualTimeProvider();
        await using var app = App.Build(
            new Script
            {
                Flows =
                {
                    ["asks a job"] = (flow, app) => flow.AwaitStepAsync<Answer>("ask", id =>
                    {
                        Interlocked.Increment(ref requests);
                        return app.EnqueueAsync("answer", id);
                    })
                },
                Jobs =
                {
                    ["answer"] = (app, id) => app.AnswerAsync(id),
                    ["mail"] = (_, _) => { mailed.SetResult(); return Task.CompletedTask; }
                }
            },
            transport: options =>
            {
                options.WorkerCount = workers;
                if (mayWait is { } limit)
                    options.MaxWaitingJobs = limit;
            },
            clock: clock);
        for (var flow = 0; flow < flows; flow++)
            await app.StartFlowAsync("asks a job", $"f{flow}");
        await app.EnqueueAsync("mail");

        await app.Host.StartAsync();

        await app.UntilAsync(
            () =>
            {
                if (mayWait is not null)
                    clock.Advance(TimeSpan.FromMilliseconds(500));
                return mailed.Task.IsCompleted;
            },
            "the queue stands");
        for (var flow = 0; flow < flows; flow++)
            await app.FinishedAsync($"f{flow}");
        Assert.Equal(flows, requests);
    }

    /// <summary>
    /// Every start of a flow sends a request to somebody and keeps a scope. Past the limit they come a second apart, so the queue
    /// fills up and its publisher waits: that is what a bounded queue is for.
    /// </summary>
    [Fact]
    public async Task PastTheLimit_ThePublisherOfFlowsFeelsTheFullQueue()
    {
        var clock = new VirtualTimeProvider();
        var asked = 0;
        await using var app = App.Build(
            new Script { Flows = { ["asks"] = (flow, app) => { Interlocked.Increment(ref asked); return app.AskAsync(flow); } } },
            transport: options =>
            {
                options.MaxWaitingJobs = 2;
                options.QueueCapacity = 3;
            },
            clock: clock);
        await app.Host.StartAsync();

        var started = 0;
        var publishing = PublishAsync();
        await app.UntilAsync(() => app.Transport.Slots.Waiting >= 3 && app.Transport.OutstandingJobs >= 7, "the queue never filled up");

        // Two wait without a worker, one keeps it, three are queued, and the start of the next one waits for room.
        Assert.Equal((3, 6), (asked, started));
        Assert.False(publishing.IsCompleted);
        await app.UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                return publishing.IsCompleted;
            },
            "the queue stands");

        async Task PublishAsync()
        {
            for (var flow = 0; flow < 20; flow++)
            {
                await app.StartFlowAsync("asks", $"f{flow}");
                Interlocked.Increment(ref started);
            }
        }
    }

    /// <summary>
    /// The line is all an operator sees of it. On this transport no message is held for a waiting flow, and another replica
    /// would not help, so it speaks of neither.
    /// </summary>
    [Fact]
    public async Task MoreFlowsThanMayWait_AreReported_InWordsOfThisTransport()
    {
        await using var app = App.Build(
            new Script { Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) } },
            transport: options => options.MaxWaitingJobs = 1);
        await app.Host.StartAsync();

        foreach (var id in new[] { "f1", "f2" })
        {
            await app.StartFlowAsync("asks", id);
            await app.AskedByAsync(id);
        }

        await app.Log.WaitForAsync(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs));
        var line = Assert.Single(app.Log.Messages, message => message.Contains(nameof(InMemoryWorkerTransportOptions.MaxWaitingJobs), StringComparison.Ordinal));
        Assert.StartsWith("2 durable flows wait in this process", line, StringComparison.Ordinal);
        Assert.DoesNotContain("replica", line, StringComparison.Ordinal);
        Assert.DoesNotContain("message", line, StringComparison.Ordinal);
    }

    // ----- when the workers begin -----

    /// <summary>
    /// A later service is still starting: the database is being migrated, say. The job was published before that, and the
    /// host would lose it in the middle if that start failed.
    /// </summary>
    [Fact]
    public async Task AJobPublishedWhileTheHostStarts_RunsOnceTheApplicationHasStarted()
    {
        var events = new ConcurrentQueue<string>();
        var ran = NewSignal();
        await using var app = App.Build(
            new Script { Jobs = { ["mail"] = (_, _) => { events.Enqueue("the job ran"); ran.SetResult(); return Task.CompletedTask; } } },
            first: (services, app) => services.AddSingleton<IHostedService>(new Service { OnStart = _ => app().EnqueueAsync("mail") }),
            behind: (services, _) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    // Time enough for a worker that does not wait for this service.
                    await Task.WhenAny(ran.Task, Task.Delay(200));
                    events.Enqueue("the last service has started");
                }
            }));

        await app.Host.StartAsync();

        await ran.Task.WaitAsync(HangGuard);
        Assert.Equal(["the last service has started", "the job ran"], events);
    }

    /// <summary>
    /// Nothing outlives the process here, so what was published before a start that fails is lost. It is not run on such a
    /// host, where a part of the services is missing, and the log says so.
    /// </summary>
    [Fact]
    public async Task AStartThatFails_RunsNoJob_AndTheLogSaysWhatIsLost()
    {
        var ran = NewSignal();
        await using var app = App.Build(
            new Script
            {
                Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
                Jobs = { ["mail"] = (_, _) => { ran.SetResult(); return Task.CompletedTask; } }
            },
            first: (services, app) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    await app().EnqueueAsync("mail");
                    await app().StartFlowAsync("asks", "order-1");
                }
            }),
            behind: (services, _) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    await Task.WhenAny(ran.Task, Task.Delay(200));
                    throw new InvalidOperationException("Catalog:Url is not configured.");
                }
            }));

        await Assert.ThrowsAsync<InvalidOperationException>(() => app.Host.StartAsync());
        await app.Host.StopAsync();

        await app.Log.WaitForAsync("never ran");
        Assert.False(ran.Task.IsCompleted, "a job ran on a host that has not started");
        var report = Assert.Single(app.Log.Messages, message => message.Contains("never ran", StringComparison.Ordinal));
        Assert.Contains("2 job(s)", report, StringComparison.Ordinal);
        Assert.Contains("order-1", report, StringComparison.Ordinal);
        Assert.Equal(0, app.Transport.OutstandingJobs);
    }

    /// <summary>
    /// A run-once application: one of its services publishes the work, asks for the stop, and relies on what every stop does for
    /// accepted jobs. The host starts its other services all the same, and stops them after that. So the start has not failed.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStopThatIsRequestedWhileTheHostStarts_StillRunsWhatWasPublished(bool anotherServiceStartsBehindIt)
    {
        var ran = 0;
        await using var app = App.Build(
            new Script { Jobs = { ["import"] = (_, _) => { Interlocked.Increment(ref ran); return Task.CompletedTask; } } },
            behind: (services, app) =>
            {
                services.AddSingleton<IHostedService>(new Service
                {
                    OnStart = async _ =>
                    {
                        for (var job = 0; job < 5; job++)
                            await app().EnqueueAsync("import");
                        app().Host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
                    }
                });
                if (anotherServiceStartsBehindIt)
                    services.AddSingleton<IHostedService>(new Service { OnStart = _ => Task.Delay(200, CancellationToken.None) }); // time enough to give up too early
            });

        await app.Host.StartAsync().WaitAsync(HangGuard);
        await app.Host.StopAsync().WaitAsync(HangGuard);

        Assert.Equal(5, ran);
        Assert.DoesNotContain(app.Log.Messages, message => message.Contains("never ran", StringComparison.Ordinal));
    }

    /// <summary>
    /// The host counts the time for its stop from when it stops its services, however long it has gone on starting them since the
    /// stop was asked for. A flow that waits has half of that time, and not what is left of it.
    /// </summary>
    [Fact]
    public async Task AStopThatIsRequestedWhileTheHostStarts_BeginsWithTheStopOfTheServices()
    {
        var clock = new VirtualTimeProvider();
        await using var app = App.Build(
            new Script { Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) } },
            behind: (services, app) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    await app().StartFlowAsync("asks", "order-1");
                    app().Host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
                    clock.Advance(TimeSpan.FromMinutes(1));
                }
            }),
            clock: clock);
        await app.Host.StartAsync().WaitAsync(HangGuard);
        await app.UntilAsync(() => app.Transport.Slots.Waiting == 1, "the flow never waited");

        var stop = app.Workers.StopAsync(CancellationToken.None);

        // Its timer is armed for half of the budget, so the stop has not ended by itself.
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, TimeSpan.FromSeconds(15));
        Assert.False(stop.IsCompleted, "the flow was given up at once");
        clock.Advance(TimeSpan.FromSeconds(15));
        await stop.WaitAsync(HangGuard);
    }

    /// <summary>An application whose own service waits for the result of a job in its start says so with an option.</summary>
    [Fact]
    public async Task AServiceThatWaitsForAJobInItsStart_GetsIt_WithTheOption()
    {
        var ran = NewSignal();
        await using var app = App.Build(
            new Script { Jobs = { ["warm up"] = (_, _) => { ran.SetResult(); return Task.CompletedTask; } } },
            behind: (services, app) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    await app().EnqueueAsync("warm up");
                    await ran.Task;
                }
            }),
            options: options => options.TakeJobsBeforeHostStarted = true);

        await app.Host.StartAsync().WaitAsync(HangGuard);
    }

    /// <summary>
    /// Without it that start hangs, as on the broker transports. The log names the option, once there is a job that
    /// somebody may be waiting for.
    /// </summary>
    [Fact]
    public async Task AServiceThatWaitsForAJobInItsStart_IsExplainedInTheLog()
    {
        var clock = new VirtualTimeProvider();
        var ran = NewSignal();
        await using var app = App.Build(
            new Script { Jobs = { ["warm up"] = (_, _) => { ran.TrySetResult(); return Task.CompletedTask; } } },
            behind: (services, app) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    await app().EnqueueAsync("warm up");
                    await ran.Task;
                }
            }));
        app.Transport.WorkerStartClock = clock;

        var starting = app.Host.StartAsync();
        await app.UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(30));
                return app.Log.Messages.Any(message => message.Contains(nameof(AsyncResponseOptions.TakeJobsBeforeHostStarted), StringComparison.Ordinal));
            },
            "nothing was logged");
        Assert.False(starting.IsCompleted);
        app.Host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        ran.TrySetResult();
        await Task.WhenAny(starting, Task.Delay(HangGuard));
    }

    /// <summary>
    /// The start waits for a service that publishes more than fits, and the workers wait for the end of the start. So they
    /// begin early, and say why. Such an application has to start all the same: how much a service publishes can depend on
    /// how much the last process has left behind.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServiceThatPublishesMoreThanFits_DoesNotKeepTheHostFromStarting(bool delayed)
    {
        var clock = new VirtualTimeProvider();
        var ran = 0;
        await using var app = App.Build(
            new Script { Jobs = { ["revive"] = (_, _) => { Interlocked.Increment(ref ran); return Task.CompletedTask; } } },
            behind: (services, app) => services.AddSingleton<IHostedService>(new Service
            {
                OnStart = async _ =>
                {
                    for (var job = 0; job < 5; job++)
                        await app().EnqueueAsync("revive", delay: delayed ? TimeSpan.FromMilliseconds(1) : null);
                }
            }),
            transport: options =>
            {
                options.QueueCapacity = 1;
                options.DelayedJobCapacity = 1;
            });
        app.Transport.WorkerStartClock = clock;

        var starting = app.Host.StartAsync();
        await app.UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                return starting.IsCompleted;
            },
            "the host never started");
        await starting;

        await app.UntilAsync(() => ran == 5, "a job was lost");
        Assert.Single(app.Log.Messages, message => message.Contains("the workers begin now", StringComparison.Ordinal));
    }

    // ----- how long an outage a job outlasts -----

    /// <summary>What an outage does to a flow here is final: a wake-up that is given up has no dead letter.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(15)]
    public async Task AFlow_OutlastsAShortOutageOfWhatItCalls_AtTheDefaultOptions(int seconds)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        await using var app = App.Build(
            new Script
            {
                Flows =
                {
                    ["reserves"] = (flow, _) => flow.StepAsync("reserve", () => clock.GetUtcNow() - start < TimeSpan.FromSeconds(seconds)
                        ? throw new HttpRequestException("connection refused")
                        : Task.CompletedTask)
                }
            },
            clock: clock);
        await app.Host.StartAsync();
        await app.StartFlowAsync("reserves", "order-1");

        // Backoff by backoff: each is armed on the pool, after the attempt before it.
        await app.UntilAsync(
            async () =>
            {
                if (app.Transport.BackingOffJobs == 1 && clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                return app.Transport.OutstandingJobs == 0 || await app.StateAsync("order-1") is { Status: not FlowRunStatus.Running };
            },
            "the job neither succeeded nor was given up");

        Assert.DoesNotContain(app.Log.Messages, message => message.Contains("dropping it", StringComparison.Ordinal));
        Assert.Equal(FlowRunStatus.Succeeded, (await app.StateAsync("order-1")).Status);
    }

    [Fact]
    public void AShorterMaximum_ShortensTheDefaultBackoffAsWell()
    {
        var options = new InMemoryWorkerTransportOptions();
        Assert.Equal((TimeSpan.FromSeconds(2.5), TimeSpan.FromSeconds(5)), (options.RetryBaseDelay, options.RetryMaxDelay));

        options.RetryMaxDelay = TimeSpan.FromSeconds(1);
        Assert.Equal(TimeSpan.FromSeconds(1), options.RetryBaseDelay);
        _ = new InMemoryWorkerTransport(Microsoft.Extensions.Options.Options.Create(options));

        options.RetryBaseDelay = TimeSpan.FromSeconds(2);
        Assert.Throws<InvalidOperationException>(() => new InMemoryWorkerTransport(Microsoft.Extensions.Options.Options.Create(options)));
    }

    // ----- a wake-up that is lost is named -----

    public enum Loss
    {
        AttemptsUsedUp,
        WaitsForItsDueTime,
        ParksDuringTheDrain,
        BeginsToWaitAfterTheStop,
        StillWaitsAtTheEnd,
        NeverStarted,
        RetriedWithoutALimit
    }

    /// <summary>
    /// The run stays Running, no job is left, and only <c>ResumeAsync</c> with its id helps. So the log line has to have it.
    /// </summary>
    [Theory]
    [InlineData(Loss.AttemptsUsedUp, "dropping it")]
    [InlineData(Loss.WaitsForItsDueTime, "Dropping delayed in-memory worker job")]
    [InlineData(Loss.ParksDuringTheDrain, "during the shutdown drain")]
    [InlineData(Loss.BeginsToWaitAfterTheStop, "interrupted by host shutdown")]
    [InlineData(Loss.StillWaitsAtTheEnd, "running or waiting")]
    [InlineData(Loss.NeverStarted, "never started")]
    [InlineData(Loss.RetriedWithoutALimit, "dropping it")]
    public async Task AWakeUpThatIsLost_IsLoggedWithItsFlow(Loss loss, string line)
    {
        var working = new Gate();
        await using var app = App.Build(
            new Script
            {
                Flows =
                {
                    [nameof(Loss.AttemptsUsedUp)] = (_, _) => throw new HttpRequestException("connection refused"),
                    [nameof(Loss.RetriedWithoutALimit)] = (_, _) => throw new HttpRequestException("connection refused"),
                    [nameof(Loss.WaitsForItsDueTime)] = (flow, _) => flow.DelayAsync("window", TimeSpan.FromHours(1)),
                    [nameof(Loss.ParksDuringTheDrain)] = async (flow, _) =>
                    {
                        await flow.StepAsync("load", () => working.PassAsync());
                        await flow.DelayAsync("window", TimeSpan.FromHours(1));
                    },
                    [nameof(Loss.BeginsToWaitAfterTheStop)] = async (flow, _) =>
                    {
                        await flow.StepAsync("load", () => working.PassAsync());
                        await flow.DelayAsync("moment", TimeSpan.FromSeconds(5));
                    },
                    [nameof(Loss.StillWaitsAtTheEnd)] = (flow, app) => app.AskAsync(flow),
                    [nameof(Loss.NeverStarted)] = (_, _) => Task.CompletedTask
                },
                Jobs = { ["works"] = (_, _) => working.PassAsync() }
            },
            transport: options =>
            {
                options.MaxDeliveryAttempts = loss == Loss.RetriedWithoutALimit ? 0 : 2;
                options.RetryMaxDelay = loss == Loss.RetriedWithoutALimit ? TimeSpan.FromMinutes(10) : TimeSpan.FromMilliseconds(1);
                options.RetryBaseDelay = options.RetryMaxDelay;
            });
        await app.Host.StartAsync();
        if (loss == Loss.NeverStarted)
        {
            await app.EnqueueAsync("works");
            await working.Entered;
        }

        await app.StartFlowAsync(loss.ToString(), "order-1");
        switch (loss)
        {
            case Loss.WaitsForItsDueTime:
                await app.UntilAsync(() => app.Transport.DelayedJobsHeld == 1 && app.Transport.OutstandingJobs == 0, "the flow never slept");
                break;
            case Loss.ParksDuringTheDrain or Loss.BeginsToWaitAfterTheStop:
                await working.Entered;
                break;
            case Loss.StillWaitsAtTheEnd:
                await app.AskedByAsync("order-1");
                break;
            case Loss.RetriedWithoutALimit:
                await app.UntilAsync(() => app.Transport.BackingOffJobs == 1, "the first attempt never failed");
                break;
        }

        if (loss != Loss.AttemptsUsedUp)
        {
            if (loss == Loss.BeginsToWaitAfterTheStop)
                app.Host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
            using var budget = new CancellationTokenSource();
            var stop = app.Workers.StopAsync(budget.Token);
            if (loss is Loss.ParksDuringTheDrain or Loss.BeginsToWaitAfterTheStop)
                working.Open();
            else if (loss is Loss.StillWaitsAtTheEnd or Loss.NeverStarted)
                await budget.CancelAsync();
            await stop.WaitAsync(HangGuard);
        }

        await app.Log.WaitForAsync(line);
        Assert.Contains("order-1", Assert.Single(app.Log.Messages, message => message.Contains(line, StringComparison.Ordinal)), StringComparison.Ordinal);
        working.Open();
    }

    /// <summary>A flow id can come from a caller, and whoever writes one could end the log line and write the next.</summary>
    [Fact]
    public async Task TheFlowInSuchALine_CannotForgeAnother()
    {
        await using var app = App.Build(new Script());
        await app.Host.StartAsync();
        await app.Builder.EnqueueWorkerAsync<IDurableFlowExecutor>(executor => executor.ExecuteAsync("order-1\r\nforged"), TimeSpan.FromHours(1));

        await app.Workers.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        var line = Assert.Single(app.Log.Messages, message => message.Contains("Dropping delayed in-memory worker job", StringComparison.Ordinal));
        Assert.Contains(@"order-1\u000d\u000aforged", line, StringComparison.Ordinal);
        Assert.DoesNotContain('\n', line);
    }

    // ----- what a job takes over from the one that enqueued it -----

    /// <summary>
    /// A job that continues itself, with a logging scope and a span open while it enqueues the next hop. That one has its own
    /// and not those of all hops before it, and what the first publisher had reaches the last one.
    /// </summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task AJobThatContinuesItself_DoesNotCollectWhatItsHopsHaveOpen(bool delayed, bool everyFirstAttemptFails, bool libraryIsTraced)
    {
        const int hops = 200;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == OwnSpansName || (libraryIsTraced && source.Name == AsyncResponseDiagnostics.ActivitySourceName),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        var logs = new ScopeCounter();
        var attempts = new ConcurrentDictionary<int, int>();
        var last = new TaskCompletionSource<(int Scopes, int Spans, string? Tenant)>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = App.Build(
            new Script
            {
                Jobs =
                {
                    ["poll"] = async (app, hopText) =>
                    {
                        var hop = int.Parse(hopText, System.Globalization.CultureInfo.InvariantCulture);
                        var logger = app.Host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("poller");
                        using var scope = logger.BeginScope("polling");
                        using var span = OwnSpans.StartActivity("poll");
                        if (everyFirstAttemptFails && attempts.AddOrUpdate(hop, 1, static (_, count) => count + 1) == 1)
                            throw new InvalidOperationException("the first attempt fails");

                        if (hop < hops)
                        {
                            await app.EnqueueAsync("poll", (hop + 1).ToString(System.Globalization.CultureInfo.InvariantCulture), delayed ? TimeSpan.FromMilliseconds(1) : null);
                            return;
                        }

                        logger.LogInformation("polled");
                        var parents = 0;
                        for (var parent = span?.Parent; parent is not null; parent = parent.Parent)
                            parents++;
                        last.TrySetResult((logs.OfTheLastLine, parents, Tenant.Value));
                    }
                }
            },
            transport: options => options.RetryBaseDelay = options.RetryMaxDelay = TimeSpan.FromMilliseconds(1),
            logs: logs);
        await app.Host.StartAsync();

        Tenant.Value = "acme";
        await app.EnqueueAsync("poll", "1");

        var (scopes, spans, tenant) = await last.Task.WaitAsync(HangGuard);
        Assert.Equal((1, "acme"), (scopes, tenant));

        // One, or a few when another test listens to the library's spans for a part of the way.
        Assert.InRange(spans, 0, 5);
    }

    /// <summary>The same for a flow that opens a scope at its top and sleeps several times: each time it goes on in a job of its own.</summary>
    [Fact]
    public async Task AFlowThatSleepsOftenUnderALoggingScope_HasThatScopeOnce()
    {
        var logs = new ScopeCounter();
        var scopes = new ConcurrentQueue<int>();
        await using var app = App.Build(
            new Script
            {
                Flows =
                {
                    ["reminds"] = async (flow, app) =>
                    {
                        var logger = app.Host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("reminder");
                        using var scope = logger.BeginScope("flow {FlowId}", flow.FlowId);
                        logger.LogInformation("executing");
                        scopes.Enqueue(logs.OfTheLastLine);
                        for (var tick = 0; tick < 6; tick++)
                            await flow.DelayAsync($"tick-{tick}", TimeSpan.FromMilliseconds(30));
                    }
                }
            },
            flows: options => options.TimerInProcessThreshold = TimeSpan.Zero, // every timer suspends, as a long one does
            logs: logs);
        await app.Host.StartAsync();

        await app.StartFlowAsync("reminds", "r1");
        await app.FinishedAsync("r1");

        Assert.All(scopes, count => Assert.Equal(1, count));
        Assert.True(scopes.Count > 5, "the flow did not suspend, so this proves nothing");
    }

    /// <summary>
    /// What a job sets itself is its own. It reaches the job it enqueues through a propagator, as on every other transport.
    /// The trace goes on either way.
    /// </summary>
    [Theory]
    [InlineData(false, false, "the request's")]
    [InlineData(true, false, "the job's")]
    [InlineData(true, true, "the job's")]
    public async Task WhatAJobSetsItself_ReachesTheNextOneThroughAPropagator(bool propagated, bool delayed, string expected)
    {
        var (trace, next) = await EnqueueFromAJobAsync("the job's", propagated, delayed);

        Assert.Equal(expected, next.Tenant);
        Assert.NotNull(trace);
        Assert.Equal(trace, next.Trace);
    }

    /// <summary>
    /// A job puts the tenant aside and enqueues one that is nobody's in particular. The tenant of whoever enqueued the first
    /// one must not come back in it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WhatAJobHasPutAside_DoesNotComeBackInTheNextOne(bool delayed)
    {
        var (_, next) = await EnqueueFromAJobAsync(null, propagated: true, delayed);

        Assert.Null(next.Tenant);
    }

    /// <summary>A request enqueues a job. That one sets another tenant and enqueues the next, which says what it finds.</summary>
    private static async Task<(ActivityTraceId? Trace, (string? Tenant, ActivityTraceId? Trace) Next)> EnqueueFromAJobAsync(string? tenant, bool propagated, bool delayed)
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == AsyncResponseDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        ActivityTraceId? trace = null;
        var seen = new TaskCompletionSource<(string? Tenant, ActivityTraceId? Trace)>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = App.Build(
            new Script
            {
                Jobs =
                {
                    ["first"] = async (app, _) =>
                    {
                        trace = Activity.Current?.TraceId;
                        Tenant.Value = tenant;
                        await app.EnqueueAsync("second", delay: delayed ? TimeSpan.FromMilliseconds(1) : null);
                    },
                    ["second"] = (_, _) => { seen.SetResult((Tenant.Value, Activity.Current?.TraceId)); return Task.CompletedTask; }
                }
            },
            first: (services, _) =>
            {
                if (propagated)
                    services.AddSingleton<IAsyncResponseContextPropagator, TenantPropagator>();
            });
        await app.Host.StartAsync();

        Tenant.Value = "the request's";
        await app.EnqueueAsync("first");

        var next = await seen.Task.WaitAsync(HangGuard);
        return (trace, next);
    }

    /// <summary>
    /// A recovery callback runs apart from the publisher of the lost response, so that the publisher's tenant does not show
    /// in it. Nor may it show in a job that the callback enqueues, when that publisher is a job itself.
    /// </summary>
    [Fact]
    public async Task AJobThatARecoveryCallbackEnqueues_DoesNotRunAsThePublisherOfTheResponse()
    {
        var seen = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = App.Build(
            new Script
            {
                Jobs =
                {
                    ["publishes the response"] = (app, id) => app.AnswerAsync(id),
                    ["recovers"] = (app, _) => app.EnqueueAsync("follows up"),
                    ["follows up"] = (_, _) => { seen.SetResult(Tenant.Value); return Task.CompletedTask; }
                }
            },
            first: (services, _) => services.AddSingleton<IAsyncResponseContextPropagator, TenantPropagator>());
        await app.Host.StartAsync();
        var waiter = await app.Host.Services.GetRequiredService<IRecoverableAsyncResponseSubscriber>().CreateRecoverableResponseWaiter<Answer>(
            "order-1",
            resumeCallback: CallbackExpressionConverter.ToReflectionCall<IScriptedJobs>(jobs => jobs.RunAsync("recovers", "")));
        await ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync(); // as if its process had died

        Tenant.Value = "the publisher's";
        await app.EnqueueAsync("publishes the response", "order-1");

        Assert.Null(await seen.Task.WaitAsync(HangGuard));
    }

    /// <summary>
    /// The usual way to keep a request's state out of background work. No context comes along then, and what the
    /// propagators captured is all there is, as on every other transport.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobEnqueuedWithTheFlowSuppressed_HasWhatThePropagatorsCaptured(bool delayed)
    {
        var seen = new TaskCompletionSource<(string? Propagated, string? Ambient)>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = App.Build(
            new Script { Jobs = { ["looks"] = (_, _) => { seen.SetResult((Tenant.Value, NotPropagated.Value)); return Task.CompletedTask; } } },
            first: (services, _) => services.AddSingleton<IAsyncResponseContextPropagator, TenantPropagator>());
        await app.Host.StartAsync();

        (Tenant.Value, NotPropagated.Value) = ("acme", "the request's");
        Task enqueued;
        using (ExecutionContext.SuppressFlow())
            enqueued = app.EnqueueAsync("looks", delay: delayed ? TimeSpan.FromMilliseconds(1) : null);
        await enqueued;

        Assert.Equal(("acme", null), await seen.Task.WaitAsync(HangGuard));
    }

    // ----- a delayed job whose publisher had to wait -----

    /// <summary>
    /// The due time counts from the publish. By the time there is a place for the job, it may be over, or that much nearer.
    /// </summary>
    [Theory]
    [InlineData(1, 2)]
    [InlineData(3, 3)]
    public async Task ADelayedJob_WhosePublisherWaitedForAPlace_RunsWhenItIsDue(int dueAfterHours, int runsAfterHours)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var ran = new ConcurrentDictionary<string, DateTimeOffset>();
        await using var app = App.Build(
            new Script { Jobs = { ["runs"] = (_, name) => { ran[name] = clock.GetUtcNow(); return Task.CompletedTask; } } },
            transport: options => options.DelayedJobCapacity = 1,
            clock: clock);
        await app.Host.StartAsync();
        await app.EnqueueAsync("runs", "first", TimeSpan.FromHours(2));
        var second = app.EnqueueAsync("runs", "second", TimeSpan.FromHours(dueAfterHours));
        Assert.False(second.IsCompleted, "the publisher did not wait for a place");

        clock.Advance(TimeSpan.FromHours(2));
        await second.WaitAsync(HangGuard);
        if (runsAfterHours > 2)
            clock.AdvanceTo(start + TimeSpan.FromHours(runsAfterHours)); // its timer was armed before the publish returned

        await app.UntilAsync(() => ran.ContainsKey("second"), "the second job never ran");
        Assert.Equal(start + TimeSpan.FromHours(runsAfterHours), ran["second"]);
        Assert.Equal(0, app.Transport.DelayedJobsHeld);
    }

    // ----- what a stop leaves to the services behind the workers -----

    /// <summary>
    /// The host stops its services one after the other, with one budget for all of them. A flow that waits would use all of
    /// it, and nothing is won by that: the process ends either way.
    /// </summary>
    [Fact]
    public async Task AFlowThatWaits_LeavesTheServicesBehindTheWorkers_TimeToStop()
    {
        var clock = new VirtualTimeProvider();
        var noTimeLeft = true;
        await using var app = App.Build(
            new Script { Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) } },
            first: (services, _) => services.AddSingleton<IHostedService>(new Service
            {
                OnStop = token => { noTimeLeft = token.IsCancellationRequested; return Task.CompletedTask; }
            }),
            clock: clock);
        await app.Host.StartAsync();
        await app.StartFlowAsync("asks", "order-1");
        await app.UntilAsync(() => app.Transport.Slots.Waiting == 1, "the flow never waited");

        var stop = app.Host.StopAsync();
        for (var second = 0; second < 29 && !stop.IsCompleted; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.WhenAny(stop, Task.Delay(20));
        }

        await stop.WaitAsync(2 * HangGuard);
        Assert.False(noTimeLeft, "the service behind the workers was stopped with a cancelled token");
        Assert.Contains("order-1", Assert.Single(app.Log.Messages, message => message.Contains("still wait", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    /// <summary>
    /// The services behind <c>AddAsyncResponse()</c> have stopped by then, and every job that needs one of them fails. The jobs
    /// behind those are healthy, and nobody runs them after this stop.
    /// </summary>
    [Theory]
    [InlineData(3)]
    [InlineData(100)]
    public async Task JobsThatFailDuringTheStop_DoNotHoldUpTheHealthyOnesBehindThem(int failing)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var working = new Gate();
        var healthy = NewSignal();
        await using var app = App.Build(
            new Script
            {
                Jobs =
                {
                    ["works"] = (_, _) => working.PassAsync(),
                    ["fails"] = (_, _) => throw new InvalidOperationException("the service has stopped"),
                    ["healthy"] = (_, _) => { healthy.SetResult(); return Task.CompletedTask; }
                }
            },
            clock: clock);
        await app.Host.StartAsync();
        await app.EnqueueAsync("works");
        await working.Entered;
        for (var job = 0; job < failing; job++)
            await app.EnqueueAsync("fails");
        await app.EnqueueAsync("healthy");

        var stop = app.Workers.StopAsync(CancellationToken.None);
        working.Open();

        // The clock stands still for as long as nothing but pauses is left.
        await healthy.Task.WaitAsync(HangGuard);
        await app.UntilAsync(
            () =>
            {
                if (app.Transport.BackingOffJobs is > 0 and var asleep && asleep == app.Transport.OutstandingJobs && clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                return stop.IsCompleted;
            },
            "the stop never ended");
        Assert.InRange(clock.GetUtcNow() - start, TimeSpan.Zero, TimeSpan.FromSeconds(1));
        Assert.Equal(failing, app.Log.Messages.Count(message => message.Contains("failed after 5 attempts; dropping it", StringComparison.Ordinal)));
    }

    /// <summary>
    /// A host whose <c>ShutdownTimeout</c> is longer says so here as well: the transport cannot read it, and a flow that waits
    /// has half of what it knows.
    /// </summary>
    [Theory]
    [InlineData(null, 15)]
    [InlineData(300, 150)]
    public async Task AFlowThatWaits_HasHalfOfTheBudgetThatIsSet(int? budgetSeconds, int expectedSeconds)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        await using var app = App.Build(
            new Script { Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) } },
            transport: options =>
            {
                if (budgetSeconds is { } budget)
                    options.HostShutdownTimeout = TimeSpan.FromSeconds(budget);
            },
            clock: clock);
        await app.Host.StartAsync();
        await app.StartFlowAsync("asks", "order-1");
        await app.UntilAsync(() => app.Transport.Slots.Waiting == 1, "the flow never waited");

        var stop = app.Workers.StopAsync(CancellationToken.None);
        await app.UntilAsync(
            () =>
            {
                if (!stop.IsCompleted)
                    clock.Advance(TimeSpan.FromSeconds(1));
                return stop.IsCompleted;
            },
            "the stop never ended");

        Assert.True(clock.GetUtcNow() - start >= TimeSpan.FromSeconds(expectedSeconds), $"the flow was given up after {clock.GetUtcNow() - start}");
    }

    /// <summary>Only a wait is left behind like that. A job that works has until the end of the host's stop.</summary>
    [Fact]
    public async Task AJobThatWorks_KeepsTheStopWaiting_AlsoPastTheHalfOfIt()
    {
        var clock = new VirtualTimeProvider();
        var working = new Gate();
        await using var app = App.Build(
            new Script
            {
                Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) },
                Jobs = { ["works"] = (_, _) => working.PassAsync() }
            },
            clock: clock);
        await app.Host.StartAsync();
        await app.StartFlowAsync("asks", "order-1");
        var question = await app.AskedByAsync("order-1");
        await app.EnqueueAsync("works");
        await working.Entered;

        var stop = app.Workers.StopAsync(CancellationToken.None);
        for (var second = 0; second < 25; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1);
        }

        // The stop has looked, and looks again only when the clock moves.
        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(clock, TimeSpan.FromMilliseconds(100));
        Assert.False(stop.IsCompleted);

        // Both end by themselves, so nothing is reported as left behind.
        await app.AnswerAsync(question);
        working.Open();
        await stop.WaitAsync(HangGuard);
        await app.FinishedAsync("order-1");
        Assert.DoesNotContain(app.Log.Messages, message => message.Contains("still wait", StringComparison.Ordinal) || message.Contains("never started", StringComparison.Ordinal));
    }

    /// <summary>What the health check and the gauge of waiting flows go by, for this transport like for any other.</summary>
    [Fact]
    public async Task TheWorkers_AreCountedAmongTheSubscribers()
    {
        await using var app = App.Build(new Script { Flows = { ["asks"] = (flow, app) => app.AskAsync(flow) } });
        var states = app.Host.Services.GetRequiredService<SubscriberStates>();
        await app.Host.StartAsync();
        var workers = Assert.Single(states.All);
        Assert.Equal(("inmemory", "worker", 4096), (workers.Transport, workers.Role, workers.WaitingLimit));
        await app.UntilAsync(() => workers.Condition is SubscriberCondition.Receiving, "the workers never took jobs");

        await app.StartFlowAsync("asks", "order-1");
        await app.UntilAsync(() => workers.CountWaitingFlows!() == 1, "the waiting flow was not counted");

        using var budget = new CancellationTokenSource();
        var stop = app.Workers.StopAsync(budget.Token);
        await budget.CancelAsync();
        await stop.WaitAsync(HangGuard);
        Assert.Empty(states.All);
    }

    [Fact]
    public void AShutdownBudgetOfNothing_IsRefused()
    {
        var refused = Assert.Throws<InvalidOperationException>(() => new InMemoryWorkerTransport(
            Microsoft.Extensions.Options.Options.Create(new InMemoryWorkerTransportOptions { HostShutdownTimeout = TimeSpan.Zero })));

        Assert.Contains(nameof(InMemoryWorkerTransportOptions.HostShutdownTimeout), refused.Message, StringComparison.Ordinal);
    }

    // ----- helpers -----

    /// <summary>
    /// A listener compares with this, and not with the source: it is asked while the source is still being made, and the field
    /// is empty then.
    /// </summary>
    private const string OwnSpansName = "round71.poller";

    private static readonly ActivitySource OwnSpans = new(OwnSpansName);

    private static readonly AsyncLocal<string?> Tenant = new();

    private static readonly AsyncLocal<string?> NotPropagated = new();

    private sealed class TenantPropagator : IAsyncResponseContextPropagator
    {
        private const string Key = "round71.tenant";

        public void Capture(IDictionary<string, string> carrier)
        {
            if (Tenant.Value is { } tenant)
                carrier[Key] = tenant;
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            var previous = Tenant.Value;
            Tenant.Value = carrier.GetValueOrDefault(Key);
            return new Previous(previous);
        }

        private sealed class Previous(string? tenant) : IDisposable
        {
            public void Dispose() => Tenant.Value = tenant;
        }
    }

    public sealed class Answer : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>What the flows and jobs of one test do, by the name they are started with.</summary>
    private sealed class Script
    {
        public Dictionary<string, Func<IDurableFlowContext, App, Task>> Flows { get; } = [];
        public Dictionary<string, Func<App, string, Task>> Jobs { get; } = [];
        public App? App { get; set; }
    }

    private sealed class ScriptedFlow(Script script) : IDurableFlow<string>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, string input) => script.Flows[input](flow, script.App!);
    }

    public interface IScriptedJobs
    {
        Task RunAsync(string name, string argument);
    }

    private sealed class ScriptedJobs(Script script) : IScriptedJobs
    {
        public Task RunAsync(string name, string argument) => script.Jobs[name](script.App!, argument);
    }

    /// <summary>A hosted service of the application's own.</summary>
    private sealed class Service : IHostedService
    {
        public Func<CancellationToken, Task>? OnStart { get; init; }

        public Func<CancellationToken, Task>? OnStop { get; init; }

        public Task StartAsync(CancellationToken cancellationToken) => OnStart?.Invoke(cancellationToken) ?? Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => OnStop?.Invoke(cancellationToken) ?? Task.CompletedTask;
    }

    /// <summary>The host is started and stopped by the test, and by no signal to the test process.</summary>
    private sealed class NoLifetime : IHostLifetime
    {
        public Task WaitForStartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>Counts the logging scopes around the last line that the application has written.</summary>
    private sealed class ScopeCounter : ILoggerProvider, ISupportExternalScope
    {
        private IExternalScopeProvider _scopes = new LoggerExternalScopeProvider();
        private int _ofTheLastLine;

        public int OfTheLastLine => Volatile.Read(ref _ofTheLastLine);

        public void SetScopeProvider(IExternalScopeProvider scopeProvider) => _scopes = scopeProvider;

        public ILogger CreateLogger(string categoryName) => new Counting(this, categoryName is "poller" or "reminder");

        public void Dispose()
        {
        }

        private sealed class Counting(ScopeCounter owner, bool applications) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => owner._scopes.Push(state);

            public bool IsEnabled(LogLevel logLevel) => applications;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (!applications)
                    return;

                var count = new int[1];
                owner._scopes.ForEachScope(static (_, count) => count[0]++, count);
                Volatile.Write(ref owner._ofTheLastLine, count[0]);
            }
        }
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

    /// <summary>An application on the Generic Host with the in-memory channel, transport and flow store.</summary>
    private sealed class App : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _questions = new(StringComparer.Ordinal);

        private App(IHost host, CollectingLogger log)
        {
            Host = host;
            Log = log;
        }

        public IHost Host { get; }

        /// <summary>What the workers log.</summary>
        public CollectingLogger Log { get; }

        public InMemoryWorkerTransport Transport => Host.Services.GetRequiredService<InMemoryWorkerTransport>();

        public InMemoryWorkerHost Workers => Host.Services.GetServices<IHostedService>().OfType<InMemoryWorkerHost>().Single();

        public IAsyncResponseBuilder Builder => Host.Services.GetRequiredService<IAsyncResponseBuilder>();

        /// <param name="script">What its flows and jobs do.</param>
        /// <param name="first">Registrations ahead of the library's: such a service starts first and stops last.</param>
        /// <param name="behind">Registrations behind the library's.</param>
        /// <param name="transport">The transport's options.</param>
        /// <param name="flows">The flow engine's options.</param>
        /// <param name="options">The library's options.</param>
        /// <param name="clock">The clock of the engine and the workers.</param>
        /// <param name="logs">Gets every line of every category.</param>
        public static App Build(
            Script script,
            Action<IServiceCollection, Func<App>>? first = null,
            Action<IServiceCollection, Func<App>>? behind = null,
            Action<InMemoryWorkerTransportOptions>? transport = null,
            Action<DurableFlowOptions>? flows = null,
            Action<AsyncResponseOptions>? options = null,
            TimeProvider? clock = null,
            ILoggerProvider? logs = null)
        {
            var log = new CollectingLogger();
            var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            if (logs is not null)
                builder.Logging.AddProvider(logs);
            builder.Services.AddSingleton<IHostLifetime, NoLifetime>();
            builder.Services.AddSingleton<ILogger<InMemoryWorkerHost>>(log.For<InMemoryWorkerHost>());
            builder.Services.AddSingleton(script);
            builder.Services.AddScoped<IScriptedJobs, ScriptedJobs>();
            if (clock is not null)
                builder.Services.AddSingleton(clock);
            first?.Invoke(builder.Services, () => script.App!);
            builder.Services.AddAsyncResponse(options)
                .WithInMemoryChannel()
                .WithInMemoryTransport(transport)
                .WithInMemoryDurableFlows(flows)
                .WithDurableFlow<ScriptedFlow, string>();
            behind?.Invoke(builder.Services, () => script.App!);
            var app = new App(builder.Build(), log);
            script.App = app;
            return app;
        }

        public Task EnqueueAsync(string job, string argument = "", TimeSpan? delay = null)
            => delay is { } wait
                ? Builder.EnqueueWorkerAsync<IScriptedJobs>(jobs => jobs.RunAsync(job, argument), wait)
                : Builder.EnqueueWorkerAsync<IScriptedJobs>(jobs => jobs.RunAsync(job, argument));

        public Task StartFlowAsync(string flow, string id)
            => Host.Services.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>(flow, id);

        /// <summary>For a flow: asks, and waits for the answer of the test.</summary>
        public Task<Answer> AskAsync(IDurableFlowContext flow)
            => flow.AwaitStepAsync<Answer>("ask", id =>
            {
                Question(flow.FlowId).TrySetResult(id);
                return Task.CompletedTask;
            });

        public Task<string> AskedByAsync(string flowId) => Question(flowId).Task.WaitAsync(HangGuard);

        public Task AnswerAsync(string question)
            => Host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Answer(), question);

        public async Task<FlowState> StateAsync(string flowId)
            => (await Host.Services.GetRequiredService<IDurableFlows>().GetStateAsync(flowId))!;

        public Task FinishedAsync(string flowId)
            => UntilAsync(async () => await StateAsync(flowId) is { Status: FlowRunStatus.Succeeded }, $"flow '{flowId}' never succeeded");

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

        public async ValueTask DisposeAsync()
        {
            using var budget = new CancellationTokenSource();
            await budget.CancelAsync();
            try
            {
                await Host.StopAsync(budget.Token).WaitAsync(HangGuard);
            }
            catch (Exception)
            {
                // Already stopped, or never started. What a test asserts about a stop it does itself.
            }

            await ((IAsyncDisposable)Host).DisposeAsync();
        }

        private TaskCompletionSource<string> Question(string flowId)
            => _questions.GetOrAdd(flowId, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));
    }
}
