using System.Collections.Concurrent;
using System.Text.RegularExpressions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using FlowBodies = AsyncResponse.Tests.Round68HarnessTests.FlowBodies;
using RunInput = AsyncResponse.Tests.Round68HarnessTests.RunInput;
using ScriptedFlow = AsyncResponse.Tests.Round68HarnessTests.ScriptedFlow;

namespace AsyncResponse.Tests;

/// <summary>
/// The testing package: whose ambient state code meets there, what the clock and a restart make of code that is no worker
/// job, when jobs begin, and that a reply is as persistent as a broker.
/// </summary>
public sealed class Round71TestkitTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>The real-time guard of a harness whose wait is meant to time out.</summary>
    private static readonly TimeSpan ShortGuard = TimeSpan.FromMilliseconds(200);

    // ----- ambient state -----

    /// <summary>
    /// What .NET promises of every <see cref="TimeProvider"/>: a timer's callback runs in the context the timer was created
    /// in, and in none when its flow had been suppressed. Not in that of whoever moves the clock.
    /// </summary>
    [Theory]
    [InlineData(true, false, "the creator's")]
    [InlineData(false, false, "the creator's")]
    [InlineData(true, true, null)]
    [InlineData(false, true, null)]
    public async Task ATimersCallback_RunsInTheContextOfItsCreator(bool systemClock, bool suppressed, string? expected)
    {
        var clock = new VirtualTimeProvider();
        TimeProvider provider = systemClock ? TimeProvider.System : clock;
        var seen = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        Tenant.Value = "the creator's";
        ITimer timer;
        if (suppressed)
        {
            using (ExecutionContext.SuppressFlow())
                timer = CreateTimer();
        }
        else
        {
            timer = CreateTimer();
        }

        Tenant.Value = "whoever moves the clock";
        clock.Advance(TimeSpan.FromMilliseconds(20));

        Assert.Equal(expected, await seen.Task.WaitAsync(Guard));
        Assert.Equal("whoever moves the clock", Tenant.Value);
        await timer.DisposeAsync();

        ITimer CreateTimer() => provider.CreateTimer(_ => seen.TrySetResult(Tenant.Value), null, TimeSpan.FromMilliseconds(20), Timeout.InfiniteTimeSpan);
    }

    public enum Code
    {
        AHostedServicesTimer,
        ARunTheWorkerDrives,
        ARunTheTestDrives
    }

    /// <summary>
    /// The option is there to show a missing propagator. So the test's own tenant may not reach the code on any way, or that
    /// passes here and has no tenant when it is deployed.
    /// </summary>
    [Theory]
    [InlineData(Code.AHostedServicesTimer)]
    [InlineData(Code.ARunTheWorkerDrives)]
    [InlineData(Code.ARunTheTestDrives)]
    public async Task WithoutTheAmbientContext_NoCodeSeesWhatTheTestHasSet(Code code)
    {
        var seen = new ConcurrentQueue<string?>();
        Tenant.Value = "the test's";
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["asks"] = async (flow, _) =>
                {
                    await flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
                    await flow.StepAsync("after", () => { seen.Enqueue(Tenant.Value); return Task.CompletedTask; });
                }
            },
            options =>
            {
                options.DropAmbientContext = true;
                if (code == Code.AHostedServicesTimer)
                    options.ConfigureServices = services => services.AddSingleton<IHostedService>(provider => new TimedService(provider.GetRequiredService<TimeProvider>(), () => seen.Enqueue(Tenant.Value)));
            });

        if (code == Code.AHostedServicesTimer)
        {
            await harness.AdvanceAsync(TimedService.Interval);
        }
        else
        {
            var run = await RunAsync(harness, "asks");
            await run.WaitForAwaitingStepAsync("remote");
            await harness.Engine.SimulateRestartAsync();
            var attempt = Task.CompletedTask;
            if (code == Code.ARunTheTestDrives)
                attempt = run.ExecuteDirectAsync();
            else
                await run.ResumeAsync();
            await run.WaitForAwaitingStepAsync("remote");
            await run.ReplyAsync(Done());
            Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
            await attempt.WaitAsync(Guard);
        }

        Assert.Equal([null], seen);
        Assert.Equal("the test's", Tenant.Value);
    }

    // ----- the clock, and code that is no worker job -----

    /// <summary>
    /// Code under test that awaits directly, three times in a row, with a little real work in between. The harness cannot
    /// see that work. Told of it, the clock waits, and each of the three time-outs begins when the last one has ended.
    /// </summary>
    [Fact]
    public async Task TheClock_WaitsForCodeThatAwaitsDirectly_WhenItIsToldThatItWorks()
    {
        await using var harness = await AsyncResponseTestHarness.StartAsync(options => options.RealTimeGuard = Guard);
        var poller = new Poller(harness);

        // Sample: code that awaits directly
        var polling = poller.PollAsync(); // the code under test
        await harness.AdvanceAsync(
            TimeSpan.FromMinutes(15),
            busy: () => !polling.IsCompleted && harness.Clock.GetUtcNow() >= poller.WaitsUntil);
        // Sample ends

        Assert.True(polling.IsCompleted, $"wait {poller.Waits} of 3 is still open, although the clock has passed all three");
        await Assert.ThrowsAsync<TimeoutException>(() => polling);
        Assert.Equal(3, poller.Waits);
    }

    /// <summary>Asks three times in a row, for five minutes each, and does a little real work in between.</summary>
    private sealed class Poller(AsyncResponseTestHarness harness)
    {
        private long _waitsUntil = harness.Clock.GetUtcNow().UtcTicks;

        public DateTimeOffset WaitsUntil => new(Volatile.Read(ref _waitsUntil), TimeSpan.Zero);

        public int Waits { get; private set; }

        public async Task PollAsync()
        {
            var timeout = TimeSpan.FromMinutes(5);
            while (true)
            {
                try
                {
                    await harness.Builder.For<OperationResult>().WithTimeout(timeout).WaitAsync(_ =>
                    {
                        Waits++;
                        Volatile.Write(ref _waitsUntil, (harness.Clock.GetUtcNow() + timeout).UtcTicks);
                        return Task.CompletedTask;
                    });
                }
                catch (TimeoutException) when (Waits < 3)
                {
                    await Task.Delay(30); // what a fake server takes
                }
            }
        }
    }

    /// <summary>The same for a background service whose tick takes a little real time.</summary>
    [Fact]
    public async Task TheClock_WaitsForABackgroundService_WhenItIsToldThatItWorks()
    {
        var ticker = new Ticker();
        await using var harness = await StartAsync([], options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureServices = services => services.AddSingleton<IHostedService>(provider =>
            {
                ticker.Clock = provider.GetRequiredService<TimeProvider>();
                return ticker;
            });
        });
        await ticker.Armed.WaitAsync(Guard);
        var start = harness.Clock.GetUtcNow();

        await harness.AdvanceAsync(TimeSpan.FromMinutes(10), busy: () => ticker.Ticks < Math.Floor((harness.Clock.GetUtcNow() - start).TotalMinutes));

        Assert.Equal(10, ticker.Ticks);
    }

    /// <summary>A callback that never says "no more" is a mistake in the test, and fails it instead of hanging it.</summary>
    [Fact]
    public async Task ACallbackThatIsBusyForEver_FailsTheAdvance_AndSaysSo()
    {
        await using var harness = await StartAsync([], options => options.RealTimeGuard = ShortGuard);
        var start = harness.Clock.GetUtcNow();

        var refused = await Assert.ThrowsAsync<TimeoutException>(() => harness.AdvanceAsync(TimeSpan.FromMinutes(1), busy: () => true));

        Assert.Contains("busy", refused.Message, StringComparison.Ordinal);
        Assert.Equal(start, harness.Clock.GetUtcNow());
    }

    // ----- a restart, and a run that the test drives -----

    /// <summary>
    /// The step is optional, so the flow catches the end of its wait and goes on. In the incarnation that a restart has given
    /// up it may not, or the next step's effect happens twice. No crash does that.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatOnlyWaits_IsLeftBehindByARestart_WhoeverDrivesIt(bool byTheTest)
    {
        var shipped = 0;
        await using var harness = await StartAsync(new FlowBodies
        {
            ["ships"] = async (flow, _) =>
            {
                await flow.AwaitStepAsync<OperationResult>("order", _ => Task.CompletedTask);
                try
                {
                    await flow.AwaitStepAsync<OperationResult>("optional", _ => Task.CompletedTask);
                }
                catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException))
                {
                    // Best effort.
                }

                await flow.StepAsync("ship", () => { Interlocked.Increment(ref shipped); return Task.CompletedTask; });
            }
        });
        var run = await RunAsync(harness, "ships");
        await run.WaitForAwaitingStepAsync("order");
        Task? attempt = null;
        if (byTheTest)
        {
            await harness.Engine.SimulateRestartAsync();
            attempt = run.ExecuteDirectAsync();
            await run.WaitForAwaitingStepAsync("order");
        }

        await run.ReplyAsync(Done(), "order");
        await run.WaitForAwaitingStepAsync("optional");
        await harness.Engine.SimulateRestartAsync();

        // Nobody else goes on with that execution either: whoever awaits it hears that it is over.
        if (attempt is not null)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => attempt.WaitAsync(Guard));
        await run.ResumeAsync();
        await run.WaitForAwaitingStepAsync("optional");
        await run.ReplyAsync(Done(), "optional");
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, shipped);
    }

    // ----- replies -----

    /// <summary>
    /// The database of a recovery callback is away while the answer comes. A broker's subscriber calls the callback again
    /// after a pause, and up to three times. A test's own reply is as persistent, and gives up after as many.
    /// </summary>
    [Theory]
    [InlineData(false, 1, true, 2)]
    [InlineData(true, 1, true, 2)]
    [InlineData(false, 3, true, 4)]
    [InlineData(true, 3, true, 4)]
    [InlineData(false, 9, false, 4)]
    [InlineData(true, 9, false, 4)]
    public async Task AResumeCallbackThatFails_IsCalledAgain_HoweverTheResponseComes(bool throughTheIngress, int failures, bool delivered, int calls)
    {
        var recovery = new Recovery { Failures = failures };
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
            options.ConfigureServices = services => services.AddSingleton<IRecovery>(recovery));
        _ = harness.Builder.For<OperationResult>("order-1")
            .OnLostSubscriberResume<IRecovery>(target => target.ResumeAsync(Placeholder.Payload<OperationResult>()!))
            .WaitAsync().ContinueWith(static waiter => _ = waiter.Exception, TaskScheduler.Default);
        await harness.SimulateRestartAsync();

        var reply = throughTheIngress
            ? harness.Services.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(AsyncResponseJson.Serialize(Done()), "order-1")
            : harness.PublishAsync(Done(), "order-1");
        if (delivered)
            await reply.WaitAsync(Guard);
        else
            await Assert.ThrowsAsync<RecoveryCallbackFailedException>(() => reply.WaitAsync(Guard));

        Assert.Equal(calls, recovery.Calls);
    }

    /// <summary>The run is recovered by the reply, and dies in the middle of that. The reply comes again.</summary>
    [Fact]
    public async Task ACrashWhileAReplyIsRecovered_DoesNotLoseTheReply()
    {
        await using var harness = await StartAsync(new FlowBodies
        {
            ["asks"] = (flow, _) => flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask)
        });
        var run = await RunAsync(harness, "asks");
        await run.WaitForAwaitingStepAsync("remote");
        await harness.Engine.SimulateRestartAsync();
        harness.CrashAfterStep("remote");

        await run.ReplyAsync(Done()).WaitAsync(Guard);
        await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(1, run.StepExecutions("remote"));
    }

    // ----- when jobs begin -----

    /// <summary>
    /// As in a host: a job that one of the test's services publishes in its start runs when all of them have started. The
    /// harness says so to every incarnation.
    /// </summary>
    [Fact]
    public async Task AJobPublishedWhileTheServicesStart_RunsOnceAllOfThemHaveStarted_AlsoAfterARestart()
    {
        var events = new ConcurrentQueue<string>();
        var notes = new Notes();
        await using var harness = await AsyncResponseTestHarness.StartAsync(options =>
        {
            options.ConfigureServices = services => services
                .AddSingleton<INotes>(notes)
                .AddSingleton<IHostedService>(provider => new StartingService(() =>
                {
                    notes.Next(events);
                    return provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<INotes>(target => target.NoteAsync());
                }));
            options.ConfigureAsyncResponse = builder => builder.Services.AddSingleton<IHostedService>(new StartingService(async () =>
            {
                // Time enough for a worker that does not wait for this service.
                await Task.WhenAny(notes.Taken, Task.Delay(200));
                events.Enqueue("the last service has started");
            }));
        });
        await notes.Taken.WaitAsync(Guard);

        await harness.SimulateRestartAsync();
        await notes.Taken.WaitAsync(Guard);

        Assert.Equal(["the last service has started", "the job ran", "the last service has started", "the job ran"], events);
    }

    /// <summary>
    /// A service that waits for the result of a job in its own start would wait for ever, in the harness as in a host. The
    /// test fails and says what helps, instead of hanging.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServiceThatWaitsForAJobInItsStart_NeedsTheOption(bool withTheOption)
    {
        var notes = new Notes();
        var starting = AsyncResponseTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = withTheOption ? Guard : ShortGuard;
            options.ConfigureServices = services => services
                .AddSingleton<INotes>(notes)
                .Configure<AsyncResponseOptions>(library => library.TakeJobsBeforeHostStarted = withTheOption);
            options.ConfigureAsyncResponse = builder => builder.Services.AddSingleton<IHostedService>(provider => new StartingService(async () =>
            {
                await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<INotes>(target => target.NoteAsync());
                await notes.Taken;
            }));
        });

        if (withTheOption)
        {
            await using var harness = await starting.WaitAsync(Guard);
            return;
        }

        var refused = await Assert.ThrowsAsync<TimeoutException>(() => starting.EndsAsync());
        Assert.Contains(nameof(StartingService), refused.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(AsyncResponseOptions.TakeJobsBeforeHostStarted), refused.Message, StringComparison.Ordinal);
    }

    // ----- docs/testing.md -----

    /// <summary>
    /// On Kafka a waiting flow keeps its partition, so a step must not wait for a job of its own application. The harness
    /// lets it, except with the setting that the page offers for that. Then the test fails, and names the step.
    /// </summary>
    [Fact]
    public async Task WithTheDocumentedSettingForKafka_AStepThatWaitsForAJobOfItsOwnApplication_FailsTheTest()
    {
        await using var harness = await StartAsync(
            new FlowBodies
            {
                ["asks a job"] = (flow, services) => flow.AwaitStepAsync<OperationResult>("ask", id =>
                    services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IAnswers>(target => target.AnswerAsync(id)))
            },
            options =>
            {
                // Sample: like a partition
                options.Transport = transport => transport.MaxWaitingJobs = 0;   // a waiting flow keeps its worker
                // Sample ends
                options.RealTimeGuard = ShortGuard;
                options.ConfigureServices = services => services.AddSingleton<IAnswers, Answers>();
            });
        var run = await RunAsync(harness, "asks a job", "order-1");
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await EventuallyAsync(() => transport.CountPlaces().KeptByWaits == 1, "the flow never waited");

        var hang = await Assert.ThrowsAsync<TimeoutException>(() => run.WaitForFinishedAsync());

        Assert.Contains("flow 'order-1' waits in step 'ask'", hang.Message, StringComparison.Ordinal);
    }

    /// <summary>What users copy from the page is what the tests here run.</summary>
    [Theory]
    [InlineData("like a partition")]
    [InlineData("code that awaits directly")]
    public void TheDocumentedSample_IsTheOneThatATestRuns(string name)
    {
        var source = File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "tests", "AsyncResponse.Tests", $"{nameof(Round71TestkitTests)}.cs")).ReplaceLineEndings("\n");
        var start = source.IndexOf('\n', source.IndexOf($"// Sample: {name}\n", StringComparison.Ordinal));
        var sample = Squeeze(source[start..source.IndexOf("// Sample ends", start, StringComparison.Ordinal)]);

        Assert.Contains(sample, Squeeze(Page), StringComparison.Ordinal);

        static string Squeeze(string text) => Regex.Replace(text, @"\s+", " ").Trim();
    }

    /// <summary>
    /// Past the limit of waiting flows a job starts only when the clock has moved for a second. A test that waits for it instead has
    /// to hear that.
    /// </summary>
    [Fact]
    public async Task PastTheLimitOfWaitingFlows_AQueuedRunStartsAsTheClockMoves_AndATimedOutWaitSaysSo()
    {
        await using var harness = await StartAsync(
            new FlowBodies { ["asks"] = (flow, _) => flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask) },
            options =>
            {
                options.Transport = transport => transport.MaxWaitingJobs = 1;
                options.RealTimeGuard = ShortGuard;
            });
        await RunAsync(harness, "asks", "order-1");
        await RunAsync(harness, "asks", "order-2");
        var transport = harness.Engine.Services.GetRequiredService<InMemoryWorkerTransport>();
        await EventuallyAsync(() => transport.Slots.Waiting == 2, "the first two never waited");
        var third = await RunAsync(harness, "asks", "order-3");

        var hang = await Assert.ThrowsAsync<TimeoutException>(() => third.WaitForAwaitingStepAsync("remote"));

        Assert.Contains("advance the clock by a second", hang.Message, StringComparison.Ordinal);
        Assert.Contains("MaxWaitingJobs = 1", hang.Message, StringComparison.Ordinal);
        await harness.AdvanceAsync(TimeSpan.FromSeconds(1));
        await EventuallyAsync(() => transport.Slots.Waiting == 3, "the third one never started");
    }

    /// <summary>The page moves the clock on after a crash, so that the retry comes. That has to be enough for the first backoff.</summary>
    [Fact]
    public void TheDocumentedAdvanceAfterACrash_ReachesTheRetry()
    {
        var section = Page[Page.IndexOf("## Crash injection at checkpoints", StringComparison.Ordinal)..Page.IndexOf("## Timers, schedules, and retries", StringComparison.Ordinal)];
        var advance = Assert.Single(Regex.Matches(section, @"AdvanceAsync\(TimeSpan\.FromSeconds\((\d+)\)\)"));

        Assert.True(TimeSpan.FromSeconds(int.Parse(advance.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture)) >= new InMemoryWorkerTransportOptions().RetryBaseDelay, advance.Value);
    }

    private static string Page => File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "docs", "testing.md"));

    // ----- helpers -----

    private static readonly AsyncLocal<string?> Tenant = new();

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

    private static async Task EventuallyAsync(Func<bool> condition, string otherwise)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!condition())
        {
            Assert.True(TimeProvider.System.GetElapsedTime(started) < Guard, otherwise);
            await Task.Delay(5);
        }
    }

    /// <summary>The usual hosted service with a timer.</summary>
    private sealed class TimedService(TimeProvider clock, Action tick) : IHostedService, IDisposable
    {
        public static readonly TimeSpan Interval = TimeSpan.FromMinutes(1);

        private ITimer? _timer;

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _timer = clock.CreateTimer(_ => tick(), null, Interval, Interval);
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return Task.CompletedTask;
        }

        public void Dispose() => _timer?.Dispose();
    }

    /// <summary>Works for a moment every minute.</summary>
    private sealed class Ticker : BackgroundService
    {
        private readonly TaskCompletionSource _armed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _ticks;

        public TimeProvider Clock { get; set; } = TimeProvider.System;

        /// <summary>Its first tick is due a minute from here.</summary>
        public Task Armed => _armed.Task;

        /// <summary>How many it has ended.</summary>
        public int Ticks => Volatile.Read(ref _ticks);

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMinutes(1), Clock);
            _armed.SetResult();
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await Task.Delay(20, stoppingToken);
                Interlocked.Increment(ref _ticks);
            }
        }
    }

    private sealed class StartingService(Func<Task> start) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => start();

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    public interface INotes
    {
        Task NoteAsync();
    }

    /// <summary>Notes that its job has run; one instance for every incarnation.</summary>
    private sealed class Notes : INotes
    {
        private TaskCompletionSource _taken = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private ConcurrentQueue<string>? _events;

        public Task Taken => Volatile.Read(ref _taken).Task;

        /// <summary>The next incarnation begins.</summary>
        public void Next(ConcurrentQueue<string> events)
        {
            _events = events;
            Volatile.Write(ref _taken, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        }

        public Task NoteAsync()
        {
            _events?.Enqueue("the job ran");
            Volatile.Read(ref _taken).TrySetResult();
            return Task.CompletedTask;
        }
    }

    public interface IRecovery
    {
        Task ResumeAsync(OperationResult result);
    }

    private sealed class Recovery : IRecovery
    {
        private int _calls;

        public int Failures { get; init; }

        public int Calls => Volatile.Read(ref _calls);

        public Task ResumeAsync(OperationResult result)
            => Interlocked.Increment(ref _calls) <= Failures ? throw new InvalidOperationException("the database is away") : Task.CompletedTask;
    }

    public interface IAnswers
    {
        Task AnswerAsync(string correlationId);
    }

    private sealed class Answers(IAsyncResponsePublisher publisher) : IAnswers
    {
        public Task AnswerAsync(string correlationId) => publisher.SetResponse(Done(), correlationId);
    }
}
