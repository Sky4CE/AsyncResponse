using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Threading.Channels;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Serialized against the rest of the suite: the drain-race regression below drives a scheduling
/// race in a tight loop, and its thread-pool burst starves the virtual-clock harness tests'
/// real-time settle budgets when run alongside them.
/// </summary>
[CollectionDefinition(nameof(InMemoryWorkerTransportDrainTests), DisableParallelization = true)]
public sealed class InMemoryWorkerTransportDrainCollection;

/// <summary>
/// The in-process transport promises accepted jobs in-process execution, so host shutdown must
/// drain the bounded queue to completion (stop accepting, then finish what was accepted) rather
/// than abandoning queued jobs mid-queue.
/// </summary>
[Collection(nameof(InMemoryWorkerTransportDrainTests))]
public sealed class InMemoryWorkerTransportDrainTests
{
    public interface IDrainProbe
    {
        Task RunAsync();
    }

    private sealed class DrainProbe : IDrainProbe
    {
        private int _executed;

        public int Executed => Volatile.Read(ref _executed);
        public TaskCompletionSource FirstStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task RunAsync()
        {
            if (Interlocked.Increment(ref _executed) == 1)
            {
                FirstStarted.TrySetResult();
                await ReleaseFirst.Task;
            }
        }
    }

    [Fact]
    public async Task StopAsync_DrainsEveryAcceptedJobBeforeExiting()
    {
        const int jobCount = 8;
        var probe = new DrainProbe();
        var provider = new ServiceCollection()
            .AddSingleton<IDrainProbe>(probe)
            .BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await host.StartAsync(CancellationToken.None);

        for (var index = 0; index < jobCount; index++)
        {
            await transport.PublishAsync(new WorkerJobEnvelope
            {
                Call = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IDrainProbe).FullName!,
                    MethodName = nameof(IDrainProbe.RunAsync),
                    Params = []
                },
                CorrelationId = $"drain-{index}"
            });
        }

        // Stop while the first job is still executing and the rest sit in the queue: the old
        // cancellation-driven read dropped every queued job here.
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var stop = host.StopAsync(CancellationToken.None);
        probe.ReleaseFirst.TrySetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(jobCount, probe.Executed);
        await provider.DisposeAsync();
    }

    public interface IOverflowProbe
    {
        Task RunAsync(int id);
    }

    private sealed class OverflowProbe : IOverflowProbe
    {
        private readonly List<int> _executed = [];

        public InMemoryWorkerTransport? Transport { get; set; }
        public TaskCompletionSource FirstStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource FollowUpRan { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<int> Executed
        {
            get { lock (_executed) return _executed.ToArray(); }
        }

        public async Task RunAsync(int id)
        {
            lock (_executed)
            {
                _executed.Add(id);
            }

            if (id == 3)
            {
                FollowUpRan.TrySetResult();
                return;
            }

            if (id != 1)
                return;

            FirstStarted.TrySetResult();
            await ReleaseFirst.Task;

            // The in-job publish: a durable-flow child start, or a child waking its parent. The
            // queue is FULL at this moment, and this worker is the only consumer.
            await Transport!.PublishAsync(Job(3));
        }

        public static WorkerJobEnvelope Job(int id) => new()
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IOverflowProbe).FullName!,
                MethodName = nameof(IOverflowProbe.RunAsync),
                Params = [CallbackParam.ForValue(id)]
            },
            CorrelationId = $"overflow-{id}"
        };
    }

    [Fact]
    public async Task PublishFromInsideAJob_AgainstAFullQueue_DoesNotWedgeTheTransport()
    {
        // Regression (round 29): a publish from inside a running job used the same capacity-waiting
        // WriteAsync as an external producer. The workers are the only consumers, so a worker that
        // parks against a full queue is waiting on itself: with the default WorkerCount = 1 one
        // in-job publish past capacity wedged the transport permanently — no job ever completed,
        // _outstanding never reached zero, the shutdown drain never completed the writer, and the
        // whole backlog was lost at process exit. Durable flows publish from inside jobs routinely.
        var probe = new OverflowProbe();
        var provider = new ServiceCollection()
            .AddSingleton<IOverflowProbe>(probe)
            .BuildServiceProvider();
        var transport = new InMemoryWorkerTransport(
            Options.Create(new InMemoryWorkerTransportOptions { QueueCapacity = 1, WorkerCount = 1 }));
        probe.Transport = transport;
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await host.StartAsync(CancellationToken.None);

        await transport.PublishAsync(OverflowProbe.Job(1));
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Fill the single queue slot behind the running job, so the in-job publish has nowhere to go.
        await transport.PublishAsync(OverflowProbe.Job(2));

        probe.ReleaseFirst.TrySetResult();

        // Old behavior: this never completes — the only worker is blocked publishing to itself.
        await probe.FollowUpRan.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        // Follow-up work goes first: job 3 was published by job 1 and continues work the queue
        // already admitted, so the worker that just finished job 1 runs it before taking job 2
        // off the queue. (Draining the overflow only through the queue starved follow-ups behind
        // external producers, which a bounded channel always hands the freed slot to.)
        Assert.Equal([1, 3, 2], probe.Executed);
        await provider.DisposeAsync();
    }

    public interface ISelfRepublishingProbe
    {
        Task RunAsync(int link);
    }

    private sealed class SelfRepublishingProbe : ISelfRepublishingProbe
    {
        /// <summary>The id the job queued behind the chain runs under.</summary>
        public const int Queued = -1;

        private readonly List<int> _executed = [];

        public InMemoryWorkerTransport? Transport { get; set; }
        public int LastLink { get; init; }
        public TaskCompletionSource FirstStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AllRan { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<int> Executed
        {
            get { lock (_executed) return _executed.ToArray(); }
        }

        public async Task RunAsync(int link)
        {
            lock (_executed)
            {
                _executed.Add(link);
                if (_executed.Count == LastLink + 2)
                    AllRan.TrySetResult();
            }

            if (link == Queued)
                return;

            if (link == 0)
            {
                FirstStarted.TrySetResult();
                await ReleaseFirst.Task;
            }

            // A paged job re-enqueueing itself, or a sequential child orchestration: every link
            // publishes the next one from inside the running job.
            if (link < LastLink)
                await Transport!.PublishAsync(Job(link + 1));
        }

        public static WorkerJobEnvelope Job(int link) => new()
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(ISelfRepublishingProbe).FullName!,
                MethodName = nameof(ISelfRepublishingProbe.RunAsync),
                Params = [CallbackParam.ForValue(link)]
            },
            CorrelationId = $"chain-link-{link}"
        };
    }

    [Fact]
    public async Task FollowUpChain_AgainstAFullQueue_DoesNotStarveTheJobQueuedBehindIt()
    {
        // Regression (fixpoint r1): the round-42 "follow-ups first" loop ran the overflow until it
        // was empty before reading the queue again. A follow-up's own follow-up finds the queue
        // just as full — nothing has read it — so a chain of in-job publishes (a job re-enqueueing
        // itself, a sequential child orchestration) ran link after link while the job already
        // waiting in the queue never got a turn, for as long as the chain kept going. Each burst
        // is now bounded by the overflow present when it starts.
        var probe = new SelfRepublishingProbe { LastLink = 6 };
        var provider = new ServiceCollection()
            .AddSingleton<ISelfRepublishingProbe>(probe)
            .BuildServiceProvider();
        var transport = new InMemoryWorkerTransport(
            Options.Create(new InMemoryWorkerTransportOptions { QueueCapacity = 1, WorkerCount = 1 }));
        probe.Transport = transport;
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await host.StartAsync(CancellationToken.None);

        await transport.PublishAsync(SelfRepublishingProbe.Job(0));
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Fill the single queue slot behind the running link, so link 1 spills into the overflow.
        await transport.PublishAsync(SelfRepublishingProbe.Job(SelfRepublishingProbe.Queued));
        probe.ReleaseFirst.TrySetResult();

        await probe.AllRan.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        // Link 1 was the one follow-up waiting when link 0 finished, so it still goes first (the
        // [1, 3, 2] guarantee above); what link 1 published waits for the queued job. Unbounded,
        // the queued job ran only after the whole chain: [0, 1, 2, 3, 4, 5, 6, -1].
        Assert.Equal([0, 1, SelfRepublishingProbe.Queued, 2, 3, 4, 5, 6], probe.Executed);
        await provider.DisposeAsync();
    }

    public interface IChainProbe
    {
        Task RunAsync();
    }

    private sealed class ChainProbe : IChainProbe
    {
        private int _executed;

        public InMemoryWorkerTransport? Transport { get; set; }
        public int Executed => Volatile.Read(ref _executed);
        public TaskCompletionSource FirstStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task RunAsync()
        {
            if (Interlocked.Increment(ref _executed) > 1)
                return;

            FirstStarted.TrySetResult();
            await ReleaseFirst.Task;

            // Published while the host is already stopping: exactly what a durable-flow child does
            // when it wakes its parent, or a recovery path does when it re-enqueues a run.
            await Transport!.PublishAsync(new WorkerJobEnvelope
            {
                Call = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IChainProbe).FullName!,
                    MethodName = nameof(IChainProbe.RunAsync),
                    Params = []
                },
                CorrelationId = "chain-follow-up"
            });
        }
    }

    [Fact]
    public async Task StopAsync_JobEnqueuedDuringDrain_StillExecutes()
    {
        var probe = new ChainProbe();
        var provider = new ServiceCollection()
            .AddSingleton<IChainProbe>(probe)
            .BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        probe.Transport = transport;
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await host.StartAsync(CancellationToken.None);

        await transport.PublishAsync(new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IChainProbe).FullName!,
                MethodName = nameof(IChainProbe.RunAsync),
                Params = []
            },
            CorrelationId = "chain-first"
        });

        // Begin stopping while the first job runs, then let it publish its follow-up mid-drain.
        // Completing the writer at stop-begin made this publish throw ChannelClosedException and
        // silently lose the follow-up (a stuck parent flow, in durable-flow terms).
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var stop = host.StopAsync(CancellationToken.None);
        probe.ReleaseFirst.TrySetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(2, probe.Executed);
        await provider.DisposeAsync();
    }

    [Fact]
    public async Task BeginShutdownDrain_RacingDelayedPublishes_RetainsEveryWakeUp()
    {
        // The drain snapshots pending delayed jobs and appends them to the retention list while a
        // flow suspending mid-drain appends its own wake-up to the SAME list from PublishAsync.
        // Both appends must run under _delayedGate: two unsynchronized List<T>.Add calls can lose
        // an entry (both writing one slot) or throw mid-grow, so SimulateRestartAsync would drop
        // a wake-up it promised to retain. The race is probabilistic by nature — the loop gives
        // the interleaving many chances; on correctly locked code the count is deterministic.
        const int iterations = 60;
        const int pendingJobs = 48;
        const int racingJobs = 48;
        for (var i = 0; i < iterations; i++)
        {
            var transport = new InMemoryWorkerTransport();
            for (var j = 0; j < pendingJobs; j++)
                await transport.PublishAsync(DelayedJob(), TimeSpan.FromHours(1));

            var retention = transport.BeginRetainingDelayedJobs();
            using var start = new ManualResetEventSlim();
            var publisher = Task.Run(() =>
            {
                start.Wait(TimeSpan.FromSeconds(30));
                for (var j = 0; j < racingJobs; j++)
                    _ = transport.PublishAsync(DelayedJob(), TimeSpan.FromHours(1));
            });
            var drainer = Task.Run(() =>
            {
                start.Wait(TimeSpan.FromSeconds(30));
                transport.BeginShutdownDrain();
            });

            start.Set();
            await Task.WhenAll(publisher, drainer).WaitAsync(TimeSpan.FromSeconds(30));

            // Every pending job and every mid-drain wake-up retained, none lost to the race.
            Assert.Equal(pendingJobs + racingJobs, retention.Count);
        }
    }

    [Fact]
    public async Task StartThenImmediateStop_UnderThreadPoolPressure_StillDrainsAndRetains()
    {
        // Regression (Hosting.Abstractions 10.0.0): BackgroundService.StartAsync stopped invoking
        // ExecuteAsync inline — it queues it to the thread pool and DISCARDS the queued work when
        // the stopping token fires before the pool runs it. The shutdown-drain hook was installed
        // inside ExecuteAsync, so a fast start→stop under pool pressure never installed it:
        // pending delayed jobs were neither retained nor dropped loudly (SimulateRestartAsync
        // intermittently lost retained wake-ups exactly this way — the job's leaked timer later
        // fired into a worker-less channel), and accepted queued jobs sat unread forever. The
        // host now owns its lifecycle and brings the loops and the drain hook up synchronously
        // inside StartAsync, so the drain below is deterministic however starved the pool is.
        var provider = new ServiceCollection().BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await transport.PublishAsync(DelayedJob(), TimeSpan.FromHours(2));
        var retention = transport.BeginRetainingDelayedJobs();

        try
        {
            // So that anything the host QUEUES (instead of running inline) cannot execute during the start→stop window.
            await using var pool = new BusyThreadPool();

            await host.StartAsync(CancellationToken.None);
            var stopping = host.StopAsync(CancellationToken.None);

            // The drain runs synchronously inside StopAsync's cancel, before its first await —
            // the retained job must already be there, however starved the pool is. On the old
            // BackgroundService-based host the deferred ExecuteAsync was discarded un-run, no
            // drain ever happened, and this list stayed empty.
            var retained = Assert.Single(retention);
            Assert.Equal(typeof(IDrainProbe).FullName, retained.Job.Call.ServiceInterfaceFullName);

            pool.LetGo();
            await stopping.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            await provider.DisposeAsync();
        }
    }

    /// <summary>
    /// Three jobs are published before the workers run, and two of them wait for room. Their limit passes just after the workers
    /// have started, while the pool is too busy to tell the publishers of it: they must not be refused for a start that has
    /// taken place. (CI found this on a slow machine.)
    /// </summary>
    [Fact]
    public async Task APublisherThatWaitsForRoom_SeesThatTheWorkersHaveStarted_HoweverBusyTheThreadPoolIs()
    {
        var clock = new VirtualTimeProvider();
        var probe = new DrainProbe();
        await using var provider = new ServiceCollection().AddSingleton<IDrainProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport(Options.Create(new InMemoryWorkerTransportOptions { QueueCapacity = 1 })) { WorkerStartClock = clock };
        var executor = new WorkerJobExecutor(
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);
        var publishing = Task.WhenAll(Enumerable.Range(0, 3).Select(_ => transport.PublishAsync(DelayedJob())));
        Assert.NotNull(clock.NextTimerDueAt);

        await using (new BusyThreadPool())
        {
            // On a thread of its own, on which the clock calls the publishers back at once instead of over the pool.
            var limitPasses = new Thread(() =>
            {
                _ = host.StartAsync(CancellationToken.None);
                clock.Advance(InMemoryWorkerTransport.WorkerStartLimit);
            });
            limitPasses.Start();
            limitPasses.Join();
        }

        // The last publisher has no room before the first job has ended.
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        probe.ReleaseFirst.TrySetResult();
        await publishing.WaitAsync(TimeSpan.FromSeconds(10));
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(3, probe.Executed);
    }

    /// <summary>Keeps every thread of the pool busy until it lets go. Whatever is queued meanwhile waits.</summary>
    private sealed class BusyThreadPool : IAsyncDisposable
    {
        private readonly ManualResetEventSlim _gate = new(initialState: false);
        private readonly List<Task> _blockers = [];
        private int _blocking;

        public BusyThreadPool()
        {
            // Once blockers are left waiting for a thread, every pool thread is occupied and later work items wait
            // behind them. The pool may already have grown far past ProcessorCount by the time the test runs (earlier
            // tests' blocking waits make it inject threads), so a fixed 2×ProcessorCount blockers sometimes all found
            // an idle thread and nothing ever queued — keep adding blockers until a whole round of them waits. The
            // blockers are counted themselves: the pool's PendingWorkItemCount is raised for an instant by any
            // unrelated item, too.
            var saturated = DateTime.UtcNow.AddSeconds(10);
            while (Waiting < Environment.ProcessorCount && DateTime.UtcNow < saturated && _blockers.Count < 4096)
            {
                for (var i = 0; i < Environment.ProcessorCount; i++)
                {
                    _blockers.Add(Task.Run(() =>
                    {
                        Interlocked.Increment(ref _blocking);
                        _gate.Wait();
                    }));
                }

                var settle = DateTime.UtcNow.AddMilliseconds(50);
                while (Waiting > 0 && DateTime.UtcNow < settle)
                    Thread.Yield();
            }

            if (Waiting > 0)
                return;
            LetGo();
            Assert.Fail("could not saturate the thread pool");
        }

        private int Waiting => _blockers.Count - Volatile.Read(ref _blocking);

        public void LetGo() => _gate.Set();

        public async ValueTask DisposeAsync()
        {
            LetGo();
            await Task.WhenAll(_blockers);
            _gate.Dispose();
        }
    }

    [Fact]
    public async Task PublishFailureDuringDrain_NeverStrandsTheDrainWithAnUncompletedWriter()
    {
        // Regression (r23): PublishAsync's catch decremented _outstanding without the drain-aware
        // "complete the writer at zero" step OnJobFinished performs. When a cancelled publisher's
        // decrement was the LAST one after the drain began, the channel stayed open-but-empty and
        // the worker loop parked forever — shutdown stalled to the host budget. The interleaving
        // is timing-dependent, so drive it repeatedly; every iteration must end completed.
        for (var i = 0; i < 200; i++)
        {
            var transport = new InMemoryWorkerTransport(Options.Create(new InMemoryWorkerTransportOptions { QueueCapacity = 1 }));
            await transport.PublishAsync(DelayedJob());
            using var cts = new CancellationTokenSource();
            var parked = transport.PublishAsync(DelayedJob(), cts.Token);
            transport.BeginShutdownDrain();

            // Race the cancellation of the parked writer against a worker draining the queued job.
            var cancel = Task.Run(cts.Cancel);
            var consume = Task.Run(async () =>
            {
                try
                {
                    using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    await transport.Reader.ReadAsync(readCts.Token);
                    transport.OnJobFinished();
                }
                catch (ChannelClosedException)
                {
                    // The writer completed with nothing left to read: the race already settled.
                }
            });

            var parkedWon = false;
            try
            {
                await parked;
                parkedWon = true;
            }
            catch (OperationCanceledException)
            {
            }

            await cancel;
            await consume;
            if (parkedWon)
            {
                // The parked write slid into the freed slot: finish it like a worker would.
                Assert.True(transport.Reader.TryRead(out _));
                transport.OnJobFinished();
            }

            await transport.Reader.Completion.WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task DelayedFire_RacingShutdownDrain_IsNeverLostBetweenSnapshotAndCount()
    {
        // Regression (r23): FireDelayed removed the job from the timer map inside the gate but
        // incremented _outstanding only after releasing it. A drain running in that window saw
        // neither the map entry nor the count — it completed the writer underneath the fired
        // job, which was then dropped. The count now moves inside the gate, atomic with the
        // removal, so the drain either retains the job or waits for its write.
        var time = new CapturedTimerTimeProvider();
        var transport = new InMemoryWorkerTransport(Options.Create(new InMemoryWorkerTransportOptions()), time);

        await transport.PublishAsync(DelayedJob(), TimeSpan.FromMinutes(5));
        Assert.NotNull(time.Callback);

        // Fire the timer on a background thread: its timer.Dispose parks on the gate, freezing
        // the fire between "removed from the map" and "written to the queue" — exactly the
        // window a shutdown drain races.
        var firing = Task.Run(() => time.Callback!(time.State));
        Assert.True(time.DisposeReached.Wait(TimeSpan.FromSeconds(5)));

        transport.BeginShutdownDrain();
        time.DisposeGate.Set();
        await firing;

        // The fired wake-up must survive: on the old code the drain observed zero outstanding,
        // completed the writer, and the write landed in a closed channel and was dropped.
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var fired = await transport.Reader.ReadAsync(readCts.Token);
        Assert.Equal(typeof(IDrainProbe).FullName, fired.Job.Call.ServiceInterfaceFullName);
        transport.OnJobFinished();
    }

    private sealed class CapturedTimerTimeProvider : TimeProvider
    {
        public TimerCallback? Callback;
        public object? State;
        public ManualResetEventSlim DisposeGate { get; } = new(initialState: false);
        public ManualResetEventSlim DisposeReached { get; } = new(initialState: false);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Callback = callback;
            State = state;
            return new GateTimer(this);
        }

        private sealed class GateTimer(CapturedTimerTimeProvider owner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
                owner.DisposeReached.Set();
                owner.DisposeGate.Wait();
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private static WorkerJobEnvelope DelayedJob()
        => new()
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IDrainProbe).FullName!,
                MethodName = nameof(IDrainProbe.RunAsync),
                Params = []
            }
        };

    [Fact]
    public async Task ThrowingLogger_WhileTheDrainDropsDelayedJobs_StillCompletesTheWriter()
    {
        // Regression (fixpoint r1): the drain logs each delayed job it drops from inside the
        // host's stop cancellation. A logging provider that threw there aborted the drain before
        // it completed the writer: the workers stayed parked in their reads, StopAsync waited out
        // its whole budget and then rethrew.
        var logger = new CollectingLogger { ThrowOnMessageContaining = "Dropping delayed" };
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, logger.For<InMemoryWorkerHost>());

        await host.StartAsync(CancellationToken.None);
        await transport.PublishAsync(DelayedJob(), TimeSpan.FromHours(1));

        using var cutoff = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await host.StopAsync(cutoff.Token);

        Assert.False(cutoff.IsCancellationRequested, "the stop should have drained on its own, not been cut off");
        Assert.True(transport.Reader.Completion.IsCompleted, "the drain must complete the writer even when its log line throws");
        Assert.Contains(logger.Messages, message => message.Contains("Dropping delayed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ThrowingLogger_OnTheDrainDebugLine_StillRunsTheJobAndFinishesTheDrain()
    {
        // Regression (fixpoint r1): the "draining job X" Debug line ran before RunJobAsync's try.
        // When it threw, the job never ran, its outstanding count was never released (so the
        // drain could never complete the writer), and the exception ended the worker loop.
        var probe = new DrainProbe();
        var logger = new CollectingLogger { ThrowOnMessageContaining = "Draining in-memory worker job" };
        await using var provider = new ServiceCollection().AddSingleton<IDrainProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, logger.For<InMemoryWorkerHost>());

        await host.StartAsync(CancellationToken.None);
        await transport.PublishAsync(OverflowJob("drain-log-1"));
        await transport.PublishAsync(OverflowJob("drain-log-2"));
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // The second job starts only after the stop began, so its start logs the drain line.
        using var cutoff = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var stop = host.StopAsync(cutoff.Token);
        probe.ReleaseFirst.TrySetResult();
        await stop;

        Assert.False(cutoff.IsCancellationRequested, "the stop should have drained on its own, not been cut off");
        Assert.Equal(2, probe.Executed);
        Assert.Equal(0, transport.OutstandingJobs);
        // The throwing line really ran (CollectingLogger records before it throws): the second job
        // started during the drain, which is the path under test.
        Assert.Contains(logger.Messages, message => message.Contains("Draining in-memory worker job", StringComparison.Ordinal));
    }

    public sealed record DrainSleepInput(string Name);

    /// <summary>Sleeps an hour at once: past the in-process threshold, so the flow suspends on a delayed wake-up.</summary>
    public sealed class DrainSleepFlow : IDurableFlow<DrainSleepInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, DrainSleepInput input)
            => await flow.DelayAsync("nap", TimeSpan.FromHours(1));
    }

    [Fact]
    public async Task AFlowParkingOnATimerDuringTheShutdownDrain_ParksOnce_InsteadOfFailingAndReplaying()
    {
        // S4#1 (fixpoint r2): a delayed publish made during the drain threw, so a flow the drain
        // ran that suspended on a timer turned its park into a failed attempt: the drain's retry
        // ladder replayed the flow MaxDeliveryAttempts times (each failing the same way) and then
        // dropped it with an Error and a `dropped` outcome — on every deploy with such a flow
        // queued. The wake-up from inside a draining job is now dropped like any pending delayed
        // job at shutdown (the documented contract), and the park commits.
        var gate = new DrainProbe();
        var logger = new CollectingLogger();
        var services = new ServiceCollection();
        services.AddSingleton(typeof(Microsoft.Extensions.Logging.ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(logger.For<InMemoryWorkerHost>());
        services.AddSingleton<IDrainProbe>(gate);
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithInMemoryTransport()
            .WithInMemoryDurableFlows()
            .WithDurableFlow<DrainSleepFlow, DrainSleepInput>();
        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var service in hosted)
            await service.StartAsync(CancellationToken.None);
        var transport = provider.GetRequiredService<InMemoryWorkerTransport>();
        var host = hosted.OfType<InMemoryWorkerHost>().Single();
        var flows = provider.GetRequiredService<IDurableFlows>();

        // The only worker is busy when the stop begins, with the flow's start queued behind it.
        await transport.PublishAsync(OverflowJob("hold-the-worker"));
        await gate.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var flowId = await flows.StartAsync<DrainSleepFlow, DrainSleepInput>(new DrainSleepInput("drain"));

        using var cutoff = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var stop = host.StopAsync(cutoff.Token);
        gate.ReleaseFirst.TrySetResult();
        await stop;

        Assert.False(cutoff.IsCancellationRequested, "the stop should have drained on its own, not been cut off");
        var state = await flows.GetStateAsync(flowId);
        Assert.NotNull(state);
        Assert.Equal(FlowRunStatus.Running, state!.Status);
        Assert.Equal(1, state.Attempts);
        Assert.Contains("sleeping until", state.LastMessage, StringComparison.Ordinal);
        Assert.Contains(logger.Messages, message => message.Contains("published by a job during the shutdown drain", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("failed on attempt", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("dropping it", StringComparison.Ordinal));

        foreach (var service in Enumerable.Reverse(hosted))
            await service.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task AfterASimulatedRestartClosedStarts_AWorkerHoldsBackTheJobItReads_ForTheRestartToCarryOver()
    {
        // S4#11 (fixpoint r2): a simulated restart takes the unstarted jobs out under the pump gate,
        // but the dying incarnation's workers read the queue WITHOUT it — a worker freed after the
        // stop (a lingering execution ending, a park ended by a background reply) could read a
        // job beside the take and run it in the dying incarnation, against a provider disposed a
        // moment later: failing on every attempt, dropped, never carried over. Once the restart
        // closes starts, a worker holds back what it reads, still outstanding, for the take.
        var probe = new DrainProbe();
        probe.ReleaseFirst.TrySetResult();
        await using var provider = new ServiceCollection().AddSingleton<IDrainProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);
        await host.StartAsync(CancellationToken.None);

        transport.StopStartingJobs();
        await transport.PublishAsync(OverflowJob("read-after-the-stop"));

        // Hang guard only: the idle worker reads the job at once.
        var guard = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (transport.HeldBackJobs == 0 && probe.Executed == 0)
        {
            Assert.True(DateTime.UtcNow < guard, "the worker never read the job");
            await Task.Delay(TimeSpan.FromMilliseconds(1));
        }

        Assert.Equal(0, probe.Executed);
        var carried = Assert.Single(transport.TakeUnstartedJobs(reopen: true));
        Assert.Equal("read-after-the-stop", carried.Job.CorrelationId);
        Assert.Equal(0, transport.OutstandingJobs);

        // The final take reopened starts: what arrives after it runs here, as before.
        await transport.PublishAsync(OverflowJob("after-the-final-take"));
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(1, probe.Executed);
    }

    public interface IFireAndForgetProbe
    {
        Task RunAsync();
    }

    private sealed class FireAndForgetProbe : IFireAndForgetProbe
    {
        public InMemoryWorkerTransport? Transport { get; set; }
        public TaskCompletionSource Spawned { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleasePublish { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task? Publish { get; private set; }

        public Task RunAsync()
        {
            // Fire-and-forget: the task inherits the job's execution context (and with it the
            // in-job flag) and publishes long after the job has returned.
            Publish = Task.Run(async () =>
            {
                await ReleasePublish.Task;
                await Transport!.PublishAsync(OverflowJob("orphan"));
            });
            Spawned.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task PublishFromCodeThatOutlivedItsJob_AfterTheDrainCompleted_IsRejectedNotSilentlyAccepted()
    {
        // Regression (fixpoint r1): the in-job path fell back to the overflow whenever the queue
        // refused a write — including a queue the drain had already completed. Nothing reads the
        // overflow once the workers have left their read loops, so a fire-and-forget task that
        // inherited the in-job flag and published after shutdown was told its job was accepted,
        // and the job never ran (an external publisher gets ChannelClosedException there).
        var probe = new FireAndForgetProbe();
        await using var provider = new ServiceCollection().AddSingleton<IFireAndForgetProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        probe.Transport = transport;
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        await host.StartAsync(CancellationToken.None);
        await transport.PublishAsync(new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IFireAndForgetProbe).FullName!,
                MethodName = nameof(IFireAndForgetProbe.RunAsync),
                Params = []
            }
        });
        await probe.Spawned.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        await transport.Reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));

        probe.ReleasePublish.TrySetResult();
        await Assert.ThrowsAsync<ChannelClosedException>(() => probe.Publish!.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(0, transport.OutstandingJobs);
    }

    public interface IBlockingProbe
    {
        Task RunAsync();
    }

    private sealed class BlockingProbe : IBlockingProbe
    {
        public SemaphoreSlim Gate { get; } = new(0);
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task RunAsync()
        {
            Entered.TrySetResult();
            Gate.Wait(); // a synchronous (CPU-bound or blocking) handler
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task StartAsync_WithABacklogQueuedBeforeStart_DoesNotRunItsHandlersInline()
    {
        // Regression (fixpoint r1): a queue that already held jobs completed the first read
        // synchronously, so the backlog's synchronous handler prefixes ran INSIDE StartAsync —
        // host startup waited for them (and deadlocked on a handler waiting for a service started
        // later). The workers now leave the caller's thread before their first read.
        var probe = new BlockingProbe();
        await using var provider = new ServiceCollection().AddSingleton<IBlockingProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        // Published before the host starts, e.g. by an earlier hosted service's StartAsync.
        await transport.PublishAsync(new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IBlockingProbe).FullName!,
                MethodName = nameof(IBlockingProbe.RunAsync),
                Params = []
            }
        });

        var start = Task.Run(() => host.StartAsync(CancellationToken.None));
        try
        {
            // Old behavior: StartAsync is still inside the blocked handler here.
            await start.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            probe.Gate.Release();
        }

        // The job still ran — on a worker, not on the starting thread.
        await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, transport.OutstandingJobs);
    }

    /// <summary>A single-threaded context whose thread never pumps: whatever is posted to it never runs.</summary>
    private sealed class NeverPumpedSynchronizationContext : SynchronizationContext
    {
        private int _posted;

        public int Posted => Volatile.Read(ref _posted);

        public override void Post(SendOrPostCallback d, object? state) => Interlocked.Increment(ref _posted);

        public override void Send(SendOrPostCallback d, object? state) => throw new NotSupportedException();
    }

    [Fact]
    public async Task StartAsync_OnAThreadWithASynchronizationContext_StartsTheWorkersOnThePool()
    {
        // Regression (fixpoint r1 pre-commit review): the workers' first hop off the starting
        // thread was Task.Yield, which posts to the caller's SynchronizationContext — so a host
        // started on a UI thread or under any single-threaded context had no worker running until
        // that thread pumped, and deadlocked if it then blocked on a job's result.
        var probe = new DrainProbe();
        probe.ReleaseFirst.TrySetResult();
        await using var provider = new ServiceCollection().AddSingleton<IDrainProbe>(probe).BuildServiceProvider();
        var transport = new InMemoryWorkerTransport();
        var executor = new WorkerJobExecutor(provider.GetRequiredService<IServiceScopeFactory>(), NullLogger<WorkerJobExecutor>.Instance);
        var host = new InMemoryWorkerHost(transport, executor, NullLogger<InMemoryWorkerHost>.Instance);

        var context = new NeverPumpedSynchronizationContext();
        var previous = SynchronizationContext.Current;
        Task start;
        SynchronizationContext.SetSynchronizationContext(context);
        try
        {
            start = host.StartAsync(CancellationToken.None);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }

        await start;
        await transport.PublishAsync(OverflowJob("context-free"));

        // Hang guard only: the old workers were stuck in the context's never-pumped queue.
        await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, context.Posted);
        await host.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, transport.OutstandingJobs);
    }

    [Fact]
    public async Task PumpOverflow_UnderConcurrentPumpers_NeitherDuplicatesNorLosesJobs()
    {
        // Regression: the pump's peek/write/dequeue ran unguarded, so two workers pumping at once
        // could both peek job X, both write it, then dequeue X AND its neighbor Y — X executed
        // twice and Y was silently lost while the outstanding counter still balanced (X's two
        // executions paid for both increments), so even the shutdown drain saw nothing wrong.
        // Barrier-released pumpers over many rounds make that interleaving overwhelmingly likely
        // on the unguarded code; under the pump gate every round is exact.
        var transport = new InMemoryWorkerTransport(Options.Create(new InMemoryWorkerTransportOptions
        {
            QueueCapacity = 64,
            WorkerCount = 4
        }));
        var overflow = (System.Collections.Concurrent.ConcurrentQueue<InMemoryWorkerTransport.QueuedJob>)
            typeof(InMemoryWorkerTransport)
                .GetField("_overflow", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(transport)!;

        const int pumpers = 4;
        const int jobsPerRound = 8;
        for (var round = 0; round < 200; round++)
        {
            for (var job = 0; job < jobsPerRound; job++)
                overflow.Enqueue(new InMemoryWorkerTransport.QueuedJob(OverflowJob($"{round}-{job}"), null));

            using var start = new Barrier(pumpers);
            await Task.WhenAll(Enumerable.Range(0, pumpers).Select(_ => Task.Run(() =>
            {
                start.SignalAndWait();
                transport.PumpOverflow();
            })));

            var received = new List<string>();
            while (transport.Reader.TryRead(out var queued))
                received.Add(queued.Job.CorrelationId!);

            Assert.Empty(overflow);
            Assert.Equal(jobsPerRound, received.Count);
            Assert.Equal(jobsPerRound, received.Distinct().Count());
        }
    }

    private static WorkerJobEnvelope OverflowJob(string correlationId)
        => new()
        {
            CorrelationId = correlationId,
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IDrainProbe).FullName!,
                MethodName = nameof(IDrainProbe.RunAsync),
                Params = []
            }
        };
}
