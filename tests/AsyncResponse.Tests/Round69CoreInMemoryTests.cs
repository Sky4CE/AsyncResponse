using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Transactions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The in-memory channel and transport where they run the application's own code: who may wait for
/// whom, in which order a wait takes what was published to it, and what a job takes over from the
/// code that published it.
/// </summary>
public sealed class Round69CoreInMemoryTests
{
    private const string CorrelationId = "round69-core";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static OperationResult Progress() => new() { Status = OperationStatus.Running };

    private static OperationResult Completed(string message = "done") => new() { Status = OperationStatus.Completed, Message = message };

    private static ServiceProvider BuildProvider(TimeProvider? clock = null, Action<IServiceCollection>? configure = null, Action<InMemoryWorkerTransportOptions>? transport = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.ClearProviders());
        if (clock is not null)
            services.AddSingleton(clock);
        configure?.Invoke(services);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport(transport);
        return services.BuildServiceProvider();
    }

    private static async Task<InMemoryWorkerHost> StartWorkersAsync(IServiceProvider provider)
    {
        var host = new InMemoryWorkerHost(
            provider.GetRequiredService<InMemoryWorkerTransport>(),
            provider.GetRequiredService<WorkerJobExecutor>(),
            NullLogger<InMemoryWorkerHost>.Instance,
            provider.GetService<TimeProvider>());
        await host.StartAsync(CancellationToken.None);
        return host;
    }

    // ----- a worker never waits for room that only it can make -----

    public interface IProgressJobs
    {
        Task ReportProgressAsync(string correlationId, bool raw);

        Task CompleteAsync(string? correlationId);

        Task FillerAsync();

        Task FollowUpAsync();
    }

    private sealed class ProgressSignals
    {
        public TaskCompletionSource WorkerBusy { get; } = NewSignal();

        public TaskCompletionSource QueueFilled { get; } = NewSignal();

        public TaskCompletionSource ProgressPublished { get; } = NewSignal();

        public TaskCompletionSource ResponsePublished { get; } = NewSignal();

        public TaskCompletionSource FollowUpRan { get; } = NewSignal();
    }

    private sealed class ProgressJobs(IAsyncResponsePublisher publisher, IAsyncResponseIngress ingress, ProgressSignals signals) : IProgressJobs
    {
        public async Task ReportProgressAsync(string correlationId, bool raw)
        {
            signals.WorkerBusy.TrySetResult();
            await signals.QueueFilled.Task;

            if (raw)
                await ingress.HandleResponseMessageAsync("""{"Status":1}""", correlationId);
            else
                await publisher.SetResponse(Progress(), correlationId);
            signals.ProgressPublished.TrySetResult();
        }

        /// <summary>Keeps its worker until the queue is full, and publishes the last response then, if it is to.</summary>
        public async Task CompleteAsync(string? correlationId)
        {
            signals.WorkerBusy.TrySetResult();
            await signals.QueueFilled.Task;

            if (correlationId is not null)
                await publisher.SetResponse(Completed(), correlationId);
            signals.ResponsePublished.TrySetResult();
        }

        public Task FillerAsync() => Task.CompletedTask;

        public Task FollowUpAsync()
        {
            signals.FollowUpRan.TrySetResult();
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// A request handler waits, and its predicate enqueues a follow-up for each progress message. The
    /// only worker publishes that progress while the queue is full: the predicate runs on the worker's
    /// own flow, so room it waits for can never come.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AFollowUpEnqueuedByAPredicateOnAWorkersPublish_DoesNotWaitForRoomInTheQueue(bool delayed, bool raw)
    {
        var signals = new ProgressSignals();
        await using var provider = BuildProvider(
            configure: services => services.AddSingleton(signals).AddScoped<IProgressJobs, ProgressJobs>(),
            transport: options =>
            {
                options.WorkerCount = 1;
                options.QueueCapacity = 1;
                options.DelayedJobCapacity = 1;
            });
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var rejected = false;
        var started = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var wait = builder.For<OperationResult>()
            .WithTimeout(TimeSpan.FromMinutes(5))
            .Until(async result =>
            {
                if (result.Status != OperationStatus.Running)
                    return true;

                if (!delayed)
                {
                    await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync());
                    return false;
                }

                try
                {
                    await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync(), TimeSpan.FromHours(1));
                }
                catch (InvalidOperationException)
                {
                    // The documented answer inside a job at the bound of delayed jobs.
                    rejected = true;
                }

                return false;
            })
            .WaitAsync(async context =>
            {
                var id = context.CorrelationId;
                await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.ReportProgressAsync(id, raw));
                started.TrySetResult(id);
            });

        var correlationId = await started.Task.WaitAsync(HangGuard);
        await signals.WorkerBusy.Task.WaitAsync(HangGuard);
        await (delayed
            ? builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FillerAsync(), TimeSpan.FromHours(1))
            : builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FillerAsync())).WaitAsync(HangGuard);
        signals.QueueFilled.TrySetResult();

        await signals.ProgressPublished.Task.WaitAsync(HangGuard);
        if (delayed)
            Assert.True(rejected, "the delayed follow-up was neither rejected nor left waiting");
        else
            await signals.FollowUpRan.Task.WaitAsync(HangGuard);

        await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Completed(), correlationId).WaitAsync(HangGuard);
        Assert.Equal("done", (await wait.WaitAsync(HangGuard)).Message);
    }

    /// <summary>
    /// One worker, busy with a job that <paramref name="completes"/> the wait or does not touch it, and no room
    /// left for another job: neither in the queue nor among the delayed ones.
    /// </summary>
    private static async Task FillAsync(IServiceProvider provider, bool completes)
    {
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var correlationId = completes ? CorrelationId : null;
        await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.CompleteAsync(correlationId)).WaitAsync(HangGuard);
        await provider.GetRequiredService<ProgressSignals>().WorkerBusy.Task.WaitAsync(HangGuard);
        await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FillerAsync()).WaitAsync(HangGuard);
        await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FillerAsync(), TimeSpan.FromHours(1)).WaitAsync(HangGuard);
    }

    private static ServiceProvider BuildFullProvider(ProgressSignals signals, TimeProvider? clock = null, int overflow = 1)
        => BuildProvider(
            clock,
            services => services.AddSingleton(signals).AddScoped<IProgressJobs, ProgressJobs>(),
            options =>
            {
                options.WorkerCount = 1;
                options.QueueCapacity = 1;
                options.InJobOverflowCapacity = overflow;
                options.DelayedJobCapacity = 1;
            });

    /// <summary>
    /// A webhook publishes the progress message, so the predicate's job is an external producer's and waits
    /// for room. Then the only worker publishes the last response and lines up behind that predicate: whoever
    /// could make the room waits for the one that waits for it.
    /// </summary>
    /// <param name="delayed">Whether the predicate enqueues a delayed job, which waits for a place among those.</param>
    /// <param name="links">
    /// How many waits lie between the one the worker answers and the one whose predicate enqueues; the
    /// predicate of each passes the progress on to the next.
    /// </param>
    /// <param name="busy">
    /// Whether each of them is held by a webhook of its own, so that the predicates stand in line, one behind
    /// the other, instead of running on one flow.
    /// </param>
    [Theory]
    [InlineData(false, 0, false)]
    [InlineData(true, 0, false)]
    [InlineData(false, 1, false)]
    [InlineData(false, 1, true)]
    [InlineData(true, 1, true)]
    [InlineData(false, 2, true)]
    public async Task AFollowUpEnqueuedByAPredicateThatAWorkerWaitsFor_DoesNotWaitForRoomEither(bool delayed, int links, bool busy)
    {
        var signals = new ProgressSignals();
        await using var provider = BuildFullProvider(signals, overflow: links + 1);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var rejected = false;

        async ValueTask<bool> EnqueueAsync(OperationResult result)
        {
            if (result.Status != OperationStatus.Running)
                return true;

            try
            {
                await (delayed
                    ? builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync(), TimeSpan.FromHours(1))
                    : builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync()));
            }
            catch (InvalidOperationException) when (delayed)
            {
                rejected = true;
            }

            return false;
        }

        static string IdOf(int link) => link == 0 ? CorrelationId : $"{CorrelationId}-{link}";

        var waiters = new List<IAsyncResponseWaiter<OperationResult>>();
        for (var link = 0; link <= links; link++)
        {
            waiters.Add(await CreateWaiterAsync(
                provider,
                IdOf(link),
                link == links ? EnqueueAsync : PassingOnTo(publisher, IdOf(link + 1)),
                TimeSpan.FromMinutes(5)));
        }

        await FillAsync(provider, completes: true);
        var publishes = new List<Task>();
        for (var link = busy ? links : 0; link >= 0; link--)
        {
            publishes.Add(publisher.SetResponse(Progress(), IdOf(link)));
            Assert.False(publishes[^1].IsCompleted);
        }

        signals.QueueFilled.SetResult();

        await signals.ResponsePublished.Task.WaitAsync(HangGuard);
        await Task.WhenAll(publishes).WaitAsync(HangGuard);
        Assert.Equal("done", (await waiters[0].ResponseTask.WaitAsync(HangGuard)).Message);
        if (delayed)
            Assert.True(rejected, "the delayed follow-up was neither rejected nor left waiting");
        else
            await signals.FollowUpRan.Task.WaitAsync(HangGuard);
        foreach (var waiter in waiters)
            await waiter.DisposeAsync();
    }

    /// <summary>A predicate that hands each progress message to another wait, as one step of a larger operation does.</summary>
    private static Func<OperationResult, ValueTask<bool>> PassingOnTo(IAsyncResponsePublisher publisher, string correlationId)
        => async result =>
        {
            if (result.Status != OperationStatus.Running)
                return true;

            await publisher.SetResponse(result, correlationId);
            return false;
        };

    /// <summary>The overflow is bounded. A follow-up that does not fit there either is refused: that costs its wait, and not every job of the process.</summary>
    [Fact]
    public async Task AFollowUpThatFitsNowhere_FailsTheWaitWhosePredicateMadeIt_AndTheWorkerGoesOn()
    {
        var signals = new ProgressSignals();
        await using var provider = BuildFullProvider(signals, overflow: 0);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync());
            return false;
        }, TimeSpan.FromMinutes(5));
        await FillAsync(provider, completes: true);

        var progress = provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Progress(), CorrelationId);
        signals.QueueFilled.SetResult();

        await signals.ResponsePublished.Task.WaitAsync(HangGuard);
        await progress.WaitAsync(HangGuard);
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        Assert.Contains("completion predicate", refusal.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(InMemoryWorkerTransportOptions.InJobOverflowCapacity), refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// As long as no worker waits for the predicate, its job is an external producer's like any other and
    /// feels the full queue. Taken into the overflow whoever publishes, such jobs would fill it, and the
    /// follow-ups of running jobs would be refused. That another wait's predicate stands in line behind it
    /// makes no difference, if no worker waits for that one: under load one always does, where many waits
    /// pass their progress on to the same.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFollowUpEnqueuedByAPredicateThatNoWorkerWaitsFor_WaitsForRoom(bool anotherPredicateInLine)
    {
        var signals = new ProgressSignals();
        await using var provider = BuildFullProvider(signals);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var transport = provider.GetRequiredService<InMemoryWorkerTransport>();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        InMemoryWorkerTransport.IPredicateFlow? predicate = null;
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            predicate = InMemoryWorkerTransport.InJobScope.Predicate;
            await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync());
            return false;
        }, TimeSpan.FromMinutes(5));
        await using var other = await CreateWaiterAsync(provider, $"{CorrelationId}-other", PassingOnTo(publisher, CorrelationId), TimeSpan.FromMinutes(5));
        await FillAsync(provider, completes: false);

        var progress = publisher.SetResponse(Progress(), CorrelationId);
        Assert.False(progress.IsCompleted);
        var workerWaits = predicate!.WorkerWaits;
        var behind = anotherPredicateInLine ? publisher.SetResponse(Progress(), $"{CorrelationId}-other") : Task.CompletedTask;
        Assert.False(workerWaits.IsCompleted, "the job goes to the overflow although no worker waits for its predicate");
        Assert.Equal(anotherPredicateInLine, !behind.IsCompleted);
        Assert.Equal(0, transport.OverflowDepth);

        signals.QueueFilled.SetResult();
        await Task.WhenAll(progress, behind).WaitAsync(HangGuard);
        await signals.FollowUpRan.Task.WaitAsync(HangGuard);
        Assert.False(waiter.ResponseTask.IsCompleted);
    }

    /// <summary>The same for a delayed job, which waits until one that is held falls due and enters the queue.</summary>
    [Fact]
    public async Task ADelayedFollowUpEnqueuedByAPredicateThatNoWorkerWaitsFor_WaitsForRoom()
    {
        var signals = new ProgressSignals();
        var clock = new VirtualTimeProvider();
        await using var provider = BuildFullProvider(signals, clock);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var transport = provider.GetRequiredService<InMemoryWorkerTransport>();
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync(), TimeSpan.FromHours(1));
            return false;
        }, TimeSpan.FromDays(1));
        await FillAsync(provider, completes: false);
        signals.QueueFilled.SetResult();

        var progress = provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Progress(), CorrelationId);
        Assert.False(progress.IsCompleted);
        clock.Advance(TimeSpan.FromHours(1));

        await progress.WaitAsync(HangGuard);
        await signals.FollowUpRan.Task.WaitAsync(HangGuard); // its own hour was over as well by then
        Assert.Equal(0, transport.DelayedJobsHeld);
        Assert.False(waiter.ResponseTask.IsCompleted);
    }

    /// <summary>A predicate that stops waiting for room by itself gets its cancellation, and its job is not queued behind its back.</summary>
    [Fact]
    public async Task APredicateThatStopsWaitingForRoom_IsToldSo()
    {
        var signals = new ProgressSignals();
        await using var provider = BuildFullProvider(signals);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        var transport = provider.GetRequiredService<InMemoryWorkerTransport>();
        using var enough = new CancellationTokenSource();
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            await builder.EnqueueWorkerAsync<IProgressJobs>(jobs => jobs.FollowUpAsync(), enough.Token);
            return false;
        }, TimeSpan.FromMinutes(5));
        await FillAsync(provider, completes: false);
        var outstanding = transport.OutstandingJobs;

        var progress = provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Progress(), CorrelationId);
        Assert.False(progress.IsCompleted);
        await enough.CancelAsync();

        await progress.WaitAsync(HangGuard);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        Assert.Equal((outstanding, 0), (transport.OutstandingJobs, transport.OverflowDepth));
        signals.QueueFilled.SetResult();
    }

    // ----- a publisher waits no longer than the wait lives -----

    public enum WaitEnd
    {
        Timeout,
        Dispose,
        KeepingDispose,
        Abandon
    }

    private static Task<IAsyncResponseWaiter<OperationResult>> CreateWaiterAsync(IServiceProvider provider, string correlationId, Func<OperationResult, ValueTask<bool>> until, TimeSpan timeout)
        => provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter(correlationId, until, timeout);

    /// <summary>
    /// Two inbound responses, one inside a predicate that never returns and one queued behind it. A
    /// response subscriber awaits both calls before it reads the next message, so neither may outlive
    /// the wait it was for.
    /// </summary>
    [Theory]
    [InlineData(WaitEnd.Timeout)]
    [InlineData(WaitEnd.Dispose)]
    [InlineData(WaitEnd.KeepingDispose)]
    [InlineData(WaitEnd.Abandon)]
    public async Task APredicateThatNeverReturns_HoldsItsPublishersOnlyUntilTheWaitEnds(WaitEnd end)
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(clock);
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = NewSignal();
        var calls = 0;
        var waiter = await CreateWaiterAsync(provider, CorrelationId, _ =>
        {
            Interlocked.Increment(ref calls);
            entered.TrySetResult();
            return new ValueTask<bool>(never.Task);
        }, TimeSpan.FromMinutes(10));
        var ingress = provider.GetRequiredService<IAsyncResponseIngress>();

        var running = ingress.HandleResponseMessageAsync("""{"Status":1}""", CorrelationId);
        await entered.Task.WaitAsync(HangGuard);
        var queued = ingress.HandleResponseMessageAsync("""{"Status":2}""", CorrelationId);
        Assert.False(running.IsCompleted);
        Assert.False(queued.IsCompleted);

        var ending = end switch
        {
            WaitEnd.Dispose => waiter.DisposeAsync().AsTask(),
            WaitEnd.KeepingDispose => ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask(),
            WaitEnd.Abandon => provider.GetRequiredService<InMemoryAsyncResponseChannel>().AbandonAllAsync().AsTask(),
            _ => Task.CompletedTask
        };
        if (end == WaitEnd.Timeout)
            clock.Advance(TimeSpan.FromMinutes(10));

        // The budget the wait's end gives a delivery in flight.
        clock.Advance(new InMemoryAsyncResponseOptions().DisposalDrainTimeout);

        await Task.WhenAll(running, queued, ending).WaitAsync(HangGuard);
        Assert.Equal(1, Volatile.Read(ref calls));
        Assert.Equal(0L, await provider.GetRequiredService<IActiveSubscriberProbe>().CountActiveSubscribersAsync(CorrelationId));
        if (end == WaitEnd.Abandon)
            Assert.True(waiter.ResponseTask.IsCanceled);
        else
            await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
    }

    /// <summary>The same shape without anything hanging: the predicate waits for its own publish, the publish for the predicate.</summary>
    [Fact]
    public async Task APredicateThatPublishesToItsOwnWait_IsReleasedWhenTheWaitEnds()
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var entered = NewSignal();
        var predicateLeft = NewSignal();
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            entered.TrySetResult();
            await publisher.SetResponse(Completed(), CorrelationId);
            predicateLeft.TrySetResult();
            return true;
        }, TimeSpan.FromMinutes(10));

        var publish = publisher.SetResponse(Progress(), CorrelationId);
        await entered.Task.WaitAsync(HangGuard);
        clock.Advance(TimeSpan.FromMinutes(10));
        clock.Advance(new InMemoryAsyncResponseOptions().DisposalDrainTimeout);

        await predicateLeft.Task.WaitAsync(HangGuard);
        await publish.WaitAsync(HangGuard);
        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
    }

    /// <summary>A dispose from inside the predicate waits for the delivery it is part of. The drain budget ends that, whatever else is queued.</summary>
    [Fact]
    public async Task APredicateThatDisposesItsOwnWait_EndsWithTheDrainBudget()
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var entered = NewSignal();
        var disposing = NewSignal();
        var mayDispose = NewSignal();
        IAsyncResponseWaiter<OperationResult>? waiter = null;
        waiter = await CreateWaiterAsync(provider, CorrelationId, async _ =>
        {
            entered.TrySetResult();
            await mayDispose.Task;
            var disposal = waiter!.DisposeAsync();
            disposing.TrySetResult();
            await disposal;
            return true;
        }, TimeSpan.FromMinutes(10));

        var running = publisher.SetResponse(Progress(), CorrelationId);
        await entered.Task.WaitAsync(HangGuard);
        var ahead = publisher.SetResponse(Completed("ahead of the dispose"), CorrelationId);
        mayDispose.SetResult();
        await disposing.Task.WaitAsync(HangGuard);
        var behind = publisher.SetResponse(Completed("behind the dispose"), CorrelationId);
        clock.Advance(new InMemoryAsyncResponseOptions().DisposalDrainTimeout);

        await Task.WhenAll(running, ahead, behind).WaitAsync(HangGuard);
        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
    }

    // ----- a wait takes what was accepted before it ends, in order -----

    private const int Rounds = 200;

    /// <summary>
    /// The final response is parked behind a progress message when the wait ends at the very moment the
    /// progress message is done. Its publish reports success, so it has to arrive.
    /// <para>
    /// <c>release</c> runs its continuations inline on purpose: when <c>SetResult</c> returns, the
    /// progress message has given up its turn, and the parked publisher has not been resumed yet.
    /// </para>
    /// </summary>
    [Theory]
    [InlineData(WaitEnd.Dispose)]
    [InlineData(WaitEnd.KeepingDispose)]
    [InlineData(WaitEnd.Timeout)]
    public Task AResponseAcceptedBeforeTheWaitEnds_IsNotOvertakenByTheEnd(WaitEnd end) => Task.Run(async () =>
    {
        var clock = new VirtualTimeProvider();
        await using var provider = BuildProvider(clock);
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var store = provider.GetRequiredService<IRecoveryStateStore>();
        var lost = 0;
        var registrationsLeft = 0;
        for (var round = 0; round < Rounds; round++)
        {
            var correlationId = $"{CorrelationId}-{round}";
            var entered = NewSignal();
            var release = new TaskCompletionSource();
            var waiter = await CreateWaiterAsync(provider, correlationId, async result =>
            {
                if (result.Status != OperationStatus.Running)
                    return true;

                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
                return false;
            }, TimeSpan.FromMinutes(1));

            var progress = publisher.SetResponse(Progress(), correlationId);
            await entered.Task.WaitAsync(HangGuard).ConfigureAwait(false);
            var final = publisher.SetResponse(Completed(), correlationId);
            Assert.False(final.IsCompleted);

            release.SetResult();
            var ending = Task.CompletedTask;
            switch (end)
            {
                case WaitEnd.Dispose:
                    ending = waiter.DisposeAsync().AsTask();
                    break;
                case WaitEnd.KeepingDispose:
                    ending = ((IRecoveryRetainingWaiter)waiter).DisposeKeepingRecoveryAsync().AsTask();
                    break;
                default:
                    clock.Advance(TimeSpan.FromMinutes(1));
                    break;
            }

            await Task.WhenAll(progress, final, ending).WaitAsync(HangGuard).ConfigureAwait(false);
            await ((Task)waiter.ResponseTask).WaitAsync(HangGuard).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (!waiter.ResponseTask.IsCompletedSuccessfully)
                lost++;
            registrationsLeft += (await store.GetAllAsync(correlationId).ConfigureAwait(false)).Count;
        }

        Assert.True(lost == 0 && registrationsLeft == 0, $"{lost} of {Rounds} accepted responses were lost, {registrationsLeft} registration(s) left behind");
    });

    [Fact]
    public async Task QueuedResponses_ReachThePredicateInTheOrderTheyWerePublished_WithoutTheOnesGivenUp()
    {
        await using var provider = BuildProvider();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var seen = new List<string>();
        var entered = NewSignal();
        var release = NewSignal();
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async result =>
        {
            lock (seen)
                seen.Add(result.Message!);
            entered.TrySetResult();
            await release.Task;
            return result.Status == OperationStatus.Completed;
        }, TimeSpan.FromMinutes(5));

        var publishes = new List<Task> { publisher.SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "0" }, CorrelationId) };
        await entered.Task.WaitAsync(HangGuard);
        using var givenUp = new CancellationTokenSource();
        Task? cancelled = null;
        for (var i = 1; i <= 5; i++)
        {
            var publish = publisher.SetResponse(
                new OperationResult { Status = i == 5 ? OperationStatus.Completed : OperationStatus.Running, Message = $"{i}" },
                CorrelationId,
                i == 3 ? givenUp.Token : CancellationToken.None);
            if (i == 3)
                cancelled = publish;
            else
                publishes.Add(publish);
        }

        await givenUp.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled!.WaitAsync(HangGuard));
        release.SetResult();

        await Task.WhenAll(publishes).WaitAsync(HangGuard);
        Assert.Equal("5", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.Equal(["0", "1", "2", "4", "5"], seen);
    }

    /// <summary>
    /// A publisher gives up at the moment its turn comes. Whoever is behind it must still get a turn,
    /// or the wait never sees another response.
    /// </summary>
    [Fact]
    public Task APublisherThatGivesUpAsItsTurnComes_PassesTheTurnOn() => Task.Run(async () =>
    {
        await using var provider = BuildProvider();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        for (var round = 0; round < Rounds; round++)
        {
            var correlationId = $"{CorrelationId}-{round}";
            var entered = NewSignal();
            var release = new TaskCompletionSource();
            await using var waiter = await CreateWaiterAsync(provider, correlationId, async result =>
            {
                if (result.Status != OperationStatus.Running)
                    return true;

                if (entered.TrySetResult())
                    await release.Task.ConfigureAwait(false);
                return false;
            }, TimeSpan.FromMinutes(5));

            using var givenUp = new CancellationTokenSource();
            var first = publisher.SetResponse(Progress(), correlationId);
            await entered.Task.WaitAsync(HangGuard).ConfigureAwait(false);
            var second = publisher.SetResponse(Progress(), correlationId, givenUp.Token);
            var third = publisher.SetResponse(Completed(), correlationId);

            release.SetResult();
            givenUp.Cancel();

            await Task.WhenAll(first, third).WaitAsync(HangGuard).ConfigureAwait(false);
            await second.WaitAsync(HangGuard).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard).ConfigureAwait(false)).Message);
        }
    });

    /// <summary>
    /// Publishers arrive, give up and are served in every interleaving the machine produces. A turn that
    /// got lost on the way would leave the last response waiting for ever, and one given out twice would
    /// run two predicates at once.
    /// </summary>
    [Fact]
    public Task ManyPublishersThatComeAndGo_NeverLoseATurnOrShareOne() => Task.Run(async () =>
    {
        const int Publishers = 8;
        await using var provider = BuildProvider();
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        var inside = 0;
        var shared = 0;
        await using var waiter = await CreateWaiterAsync(provider, CorrelationId, async result =>
        {
            if (result.Status != OperationStatus.Running)
                return true;

            if (Interlocked.Increment(ref inside) != 1)
                Interlocked.Increment(ref shared);
            await Task.Yield();
            Interlocked.Decrement(ref inside);
            return false;
        }, TimeSpan.FromMinutes(5));

        await Task.WhenAll(Enumerable.Range(0, Publishers).Select(number => Task.Run(async () =>
        {
            for (var round = 0; round < Rounds; round++)
            {
                using var givenUp = new CancellationTokenSource();
                var publish = publisher.SetResponse(Progress(), CorrelationId, givenUp.Token);
                if ((number + round) % 3 == 0)
                    givenUp.Cancel();
                await publish.WaitAsync(HangGuard).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                Assert.True(publish.IsCompletedSuccessfully || publish.IsCanceled, $"{publish.Status}");
            }
        })));

        await publisher.SetResponse(Completed(), CorrelationId).WaitAsync(HangGuard);
        Assert.Equal("done", (await waiter.ResponseTask.WaitAsync(HangGuard)).Message);
        Assert.Equal(0, shared);
    });

    // ----- a job is no part of the operation that published it -----

    public interface IAmbientJobs
    {
        Task ObserveAsync(int failures);

        Task OpenAScopeAsync();
    }

    private sealed class AmbientProbe
    {
        private int _attempts;

        public AsyncLocal<string?> Tenant { get; } = new();

        public TaskCompletionSource MayLook { get; } = NewSignal();

        public TaskCompletionSource Done { get; } = NewSignal();

        public List<(string? Transaction, string? Tenant)> Seen { get; } = [];

        public int NextAttempt() => Interlocked.Increment(ref _attempts);

        public void Look()
        {
            string? transaction;
            try
            {
                transaction = Transaction.Current?.TransactionInformation.LocalIdentifier;
            }
            catch (InvalidOperationException)
            {
                // What the reader of a completed scope gets, and any driver that opens a connection in it.
                transaction = "a completed scope";
            }

            lock (Seen)
                Seen.Add((transaction, Tenant.Value));
        }
    }

    private sealed class AmbientJobs(AmbientProbe probe) : IAmbientJobs
    {
        public async Task ObserveAsync(int failures)
        {
            var attempt = probe.NextAttempt();
            await probe.MayLook.Task;
            probe.Look();
            await Task.Yield();
            probe.Look();
            if (attempt <= failures)
                throw new InvalidOperationException("the first attempt fails");

            probe.Done.TrySetResult();
        }

        public async Task OpenAScopeAsync()
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            await Task.Yield();
            probe.Look();
            scope.Complete();
            probe.Done.TrySetResult();
        }
    }

    private static ServiceProvider BuildAmbientProvider(AmbientProbe probe, TimeProvider? clock = null)
        => BuildProvider(
            clock,
            services => services.AddSingleton(probe).AddScoped<IAmbientJobs, AmbientJobs>(),
            options => options.RetryBaseDelay = TimeSpan.FromMilliseconds(1));

    /// <summary>
    /// The scope is still open while the job runs, so whatever the job wrote would be the publisher's to
    /// commit or roll back. Everything else the publisher had on its flow still reaches the job.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task AJobPublishedInsideATransaction_RunsOutsideIt_OnEveryAttempt(bool delayed, bool scopeCompleted)
    {
        var probe = new AmbientProbe();
        var clock = delayed ? new VirtualTimeProvider() : null;
        await using var provider = BuildAmbientProvider(probe, clock);
        using var host = await StartWorkersAsync(provider);
        var builder = provider.GetRequiredService<IAsyncResponseBuilder>();
        probe.Tenant.Value = "acme";

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var publishers = Transaction.Current!;
            if (delayed)
            {
                await builder.EnqueueWorkerAsync<IAmbientJobs>(jobs => jobs.ObserveAsync(0), TimeSpan.FromMinutes(5));
                clock!.Advance(TimeSpan.FromMinutes(5));
            }
            else
            {
                await builder.EnqueueWorkerAsync<IAmbientJobs>(jobs => jobs.ObserveAsync(1));
            }

            Assert.Same(publishers, Transaction.Current);
            if (scopeCompleted)
                scope.Complete();
            probe.MayLook.SetResult();
            await probe.Done.Task.WaitAsync(HangGuard);
        }

        Assert.Equal(delayed ? 2 : 4, probe.Seen.Count);
        Assert.All(probe.Seen, seen => Assert.Equal((null, "acme"), seen));
    }

    [Fact]
    public async Task AScopeOpenedByAJob_IsATransactionOfItsOwn()
    {
        var probe = new AmbientProbe();
        await using var provider = BuildAmbientProvider(probe);
        using var host = await StartWorkersAsync(provider);
        string publishers;

        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            publishers = Transaction.Current!.TransactionInformation.LocalIdentifier;
            await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IAmbientJobs>(jobs => jobs.OpenAScopeAsync());
            await probe.Done.Task.WaitAsync(HangGuard);
        }

        var own = Assert.Single(probe.Seen).Transaction;
        Assert.NotNull(own);
        Assert.NotEqual(publishers, own);
    }

    // ----- a job's span knows its publisher's by its ids -----

    public interface IHopJobs
    {
        Task HopAsync(int remaining, bool delayed);
    }

    private sealed class HopProbe
    {
        public TaskCompletionSource<int> SpansReachable { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public (ActivityTraceId TraceId, string? Tenant) Ambient { get; set; }
    }

    private sealed class HopJobs(IAsyncResponseBuilder builder, HopProbe probe) : IHopJobs
    {
        public async Task HopAsync(int remaining, bool delayed)
        {
            if (remaining > 0)
            {
                var next = remaining - 1;
                await (delayed
                    ? builder.EnqueueWorkerAsync<IHopJobs>(jobs => jobs.HopAsync(next, delayed), TimeSpan.FromMilliseconds(1))
                    : builder.EnqueueWorkerAsync<IHopJobs>(jobs => jobs.HopAsync(next, delayed)));
                return;
            }

            var reachable = 0;
            for (var span = Activity.Current; span is not null; span = span.Parent)
                reachable++;
            probe.Ambient = (Activity.Current?.TraceId ?? default, Activity.Current?.GetBaggageItem("tenant"));
            probe.SpansReachable.TrySetResult(reachable);
        }
    }

    /// <summary>
    /// A job that enqueues its own successor. Each hop's span held the span of the hop before it, so the
    /// newest one kept every span since the first hop in memory.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AJobThatContinuesItself_DoesNotKeepTheSpansOfItsEarlierHops(bool delayed)
    {
        using var activities = new AsyncResponseActivityCollector();
        var trace = Activity.Current!;
        trace.AddBaggage("tenant", "acme");
        var probe = new HopProbe();
        await using var provider = BuildProvider(configure: services => services.AddSingleton(probe).AddScoped<IHopJobs, HopJobs>());
        using var host = await StartWorkersAsync(provider);

        await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IHopJobs>(jobs => jobs.HopAsync(50, delayed));
        var reachable = await probe.SpansReachable.Task.WaitAsync(HangGuard);

        Assert.True(reachable <= 10, $"{reachable} spans are reachable from the last of 50 hops");
        // Still the same trace, and the baggage that came with it.
        Assert.Equal((trace.TraceId, "acme"), probe.Ambient);
    }

    [Fact]
    public async Task AJobsSpan_IsStillTheChildOfTheSpanThatPublishedIt()
    {
        using var activities = new AsyncResponseActivityCollector();
        var probe = new HopProbe();
        await using var provider = BuildProvider(configure: services => services.AddSingleton(probe).AddScoped<IHopJobs, HopJobs>());
        using (var host = await StartWorkersAsync(provider))
        {
            await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IHopJobs>(jobs => jobs.HopAsync(0, false));
            await probe.SpansReachable.Task.WaitAsync(HangGuard);
            await host.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        var published = Assert.Single(activities.All(), span => span.OperationName == "asyncresponse.worker.publish");
        var executed = Assert.Single(activities.All(), span => span.OperationName == "asyncresponse.worker.execute");
        Assert.Equal(published.TraceId, executed.TraceId);
        Assert.Equal(published.SpanId, executed.ParentSpanId);
        Assert.False(executed.HasRemoteParent);
        Assert.Equal(ActivityKind.Consumer, executed.Kind);
        Assert.Equal(nameof(IHopJobs.HopAsync), AsyncResponseActivityCollector.Tag(executed, "asyncresponse.worker.method"));
        Assert.Null(executed.Parent);
    }
}

/// <summary>The recovery watchdog's first scan counts from the start of the host.</summary>
public sealed class Round69CoreWatchdogTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private sealed class EmptyStore : IRecoveryStateScanner
    {
        public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    /// <summary>Holds the watchdog's thread at its first log line, which comes before the first wait.</summary>
    private sealed class HoldingLogger(ManualResetEventSlim release) : ILogger<AsyncResponseWatchdog>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Assert.True(release.Wait(HangGuard));
    }

    /// <summary>
    /// The loop of a background service starts on the thread pool, some time after the host. Here the
    /// clock has passed the startup delay by then. Counted from the loop's own first look, the scan was due
    /// one more startup delay later, on a clock that a test does not move any further.
    /// </summary>
    [Fact]
    public async Task AFirstScanDueBeforeTheWatchdogsThreadGotGoing_StillRuns()
    {
        using var release = new ManualResetEventSlim();
        var clock = new VirtualTimeProvider();
        var options = new AsyncResponseWatchdogOptions { IntervalJitter = TimeSpan.Zero };
        var state = new AsyncResponseWatchdogState();
        using var watchdog = new AsyncResponseWatchdog(
            [new EmptyStore()],
            [],
            state,
            Options.Create(new AsyncResponseOptions { Watchdog = options }),
            new HoldingLogger(release),
            clock);
        try
        {
            await watchdog.StartAsync(CancellationToken.None);
            clock.Advance(options.StartupDelay);
        }
        finally
        {
            release.Set();
        }

        using var guard = new CancellationTokenSource(HangGuard);
        while (state.Latest is null && clock.NextTimerDueAt is null)
            await Task.Delay(10, guard.Token);

        Assert.True(state.Latest is not null, $"the first scan is due at {clock.NextTimerDueAt:O}, and it is {clock.GetUtcNow():O}");
        await watchdog.StopAsync(CancellationToken.None);
    }
}
