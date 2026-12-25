using AsyncResponse.Testing;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// What a subscriber does when more deliveries only wait than are meant to: it goes on, because what they wait for may be a job
/// behind them, but it does not take in everything there is.
/// </summary>
public sealed class Round71DeliverySlotsTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    /// <summary>
    /// A backlog of flows that wait for a slow system, or of wake-ups while the flow store is away. One replica must not take
    /// all of it in hand: each one costs a scope, a renewal every few seconds and a request to that system.
    /// </summary>
    [Theory]
    [InlineData(1, 2)]
    [InlineData(3, 2)]
    public async Task PastTheLimit_OneMoreIsTakenPerSecond(int places, int limit)
    {
        var clock = new VirtualTimeProvider();
        var slots = new DeliverySlots(places, limit, clock: clock);
        var queue = new Queue(slots, length: 50);
        var loop = queue.TakeAllAsync();

        // As many as may wait, and one more in each place.
        await UntilAsync(() => slots.Waiting >= limit + places);
        for (var second = 0; second < 10; second++)
        {
            Assert.Equal(limit + places + second, slots.Waiting);
            clock.Advance(Second - TimeSpan.FromMilliseconds(1));
            Assert.Equal(limit + places + second, slots.Waiting);
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await UntilAsync(() => slots.Waiting > limit + places + second);
        }

        // Whoever has its answer ends, and the next one is taken for it. That never waits for the clock.
        queue.Answer.SetResult();
        await loop.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(50, queue.Ended);
        Assert.Equal((places, 0), (slots.Room, slots.Waiting));
        Assert.Null(clock.NextTimerDueAt);
    }

    /// <summary>A run that has its answer does not wait for that pause, nor does the delivery after it when it has ended.</summary>
    [Fact]
    public async Task PastTheLimit_WhoComesBack_GoesOnAtOnce()
    {
        var clock = new VirtualTimeProvider();
        var slots = new DeliverySlots(places: 1, waitingLimit: 1, clock: clock);
        var (first, second) = (new Wait(), new Wait());
        await slots.RunAsync(first.HandleAsync).WaitAsync(HangGuard);
        var room = slots.RunAsync(second.HandleAsync);
        await second.Begun.WaitAsync(HangGuard);
        Assert.False(room.IsCompleted);

        first.Answer.SetResult();

        await first.WentOn.WaitAsync(HangGuard);
        await room.WaitAsync(HangGuard); // one wait less, so the other one may wait without a place
        Assert.Equal(1, slots.Room);
        Assert.Null(clock.NextTimerDueAt);
        second.Answer.SetResult();
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
    }

    [Fact]
    public async Task BelowTheLimit_NothingWaitsForTheClock()
    {
        var clock = new VirtualTimeProvider();
        var slots = new DeliverySlots(places: 1, waitingLimit: 3, clock: clock);
        var waits = Enumerable.Range(0, 3).Select(static _ => new Wait()).ToArray();
        foreach (var wait in waits)
            await slots.RunAsync(wait.HandleAsync).WaitAsync(HangGuard);

        Assert.Equal((1, 3), (slots.Room, slots.Waiting));
        Assert.Null(clock.NextTimerDueAt);

        foreach (var wait in waits)
            wait.Answer.SetResult();
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
    }

    /// <summary>
    /// A flow that sleeps for a moment, looks, and sleeps again has the only place in between. The queue goes on all the same,
    /// or whoever the others wait for would never get a turn beside it.
    /// </summary>
    [Fact]
    public async Task PastTheLimit_ShortWaitsAgainAndAgain_DoNotKeepTheQueueFromMoving()
    {
        var clock = new VirtualTimeProvider();
        var slots = new DeliverySlots(places: 1, waitingLimit: 1, clock: clock);
        var other = new Wait();
        await slots.RunAsync(other.HandleAsync).WaitAsync(HangGuard);
        var (sleeps, over) = (0, false);
        var room = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            while (!Volatile.Read(ref over))
            {
                DeliverySlot.Current!.Leave();
                var sleep = Task.Delay(TimeSpan.FromMilliseconds(400), clock);
                Interlocked.Increment(ref sleeps);
                await sleep;
                await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
            }
        });

        for (var step = 1; step <= 3; step++)
        {
            Assert.False(room.IsCompleted);
            await UntilAsync(() => Volatile.Read(ref sleeps) == step);
            clock.Advance(TimeSpan.FromMilliseconds(400));
        }

        await room.WaitAsync(HangGuard);
        Volatile.Write(ref over, true);
        other.Answer.SetResult();
        await UntilAsync(() =>
        {
            clock.Advance(TimeSpan.FromMilliseconds(400));
            return slots.WhenAllEndedAsync().IsCompleted;
        });
    }

    /// <summary>
    /// A delivery that has been taken already waits for its first place, and finds out only then that its host is stopping. The
    /// loop has ended by then, so there is nothing left to slow down.
    /// </summary>
    [Fact]
    public async Task AStop_DoesNotWaitForThePause()
    {
        var clock = new VirtualTimeProvider();
        var slots = new DeliverySlots(places: 1, waitingLimit: 1, clock: clock);
        var waits = new[] { new Wait(), new Wait() };
        await slots.RunAsync(waits[0].HandleAsync).WaitAsync(HangGuard);
        _ = slots.RunAsync(waits[1].HandleAsync);
        await waits[1].Begun.WaitAsync(HangGuard);
        var turn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = slots.RunAsync(async () => // by a receive that was under way
        {
            await DeliverySlot.TakeTurnAsync();
            turn.SetResult();
        });

        var ended = slots.WhenAllEndedAsync();

        await turn.Task.WaitAsync(HangGuard);
        Assert.False(ended.IsCompleted);
        foreach (var wait in waits)
            wait.Answer.SetResult();
        await ended.WaitAsync(HangGuard);
    }

    /// <summary>The pause is a courtesy, and the queue is not. Without a timer there is no pause.</summary>
    [Fact]
    public async Task AClockThatSetsNoTimer_DoesNotStopTheQueue()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 1, clock: new ClockWithoutTimers());
        var queue = new Queue(slots, length: 5);

        await queue.TakeAllAsync().WaitAsync(HangGuard);

        Assert.Equal(5, slots.Waiting);
        queue.Answer.SetResult();
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!condition())
            await Task.Delay(1, hangGuard.Token);
    }

    /// <summary>A subscriber's loop over deliveries that all wait for the same answer.</summary>
    private sealed class Queue(DeliverySlots slots, int length)
    {
        private int _ended;

        public TaskCompletionSource Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Ended => Volatile.Read(ref _ended);

        public async Task TakeAllAsync()
        {
            for (var delivery = 0; delivery < length; delivery++)
            {
                await slots.RunAsync(async () =>
                {
                    await DeliverySlot.TakeTurnAsync();
                    DeliverySlot.Current!.Leave();
                    await Answer.Task;
                    await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
                    Interlocked.Increment(ref _ended);
                });
            }
        }
    }

    /// <summary>A delivery that waits for an answer of its own.</summary>
    private sealed class Wait
    {
        private readonly TaskCompletionSource _begun = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _wentOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Begun => _begun.Task;

        public Task WentOn => _wentOn.Task;

        public async Task HandleAsync()
        {
            await DeliverySlot.TakeTurnAsync();
            DeliverySlot.Current!.Leave();
            _begun.SetResult();
            await Answer.Task;
            await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
            _wentOn.SetResult();
        }
    }

    private sealed class ClockWithoutTimers : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            => throw new NotSupportedException("no timers here");
    }
}
