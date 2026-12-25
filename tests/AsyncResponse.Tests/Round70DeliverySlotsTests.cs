using System.Collections.Concurrent;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// When a subscriber may take its next delivery: one job runs at a time, one that only waits does not hold up
/// the next, and responses to different waits run side by side.
/// </summary>
public sealed class Round70DeliverySlotsTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task WithOnePlace_TheNextDeliveryIsTakenWhenThisOneHasEnded()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var end = new TaskCompletionSource();
        var first = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await end.Task;
        });

        Assert.False(first.IsCompleted);
        Assert.Equal(0, slots.Room);

        end.SetResult();
        await first.WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
    }

    [Fact]
    public async Task ADeliveryThatOnlyWaits_LetsTheNextOneRun_AndGoesOnOnlyWhenThatHasEnded()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var answer = new TaskCompletionSource();
        var returned = new TaskCompletionSource();
        var otherEnds = new TaskCompletionSource();
        var running = 0;

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
            Assert.Equal(1, Interlocked.Increment(ref running));
            returned.SetResult();
        }).WaitAsync(HangGuard); // completes although the delivery has not ended

        var otherRuns = new TaskCompletionSource();
        var other = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            Assert.Equal(1, Interlocked.Increment(ref running));
            otherRuns.SetResult();
            await otherEnds.Task;
            Interlocked.Decrement(ref running);
        });

        await otherRuns.Task.WaitAsync(HangGuard);
        answer.SetResult();
        Assert.False(returned.Task.IsCompleted);
        otherEnds.SetResult();
        await returned.Task.WaitAsync(HangGuard);
        await other.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
    }

    [Fact]
    public async Task WhoComesBackFromAWait_GoesAheadOfWhoHasNotStarted_AndNothingNewIsTakenMeanwhile()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var order = new ConcurrentQueue<string>();
        var answer = new TaskCompletionSource();
        var wantsBack = new TaskCompletionSource();
        var secondRuns = new TaskCompletionSource();
        var secondEnds = new TaskCompletionSource();

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answer.Task;
            var back = slot.ReturnAsync(CancellationToken.None);
            wantsBack.SetResult();
            await back;
            order.Enqueue("waited");
        }).WaitAsync(HangGuard);

        var second = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            secondRuns.SetResult();
            await secondEnds.Task;
            order.Enqueue("second");
        });
        await secondRuns.Task.WaitAsync(HangGuard);

        // Taken by a receive that was already under way.
        var third = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            order.Enqueue("third");
        });
        answer.SetResult();
        await wantsBack.Task.WaitAsync(HangGuard);
        Assert.Equal(0, slots.Room);
        secondEnds.SetResult();

        await Task.WhenAll(second, third).WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["second", "waited", "third"], order);
    }

    /// <summary>
    /// Three have waited and want to go on when a new one has been taken as well. The new one waits for one of them
    /// and not for all.
    /// </summary>
    [Fact]
    public async Task WhoHasBeenTaken_TakesTurnsWithThoseWhoComeBack()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var order = new ConcurrentQueue<string>();
        var waits = Enumerable.Range(0, 3).Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        for (var i = 0; i < waits.Length; i++)
        {
            var (name, wait) = ($"back {i}", waits[i]);
            await slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                DeliverySlot.Current!.Leave();
                await wait.Task;
                await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
                order.Enqueue(name);
            }).WaitAsync(HangGuard);
        }

        // One runs while all of them come back and a new one is taken.
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            DeliverySlot.Current!.Leave();
            await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
            foreach (var wait in waits)
                wait.SetResult();
            await running.Task;
        });
        await slots.RunAsync(async () =>
        {
            var turn = DeliverySlot.TakeTurnAsync();
            await UntilAsync(() => WantAPlace(slots) == 4);
            running.SetResult();
            await turn;
            order.Enqueue("new");
        }).WaitAsync(HangGuard);
        await first.WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(4, order.Count);
        Assert.Equal("new", order.ElementAt(1));
    }

    /// <summary>
    /// Past the limit a wait keeps its place only while another place is at work. What it waits for may be a job that is
    /// still in the queue, so waits must never keep every place.
    /// </summary>
    [Fact]
    public async Task PastTheLimit_AWaitKeepsItsPlace_OnlyWhileAnotherPlaceIsAtWork()
    {
        var told = new ConcurrentQueue<int>();
        var slots = new DeliverySlots(places: 2, waitingLimit: 1, told.Enqueue);
        var working = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answers = Enumerable.Range(0, 5).Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        var waits = Enumerable.Range(0, 5).Select(_ => new TaskCompletionSource<DeliverySlot>(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();

        async Task WaitForAsync(int index)
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            waits[index].SetResult(slot);
            await answers[index].Task;
            await slot.ReturnAsync(CancellationToken.None);
        }

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await working.Task;
        }).WaitAsync(HangGuard);
        await slots.RunAsync(() => WaitForAsync(0)).WaitAsync(HangGuard);
        Assert.Equal(DeliverySlotState.Away, (await waits[0].Task.WaitAsync(HangGuard)).State);
        Assert.Empty(told);

        // The second wait is one too many. A job is at work beside it, so it stays where it is.
        var second = slots.RunAsync(() => WaitForAsync(1));
        var kept = await waits[1].Task.WaitAsync(HangGuard);
        Assert.Equal(DeliverySlotState.Idle, kept.State);
        Assert.False(second.IsCompleted);
        Assert.Equal(2, slots.Waiting);
        Assert.Equal([2], told);

        // That job ends. One place is free, and the next wait fills it: now waits have every place, and the oldest lets go.
        working.SetResult();
        await second.WaitAsync(HangGuard);
        await slots.RunAsync(() => WaitForAsync(2)).WaitAsync(HangGuard);
        Assert.Equal(DeliverySlotState.Idle, (await waits[2].Task.WaitAsync(HangGuard)).State);
        Assert.Equal(DeliverySlotState.Away, kept.State);
        Assert.Equal(1, slots.Room);

        // And so on: there is always one for the next delivery.
        await slots.RunAsync(() => WaitForAsync(3)).WaitAsync(HangGuard);
        await slots.RunAsync(() => WaitForAsync(4)).WaitAsync(HangGuard);
        await waits[4].Task.WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
        Assert.Equal(5, slots.Waiting);
        Assert.Equal([2, 4], told); // each time their number has doubled

        foreach (var answer in answers)
            answer.SetResult();
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(2, slots.Room);
        Assert.Equal(0, slots.Waiting);
    }

    /// <summary>The report is due again once the waits have gone down to half of the limit.</summary>
    [Fact]
    public async Task ManyWaits_AreReportedAnew_AfterMostOfThemHaveEnded()
    {
        var told = new ConcurrentQueue<int>();
        var slots = new DeliverySlots(places: 1, waitingLimit: 2, told.Enqueue);
        for (var round = 0; round < 2; round++)
        {
            var answers = Enumerable.Range(0, 3).Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
            foreach (var answer in answers)
            {
                await slots.RunAsync(async () =>
                {
                    await DeliverySlot.TakeTurnAsync();
                    var slot = DeliverySlot.Current!;
                    slot.Leave();
                    await answer.Task;
                    await slot.ReturnAsync(CancellationToken.None);
                }).WaitAsync(HangGuard);
            }

            foreach (var answer in answers)
                answer.SetResult();
            await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        }

        Assert.Equal([3, 3], told);
    }

    /// <summary>
    /// With a limit of zero every wait keeps its place, as the application wants it: the next delivery comes only when it has
    /// ended.
    /// </summary>
    [Fact]
    public async Task WithALimitOfZero_AWaitKeepsTheOnlyPlace()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 0);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waits = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            waits.SetResult();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
        });

        await waits.Task.WaitAsync(HangGuard);
        Assert.Equal(0, slots.Room);
        Assert.False(first.IsCompleted);
        answer.SetResult();
        await first.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
    }

    /// <summary>
    /// A recovery callback that waits for the next response to its own id: that response is the next delivery of the key, and
    /// must not wait for the callback to end.
    /// </summary>
    [Fact]
    public async Task ADeliveryThatWaitsForTheNextOneOfItsKey_LetsItRun()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 8);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new ConcurrentQueue<string>();
        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.LetNextOfKeyRun();
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
            order.Enqueue("callback");
        }, "order-1").WaitAsync(HangGuard);

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            order.Enqueue("its answer");
            answer.SetResult();
        }, "order-1").WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["its answer", "callback"], order);
    }

    [Fact]
    public async Task AsManyAsMayWait_WaitWithoutAPlace_AndTheNextOneIsReported()
    {
        var told = new ConcurrentQueue<int>();
        var slots = new DeliverySlots(places: 1, waitingLimit: 2, told.Enqueue);
        var answers = Enumerable.Range(0, 3).Select(_ => new TaskCompletionSource()).ToArray();

        async Task WaitForAsync(int index)
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answers[index].Task;
            await slot.ReturnAsync(CancellationToken.None);
        }

        await slots.RunAsync(() => WaitForAsync(0)).WaitAsync(HangGuard);
        await slots.RunAsync(() => WaitForAsync(1)).WaitAsync(HangGuard);
        Assert.Empty(told);

        await slots.RunAsync(() => WaitForAsync(2)).WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
        Assert.Equal([3], told);

        foreach (var answer in answers)
            answer.SetResult();
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
        Assert.Equal([3], told);
    }

    [Fact]
    public async Task AReportOfTheLimitThatThrows_DoesNotReachTheDeliveryThatWaits()
    {
        var reports = 0;
        var slots = new DeliverySlots(places: 1, waitingLimit: 0, _ =>
        {
            reports++;
            throw new InvalidOperationException("the logger fails");
        });

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            DeliverySlot.Current!.Leave();
            await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
        }).WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        await slots.WaitForRoomAsync(CancellationToken.None).WaitAsync(HangGuard); // would throw what a delivery ended with
        Assert.Equal(1, reports);
        Assert.Equal(1, slots.Room);
    }

    [Fact]
    public async Task ManyDeliveriesOfOneKey_BehindASlowOne_LeaveThePlacesToTheOthers()
    {
        const int places = 2;
        var slots = new DeliverySlots(places, waitingLimit: 0);
        var slow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var threeHaveRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new ConcurrentQueue<string>();
        Task Take(string name, string key, Task? until = null) => slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            if (until is not null)
                await until;
            order.Enqueue(name);
            if (order.Count == 3)
                threeHaveRun.TrySetResult();
        }, key).WaitAsync(HangGuard);

        // The slow one has one of the two places. Eight wait behind it, as many as may (four times the places).
        await Take("slow", "busy", slow.Task);
        for (var i = 1; i <= 4 * places; i++)
            await Take($"busy {i}", "busy");

        Assert.Equal(1, slots.Room);
        for (var i = 1; i <= 3; i++)
            await Take($"other {i}", $"other {i}");
        await threeHaveRun.Task.WaitAsync(HangGuard);
        Assert.All(order, name => Assert.StartsWith("other", name));

        // The next one takes the last place, because it cannot run and the limit is reached: the loop has to wait.
        var full = Take("busy 9", "busy");
        Assert.Equal(0, slots.Room);
        Assert.False(full.IsCompleted);

        slow.SetResult();
        await full;
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["slow", .. Enumerable.Range(1, 9).Select(i => $"busy {i}")], order.Skip(3));
        Assert.Equal(places, slots.Room);
    }

    [Fact]
    public async Task WithSeveralPlaces_AHandlerThatBlocks_DoesNotKeepTheNextOneFromStarting()
    {
        var slots = new DeliverySlots(places: 2, waitingLimit: 0);
        using var release = new ManualResetEventSlim();
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            // Not awaited on this thread: it is the one that a handler which starts at once would block.
            var loop = Task.Run(async () =>
            {
                await slots.RunAsync(() =>
                {
                    release.Wait();
                    return Task.CompletedTask;
                });
                await slots.RunAsync(() =>
                {
                    second.SetResult();
                    return Task.CompletedTask;
                });
            });

            await second.Task.WaitAsync(HangGuard);
            await loop.WaitAsync(HangGuard);
        }
        finally
        {
            release.Set();
        }

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
    }

    [Fact]
    public async Task WhereNoneMayWaitWithoutAPlace_TheLimitIsReportedOnce()
    {
        var reports = 0;
        var slots = new DeliverySlots(places: 1, waitingLimit: 0, _ => reports++);

        for (var delivery = 0; delivery < 3; delivery++)
        {
            await slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                DeliverySlot.Current!.Leave();
                await DeliverySlot.Current!.ReturnAsync(CancellationToken.None);
            }).WaitAsync(HangGuard);
        }

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(1, reports);
    }

    [Fact]
    public async Task DeliveriesWithOneKey_RunInTheirOrder_WhileOthersRunBesideThem()
    {
        var slots = new DeliverySlots(places: 3, waitingLimit: 0);
        var order = new ConcurrentQueue<string>();
        var firstEnds = new TaskCompletionSource();
        var otherRan = new TaskCompletionSource();

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await firstEnds.Task;
            order.Enqueue("a1");
        }, "a").WaitAsync(HangGuard);
        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            order.Enqueue("a2");
        }, "a").WaitAsync(HangGuard);
        var other = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            order.Enqueue("b1");
            otherRan.SetResult();
        }, "b");

        await otherRan.Task.WaitAsync(HangGuard);
        firstEnds.SetResult();
        await other.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(["b1", "a1", "a2"], order);
        Assert.Equal(3, slots.Room);
    }

    [Fact]
    public async Task WhatADeliveryEndsWith_IsThrownToTheLoop_OnceAndAlsoWhenNobodyWaitedForIt()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var own = await Assert.ThrowsAsync<InvalidOperationException>(() => slots.RunAsync(() => throw new InvalidOperationException("own")).WaitAsync(HangGuard));
        Assert.Equal("own", own.Message);

        var fails = new TaskCompletionSource();
        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            DeliverySlot.Current!.Leave();
            await fails.Task;
        }).WaitAsync(HangGuard);
        fails.SetException(new InvalidOperationException("background"));
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);

        var later = await Assert.ThrowsAsync<InvalidOperationException>(() => slots.WaitForRoomAsync(CancellationToken.None).WaitAsync(HangGuard));
        Assert.Equal("background", later.Message);
        await slots.WaitForRoomAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
    }

    /// <summary>Only until it has waited again. Otherwise it would run beside other jobs for the rest of its delivery.</summary>
    [Fact]
    public async Task WhoCannotWaitForAPlace_GoesOnWithoutOne_AndNoneIsLostOverIt()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        using var hostStops = new CancellationTokenSource();
        var answer = new TaskCompletionSource();
        var wentOn = new TaskCompletionSource<DeliverySlot>();
        var hasWaitedAgain = new TaskCompletionSource();
        var otherEnds = new TaskCompletionSource();

        await slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(hostStops.Token);
            wentOn.SetResult(slot);
            slot.Leave();
            await slot.ReturnAsync(CancellationToken.None);
            hasWaitedAgain.SetResult();
        }).WaitAsync(HangGuard);
        var other = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await otherEnds.Task;
        });

        answer.SetResult();
        await hostStops.CancelAsync();
        var slot = await wentOn.Task.WaitAsync(HangGuard);
        await UntilAsync(() => slot.State is DeliverySlotState.Returning);
        Assert.False(hasWaitedAgain.Task.IsCompleted);
        otherEnds.SetResult();
        await hasWaitedAgain.Task.WaitAsync(HangGuard);
        await other.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(1, slots.Room);
    }

    /// <summary>
    /// A transport takes a delivery out of its attempts while the run only waits, from the moment the wait begins. It
    /// has to count again before the run goes on, and nothing may take it out again after that.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatHasWaited_CountsAgainBeforeItGoesOn(bool itFails)
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var seen = new ConcurrentQueue<string>();
        await slots.RunAsync(async () =>
        {
            var slot = DeliverySlot.Current!;
            slot.BeginsToWait = () =>
            {
                seen.Enqueue("begins to wait");
                if (itFails)
                    throw new InvalidOperationException("the broker is away");
            };
            slot.BeforeGoingOn = async () =>
            {
                Assert.False(slot.OnlyWaits);
                await Task.Yield();
                seen.Enqueue("counts again");
                if (itFails)
                    throw new InvalidOperationException("the broker is away");
            };
            await DeliverySlot.TakeTurnAsync(); // it has not waited yet
            Assert.False(slot.OnlyWaits);
            seen.Enqueue("runs");
            slot.Leave();
            slot.Leave(); // no news
            Assert.True(slot.OnlyWaits);
            await slot.ReturnAsync(CancellationToken.None);
            seen.Enqueue("goes on");
        }).WaitAsync(HangGuard);

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        await slots.WaitForRoomAsync(CancellationToken.None).WaitAsync(HangGuard); // would throw what a delivery ended with
        Assert.Equal(["runs", "begins to wait", "counts again", "goes on"], seen);
    }

    /// <summary>
    /// A run that gives up waiting for its turn ends as a rule: it is no attempt, and there is nothing to write for it. One
    /// that goes on all the same runs its code, which can end the process like any other.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunWhoseTurnDoesNotCome_CountsAgainOnlyIfItGoesOn(bool goesOn)
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        var waits = new TaskCompletionSource<DeliverySlot>(TaskCreationOptions.RunContinuationsAsynchronously);
        var comesBack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var other = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var giveUp = new CancellationTokenSource();
        var seen = new ConcurrentQueue<string>();
        await slots.RunAsync(async () =>
        {
            var slot = DeliverySlot.Current!;
            slot.BeginsToWait = () => seen.Enqueue("begins to wait");
            slot.BeforeGoingOn = () =>
            {
                seen.Enqueue("counts again");
                return Task.CompletedTask;
            };
            await DeliverySlot.TakeTurnAsync();
            slot.Leave();
            waits.SetResult(slot);
            await comesBack.Task;
            await slot.ReturnAsync(giveUp.Token);
            seen.Enqueue("its turn has not come");
            if (goesOn)
            {
                await slot.GoOnWithoutTurnAsync();
                slot.Leave();
            }
        }).WaitAsync(HangGuard);

        var slot = await waits.Task.WaitAsync(HangGuard);
        var next = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await other.Task;
        });
        comesBack.SetResult();
        await UntilAsync(() => slot.State is DeliverySlotState.Returning);
        giveUp.Cancel();
        await UntilAsync(() => slot.State is DeliverySlotState.Ended);

        other.SetResult();
        await next.WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(
            goesOn ? ["begins to wait", "its turn has not come", "counts again", "begins to wait"] : ["begins to wait", "its turn has not come"],
            seen);
        Assert.Equal(1, slots.Room);
    }

    [Fact]
    public async Task ALoopThatStops_IsLetGo_AndTheDeliveryStillEnds()
    {
        var slots = new DeliverySlots(places: 1, waitingLimit: 10);
        using var stopping = new CancellationTokenSource();
        var ends = new TaskCompletionSource();
        var run = slots.RunAsync(async () =>
        {
            await DeliverySlot.TakeTurnAsync();
            await ends.Task;
        }, stopping: stopping.Token);

        await stopping.CancelAsync();
        await run.WaitAsync(HangGuard);
        var ended = slots.WhenAllEndedAsync();
        Assert.False(ended.IsCompleted);
        ends.SetResult();
        await ended.WaitAsync(HangGuard);
    }

    [Fact]
    public async Task TheSlotIsKnownInsideItsDelivery_AndNowhereElse()
    {
        var slots = new DeliverySlots(places: 2, waitingLimit: 0);
        var seen = new ConcurrentBag<DeliverySlot>();
        await slots.RunAsync(async () => { await Task.Yield(); seen.Add(DeliverySlot.Current!); }).WaitAsync(HangGuard);
        await slots.RunAsync(async () => { await Task.Yield(); seen.Add(DeliverySlot.Current!); }).WaitAsync(HangGuard);
        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);

        Assert.Equal(2, seen.Distinct().Count());
        Assert.Null(DeliverySlot.Current);
        await DeliverySlot.TakeTurnAsync().WaitAsync(HangGuard); // nobody counts places here
    }

    [Theory]
    [InlineData(1, 3)]
    [InlineData(1, 0)]
    [InlineData(4, 8)]
    [InlineData(2, 1)]
    public async Task UnderLoad_NoMoreRunAtOnceThanThereArePlaces_AndEveryoneEnds(int places, int waitingLimit)
    {
        var slots = new DeliverySlots(places, waitingLimit);
        var running = 0;
        var most = 0;
        var ended = 0;

        void Run(int by)
        {
            var now = Interlocked.Add(ref running, by);
            if (by > 0)
            {
                int seen;
                while (now > (seen = Volatile.Read(ref most)) && Interlocked.CompareExchange(ref most, now, seen) != seen)
                {
                }
            }
        }

        for (var i = 0; i < 2_000; i++)
        {
            var delivery = i;
            await slots.RunAsync(async () =>
            {
                await DeliverySlot.TakeTurnAsync();
                var slot = DeliverySlot.Current!;
                Run(1);
                for (var wait = 0; wait < delivery % 4; wait++)
                {
                    if (delivery % 3 == 0)
                        await Task.Yield();
                    Run(-1);
                    slot.Leave();
                    if (delivery % 5 != 0)
                        await Task.Yield();
                    await slot.ReturnAsync(CancellationToken.None);
                    Run(1);
                }

                Run(-1);
                Interlocked.Increment(ref ended);
            }, delivery % 7 == 0 ? "key" : null).WaitAsync(HangGuard);
        }

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(2_000, ended);
        Assert.InRange(most, 1, places);
        Assert.Equal(places, slots.Room);
    }

    /// <summary>How many deliveries wait for a place, those that come back included.</summary>
    private static int WantAPlace(DeliverySlots slots) => new[] { "_returning", "_entering" }.Sum(name =>
    {
        var list = (LinkedList<DeliverySlot>)typeof(DeliverySlots).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(slots)!;
        return list.Count;
    });

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!condition())
            await Task.Delay(5, hangGuard.Token);
    }
}
