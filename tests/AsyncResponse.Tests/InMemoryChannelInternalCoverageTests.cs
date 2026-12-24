using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

public sealed class InMemoryChannelInternalCoverageTests
{
    [Fact]
    public async Task SubscriptionGroup_CoversManyCollapseClosedAndOwnerRetryPaths()
    {
        var (channel, _) = CreateChannel();
        var first = CreateSubscription(channel, "group");
        var second = CreateSubscription(channel, "group");
        var third = CreateSubscription(channel, "group");
        var groupType = typeof(InMemoryAsyncResponseChannel).GetNestedType("SubscriptionGroup", BindingFlags.NonPublic)!;
        var group = Activator.CreateInstance(groupType, nonPublic: true)!;

        Assert.True(Invoke<bool>(group, "TryAdd", first));
        Assert.True(Invoke<bool>(group, "TryAdd", second));
        Assert.True(Invoke<bool>(group, "TryAdd", third));
        Assert.Equal(3, GetProperty<int>(group, "Count"));
        Assert.NotNull(Invoke(group, "Snapshot"));
        Assert.False(Invoke<bool>(group, "Remove", Guid.NewGuid()));
        Assert.False(Invoke<bool>(group, "Remove", Id(second)));
        Assert.Equal(2, GetProperty<int>(group, "Count"));
        Assert.False(Invoke<bool>(group, "Remove", Id(first)));
        Assert.Equal(1, GetProperty<int>(group, "Count"));
        Assert.True(Invoke<bool>(group, "Remove", Id(third)));
        Assert.Equal(0, GetProperty<int>(group, "Count"));
        Assert.False(Invoke<bool>(group, "Remove", Guid.NewGuid()));
        Assert.False(Invoke<bool>(group, "TryAdd", first));
        Assert.NotNull(Invoke(group, "Snapshot"));

        var closed = Activator.CreateInstance(groupType, nonPublic: true)!;
        Assert.True(Invoke<bool>(closed, "TryAdd", first));
        Assert.True(Invoke<bool>(closed, "Remove", Id(first)));
        var subscriptions = GetField(channel, "_subscriptions");
        Assert.True(Invoke<bool>(subscriptions, "TryAdd", "retry", closed));
        Invoke(channel, "AddSubscription", "retry", second);
        Assert.Equal(1, await channel.CountActiveSubscribersAsync("retry"));

        await CleanupAsync(first);
        await CleanupAsync(second);
        await CleanupAsync(third);
        Invoke(channel, "RemoveSubscription", "missing", Guid.NewGuid());
    }

    [Fact]
    public async Task DispatchManyAndDispatchSerial_CoverCompletedPendingAndSynchronousFailurePaths()
    {
        var (channel, _) = CreateChannel();
        var first = CreateSubscription(channel, "dispatch");
        var second = CreateSubscription(channel, "dispatch");
        var baseType = first.GetType().BaseType!;
        var probe = Delegate.CreateDelegate(
            typeof(Func<,,>).MakeGenericType(baseType, typeof(int), typeof(Task<bool>)),
            typeof(InMemoryChannelInternalCoverageTests).GetMethod(nameof(ProbeDispatch), BindingFlags.Static | BindingFlags.NonPublic)!);
        var throwing = Delegate.CreateDelegate(
            typeof(Func<,,>).MakeGenericType(baseType, typeof(int), typeof(Task)),
            typeof(InMemoryChannelInternalCoverageTests).GetMethod(nameof(ThrowingDispatch), BindingFlags.Static | BindingFlags.NonPublic)!);
        var dispatchMany = typeof(InMemoryAsyncResponseChannel)
            .GetMethod("DispatchManyAsync", BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(typeof(int));

        Assert.True(await (Task<bool>)dispatchMany.Invoke(null, [null, probe, 0])!);
        Assert.True(await (Task<bool>)dispatchMany.Invoke(null, [Array.CreateInstance(baseType, 0), probe, 0])!);

        var one = Array.CreateInstance(baseType, 1);
        one.SetValue(first, 0);
        Assert.True(await (Task<bool>)dispatchMany.Invoke(null, [one, probe, 1])!);

        var two = Array.CreateInstance(baseType, 2);
        two.SetValue(first, 0);
        two.SetValue(second, 1);
        Assert.True(await (Task<bool>)dispatchMany.Invoke(null, [two, probe, 0])!);
        Assert.True(await (Task<bool>)dispatchMany.Invoke(null, [two, probe, 1])!);
        Assert.False(await (Task<bool>)dispatchMany.Invoke(null, [two, probe, 2])!);
        Assert.False(await (Task<bool>)dispatchMany.Invoke(null, [two, probe, 3])!);

        var dispatchSerial = baseType
            .GetMethod("DispatchSerialAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(typeof(int));
        var exception = Assert.Throws<TargetInvocationException>(() =>
            dispatchSerial.Invoke(first, [0, throwing, CancellationToken.None]));
        Assert.IsType<InvalidOperationException>(exception.InnerException);

        await CleanupAsync(first);
        await CleanupAsync(second);
    }

    [Fact]
    public async Task SubscriptionTerminalPaths_CoverCleanedDuplicateDisposedTimerAndAsyncFailureRaces()
    {
        var (channel, _) = CreateChannel();

        var cleaned = CreateSubscription(channel, "cleaned");
        await CleanupAsync(cleaned);
        Invoke(cleaned, "ArmTimeout");
        await InvokeTaskAsync(cleaned, "DispatchExceptionAsync", new InvalidOperationException("late"), CancellationToken.None);
        await InvokeTaskAsync(cleaned, "DispatchResponseAsync", new OperationResult(), WireBytesStub, CancellationToken.None);
        await InvokeTaskAsync(cleaned, "DispatchRawJsonResponseAsync", new RawJsonResponse("{}"), CancellationToken.None);
        await InvokeTaskAsync(cleaned, "TimeoutCoreAsync");

        var terminal = CreateSubscription(
            channel,
            "terminal",
            _ => throw new InvalidOperationException("predicate failed"));
        SetField(terminal, "_terminal", 1);
        await InvokeTaskAsync(terminal, "DispatchExceptionAsync", new InvalidOperationException("duplicate"), CancellationToken.None);
        await InvokeTaskAsync(terminal, "TimeoutCoreAsync");
        await InvokeTaskAsync(terminal, "DispatchResponseAsync", new OperationResult(), WireBytesStub, CancellationToken.None);
        await InvokeTaskAsync(terminal, "FaultAsync", new InvalidOperationException("duplicate fault"));
        Assert.False(ResponseTask(terminal).IsCompleted);
        await CleanupAsync(terminal);

        // Arming schedules a TimeProvider timer; cleanup after arming disposes it (the CTS-disposed
        // race this block used to cover no longer exists — there is no CTS to dispose out from
        // under the armer).
        var armedThenCleaned = CreateSubscription(channel, "armed-then-cleaned");
        Invoke(armedThenCleaned, "ArmTimeout");
        Assert.NotNull(GetField(armedThenCleaned, "_timeoutTimer"));
        await CleanupAsync(armedThenCleaned);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var asyncFailure = CreateSubscription(
            channel,
            "async-failure",
            async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
                throw new InvalidOperationException("async predicate failed");
            });
        var dispatch = InvokeTaskAsync(asyncFailure, "DispatchResponseAsync", new OperationResult(), WireBytesStub, CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        SetField(asyncFailure, "_terminal", 1);
        release.TrySetResult();
        await dispatch;
        Assert.False(ResponseTask(asyncFailure).IsCompleted);
        await CleanupAsync(asyncFailure);
    }

    [Fact]
    public async Task Cleanup_WhenTheRecoveryDeleteThrows_IsLoggedAndDoesNotFaultThePublisher()
    {
        // Regression (round 29): this delete ran bare while every other channel treats it as
        // best-effort. Its failure faulted the one-shot cleanup task AFTER the waiter had already
        // been completed, so the fault surfaced to the PUBLISHER — whose retry then found no
        // subscriber but an intact registration and fired the recovery callback for a response the
        // waiter already held (a duplicated side effect). On the timeout path it was not observed
        // at all. The state expires on its own and the watchdog backs it, so logging is enough.
        var logger = new CollectingLogger();
        var (channel, store) = CreateChannel(logger.For<InMemoryAsyncResponseChannel>());
        store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
             .ThrowsAsync(new InvalidOperationException("recovery store offline"));

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("cleanup-throws");

        // The publish must succeed: the waiter got its response, and a failed best-effort delete is
        // not the publisher's problem.
        await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "ok" }, "cleanup-throws");

        Assert.Equal("ok", (await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);
        await logger.WaitForAsync("Failed to delete recovery state for correlationId cleanup-throws");
    }

    [Fact]
    public async Task Cleanup_WhenTheRecoveryDeleteAndTheLoggerBothThrow_StillDoesNotFaultThePublisher()
    {
        // Regression (r2/R2-08): StartCleanupAsync's recovery-delete catch logged unguarded — the
        // in-memory twin of the R1-06 Redis fix. When the store's delete AND the logger both
        // throw, the escaping log fault propagated out of the one-shot cleanup task, which
        // DispatchResponseAsync awaits, so it surfaced to the PUBLISHER even though the waiter had
        // already been completed successfully.
        var logger = new RecordingThrowingLogger<InMemoryAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to delete recovery state" };
        var (channel, store) = CreateChannel(logger);
        store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
             .ThrowsAsync(new InvalidOperationException("recovery store offline"));

        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("cleanup-throws-and-logs");

        // Must not throw: the waiter already got its response, and a failed best-effort delete
        // (even with a throwing logger on top) is not the publisher's problem.
        await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "ok" }, "cleanup-throws-and-logs");

        Assert.Equal("ok", (await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);
    }

    [Fact]
    public async Task SetResponse_WhenThePublisherTokenCancelsDuringLostSubscriberDispatch_DoesNotTagTheActivityAsAnError()
    {
        // Regression (r2/R2-06): the publish catch marked the activity Error for the caller's own
        // cancellation. R1-08 added the `catch (OperationCanceledException) when
        // (cancellationToken.IsCancellationRequested)` exemption only to the Redis twins;
        // conventions say cancellation != failure everywhere.
        using var activities = new AsyncResponseActivityCollector();
        var (channel, store) = CreateChannel();
        store.Setup(s => s.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
             .ThrowsAsync(new OperationCanceledException());
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "corr-no-subscriber-canceled", cts.Token));

        var publish = Assert.Single(activities.All(), activity => activity.OperationName == "asyncresponse.set_response");
        Assert.NotEqual(System.Diagnostics.ActivityStatusCode.Error, publish.Status);
    }

    [Fact]
    public async Task SetException_RemoteFailureMessage_ReachesTheWaitStatusOnlyAsACappedEscapedExcerpt()
    {
        // Wire-channel parity: the waiter's exception carries the whole message, but the wait
        // activity's status is a line-oriented sink — the durable channels quote a capped, escaped
        // excerpt, while this channel quoted the raw message (CR/LF and megabytes included).
        using var activities = new AsyncResponseActivityCollector();
        var (channel, _) = CreateChannel();
        var hostile = "boom\r\nFORGED entry " + new string('x', 100_000);

        await using (var waiter = await channel.CreateResponseWaiter<OperationResult>("corr-hostile-status"))
        {
            await channel.SetException(new InvalidOperationException(hostile), "corr-hostile-status");
            var ex = await Assert.ThrowsAnyAsync<Exception>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(hostile, ex.Message);
        }

        var wait = Assert.Single(activities.All(), activity => activity.OperationName == "asyncresponse.wait");
        var status = Assert.IsType<string>(wait.StatusDescription);
        Assert.DoesNotContain('\r', status);
        Assert.DoesNotContain('\n', status);
        Assert.StartsWith("boom\\u000d\\u000aFORGED", status, StringComparison.Ordinal);
        Assert.True(status.Length < 1_000, $"The status quoted {status.Length} characters of the remote message.");
    }

    [Fact]
    public async Task CreateResponseWaiter_WhenStoreThrows_RemovesSubscriptionAndRethrows()
    {
        var (channel, store) = CreateChannel();
        store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
             .ThrowsAsync(new InvalidOperationException("Store failed"));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.CreateResponseWaiter<OperationResult>("throw-corr"));

        Assert.Equal("Store failed", error.Message);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("throw-corr"));
        store.Verify(instance => instance.TryDeleteAsync(
            "throw-corr",
            It.IsAny<Guid>(),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task CreateResponseWaiter_WhenTheStoreAndTheLoggerBothThrow_StillRemovesTheSubscription()
    {
        // Pre-fix the create path logged BEFORE cleaning up: a throwing logging provider escaped
        // first, the cleanup never ran, and a zombie subscription with no timer stayed behind —
        // read as a live waiter by the probe forever, silently consuming the next response for
        // the id — while the caller got the logger's exception instead of the store's.
        var logger = new RecordingThrowingLogger<InMemoryAsyncResponseChannel> { ThrowOnMessageContaining = "Failed to create in-memory waiter" };
        var (channel, store) = CreateChannel(logger);
        store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
             .ThrowsAsync(new InvalidOperationException("Store failed"));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            channel.CreateResponseWaiter<OperationResult>("zombie-corr"));

        Assert.Equal("Store failed", error.Message);
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("zombie-corr"));
    }

    [Fact]
    public async Task DisposalDrainLapse_WithAThrowingLogger_StillFaultsAsIndeterminateAndCleansUp()
    {
        // Pre-fix the disposal drain's lapse branch logged before it settled: the logger's throw
        // skipped both the indeterminate fault and the cleanup, so ResponseTask stayed pending
        // behind the wedged delivery and the subscription outlived the dispose.
        var time = new AsyncResponse.Testing.VirtualTimeProvider();
        var logger = new RecordingThrowingLogger<InMemoryAsyncResponseChannel> { ThrowOnMessageContaining = "Disposal drain" };
        var (channel, _) = CreateChannel(logger, time, drainTimeout: TimeSpan.FromSeconds(1));
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "wedged-dispose",
            async _ =>
            {
                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return true;
            });

        var publish = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed }, "wedged-dispose");
        await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var dispose = waiter.DisposeAsync().AsTask();
        await AdvancePastTheDrainAsync(time, dispose);

        // A hang guard, not an assertion window: a stalled walk must fail here, not hang the run
        // (and ThrowsAnyAsync<Exception> would accept a WaitAsync timeout as the expected fault).
        Assert.True(await Task.WhenAny(dispose, Task.Delay(TimeSpan.FromSeconds(10))) == dispose, "the disposal never completed");
        // Round 65: the log line is guarded, so the logger's throw no longer escapes the disposal
        // either — an `await using` would otherwise surface it in place of the indeterminate fault.
        await dispose;
        await Assert.ThrowsAsync<AsyncResponseIndeterminateDeliveryException>(() => waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(0, await channel.CountActiveSubscribersAsync("wedged-dispose"));

        releasePredicate.TrySetResult();
        await publish.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task TimeoutDrainLapse_AfterADeliveryAlreadySettledTheWaiter_IsNotReportedAsIndeterminate()
    {
        // A delivery completes the waiter and then holds the per-waiter gate through its own
        // cleanup (a slow recovery-state delete). The waiter's timer is still armed until that
        // cleanup finishes, so its timeout drain can lapse — pre-fix that lapse logged and tagged
        // "faulting the waiter as indeterminate" for a waiter that had already succeeded.
        var time = new AsyncResponse.Testing.VirtualTimeProvider();
        var logger = new RecordingThrowingLogger<InMemoryAsyncResponseChannel>();
        var (channel, store) = CreateChannel(logger, time, drainTimeout: TimeSpan.FromSeconds(1), defaultTimeout: TimeSpan.FromSeconds(10));
        var deleteEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDelete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.Setup(s => s.TryDeleteAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<CancellationToken>()))
             .Returns(async () =>
             {
                 deleteEntered.TrySetResult();
                 await releaseDelete.Task;
                 return true;
             });
        await using var waiter = await channel.CreateResponseWaiter<OperationResult>("settled-then-slow-cleanup");

        // The delete gate is released on EVERY exit: a failed assertion below otherwise left the
        // delivery's cleanup parked in the delete forever, and the waiter's disposal at scope end
        // awaits that same cleanup task — the test hung CI until the job timeout instead of failing.
        try
        {
            var publish = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "delivered" }, "settled-then-slow-cleanup");
            await deleteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("delivered", (await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);

            // Fire the (still armed) timeout; its drain queues behind the held gate and lapses.
            time.Advance(TimeSpan.FromSeconds(10));
            Assert.Equal(time.GetUtcNow() + TimeSpan.FromSeconds(1), time.NextTimerDueAt);
            time.Advance(TimeSpan.FromSeconds(1) + TimeSpan.FromMilliseconds(1));
            Assert.Null(time.NextTimerDueAt);

            releaseDelete.TrySetResult();
            await publish.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(waiter.ResponseTask.IsCompletedSuccessfully);
            Assert.False(logger.HasEntry(LogLevel.Warning, "could not run within"));
        }
        finally
        {
            releaseDelete.TrySetResult();
        }
    }

    [Fact]
    public async Task CreateResponseWaiter_SaveFailsWhileADeliveryIsStillInsideUntil_ReturnsTheWaiterTheDrainLetSettle()
    {
        // The "already settled" filter ran when the save failure surfaced — while the delivery
        // was still inside the Until predicate, holding the dispatch gate. The cleanup's drain then
        // let that delivery complete the waiter, and the create rethrew anyway: the publisher had
        // counted a delivery, the caller got the save failure, and nothing could recover the
        // response. The create now re-checks after the drain.
        var (channel, store) = CreateChannel();
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? publish = null;
        store.Setup(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<RecoveryState>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
             .Returns(() =>
             {
                 // The subscription is already dispatchable: this delivery runs synchronously up
                 // to the predicate's first await, so it is inside Until when the save fails.
                 publish = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "delivered mid-save" }, "settling-mid-save");
                 return Task.FromException(new InvalidOperationException("save failed"));
             });

        var create = channel.CreateResponseWaiter<OperationResult>(
            "settling-mid-save",
            async _ =>
            {
                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return true;
            });
        try
        {
            Assert.True(insidePredicate.Task.IsCompleted);
            Assert.False(create.IsCompleted); // parked in the cleanup's drain behind the delivery
        }
        finally
        {
            releasePredicate.TrySetResult();
        }

        await using var waiter = await create.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("delivered mid-save", (await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);
        await publish!.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Publish_BehindAWedgedUntilPredicate_HonoursItsCancellationToken()
    {
        // The publish token was never passed down: a publisher queued behind a slow Until
        // predicate (or awaiting the predicate its own delivery runs) waited unbounded — a
        // predicate that publishes to its own correlation id deadlocked both publishers. Each
        // publisher now stops waiting when its token fires; the gate stays with the running
        // predicate, and a signal cancelled while still queued is never dispatched.
        var (channel, _) = CreateChannel();
        var insidePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var predicateCalls = 0;
        var waiter = await channel.CreateResponseWaiter<OperationResult>(
            "wedged-publish",
            async _ =>
            {
                if (Interlocked.Increment(ref predicateCalls) > 1)
                    return true;

                insidePredicate.TrySetResult();
                await releasePredicate.Task;
                return false;
            });
        try
        {
            using var runningCts = new CancellationTokenSource();
            var running = channel.SetResponse(new OperationResult { Status = OperationStatus.Running }, "wedged-publish", runningCts.Token);
            await insidePredicate.Task.WaitAsync(TimeSpan.FromSeconds(5));

            using var queuedCts = new CancellationTokenSource();
            var queued = channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "queued" }, "wedged-publish", queuedCts.Token);
            Assert.False(queued.IsCompleted);

            await queuedCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => queued.WaitAsync(TimeSpan.FromSeconds(10)));
            await runningCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.False(waiter.ResponseTask.IsCompleted);

            // The gate was held by the running predicate throughout; once it finishes, the next
            // publish is delivered — and the cancelled queued signal never reached the predicate.
            releasePredicate.TrySetResult();
            await channel.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "after" }, "wedged-publish")
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("after", (await waiter.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5))).Message);
            Assert.Equal(2, Volatile.Read(ref predicateCalls));
        }
        finally
        {
            releasePredicate.TrySetResult();
            await waiter.DisposeAsync();
        }
    }

    /// <summary>Advances the virtual clock to the disposal drain's timer — never to the waiter's own, later timeout.</summary>
    private static async Task AdvancePastTheDrainAsync(AsyncResponse.Testing.VirtualTimeProvider time, Task dispose)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!dispose.IsCompleted && DateTime.UtcNow < deadline)
        {
            if (time.NextTimerDueAt is { } due && due <= time.GetUtcNow() + TimeSpan.FromSeconds(1))
                time.AdvanceTo(due + TimeSpan.FromMilliseconds(1));
            await Task.Delay(10);
        }
    }

    private static (InMemoryAsyncResponseChannel Channel, Mock<IRecoveryStateStore> Store) CreateChannel(
        ILogger<InMemoryAsyncResponseChannel>? logger,
        TimeProvider timeProvider,
        TimeSpan drainTimeout,
        TimeSpan? defaultTimeout = null)
    {
        var provider = new ServiceCollection().BuildServiceProvider();
        var store = new Mock<IRecoveryStateStore>();
        store.Setup(instance => instance.TryDeleteAsync(
                It.IsAny<string>(),
                It.IsAny<Guid>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var channel = new InMemoryAsyncResponseChannel(
            provider.GetRequiredService<IServiceScopeFactory>(),
            store.Object,
            Options.Create(new InMemoryAsyncResponseOptions
            {
                DefaultTimeout = defaultTimeout ?? TimeSpan.FromMinutes(1),
                RecoveryStateExpiry = TimeSpan.FromMinutes(1),
                DisposalDrainTimeout = drainTimeout
            }),
            new AsyncResponseContextPropagation([]),
            logger ?? NullLogger<InMemoryAsyncResponseChannel>.Instance,
            timeProvider);
        return (channel, store);
    }

    private static (InMemoryAsyncResponseChannel Channel, Mock<IRecoveryStateStore> Store) CreateChannel(
        ILogger<InMemoryAsyncResponseChannel>? logger = null)
    {
        var provider = new ServiceCollection().BuildServiceProvider();
        var store = new Mock<IRecoveryStateStore>();
        store.Setup(instance => instance.TryDeleteAsync(
                It.IsAny<string>(),
                It.IsAny<Guid>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var channel = new InMemoryAsyncResponseChannel(
            provider.GetRequiredService<IServiceScopeFactory>(),
            store.Object,
            Options.Create(new InMemoryAsyncResponseOptions
            {
                DefaultTimeout = TimeSpan.FromMinutes(1),
                RecoveryStateExpiry = TimeSpan.FromMinutes(1)
            }),
            new AsyncResponseContextPropagation([]),
            logger ?? NullLogger<InMemoryAsyncResponseChannel>.Instance);
        return (channel, store);
    }

    private static object CreateSubscription(
        InMemoryAsyncResponseChannel channel,
        string correlationId,
        Func<OperationResult, ValueTask<bool>>? predicate = null)
    {
        var type = typeof(InMemoryAsyncResponseChannel)
            .GetNestedType("Subscription`1", BindingFlags.NonPublic)!
            .MakeGenericType(typeof(OperationResult));
        return Activator.CreateInstance(
            type,
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
            binder: null,
            [
                channel,
                correlationId,
                TimeSpan.FromMinutes(1),
                predicate ?? (_ => new ValueTask<bool>(true)),
                null,
                null
            ],
            culture: null)!;
    }

    private static Guid Id(object subscription)
        => GetProperty<Guid>(subscription, "Id");

    private static Task ResponseTask(object subscription)
        => GetProperty<Task>(subscription, "ResponseTask");

    private static async ValueTask CleanupAsync(object subscription)
        => await (ValueTask)subscription.GetType().GetMethod("CleanupOnceAsync")!.Invoke(subscription, null)!;

    /// <summary>Odd states take a moment; from 2 on, the signal is left to recovery.</summary>
    private static async Task<bool> ProbeDispatch(object _, int state)
    {
        if (state % 2 == 1)
            await Task.Delay(1);
        return state < 2;
    }

    private static Task ThrowingDispatch(object _, int __)
        => throw new InvalidOperationException("synchronous dispatch failure");

    /// <summary>
    /// Declared-type wire payload for the typed dispatch: the publisher's single UTF-8
    /// serialization, from which each waiter materializes its own instance.
    /// </summary>
    private static readonly byte[] WireBytesStub =
        AsyncResponseJson.SerializeToUtf8Bytes(new OperationResult());

    private static object? Invoke(object target, string name, params object?[] arguments)
        => FindMethod(target.GetType(), name).Invoke(target, arguments);

    private static T Invoke<T>(object target, string name, params object?[] arguments)
        => (T)Invoke(target, name, arguments)!;

    private static Task InvokeTaskAsync(object target, string name, params object?[] arguments)
        => (Task)Invoke(target, name, arguments)!;

    private static MethodInfo FindMethod(Type type, string name)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (current.GetMethod(name, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic) is { } method)
                return method;
        }

        throw new MissingMethodException(type.FullName, name);
    }

    private static object GetField(object target, string name)
    {
        for (var current = target.GetType(); current is not null; current = current.BaseType)
        {
            if (current.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic) is { } field)
                return field.GetValue(target)!;
        }

        throw new MissingFieldException(target.GetType().FullName, name);
    }

    private static void SetField(object target, string name, object value)
    {
        for (var current = target.GetType(); current is not null; current = current.BaseType)
        {
            if (current.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic) is { } field)
            {
                field.SetValue(target, value);
                return;
            }
        }

        throw new MissingFieldException(target.GetType().FullName, name);
    }

    private static T GetProperty<T>(object target, string name)
        => (T)target.GetType().GetProperty(name)!.GetValue(target)!;
}
