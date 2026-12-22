using AsyncResponse.Transports.SQS;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

public sealed class SqsDispatcherTests
{
    [Fact]
    public void ValidateOptions_AckAfterHandlerCompletes_DoesNotThrow()
    {
        SqsMessageDispatcher.ValidateOptions(
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions(),
            SqsSubscriberRole.Worker);
    }

    [Fact]
    public void ValidateOptions_InvalidVisibilityTimeout_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { VisibilityTimeout = TimeSpan.Zero },
                SqsSubscriberRole.ResponseIngress));
        Assert.Contains(nameof(SqsSubscriberOptions.VisibilityTimeout), ex.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(SqsAsyncResponseOptions.ResponseSubscriber), ex.Message, StringComparison.Ordinal);

        Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { VisibilityTimeout = TimeSpan.FromHours(13) },
                SqsSubscriberRole.Worker));
    }

    [Fact]
    public void ValidateOptions_InvalidRedeliveryDelay_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(-1) },
                SqsSubscriberRole.Worker));
        Assert.Contains(nameof(SqsSubscriberOptions.RedeliveryDelay), ex.Message, StringComparison.Ordinal);

        Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromHours(13) },
                SqsSubscriberRole.Worker));

        // Zero is valid: it releases the message for immediate redelivery.
        SqsMessageDispatcher.ValidateOptions(
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.Zero },
            SqsSubscriberRole.Worker);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_RequiresPositiveBackgroundWorkerCount()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { AckMode = SqsAckMode.AckAfterEnqueue },
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsSubscriberOptions.BackgroundWorkerCount), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_RequiresPositiveBackgroundQueueCapacity()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions
                {
                    AckMode = SqsAckMode.AckAfterEnqueue,
                    BackgroundWorkerCount = 2
                },
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsSubscriberOptions.BackgroundQueueCapacity), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_RequiresPositiveDrainTimeout()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions
                {
                    AckMode = SqsAckMode.AckAfterEnqueue,
                    BackgroundWorkerCount = 1,
                    BackgroundQueueCapacity = 8,
                    BackgroundDrainTimeout = TimeSpan.Zero
                },
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsSubscriberOptions.BackgroundDrainTimeout), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_RejectsDrainExceedingHostBudget()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions
                {
                    HostShutdownTimeout = TimeSpan.FromSeconds(25)
                },
                new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(26)),
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsAsyncResponseOptions.HostShutdownTimeout), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_CountsShutdownTimeoutAgainstTheHostBudget()
    {
        // Regression (round 31): only the drain was validated against the host budget, on the
        // premise that SQS spends nothing else at shutdown — but the visibility-renewal join on
        // the final batch waits out ShutdownTimeout too (its own doc says "at shutdown it counts
        // against the host's budget"). A raised ShutdownTimeout then blew the real budget and the
        // host force-terminated mid-join, redelivering handled-but-undeleted work.
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions
                {
                    HostShutdownTimeout = TimeSpan.FromSeconds(30),
                    ShutdownTimeout = TimeSpan.FromSeconds(15)
                },
                new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(20)),
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsAsyncResponseOptions.ShutdownTimeout), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateOptions_AckAfterHandlerCompletes_CountsShutdownTimeoutAgainstTheHostBudget()
    {
        // Same rule without a background drain: the renewal join spends ShutdownTimeout in the
        // awaiting mode too.
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions { ShutdownTimeout = TimeSpan.FromMinutes(2) },
                new SqsSubscriberOptions(),
                SqsSubscriberRole.Worker));
        Assert.Contains(nameof(SqsAsyncResponseOptions.ShutdownTimeout), ex.Message, StringComparison.Ordinal);

        // The stock 5s default fits the stock 30s host budget.
        SqsMessageDispatcher.ValidateOptions(
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions(),
            SqsSubscriberRole.Worker);
    }

    [Fact]
    public void ValidateOptions_DocumentedEarlyAckDefaults_Pass()
    {
        // Regression: the documented two-arg early-ACK opt-in with stock defaults
        // (BackgroundDrainTimeout 20s vs HostShutdownTimeout 30s) must not fail startup.
        SqsMessageDispatcher.ValidateOptions(
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(4, 256),
            SqsSubscriberRole.Worker);
    }

    [Fact]
    public void ValidateOptions_AckAfterEnqueue_RequiresPositiveHostShutdownTimeoutWhenSet()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions { HostShutdownTimeout = TimeSpan.Zero },
                new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8),
                SqsSubscriberRole.Worker));

        Assert.Contains(nameof(SqsAsyncResponseOptions.HostShutdownTimeout), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void UseAckAfterEnqueue_WhenDrainTimeoutIsOmitted_KeepsDefaultDrainTimeout()
    {
        var options = new SqsSubscriberOptions();

        var returned = options.UseAckAfterEnqueue(2, 16);

        Assert.Same(options, returned);
        Assert.Equal(SqsAckMode.AckAfterEnqueue, options.AckMode);
        Assert.Equal(2, options.BackgroundWorkerCount);
        Assert.Equal(16, options.BackgroundQueueCapacity);
        Assert.Equal(TimeSpan.FromSeconds(20), options.BackgroundDrainTimeout);
    }

    [Fact]
    public void UseAckAfterEnqueue_RejectsInvalidArguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new SqsSubscriberOptions().UseAckAfterEnqueue(0, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 1, TimeSpan.Zero));
    }

    [Fact]
    public void ValidateOptions_UnsupportedAckMode_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { AckMode = (SqsAckMode)99 },
                SqsSubscriberRole.Worker));

        Assert.Contains("unsupported value", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_DeletesOnlyAfterSuccessfulHandler()
    {
        var calls = new SettlementCalls();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) =>
            {
                calls.Handler++;
                Assert.Equal(0, calls.Delete);
                return Task.CompletedTask;
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions(),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(1, calls.Handler);
        Assert.Equal(1, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_FailureLeavesMessageForVisibilityTimeout()
    {
        var calls = new SettlementCalls();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("boom"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions(),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls, receiveCount: 3), CancellationToken.None);

        // No delete and no visibility change: SQS redelivery + the queue's redrive policy own retry.
        Assert.Equal(0, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_FailureAppliesRedeliveryDelay()
    {
        var calls = new SettlementCalls();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("boom"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(7) },
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(0, calls.Delete);
        Assert.Equal(TimeSpan.FromSeconds(7), Assert.Single(calls.VisibilityChanges));
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_DeleteFailureAfterSuccessfulHandler_DoesNotShortenVisibility()
    {
        // Regression (review fix): DeleteAsync used to sit inside the handler try, so a delete
        // failure after a successful handler took the failure branch — shortening visibility to
        // hasten a duplicate of already-completed work and burning receives toward the redrive
        // policy. The delete failure is now swallowed and logged; the visibility timeout owns
        // redelivery on its own schedule.
        var calls = new SettlementCalls { DeleteException = new InvalidOperationException("receipt expired") };
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) =>
            {
                calls.Handler++;
                return Task.CompletedTask;
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(7) },
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(1, calls.Handler);
        Assert.Equal(1, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_RedeliveryDelayVisibilityFailure_IsSwallowed()
    {
        var calls = new SettlementCalls { ChangeVisibilityException = new InvalidOperationException("receipt expired") };
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("boom"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(1) },
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(0, calls.Delete);
    }

    [Fact]
    public async Task AckAfterEnqueue_DeletesBeforeHandlerFinishes()
    {
        var calls = new SettlementCalls();
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                calls.Handler++;
                handlerStarted.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
                handlerCompleted.TrySetResult();
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(1, calls.Delete);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(handlerCompleted.Task.IsCompleted);

        releaseHandler.TrySetResult();
        await handlerCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task AckAfterEnqueue_FlowHandBack_LogsTheLostWakeUpAtError_AndSurfacesIt()
    {
        // Fixpoint r1 pre-commit (H6): an early-ACK job the flow engine hands back at host stop
        // cannot be redelivered (it was deleted at enqueue) and SQS has no dead-letter write, so it
        // is surfaced through OnBackgroundFailure. Red-on-old (fixpoint r2, S8#2): it was logged at
        // Warning, while every sibling transport logs a hand-back no copy records at Error — the
        // wake-up is lost unless the callback records it.
        var calls = new SettlementCalls();
        var failure = new TaskCompletionSource<SqsBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CapturingLogger<SqsDispatcherTests>();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new DurableFlowInterruptedException("the host is stopping"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    failure.TrySetResult(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        var surfaced = await failure.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsType<DurableFlowInterruptedException>(surfaced.Exception);
        Assert.Equal(1, calls.Delete);
        var handBack = Assert.Single(logger.Entries, entry => entry.Message.Contains("handed back by the flow engine", StringComparison.Ordinal));
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Error, handBack.Level);
        Assert.Contains("the wake-up is lost unless OnBackgroundFailure records it", handBack.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AckAfterEnqueue_ThrowingLoggerOnAFailedJob_KeepsTheWorkerRunning()
    {
        // Red-on-old (fixpoint r2, throwing-logger rule): the worker logged a failed job's Error
        // before its OnBackgroundFailure call, and Microsoft.Extensions.Logging rethrows a
        // provider's failure — so a throwing provider skipped the report and ended the worker
        // loop, and every already-deleted job queued behind it never ran.
        var healthyRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = new TaskCompletionSource<SqsBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger { ThrowOnMessageContaining = "background handler failed" };
        await using var dispatcher = SqsMessageDispatcher.Create(
            (delivery, _) =>
            {
                if (delivery.Body == "poison")
                    return Task.FromException(new InvalidOperationException("boom"));

                healthyRan.TrySetResult();
                return Task.CompletedTask;
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    reported.TrySetResult(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(new SettlementCalls(), body: "poison", messageId: "m1"), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery(new SettlementCalls(), body: "healthy", messageId: "m2"), CancellationToken.None);

        Assert.Equal("m1", (await reported.Task.WaitAsync(TimeSpan.FromSeconds(5))).MessageId);
        await healthyRan.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task AckAfterEnqueue_ThrowingLoggerOnTheCreatedLine_StillConstructsAWorkingDispatcher()
    {
        // The constructor starts the workers and then logs; a throwing provider used to abort
        // construction with the workers parked on a channel nobody would ever complete (and the
        // subscriber outside its retry supervisor).
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger { ThrowOnMessageContaining = "Created SQS ACK-after-enqueue dispatcher" };

        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) =>
            {
                handled.TrySetResult();
                return Task.CompletedTask;
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(new SettlementCalls(), body: "healthy", messageId: "m1"), CancellationToken.None);
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task AckAfterEnqueue_BackgroundFailure_InvokesCallback()
    {
        var calls = new SettlementCalls();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failureReported = new TaskCompletionSource<SqsBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) =>
            {
                handled.TrySetResult();
                throw new InvalidOperationException("background boom");
            },
            new SqsAsyncResponseOptions { CorrelationIdAttribute = "cid" },
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    failureReported.TrySetResult(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(
            Delivery(calls, receiveCount: 4, attributes: new Dictionary<string, string> { ["cid"] = "corr-background" }),
            CancellationToken.None);

        await handled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var callback = await failureReported.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(1, calls.Delete);
        Assert.Equal("workers", callback.Queue);
        Assert.Equal("Worker", callback.SubscriberRole);
        Assert.Equal("message-id", callback.MessageId);
        Assert.Equal(4, callback.ReceiveCount);
        Assert.Equal("corr-background", callback.CorrelationId);
        Assert.IsType<InvalidOperationException>(callback.Exception);
    }

    [Fact]
    public async Task AckAfterEnqueue_BackgroundFailureCallbackExceptionsAreSwallowed()
    {
        var calls = new SettlementCalls();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) =>
            {
                handled.TrySetResult();
                throw new InvalidOperationException("background boom");
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = _ => throw new InvalidOperationException("callback boom")
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        await handled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(50);
        Assert.Equal(1, calls.Delete);
    }

    [Fact]
    public async Task AckAfterEnqueue_WhenDeleteFails_DoesNotReleaseEnqueuedDelivery()
    {
        var calls = new SettlementCalls { DeleteException = new InvalidOperationException("delete failed") };
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = (QueuedSqsMessageDispatcher)SqsMessageDispatcher.Create(
            (_, _) =>
            {
                handled.TrySetResult();
                return Task.CompletedTask;
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        // The delivery was already handed to a background worker: releasing its visibility would race
        // a duplicate redelivery against the in-process execution, so the failed delete is only logged.
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);

        // Draining proves the pending counter was not double-decremented for the enqueued delivery.
        await dispatcher.DisposeAsync();
        Assert.Equal(0, dispatcher.PendingCount);
    }

    [Fact]
    public async Task AckAfterEnqueue_Overflow_LetsVisibilityTimeoutLapseInsteadOfZeroingIt()
    {
        var calls = new SettlementCalls();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        // The overflowing message is neither deleted nor made instantly re-receivable: a zero
        // visibility would burn a receive against the queue's redrive policy on every retry while
        // the queue stays full. It redelivers when its visibility timeout lapses.
        Assert.Empty(calls.VisibilityChanges);
        Assert.Equal(2, calls.Delete);
        release.TrySetResult();
    }

    [Fact]
    public async Task AckAfterEnqueue_OverflowWithRedeliveryDelay_ShortensVisibilityToThatDelay()
    {
        var calls = new SettlementCalls();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(9) }
                .UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(TimeSpan.FromSeconds(9), Assert.Single(calls.VisibilityChanges));
        Assert.Equal(2, calls.Delete);
        release.TrySetResult();
    }

    [Fact]
    public async Task AckAfterEnqueue_CapacitySignals_TrackSaturationAndRelease()
    {
        var calls = new SettlementCalls();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        Assert.True(dispatcher.CanAcceptMore);
        Assert.Equal(1, dispatcher.FreeCapacity);

        // First delivery goes straight to the (blocked) worker; the second fills the queue.
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.False(dispatcher.CanAcceptMore);
        Assert.Equal(0, dispatcher.FreeCapacity);

        var waitTask = dispatcher.WaitForCapacityAsync(CancellationToken.None).AsTask();
        Assert.False(waitTask.IsCompleted);

        release.TrySetResult();
        await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(dispatcher.CanAcceptMore);
    }

    [Fact]
    public async Task AckAfterHandlerCompletes_CapacitySignals_AlwaysOpen()
    {
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions(),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        Assert.True(dispatcher.CanAcceptMore);
        Assert.Equal(int.MaxValue, dispatcher.FreeCapacity);
        await dispatcher.WaitForCapacityAsync(CancellationToken.None);
    }

    [Fact]
    public void ValidateOptions_VisibilityRenewalInterval_RequiresVisibilityTimeoutAndShorterInterval()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { VisibilityRenewalInterval = TimeSpan.Zero },
                SqsSubscriberRole.Worker));
        Assert.Contains(nameof(SqsSubscriberOptions.VisibilityRenewalInterval), ex.Message, StringComparison.Ordinal);

        ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { VisibilityRenewalInterval = TimeSpan.FromSeconds(10) },
                SqsSubscriberRole.Worker));
        Assert.Contains(nameof(SqsSubscriberOptions.VisibilityTimeout), ex.Message, StringComparison.Ordinal);

        ex = Assert.Throws<InvalidOperationException>(() =>
            SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions
                {
                    VisibilityTimeout = TimeSpan.FromSeconds(10),
                    VisibilityRenewalInterval = TimeSpan.FromSeconds(10)
                },
                SqsSubscriberRole.Worker));
        Assert.Contains("shorter", ex.Message, StringComparison.OrdinalIgnoreCase);

        // A renewal interval below the visibility timeout is valid.
        SqsMessageDispatcher.ValidateOptions(
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                VisibilityTimeout = TimeSpan.FromSeconds(30),
                VisibilityRenewalInterval = TimeSpan.FromSeconds(10)
            },
            SqsSubscriberRole.Worker);
    }

    [Fact]
    public async Task AckAfterEnqueue_AfterTheDrainBudgetLapses_DoesNotStartFreshWork_AndSurfacesIt()
    {
        // Regression (round 31): the drain token cannot stop the REAL handler — it is
        // _ingress.HandleWorkerMessageAsync(payload), whose target takes no CancellationToken — so
        // the loop kept dequeuing and EXECUTING past the budget, and whatever was still queued at
        // process exit vanished with no record: those messages were deleted at enqueue, so the
        // redrive policy never sees them again. No DLQ write is possible for a deleted message;
        // OnBackgroundFailure is the record (DB/Redis/Pub-Sub parity).
        var first = new SettlementCalls();
        var second = new SettlementCalls();
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerRuns = 0;
        var failures = new List<SqsBackgroundFailureContext>();
        var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                // Deliberately ignores the token, exactly like the ingress handler in production.
                if (Interlocked.Increment(ref handlerRuns) == 1)
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                }
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    lock (failures)
                    {
                        failures.Add(context);
                    }

                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromMilliseconds(100)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(first), CancellationToken.None);
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.HandleAsync(Delivery(second), CancellationToken.None); // deleted, waiting in queue

        await dispatcher.DisposeAsync(); // the 100ms drain budget lapses while the first handler blocks
        releaseFirst.TrySetResult();      // ...and only now can the loop reach the queued entry

        var guard = TimeProvider.System.GetUtcNow() + TimeSpan.FromSeconds(10);
        while (true)
        {
            lock (failures)
            {
                if (failures.Count == 1)
                    break;
            }

            Assert.True(TimeProvider.System.GetUtcNow() < guard, "the undrained message was never surfaced");
            await Task.Delay(TimeSpan.FromMilliseconds(5));
        }

        lock (failures)
        {
            Assert.IsAssignableFrom<OperationCanceledException>(Assert.Single(failures).Exception);
        }

        // The queued message was NOT executed after the budget lapsed.
        Assert.Equal(1, Volatile.Read(ref handlerRuns));
    }

    [Fact]
    public async Task AckAfterEnqueue_DisposeTimesOutAndSecondDisposeIsNoOp()
    {
        var calls = new SettlementCalls();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8, TimeSpan.FromMilliseconds(10)),
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.DisposeAsync();
        await dispatcher.DisposeAsync();

        Assert.Equal(1, calls.Delete);
        release.TrySetResult();
        await Task.Delay(50);
    }

    [Fact]
    public async Task ShutdownCancellation_LeavesVisibilityUntouched()
    {
        // Regression (r23): a graceful drain cancelling the stoppingToken while user code was in
        // the handler used to land in the generic failure catch — shortening visibility to hasten
        // a redelivery of work that never ran, as if the handler had failed. Shutdown now rethrows
        // and leaves the message's visibility timeout to lapse on its own.
        var calls = new SettlementCalls();
        using var stopping = new CancellationTokenSource();
        stopping.Cancel();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new OperationCanceledException(stopping.Token),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(5) },
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => dispatcher.HandleAsync(Delivery(calls), stopping.Token));

        Assert.Equal(0, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);
    }

    [Fact]
    public async Task HostStopInterruption_WhileTheSubscriberTokenIsLive_LeavesVisibilityUntouched()
    {
        // Red-on-old (fixpoint r1, GS5#1): the flow engine throws DurableFlowInterruptedException
        // on ApplicationStopping, which fires BEFORE the hosted subscriber's own token. Keyed on
        // that token alone, the dispatcher took the failure path — an Error log, then
        // RedeliveryDelay — so the still-running loop re-received the wake-up quickly and burned
        // the redrive policy's maxReceiveCount toward the dead-letter queue.
        var calls = new SettlementCalls();
        var logger = new CollectingLogger();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new DurableFlowInterruptedException("the host is stopping"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(1) },
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        // Returns normally: the receive loop is live and must not enter the supervisor's failure path.
        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);

        Assert.Equal(0, calls.Delete);
        Assert.Empty(calls.VisibilityChanges);
        Assert.DoesNotContain(logger.Messages, message => message.Contains("handling failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HostStopInterruption_AfterTheSubscriberTokenFired_StillBoundsTheVisibility(bool handedBackByTheEngine)
    {
        // Red-on-old (fixpoint r2 pre-commit, G2): the handler takes no token, so a job in flight at
        // the worker's own stop can reach a timer afterwards and be handed back. The dispatcher
        // rethrew on the cancelled token before applying the hand-back bound, and the batch loop
        // leaves a message whose handler ran out of its release — so it sat out its whole
        // configured VisibilityTimeout (here 5 minutes) instead of the host shutdown budget. A plain
        // cancellation (the stop's own) is still rethrown with its visibility untouched.
        var calls = new SettlementCalls();
        using var stopping = new CancellationTokenSource();
        stopping.Cancel();
        await using var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => handedBackByTheEngine
                ? throw new DurableFlowInterruptedException("the host is stopping")
                : throw new OperationCanceledException(stopping.Token),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions { VisibilityTimeout = TimeSpan.FromMinutes(5), RedeliveryDelay = TimeSpan.FromSeconds(1) },
            NullLogger.Instance,
            "workers",
            SqsSubscriberRole.Worker);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => dispatcher.HandleAsync(Delivery(calls), stopping.Token));

        Assert.Equal(0, calls.Delete);
        Assert.Equal(
            handedBackByTheEngine ? [TimeSpan.FromSeconds(30)] : [],
            calls.VisibilityChanges);
    }

    [Fact]
    public async Task AckAfterEnqueue_DrainLapse_SurfacesEveryStillQueuedEntryBeforeDisposeReturns()
    {
        // Red-on-old (fixpoint r1, GS5#4): past the drain budget only a worker that freed up
        // surfaced a queued entry — and with every worker still inside a handler that ignores the
        // token, none did before DisposeAsync returned and the process exited, so already-deleted
        // work vanished with no OnBackgroundFailure call. The dispose now surfaces the rest itself
        // within the last quarter of the budget and logs the loss with its count.
        var failures = new List<string>();
        var logger = new CollectingLogger();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                started.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    lock (failures)
                        failures.Add(context.MessageId);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(2)), // the last quarter of it surfaces what is still queued
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        try
        {
            await dispatcher.HandleAsync(Delivery(new SettlementCalls(), messageId: "m1"), CancellationToken.None);
            await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await dispatcher.HandleAsync(Delivery(new SettlementCalls(), messageId: "m2"), CancellationToken.None);
            await dispatcher.HandleAsync(Delivery(new SettlementCalls(), messageId: "m3"), CancellationToken.None);

            await dispatcher.DisposeAsync(); // the only worker is still blocked in m1's handler

            lock (failures)
                Assert.Equal(["m2", "m3"], failures);
            Assert.Contains(logger.Messages, message => message.Contains("lapsed with 2 already-deleted message(s)", StringComparison.Ordinal));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task AckAfterEnqueue_DrainLapse_ACallbackThatBlocksItsThread_DoesNotHoldTheStop()
    {
        // The callback ran on the stop path up to its first await, where nothing bounds it: one that
        // blocks its thread never let the dispose return.
        var never = new ManualResetEventSlim();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = SqsMessageDispatcher.Create(
            async (_, _) =>
            {
                started.TrySetResult();
                await release.Task.ConfigureAwait(false);
            },
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions
            {
                OnBackgroundFailure = _ =>
                {
                    never.Wait();
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(1)),
            new CollectingLogger(),
            "workers",
            SqsSubscriberRole.Worker);

        try
        {
            await dispatcher.HandleAsync(Delivery(new SettlementCalls(), messageId: "m1"), CancellationToken.None);
            await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await dispatcher.HandleAsync(Delivery(new SettlementCalls(), messageId: "m2"), CancellationToken.None);

            await Task.Run(async () => await dispatcher.DisposeAsync()).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            never.Set();
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task QueuedDispose_SurvivesAWorkerFaultingOutsideItsHandlerGuard()
    {
        // Regression: the drain join caught only TimeoutException (the shared DB base and NATS
        // also carry a general arm). A worker faulting outside its handler guard — here the log
        // sink throwing from the "handler failed" entry inside the catch arm — rethrew from
        // Task.WhenAll, escaped DisposeAsync into the subscriber's `await using` and leaked the
        // drain token source.
        var logger = new ErrorThrowingLogger();
        var calls = new SettlementCalls();
        var dispatcher = SqsMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("handler boom"),
            new SqsAsyncResponseOptions(),
            new SqsSubscriberOptions().UseAckAfterEnqueue(1, 8),
            logger,
            "workers",
            SqsSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery(calls), CancellationToken.None);
        await logger.ErrorThrown.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await dispatcher.DisposeAsync();
    }

    private static SqsTransportDelivery Delivery(
        SettlementCalls calls,
        string queueUrl = "https://sqs.us-east-1.amazonaws.com/000000000000/workers",
        string body = "{}",
        string messageId = "message-id",
        int receiveCount = 1,
        IReadOnlyDictionary<string, string>? attributes = null)
        => new(
            queueUrl,
            body,
            messageId,
            "receipt-handle",
            receiveCount,
            attributes ?? new Dictionary<string, string>(StringComparer.Ordinal),
            () =>
            {
                calls.Delete++;
                if (calls.DeleteException is not null)
                    throw calls.DeleteException;

                return ValueTask.CompletedTask;
            },
            (delay, _) =>
            {
                calls.VisibilityChanges.Add(delay);
                if (calls.ChangeVisibilityException is not null)
                    throw calls.ChangeVisibilityException;

                return ValueTask.CompletedTask;
            });

    private sealed class SettlementCalls
    {
        public int Handler;
        public int Delete;
        public Exception? DeleteException;
        public Exception? ChangeVisibilityException;
        public List<TimeSpan> VisibilityChanges { get; } = [];
    }
}
