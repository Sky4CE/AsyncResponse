using AsyncResponse.Testing;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using System.Collections.Concurrent;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Settlement edges of the RabbitMQ dispatchers, publish-channel reuse in the worker transport and
/// header rendering in the correlation-id extractor that the main RabbitMQ suites do not reach:
/// failed ACKs after a handler or a park, a stop landing inside the park backoff, dead-letter copies
/// that do not depend on the subscriber's channel, the shutdown reserve spent on one copy, and the
/// drain's handling of a worker that faulted outside its handler guard.
/// </summary>
public class RabbitMqCoverageGapTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    // ---------- AwaitingRabbitMqMessageDispatcher ----------

    [Fact]
    public async Task Awaiting_AckFailureAfterASuccessfulHandler_IsLoggedAndNeverNacked()
    {
        // A NACK here would requeue work whose side effects already ran; the un-ACKed delivery is
        // redelivered by the channel close instead, and the failure is only logged.
        var channel = new GapChannel { ThrowOnAck = new InvalidOperationException("ack boom") };
        var logger = new GapLogger();
        var runs = 0;
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                return Task.CompletedTask;
            },
            new RabbitMqAsyncResponseOptions(),
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = 3 },
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker);

        await dispatcher.HandleAsync(Delivery("payload", deliveryTag: 11), channel, CancellationToken.None);

        Assert.Equal(1, runs);
        Assert.Empty(channel.Nacks);
        Assert.Empty(channel.Acks);
        var entry = Assert.Single(logger.Entries, e => e.Message.Contains("Failed to ACK RabbitMQ delivery 11", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Error, entry.Level);
        Assert.Equal("ack boom", entry.Exception?.Message);
    }

    [Fact]
    public async Task Awaiting_NegativeDrainTimeout_ClampsToNoInFlightWait()
    {
        // The ack-after-handler mode does not validate BackgroundDrainTimeout, so a negative value
        // must clamp to "do not wait" rather than reach WaitAsync (which rejects it).
        var channel = new GapChannel();
        var logger = new GapLogger();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = RabbitMqMessageDispatcher.Create(
            async (_, _) =>
            {
                started.TrySetResult();
                await release.Task;
            },
            new RabbitMqAsyncResponseOptions { HostShutdownTimeout = null },
            new RabbitMqSubscriberOptions { BackgroundDrainTimeout = TimeSpan.FromSeconds(-1) },
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker);

        var handling = dispatcher.HandleAsync(Delivery("payload", deliveryTag: 3), channel, CancellationToken.None);
        await started.Task.WaitAsync(Wait);

        var dispose = dispatcher.DisposeAsync();
        Assert.True(dispose.IsCompletedSuccessfully, "a clamped (zero) in-flight wait must not wait for the running handler");
        await dispose;

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Debug && e.Message.Contains("Not waiting for the RabbitMQ handler", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("Waiting up to", StringComparison.Ordinal));
        // Not a configuration the startup notice is about (BackgroundDrainTimeout is not positive).
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("will not wait for a running handler", StringComparison.Ordinal));

        release.SetResult();
        await handling.WaitAsync(Wait);
        Assert.Equal([3UL], channel.Acks);
    }

    [Fact]
    public async Task Awaiting_PreExecutionCap_OnAClosedChannel_ParksNothingAndSettlesNothing()
    {
        // Past the cap with x-death present the delivery is parked — but a closed channel already
        // requeued it, so nothing is published, ACKed or NACKed, and the handler never runs.
        var channel = new GapChannel { Open = false };
        var runs = 0;
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                return Task.CompletedTask;
            },
            new RabbitMqAsyncResponseOptions { ParkQueue = "park.q" },
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = 2 },
            new GapLogger(),
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("payload", DeathCount(2), deliveryTag: 4, redelivered: true), channel, CancellationToken.None);

        Assert.Equal(0, runs);
        Assert.Empty(channel.Publishes);
        Assert.Empty(channel.Acks);
        Assert.Empty(channel.Nacks);
    }

    [Fact]
    public async Task Awaiting_FailedPark_WhenTheStopCutsTheBackoffShort_StillRequeues()
    {
        // The park backoff is skipped on stop, never the requeue: without the NACK the delivery would
        // pin a prefetch credit on an open channel until it closed.
        using var stop = new CancellationTokenSource();
        var channel = new GapChannel
        {
            OnPublish = (_, _) =>
            {
                stop.Cancel();
                throw new InvalidOperationException("park publish boom");
            }
        };
        var logger = new GapLogger();
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new RabbitMqAsyncResponseOptions
            {
                ParkQueue = "park.q",
                // A backoff the test would notice: it only ends early because the stop cancels it.
                SubscriberRetryBaseDelay = TimeSpan.FromMinutes(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMinutes(1)
            },
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = 2 },
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("payload", DeathCount(2), deliveryTag: 8, redelivered: true), channel, stop.Token)
            .WaitAsync(Wait);

        Assert.Equal([(8UL, true)], channel.Nacks);
        Assert.Empty(channel.Acks);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error && e.Message.Contains("Failed to park capped RabbitMQ delivery 8", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Awaiting_ParkThatLandsButCannotBeAcked_IsAWarningNotARequeue()
    {
        var channel = new GapChannel { ThrowOnAck = new InvalidOperationException("ack boom") };
        var logger = new GapLogger();
        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) => Task.CompletedTask,
            new RabbitMqAsyncResponseOptions { ParkQueue = "park.q" },
            new RabbitMqSubscriberOptions { MaxDeliveryAttempts = 2 },
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("payload", DeathCount(2), deliveryTag: 9, redelivered: true), channel, CancellationToken.None);

        var parked = Assert.Single(channel.Publishes);
        Assert.Equal(string.Empty, parked.Exchange);
        Assert.Equal("park.q", parked.RoutingKey);
        Assert.Empty(channel.Nacks);
        var entry = Assert.Single(logger.Entries, e => e.Message.Contains("Failed to ACK parked RabbitMQ delivery 9", StringComparison.Ordinal));
        Assert.Equal(LogLevel.Warning, entry.Level);
    }

    // ---------- QueuedRabbitMqMessageDispatcher: dead-letter routing ----------

    [Fact]
    public async Task Queued_HandlerFailure_OnACopyWhoseSourceHeaderIsReadOnlyMemory_IsParkedNotCycled()
    {
        // The source-queue marker may reach the dispatcher as ReadOnlyMemory<byte>; it must be
        // recognized exactly like the string and byte[] shapes, or the copy rides the cycle again.
        var headers = new Dictionary<string, object?>
        {
            [RabbitMqMessageDispatcher.DeadLetterSourceQueueHeader] = new ReadOnlyMemory<byte>(Encoding.UTF8.GetBytes("worker.q"))
        };

        var channel = await RunFailingEarlyAckDeliveryAsync(new BasicProperties { Headers = headers });

        var copy = Assert.Single(channel.Publishes);
        Assert.Equal(string.Empty, copy.Exchange);
        Assert.Equal("park.q", copy.RoutingKey);
    }

    [Fact]
    public async Task Queued_HandlerFailure_OnASourceHeaderOfAnUnknownShape_IsDeadLetteredAsAFirstFailure()
    {
        // A marker of a shape the dispatcher does not decode is not proof of a cycle: the copy goes
        // to the dead-letter exchange, not the park queue.
        var headers = new Dictionary<string, object?>
        {
            [RabbitMqMessageDispatcher.DeadLetterSourceQueueHeader] = 42
        };

        var channel = await RunFailingEarlyAckDeliveryAsync(new BasicProperties { Headers = headers });

        var copy = Assert.Single(channel.Publishes);
        Assert.Equal("dlx", copy.Exchange);
        Assert.Equal("route", copy.RoutingKey);
    }

    private static async Task<GapChannel> RunFailingEarlyAckDeliveryAsync(BasicProperties properties)
    {
        var channel = new GapChannel();
        var notified = new TaskCompletionSource<RabbitMqBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = EnqueueSubscriber();
        subscriber.OnBackgroundFailure = context =>
        {
            notified.TrySetResult(context);
            return ValueTask.CompletedTask;
        };

        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) => throw new InvalidOperationException("handler boom"),
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx", ParkQueue = "park.q" },
            subscriber,
            new GapLogger(),
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("payload", properties, deliveryTag: 21), channel, CancellationToken.None);
        var context = await notified.Task.WaitAsync(Wait);
        Assert.Equal(21UL, context.DeliveryTag);
        return channel;
    }

    [Fact]
    public async Task Queued_DeadLetter_WithTheSubscribersChannelClosed_StillWritesTheCopy()
    {
        // Round 69: the copy goes out on a connection of its own. It used to need the subscriber's channel, and
        // with none attached within twice the retry delay the already-ACKed job was lost with one log line.
        var channel = new GapChannel();
        var copies = new GapChannel();
        var logger = new GapLogger();
        var notified = new TaskCompletionSource<RabbitMqBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = EnqueueSubscriber();
        subscriber.OnBackgroundFailure = context =>
        {
            notified.TrySetResult(context);
            return ValueTask.CompletedTask;
        };

        await using var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) =>
            {
                channel.Open = false;
                throw new InvalidOperationException("handler boom");
            },
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx" },
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: copies);

        await dispatcher.HandleAsync(Delivery("payload", deliveryTag: 5), channel, CancellationToken.None);
        var context = await notified.Task.WaitAsync(Wait);

        Assert.Equal(5UL, context.DeliveryTag);
        Assert.Empty(channel.Publishes);
        Assert.Equal("dlx", Assert.Single(copies.Publishes).Exchange);
    }

    // ---------- QueuedRabbitMqMessageDispatcher: drain lapse ----------

    [Fact]
    public async Task Queued_DrainLapse_ACopyThatTakesLongerThanTheReserve_CostsNoOtherJobItsCopyOrItsReport()
    {
        // The worker's copy of d1 is stuck on the broker through the drain. The copy of d2 is still not confirmed when the
        // reserve has lapsed, while that of d3, sent beside it, is. Both are reported.
        var publishEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var publishes = 0;
        var channel = new GapChannel
        {
            OnPublish = async (_, cancellationToken) =>
            {
                switch (Interlocked.Increment(ref publishes))
                {
                    case 1:
                        publishEntered.TrySetResult();
                        await releasePublish.Task;
                        break;
                    case 2:
                        await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                        break;
                }
            }
        };
        var logger = new GapLogger();
        var notified = new ConcurrentQueue<ulong>();
        var allNotified = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = new VirtualTimeProvider();
        var subscriber = EnqueueSubscriber(drain: TimeSpan.FromSeconds(4));
        subscriber.OnBackgroundFailure = context =>
        {
            notified.Enqueue(context.DeliveryTag);
            if (notified.Count == 3)
                allNotified.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var runs = 0;

        var dispatcher = RabbitMqMessageDispatcher.Create(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                throw new InvalidOperationException("handler boom");
            },
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx" },
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel,
            clock: clock);

        await dispatcher.HandleAsync(Delivery("m1", deliveryTag: 1), channel, CancellationToken.None);
        await publishEntered.Task.WaitAsync(Wait);
        await dispatcher.HandleAsync(Delivery("m2", deliveryTag: 2), channel, CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("m3", deliveryTag: 3), channel, CancellationToken.None);

        var stop = dispatcher.DisposeAsync().AsTask();
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt is not null, Wait);
        clock.Advance(TimeSpan.FromSeconds(3));
        await KafkaTestData.WaitUntilAsync(() => Volatile.Read(ref publishes) == 3, Wait);
        clock.Advance(TimeSpan.FromSeconds(1)); // the reserve
        await stop.WaitAsync(Wait);

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error
            && e.Message.Contains("lapsed with 2 already-ACKed deliveries never handled", StringComparison.Ordinal)
            && e.Message.Contains("1 have a dead-letter copy", StringComparison.Ordinal));

        releasePublish.SetResult();
        await allNotified.Task.WaitAsync(Wait);

        Assert.Equal(1, Volatile.Read(ref runs));
        Assert.Equal([1UL, 2UL, 3UL], notified.Order());
        List<GapChannel.Publish> copies;
        lock (channel.Publishes)
            copies = [.. channel.Publishes];
        Assert.Equal(["m1", "m3"], copies.Select(p => Encoding.UTF8.GetString(p.Body.Span)).Order(StringComparer.Ordinal));
        var lapsedCopy = copies.Single(p => Encoding.UTF8.GetString(p.Body.Span) == "m3");
        Assert.StartsWith(
            RabbitMqMessageDispatcher.DrainLapsedAfterCommitReason,
            Assert.IsType<string>(lapsedCopy.Properties.Headers!["AR-DeadLetter-Reason"]),
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task Queued_DrainLapse_CallbackOutlivingTheReserve_IsAbandonedAndItsFaultObserved()
    {
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var called = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Synchronous continuations: the observing continuation runs inside SetException below.
        var hangingCallback = new TaskCompletionSource();
        var logger = new GapLogger();
        var clock = new VirtualTimeProvider();
        // A quarter of it is the reserve the callback outlives.
        var subscriber = EnqueueSubscriber(drain: TimeSpan.FromSeconds(4));
        subscriber.OnBackgroundFailure = context =>
        {
            Assert.Equal(2UL, context.DeliveryTag);
            called.TrySetResult();
            return new ValueTask(hangingCallback.Task);
        };

        var dispatcher = RabbitMqMessageDispatcher.Create(
            async (delivery, _) =>
            {
                if (delivery.DeliveryTag == 1)
                {
                    started.TrySetResult();
                    await releaseHandler.Task; // ignores the drain token
                }
            },
            new RabbitMqAsyncResponseOptions(),
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            clock: clock);

        var channel = new GapChannel();
        await dispatcher.HandleAsync(Delivery("m1", deliveryTag: 1), channel, CancellationToken.None);
        await started.Task.WaitAsync(Wait);
        await dispatcher.HandleAsync(Delivery("m2", deliveryTag: 2), channel, CancellationToken.None);

        var stop = dispatcher.DisposeAsync().AsTask();
        await KafkaTestData.WaitUntilAsync(() => clock.NextTimerDueAt is not null, Wait);
        clock.Advance(TimeSpan.FromSeconds(3));
        await called.Task.WaitAsync(Wait);
        clock.Advance(TimeSpan.FromSeconds(1)); // the reserve
        await stop.WaitAsync(Wait);

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning
            && e.Message.Contains("OnBackgroundFailure callback for already-ACKed delivery 2", StringComparison.Ordinal)
            && e.Message.Contains("did not complete within the shutdown reserve", StringComparison.Ordinal));

        // The abandoned callback faults later: observed by the dispatcher's continuation.
        hangingCallback.SetException(new InvalidOperationException("late callback failure"));
        Assert.True(hangingCallback.Task.IsFaulted);

        releaseHandler.SetResult();
    }

    [Fact]
    public async Task Queued_HandlerCutShortByTheLapse_WhoseCopyCannotBeWritten_ReportsTheLoss()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var notified = new TaskCompletionSource<RabbitMqBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = new GapChannel { OnPublish = (_, _) => throw new InvalidOperationException("broker nack") };
        var logger = new GapLogger();
        var subscriber = EnqueueSubscriber(drain: TimeSpan.FromMilliseconds(400));
        subscriber.OnBackgroundFailure = context =>
        {
            notified.TrySetResult(context);
            return ValueTask.CompletedTask;
        };

        var dispatcher = RabbitMqMessageDispatcher.Create(
            async (_, cancellationToken) =>
            {
                started.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            },
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx" },
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("m1", deliveryTag: 1), channel, CancellationToken.None);
        await started.Task.WaitAsync(Wait);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(Wait);
        var context = await notified.Task.WaitAsync(Wait);

        Assert.IsAssignableFrom<OperationCanceledException>(context.Exception);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error
            && e.Message.Contains("canceled because the drain budget lapsed while it was still running", StringComparison.Ordinal)
            && e.Message.Contains("its dead-letter copy could not be written", StringComparison.Ordinal));
        Assert.Empty(channel.Publishes);
    }

    // ---------- QueuedRabbitMqMessageDispatcher: backpressure and attachments ----------

    [Fact]
    public async Task Queued_ParkedWrite_EndedByItsAttempt_HandsTheDeliveryBack_EvenWhenTheNackFails()
    {
        // A delivery parked on a full queue belongs to the attempt that received it: when that
        // attempt ends it is handed back (a NACK that may itself fail — logged, never thrown into
        // the client's delivery callback) and never enqueued or ACKed.
        var channel = new GapChannel { ThrowOnNack = new InvalidOperationException("nack boom") };
        var logger = new GapLogger();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<ulong>();
        var dispatcher = RabbitMqMessageDispatcher.Create(
            async (delivery, _) =>
            {
                handled.Enqueue(delivery.DeliveryTag);
                if (delivery.DeliveryTag == 1)
                {
                    started.TrySetResult();
                    await release.Task;
                }
            },
            new RabbitMqAsyncResponseOptions(),
            EnqueueSubscriber(capacity: 1),
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker);

        var attachment = dispatcher.AttachChannel(channel);
        await dispatcher.HandleAsync(Delivery("m1", deliveryTag: 1), channel, CancellationToken.None);
        await started.Task.WaitAsync(Wait);
        await dispatcher.HandleAsync(Delivery("m2", deliveryTag: 2), channel, CancellationToken.None);

        var parked = dispatcher.HandleAsync(Delivery("m3", deliveryTag: 3), channel, CancellationToken.None);
        Assert.False(parked.IsCompleted, "the third delivery must wait for queue capacity");

        attachment.Dispose();
        await parked.WaitAsync(Wait);
        attachment.Dispose(); // idempotent: the attempt ends once

        Assert.Equal([1UL, 2UL], channel.Acks);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Debug
            && e.Message.Contains("Failed to NACK delivery 3", StringComparison.Ordinal));

        release.SetResult();
        await dispatcher.DisposeAsync().AsTask().WaitAsync(Wait);
        Assert.Equal([1UL, 2UL], handled.Order());
    }

    [Fact]
    public async Task Queued_DeadLetterFailure_IsReported_AndTheWorkerKeepsDrainingTheQueue()
    {
        // A burial that throws used to escape the worker loop: the worker died, and every
        // already-ACKed delivery queued behind it was never run, copied or reported. The burial is
        // best-effort (Kafka parity) — the failure is still reported, and the next delivery runs.
        // (This test used a throwing exception Message getter as the fault; since round 67 the
        // headers fall back to the type name, so the dead-letter publish itself fails here.)
        var logger = new GapLogger();
        var reported = new TaskCompletionSource<RabbitMqBackgroundFailureContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscriber = EnqueueSubscriber();
        subscriber.OnBackgroundFailure = context =>
        {
            reported.TrySetResult(context);
            return ValueTask.CompletedTask;
        };
        var channel = new GapChannel { OnPublish = static (_, _) => throw new InvalidOperationException("dead-letter publish boom") };
        var dispatcher = RabbitMqMessageDispatcher.Create(
            (delivery, _) =>
            {
                if (delivery.DeliveryTag == 1)
                    throw new ArgumentException("handler boom");
                secondRan.TrySetResult();
                return Task.CompletedTask;
            },
            new RabbitMqAsyncResponseOptions { DeadLetterExchange = "dlx" },
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            copies: channel);

        await dispatcher.HandleAsync(Delivery("m1", deliveryTag: 1), channel, CancellationToken.None);
        await dispatcher.HandleAsync(Delivery("m2", deliveryTag: 2), channel, CancellationToken.None);

        var failure = await reported.Task.WaitAsync(Wait);
        Assert.Equal(1UL, failure.DeliveryTag);
        Assert.IsType<ArgumentException>(failure.Exception);
        await secondRan.Task.WaitAsync(Wait);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(Wait);

        Assert.Empty(channel.Publishes); // the copy's publish failed, so none is claimed
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error
            && e.Message.Contains("Failed to dead-letter already-ACKed RabbitMQ delivery 1", StringComparison.Ordinal)
            && e.Exception is InvalidOperationException);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("ended with an error", StringComparison.Ordinal));
    }

    // ---------- RabbitMqMessageDispatcher base contract ----------

    [Fact]
    public async Task BaseDispatcher_DefaultsAttachNothingAndDisposeSynchronously()
    {
        var runs = 0;
        var dispatcher = new MinimalDispatcher(
            (_, _) =>
            {
                Interlocked.Increment(ref runs);
                return Task.CompletedTask;
            });

        var first = dispatcher.AttachChannel(new GapChannel());
        var second = dispatcher.AttachChannel(new GapChannel());
        Assert.Same(first, second); // one shared no-op handle: nothing is bound per attempt
        first.Dispose();

        await dispatcher.HandleAsync(Delivery("payload"), new GapChannel(), CancellationToken.None);
        Assert.Equal(1, runs);

        var dispose = dispatcher.DisposeAsync();
        Assert.True(dispose.IsCompletedSuccessfully);
        await dispose;
    }

    private sealed class MinimalDispatcher(Func<RabbitMqDelivery, CancellationToken, Task> handler)
        : RabbitMqMessageDispatcher(
            handler,
            new RabbitMqAsyncResponseOptions(),
            new RabbitMqSubscriberOptions(),
            new GapLogger(),
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            hostLifetime: null)
    {
        public override Task HandleAsync(RabbitMqDelivery delivery, IRabbitMqChannel channel, CancellationToken subscriberCancellationToken)
            => ExecuteHandlerAsync(delivery, subscriberCancellationToken);
    }

    // ---------- RabbitMqWorkerTransport ----------

    [Fact]
    public async Task WorkerTransport_PublisherQueuedOnTheGate_ReusesTheChannelTheFirstOneCreated()
    {
        // Both publishers miss the lock-free fast path; the second waits on the gate while the first
        // connects, and must then reuse the channel instead of opening a second one.
        var connecting = new TaskCompletionSource<IRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = new GapChannel();
        var connection = new Mock<IRabbitMqConnection>();
        connection.SetupGet(c => c.IsOpen).Returns(true);
        connection.Setup(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(channel);
        var factory = new Mock<IRabbitMqConnectionFactory>();
        factory.Setup(f => f.CreateConnectionAsync(It.IsAny<CancellationToken>())).Returns(connecting.Task);

        await using var transport = new RabbitMqWorkerTransport(
            Options.Create(new RabbitMqAsyncResponseOptions { DeclareTopology = false }),
            factory.Object);

        var first = transport.PublishAsync(Job("c1"));
        var second = transport.PublishAsync(Job("c2"));
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        connecting.SetResult(connection.Object);
        await Task.WhenAll(first, second).WaitAsync(Wait);

        factory.Verify(f => f.CreateConnectionAsync(It.IsAny<CancellationToken>()), Times.Once);
        connection.Verify(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Equal(2, channel.Publishes.Count);
    }

    [Fact]
    public async Task WorkerTransport_TopologyFailure_WhoseChannelDisposeAlsoThrows_SurfacesTheTopologyError()
    {
        // The half-built channel is released best-effort: its own dispose failure is swallowed so the
        // caller sees why the publish failed, and the next publish starts over.
        var channel = new Mock<IRabbitMqChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);
        channel.Setup(c => c.ExchangeDeclareAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("406 PRECONDITION_FAILED"));
        channel.Setup(c => c.DisposeAsync()).Throws(new ObjectDisposedException("channel"));
        var connection = new Mock<IRabbitMqConnection>();
        connection.SetupGet(c => c.IsOpen).Returns(true);
        connection.Setup(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(channel.Object);
        var factory = new Mock<IRabbitMqConnectionFactory>();
        factory.Setup(f => f.CreateConnectionAsync(It.IsAny<CancellationToken>())).ReturnsAsync(connection.Object);

        await using var transport = new RabbitMqWorkerTransport(
            Options.Create(new RabbitMqAsyncResponseOptions()),
            factory.Object);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => transport.PublishAsync(Job("c1")));
        Assert.Equal("406 PRECONDITION_FAILED", ex.Message);
        channel.Verify(c => c.DisposeAsync(), Times.Once);

        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.PublishAsync(Job("c2")));
        connection.Verify(c => c.CreateChannelAsync(It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
    }

    private static WorkerJobEnvelope Job(string correlationId)
        => new()
        {
            CorrelationId = correlationId,
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "Tests.IService", MethodName = "Run", Params = [] }
        };

    // ---------- RabbitMqCorrelationIdExtractor ----------

    [Fact]
    public void CorrelationIdExtractor_NonFormattableHeaderValue_RendersThroughToString()
    {
        var delivery = Delivery(
            "{}",
            new BasicProperties { Headers = new Dictionary<string, object?> { ["x-corr"] = true } });

        var correlationId = RabbitMqCorrelationIdExtractor.Extract(
            delivery,
            "{}",
            new RabbitMqAsyncResponseOptions { CorrelationIdHeader = "x-corr" });

        Assert.Equal(bool.TrueString, correlationId);
    }

    [Fact]
    public async Task BackgroundFailureCallback_FaultingAsTheReserveLapses_LogsItsOwnFaultNotTheCancellation()
    {
        var logger = new GapLogger();
        var subscriber = EnqueueSubscriber();
        var callbackFault = new TaskCompletionSource();
        var callbackFailure = new InvalidOperationException("callback fault");
        subscriber.OnBackgroundFailure = _ => new ValueTask(callbackFault.Task);
        var dispatcher = new NotifyProbeDispatcher(subscriber, logger);

        // Guard test, not a reproduction of the gap between the wait's cancellation and the
        // exception filter (that instant cannot be reached without timing). Registrations on a
        // token run last-in first-out, so this one runs BEFORE the linked bound is cancelled: the
        // callback is already faulted when the bound lapses, and whichever way the wait observes
        // it, the logged exception must be the callback's own fault, never the cancellation.
        using var parent = new CancellationTokenSource();
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(parent.Token);
        using var settle = parent.Token.Register(() => callbackFault.TrySetException(callbackFailure));

        var notify = dispatcher.NotifyAsync(Delivery("m", deliveryTag: 7), new InvalidOperationException("original"), linked.Token);
        parent.Cancel();
        await notify.AsTask().WaitAsync(Wait);

        var error = Assert.Single(logger.Entries, e => e.Level == LogLevel.Error);
        Assert.Same(callbackFailure, error.Exception);
    }

    private sealed class NotifyProbeDispatcher(RabbitMqSubscriberOptions subscriber, ILogger logger)
        : RabbitMqMessageDispatcher(
            (_, _) => Task.CompletedTask,
            new RabbitMqAsyncResponseOptions(),
            subscriber,
            logger,
            "worker.q",
            RabbitMqSubscriberRole.Worker,
            null)
    {
        public ValueTask<bool> NotifyAsync(RabbitMqDelivery delivery, Exception exception, CancellationToken bound)
            => NotifyBackgroundFailureAsync(delivery, exception, "worker.q", RabbitMqSubscriberRole.Worker, bound);

        public override Task HandleAsync(RabbitMqDelivery delivery, IRabbitMqChannel channel, CancellationToken subscriberCancellationToken)
            => Task.CompletedTask;
    }

    // ---------- helpers ----------

    private static RabbitMqSubscriberOptions EnqueueSubscriber(int workers = 1, int capacity = 8, TimeSpan? drain = null)
        => new RabbitMqSubscriberOptions().UseAckAfterEnqueue(workers, capacity, drain ?? TimeSpan.FromSeconds(5));

    private static BasicProperties DeathCount(long count)
        => new()
        {
            Headers = new Dictionary<string, object?>
            {
                ["x-death"] = new List<object?> { new Dictionary<string, object?> { ["count"] = count } }
            }
        };

    private static RabbitMqDelivery Delivery(
        string body,
        BasicProperties? properties = null,
        ulong deliveryTag = 1,
        bool redelivered = false)
        => new(
            "consumer",
            deliveryTag,
            redelivered,
            "exchange",
            "route",
            properties ?? new BasicProperties(),
            Encoding.UTF8.GetBytes(body),
            CancellationToken.None);

    /// <summary>
    /// A handler failure whose <see cref="Exception.Message"/> throws only while the early-ACK
    /// dispatcher builds its dead-letter copy (read anywhere else — a trace span's status, say — it
    /// is an ordinary message), so the test does not depend on whether an activity listener is on.
    /// </summary>

    private sealed class GapChannel : IRabbitMqChannel, IRabbitMqCopyPublisher
    {
        private volatile bool _open = true;

        public bool Open
        {
            get => _open;
            set => _open = value;
        }

        public bool IsOpen => _open;

        Task IRabbitMqCopyPublisher.PublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, RabbitMqPublishKind kind, CancellationToken cancellationToken)
            => BasicPublishAsync(exchange, routingKey, properties, body, cancellationToken).AsTask();

        public List<ulong> Acks { get; } = [];
        public List<(ulong DeliveryTag, bool Requeue)> Nacks { get; } = [];
        public List<Publish> Publishes { get; } = [];
        public Exception? ThrowOnAck { get; init; }
        public Exception? ThrowOnNack { get; init; }
        public Func<string, CancellationToken, ValueTask>? OnPublish { get; set; }

        public ValueTask BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken = default)
        {
            if (ThrowOnAck is not null)
                throw ThrowOnAck;

            lock (Acks)
                Acks.Add(deliveryTag);
            return ValueTask.CompletedTask;
        }

        public ValueTask BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
        {
            if (ThrowOnNack is not null)
                throw ThrowOnNack;

            lock (Nacks)
                Nacks.Add((deliveryTag, requeue));
            return ValueTask.CompletedTask;
        }

        public async ValueTask BasicPublishAsync(string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        {
            if (OnPublish is { } hook)
                await hook(routingKey, cancellationToken);

            lock (Publishes)
                Publishes.Add(new Publish(exchange, routingKey, properties, body));
        }

        public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task QueueBindAsync(string queue, string exchange, string routingKey, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task BasicQosAsync(ushort prefetchCount, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task<RabbitMqConsumer> BasicConsumeAsync(string queue, Func<RabbitMqDelivery, Task> handler, CancellationToken cancellationToken = default)
            => Task.FromResult(new RabbitMqConsumer("consumer-tag", new TaskCompletionSource<string>().Task));

        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task CloseAsync(CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public sealed record Publish(string Exchange, string RoutingKey, BasicProperties Properties, ReadOnlyMemory<byte> Body);
    }

    private sealed class GapLogger : ILogger
    {
        public ConcurrentQueue<GapLogEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue(new GapLogEntry(logLevel, formatter(state, exception), exception));
    }

    private sealed record GapLogEntry(LogLevel Level, string Message, Exception? Exception);
}
