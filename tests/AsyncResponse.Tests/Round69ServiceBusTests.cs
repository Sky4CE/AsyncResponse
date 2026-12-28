using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using System.Threading.Channels;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// The Azure Service Bus subscriber between a failed message and its next delivery, and against a
/// namespace that does not answer: the pause before a retry, the report of a lost early-ACKed job, and
/// the time one renew, one settlement and one publish may take.
/// </summary>
public sealed class Round69ServiceBusTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan RedeliveryDelay = new AzureServiceBusSubscriberOptions().RedeliveryDelay;

    // ---------------------------------------------------------------- the pause before a retry

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)] // without lock renewal the batch takes another path
    [InlineData(false, true)]
    public async Task AJobWhoseDependencyIsDownForASecond_IsTriedAgainAfterTheRedeliveryDelay_AndCompletes(bool worker, bool lockRenewal)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var recovers = start + TimeSpan.FromSeconds(1);
        var tries = new ConcurrentQueue<TimeSpan>();
        var queue = new ServiceBusQueue();
        queue.Send("job");
        using var subscriber = Subscriber(
            queue,
            clock,
            _ =>
            {
                tries.Enqueue(clock.GetUtcNow() - start);
                return clock.GetUtcNow() < recovers
                    ? Task.FromException(new InvalidOperationException("the flow store refused the connection"))
                    : Task.CompletedTask;
            },
            worker: worker,
            configure: options =>
            {
                if (!lockRenewal)
                    options.WorkerSubscriber.LockRenewalInterval = null;
            });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => !tries.IsEmpty && queue.Receives >= 2, "the job was never tried"); // it has failed and waits, or is tried again already
        if (queue.Steps.Length == 1)
            await clock.AdvanceToTimerAsync(start + RedeliveryDelay, "the job that has failed does not wait");
        await UntilAsync(
            () => queue.Steps.Any(step => step.StartsWith("complete", StringComparison.Ordinal) || step.StartsWith("dead-letter", StringComparison.Ordinal)),
            () => $"the job is neither done nor given up: [{string.Join(", ", queue.Steps)}]");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(["take job (1)", "abandon job", "take job (2)", "complete job", "close receiver 1"], queue.Steps);
        Assert.Equal([TimeSpan.Zero, RedeliveryDelay], tries);
    }

    [Fact]
    public async Task AFailedMessageThatWaits_IsLeftUnsettled_AndDoesNotHoldUpTheNextOne()
    {
        var clock = new VirtualTimeProvider();
        var queue = new ServiceBusQueue();
        queue.Send("failing", "healthy");
        using var subscriber = Subscriber(queue, clock, body => body == "failing" ? Failure() : Task.CompletedTask);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Steps.Contains("complete healthy"), "the healthy message is not handled");
        Assert.Equal(["take failing (1)", "take healthy (1)", "complete healthy"], queue.Steps);

        clock.Advance(RedeliveryDelay);
        await UntilAsync(() => queue.Steps.Contains("abandon failing"), "the failed message is never abandoned");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(60, 5)]  // an ordinary lock outlasts the delay
    [InlineData(4, 3)]   // one second is kept for the abandon itself
    [InlineData(0.5, 0)] // nothing left to wait with
    [InlineData(-30, 5)] // this host's clock runs ahead of Service Bus's: the pause must not get lost
    public async Task AFailedMessage_IsAbandonedBeforeItsLockEnds(double lockSeconds, double expectedWaitSeconds)
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var expectedWait = TimeSpan.FromSeconds(expectedWaitSeconds);
        var queue = new ServiceBusQueue { LockedUntil = () => start + TimeSpan.FromSeconds(lockSeconds) };
        queue.Send("job");
        var tries = 0;
        using var subscriber = Subscriber(queue, clock, _ => Interlocked.Increment(ref tries) == 1 ? Failure() : Task.CompletedTask);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Receives >= 2, "the job was never tried");
        if (expectedWait > TimeSpan.Zero)
        {
            Assert.DoesNotContain("abandon job", queue.Steps);
            await clock.AdvanceToTimerAsync(start + expectedWait, "the failed message waits for another time than expected");
        }

        await UntilAsync(() => queue.Steps.Contains("complete job"), "the job is not tried again");
        Assert.Equal(start + expectedWait, clock.GetUtcNow());
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AStop_AbandonsTheWaitingMessagesAtOnce_BeforeTheirReceiverCloses()
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var queue = new ServiceBusQueue();
        queue.Send("a", "b");
        using var subscriber = Subscriber(queue, clock, _ => Failure());

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Receives >= 3, "the messages were never tried");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        // One abandon each, so the stop spends no more delivery attempts than it ever did.
        var steps = queue.Steps;
        Assert.Equal(["take a (1)", "take b (1)"], steps[..2]);
        Assert.Equal(["abandon a", "abandon b"], steps[2..^1].Order(StringComparer.Ordinal));
        Assert.Equal("close receiver 1", steps[^1]);
        Assert.Equal(start, clock.GetUtcNow());

        // In between it waits for what may come straight back to that receiver, and leaves the close its share of ShutdownTimeout.
        Assert.Equal((steps.Length - 1, new AzureServiceBusAsyncResponseOptions().ShutdownTimeout / 2), queue.WaitedForReturns);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStop_WaitsForTheAbandonsAndTheClose_NoLongerThanOneShutdownTimeout(bool lockRenewal)
    {
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource();
        var logger = new CollectingLogger();
        var queue = new ServiceBusQueue { OnAbandon = _ => never.Task, OnClose = NoAnswer };
        queue.Send("a", "b");
        var shutdownTimeout = TimeSpan.Zero;
        using var subscriber = Subscriber(
            queue,
            clock,
            _ => Failure(),
            logger,
            configure: options =>
            {
                shutdownTimeout = options.ShutdownTimeout;
                options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMinutes(1); // due long after anything the stop waits for
                if (!lockRenewal)
                    options.WorkerSubscriber.LockRenewalInterval = null;
            });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Receives >= 3, "the subscriber waits for the abandon of a failed message instead of going on");
        clock.Advance(TimeSpan.FromSeconds(1)); // so that nothing from before the stop is due together with the stop's own timer
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await UntilAsync(() => queue.Steps.Contains("abandon a") && queue.Steps.Contains("abandon b"), "the stop does not abandon the waiting messages");
        await clock.AdvanceToTimerAsync(stopBegan + shutdownTimeout, "the stop waits for the abandons without a limit");
        await UntilAsync(() => stopping.IsCompleted, "the stop goes on waiting after one ShutdownTimeout");
        await stopping;

        Assert.Equal(["abandon a", "abandon b", "close receiver 1"], queue.Steps[2..].Order(StringComparer.Ordinal));
        Assert.Contains(logger.Messages, message => message.Contains("2 failed Azure Service Bus message(s)", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AReceiveFault_AbandonsTheWaitingMessages_BeforeTheirReceiverIsReplaced()
    {
        // An abandon goes through the receiver that took the message, so none may outlive it.
        var clock = new VirtualTimeProvider();
        var queue = new ServiceBusQueue { FailReceive = 2 };
        queue.Send("job");
        var tries = 0;
        using var subscriber = Subscriber(queue, clock, _ => Interlocked.Increment(ref tries) == 1 ? Failure() : Task.CompletedTask);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Steps.Contains("complete job"), "the job is not tried again");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(
            ["take job (1)", "abandon job", "close receiver 1", "take job (2)", "complete job", "close receiver 2"],
            queue.Steps);
    }

    [Fact]
    public async Task AnAbandonThatFailsAfterTheWait_IsLogged_AndTheSubscriberGoesOn()
    {
        var clock = new VirtualTimeProvider();
        var logger = new CollectingLogger();
        var lockLost = new ServiceBusException("the lock is gone", ServiceBusFailureReason.MessageLockLost);
        var queue = new ServiceBusQueue { OnAbandon = _ => Task.FromException(lockLost) };
        queue.Send("job");
        using var subscriber = Subscriber(queue, clock, body => body == "job" ? Failure() : Task.CompletedTask, logger);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Receives >= 2, "the job was never tried");
        clock.Advance(RedeliveryDelay);
        await logger.WaitForAsync("Failed to abandon Azure Service Bus message job");
        queue.Send("next");
        await UntilAsync(() => queue.Steps.Contains("complete next"), "the subscriber does not go on");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Contains(logger.Entries, entry => ReferenceEquals(entry.Exception, lockLost));
    }

    [Fact]
    public async Task OnceTooManyFailedMessagesWait_TheSubscriberReceivesNothingUntilOneIsDue()
    {
        // Every waiting message holds a lock and its body in memory, and an outage fails a whole backlog.
        const int limit = 250;
        var clock = new VirtualTimeProvider();
        var logger = new CollectingLogger();
        var failed = new ConcurrentDictionary<string, bool>();
        var queue = new ServiceBusQueue();
        queue.Send([.. Enumerable.Range(0, limit + 1).Select(i => $"job-{i}")]);
        using var subscriber = Subscriber(queue, clock, body => failed.TryAdd(body, true) ? Failure() : Task.CompletedTask, logger);

        await subscriber.StartAsync(CancellationToken.None);
        await logger.WaitForAsync("receives nothing until one of them is due");
        Assert.Equal(limit, queue.Taken);

        clock.Advance(RedeliveryDelay);
        await UntilAsync(() => queue.Taken > limit, "the subscriber does not receive again");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Single(logger.Messages, message => message.Contains("receives nothing until one of them is due", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(1, 1, 0)] // the failed message would keep the window's only place
    [InlineData(2, 1, 1)]
    [InlineData(2, 2, 1)]
    [InlineData(3, 2, 1)] // the client library gives places back two at a time here
    [InlineData(10, 8, 4)]
    [InlineData(100, 60, 34)]
    public async Task WithAPrefetchWindow_WaitingMessagesLeaveEnoughOfItForTheOthers(int prefetchCount, int failing, int expectedWaiting)
    {
        // The clock stands still, so no message that waits for its retry is given back. All the healthy
        // ones have to be handled all the same.
        var clock = new VirtualTimeProvider();
        string[] failed = [.. Enumerable.Range(0, failing).Select(i => $"failing-{i}")];
        string[] healthy = [.. Enumerable.Range(0, prefetchCount + 3).Select(i => $"healthy-{i}")];
        var queue = new ServiceBusQueue();
        queue.Send([.. failed, .. healthy]);
        using var subscriber = Subscriber(
            queue,
            clock,
            body => body.StartsWith("failing", StringComparison.Ordinal) ? Failure() : Task.CompletedTask,
            configure: options => options.WorkerSubscriber.PrefetchCount = prefetchCount);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(
            () => healthy.All(body => queue.Steps.Contains($"complete {body}")),
            () => $"nothing is received any more, with {healthy.Count(body => queue.Steps.Contains($"complete {body}"))} of {healthy.Length} healthy messages handled");

        Assert.Equal(expectedWaiting, failed.Count(body => !queue.Steps.Contains($"abandon {body}")));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task ARedeliveryDelayOfZero_AbandonsAtOnce()
    {
        var clock = new VirtualTimeProvider();
        var queue = new ServiceBusQueue();
        queue.Send("job");
        var tries = 0;
        using var subscriber = Subscriber(
            queue,
            clock,
            _ => Interlocked.Increment(ref tries) == 1 ? Failure() : Task.CompletedTask,
            configure: options => options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.Steps.Contains("complete job"), "the job is not tried again");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(["take job (1)", "abandon job", "take job (2)", "complete job", "close receiver 1"], queue.Steps);
    }

    [Theory]
    [InlineData(-1, false)]
    [InlineData(0, true)]
    [InlineData(299, true)]
    [InlineData(300, false)] // no Service Bus lock lasts longer than 5 minutes
    public void ARedeliveryDelayNoLockCanCover_FailsStartup(int seconds, bool valid)
    {
        void Validate() => AzureServiceBusMessageDispatcher.ValidateOptions(
            new AzureServiceBusAsyncResponseOptions(),
            new AzureServiceBusSubscriberOptions { RedeliveryDelay = TimeSpan.FromSeconds(seconds) },
            AzureServiceBusSubscriberRole.ResponseIngress);

        if (valid)
        {
            Validate();
            return;
        }

        var refusal = Assert.Throws<InvalidOperationException>(Validate);
        Assert.Contains("ResponseSubscriber.RedeliveryDelay", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("5 minutes", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TheRedeliveryDelay_IsFiveSecondsLikeOnTheOtherTransports()
        => Assert.Equal(TimeSpan.FromSeconds(5), RedeliveryDelay);

    [Fact]
    public async Task TheReceiver_SaysWhenAMessagesLockEnds()
    {
        var clock = new VirtualTimeProvider();
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(
            [
                ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "locked", lockedUntil: clock.GetUtcNow() + TimeSpan.FromSeconds(42)),
                ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "unknown")
            ]);

        var deliveries = await new AzureServiceBusReceiverAdapter(receiver.Object, "workers").ReceiveMessagesAsync(2, TimeSpan.FromSeconds(1));

        Assert.Equal(TimeSpan.FromSeconds(42), deliveries[0].LockLeft(clock));
        Assert.Null(deliveries[1].LockLeft(clock));
    }

    // ---------------------------------------------------------------- the report of a lost job

    [Fact]
    public async Task TheReportOfALostEarlyAckedJob_CarriesTheMessage()
    {
        // Two ways to lose one: its handler fails, or the stop ends before it was started.
        const string body = """{"Call":{"MethodName":"Ship"},"Order":"order-42"}""";
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reports = new ConcurrentQueue<AzureServiceBusBackgroundFailureContext>();
        var dispatcher = AzureServiceBusMessageDispatcher.Create(
            async (delivery, _) =>
            {
                if (delivery.MessageId == "failing")
                    throw new InvalidOperationException("boom");

                parked.TrySetResult();
                await release.Task;
            },
            new AzureServiceBusAsyncResponseOptions(),
            new AzureServiceBusSubscriberOptions
            {
                OnBackgroundFailure = context =>
                {
                    reports.Enqueue(context);
                    return ValueTask.CompletedTask;
                }
            }.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(1)),
            NullLogger.Instance,
            "workers",
            AzureServiceBusSubscriberRole.Worker);

        await dispatcher.HandleAsync(Job("failing"), CancellationToken.None);
        await dispatcher.HandleAsync(Job("running"), CancellationToken.None);
        await parked.Task.WaitAsync(HangGuard);
        await dispatcher.HandleAsync(Job("never-started"), CancellationToken.None);
        await dispatcher.DisposeAsync();
        release.TrySetResult(); // the worker, free again, reports what a busy machine left the drain no time for
        await UntilAsync(() => reports.Count == 2, () => $"{reports.Count} report(s)");

        Assert.Equal(["failing", "never-started"], reports.Select(report => report.MessageId));
        Assert.All(reports, report =>
        {
            Assert.Equal(body, report.Body);
            Assert.Equal("acme", report.ApplicationProperties["tenant"]);
        });

        static AzureServiceBusTransportDelivery Job(string messageId)
            => new(
                "workers",
                body,
                messageId,
                CorrelationId: null,
                SequenceNumber: 1,
                DeliveryCount: 1,
                new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase) { ["tenant"] = "acme" },
                () => ValueTask.CompletedTask,
                () => ValueTask.CompletedTask,
                (_, _) => ValueTask.CompletedTask,
                _ => ValueTask.CompletedTask);
    }

    // ---------------------------------------------------------------- a namespace that does not answer

    [Theory]
    [InlineData(ServiceBusFailureReason.ServiceTimeout, 1)] // the SDK has waited its own four tries out
    [InlineData(ServiceBusFailureReason.ServiceBusy, 3)]
    [InlineData(ServiceBusFailureReason.ServiceCommunicationProblem, 3)]
    public async Task APublishTheNamespaceDidNotAnswer_IsNotRepeatedOnTopOfTheSdksOwnTries(ServiceBusFailureReason reason, int expectedSends)
    {
        var sends = 0;
        var sender = new Mock<IAzureServiceBusSender>();
        sender
            .Setup(s => s.SendMessageAsync(It.IsAny<AzureServiceBusOutboundMessage>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                Interlocked.Increment(ref sends);
                return Task.FromException(new ServiceBusException("the send failed", reason));
            });
        var client = new Mock<IAzureServiceBusClient>();
        client.Setup(c => c.CreateSender(It.IsAny<string>())).Returns(sender.Object);
        var options = new AzureServiceBusAsyncResponseOptions
        {
            PublishRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            PublishRetryMaxDelay = TimeSpan.FromMilliseconds(1)
        };
        await using var transport = new AzureServiceBusWorkerTransport(Options.Create(options), client.Object);

        var failure = await Assert.ThrowsAsync<ServiceBusException>(() => transport.PublishAsync(Job()));

        Assert.Equal(reason, failure.Reason);
        Assert.Equal(expectedSends, sends);
    }

    [Fact]
    public async Task ASendTheNamespaceNeverAnswers_IsGivenUpAfterAMinute_AndSaysTheMessageMayHaveArrived()
    {
        // At the SDK's defaults one send holds its caller for four tries of 60 s, and a flow start
        // repeats a failed publish four times.
        var clock = new VirtualTimeProvider();
        var sdk = new SilentNamespace();
        await using var transport = new AzureServiceBusWorkerTransport(
            Options.Create(new AzureServiceBusAsyncResponseOptions { WorkerQueue = "workers" }),
            new AzureServiceBusClientAdapter(sdk.Client, ownsClient: true) { Clock = clock });

        var publishing = transport.PublishAsync(Job());
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + TimeSpan.FromMinutes(1), "the send waits as long as the SDK does");
        var failure = await Assert.ThrowsAsync<TimeoutException>(() => publishing.EndsAsync());

        Assert.Contains("'workers'", failure.Message, StringComparison.Ordinal);
        Assert.Contains("may have been accepted", failure.Message, StringComparison.Ordinal);
        Assert.Equal(1, sdk.Sends); // a second round would only wait again
    }

    [Fact]
    public async Task ASendThroughTheApplicationsOwnClient_KeepsThatClientsRetryOptions()
    {
        var clock = new VirtualTimeProvider();
        var sdk = new SilentNamespace();
        await using var transport = new AzureServiceBusWorkerTransport(
            Options.Create(new AzureServiceBusAsyncResponseOptions { WorkerQueue = "workers" }),
            new AzureServiceBusClientAdapter(sdk.Client, ownsClient: false) { Clock = clock });

        var publishing = transport.PublishAsync(Job());
        await UntilAsync(() => sdk.Sends == 1, "nothing is sent");
        clock.Advance(TimeSpan.FromHours(1));
        sdk.Answer();
        await publishing.WaitAsync(HangGuard);

        Assert.Equal(0, clock.ArmSequence); // no limit was ever set
    }

    [Theory]
    [InlineData(10)] // the default interval
    [InlineData(40)] // a second attempt must fit into what is left of the lock, not only into the interval
    public async Task ARenewTheNamespaceNeverAnswers_IsGivenUp_AndTriedAgainWhileTheLockLasts(int renewalSeconds)
    {
        var clock = new VirtualTimeProvider();
        var firstRenewal = clock.GetUtcNow() + TimeSpan.FromSeconds(renewalSeconds);
        var lockedUntil = clock.GetUtcNow() + TimeSpan.FromSeconds(60);
        var lastChance = lockedUntil - TimeSpan.FromSeconds(1);
        var never = new TaskCompletionSource();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renews = 0;
        var queue = new ServiceBusQueue
        {
            LockedUntil = () => lockedUntil,
            OnRenew = () => Interlocked.Increment(ref renews) == 1 ? never.Task : Task.CompletedTask // the SDK ignores the token while a try runs
        };
        queue.Send("job");
        using var subscriber = Subscriber(
            queue,
            clock,
            async _ =>
            {
                parked.TrySetResult();
                await release.Task;
            },
            configure: options => options.WorkerSubscriber.LockRenewalInterval = TimeSpan.FromSeconds(renewalSeconds));

        await subscriber.StartAsync(CancellationToken.None);
        await parked.Task.WaitAsync(HangGuard);
        await clock.AdvanceToTimerAsync(firstRenewal, "no renew is planned");
        await UntilAsync(() => Volatile.Read(ref renews) == 1, "the lock is not renewed");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "nothing gives the hanging renew up before the lock of 60 s ends");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow(), lastChance, "no second attempt is planned before the lock ends");
        await UntilAsync(() => Volatile.Read(ref renews) == 2, "the second attempt never reached the namespace");

        release.TrySetResult();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task ACompleteThatHangsAtTheStop_DoesNotKeepTheQueuedJobsFromBeingReported()
    {
        // Early ACK: the queued jobs are completed at the broker, so this report is all that is left of them.
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hanging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reported = new ConcurrentQueue<string>();
        var shutdownTimeout = TimeSpan.Zero;
        var queue = new ServiceBusQueue
        {
            OnComplete = body =>
            {
                if (body != "hanging")
                    return Task.CompletedTask;

                hanging.TrySetResult();
                return never.Task;
            }
        };
        queue.Send("running", "queued", "hanging");
        using var subscriber = Subscriber(
            queue,
            clock,
            async _ =>
            {
                parked.TrySetResult();
                await release.Task;
            },
            configure: options =>
            {
                shutdownTimeout = options.ShutdownTimeout;
                options.WorkerSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(1));
                options.WorkerSubscriber.OnBackgroundFailure = context =>
                {
                    reported.Enqueue(context.MessageId);
                    return ValueTask.CompletedTask;
                };
            });

        await subscriber.StartAsync(CancellationToken.None);
        await parked.Task.WaitAsync(HangGuard);
        await hanging.Task.WaitAsync(HangGuard);
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(stopBegan + shutdownTimeout, "the stop waits for the Complete without a limit, and reports nothing");
        await stopping.WaitAsync(HangGuard);

        // The worker, free again, reports whatever a busy machine left the stop no time for.
        release.TrySetResult();
        await UntilAsync(() => reported.Count == 2, () => $"reported: [{string.Join(", ", reported)}]");
        Assert.Equal(["hanging", "queued"], reported.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task BuryingAnUnreadableMessage_DoesNotHoldTheStop()
    {
        // The receive itself settles a message whose body it cannot read, ahead of the rest of the batch.
        var unreadable = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "unreadable");
        unreadable.GetRawAmqpMessage().Body = Azure.Core.Amqp.AmqpMessageBody.FromValue("an AMQP Value body");
        var burying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiver = new Mock<ServiceBusReceiver>();
        receiver
            .Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([unreadable, ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "readable")]);
        receiver
            .Setup(r => r.DeadLetterMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                burying.TrySetResult();
                return new TaskCompletionSource().Task;
            });
        using var stop = new CancellationTokenSource();

        var receiving = new AzureServiceBusReceiverAdapter(receiver.Object, "workers").ReceiveMessagesAsync(2, TimeSpan.FromSeconds(1), stop.Token);
        await burying.Task.WaitAsync(HangGuard);
        Assert.False(receiving.IsCompleted); // a running subscriber waits for it
        await stop.CancelAsync();

        Assert.Equal("readable", Assert.Single(await receiving.WaitAsync(HangGuard)).MessageId);
    }

    [Theory]
    [InlineData(true, 2)]  // startup counts two: the settlement with the hand-back and the renewal join, then the close
    [InlineData(false, 1)] // without lock renewal it counts one for all of them
    public async Task ASettlementThatHangsAtTheStop_StaysWithinTheStopBudgetStartupChecked(bool lockRenewal, int expectedShutdownTimeouts)
    {
        // Every step of the stop hangs: the Complete, handing the rest of the batch back, and the close.
        var clock = new VirtualTimeProvider();
        var never = new TaskCompletionSource();
        var settling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger();
        var queue = new ServiceBusQueue
        {
            CorrelationId = "one-wait",
            OnComplete = _ =>
            {
                settling.TrySetResult();
                return never.Task;
            },
            OnAbandon = _ => never.Task,
            OnClose = NoAnswer
        };
        queue.Send("handled", "unstarted");
        var shutdownTimeout = TimeSpan.Zero;
        using var subscriber = Subscriber(
            queue,
            clock,
            _ => Task.CompletedTask,
            logger,
            worker: false, // the response subscriber takes both messages in one receive, and handles them in their order
            configure: options =>
            {
                shutdownTimeout = options.ShutdownTimeout;
                options.ResponseSubscriber.LockRenewalInterval = lockRenewal ? TimeSpan.FromMinutes(2) : null; // the first beat is due long after the stop
            });

        await subscriber.StartAsync(CancellationToken.None);
        await settling.Task.WaitAsync(HangGuard);
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        for (var spent = 1; spent <= expectedShutdownTimeouts; spent++)
        {
            await clock.AdvanceToTimerAsync(
                stopBegan + spent * shutdownTimeout,
                $"the stop waits without a limit in its ShutdownTimeout number {spent}",
                timers: 2); // first the settlement and the hand-back beside it, then the close and its call
        }

        await UntilAsync(() => stopping.IsCompleted, $"the stop goes on waiting after {expectedShutdownTimeouts} ShutdownTimeout(s)");
        await stopping;

        Assert.Contains("abandon unstarted", queue.Steps);
        Assert.Contains(logger.Entries, entry =>
            entry.Exception is TimeoutException && entry.Message.Contains("Failed to complete Azure Service Bus message handled", StringComparison.Ordinal));
    }

    [Fact]
    public async Task WhileTheSubscriberRuns_ASettlementIsWaitedForHoweverLongItTakes()
    {
        // The limit belongs to the stop: a slow Complete on a healthy host keeps its lock and lands.
        var clock = new VirtualTimeProvider();
        var settling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var settled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = new CollectingLogger();
        var renews = 0;
        var queue = new ServiceBusQueue
        {
            OnComplete = async _ =>
            {
                settling.TrySetResult();
                await settled.Task;
            },
            OnRenew = () =>
            {
                Interlocked.Increment(ref renews);
                return Task.CompletedTask;
            }
        };
        queue.Send("job");
        using var subscriber = Subscriber(queue, clock, _ => Task.CompletedTask, logger);

        await subscriber.StartAsync(CancellationToken.None);
        await settling.Task.WaitAsync(HangGuard);
        var interval = new AzureServiceBusSubscriberOptions().LockRenewalInterval!.Value;
        for (var beat = 1; beat <= 6; beat++) // a minute's worth
        {
            await clock.AdvanceToTimerAsync(clock.GetUtcNow() + interval, "the lock is not renewed any more");
            await UntilAsync(() => Volatile.Read(ref renews) == beat, "the lock is not renewed");
        }

        Assert.Equal(1, queue.Receives);
        settled.TrySetResult();
        await UntilAsync(() => queue.Receives >= 2, "the subscriber does not go on");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to complete", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- helpers

    private static Task Failure() => Task.FromException(new InvalidOperationException("handler failed"));

    private static WorkerJobEnvelope Job()
        => new() { Call = new ReflectionCallDto { ServiceInterfaceFullName = "Service", MethodName = "Method", Params = [] } };

    private static BackgroundService Subscriber(
        ServiceBusQueue queue,
        TimeProvider clock,
        Func<string, Task> handler,
        CollectingLogger? logger = null,
        bool worker = true,
        Action<AzureServiceBusAsyncResponseOptions>? configure = null)
    {
        var options = new AzureServiceBusAsyncResponseOptions
        {
            WorkerQueue = "workers",
            ResponseQueue = "responses",
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };
        configure?.Invoke(options);
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns<string>(handler);
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns<string, string?>((body, _) => handler(body));
        logger ??= new CollectingLogger();
        return worker
            ? new AzureServiceBusWorkerSubscriber(Options.Create(options), queue, ingress.Object, logger.For<AzureServiceBusWorkerSubscriber>()) { Clock = clock, LastReceiveLimit = TimeSpan.Zero }
            : new AzureServiceBusResponseIngressSubscriber(Options.Create(options), queue, ingress.Object, logger.For<AzureServiceBusResponseIngressSubscriber>()) { Clock = clock, LastReceiveLimit = TimeSpan.Zero };
    }

    /// <summary>A call the namespace never answers: only its token ends it.</summary>
    private static Task NoAnswer(CancellationToken cancellationToken) => Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);

    /// <summary>The SDK's own client, of a namespace that takes a send and never answers it.</summary>
    private sealed class SilentNamespace
    {
        private readonly TaskCompletionSource _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _sends;

        public SilentNamespace()
        {
            var sender = new Mock<ServiceBusSender>();
            sender.Setup(s => s.EntityPath).Returns("workers");
            sender
                .Setup(s => s.SendMessageAsync(It.IsAny<ServiceBusMessage>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    Interlocked.Increment(ref _sends);
                    return _answer.Task;
                });
            var client = new Mock<ServiceBusClient>();
            client.Setup(c => c.CreateSender("workers")).Returns(sender.Object);
            Client = client.Object;
        }

        public ServiceBusClient Client { get; }

        public int Sends => Volatile.Read(ref _sends);

        public void Answer() => _answer.TrySetResult();
    }

    /// <summary>
    /// A queue under Service Bus's own rules: an abandoned message is available again at once with its
    /// DeliveryCount raised, and a receiver settles nothing once it is closed. Every step is recorded in
    /// the order it was asked for. A receive waits for a message; the client keeps no messages back.
    /// </summary>
    private sealed class ServiceBusQueue : IAzureServiceBusClient
    {
        private readonly Channel<(string Body, int DeliveryCount)> _available = Channel.CreateUnbounded<(string, int)>();
        private readonly ConcurrentQueue<string> _steps = new();
        private int _receives;
        private int _receivers;
        private int _taken;

        public string[] Steps => [.. _steps];

        public int Receives => Volatile.Read(ref _receives);

        public int Taken => Volatile.Read(ref _taken);

        /// <summary>After how many steps the subscriber has waited for what it had given back, and for how long at most.</summary>
        public (int After, TimeSpan Limit)? WaitedForReturns { get; private set; }

        /// <summary>When a message's lock ends; not told by default.</summary>
        public Func<DateTimeOffset>? LockedUntil { get; init; }

        /// <summary>The correlation id of every message, if they are to have one.</summary>
        public string? CorrelationId { get; init; }

        public Func<string, Task> OnComplete { get; init; } = _ => Task.CompletedTask;

        public Func<string, Task> OnAbandon { get; init; } = _ => Task.CompletedTask;

        public Func<Task> OnRenew { get; init; } = () => Task.CompletedTask;

        public Func<CancellationToken, Task> OnClose { get; init; } = _ => Task.CompletedTask;

        /// <summary>The receive with this number fails, as one does that outlived the SDK's own retries.</summary>
        public int FailReceive { get; init; }

        public void Send(params string[] bodies)
        {
            foreach (var body in bodies)
                _available.Writer.TryWrite((body, 1));
        }

        public IAzureServiceBusSender CreateSender(string queue) => throw new NotSupportedException();

        public IAzureServiceBusReceiver CreateReceiver(string queue, AzureServiceBusSubscriberOptions subscriberOptions)
            => new Receiver(this, Interlocked.Increment(ref _receivers), subscriberOptions.PrefetchCount);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class Receiver(ServiceBusQueue queue, int number, int prefetchCount) : IAzureServiceBusReceiver
        {
            /// <summary>The free places of the prefetch window; not used without one.</summary>
            private readonly SemaphoreSlim _window = new(prefetchCount);
            private int _settledSinceTold;
            private volatile bool _closed;

            public async Task<IReadOnlyList<AzureServiceBusTransportDelivery>> ReceiveMessagesAsync(
                int maxMessages,
                TimeSpan maxWaitTime,
                CancellationToken cancellationToken = default)
            {
                if (Interlocked.Increment(ref queue._receives) == queue.FailReceive)
                    throw new ServiceBusException("the link was lost", ServiceBusFailureReason.ServiceCommunicationProblem);

                if (prefetchCount > 0)
                {
                    maxMessages = 1; // as the worker asks for them
                    await _window.WaitAsync(cancellationToken);
                }

                await queue._available.Reader.WaitToReadAsync(cancellationToken);
                var batch = new List<AzureServiceBusTransportDelivery>();
                while (batch.Count < maxMessages && queue._available.Reader.TryRead(out var message))
                {
                    Interlocked.Increment(ref queue._taken);
                    queue._steps.Enqueue($"take {message.Body} ({message.DeliveryCount})");
                    batch.Add(Delivery(message.Body, message.DeliveryCount));
                }

                return batch;
            }

            public Task WaitForReturnsAsync(TimeSpan limit)
            {
                queue.WaitedForReturns = (queue._steps.Count, limit);
                return Task.CompletedTask;
            }

            public async Task CloseAsync(CancellationToken cancellationToken = default)
            {
                queue._steps.Enqueue($"close receiver {number}");
                _closed = true;
                await queue.OnClose(cancellationToken);
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;

            private AzureServiceBusTransportDelivery Delivery(string body, int deliveryCount)
                => new(
                    "workers",
                    body,
                    MessageId: body,
                    queue.CorrelationId,
                    SequenceNumber: 1,
                    deliveryCount,
                    new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase),
                    () => Settle($"complete {body}", queue.OnComplete(body)),
                    () => Settle($"abandon {body}", queue.OnAbandon(body), () => queue._available.Writer.TryWrite((body, deliveryCount + 1))),
                    (_, _) => Settle($"dead-letter {body}", Task.CompletedTask),
                    _ => new ValueTask(queue.OnRenew()),
                    queue.LockedUntil);

            private async ValueTask Settle(string step, Task answer, Action? effect = null)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                queue._steps.Enqueue(step);
                await answer;
                effect?.Invoke();
                if (prefetchCount > 0)
                    GivePlaceBack();
            }

            /// <summary>
            /// The rule of the AMQP library (Microsoft.Azure.Amqp 2.7, <c>AmqpLink.OnDeliverySettled</c>):
            /// a place is free again once its message is settled, but Service Bus is told so only after
            /// two thirds of the window, at most 100 messages, have been settled.
            /// </summary>
            private void GivePlaceBack()
            {
                lock (_window)
                {
                    if (++_settledSinceTold < Math.Min(100, prefetchCount * 2 / 3))
                        return;

                    _window.Release(_settledSinceTold);
                    _settledSinceTold = 0;
                }
            }
        }
    }
}
