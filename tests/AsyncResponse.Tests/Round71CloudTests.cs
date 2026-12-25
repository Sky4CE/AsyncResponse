using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;
using Cloud = AsyncResponse.Tests.Round70CloudDeliveryTests.Cloud;
using CloudBroker = AsyncResponse.Tests.Round70CloudDeliveryTests.CloudBroker;

namespace AsyncResponse.Tests;

/// <summary>
/// The SQS and Azure Service Bus subscribers at the edges of a delivery: a finished job is settled in spite of a short outage,
/// a stop gives back what the receive under way brings, one receive fills the free places, and the log and the instruments
/// say what an operator has to know of a queue.
/// </summary>
public sealed class Round71CloudTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    // ---------------------------------------------------------------- a settlement that does not get through at once

    [Theory]
    [InlineData(Cloud.Sqs, false)]
    [InlineData(Cloud.Sqs, true)]
    [InlineData(Cloud.ServiceBus, false)]
    [InlineData(Cloud.ServiceBus, true)]
    public async Task AFinishedJob_IsSettled_InSpiteOfAShortOutage(Cloud cloud, bool earlyAck)
    {
        var runs = 0;
        var tries = 0;
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnDone = _ => Interlocked.Increment(ref tries) <= 3 ? Task.FromException(Away(cloud)) : Task.CompletedTask
        };
        broker.Send("job");
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ =>
            {
                Interlocked.Increment(ref runs);
                return Task.CompletedTask;
            },
            logger: logger,
            earlyAck: earlyAck);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.IsSettled("job") || logger.Messages.Any(GivesUp), () => $"the settlement does not end: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.True(broker.IsSettled("job"), $"the job is done, and its message comes again after {tries} tries to settle it: {string.Join(" | ", logger.Messages.Where(GivesUp))}");
        Assert.Equal(4, tries);
        Assert.Equal(1, runs);
        Assert.DoesNotContain(logger.Messages, GivesUp);
    }

    [Fact]
    public async Task ServiceBus_AGivenUpJob_IsBuried_InSpiteOfAShortOutage()
    {
        // Left where it is, it would be run once more than MaxDeliveryAttempts says.
        var tries = 0;
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnDone = _ => Interlocked.Increment(ref tries) <= 3 ? Task.FromException(Away(Cloud.ServiceBus)) : Task.CompletedTask
        };
        broker.Send("job");
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            _ => Task.FromException(new InvalidOperationException("handler failed")),
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.MaxDeliveryAttempts = 1);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.IsSettled("job") || logger.Messages.Any(GivesUp), () => $"the settlement does not end: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.True(broker.IsSettled("job"), $"it was given up after {tries} tries: {broker}");
        Assert.Equal(4, broker.Count("dead"));
    }

    [Theory]
    [InlineData(Cloud.Sqs, null, 20, 30)]       // nobody knows the queue's own visibility, so what SQS gives a new queue
    [InlineData(Cloud.Sqs, 60, 20, 40)]         // what the handler has left of it
    [InlineData(Cloud.ServiceBus, 60, 20, 40)]
    [InlineData(Cloud.ServiceBus, null, 20, 30)]
    public async Task ASettlementThatGoesOnFailing_IsRepeatedForAsLongAsTheMessageIsHeld(Cloud cloud, int? holdSeconds, int handlerSeconds, int expectedSeconds)
    {
        var clock = new VirtualTimeProvider();
        TimeSpan? hold = holdSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
        var logger = new CollectingLogger();
        DateTimeOffset? firstTry = null;
        var broker = new CloudBroker
        {
            Clock = clock,
            LockDuration = hold,
            OnDone = _ =>
            {
                firstTry ??= clock.GetUtcNow();
                return Task.FromException(Away(cloud));
            }
        };
        broker.Send("job");
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ => Task.Delay(TimeSpan.FromSeconds(handlerSeconds), clock),
            clock: clock,
            logger: logger,
            sqs: options =>
            {
                options.WorkerSubscriber.VisibilityRenewalInterval = null;
                options.WorkerSubscriber.VisibilityTimeout = hold;
            },
            serviceBus: options => options.WorkerSubscriber.LockRenewalInterval = null);

        await subscriber.StartAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + TimeSpan.FromSeconds(handlerSeconds), "the job does not run");
        await PassPausesAsync(clock, () => logger.Messages.Any(GivesUp), "the settlement is repeated for ever");
        var gaveUp = clock.GetUtcNow();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.InRange((gaveUp - firstTry!.Value).TotalSeconds, expectedSeconds - 1.1, expectedSeconds);
        Assert.Single(logger.Messages, message => message.Contains("has been failing for", StringComparison.Ordinal));
        Assert.Single(logger.Messages, GivesUp);
    }

    [Theory]
    [InlineData(Cloud.Sqs, false, 0)]
    [InlineData(Cloud.Sqs, true, 0)]
    [InlineData(Cloud.ServiceBus, false, 0)]
    [InlineData(Cloud.ServiceBus, true, 0)]
    [InlineData(Cloud.Sqs, false, 20)] // it has gone on for longer than the stop lasts, and still has all of the stop's time
    [InlineData(Cloud.Sqs, true, 20)]
    [InlineData(Cloud.ServiceBus, false, 20)]
    [InlineData(Cloud.ServiceBus, true, 20)]
    public async Task AStop_LimitsASettlementThatGoesOnFailing_AndGivesItItsTime(Cloud cloud, bool earlyAck, int failingForSeconds)
    {
        var clock = new VirtualTimeProvider();
        var tries = 0;
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            Clock = clock,
            OnDone = _ =>
            {
                Interlocked.Increment(ref tries);
                return Task.FromException(Away(cloud));
            }
        };
        broker.Send("job");
        using var subscriber = Subscriber(cloud, broker, _ => Task.CompletedTask, clock: clock, logger: logger, earlyAck: earlyAck);

        await subscriber.StartAsync(CancellationToken.None);
        await PassPausesAsync(clock, () => Volatile.Read(ref tries) >= 2 || logger.Messages.Any(GivesUp), "the settlement is not repeated");
        var enough = clock.GetUtcNow() + TimeSpan.FromSeconds(failingForSeconds);
        await PassPausesAsync(clock, () => clock.GetUtcNow() >= enough || logger.Messages.Any(GivesUp), "the settlement is not repeated");
        Assert.DoesNotContain(logger.Messages, GivesUp);
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await PassPausesAsync(clock, () => stopping.IsCompleted, "the stop waits for a settlement for ever");
        await stopping;

        // The last try comes within a pause, a second at most, of the end of that time.
        Assert.InRange((clock.GetUtcNow() - stopBegan).TotalSeconds, 4, new SqsAsyncResponseOptions().ShutdownTimeout.TotalSeconds);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task UnderEarlyAck_AMessageWhoseHoldHasEnded_IsNotStarted(Cloud cloud)
    {
        // The first one's settlement has used up the time for which the broker keeps the others back as well. Whoever gets
        // them now would run them beside this process.
        var clock = new VirtualTimeProvider();
        var handled = new ConcurrentQueue<string>();
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            Clock = clock,
            LockDuration = TimeSpan.FromSeconds(30),
            OnDone = _ => Task.FromException(Away(cloud))
        };
        broker.Send("a", "b", "c");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body =>
            {
                handled.Enqueue(body);
                return Task.CompletedTask;
            },
            clock: clock,
            logger: logger,
            earlyAck: true,
            sqs: options => (options.WorkerSubscriber.VisibilityTimeout, options.WorkerSubscriber.VisibilityRenewalInterval) = (null, null));

        await subscriber.StartAsync(CancellationToken.None);
        await PassPausesAsync(clock, () => broker.Receives >= 2, $"nothing more is received: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(["take a", "take b", "take c"], broker.Steps.Take(3));
        Assert.Equal(["a"], handled);
        Assert.False(broker.Has("back b") || broker.Has("back c"), $"somebody else may have them by now: {broker}");
    }

    // ---------------------------------------------------------------- a stop while a receive is under way

    [Theory]
    [InlineData(Cloud.Sqs, "worker")]
    [InlineData(Cloud.Sqs, "response")]
    [InlineData(Cloud.Sqs, "early ack")]
    [InlineData(Cloud.ServiceBus, "worker")]
    [InlineData(Cloud.ServiceBus, "response")]
    [InlineData(Cloud.ServiceBus, "early ack")]
    public async Task AStop_GivesBackWhatTheReceiveUnderWayBrings(Cloud cloud, string subscriberKind)
    {
        // The broker has handed the message out, and the answer is on its way. The clock stands still, so the time that
        // the stop has for it does not run out here.
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var handled = new ConcurrentQueue<string>();
        var broker = new CloudBroker { Clock = clock, AnswerArrives = () => answer.Task };
        broker.Send("a");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body =>
            {
                handled.Enqueue(body);
                return Task.CompletedTask;
            },
            worker: subscriberKind != "response",
            clock: clock,
            earlyAck: subscriberKind == "early ack",
            waitsForLastReceive: true);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("take a"), "nothing is received");
        var stopping = subscriber.StopAsync(CancellationToken.None);
        answer.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.True(broker.Has("back a"), $"the message was handed out, and nobody has it until its hold ends: {broker}");
        Assert.Empty(handled);
        Assert.False(broker.Has("done a"), broker.ToString());
    }

    [Fact]
    public async Task Sqs_AStop_LeavesNoPollBehind_ThatTakesTheNextMessage()
    {
        // SQS does not notice that the caller of a long poll has gone. What it gives to such a poll nobody sees until its
        // visibility timeout is over.
        var clock = new VirtualTimeProvider();
        var queue = new LongPolls(clock);
        queue.Send("first");
        using var subscriber = Subscriber(queue, clock);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => queue.IsDeleted("first") && queue.OpenPolls == 1, "it does not go on polling");
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await PassPausesAsync(clock, () => stopping.IsCompleted, "the stop does not end");
        await stopping;

        // The next replica is about to ask for it.
        queue.Send("second");
        Assert.True(queue.IsAvailable("second"), "the poll of the subscriber that has stopped has taken it");
    }

    [Theory]
    [InlineData(20)]
    [InlineData(5)]
    public async Task Sqs_APollIsShortWhereMessagesCome_AndLongWhereNoneDo(int receiveWaitSeconds)
    {
        // A stop can wait for the end of a short one. Where nothing comes long ones save requests, and there is no message to lose.
        var clock = new VirtualTimeProvider();
        var queue = new LongPolls(clock);
        using var subscriber = Subscriber(queue, clock, options => options.ReceiveWaitTime = TimeSpan.FromSeconds(receiveWaitSeconds));
        var began = clock.GetUtcNow();
        double WaitAfter(double minutes) => queue.Polls.First(poll => poll.At >= began + TimeSpan.FromMinutes(minutes)).Wait.TotalSeconds;

        await subscriber.StartAsync(CancellationToken.None);
        await PassPollsAsync(clock, queue, began + TimeSpan.FromMinutes(12));
        Assert.Equal(
            new double[] { 1, 1, 2, 5, 10, 20 }.Select(seconds => Math.Min(seconds, receiveWaitSeconds)),
            new[] { 0, 0.75, 1, 2.5, 5, 10 }.Select(WaitAfter));
        Assert.InRange(queue.Polls.Count, 1, 220); // with a second each there would be 720

        queue.Send("job");
        await UntilAsync(() => queue.IsDeleted("job") && queue.OpenPolls == 1, "it does not go on polling");
        Assert.Equal(1, queue.Polls.Last().Wait.TotalSeconds);
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await PassPausesAsync(clock, () => stopping.IsCompleted, "the stop does not end");
        await stopping;
    }

    [Theory]
    [InlineData(0, 0, 1, 0)]
    [InlineData(600, 0, 1, 1)]   // too long to be waited for: an answer that is on its way has a second
    [InlineData(600, 17, 1, 1)]
    [InlineData(600, 19, 1, 0)]
    [InlineData(600, 18.5, 1.5, 0)]
    public async Task Sqs_AStop_WaitsForTheEndOfAPoll_WhereItHasTheTime(int quietSeconds, double pollIsOpenFor, double expectedSeconds, int leftBehind)
    {
        var clock = new VirtualTimeProvider();
        var queue = new LongPolls(clock);
        using var subscriber = Subscriber(queue, clock);

        await subscriber.StartAsync(CancellationToken.None);
        await PassPollsAsync(clock, queue, clock.GetUtcNow() + TimeSpan.FromSeconds(quietSeconds));
        await UntilAsync(() => queue.OpenPolls == 1, "it does not go on polling");
        clock.Advance(TimeSpan.FromSeconds(pollIsOpenFor));
        var stopBegan = clock.GetUtcNow();
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(stopBegan + TimeSpan.FromSeconds(expectedSeconds), "the poll has no end");
        await stopping.WaitAsync(HangGuard);
        Assert.Equal(leftBehind, queue.OpenPolls);
    }

    private static SqsWorkerSubscriber Subscriber(LongPolls queue, TimeProvider clock, Action<SqsAsyncResponseOptions>? configure = null)
    {
        var options = new SqsAsyncResponseOptions { WorkerQueue = "workers" };
        configure?.Invoke(options);
        return new SqsWorkerSubscriber(Options.Create(options), queue, Mock.Of<IAsyncResponseIngress>(), NullLogger<SqsWorkerSubscriber>.Instance) { Clock = clock };
    }

    /// <summary>Lets one poll after the other come to its end, until it is as late as that.</summary>
    private static Task PassPollsAsync(VirtualTimeProvider clock, LongPolls queue, DateTimeOffset until)
        => UntilAsync(
            () =>
            {
                while (clock.GetUtcNow() < until && queue.OpenPolls == 1 && clock.NextTimerDueAt is { } due)
                    clock.AdvanceTo(due);
                return clock.GetUtcNow() >= until;
            },
            "it does not go on polling");

    /// <summary>
    /// SQS as far as long polls go, by a virtual clock. A poll stays open for as long as was asked for, also when its caller
    /// has gone, and the next message goes to the one that has been open for longest.
    /// </summary>
    private sealed class LongPolls(VirtualTimeProvider clock) : ISqsClient
    {
        private readonly object _gate = new();
        private readonly List<string> _available = [];
        private readonly List<string> _deleted = [];
        private readonly List<TaskCompletionSource<string?>> _open = [];

        /// <summary>When each poll began, and how long it was to wait for a message.</summary>
        public ConcurrentQueue<(DateTimeOffset At, TimeSpan Wait)> Polls { get; } = new();

        public int OpenPolls
        {
            get
            {
                lock (_gate)
                    return _open.Count;
            }
        }

        public bool IsAvailable(string body)
        {
            lock (_gate)
                return _available.Contains(body);
        }

        public bool IsDeleted(string body)
        {
            lock (_gate)
                return _deleted.Contains(body);
        }

        public void Send(string body)
        {
            lock (_gate)
            {
                if (_open is not [var poll, ..])
                {
                    _available.Add(body);
                    return;
                }

                _open.Remove(poll);
                poll.SetResult(body);
            }
        }

        public async Task<IReadOnlyList<SqsTransportDelivery>> ReceiveMessagesAsync(SqsReceiveRequest request, CancellationToken cancellationToken = default)
        {
            var answer = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_gate)
            {
                Polls.Enqueue((clock.GetUtcNow(), request.WaitTime));
                if (_available is [var next, ..])
                {
                    _available.Remove(next);
                    answer.SetResult(next);
                }
                else
                {
                    _open.Add(answer);
                    _ = EndAsync(answer, Task.Delay(request.WaitTime, clock, CancellationToken.None));
                }
            }

            return await answer.Task.WaitAsync(cancellationToken) is { } body
                ?
                [
                    new SqsTransportDelivery(
                        request.QueueUrl,
                        body,
                        MessageId: body,
                        ReceiptHandle: body,
                        ReceiveCount: 1,
                        new Dictionary<string, string>(),
                        DeleteAsync: () =>
                        {
                            lock (_gate)
                                _deleted.Add(body);
                            return ValueTask.CompletedTask;
                        },
                        ChangeVisibilityAsync: (_, _) =>
                        {
                            lock (_gate)
                                _available.Add(body);
                            return ValueTask.CompletedTask;
                        })
                ]
                : [];
        }

        private async Task EndAsync(TaskCompletionSource<string?> poll, Task ends)
        {
            await ends;
            lock (_gate)
            {
                if (_open.Remove(poll))
                    poll.SetResult(null);
            }
        }

        public Task<string> GetQueueUrlAsync(string queueName, CancellationToken cancellationToken = default) => Task.FromResult(queueName);

        public Task<string?> GetRedrivePolicyAsync(string queueUrl, CancellationToken cancellationToken = default) => Task.FromResult<string?>("""{"maxReceiveCount":5}""");

        public Task<string> CreateQueueAsync(string queueName, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<string> GetQueueArnAsync(string queueUrl, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task SetQueueAttributesAsync(string queueUrl, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<string> SendMessageAsync(SqsOutboundMessage message, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData(Cloud.Sqs, 5, 2)]            // the second of the poll, and a second for the way of its answer
    [InlineData(Cloud.Sqs, 1, 0.5)]          // no more than half of what the stop has for giving back
    [InlineData(Cloud.ServiceBus, 5, 2.25)]  // as long as a receive waits for messages, and a moment
    [InlineData(Cloud.ServiceBus, 1, 0.5)]
    public async Task AReceiveThatBringsNothing_HoldsTheStopForNoLongerThanAnAnswerNeeds(Cloud cloud, double shutdownTimeoutSeconds, double expectedSeconds)
    {
        var clock = new VirtualTimeProvider();
        var broker = new CloudBroker { Clock = clock };
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ => Task.CompletedTask,
            worker: false,
            clock: clock,
            sqs: options => options.ShutdownTimeout = TimeSpan.FromSeconds(shutdownTimeoutSeconds),
            serviceBus: options =>
            {
                options.ShutdownTimeout = TimeSpan.FromSeconds(shutdownTimeoutSeconds);
                options.ReceiveWaitTime = TimeSpan.FromSeconds(2);
            },
            waitsForLastReceive: true);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives == 1, "nothing is received");
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + TimeSpan.FromSeconds(expectedSeconds), "the receive under way has no end");
        await stopping.WaitAsync(HangGuard);
        Assert.Equal(1, broker.GivenUp);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AWorker_EndsItsReceive_SoonAfterTheHostHasBegunToStop(Cloud cloud)
    {
        // Its own stop comes last. Until then the receive would take the wake-ups that this host publishes for another one.
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var clock = new VirtualTimeProvider();
        var states = new SubscriberStates(timeProvider: clock);
        var logger = new CollectingLogger();
        var broker = new CloudBroker { Clock = clock };
        using var subscriber = Subscriber(cloud, broker, _ => Task.CompletedTask, clock: clock, logger: logger, host: host, states: states, waitsForLastReceive: true);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives == 1, "nothing is received");
        host.StopApplication();
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + TimeSpan.FromSeconds(cloud is Cloud.Sqs ? 2 : 1.25), "the receive under way goes on");
        await logger.WaitForAsync("stops receiving");
        await UntilAsync(() => Assert.Single(states.All).Condition is SubscriberCondition.Paused, () => $"it takes nothing more, and says {states.All[0].Condition}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal((1, 1), (broker.GivenUp, broker.Receives));
        Assert.DoesNotContain(logger.Messages, message => message.Contains("subscriber failed", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- one receive for all free places

    [Theory]
    [InlineData(Cloud.Sqs, 32, "workers", 10)] // SQS hands out no more at once
    [InlineData(Cloud.Sqs, 4, "workers", 4)]
    [InlineData(Cloud.Sqs, 1, "workers", 1)]
    [InlineData(Cloud.Sqs, 4, "workers.fifo", 1)] // a batch would run two jobs of one group side by side
    [InlineData(Cloud.ServiceBus, 32, "workers", 16)]
    [InlineData(Cloud.ServiceBus, 4, "workers", 4)]
    [InlineData(Cloud.ServiceBus, 1, "workers", 1)]
    public async Task AWorker_AsksForAsManyJobsAsCanStart(Cloud cloud, int places, string queue, int expected)
    {
        var release = NewSignal();
        var started = 0;
        var broker = new CloudBroker();
        broker.Send([.. Enumerable.Range(0, 20).Select(i => $"job-{i}")]);
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ =>
            {
                Interlocked.Increment(ref started);
                return release.Task;
            },
            sqs: options =>
            {
                options.WorkerQueue = queue;
                options.WorkerSubscriber.MaxConcurrency = places;
            },
            serviceBus: options => options.WorkerSubscriber.MaxConcurrency = places);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => Volatile.Read(ref started) == Math.Min(20, places), () => $"{started} of 20 jobs run in {places} places: {broker}");
        var asked = broker.AskedFor;
        release.SetResult();
        await UntilAsync(() => broker.Count("done") == 20, () => $"not every job is done: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(expected, asked[0]);
    }

    [Theory]
    [InlineData(Cloud.Sqs, true)]
    [InlineData(Cloud.Sqs, false)]
    [InlineData(Cloud.ServiceBus, true)]
    [InlineData(Cloud.ServiceBus, false)]
    public async Task AJobWhosePlaceAFlowHasTakenBack_GoesToOthers_ButOnlyOnce(Cloud cloud, bool isNew)
    {
        // Each time costs the job a delivery attempt. Were it given back again and again, it would end up as a dead letter
        // that has never run.
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var flowGoesOn = NewSignal();
        var end = NewSignal();
        var broker = new CloudBroker { Clock = clock };
        broker.Send("flow");
        using var subscriber = Subscriber(
            cloud,
            broker,
            async body =>
            {
                if (body == "job")
                    return;

                if (body == "flow")
                {
                    await WaitLikeAFlowAsync(answer.Task);
                    flowGoesOn.SetResult();
                }

                await end.Task;
            },
            clock: clock,
            sqs: options => options.WorkerSubscriber.MaxConcurrency = 2,
            serviceBus: options => options.WorkerSubscriber.MaxConcurrency = 2,
            beat: TimeSpan.FromMinutes(4));

        // One place is taken, and a receive is under way for the other one. The flow goes on in it before that brings the job.
        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives == 2, () => $"nothing is received while the flow waits: {broker}");
        broker.Send("blocker");
        await UntilAsync(() => broker.Receives == 3, () => $"nothing is received while there is a place: {broker}");
        Assert.Equal(1, broker.AskedFor[2]);
        answer.SetResult();
        await flowGoesOn.Task.WaitAsync(HangGuard);
        if (isNew)
            broker.Send("job");
        else
            broker.SendDeliveredBefore("job", times: 1);
        await UntilAsync(() => broker.Has("take job"), "the receive under way does not end");
        if (isNew)
        {
            await clock.AdvanceToTimerAsync(clock.GetUtcNow() + Second, "the job stays with a replica that has no place for it");
            await UntilAsync(() => broker.Has("back job"), () => $"nobody else can have the job: {broker}");
        }
        else
        {
            clock.Advance(TimeSpan.FromSeconds(30));
        }

        end.SetResult();
        await UntilAsync(() => broker.Has("done job"), () => $"the job does not run: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(isNew ? (1, 2) : (0, 1), (broker.Count("back job"), broker.Count("take job")));
    }

    // ---------------------------------------------------------------- what an operator has to know of a queue

    [Fact]
    public async Task Sqs_ADeadLetterQueueOfItsOwn_KeepsWhatItGetsForAsLongAsSqsAllows()
    {
        // On a standard queue a message's age counts from its first sending, so with the default of four days a dead letter
        // can be gone the day after it was one.
        var client = new FakeSqsClient();
        await ProvisionAsync(client);

        Assert.Equal(["workers-dlq", "workers", "responses-dlq", "responses"], client.CreatedQueues.Select(queue => queue.QueueName));
        foreach (var (name, attributes) in client.CreatedQueues)
            Assert.Equal(name.EndsWith("-dlq", StringComparison.Ordinal) ? "1209600" : null, attributes.GetValueOrDefault("MessageRetentionPeriod"));
    }

    [Fact]
    public async Task Sqs_AnExistingDeadLetterQueue_KeepsTheRetentionItHas()
    {
        var client = new FakeSqsClient();
        client.ExistingQueues.Add("workers-dlq");
        await ProvisionAsync(client);

        Assert.DoesNotContain(client.AttributeUpdates, update => update.Attributes.ContainsKey("MessageRetentionPeriod"));
        Assert.Contains(client.CreatedQueues, queue => queue.QueueName == "workers");
    }

    private static Task ProvisionAsync(FakeSqsClient client)
        => new SqsQueueProvisioningService(
            Options.Create(new SqsAsyncResponseOptions { WorkerQueue = "workers", ResponseQueue = "responses", CreateQueues = true }),
            client,
            new CollectingLogger().For<SqsQueueProvisioningService>()).StartAsync(CancellationToken.None);

    [Theory]
    [InlineData(null, "has no redrive policy")]
    [InlineData("", "has no redrive policy")]
    [InlineData("""{"deadLetterTargetArn":"arn:dead","maxReceiveCount":2}""", "after 2 receive(s)")]
    [InlineData("""{"deadLetterTargetArn":"arn:dead","maxReceiveCount":"1"}""", "after 1 receive(s)")]
    [InlineData("""{"deadLetterTargetArn":"arn:dead","maxReceiveCount":"3"}""", null)]
    [InlineData("""{"deadLetterTargetArn":"arn:dead","maxReceiveCount":5}""", null)]
    [InlineData("something else", "could not be read")]
    public async Task Sqs_AQueueThatDoesNotBoundRedelivery_IsWarnedAbout(string? policy, string? expected)
    {
        var logger = new CollectingLogger();
        var broker = new CloudBroker { FailReceive = 2, OnRedrivePolicy = () => Task.FromResult(policy) };
        broker.Send("job-1");
        using var subscriber = Subscriber(Cloud.Sqs, broker, _ => Task.CompletedTask, logger: logger, minLevel: LogLevel.Warning);

        // Also after a fault of the receive: once is enough.
        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives >= 2, "nothing is received");
        broker.Send("job-2");
        await UntilAsync(() => broker.Has("done job-2"), "nothing is received after the fault");
        if (expected is not null)
            await logger.WaitForAsync(expected);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        Assert.Equal(1, broker.RedrivePolicyReads);
        var warnings = logger.Messages.Where(message => message.Contains("redrive policy", StringComparison.Ordinal) || message.Contains("receive(s)", StringComparison.Ordinal)).ToArray();
        Assert.Equal(expected is null ? 0 : 1, warnings.Length);
        Assert.All(warnings, warning => Assert.Contains("workers", warning, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Sqs_WhereTheRightToReadTheRedrivePolicyIsMissing_TheWarningSaysWhatToLookFor()
    {
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnRedrivePolicy = () => throw new AmazonSQSException("User is not authorized to perform: sqs:getqueueattributes", ErrorType.Sender, "AccessDenied", "request", HttpStatusCode.Forbidden)
        };
        broker.Send("job");
        using var subscriber = Subscriber(Cloud.Sqs, broker, _ => Task.CompletedTask, logger: logger);

        await subscriber.StartAsync(CancellationToken.None);
        await logger.WaitForAsync("sqs:GetQueueAttributes");
        await UntilAsync(() => broker.Has("done job"), "the job is not run");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(1, broker.RedrivePolicyReads);
    }

    [Fact]
    public async Task Sqs_UnderEarlyAck_NobodyAsksForTheRedrivePolicy()
    {
        // No message is delivered a second time there.
        var broker = new CloudBroker { OnRedrivePolicy = () => Task.FromResult<string?>(null) };
        broker.Send("job");
        using var subscriber = Subscriber(Cloud.Sqs, broker, _ => Task.CompletedTask, earlyAck: true);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done job"), "nothing is received");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(0, broker.RedrivePolicyReads);
    }

    [Fact]
    public async Task ServiceBus_WhenWaitingFlowsFillThePrefetchWindow_TheWarningSaysThatNothingIsReceived()
    {
        // The client library asks Service Bus for more only once two thirds of the window have been settled.
        var answer = NewSignal();
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        broker.Send("flow-0", "flow-1", "flow-2", "flow-3");
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            _ => WaitLikeAFlowAsync(answer.Task),
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.PrefetchCount = 9);

        await subscriber.StartAsync(CancellationToken.None);
        await logger.WaitForAsync("hands out nothing more");
        answer.SetResult();
        await UntilAsync(() => broker.Count("done") == 4, () => $"the flows do not end: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        var warning = Assert.Single(logger.Messages, message => message.Contains("hands out nothing more", StringComparison.Ordinal));
        Assert.Contains("WorkerSubscriber.PrefetchCount (9)", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("still run", warning, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- a message that does not live for ever

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ServiceBus_TheEngineIsToldWhenAMessageEnds(bool worker)
    {
        // A locked message stays past its time to live, and is gone as soon as it is given back or its process dies.
        var clock = new VirtualTimeProvider();
        var told = new ConcurrentQueue<DateTime?>();
        var broker = new CloudBroker { Clock = clock, TimeToLive = TimeSpan.FromDays(14) };
        broker.Send("job");
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            _ =>
            {
                told.Enqueue(DeliverySlot.Current!.MessageEndsUtc);
                return Task.CompletedTask;
            },
            worker,
            clock: clock);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done job"), "nothing is received");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        DateTime? expected = worker ? (clock.GetUtcNow() + TimeSpan.FromDays(14)).UtcDateTime : null;
        Assert.Equal(expected, Assert.Single(told));
        Assert.True(told.First() is null or { Kind: DateTimeKind.Utc });
    }

    [Theory]
    [InlineData(59, 1)]
    [InlineData(60, 0)]
    [InlineData(null, 0)]
    public async Task ServiceBus_AShortTimeToLive_IsWarnedAboutOnce(int? minutes, int expected)
    {
        var logger = new CollectingLogger();
        var broker = new CloudBroker { TimeToLive = minutes is { } count ? TimeSpan.FromMinutes(count) : null };
        broker.Send("job-1", "job-2");
        using var subscriber = Subscriber(Cloud.ServiceBus, broker, _ => Task.CompletedTask, logger: logger);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done job-2"), "nothing is received");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(expected, logger.Messages.Count(message => message.Contains("DefaultMessageTimeToLive", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ServiceBus_TheAdapterPassesOnWhenAMessageEnds(bool lives)
    {
        // Service Bus says "never" with the last instant there is.
        var enqueued = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(
            BinaryData.FromString("{}"),
            messageId: "id",
            timeToLive: lives ? TimeSpan.FromHours(1) : TimeSpan.MaxValue,
            enqueuedTime: enqueued);
        var receiver = new Mock<ServiceBusReceiver>();
        receiver.Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>())).ReturnsAsync([message]);

        var delivery = Assert.Single(await new AzureServiceBusReceiverAdapter(receiver.Object, "workers").ReceiveMessagesAsync(1, Second));

        (DateTimeOffset?, TimeSpan?) expected = lives ? (enqueued + TimeSpan.FromHours(1), TimeSpan.FromHours(1)) : (null, null);
        Assert.Equal(expected, (delivery.ExpiresAt, delivery.TimeToLive));
    }

    // ---------------------------------------------------------------- how a subscriber is doing

    [Theory]
    [InlineData(Cloud.Sqs, true)]
    [InlineData(Cloud.Sqs, false)]
    [InlineData(Cloud.ServiceBus, true)]
    [InlineData(Cloud.ServiceBus, false)]
    public async Task ASubscriber_SaysThatItReceives_AsSoonAsItsBrokerAnswers_AlsoWithNothing(Cloud cloud, bool worker)
    {
        var clock = new VirtualTimeProvider();
        var states = new SubscriberStates(timeProvider: clock);
        var broker = new CloudBroker { Clock = clock, EmptyReceive = 1 };
        using var subscriber = Subscriber(cloud, broker, _ => Task.CompletedTask, worker, clock: clock, states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives == 2, "nothing is received any more");
        await UntilAsync(() => states.All[0].Condition is SubscriberCondition.Receiving, () => $"its broker has answered, and it says {states.All[0].Condition}");
        Assert.Equal((cloud is Cloud.Sqs ? "aws_sqs" : "azure_service_bus", worker ? "worker" : "response"), (states.All[0].Transport, states.All[0].Role));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Empty(states.All);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task ASubscriberThatHasFailed_ReceivesAgainWithTheNextAnswer_AndNotWithTheNextReceive(Cloud cloud)
    {
        var clock = new VirtualTimeProvider();
        var states = new SubscriberStates(timeProvider: clock);
        var broker = new CloudBroker { Clock = clock, FailReceive = 1 };
        using var subscriber = Subscriber(cloud, broker, _ => Task.CompletedTask, clock: clock, states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives == 2, "nothing is received after the fault");
        Assert.Equal(SubscriberCondition.Failing, Assert.Single(states.All).Condition);
        broker.Send("job");
        await UntilAsync(() => states.All[0].Condition is SubscriberCondition.Receiving, () => $"it receives again, and says {states.All[0].Condition}");
        await UntilAsync(() => broker.Has("done job"), "the job is not run");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task ADeadLetter_IsCounted(Cloud cloud)
    {
        // Service Bus is told to bury the message; SQS does it by itself after the last receive that its queue allows.
        (string?, string?) expected = (cloud is Cloud.Sqs ? "aws_sqs" : "azure_service_bus", "worker");
        var counted = new ConcurrentQueue<(string?, string?)>();
        using var listener = DeadLetters(counted);
        var broker = new CloudBroker { OnRedrivePolicy = () => Task.FromResult<string?>("""{"maxReceiveCount":3}""") };
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ => Task.FromException(new InvalidOperationException("handler failed")),
            serviceBus: options => options.WorkerSubscriber.MaxDeliveryAttempts = 3);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => cloud is Cloud.ServiceBus || broker.RedrivePolicyReads == 1, "nobody asks how often a message may be received");
        await UntilAsync(
            () =>
            {
                // What the queue allows may become known after the first of these.
                broker.SendDeliveredBefore("failing", times: 2);
                return counted.Contains(expected);
            },
            () => $"a job that is a dead letter now is counted nowhere: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task WhereTheLimitIsKnown_OnlyTheLastFailedAttemptIsAnError(Cloud cloud)
    {
        // An alert goes by the level, and a job that fails once and then runs is nobody's concern.
        var logger = new CollectingLogger();
        var broker = new CloudBroker { OnRedrivePolicy = () => Task.FromResult<string?>("""{"maxReceiveCount":2}""") };
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ => Task.FromException(new InvalidOperationException("handler failed")),
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.MaxDeliveryAttempts = 2);

        // An SQS subscriber asks its queue while it receives already, and says when a limit is as low as this one.
        await subscriber.StartAsync(CancellationToken.None);
        if (cloud is Cloud.Sqs)
            await logger.WaitForAsync("after 2 receive(s)");
        broker.Send("first");
        broker.SendDeliveredBefore("last", times: 1);
        Assert.Equal(LogLevel.Warning, await LevelOfFailureAsync(logger, "first"));
        Assert.Equal(LogLevel.Error, await LevelOfFailureAsync(logger, "last"));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs, null)] // the queue has no redrive policy
    [InlineData(Cloud.Sqs, "something else")]
    [InlineData(Cloud.Sqs, "refused")] // the right to read it is missing
    [InlineData(Cloud.ServiceBus, null)] // the subscriber has no limit
    public async Task WhereNobodyKnowsWhichAttemptIsTheLast_EveryFailedOneIsAnError(Cloud cloud, string? policy)
    {
        // The message is dead-lettered, or deleted for its age, without another word. An alert has to go by what was logged before.
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnRedrivePolicy = () => policy == "refused"
                ? throw new AmazonSQSException("not authorized", ErrorType.Sender, "AccessDenied", "request", HttpStatusCode.Forbidden)
                : Task.FromResult(policy)
        };
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ => Task.FromException(new InvalidOperationException("handler failed")),
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.MaxDeliveryAttempts = 0);

        await subscriber.StartAsync(CancellationToken.None);
        broker.Send("first");
        broker.SendDeliveredBefore("sixth", times: 5);
        Assert.Equal(LogLevel.Error, await LevelOfFailureAsync(logger, "first"));
        Assert.Equal(LogLevel.Error, await LevelOfFailureAsync(logger, "sixth"));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task ServiceBus_FromTheUsualLimitOfAQueueOn_AFailedAttemptIsAnError()
    {
        // A queue has a limit of its own, 10 deliveries unless somebody has set it, and a subscriber cannot read it. When it
        // is reached first Service Bus dead-letters the message by itself.
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            _ => Task.FromException(new InvalidOperationException("handler failed")),
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.MaxDeliveryAttempts = 20);

        await subscriber.StartAsync(CancellationToken.None);
        broker.SendDeliveredBefore("ninth", times: 8);
        broker.SendDeliveredBefore("tenth", times: 9);
        Assert.Equal(LogLevel.Warning, await LevelOfFailureAsync(logger, "ninth"));
        Assert.Equal(LogLevel.Error, await LevelOfFailureAsync(logger, "tenth"));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(0, broker.Count("dead"));
    }

    /// <summary>The level at which the first failed attempt of <paramref name="message"/> was logged.</summary>
    private static async Task<LogLevel> LevelOfFailureAsync(CollectingLogger logger, string message)
    {
        var line = $"handling failed for message {message} ";
        await logger.WaitForAsync(line);
        return logger.Levels.First(entry => entry.Message.Contains(line, StringComparison.Ordinal)).Level;
    }

    [Fact]
    public async Task ServiceBus_ThePrefetchWindowIsTheLimitForWaitingFlows_WhereItIsSmaller()
    {
        var answer = NewSignal();
        var states = new SubscriberStates();
        var broker = new CloudBroker();
        broker.Send("flow-0", "flow-1", "flow-2", "flow-3");
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            _ => WaitLikeAFlowAsync(answer.Task),
            serviceBus: options => options.WorkerSubscriber.PrefetchCount = 9,
            states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => states.All is [{ CountWaitingFlows: { } count }] && count() == 4, "the flows do not wait");
        Assert.True(states.All[0].CountWaitingFlows!() > states.All[0].WaitingLimit, "nothing more is received, and the health check finds nothing wrong");
        answer.SetResult();
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(256, 256)]
    [InlineData(500_000, 119_999)] // SQS lets no more than 120,000 messages of a queue out at once
    public async Task Sqs_TheLimitForWaitingFlows_IsBelowWhatSqsHandsOutAtOnce(int maxWaitingJobs, int expected)
    {
        var states = new SubscriberStates();
        var broker = new CloudBroker();
        using var subscriber = Subscriber(Cloud.Sqs, broker, _ => Task.CompletedTask, sqs: options => options.WorkerSubscriber.MaxWaitingJobs = maxWaitingJobs, states: states);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives >= 1, "nothing is received");
        Assert.Equal(expected, Assert.Single(states.All).WaitingLimit);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task ServiceBus_AMessageWhoseBodyCannotBeRead_IsCountedAsADeadLetter()
    {
        var counted = new ConcurrentQueue<(string?, string?)>();
        using var listener = DeadLetters(counted);
        var unreadable = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "id");
        unreadable.GetRawAmqpMessage().Body = Azure.Core.Amqp.AmqpMessageBody.FromValue("the payload");
        var receiver = new Mock<ServiceBusReceiver>();
        receiver.Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>())).ReturnsAsync([unreadable]);
        var client = new Mock<ServiceBusClient>();
        client.Setup(c => c.CreateReceiver("Responses", It.IsAny<ServiceBusReceiverOptions>())).Returns(receiver.Object);

        var adapter = new AzureServiceBusClientAdapter(client.Object, ownsClient: false) { ResponseQueue = "responses" };
        Assert.Empty(await adapter.CreateReceiver("Responses", new AzureServiceBusSubscriberOptions()).ReceiveMessagesAsync(1, Second));
        Assert.Contains(("azure_service_bus", "response"), counted);
    }

    private static MeterListener DeadLetters(ConcurrentQueue<(string?, string?)> counted)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.transport.dead_lettered")
                    listener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            string? transport = null, role = null;
            foreach (var tag in tags)
            {
                if (tag.Key == "transport")
                    transport = tag.Value as string;
                if (tag.Key == "role")
                    role = tag.Value as string;
            }

            counted.Enqueue((transport, role));
        });
        listener.Start();
        return listener;
    }

    // ---------------------------------------------------------------- the first job

    /// <summary>
    /// The host starts its services one after the other. If a later one fails, the process ends in the middle of the jobs
    /// that were taken by then, and each has lost an attempt.
    /// </summary>
    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AJobPublishedBefore_DoesNotRunWhileALaterServiceIsStillStarting(Cloud cloud)
    {
        var broker = new CloudBroker();
        var late = new LateService();
        var ran = new Ran(late);
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton<ISqsClient>(broker);
        builder.Services.AddSingleton<IAzureServiceBusClient>(broker);
        builder.Services.AddSingleton<IMarks>(ran);
        var registration = builder.Services.AddAsyncResponse().WithInMemoryChannel();
        registration = cloud is Cloud.Sqs
            ? registration.WithSqsTransport(_ => { })
            : registration.WithAzureServiceBusTransport(options => options.ConnectionString = "not used");
        registration.WithInMemoryDurableFlows();
        builder.Services.AddHostedService(_ => late);
        using var host = builder.Build();
        await host.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IMarks>(marks => marks.MarkAsync());

        var starting = host.StartAsync();
        await late.Starting.Task.WaitAsync(HangGuard);
        var worker = host.Services.GetRequiredService<SubscriberStates>();
        await UntilAsync(() => worker.All.Any(state => state is { Role: "worker", Condition: SubscriberCondition.Paused }), "the worker does not wait for the application");
        Assert.Equal(0, broker.Count("take"));
        late.Go.SetResult();
        await starting.WaitAsync(HangGuard);
        Assert.True(await ran.AfterTheLateService.Task.WaitAsync(HangGuard), "the job ran while the application was still starting");
        await host.StopAsync().WaitAsync(HangGuard);
    }

    public interface IMarks
    {
        Task MarkAsync();
    }

    private sealed class Ran(LateService late) : IMarks
    {
        public TaskCompletionSource<bool> AfterTheLateService { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task MarkAsync()
        {
            AfterTheLateService.TrySetResult(late.HasStarted);
            return Task.CompletedTask;
        }
    }

    /// <summary>A hosted service that is registered last, and takes its time.</summary>
    private sealed class LateService : IHostedService
    {
        public TaskCompletionSource Starting { get; } = NewSignal();

        public TaskCompletionSource Go { get; } = NewSignal();

        public volatile bool HasStarted;

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            Starting.SetResult();
            await Go.Task.WaitAsync(cancellationToken);
            HasStarted = true;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What the client library throws once its own tries are used up while the service is away.</summary>
    private static Exception Away(Cloud cloud)
        => cloud is Cloud.Sqs
            ? new AmazonSQSException("Service Unavailable", ErrorType.Receiver, "ServiceUnavailable", "request", HttpStatusCode.ServiceUnavailable)
            : new ServiceBusException("the namespace does not answer", ServiceBusFailureReason.ServiceCommunicationProblem);

    /// <summary>What the log says when a settlement is given up.</summary>
    private static bool GivesUp(string message)
        => message.StartsWith("Failed to delete", StringComparison.Ordinal)
            || message.StartsWith("Failed to complete", StringComparison.Ordinal)
            || message.StartsWith("Failed to dead-letter", StringComparison.Ordinal);

    /// <summary>What the flow engine does around an in-process wait.</summary>
    private static async Task WaitLikeAFlowAsync(Task answer)
    {
        var slot = DeliverySlot.Current!;
        slot.Leave();
        await answer;
        await slot.ReturnAsync(CancellationToken.None);
    }

    /// <summary>
    /// Lets the pauses between tries pass, none of which is longer than a second, until the condition holds. The clock moves
    /// only to a timer that is there already, so a slow machine is not overtaken.
    /// </summary>
    private static Task PassPausesAsync(VirtualTimeProvider clock, Func<bool> until, string otherwise)
        => UntilAsync(
            () =>
            {
                if (until())
                    return true;

                if (clock.NextTimerDueAt is { } due && due <= clock.GetUtcNow() + Second)
                    clock.AdvanceTo(due);
                return false;
            },
            otherwise);

    private static BackgroundService Subscriber(
        Cloud cloud,
        CloudBroker broker,
        Func<string, Task> handler,
        bool worker = true,
        TimeProvider? clock = null,
        CollectingLogger? logger = null,
        IHostApplicationLifetime? host = null,
        Action<SqsAsyncResponseOptions>? sqs = null,
        Action<AzureServiceBusAsyncResponseOptions>? serviceBus = null,
        bool earlyAck = false,
        TimeSpan? beat = null,
        LogLevel minLevel = LogLevel.Trace,
        SubscriberStates? states = null,
        bool waitsForLastReceive = false)
        => Round70CloudDeliveryTests.Subscriber(
            cloud,
            broker,
            handler,
            worker,
            clock,
            logger,
            host,
            sqs: options =>
            {
                if (earlyAck)
                    options.WorkerSubscriber.UseAckAfterEnqueue(1, 16, TimeSpan.FromSeconds(4));
                sqs?.Invoke(options);
            },
            serviceBus: options =>
            {
                if (earlyAck)
                    options.WorkerSubscriber.UseAckAfterEnqueue(1, 16, TimeSpan.FromSeconds(4));
                serviceBus?.Invoke(options);
            },
            beat: beat,
            minLevel: minLevel,
            states: states,
            waitsForLastReceive: waitsForLastReceive);
}
