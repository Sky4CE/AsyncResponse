using AsyncResponse.Testing;
using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.SQS;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using System.Collections.Concurrent;
using System.Threading.Channels;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;

namespace AsyncResponse.Tests;

/// <summary>
/// The SQS and Azure Service Bus subscribers and the messages they hold: a durable flow that waits does not
/// hold up the next job, responses to different waits are handled side by side, and every message is kept,
/// settled or given back for as long as its own handler needs it.
/// </summary>
public sealed class Round70CloudDeliveryTests
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>How often the subscribers under test renew the hold on a message.</summary>
    private static readonly TimeSpan Beat = TimeSpan.FromSeconds(20);

    /// <summary>The transport under test. Both keep a message by a hold that ends unless it is renewed.</summary>
    public enum Cloud
    {
        Sqs,
        ServiceBus
    }

    // ---------------------------------------------------------------- the worker: flows that wait

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AFlowThatWaitsForItsAnswer_LetsTheJobThatHasItRun(Cloud cloud)
    {
        // The whole engine over a broker double, at the default options: one replica, one job at a time.
        var broker = new CloudBroker();
        var asked = new AskedFor();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<ISqsClient>(broker);
        services.AddSingleton<IAzureServiceBusClient>(broker);
        services.AddSingleton(asked);
        services.AddTransient<IAnswers, Answers>();
        var engine = services.AddAsyncResponse().WithInMemoryChannel();
        engine = cloud is Cloud.Sqs
            ? engine.WithSqsTransport(_ => { })
            : engine.WithAzureServiceBusTransport(options => options.ConnectionString = "not used");
        engine.WithInMemoryDurableFlows().WithDurableFlow<AskingFlow, string>();
        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var service in hosted)
            await service.StartAsync(CancellationToken.None);

        await provider.GetRequiredService<IDurableFlows>().StartAsync<AskingFlow, string>("input", "run");
        var id = await asked.Id.Task.WaitAsync(HangGuard);
        await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IAnswers>(answers => answers.AnswerAsync(id));

        var store = provider.GetRequiredService<IFlowStateStore>();
        FlowRunStatus? status = null;
        using var guard = new CancellationTokenSource(HangGuard);
        while (status is not FlowRunStatus.Succeeded && !guard.IsCancellationRequested)
        {
            await Task.Delay(10);
            status = (await store.LoadAsync("run"))?.Status;
        }

        Assert.True(status is FlowRunStatus.Succeeded, $"the flow waits for an answer that the next job of its own replica has, and that job never runs: {broker}");
        foreach (var service in Enumerable.Reverse(hosted))
            await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AFlowThatWaits_KeepsItsMessage_WhileOthersComeAndGo(Cloud cloud)
    {
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var broker = new CloudBroker();
        broker.Send("flow", "job-1", "job-2");
        using var subscriber = Subscriber(cloud, broker, body => body == "flow" ? WaitLikeAFlowAsync(answer.Task) : Task.CompletedTask, clock: clock);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done job-2"), () => $"no other job is run while a flow waits: {broker}");
        for (var beat = 1; beat <= 4; beat++) // longer than the hold lasts without them
        {
            await clock.AdvanceToTimerAsync(clock.GetUtcNow() + Beat, "nothing renews the hold on the message of the flow that waits");
            await UntilAsync(() => broker.Count("hold flow") == beat, () => $"the hold on the message of the flow that waits is not renewed: {broker}");
        }

        broker.Send("job-3");
        await UntilAsync(() => broker.Has("done job-3"), () => $"no other job is run any more: {broker}");
        Assert.False(broker.Has("done flow") || broker.Has("back flow"), broker.ToString());

        answer.SetResult();
        await UntilAsync(() => broker.Has("done flow"), () => $"the flow has ended, and its message is not settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AReceiveFault_DoesNotTouchAFlowThatWaits(Cloud cloud)
    {
        // On Service Bus a message is renewed and settled through the receiver that took it.
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var broker = new CloudBroker { FailReceive = 2 };
        broker.Send("flow");
        using var subscriber = Subscriber(cloud, broker, body => body == "flow" ? WaitLikeAFlowAsync(answer.Task) : Task.CompletedTask, clock: clock);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Receives >= 3, () => $"nothing is received while a flow waits: {broker}");
        broker.Send("job");
        await UntilAsync(() => broker.Has("done job"), () => $"nothing is received after the fault: {broker}");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + Beat, "nothing renews the hold on the message of the flow that waits");
        await UntilAsync(() => broker.Has("hold flow"), () => $"the hold on the message of the flow that waits is not renewed: {broker}");
        answer.SetResult();
        await UntilAsync(() => broker.Has("done flow"), () => $"the flow has ended, and its message is not settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        string[] close = cloud is Cloud.ServiceBus ? ["close receiver 1"] : [];
        Assert.Equal(["take flow", "take job", "done job", "hold flow", "done flow", .. close], broker.Steps);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AnOutageWhileManyFlowsWait_IsOneWarning_NotOnePerMessage(Cloud cloud)
    {
        const int flows = 5;
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var logger = new CollectingLogger();
        var outage = true;
        var waiting = 0;
        var broker = new CloudBroker
        {
            OnHold = () => Volatile.Read(ref outage)
                ? throw new ServiceBusException("the connection was lost", ServiceBusFailureReason.ServiceCommunicationProblem)
                : ValueTask.CompletedTask
        };
        broker.Send([.. Enumerable.Range(0, flows).Select(i => $"flow-{i}")]);
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ =>
            {
                Interlocked.Increment(ref waiting);
                return WaitLikeAFlowAsync(answer.Task);
            },
            clock: clock,
            logger: logger,
            minLevel: LogLevel.Warning);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => Volatile.Read(ref waiting) == flows, () => $"nothing is received while a flow waits: {broker}");
        await clock.AdvanceToTimerAsync(clock.GetUtcNow() + Beat, "nothing renews the hold on the message of a flow that waits");
        await UntilAsync(() => broker.Count("hold") == flows, () => $"not every message is renewed: {broker}");
        await logger.WaitForAsync("Failed to renew");

        // Each goes on trying by itself, and gets through once the outage is over.
        Volatile.Write(ref outage, false);
        await UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                return broker.Count("hold") >= 2 * flows;
            },
            () => $"a failed renewal is not repeated: {broker}");
        answer.SetResult();
        await UntilAsync(() => broker.Count("done") == flows, () => $"not every flow's message is settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Single(logger.Messages, message => message.Contains("Failed to renew", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(Cloud.Sqs, true)]
    [InlineData(Cloud.Sqs, false)]
    [InlineData(Cloud.ServiceBus, true)]
    [InlineData(Cloud.ServiceBus, false)]
    public async Task TheWorkerSaysWhichMessagesHaveBeenDeliveredBefore(Cloud cloud, bool worker)
    {
        // For the flow engine: a flow whose message comes again after a crash goes on waiting under a fresh one.
        // And where the receipt of the delivery before is dead, a look at a flow that is alive costs its message one too.
        var told = new ConcurrentDictionary<string, (bool, bool)>();
        var broker = new CloudBroker();
        broker.Send("first");
        broker.SendDeliveredBefore("again", times: 1);
        using var subscriber = Subscriber(
            cloud,
            broker,
            body =>
            {
                told[body] = (DeliverySlot.Current!.IsRedelivery, DeliverySlot.Current!.EarlierHoldIsGone);
                return Task.CompletedTask;
            },
            worker);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done first") && broker.Has("done again"), () => $"not both are handled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal((false, false), told["first"]);
        Assert.Equal((worker, worker && cloud is Cloud.Sqs), told["again"]);
    }

    /// <summary>
    /// The visibility is shorter than the interval in which the running execution renews its lease. A look that waited for
    /// that renewal would lapse as well, and each look puts a copy of its own into the queue.
    /// </summary>
    [Fact]
    public async Task Sqs_AMessageThatLapsesFasterThanALeaseIsRenewed_DoesNotMultiply()
    {
        var (broker, clock, provider, hosted) = await StartUnrenewedAsync(TimeSpan.FromSeconds(8), _ => { });
        await using var _ = provider;
        var store = provider.GetRequiredService<IFlowStateStore>();

        // A quarter of an hour, and longer where the subscriber cannot follow the clock.
        var most = 0;
        var started = TimeProvider.System.GetTimestamp();
        for (var second = 0; second < 15 * 60 || (broker.Count("take") < 3 && TimeProvider.System.GetElapsedTime(started) < HangGuard); second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            if (second % 8 == 0)
                await Task.Delay(1);

            // The clock waits for the running flow to renew its lease, and for a look at its message to end.
            await UntilAsync(
                () => store.ObserveLeaseAsync("run").GetAwaiter().GetResult()?.ExpiresAtUtc > clock.GetUtcNow().UtcDateTime.AddSeconds(30)
                    && broker.Count("take") <= broker.Count("done") + 1,
                () => $"a look at the message of the waiting flow does not end: {broker}");
            most = Math.Max(most, broker.Left);
        }

        Assert.True(broker.Count("take") >= 3, $"the message does not come back while its flow waits: {broker}");
        Assert.InRange(most, 1, 4);
        await AnswerAndStopAsync(broker, clock, provider, hosted);
    }

    [Fact]
    public async Task Sqs_AnUnrenewedMessage_ComesBackToTheReplicaThatStillHasTheFlow()
    {
        // The default options over the whole engine: SQS delivers the message of a waiting flow again and again.
        // The clock moves faster than the engine runs on a slow machine: its lease must not lapse over that.
        var (broker, clock, provider, hosted) = await StartUnrenewedAsync(
            TimeSpan.FromSeconds(30),
            flows => flows.ExecutionLeaseDuration = TimeSpan.FromMinutes(8));
        await using var _ = provider;

        // Half an hour, in which the message comes back, and so does what the engine puts in its place.
        var most = 0;
        for (var step = 0; step < 180; step++)
        {
            clock.Advance(TimeSpan.FromSeconds(10));
            await Task.Delay(5);

            // While a look at a message lasts, that comes back as well.
            await UntilAsync(() => broker.Count("take") <= broker.Count("done") + 1, () => $"a look at the message of the waiting flow does not end: {broker}");
            most = Math.Max(most, broker.Left);
        }

        Assert.True(broker.Count("take") >= 3, $"the message does not come back while its flow waits: {broker}");
        Assert.InRange(most, 1, 2);

        await AnswerAndStopAsync(broker, clock, provider, hosted);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Sqs_ARunThatIsAliveOnThisVeryJob_IsNotYet_AndNoFailure(bool ownJob)
    {
        // What the engine throws on a FIFO queue, which takes no delay: the message is the run's only wake-up.
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        broker.Send("wake-up");
        var calls = 0;
        using var subscriber = Subscriber(
            Cloud.Sqs,
            broker,
            _ => Interlocked.Increment(ref calls) == 1
                ? Task.FromException(new DurableFlowLeaseContendedException("flow", "the run is alive") { IsHeldByOwnJob = ownJob })
                : Task.CompletedTask,
            logger: logger,
            sqs: options =>
            {
                options.WorkerQueue = "workers.fifo";
                options.WorkerSubscriber.RedeliveryDelay = TimeSpan.Zero;
            },
            minLevel: LogLevel.Information);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done wake-up") || (ownJob && broker.Receives == 2), () => $"nothing more is received: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);

        // Made visible at once like a failed message, it would be back within a moment, for as long as the run waits.
        Assert.Equal(ownJob ? ["take wake-up", "hold wake-up"] : ["take wake-up", "back wake-up", "take wake-up", "done wake-up"], broker.Steps);
        Assert.Equal(ownJob ? [TimeSpan.FromMinutes(2)] : [], broker.Visibilities);
        Assert.Equal(!ownJob, logger.Messages.Any(message => message.Contains("message handling failed", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AFailedRenewal_IsWarnedAbout_AlsoAfterOneOfAMessageThatIsBeingSettled(Cloud cloud)
    {
        var clock = new VirtualTimeProvider();
        var settled = NewSignal();
        var answer = NewSignal();
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnDone = body => body == "ends" ? settled.Task : Task.CompletedTask,
            OnHold = () => throw new ServiceBusException("the connection was lost", ServiceBusFailureReason.ServiceCommunicationProblem)
        };
        broker.Send("ends");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body == "ends" ? Task.CompletedTask : WaitLikeAFlowAsync(answer.Task),
            clock: clock,
            logger: logger,
            sqs: options => options.WorkerSubscriber.MaxConcurrency = 2,
            serviceBus: options => options.WorkerSubscriber.MaxConcurrency = 2,
            minLevel: LogLevel.Warning);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done ends"), () => $"the message is not settled: {broker}");
        await UntilAsync(() => clock.NextTimerDueAt == clock.GetUtcNow() + Beat, "nothing renews the hold on the message that is being settled");
        clock.Advance(Beat / 4);
        broker.Send("flow");
        await UntilAsync(() => broker.Has("take flow"), () => $"the second place stays empty: {broker}");

        // The first renewal to fail is that of the message whose settlement is on its way, which is no news by itself.
        await UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                return broker.Has("hold flow");
            },
            () => $"nothing renews the hold on the message of the flow that waits: {broker}");
        Assert.True(Array.IndexOf(broker.Steps, "hold ends") < Array.IndexOf(broker.Steps, "hold flow"), broker.ToString());
        await UntilAsync(
            () => logger.Messages.Any(message => message.Contains("Failed to renew", StringComparison.Ordinal)),
            "no renewal goes through, and nothing says so");
        settled.SetResult();
        answer.SetResult();
        await UntilAsync(() => broker.Has("done flow"), () => $"the flow's message is not settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task WhileNoRenewalGoesThrough_TheWarningComesAgainEveryFewMinutes(Cloud cloud)
    {
        // As when the right to renew is missing. Flows overlap, so there is never a moment in which none fails.
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnHold = () => throw new ServiceBusException("the connection was lost", ServiceBusFailureReason.ServiceCommunicationProblem)
        };
        broker.Send("flow-1", "flow-2");
        using var subscriber = Subscriber(cloud, broker, _ => WaitLikeAFlowAsync(answer.Task), clock: clock, logger: logger, minLevel: LogLevel.Warning);
        int Warnings() => logger.Messages.Count(message => message.Contains("Failed to renew", StringComparison.Ordinal));

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("take flow-2"), () => $"nothing is received while a flow waits: {broker}");
        await UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(5));
                return Warnings() == 1;
            },
            () => $"no renewal goes through, and nothing says so: {broker}");
        var first = clock.GetUtcNow();
        await UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(5));
                return Warnings() == 2;
            },
            "one warning is all there is, however long no renewal goes through");
        Assert.InRange(clock.GetUtcNow() - first, TimeSpan.FromMinutes(4.5), TimeSpan.FromMinutes(20));
        answer.SetResult();
        await UntilAsync(() => broker.Count("done") == 2, () => $"not every flow's message is settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Fact]
    public async Task AStop_ClosesTheReceiverAfterTheLastMessageIsSettled()
    {
        var jobRuns = NewSignal();
        var jobEnds = NewSignal();
        var answer = NewSignal();
        var broker = new CloudBroker();
        broker.Send("flow", "job");
        using var subscriber = Subscriber(Cloud.ServiceBus, broker, async body =>
        {
            if (body == "flow")
            {
                await WaitLikeAFlowAsync(answer.Task);
                return;
            }

            jobRuns.SetResult();
            await jobEnds.Task;
        });

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => jobRuns.Task.IsCompleted, () => $"no other job is run while a flow waits: {broker}");
        var stopping = subscriber.StopAsync(CancellationToken.None);
        jobEnds.SetResult();
        await UntilAsync(() => broker.Has("done job"), () => $"the job in hand is not settled: {broker}");
        answer.SetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.Equal(["take flow", "take job", "done job", "done flow", "close receiver 1"], broker.Steps);
    }

    [Theory]
    [InlineData(Cloud.Sqs, false)]
    [InlineData(Cloud.Sqs, true)]
    [InlineData(Cloud.ServiceBus, false)]
    [InlineData(Cloud.ServiceBus, true)]
    public async Task AMessageThatWaitsForItsTurn_GoesBackAsSoonAsTheStopBegins(Cloud cloud, bool onlyTheHostStops)
    {
        using var host = new DurableFlowContextTestSupport.StoppingHost();
        var handled = new ConcurrentQueue<string>();
        var flow = new ResumingFlow();
        var broker = new CloudBroker();
        broker.Send("flow");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body =>
            {
                handled.Enqueue(body);
                return body == "flow" ? flow.RunAsync() : Task.CompletedTask;
            },
            host: host);

        await subscriber.StartAsync(CancellationToken.None);
        await flow.ResumeWhileTheNextReceiveWaitsAsync(broker);
        broker.Send("late");
        await UntilAsync(() => broker.Has("take late"), "the receive that was under way does not end");
        var stopping = Task.CompletedTask;
        if (onlyTheHostStops)
            host.StopApplication();
        else
            stopping = subscriber.StopAsync(CancellationToken.None);

        await UntilAsync(() => broker.Has("back late"), () => $"a message that has not been started is kept while the stop waits for the job in hand: {broker}");
        Assert.False(broker.Has("done flow"), broker.ToString());
        flow.End.SetResult();
        await UntilAsync(() => broker.Has("done flow"), "the job in hand is not settled");
        await stopping.WaitAsync(HangGuard);
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["flow"], handled);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AMessageTheBrokerHasTakenBackWhileItWaitedForItsTurn_IsNotStarted(Cloud cloud)
    {
        // It is delivered again, to somebody who may have finished it by now.
        var clock = new VirtualTimeProvider();
        var handled = new ConcurrentQueue<string>();
        var flow = new ResumingFlow();
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnHold = () => throw (cloud is Cloud.Sqs
                ? (Exception)new Amazon.SQS.Model.ReceiptHandleIsInvalidException("the receipt handle has expired")
                : new ServiceBusException("the lock has expired", ServiceBusFailureReason.MessageLockLost))
        };
        broker.Send("flow");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body =>
            {
                handled.Enqueue(body);
                return body == "flow" ? flow.RunAsync() : Task.CompletedTask;
            },
            clock: clock,
            logger: logger);

        await subscriber.StartAsync(CancellationToken.None);
        await flow.ResumeWhileTheNextReceiveWaitsAsync(broker);
        broker.Send("late");
        await UntilAsync(() => broker.Has("take late"), "the receive that was under way does not end");
        var takenBack = cloud is Cloud.Sqs ? "refuses to extend the visibility of message late" : "The lock of Azure Service Bus message late";
        await UntilAsync(
            () =>
            {
                // Its heartbeat may be planned a moment after the message was taken.
                if (logger.Messages.Any(message => message.Contains(takenBack, StringComparison.Ordinal)))
                    return true;

                clock.Advance(Beat);
                return false;
            },
            () => $"the message that waits for its turn is not renewed: {broker}");
        flow.End.SetResult();
        await logger.WaitForAsync("is not started");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["flow"], handled);
        Assert.False(broker.Has("done late") || broker.Has("back late"), broker.ToString());
    }

    [Theory]
    [InlineData(Cloud.Sqs, null, 10)] // the queue's own visibility timeout, which the transport does not know
    [InlineData(Cloud.Sqs, 12, 4)]    // the handler needs the rest
    [InlineData(Cloud.ServiceBus, 60, 10)]
    [InlineData(Cloud.ServiceBus, 15, 5)]
    [InlineData(Cloud.ServiceBus, null, 10)]
    public async Task WithoutRenewal_AMessageDoesNotWaitForItsTurnUntilItsHoldHasEnded(Cloud cloud, int? holdSeconds, int expectedSeconds)
    {
        var clock = new VirtualTimeProvider();
        TimeSpan? hold = holdSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
        var flow = new ResumingFlow();
        var broker = new CloudBroker { Clock = clock, LockDuration = hold };
        broker.Send("flow");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body == "flow" ? flow.RunAsync() : Task.CompletedTask,
            clock: clock,
            sqs: options =>
            {
                options.WorkerSubscriber.VisibilityRenewalInterval = null;
                options.WorkerSubscriber.VisibilityTimeout = hold;
            },
            serviceBus: options => options.WorkerSubscriber.LockRenewalInterval = null);

        await subscriber.StartAsync(CancellationToken.None);
        await flow.ResumeWhileTheNextReceiveWaitsAsync(broker);
        broker.Send("late");
        await clock.AdvanceToTimerAsync(
            clock.GetUtcNow() + TimeSpan.FromSeconds(expectedSeconds),
            "a message whose hold is not renewed waits for its turn for another time than expected");
        await UntilAsync(() => broker.Has("back late"), () => $"the message is not given back: {broker}");

        // There is room again, and it runs with a new hold.
        flow.End.SetResult();
        await UntilAsync(() => broker.Has("done late"), () => $"the message is not received again: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["take flow", "take late", "back late", "done flow", "take late", "done late"], broker.Steps.Where(step => step != "close receiver 1"));
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task WhenMoreFlowsWaitThanAreMeantTo_TheQueueGoesOn_AndAWarningSaysSo(Cloud cloud)
    {
        var answers = new[] { NewSignal(), NewSignal() };
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        broker.Send("0", "1", "job");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body == "job" ? Task.CompletedTask : WaitLikeAFlowAsync(answers[int.Parse(body)].Task),
            logger: logger,
            sqs: options => options.WorkerSubscriber.MaxWaitingJobs = 1,
            serviceBus: options => options.WorkerSubscriber.MaxWaitingJobs = 1);

        await subscriber.StartAsync(CancellationToken.None);
        await logger.WaitForAsync("WorkerSubscriber.MaxWaitingJobs");

        // What the two wait for may be this very job.
        await UntilAsync(() => broker.Has("done job"), () => $"the queue stands: {broker}");
        foreach (var answer in answers)
            answer.SetResult();
        await UntilAsync(() => broker.Has("done 0") && broker.Has("done 1"), "the flows do not end");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Single(logger.Messages, message => message.Contains("WorkerSubscriber.MaxWaitingJobs", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("workers.fifo", false, false)]
    [InlineData("workers.fifo", true, true)]
    [InlineData("workers", false, true)]
    public async Task Sqs_OnAFifoQueue_AFlowGivesItsPlaceAwayOnlyWithRenewal(string queue, bool renewed, bool othersRun)
    {
        // Without renewal its message comes back during the wait. A FIFO queue takes no delay to put it off
        // with, so it would use up its receives and end in the dead-letter queue while the flow still waits.
        var answers = new[] { NewSignal(), NewSignal() };
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        broker.Send("0", "1", "job");
        using var subscriber = Subscriber(
            Cloud.Sqs,
            broker,
            body => body == "job" ? Task.CompletedTask : WaitLikeAFlowAsync(answers[int.Parse(body)].Task),
            logger: logger,
            sqs: options =>
            {
                options.WorkerQueue = queue;
                if (!renewed)
                    options.WorkerSubscriber.VisibilityRenewalInterval = null;
            });

        await subscriber.StartAsync(CancellationToken.None);
        if (othersRun)
        {
            await UntilAsync(() => broker.Has("done job"), () => $"no other job is run while a flow waits: {broker}");
        }
        else
        {
            await logger.WaitForAsync("holds up the jobs behind it on the FIFO queue workers.fifo");
            Assert.Equal(["take 0"], broker.Steps);
        }

        foreach (var answer in answers)
            answer.SetResult();
        await UntilAsync(() => broker.Count("done") == 3, () => $"the flows have gone on, and not every job is done: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(othersRun ? 0 : 1, logger.Messages.Count(message => message.Contains("holds up the jobs behind it", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task WithAPrefetchWindow_OnlyAThirdOfItMayWait_AndTheWarningNamesTheWindow()
    {
        // A message that waits keeps its place in the window, and with more than a third of it waiting the
        // client library asks Service Bus for nothing more. The clock stands still, so a failed message
        // that waited for its retry would never come back here.
        const int window = 9;
        var clock = new VirtualTimeProvider();
        var answer = NewSignal();
        var logger = new CollectingLogger();
        var broker = new CloudBroker();
        broker.Send("flow-0", "flow-1", "flow-2", "failing");
        string[] healthy = [.. Enumerable.Range(0, window + 3).Select(i => $"healthy-{i}")];
        broker.Send(healthy);
        var failed = 0;
        using var subscriber = Subscriber(
            Cloud.ServiceBus,
            broker,
            body => body.StartsWith("flow", StringComparison.Ordinal) ? WaitLikeAFlowAsync(answer.Task)
                : body == "failing" && Interlocked.Increment(ref failed) == 1 ? Task.FromException(new InvalidOperationException("handler failed"))
                : Task.CompletedTask,
            clock: clock,
            logger: logger,
            serviceBus: options => options.WorkerSubscriber.PrefetchCount = window);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => healthy.All(body => broker.Has($"done {body}")), () => $"nothing is received any more: {broker}");
        Assert.True(broker.Has("back failing"), $"the failed message waits for its retry beside as many flows as may wait: {broker}");
        Assert.DoesNotContain(logger.Messages, message => message.Contains("MaxWaitingJobs", StringComparison.Ordinal));

        broker.Send("flow-3");
        await logger.WaitForAsync("WorkerSubscriber.PrefetchCount (9) leaves room");
        answer.SetResult();
        await UntilAsync(() => broker.Has("done flow-3"), "the flows do not end");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task WithMoreThanOnePlace_JobsRunSideBySide_AlsoOnesThatHoldTheirThread(Cloud cloud)
    {
        using var bothRun = new CountdownEvent(2);
        var alone = 0;
        var broker = new CloudBroker();
        broker.Send("a", "b");
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ =>
            {
                // A job written without a single await.
                bothRun.Signal();
                if (!bothRun.Wait(HangGuard))
                    Interlocked.Increment(ref alone);
                return Task.CompletedTask;
            },
            sqs: options => options.WorkerSubscriber.MaxConcurrency = 2,
            serviceBus: options => options.WorkerSubscriber.MaxConcurrency = 2);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done a") && broker.Has("done b"), () => $"the second job waits for the first one: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(0, alone);
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AJobThatRunsOnThroughTheStop_StillGetsAWholeShutdownTimeoutToSettle(Cloud cloud)
    {
        // Something else is given back as the stop begins, long before the job in hand ends.
        var clock = new VirtualTimeProvider();
        var flow = new ResumingFlow();
        var settling = NewSignal();
        var settled = NewSignal();
        var logger = new CollectingLogger();
        var broker = new CloudBroker
        {
            OnDone = body =>
            {
                settling.TrySetResult();
                return settled.Task;
            }
        };
        broker.Send("flow");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body == "flow" ? flow.RunAsync() : Task.CompletedTask,
            clock: clock,
            logger: logger,
            sqs: options => options.WorkerSubscriber.VisibilityTimeout = TimeSpan.FromHours(1), // no beat is due in this test
            serviceBus: options => options.WorkerSubscriber.LockRenewalInterval = TimeSpan.FromMinutes(4),
            beat: TimeSpan.FromMinutes(4));

        await subscriber.StartAsync(CancellationToken.None);
        await flow.ResumeWhileTheNextReceiveWaitsAsync(broker);
        broker.Send("late");
        await UntilAsync(() => broker.Has("take late"), "the receive that was under way does not end");
        var stopping = subscriber.StopAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("back late"), () => $"nothing is given back at the stop: {broker}");

        clock.Advance(TimeSpan.FromSeconds(20));
        flow.End.SetResult();
        await settling.Task.WaitAsync(HangGuard);
        var limit = clock.GetUtcNow() + new SqsAsyncResponseOptions().ShutdownTimeout;
        await UntilAsync(() => clock.NextTimerDueAt == limit, () => $"the stop does not wait for the settlement: {string.Join(" | ", logger.Messages)}");
        settled.SetResult();
        await stopping.WaitAsync(HangGuard);
        Assert.DoesNotContain(logger.Messages, message => message.Contains("Failed to", StringComparison.Ordinal));
    }

    // ---------------------------------------------------------------- responses

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task ResponsesToDifferentWaits_AreHandledSideBySide_AndThoseToOneWaitInTheirOrder(Cloud cloud)
    {
        var busyWaiter = NewSignal();
        var steps = new ConcurrentQueue<string>();
        var broker = new CloudBroker();
        broker.SendResponse("a1", "a");
        broker.SendResponse("a2", "a");
        broker.SendResponse("b1", "b");
        using var subscriber = Subscriber(
            cloud,
            broker,
            async body =>
            {
                steps.Enqueue($"{body} starts");
                if (body == "a1")
                    await busyWaiter.Task;
                steps.Enqueue($"{body} ends");
            },
            worker: false);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done b1"), () => $"one busy waiter holds up everybody else's answer: {broker}");
        Assert.DoesNotContain("a2 starts", steps);
        busyWaiter.SetResult();
        await UntilAsync(() => broker.Has("done a2"), () => $"the next response to the same wait is not handled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["a1 starts", "a1 ends", "a2 starts", "a2 ends"], steps.Where(step => step[0] == 'a'));
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task ABusyWaiter_HoldsUpNobodyElse_HoweverManyOfItsResponsesCome(Cloud cloud)
    {
        var busyWaiter = NewSignal();
        var broker = new CloudBroker();
        foreach (var body in new[] { "a1", "a2", "a3", "a4" })
            broker.SendResponse(body, "a");
        broker.SendResponse("b1", "b");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body == "a1" ? busyWaiter.Task : Task.CompletedTask,
            worker: false,
            sqs: options => options.ResponseSubscriber.MaxConcurrency = 3,
            serviceBus: options => options.ResponseSubscriber.MaxConcurrency = 3);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("done b1"), () => $"the responses to one busy waiter take every place: {broker}");
        Assert.Equal(1, broker.Count("done"));
        busyWaiter.SetResult();
        await UntilAsync(() => broker.Has("done a4"), () => $"the other responses to the same wait are not handled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["done b1", "done a1", "done a2", "done a3", "done a4"], broker.Steps.Where(step => step.StartsWith("done", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task ResponsesWhoseIdIsInTheBody_AreToldApartToo(Cloud cloud)
    {
        var busyWaiter = NewSignal();
        var ids = new ConcurrentQueue<string?>();
        var broker = new CloudBroker();
        broker.Send("""{"CorrelationId":"a","N":1}""", """{"CorrelationId":"a","N":2}""", """{"CorrelationId":"b"}""");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => body.Contains("\"N\":1", StringComparison.Ordinal) ? busyWaiter.Task : Task.CompletedTask,
            worker: false,
            onResponseId: ids.Enqueue);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => broker.Has("""done {"CorrelationId":"b"}"""), () => $"one busy waiter holds up everybody else's answer: {broker}");
        Assert.Equal(["a", "b"], ids.Order(StringComparer.Ordinal));
        busyWaiter.SetResult();
        await UntilAsync(() => broker.Has("""done {"CorrelationId":"a","N":2}"""), "the next response to the same wait is not handled");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal(["a", "a", "b"], ids.Order(StringComparer.Ordinal));
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task AResponseReceive_AsksForAsManyMessagesAsThereAreFreePlaces(Cloud cloud)
    {
        var ends = new ConcurrentDictionary<string, TaskCompletionSource>();
        var broker = new CloudBroker();
        for (var i = 0; i < 5; i++)
            broker.SendResponse($"r{i}", $"id-{i}");
        using var subscriber = Subscriber(
            cloud,
            broker,
            body => ends.GetOrAdd(body, _ => NewSignal()).Task,
            worker: false,
            sqs: options => options.ResponseSubscriber.MaxConcurrency = 3,
            serviceBus: options => options.ResponseSubscriber.MaxConcurrency = 3);

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => ends.Count == 3, () => $"not as many responses are handled at once as there are places: {broker}");
        ends["r1"].SetResult();
        await UntilAsync(() => ends.Count == 4, () => $"nothing is received although there is a place: {broker}");
        Assert.Equal([3, 1], broker.AskedFor.Take(2));

        for (var i = 0; i < 5; i++)
            ends.GetOrAdd($"r{i}", _ => NewSignal()).TrySetResult();
        await UntilAsync(() => broker.Count("done") == 5, () => $"not every response is settled: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- options, early ACK

    [Fact]
    public void ThePlaces_AreOneForJobsAndSixteenForResponses()
    {
        var sqs = new SqsAsyncResponseOptions();
        var serviceBus = new AzureServiceBusAsyncResponseOptions();
        Assert.Equal((1, 16, 256), (sqs.WorkerSubscriber.MaxConcurrency, sqs.ResponseSubscriber.MaxConcurrency, sqs.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((1, 16, 256), (serviceBus.WorkerSubscriber.MaxConcurrency, serviceBus.ResponseSubscriber.MaxConcurrency, serviceBus.WorkerSubscriber.MaxWaitingJobs));
    }

    [Theory]
    [InlineData(1, 0, null)]
    [InlineData(0, 256, "MaxConcurrency")]
    [InlineData(-1, 256, "MaxConcurrency")]
    [InlineData(1, -1, "MaxWaitingJobs")]
    public void PlacesOutOfRange_FailStartup(int maxConcurrency, int maxWaitingJobs, string? refused)
    {
        Action[] validations =
        [
            () => SqsMessageDispatcher.ValidateOptions(
                new SqsAsyncResponseOptions(),
                new SqsSubscriberOptions { MaxConcurrency = maxConcurrency, MaxWaitingJobs = maxWaitingJobs },
                SqsSubscriberRole.Worker),
            () => AzureServiceBusMessageDispatcher.ValidateOptions(
                new AzureServiceBusAsyncResponseOptions(),
                new AzureServiceBusSubscriberOptions { MaxConcurrency = maxConcurrency, MaxWaitingJobs = maxWaitingJobs },
                AzureServiceBusSubscriberRole.Worker)
        ];

        foreach (var validate in validations)
        {
            if (refused is null)
                validate();
            else
                Assert.Contains($"WorkerSubscriber.{refused}", Assert.Throws<InvalidOperationException>(validate).Message, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(Cloud.Sqs)]
    [InlineData(Cloud.ServiceBus)]
    public async Task UnderEarlyAck_NobodyCountsPlaces(Cloud cloud)
    {
        // The background workers run the handlers there, as many as they are.
        var slots = new ConcurrentQueue<DeliverySlot?>();
        var broker = new CloudBroker();
        broker.Send("a", "b");
        using var subscriber = Subscriber(
            cloud,
            broker,
            _ =>
            {
                slots.Enqueue(DeliverySlot.Current);
                return Task.CompletedTask;
            },
            sqs: options => options.WorkerSubscriber.UseAckAfterEnqueue(2, 8, TimeSpan.FromSeconds(5)),
            serviceBus: options => options.WorkerSubscriber.UseAckAfterEnqueue(2, 8, TimeSpan.FromSeconds(5)));

        await subscriber.StartAsync(CancellationToken.None);
        await UntilAsync(() => slots.Count == 2, () => $"not every job is run: {broker}");
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        Assert.Equal([null, null], slots);
        Assert.Equal(["done a", "done b", "take a", "take b"], broker.Steps.Where(step => step != "close receiver 1").Order(StringComparer.Ordinal));
    }

    // ---------------------------------------------------------------- helpers

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Text { get; set; }
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>The correlation id of the one request under test.</summary>
    public sealed class AskedFor
    {
        private int _times;

        public TaskCompletionSource<string> Id { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Times => Volatile.Read(ref _times);

        public void Ask(string id)
        {
            Interlocked.Increment(ref _times);
            Id.TrySetResult(id);
        }
    }

    public sealed class AskingFlow(AskedFor asked) : IDurableFlow<string>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, string input)
            => await flow.AwaitStepAsync<Answer>(
                "ask",
                id =>
                {
                    asked.Ask(id);
                    return Task.CompletedTask;
                },
                timeout: TimeSpan.FromDays(1));
    }

    public interface IAnswers
    {
        Task AnswerAsync(string correlationId);
    }

    public sealed class Answers(IAsyncResponsePublisher publisher) : IAnswers
    {
        public Task AnswerAsync(string correlationId) => publisher.SetResponse(new Answer { Text = "yes" }, correlationId);
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What the flow engine does around an in-process wait.</summary>
    private static async Task WaitLikeAFlowAsync(Task answer)
    {
        var slot = DeliverySlot.Current;
        slot?.Leave();
        await answer;
        if (slot is not null)
            await slot.ReturnAsync(CancellationToken.None);
    }

    /// <summary>A flow that waits, gets its answer, and then runs code of its own until the test ends it.</summary>
    private sealed class ResumingFlow
    {
        private readonly TaskCompletionSource _answer = NewSignal();
        private readonly TaskCompletionSource _goesOn = NewSignal();

        public TaskCompletionSource End { get; } = NewSignal();

        public async Task RunAsync()
        {
            await WaitLikeAFlowAsync(_answer.Task);
            _goesOn.SetResult();
            await End.Task;
        }

        /// <summary>
        /// Lets the flow go on while the subscriber is already receiving again: whatever that receive
        /// brings has to wait for its turn.
        /// </summary>
        public async Task ResumeWhileTheNextReceiveWaitsAsync(CloudBroker broker)
        {
            await UntilAsync(() => broker.Receives == 2, () => $"nothing is received while a flow waits: {broker}");
            _answer.SetResult();
            await _goesOn.Task.WaitAsync(HangGuard);
        }
    }

    /// <param name="waitsForLastReceive">
    /// Whether a stop gives the receive under way its time, as it does by default. Not here as a rule: a receive of
    /// <see cref="CloudBroker"/> does not end before a message comes, and the clock of most tests stands still.
    /// </param>
    internal static BackgroundService Subscriber(
        Cloud cloud,
        CloudBroker broker,
        Func<string, Task> handler,
        bool worker = true,
        TimeProvider? clock = null,
        CollectingLogger? logger = null,
        IHostApplicationLifetime? host = null,
        Action<string?>? onResponseId = null,
        Action<SqsAsyncResponseOptions>? sqs = null,
        Action<AzureServiceBusAsyncResponseOptions>? serviceBus = null,
        TimeSpan? beat = null,
        LogLevel minLevel = LogLevel.Trace,
        SubscriberStates? states = null,
        bool waitsForLastReceive = false)
    {
        var ingress = new Mock<IAsyncResponseIngress>();
        ingress.Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>())).Returns<string>(handler);
        ingress.Setup(i => i.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>())).Returns<string, string?>((body, id) =>
        {
            onResponseId?.Invoke(id);
            return handler(body);
        });
        logger ??= new CollectingLogger();
        clock ??= TimeProvider.System;
        TimeSpan? lastReceive = waitsForLastReceive ? null : TimeSpan.Zero;
        if (cloud is Cloud.Sqs)
        {
            var options = new SqsAsyncResponseOptions
            {
                WorkerQueue = "workers",
                ResponseQueue = "responses",
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
            };
            foreach (var role in new[] { options.WorkerSubscriber, options.ResponseSubscriber })
            {
                role.VisibilityTimeout = 3 * (beat ?? Beat);
                role.VisibilityRenewalInterval = beat ?? Beat;
            }

            sqs?.Invoke(options);
            return worker
                ? new SqsWorkerSubscriber(Options.Create(options), broker, ingress.Object, new FromLevel<SqsWorkerSubscriber>(logger, minLevel), host, states) { Clock = clock, LastReceiveLimit = lastReceive }
                : new SqsResponseIngressSubscriber(Options.Create(options), broker, ingress.Object, new FromLevel<SqsResponseIngressSubscriber>(logger, minLevel), states) { Clock = clock, LastReceiveLimit = lastReceive };
        }
        else
        {
            var options = new AzureServiceBusAsyncResponseOptions
            {
                WorkerQueue = "workers",
                ResponseQueue = "responses",
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
            };
            options.WorkerSubscriber.LockRenewalInterval = options.ResponseSubscriber.LockRenewalInterval = beat ?? Beat;
            serviceBus?.Invoke(options);
            return worker
                ? new AzureServiceBusWorkerSubscriber(Options.Create(options), broker, ingress.Object, new FromLevel<AzureServiceBusWorkerSubscriber>(logger, minLevel), host, states) { Clock = clock, LastReceiveLimit = lastReceive }
                : new AzureServiceBusResponseIngressSubscriber(Options.Create(options), broker, ingress.Object, new FromLevel<AzureServiceBusResponseIngressSubscriber>(logger, minLevel), states) { Clock = clock, LastReceiveLimit = lastReceive };
        }
    }

    /// <summary>
    /// A host whose only flow waits for its answer, over SQS as a queue without any settings of its own serves it.
    /// </summary>
    private static async Task<(CloudBroker Broker, VirtualTimeProvider Clock, ServiceProvider Provider, IHostedService[] Hosted)> StartUnrenewedAsync(
        TimeSpan visibility,
        Action<DurableFlowOptions> configure)
    {
        var clock = new VirtualTimeProvider();
        var broker = new CloudBroker { Clock = clock, Visibility = visibility };
        var logger = new CollectingLogger();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Information).AddProvider(new LogTo(logger)));
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ISqsClient>(broker);
        services.AddSingleton<AskedFor>();
        services.AddSingleton(logger);
        services.AddTransient<IAnswers, Answers>();
        services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithSqsTransport(_ => { })
            .WithInMemoryDurableFlows(configure)
            .WithDurableFlow<AskingFlow, string>();
        var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var service in hosted)
        {
            if (service is SqsSubscriberService subscriber)
                (subscriber.Clock, subscriber.LastReceiveLimit) = (clock, TimeSpan.Zero);
            await service.StartAsync(CancellationToken.None);
        }

        await provider.GetRequiredService<IDurableFlows>().StartAsync<AskingFlow, string>("input", "run");
        await provider.GetRequiredService<AskedFor>().Id.Task.WaitAsync(HangGuard);
        return (broker, clock, provider, hosted);
    }

    /// <summary>Answers that flow. It goes on, its messages end with it, and the host stops.</summary>
    private static async Task AnswerAndStopAsync(CloudBroker broker, VirtualTimeProvider clock, ServiceProvider provider, IHostedService[] hosted)
    {
        var asked = provider.GetRequiredService<AskedFor>();
        var id = await asked.Id.Task.WaitAsync(HangGuard);
        await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IAnswers>(answers => answers.AnswerAsync(id));
        var store = provider.GetRequiredService<IFlowStateStore>();
        FlowState? state = null;
        await UntilAsync(
            () => (state = store.LoadAsync("run").GetAwaiter().GetResult())?.Status is FlowRunStatus.Succeeded,
            () => $"the flow does not go on with its answer (status {state?.Status}, {state?.LastMessage}): {string.Join(" | ", provider.GetRequiredService<CollectingLogger>().Messages.TakeLast(12))}");
        Assert.Equal(1, asked.Times);
        Assert.Equal(1, state!.Attempts);
        await UntilAsync(
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(30));
                return broker.Left == 0;
            },
            () => $"{broker.Left} messages are left of a flow that has ended: {broker}");
        foreach (var service in Enumerable.Reverse(hosted))
            await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
    }

    /// <summary>Gives a whole service container's log to one collector.</summary>
    private sealed class LogTo(CollectingLogger logger) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => logger;

        public void Dispose()
        {
        }
    }

    /// <summary>Keeps what is at least as severe as asked for.</summary>
    private sealed class FromLevel<T>(CollectingLogger inner, LogLevel level) : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= level;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }

    /// <summary>
    /// A broker with queues that serves both clients. What was given back is available again at once; what
    /// was settled is gone. A receive waits until a message is there. Every step is recorded in the order it
    /// was asked for: <c>take</c>, <c>hold</c> (a renewal), <c>done</c>, <c>back</c> and <c>close receiver</c>.
    /// Service Bus's rule that a receiver settles and renews nothing once it is closed is kept.
    /// </summary>
    internal sealed class CloudBroker : ISqsClient, IAzureServiceBusClient
    {
        private sealed record Message(string Body, string? CorrelationId)
        {
            private int _deliveries;

            /// <summary>How often it was delivered before the test began.</summary>
            public int DeliveredBefore { get; init; }

            public volatile bool IsGone;

            public int CountDelivery() => DeliveredBefore + Interlocked.Increment(ref _deliveries);
        }

        private readonly ConcurrentDictionary<string, Channel<Message>> _queues = new(StringComparer.Ordinal);
        private readonly ConcurrentQueue<string> _steps = new();
        private readonly ConcurrentQueue<int> _askedFor = new();
        private int _receives;
        private int _receivers;
        private int _left;
        private int _givenUp;
        private int _redrivePolicyReads;
        private readonly ConcurrentQueue<TimeSpan> _visibilities = new();
        private readonly ConcurrentDictionary<string, bool> _settled = new(StringComparer.Ordinal);

        /// <summary>For how long an SQS message was to stay invisible, in the order of the <c>hold</c> steps.</summary>
        public TimeSpan[] Visibilities => [.. _visibilities];

        /// <summary>The receive with this number fails.</summary>
        public int FailReceive { get; init; }

        /// <summary>The receive with this number finds nothing and says so.</summary>
        public int EmptyReceive { get; init; }

        /// <summary>
        /// What lies between the moment at which a receive has taken its messages and its return: the way of the answer.
        /// Given up meanwhile, the receive leaves them taken, and nobody has them.
        /// </summary>
        public Func<Task> AnswerArrives { get; init; } = () => Task.CompletedTask;

        /// <summary>How many receives were given up before they ended.</summary>
        public int GivenUp => Volatile.Read(ref _givenUp);

        /// <summary>What the queue says of its redrive policy.</summary>
        public Func<Task<string?>> OnRedrivePolicy { get; init; } = () => Task.FromResult<string?>("""{"maxReceiveCount":"5"}""");

        /// <summary>How often it was asked.</summary>
        public int RedrivePolicyReads => Volatile.Read(ref _redrivePolicyReads);

        /// <summary>For how long a Service Bus message lives; for ever by default.</summary>
        public TimeSpan? TimeToLive { get; init; }

        /// <summary>Whether the message with this body has been settled for good, and not only asked to be.</summary>
        public bool IsSettled(string body) => _settled.ContainsKey(body);

        /// <summary>How the settlement of a body's message goes.</summary>
        public Func<string, Task> OnDone { get; init; } = _ => Task.CompletedTask;

        /// <summary>What lies between the moment at which a message is available again and the answer to whoever has given it back.</summary>
        public Func<string, Task> OnBack { get; init; } = _ => Task.CompletedTask;

        /// <summary>How a renewal goes.</summary>
        public Func<ValueTask> OnHold { get; init; } = () => ValueTask.CompletedTask;

        public TimeProvider Clock { get; init; } = TimeProvider.System;

        /// <summary>How long a Service Bus lock lasts; not told by default.</summary>
        public TimeSpan? LockDuration { get; init; }

        /// <summary>After how long an SQS message that nobody has deleted is delivered once more. Never by default. Nothing renews it.</summary>
        public TimeSpan? Visibility { get; init; }

        /// <summary>The SQS messages that are not deleted yet, delayed ones included.</summary>
        public int Left => Volatile.Read(ref _left);

        public string[] Steps => [.. _steps];

        /// <summary>What each receive asked for at most.</summary>
        public int[] AskedFor => [.. _askedFor];

        public int Receives => Volatile.Read(ref _receives);

        public bool Has(string step) => _steps.Contains(step);

        /// <summary>How many steps there are of that name, or that begin with it.</summary>
        public int Count(string step) => _steps.Count(one => one == step || one.StartsWith(step + " ", StringComparison.Ordinal));

        public override string ToString() => $"[{string.Join(", ", _steps)}]";

        /// <summary>Sends jobs, or responses that carry their correlation id in the body, to whichever queue is read.</summary>
        public void Send(params string[] bodies)
        {
            foreach (var body in bodies)
                SendResponse(body, correlationId: null);
        }

        public void SendResponse(string body, string? correlationId) => Put(new Message(body, correlationId));

        /// <summary>A message that has been delivered <paramref name="times"/> times already, and was not settled.</summary>
        public void SendDeliveredBefore(string body, int times) => Put(new Message(body, CorrelationId: null) { DeliveredBefore = times });

        private void Put(Message message)
        {
            // A test runs one subscriber, so the copies in the other queues are never seen.
            foreach (var queue in new[] { "workers", "workers.fifo", "responses" })
                Queue(queue).Writer.TryWrite(message);
        }

        private Channel<Message> Queue(string name) => _queues.GetOrAdd(name, _ => Channel.CreateUnbounded<Message>());

        private async Task<List<Message>> TakeAsync(string queue, int maxMessages, CancellationToken cancellationToken)
        {
            _askedFor.Enqueue(maxMessages);
            var number = Interlocked.Increment(ref _receives);
            if (number == FailReceive)
                throw new ServiceBusException("the link was lost", ServiceBusFailureReason.ServiceCommunicationProblem);
            if (number == EmptyReceive)
                return [];

            try
            {
                var available = Queue(queue).Reader;
                await available.WaitToReadAsync(cancellationToken);

                // One that was given up takes nothing more, also when it hears of that late: a message may have come back by then.
                cancellationToken.ThrowIfCancellationRequested();
                var batch = new List<Message>();
                while (batch.Count < maxMessages && available.TryRead(out var message))
                {
                    _steps.Enqueue($"take {message.Body}");
                    batch.Add(message);
                }

                await AnswerArrives().WaitAsync(cancellationToken);
                return batch;
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref _givenUp);
                throw;
            }
        }

        private async ValueTask DoneAsync(string body)
        {
            _steps.Enqueue($"done {body}");
            await OnDone(body);
            _settled[body] = true;
        }

        private async ValueTask BuryAsync(string body)
        {
            _steps.Enqueue($"dead {body}");
            await OnDone(body);
            _settled[body] = true;
        }

        private ValueTask Back(string queue, Message message)
        {
            _steps.Enqueue($"back {message.Body}");
            Queue(queue).Writer.TryWrite(message);
            return new ValueTask(OnBack(message.Body));
        }

        private ValueTask Hold(string body)
        {
            _steps.Enqueue($"hold {body}");
            return OnHold();
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        // ------------------------------------------------ SQS

        public Task<string> GetQueueUrlAsync(string queueName, CancellationToken cancellationToken = default) => Task.FromResult(queueName);

        public Task<string> CreateQueueAsync(string queueName, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<string> GetQueueArnAsync(string queueUrl, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<string?> GetRedrivePolicyAsync(string queueUrl, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _redrivePolicyReads);
            return OnRedrivePolicy();
        }

        public Task SetQueueAttributesAsync(string queueUrl, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<string> SendMessageAsync(SqsOutboundMessage message, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _left);
            _ = AppearAsync(message.QueueUrl, new Message(message.Body, message.CorrelationId), TimeSpan.FromSeconds(message.DelaySeconds ?? 0));
            return Task.FromResult(Guid.NewGuid().ToString("N"));
        }

        /// <summary>Makes <paramref name="message"/> visible after <paramref name="wait"/>, unless it has been deleted by then.</summary>
        private async Task AppearAsync(string queue, Message message, TimeSpan wait)
        {
            if (wait > TimeSpan.Zero)
                await Task.Delay(wait, Clock);
            if (!message.IsGone)
                Queue(queue).Writer.TryWrite(message);
        }

        private async ValueTask DeleteAsync(Message message)
        {
            await DoneAsync(message.Body);
            if (!message.IsGone)
                Interlocked.Decrement(ref _left);
            message.IsGone = true;
        }

        async Task<IReadOnlyList<SqsTransportDelivery>> ISqsClient.ReceiveMessagesAsync(SqsReceiveRequest request, CancellationToken cancellationToken)
        {
            var taken = await TakeAsync(request.QueueUrl, request.MaxMessages, cancellationToken);
            foreach (var message in taken)
            {
                if (Visibility is { } visibility)
                    _ = AppearAsync(request.QueueUrl, message, visibility);
            }

            return
            [
                .. taken.Select(message => new SqsTransportDelivery(
                    request.QueueUrl,
                    message.Body,
                    MessageId: message.Body,
                    ReceiptHandle: message.Body,
                    ReceiveCount: message.CountDelivery(),
                    message.CorrelationId is { } id ? new Dictionary<string, string> { ["correlationId"] = id } : [],
                    () => DeleteAsync(message),
                    (visibility, _) =>
                    {
                        if (visibility == TimeSpan.Zero)
                            return Back(request.QueueUrl, message);

                        _visibilities.Enqueue(visibility);
                        return Hold(message.Body);
                    }))
            ];
        }

        // ------------------------------------------------ Service Bus

        public IAzureServiceBusSender CreateSender(string queue) => new Sender(this, queue);

        public IAzureServiceBusReceiver CreateReceiver(string queue, AzureServiceBusSubscriberOptions subscriberOptions)
            => new Receiver(this, queue, Interlocked.Increment(ref _receivers), subscriberOptions.PrefetchCount);

        private sealed class Sender(CloudBroker broker, string queue) : IAzureServiceBusSender
        {
            public Task SendMessageAsync(AzureServiceBusOutboundMessage message, CancellationToken cancellationToken = default)
            {
                broker.Queue(queue).Writer.TryWrite(new Message(message.Body, message.CorrelationId));
                return Task.CompletedTask;
            }

            public Task CloseAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        private sealed class Receiver(CloudBroker broker, string queue, int number, int prefetchCount) : IAzureServiceBusReceiver
        {
            /// <summary>The free places of the prefetch window; not used without one.</summary>
            private readonly SemaphoreSlim _window = new(prefetchCount);
            private int _settledSinceTold;
            private volatile bool _closed;

            public async Task<IReadOnlyList<AzureServiceBusTransportDelivery>> ReceiveMessagesAsync(int maxMessages, TimeSpan maxWaitTime, CancellationToken cancellationToken = default)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                if (prefetchCount > 0)
                {
                    maxMessages = 1; // as the worker asks for them
                    await _window.WaitAsync(cancellationToken);
                }

                var taken = await broker.TakeAsync(queue, maxMessages, cancellationToken);
                return [.. taken.Select(Delivery)];
            }

            public Task CloseAsync(CancellationToken cancellationToken = default)
            {
                broker._steps.Enqueue($"close receiver {number}");
                _closed = true;
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;

            private AzureServiceBusTransportDelivery Delivery(Message message)
            {
                var lockedUntil = broker.LockDuration is { } duration ? broker.Clock.GetUtcNow() + duration : default;
                return new AzureServiceBusTransportDelivery(
                    queue,
                    message.Body,
                    MessageId: message.Body,
                    message.CorrelationId,
                    SequenceNumber: 1,
                    DeliveryCount: message.CountDelivery(),
                    new Dictionary<string, object?>(),
                    () => SettleAsync(() => broker.DoneAsync(message.Body)),
                    () => SettleAsync(() => broker.Back(queue, message)),
                    (_, _) => SettleAsync(() => broker.BuryAsync(message.Body)),
                    _ => Open(() => broker.Hold(message.Body)),
                    () => lockedUntil)
                {
                    TimeToLive = broker.TimeToLive,
                    ExpiresAt = broker.Clock.GetUtcNow() + broker.TimeToLive
                };
            }

            private ValueTask Open(Func<ValueTask> call)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                return call();
            }

            private async ValueTask SettleAsync(Func<ValueTask> settle)
            {
                await Open(settle);
                if (prefetchCount == 0)
                    return;

                // The rule of the AMQP library (Microsoft.Azure.Amqp 2.7, AmqpLink.OnDeliverySettled): Service
                // Bus is told of free places only after two thirds of the window, at most 100, were settled.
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
