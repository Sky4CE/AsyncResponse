using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Reflection;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68 regressions for the RabbitMQ transport on RabbitMQ.Client 7.3. The consumer tests run the
/// real channel adapter, dispatcher and subscriber over <see cref="ClientChannel"/>, which reproduces
/// what they all turn on: everything the client tells a consumer, the broker's cancel included, goes
/// through one loop in arrival order, and the channel's close and dispose wait for that loop.
/// </summary>
public class Round68RabbitMqTests
{
    /// <summary>Hang guard: nothing here is expected to take this long.</summary>
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    /// <summary>A bound the test wants to see lapse.</summary>
    private static readonly TimeSpan ShortBound = TimeSpan.FromMilliseconds(50);

    /// <summary>A <c>consumer_timeout</c> that any delivery being handled has already outlived.</summary>
    private static readonly TimeSpan TimeoutPassed = TimeSpan.FromTicks(1);

    /// <summary>Stands in for the client's delivery activity: ambient while the client hands a delivery over.</summary>
    private static readonly AsyncLocal<string?> Ambient = new();

    /// <summary>What it takes to get from nothing to a running consumer, in order.</summary>
    public enum BuildStep
    {
        Connect,
        OpenChannel,
        DeclareQueue,
        SetQos,
        Consume
    }

    // ---------------------------------------------------------------- handlers off the client's loop

    [Fact]
    public async Task Consume_ReturnsToTheClientAtOnce_AndRunsTheHandlersOneAtATimeInArrivalOrder()
    {
        // Red-on-old: the client's callback ran the handler itself, so the first delivery held the
        // client's loop until its handler returned.
        var channel = new ClientChannel();
        var releaseFirst = NewSignal();
        var allHandled = NewSignal();
        var handled = new ConcurrentQueue<string>();
        var running = 0;
        var overlapped = false;
        await channel.Adapter.BasicConsumeAsync("worker.q", async delivery =>
        {
            if (Interlocked.Increment(ref running) != 1)
                overlapped = true;
            if (delivery.DeliveryTag == 1)
                await releaseFirst.Task;

            handled.Enqueue($"{Encoding.UTF8.GetString(delivery.Body.Span)} under {Ambient.Value}");
            Interlocked.Decrement(ref running);
            if (delivery.DeliveryTag == 1)
                throw new InvalidOperationException("handler boom"); // must not end the consumer
            if (delivery.DeliveryTag == 3)
                allHandled.TrySetResult();
        });

        await channel.DeliverAsync(1, "m1").WaitAsync(Wait);
        await channel.DeliverAsync(2, "m2").WaitAsync(Wait);
        await channel.DeliverAsync(3, "m3").WaitAsync(Wait);
        releaseFirst.TrySetResult();
        await allHandled.Task.WaitAsync(Wait);

        Assert.False(overlapped);
        // Each with the body and the ambient context it arrived with, although the client has taken
        // the body's memory back and moved on since.
        Assert.Equal(["m1 under delivery 1", "m2 under delivery 2", "m3 under delivery 3"], handled.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeliveriesStillWaitingWhenTheBrokerTookThemBack_AreNeverStarted(bool channelDies)
    {
        // Red-on-old (consumer_timeout): the running handler held the client's loop, so the cancel was
        // seen only after every delivery ahead of it had run — jobs the broker had already given to
        // another consumer. A dead channel was noticed at once before, and still must be.
        var lost = new ClientChannel(TimeoutPassed);
        var next = new ClientChannel();
        var jobs = new Jobs(held: "m1");
        var subscriber = NewSubscriber(RabbitOptions(), jobs, new CapturingLogger(), new ClientConnectionFactory(new ClientConnection(lost), new ClientConnection(next)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await lost.WaitForConsumerAsync();
            _ = lost.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = lost.DeliverAsync(2, "m2");
            _ = lost.DeliverAsync(3, "m3");

            if (channelDies)
                lost.ShutDown(406, "PRECONDITION_FAILED");
            else
                await lost.CancelByBrokerAsync().WaitAsync(Wait); // seen although m1 still runs

            // The next consumer starts only once the lost one has nothing left to run, so its first
            // job shows whether m2 and m3 were started.
            jobs.Release();
            await next.WaitForConsumerAsync();
            _ = next.DeliverAsync(1, "sentinel");
            await jobs.WaitForStartAsync("sentinel");

            Assert.Equal(["m1", "sentinel"], jobs.Started);
            Assert.Empty(lost.Events.Except(["ack:1", "close"])); // m2 and m3 were not settled either
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    [Theory]
    [InlineData(30)]
    [InlineData(null)]
    public async Task DeliveriesStillWaitingWhenTheirQueueIsDeleted_AllRun_BeforeTheSubscriberConsumesAgain(int? consumerTimeoutMinutes)
    {
        // The same basic.cancel, but from a deleted queue nothing is redelivered: a job dropped here is
        // lost. The code before this round ran them all, because it learned of the cancel only
        // afterwards; learning of it at once must not cost them.
        var deleted = new ClientChannel(consumerTimeoutMinutes is { } minutes ? TimeSpan.FromMinutes(minutes) : null);
        var next = new ClientChannel();
        var jobs = new Jobs(held: "m1");
        var subscriber = NewSubscriber(RabbitOptions(), jobs, new CapturingLogger(), new ClientConnectionFactory(new ClientConnection(deleted), new ClientConnection(next)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await deleted.WaitForConsumerAsync();
            _ = deleted.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = deleted.DeliverAsync(2, "m2");
            _ = deleted.DeliverAsync(3, "m3");
            await deleted.CancelByBrokerAsync().WaitAsync(Wait);

            jobs.Release();
            await next.WaitForConsumerAsync();
            _ = next.DeliverAsync(1, "sentinel");
            await jobs.WaitForStartAsync("sentinel");

            Assert.Equal(["m1", "m2", "m3", "sentinel"], jobs.Started);
            Assert.Equal(["ack:1", "ack:2", "ack:3", "close"], deleted.Events); // on the channel they came in on
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    [Fact]
    public async Task EarlyAck_DeliveriesWaitingForAFullQueue_AllRunWhenTheirQueueIsDeleted()
    {
        // As above for the delivery parked on the full background queue and the one behind it.
        var options = RabbitOptions();
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5));
        var deleted = new ClientChannel(TimeSpan.FromMinutes(30));
        var next = new ClientChannel();
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, new ClientConnectionFactory(new ClientConnection(deleted), new ClientConnection(next)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await deleted.WaitForConsumerAsync();
            _ = deleted.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = deleted.DeliverAsync(2, "m2"); // takes the only slot
            _ = deleted.DeliverAsync(3, "m3"); // parks
            _ = deleted.DeliverAsync(4, "m4"); // waits behind it
            await logger.WaitForAsync("is full; pausing");
            await deleted.CancelByBrokerAsync().WaitAsync(Wait);

            jobs.Release();
            await next.WaitForConsumerAsync();
            _ = next.DeliverAsync(1, "sentinel");
            await jobs.WaitForStartAsync("sentinel");

            Assert.Equal(["m1", "m2", "m3", "m4", "sentinel"], jobs.Started);
            Assert.Equal(["ack:1", "ack:2", "ack:3", "ack:4", "close"], deleted.Events);
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    [Fact]
    public async Task EarlyAck_ADeliveryParkedOnTheFullQueue_IsGivenUpWhenItsConsumerTimesOut()
    {
        // Red-on-old: the parked delivery held the client's loop, so the broker's cancel was seen only
        // once a slot had freed — by then the job was queued here as well as redelivered elsewhere.
        var options = RabbitOptions();
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(5));
        var lost = new ClientChannel(TimeoutPassed);
        var next = new ClientChannel();
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, new ClientConnectionFactory(new ClientConnection(lost), new ClientConnection(next)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await lost.WaitForConsumerAsync();
            _ = lost.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = lost.DeliverAsync(2, "m2"); // takes the only slot
            _ = lost.DeliverAsync(3, "m3"); // parks
            _ = lost.DeliverAsync(4, "m4"); // waits behind it
            await logger.WaitForAsync("is full; pausing");

            await lost.CancelByBrokerAsync().WaitAsync(Wait);
            await next.WaitForConsumerAsync(); // while m1 still runs: it was ACKed at enqueue

            // One background worker, first in, first out: anything queued before the sentinel runs
            // before it.
            _ = next.DeliverAsync(1, "sentinel");
            jobs.Release();
            await jobs.WaitForStartAsync("sentinel");

            Assert.Equal(["m1", "m2", "sentinel"], jobs.Started);
            Assert.Equal(["ack:1", "ack:2", "close"], lost.Events);
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    [Theory]
    [InlineData("this process", false, true)]
    [InlineData("consumer_timeout", true, true)]
    [InlineData("deleted queue", false, false)]
    public async Task AConsumerCancel_RevokesTheRunningDelivery_OnlyWhenTheBrokerTookItBack(string cause, bool revoked, bool endsAtOnce)
    {
        // Red-on-old: no cancel reached the consumer while its handler ran. All three arrive through
        // the same client event. After our own, at a stop, the running job is still ours to ACK, and so
        // is one whose queue is gone: that consumer ends only once it has nothing left to handle.
        var channel = new ClientChannel(cause == "consumer_timeout" ? TimeoutPassed : TimeSpan.FromMinutes(30));
        var started = new TaskCompletionSource<RabbitMqDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = NewSignal();
        var consumer = await channel.Adapter.BasicConsumeAsync("worker.q", async delivery =>
        {
            started.TrySetResult(delivery);
            await release.Task;
        });
        _ = channel.DeliverAsync(1, "m1");
        var running = await started.Task.WaitAsync(Wait);

        if (cause == "this process")
            await channel.Adapter.BasicCancelAsync(consumer.ConsumerTag);
        else
            await channel.CancelByBrokerAsync().WaitAsync(Wait);
        if (endsAtOnce)
            await consumer.Terminated.WaitAsync(Wait);

        Assert.Equal(endsAtOnce, consumer.Terminated.IsCompleted);
        Assert.Equal(revoked, running.CancellationToken.IsCancellationRequested);
        release.TrySetResult();
        Assert.Contains(cause == "deleted queue" ? "deleted" : cause, await consumer.Terminated.WaitAsync(Wait));
    }

    [Theory]
    [InlineData("4.2.9", false)]
    [InlineData("4.3.0", true)]
    public async Task ABrokersCancel_CanMeanConsumerTimeout_OnlyFromRabbitMq43On(string version, bool revoked)
    {
        // Before 4.3 the broker closes the channel for that, so there a cancel always means that the
        // queue is gone, however long the running handler has taken: BrokerConsumerTimeout may be set
        // below the broker's own value.
        var channel = new ClientChannel();
        var connection = new Mock<IConnection>();
        connection.SetupGet(c => c.ServerProperties).Returns(ServerProperties("RabbitMQ", version));
        connection
            .Setup(c => c.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(channel.Client);
        var adapter = await new RabbitMqConnectionAdapter(connection.Object, TimeoutPassed).CreateChannelAsync();
        var started = new TaskCompletionSource<RabbitMqDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = NewSignal();
        var consumer = await adapter.BasicConsumeAsync("worker.q", async delivery =>
        {
            started.TrySetResult(delivery);
            await release.Task;
        });
        _ = channel.DeliverAsync(1, "m1");
        var running = await started.Task.WaitAsync(Wait);

        await channel.CancelByBrokerAsync().WaitAsync(Wait);

        Assert.Equal(revoked, running.CancellationToken.IsCancellationRequested);
        release.TrySetResult();
        await consumer.HandlersDone.WaitAsync(Wait);
    }

    [Theory]
    [InlineData("RabbitMQ", "3.13.7", false)]
    [InlineData("RabbitMQ", "4.2.0-rc.1", false)]
    [InlineData("RabbitMQ", "4.3.0-beta.2", true)]
    [InlineData("RabbitMQ", "4.10.1", true)]
    [InlineData("RabbitMQ", "5.0.0", true)]
    [InlineData("RabbitMQ", "main", true)]
    [InlineData("RabbitMQ", null, true)]
    [InlineData("LavinMQ", "2.1.0", true)]
    [InlineData(null, null, true)]
    public void ABrokerMayCancelForConsumerTimeout_UnlessItIsKnownToBeOlder(string? product, string? version, bool may)
        => Assert.Equal(may, RabbitMqConnectionAdapter.MayCancelForConsumerTimeout(product is null ? null : ServerProperties(product, version)));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ALostConsumer_StillEnds_WhenACallbackOnItsDeliverysTokenThrows(bool channelDies)
    {
        // Red without the guard in RabbitMqDeliveryPump.Revoke: cancelling the token rethrows what the
        // callback threw, so the client's event handler failed, the subscriber never learned that the
        // consumer was gone, and the pump never ended.
        var channel = new ClientChannel(TimeoutPassed);
        var registered = NewSignal();
        var release = NewSignal();
        var consumer = await channel.Adapter.BasicConsumeAsync("worker.q", async delivery =>
        {
            delivery.CancellationToken.Register(static () => throw new InvalidOperationException("callback boom"));
            registered.TrySetResult();
            await release.Task;
        });
        _ = channel.DeliverAsync(1, "m1");
        await registered.Task.WaitAsync(Wait);

        if (channelDies)
            channel.ShutDown(406, "PRECONDITION_FAILED");
        else
            await channel.CancelByBrokerAsync().WaitAsync(Wait);

        await consumer.Terminated.WaitAsync(Wait);
        release.TrySetResult();
        await consumer.HandlersDone.WaitAsync(Wait);
    }

    // ---------------------------------------------------------------- rebuild after a lost consumer

    [Fact]
    public async Task Rebuild_DisposesTheLostConnectionFirst_ThenWaitsForTheHandlerItLeftRunning()
    {
        // Red-on-old: the client's dispose waited for the running handler, so the broker held the
        // lost channel's other deliveries for as long. Now nothing but the subscriber's own wait
        // keeps the redelivered job from overlapping this handler.
        var options = RabbitOptions();
        options.WorkerSubscriber.BackgroundDrainTimeout = Wait;
        var lost = new ClientChannel(TimeoutPassed);
        var next = new ClientChannel();
        var lostConnection = new ClientConnection(lost);
        var factory = new ClientConnectionFactory(lostConnection, new ClientConnection(next));
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, factory);

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await lost.WaitForConsumerAsync();
            _ = lost.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = lost.CancelByBrokerAsync();

            await lostConnection.WaitForDisposeAsync(); // m1 still runs
            await logger.WaitForAsync("handler it left running");
            Assert.Equal(1, factory.Connects);

            jobs.Release();
            await next.WaitForConsumerAsync();
            Assert.Equal(["m1"], jobs.Finished);
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    [Fact]
    public async Task Rebuild_ConsumesAgainBesideAHandlerThatNeverReturns_OnceBackgroundDrainTimeoutLapses()
    {
        // Red-on-old: the rebuild waited inside the client's dispose, which this side could not bound.
        var options = RabbitOptions();
        options.WorkerSubscriber.BackgroundDrainTimeout = ShortBound;
        var lost = new ClientChannel(TimeoutPassed);
        var next = new ClientChannel();
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, new ClientConnectionFactory(new ClientConnection(lost), new ClientConnection(next)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await lost.WaitForConsumerAsync();
            _ = lost.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = lost.CancelByBrokerAsync();

            await next.WaitForConsumerAsync();
            _ = next.DeliverAsync(1, "m2");
            await jobs.WaitForStartAsync("m2");

            Assert.DoesNotContain("m1", jobs.Finished);
            Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("consuming again beside it", StringComparison.Ordinal));
        }
        finally
        {
            jobs.Release();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }
    }

    // ---------------------------------------------------------------- the stop budget

    [Fact]
    public async Task Stop_DoesNotWaitAgainForAHandlerThatOutlivedTheInFlightWait()
    {
        // Red-on-old: past its own bounded wait the stop closed and disposed the channel, and the
        // client's close and dispose waited for the same handler again, up to 22 s over the budget.
        var options = RabbitOptions();
        options.WorkerSubscriber.BackgroundDrainTimeout = ShortBound;
        var channel = new ClientChannel();
        var connection = new ClientConnection(channel);
        var jobs = new Jobs(held: "m1");
        var subscriber = NewSubscriber(options, jobs, new CapturingLogger(), new ClientConnectionFactory(connection));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await channel.WaitForConsumerAsync();
            _ = channel.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");

            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);

            Assert.Empty(jobs.Finished);
            Assert.Equal(["close"], channel.Events); // un-ACKed, so the broker redelivers it
            Assert.Equal(0, connection.AbortCalls); // closed properly, not given up on
        }
        finally
        {
            jobs.Release();
        }
    }

    [Fact]
    public async Task Stop_AbandonsAConsumerCancelTheBrokerNeverConfirms_ThenStillDrainsAndCloses()
    {
        // Red-on-old: the client ignores the cancel's token once the request is sent, so a broker that
        // stopped answering held the stop for the client's own 20 s before the drain even began.
        var options = RabbitOptions();
        options.ShutdownTimeout = ShortBound;
        var channel = new ClientChannel { CancelHangs = true };
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, new ClientConnectionFactory(new ClientConnection(channel)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await channel.WaitForConsumerAsync();
            _ = channel.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");

            var stopping = subscriber.StopAsync(CancellationToken.None);
            await logger.WaitForAsync("before the channel closes"); // the drain waits for m1
            jobs.Release();
            await stopping.WaitAsync(Wait);

            Assert.Equal(["ack:1", "close"], channel.Events);
            Assert.Contains(logger.Entries, entry => entry.Level == LogLevel.Warning
                && entry.Exception is TimeoutException
                && entry.Message.Contains("consumer cancel", StringComparison.Ordinal));
        }
        finally
        {
            jobs.Release();
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task ADisposeTheClientNeverCompletes_HoldsUpNeitherTheStopNorTheRebuild(bool channelHangs, bool hostStops)
    {
        // Red-on-old: both disposes were awaited without a bound, and disposing a channel that is still
        // open waits for the client's own 20 s when the broker does not answer.
        var options = RabbitOptions();
        options.ShutdownTimeout = ShortBound;
        var first = new ClientChannel { DisposeHangs = channelHangs };
        var second = new ClientChannel();
        var subscriber = NewSubscriber(
            options,
            new Jobs(),
            new CapturingLogger(),
            new ClientConnectionFactory(new ClientConnection(first) { DisposeHangs = !channelHangs }, new ClientConnection(second)));

        await subscriber.StartAsync(CancellationToken.None);
        await first.WaitForConsumerAsync();
        if (!hostStops)
        {
            _ = first.CancelByBrokerAsync();
            await second.WaitForConsumerAsync();
        }

        await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
    }

    // ---------------------------------------------------------------- a stop or dispose during a build

    [Theory]
    [InlineData(BuildStep.Connect)]
    [InlineData(BuildStep.OpenChannel)]
    [InlineData(BuildStep.DeclareQueue)]
    [InlineData(BuildStep.SetQos)]
    [InlineData(BuildStep.Consume)]
    public async Task Stop_DuringARebuildTheBrokerDoesNotAnswer_DrainsTheAlreadyAckedJobsAtOnce(BuildStep unanswered)
    {
        // Red-on-old: the client ignores the caller's token once a request is sent, so the stop waited
        // out the client's own timeout, and then both disposes, before the drain began. Here the
        // answer never comes, so the old stop never got to the drain at all.
        var options = RabbitOptions();
        options.DeclareTopology = true;
        options.ShutdownTimeout = ShortBound;
        options.HostShutdownTimeout = null;
        options.WorkerSubscriber.UseAckAfterEnqueue(1, 8, Wait);
        var lost = new ClientChannel();
        var rebuilt = new ClientChannel { Unanswered = unanswered };
        var jobs = new Jobs(held: "m1");
        var logger = new CapturingLogger();
        var subscriber = NewSubscriber(options, jobs, logger, new ClientConnectionFactory(new ClientConnection(lost), new ClientConnection(rebuilt)));

        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await lost.WaitForConsumerAsync();
            _ = lost.DeliverAsync(1, "m1");
            await jobs.WaitForStartAsync("m1");
            _ = lost.DeliverAsync(2, "m2");
            await lost.WaitForEventAsync("ack:2"); // queued behind m1; the broker has forgotten both
            _ = lost.CancelByBrokerAsync();
            await rebuilt.WaitForUnansweredRequestAsync();

            var stopping = subscriber.StopAsync(CancellationToken.None);
            await logger.WaitForAsync("Draining RabbitMQ");
            Assert.Empty(rebuilt.Events); // its dispose, which may cost the whole bound, comes later
            jobs.Release();
            await stopping.WaitAsync(Wait);

            Assert.Equal(["m1", "m2"], jobs.Finished);
        }
        finally
        {
            jobs.Release();
        }
    }

    [Theory]
    [InlineData(BuildStep.Connect, false)]
    [InlineData(BuildStep.OpenChannel, false)]
    [InlineData(BuildStep.Connect, true)]
    [InlineData(BuildStep.OpenChannel, true)]
    public async Task AStopOrDispose_DuringABuild_ReturnsWithoutTheAnswer_AndDisposesWhatStillComesOfIt(BuildStep unanswered, bool publisher)
    {
        // Red-on-old: the stop, or the publisher's dispose behind the gate its publisher held, waited
        // for the answer.
        var channel = new ClientChannel { Unanswered = unanswered };
        var connection = new ClientConnection(channel);
        var factory = new ClientConnectionFactory(connection);
        if (publisher)
        {
            var transport = new RabbitMqWorkerTransport(Options.Create(RabbitOptions()), factory);
            var publishing = transport.PublishAsync(Job("c1"));
            await channel.WaitForUnansweredRequestAsync();
            await transport.DisposeAsync().AsTask().WaitAsync(Wait);
            await Assert.ThrowsAsync<ObjectDisposedException>(() => publishing.WaitAsync(Wait));
        }
        else
        {
            var subscriber = NewSubscriber(RabbitOptions(), new Jobs(), new CapturingLogger(), factory);
            await subscriber.StartAsync(CancellationToken.None);
            await channel.WaitForUnansweredRequestAsync();
            await subscriber.StopAsync(CancellationToken.None).WaitAsync(Wait);
        }

        channel.AnswerLate();

        // Nobody else holds what the late answer created.
        if (unanswered == BuildStep.Connect)
            await connection.WaitForDisposeAsync();
        else
            await channel.WaitForEventAsync("close");
    }

    [Fact]
    public async Task PublisherDispose_DuringATopologyDeclare_WaitsNeitherForTheAnswerNorForTheHalfBuiltChannelsDispose()
    {
        // Red-on-old: the publisher held the gate through the declare and then through an unbounded
        // dispose of the channel it had built so far, 20 s each in the client.
        var options = RabbitOptions();
        options.DeclareTopology = true;
        options.ShutdownTimeout = ShortBound;
        var channel = new ClientChannel { Unanswered = BuildStep.DeclareQueue, DisposeHangs = true };
        var transport = new RabbitMqWorkerTransport(Options.Create(options), new ClientConnectionFactory(new ClientConnection(channel)));
        var publishing = transport.PublishAsync(Job("c1"));
        await channel.WaitForUnansweredRequestAsync();

        await transport.DisposeAsync().AsTask().WaitAsync(Wait);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => publishing.WaitAsync(Wait));
    }

    [Fact]
    public async Task Publish_GivenUpByItsCallerDuringABuild_DoesNotWaitForTheAnswer()
    {
        // Red-on-old: the caller's token was only observed again once the broker had answered.
        var channel = new ClientChannel { Unanswered = BuildStep.OpenChannel };
        var transport = new RabbitMqWorkerTransport(Options.Create(RabbitOptions()), new ClientConnectionFactory(new ClientConnection(channel)));
        using var givenUp = new CancellationTokenSource();
        var publishing = transport.PublishAsync(Job("c1"), givenUp.Token);
        await channel.WaitForUnansweredRequestAsync();

        givenUp.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publishing.WaitAsync(Wait));
    }

    // ---------------------------------------------------------------- publisher dispose

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublisherDispose_EndsAConnectAttemptInProgress_AndTurnsTheWaitingPublishersAway(bool cancellationCallbackThrows)
    {
        // Red-on-old: the dispose queued behind the connecting publisher and behind every one parked
        // after it, each free to start an attempt of its own (30 s while the broker's address is
        // unreachable). This attempt ends only when it is cancelled, so the old dispose never returned.
        // Second row: a callback that throws while the attempt is cancelled must not end the dispose.
        var broker = new UnreachableBroker(cancellationCallbackThrows);
        var transport = new RabbitMqWorkerTransport(Options.Create(RabbitOptions()), broker);
        var connecting = transport.PublishAsync(Job("c1"));
        var parked = transport.PublishAsync(Job("c2"));

        await transport.DisposeAsync().AsTask().WaitAsync(Wait);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => connecting.WaitAsync(Wait));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => parked.WaitAsync(Wait));
        Assert.Equal(1, broker.Attempts);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PublisherDispose_BoundsADisposeTheClientNeverCompletes(bool channelHangs)
    {
        // Red-on-old: the closes were bounded, the disposes that follow them were not.
        var options = RabbitOptions();
        options.ShutdownTimeout = ShortBound;
        var channel = new ClientChannel { DisposeHangs = channelHangs };
        var transport = new RabbitMqWorkerTransport(
            Options.Create(options),
            new ClientConnectionFactory(new ClientConnection(channel) { DisposeHangs = !channelHangs }));
        await transport.PublishAsync(Job("c1"));

        await transport.DisposeAsync().AsTask().WaitAsync(Wait);
    }

    // ---------------------------------------------------------------- TLS

    [Fact]
    public void ConnectionFactory_AnAmqpsString_RequiresACertificateThatCarriesItsHostName()
    {
        // Red with RabbitMQ.Client before 7.3, which accepted a certificate issued for another name
        // (RemoteCertificateNameMismatch) whenever the connection string turned TLS on.
        var overTls = CreateFactory(new RabbitMqAsyncResponseOptions { ConnectionString = "amqps://ops:pw@broker.example:5671/prod" });
        var plain = CreateFactory(new RabbitMqAsyncResponseOptions { HostName = "broker.example", Port = 5671 });

        Assert.True(overTls.Ssl.Enabled);
        Assert.Equal("broker.example", overTls.Ssl.ServerName);
        Assert.Equal(SslPolicyErrors.None, overTls.Ssl.AcceptablePolicyErrors);
        Assert.False(plain.Ssl.Enabled); // as documented: only an amqps:// string turns TLS on
    }

    private static ConnectionFactory CreateFactory(RabbitMqAsyncResponseOptions options)
        => Assert.IsType<ConnectionFactory>(typeof(RabbitMqConnectionFactoryAdapter)
            .GetMethod("CreateFactory", BindingFlags.NonPublic | BindingFlags.Static)!
            .Invoke(null, [options]));

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What a broker says about itself on connecting; strings arrive as their UTF-8 bytes.</summary>
    private static Dictionary<string, object?> ServerProperties(string product, string? version)
    {
        var properties = new Dictionary<string, object?> { ["product"] = Encoding.UTF8.GetBytes(product) };
        if (version is not null)
            properties["version"] = Encoding.UTF8.GetBytes(version);
        return properties;
    }

    private static RabbitMqAsyncResponseOptions RabbitOptions() => new()
    {
        WorkerExchange = "worker.ex",
        WorkerQueue = "worker.q",
        WorkerRoutingKey = "worker.rk",
        DeclareTopology = false,
        SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
        SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
    };

    private static RabbitMqWorkerSubscriber NewSubscriber(
        RabbitMqAsyncResponseOptions options,
        Jobs jobs,
        CapturingLogger logger,
        IRabbitMqConnectionFactory factory)
        => new(Options.Create(options), jobs.Ingress, logger, factory);

    private static WorkerJobEnvelope Job(string correlationId) => new()
    {
        CorrelationId = correlationId,
        Call = new ReflectionCallDto { ServiceInterfaceFullName = "Svc", MethodName = "Run", Params = [] }
    };

    /// <summary>The application behind the ingress: records every job it runs and holds one of them until released.</summary>
    private sealed class Jobs
    {
        private readonly ConcurrentQueue<string> _started = new();
        private readonly ConcurrentQueue<string> _finished = new();
        private readonly TaskCompletionSource _release = NewSignal();
        private readonly string? _held;

        public Jobs(string? held = null)
        {
            _held = held;
            var ingress = new Mock<IAsyncResponseIngress>();
            ingress
                .Setup(i => i.HandleWorkerMessageAsync(It.IsAny<string>()))
                .Returns<string>(job => RunAsync(job));
            Ingress = ingress.Object;
        }

        public IAsyncResponseIngress Ingress { get; }
        public string[] Started => [.. _started];
        public string[] Finished => [.. _finished];

        public Task WaitForStartAsync(string job) => KafkaTestData.WaitUntilAsync(() => _started.Contains(job), Wait);

        public void Release() => _release.TrySetResult();

        private async Task RunAsync(string job)
        {
            _started.Enqueue(job);
            if (job == _held)
                await _release.Task.ConfigureAwait(false);
            _finished.Enqueue(job);
        }
    }

    /// <summary>
    /// A channel of RabbitMQ.Client 7.3 as a consumer sees it: deliveries, the broker's cancel and the
    /// confirmation of our own reach it through one loop, one at a time and in arrival order; closing
    /// and disposing wait for that loop; and the memory of a body is the client's again as soon as the
    /// delivery callback has returned.
    /// </summary>
    private sealed class ClientChannel
    {
        private const string ConsumerTag = "consumer-tag";

        private readonly Mock<IChannel> _mock = new();
        private readonly ConcurrentQueue<string> _events = new();
        private readonly TaskCompletionSource<AsyncEventingBasicConsumer> _consumer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationTokenSource _dispatcherShutdown = new();
        private readonly TaskCompletionSource _unansweredRequested = NewSignal();
        private readonly object _gate = new();
        private Task _loop = Task.CompletedTask;
        private Action? _answerLate;
        private int _closed;

        /// <param name="consumerTimeout">The broker's <c>consumer_timeout</c> as the transport is told it; <c>null</c>: none.</param>
        public ClientChannel(TimeSpan? consumerTimeout = null)
        {
            _mock.SetupGet(c => c.IsOpen).Returns(() => Volatile.Read(ref _closed) == 0);
            _mock
                .Setup(c => c.QueueDeclareAsync(
                    It.IsAny<string>(),
                    It.IsAny<bool>(),
                    It.IsAny<bool>(),
                    It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(),
                    It.IsAny<bool>(),
                    It.IsAny<bool>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => AnswerAsync(BuildStep.DeclareQueue, new QueueDeclareOk("worker.q", 0, 0)));
            _mock
                .Setup(c => c.BasicQosAsync(It.IsAny<uint>(), It.IsAny<ushort>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() => (Task)AnswerAsync(BuildStep.SetQos, true));
            _mock
                .Setup(c => c.BasicConsumeAsync(
                    It.IsAny<string>(),
                    It.IsAny<bool>(),
                    It.IsAny<string>(),
                    It.IsAny<bool>(),
                    It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(),
                    It.IsAny<IAsyncBasicConsumer>(),
                    It.IsAny<CancellationToken>()))
                .Callback((
                    string _,
                    bool _,
                    string _,
                    bool _,
                    bool _,
                    IDictionary<string, object?>? _,
                    IAsyncBasicConsumer consumer,
                    CancellationToken _) => _consumer.TrySetResult((AsyncEventingBasicConsumer)consumer))
                .Returns(() => AnswerAsync(BuildStep.Consume, ConsumerTag));
            _mock
                .Setup(c => c.BasicCancelAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    if (CancelHangs)
                        return new TaskCompletionSource().Task;

                    _ = OnClientLoop(consumer => consumer.HandleBasicCancelOkAsync(ConsumerTag));
                    return Task.CompletedTask;
                });
            _mock
                .Setup(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns((ulong deliveryTag, bool _, CancellationToken _) => Settle("ack", deliveryTag));
            _mock
                .Setup(c => c.BasicNackAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns((ulong deliveryTag, bool _, bool _, CancellationToken _) => Settle("nack", deliveryTag));
            _mock
                .Setup(c => c.CloseAsync(It.IsAny<ushort>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() => CloseAsync());
            _mock
                .Setup(c => c.DisposeAsync())
                .Returns(() => new ValueTask(DisposeHangs ? new TaskCompletionSource().Task : CloseAsync()));
            Adapter = new RabbitMqChannelAdapter(_mock.Object, consumerTimeout);
        }

        public RabbitMqChannelAdapter Adapter { get; }

        /// <summary>The client's own channel, for a test that has it adapted by the connection.</summary>
        public IChannel Client => _mock.Object;

        /// <summary>The broker never confirms a consumer cancel; the client ignores the caller's token by then.</summary>
        public bool CancelHangs { get; init; }

        public bool DisposeHangs { get; init; }

        /// <summary>The one build request the broker leaves unanswered, whatever token the caller gave it.</summary>
        public BuildStep? Unanswered { get; init; }

        /// <summary>The settlements that reached the broker, and the close, in order.</summary>
        public string[] Events => [.. _events];

        public Task WaitForConsumerAsync() => _consumer.Task.WaitAsync(Wait);

        public Task WaitForEventAsync(string entry) => KafkaTestData.WaitUntilAsync(() => _events.Contains(entry), Wait);

        public Task WaitForUnansweredRequestAsync() => _unansweredRequested.Task.WaitAsync(Wait);

        /// <summary>The answer to the <see cref="Unanswered"/> request, after all.</summary>
        public void AnswerLate() => _answerLate!();

        /// <summary>What the client returns for <paramref name="step"/>: completed, unless it is the unanswered one.</summary>
        public Task<T> AnswerAsync<T>(BuildStep step, T answer)
        {
            if (step != Unanswered)
                return Task.FromResult(answer);

            var pending = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
            _answerLate = () => pending.TrySetResult(answer);
            _unansweredRequested.TrySetResult();
            return pending.Task;
        }

        /// <summary>Hands one delivery over; completes when the consumer's callback has returned.</summary>
        public Task DeliverAsync(ulong deliveryTag, string body)
            => OnClientLoop(async consumer =>
            {
                Ambient.Value = $"delivery {deliveryTag}";
                var memory = Encoding.UTF8.GetBytes(body);
                await consumer.HandleBasicDeliverAsync(
                    ConsumerTag,
                    deliveryTag,
                    redelivered: false,
                    exchange: "worker.ex",
                    routingKey: "worker.rk",
                    new BasicProperties(),
                    memory,
                    _dispatcherShutdown.Token).ConfigureAwait(false);
                Array.Clear(memory);
            });

        /// <summary>basic.cancel from the broker: a deleted queue or, from RabbitMQ 4.3, a consumer timeout. The channel stays open.</summary>
        public Task CancelByBrokerAsync() => OnClientLoop(consumer => consumer.HandleBasicCancelAsync(ConsumerTag));

        /// <summary>The channel is gone: closed by either side, or with its connection.</summary>
        public void ShutDown(ushort replyCode, string replyText)
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0)
                return;

            _events.Enqueue("close");
            _dispatcherShutdown.Cancel();
            _mock.Raise(
                c => c.ChannelShutdownAsync += null,
                _mock.Object,
                new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText));
        }

        private Task CloseAsync()
        {
            ShutDown(200, "closed by this side");
            lock (_gate)
                return _loop;
        }

        private ValueTask Settle(string verb, ulong deliveryTag)
        {
            if (Volatile.Read(ref _closed) != 0)
                throw new InvalidOperationException("Already closed");

            _events.Enqueue($"{verb}:{deliveryTag}");
            return ValueTask.CompletedTask;
        }

        private Task OnClientLoop(Func<AsyncEventingBasicConsumer, Task> work)
        {
            lock (_gate)
                return _loop = RunAfterAsync(_loop, work);
        }

        private async Task RunAfterAsync(Task previous, Func<AsyncEventingBasicConsumer, Task> work)
        {
            // The client's loop outlives a callback that throws, and never runs on the caller's stack.
            await previous.ContinueWith(static _ => { }, TaskScheduler.Default).ConfigureAwait(false);
            await work(await _consumer.Task.ConfigureAwait(false)).ConfigureAwait(false);
        }
    }

    private sealed class ClientConnection(ClientChannel channel) : IRabbitMqConnection
    {
        private readonly TaskCompletionSource _disposed = NewSignal();
        private int _abortCalls;

        public bool IsOpen => true;
        public bool DisposeHangs { get; init; }
        public int AbortCalls => Volatile.Read(ref _abortCalls);

        public Task WaitForDisposeAsync() => _disposed.Task.WaitAsync(Wait);

        public Task<IRabbitMqConnection> ConnectAsync() => channel.AnswerAsync<IRabbitMqConnection>(BuildStep.Connect, this);

        public Task<IRabbitMqChannel> CreateChannelAsync(bool publisherConfirmations = false, CancellationToken cancellationToken = default)
            => channel.AnswerAsync<IRabbitMqChannel>(BuildStep.OpenChannel, channel.Adapter);

        public Task CloseAsync(TimeSpan timeout, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task AbortAsync()
        {
            Interlocked.Increment(ref _abortCalls);
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            if (DisposeHangs)
                return new ValueTask(new TaskCompletionSource().Task);

            _disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>Hands out <paramref name="connections"/> in order; the last one again once they run out.</summary>
    private sealed class ClientConnectionFactory(params ClientConnection[] connections) : IRabbitMqConnectionFactory
    {
        private int _connects;

        public int Connects => Volatile.Read(ref _connects);

        public Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
            => connections[Math.Min(Interlocked.Increment(ref _connects), connections.Length) - 1].ConnectAsync();
    }

    /// <summary>A broker whose address swallows every packet: an attempt ends only when it is cancelled.</summary>
    private sealed class UnreachableBroker(bool cancellationCallbackThrows) : IRabbitMqConnectionFactory
    {
        private int _attempts;

        public int Attempts => Volatile.Read(ref _attempts);

        public async Task<IRabbitMqConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _attempts);
            if (cancellationCallbackThrows)
                cancellationToken.Register(static () => throw new InvalidOperationException("callback boom"));
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            throw new InvalidOperationException("unreachable");
        }
    }

    private sealed class CapturingLogger : ILogger<RabbitMqWorkerSubscriber>
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message, Exception? Exception)> _entries = new();

        public (LogLevel Level, string Message, Exception? Exception)[] Entries => [.. _entries];

        public Task WaitForAsync(string text)
            => KafkaTestData.WaitUntilAsync(() => _entries.Any(entry => entry.Message.Contains(text, StringComparison.Ordinal)), Wait);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
            => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _entries.Enqueue((logLevel, formatter(state, exception), exception));
    }
}
