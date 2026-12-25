using AsyncResponse.Testing;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// NATS transport: a flow that only waits and a waiter that is slow to answer hold up nobody else, a settlement
/// that does not get through is repeated, a stop ends in time on a connection that answers nothing, and what a
/// subscriber asks of its consumer and of the application's connection.
/// </summary>
public sealed class Round70NatsTransportTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly Task Never = new TaskCompletionSource().Task;

    private readonly VirtualTimeProvider _clock = new();
    private readonly FakeNatsJetStreamTransport _jetStream = new();
    private readonly RecordingThrowingLogger<NatsWorkerSubscriber> _log = new();
    private readonly ConcurrentQueue<string> _events = new();

    // ---------------------------------------------------------------- jobs beside a flow that waits

    [Fact]
    public async Task AJobRuns_WhileAFlowOnlyWaits()
    {
        // The flow may be waiting for this very job, and there may be no other host to run it.
        var answer = NewSignal();
        var (flow, job) = (Enqueue("flow"), Enqueue("job"));
        var worker = Worker(message =>
        {
            if (message == "flow")
                return WaitAsAFlowDoesAsync(answer.Task);

            answer.TrySetResult();
            return Task.CompletedTask;
        });

        await RunAsync(worker, () => EventuallyAsync(() => flow.Acks == 1 && job.Acks == 1));
    }

    [Fact]
    public async Task AFlowThatHasItsAnswer_WaitsForTheJobThatRunsMeanwhile()
    {
        // Jobs that do not wait still run one at a time.
        var answer = NewSignal();
        DeliverySlot? flowsPlace = null;
        var (flow, job) = (Enqueue("flow"), Enqueue("job"));
        var worker = Worker(async message =>
        {
            if (message == "flow")
            {
                flowsPlace = DeliverySlot.Current;
                await WaitAsAFlowDoesAsync(answer.Task);
                _events.Enqueue("the flow goes on");
                return;
            }

            answer.TrySetResult();
            await EventuallyAsync(() => flowsPlace is { State: DeliverySlotState.Returning });
            _events.Enqueue("the job ends");
        });

        await RunAsync(worker, () => EventuallyAsync(() => flow.Acks == 1 && job.Acks == 1));

        Assert.Equal(["the job ends", "the flow goes on"], _events);
    }

    [Fact]
    public async Task AFlowThatWaits_KeepsItsMessage_WhenTheSubscriberIsRebuilt()
    {
        var (waits, answer) = (NewSignal(), NewSignal());
        var flow = Enqueue("flow");
        var worker = Worker(message =>
        {
            if (message != "flow")
                return Task.CompletedTask;

            waits.TrySetResult();
            return WaitAsAFlowDoesAsync(answer.Task);
        });

        await RunAsync(worker, async () =>
        {
            await waits.Task.WaitAsync(HangGuard);
            var failures = 1;
            _jetStream.FetchFailure = () => Interlocked.Decrement(ref failures) == 0 ? new NatsException("the server is gone") : null;
            Enqueue("job"); // ends the poll that is under way, and the next one fails
            await EventuallyAsync(() => _jetStream.EnsuredConsumers.Count == 2);

            for (var renewals = 1; renewals <= 3; renewals++)
            {
                _clock.Advance(TimeSpan.FromSeconds(10)); // a third of the ack wait
                await EventuallyAsync(() => flow.Progresses >= renewals);
                await EventuallyAsync(() => _clock.NextTimerDueAt is not null);
            }

            answer.TrySetResult();
            await EventuallyAsync(() => flow.Acks == 1);
        });

        Assert.Empty(flow.Naks);
    }

    [Fact]
    public async Task PastTheLimitOfWaitingFlows_TheQueueGoesOn_AndTheOperatorIsTold()
    {
        var answers = new Dictionary<string, TaskCompletionSource> { ["flow-1"] = NewSignal(), ["flow-2"] = NewSignal() };
        var (first, second, job) = (Enqueue("flow-1"), Enqueue("flow-2"), Enqueue("job"));
        var worker = Worker(
            message =>
            {
                _events.Enqueue(message);
                return answers.TryGetValue(message, out var answer) ? WaitAsAFlowDoesAsync(answer.Task) : Task.CompletedTask;
            },
            options => options.WorkerSubscriber.MaxWaitingJobs = 1);

        await RunAsync(worker, async () =>
        {
            // What the two flows wait for may be this very job.
            await EventuallyAsync(() => job.Acks == 1);
            await EventuallyAsync(() => _log.CountEntries(LogLevel.Warning, nameof(NatsSubscriberOptions.MaxWaitingJobs)) == 1);
            Assert.Equal(["flow-1", "flow-2", "job"], _events);

            answers["flow-1"].TrySetResult();
            answers["flow-2"].TrySetResult();
            await EventuallyAsync(() => first.Acks == 1 && second.Acks == 1);
        });
    }

    [Fact]
    public async Task AStop_WaitsForTheFlowsThatWait()
    {
        // The flow engine ends their waits when the host stops, and their messages are settled after that.
        var (waits, answer) = (NewSignal(), NewSignal());
        var flow = Enqueue("flow");
        var worker = Worker(message =>
        {
            if (message != "flow")
                return Task.CompletedTask;

            waits.TrySetResult();
            return WaitAsAFlowDoesAsync(answer.Task);
        });

        await worker.StartAsync(CancellationToken.None);
        await waits.Task.WaitAsync(HangGuard);
        var job = Enqueue("job");
        await EventuallyAsync(() => job.Acks == 1); // the subscriber is past the flow

        var stop = worker.StopAsync(CancellationToken.None);
        await Task.WhenAny(stop, Task.Delay(100)); // time for a stop that does not wait to end too early
        Assert.False(stop.IsCompleted);
        answer.TrySetResult();
        await stop.WaitAsync(HangGuard);

        Assert.Equal(1, flow.Acks);
        worker.Dispose();
    }

    [Fact]
    public async Task AFlowThatIsHandedBackDuringTheStop_GoesToAnotherHostAtOnce()
    {
        // Left unsettled it would stay with this host for a whole ack wait.
        var (waits, stopping) = (NewSignal(), NewSignal());
        var flow = Enqueue("flow");
        var worker = Worker(async _ =>
        {
            waits.TrySetResult();
            await WaitAsAFlowDoesAsync(stopping.Task);
            throw new DurableFlowInterruptedException("Host is stopping.");
        });

        await worker.StartAsync(CancellationToken.None);
        await waits.Task.WaitAsync(HangGuard);
        var stop = worker.StopAsync(CancellationToken.None);
        stopping.TrySetResult();
        await stop.WaitAsync(HangGuard);

        Assert.Equal([TimeSpan.Zero], flow.Naks);
        Assert.Equal(0, flow.Acks);
        worker.Dispose();
    }

    [Fact]
    public async Task AFlowThatIsHandedBack_DoesNotComeBackHere_ThroughAFetchThatIsStillUnderWay()
    {
        // The server gives the message to whoever has a fetch open, and that includes this host.
        var poll = new WatchedPoll(_events);
        var (waits, stopping) = (NewSignal(), NewSignal());
        poll.EnqueueDelivery(new NatsJobDelivery(
            "subj", "flow", new Dictionary<string, string>(), 1,
            () => ValueTask.CompletedTask,
            _ =>
            {
                _events.Enqueue("the message goes back");
                return ValueTask.CompletedTask;
            },
            () => ValueTask.CompletedTask));
        var worker = new NatsWorkerSubscriber(Configured(null), poll, new ScriptedIngress
        {
            OnJob = async _ =>
            {
                waits.TrySetResult();
                await WaitAsAFlowDoesAsync(stopping.Task);
                throw new DurableFlowInterruptedException("Host is stopping.");
            }
        }, _log, _clock);

        await RunAsync(worker, async () =>
        {
            await waits.Task.WaitAsync(HangGuard);
            await poll.Polling.Task.WaitAsync(HangGuard);
            stopping.TrySetResult();
            await EventuallyAsync(() => _events.Count == 2);
        });

        Assert.Equal(["the poll ends", "the message goes back"], _events);
    }

    [Fact]
    public async Task AHostsStop_EndsTheFetch_BeforeTheFlowsThatWaitHearOfIt()
    {
        // A flow then publishes the job that wakes it up on another host. A fetch of this host must not get it.
        using var host = new StoppingHost();
        var poll = new WatchedPoll(_events);
        var stopped = NewSignal();
        poll.EnqueueDelivery(new RecordingDelivery().Create("flow", numDelivered: 1));
        var worker = new NatsWorkerSubscriber(Configured(null), poll, new ScriptedIngress
        {
            OnJob = async _ =>
            {
                using var registration = host.ApplicationStopping.Register(() =>
                {
                    _events.Enqueue("the flow hears of the stop");
                    stopped.TrySetResult();
                });
                await WaitAsAFlowDoesAsync(stopped.Task);
            }
        }, _log, _clock, host);

        await RunAsync(worker, async () =>
        {
            await poll.Polling.Task.WaitAsync(HangGuard); // the flow has given its place away by then
            host.StopApplication();
            await stopped.Task.WaitAsync(HangGuard);
        });

        Assert.Equal(["the poll ends", "the flow hears of the stop"], _events);
    }

    [Fact]
    public async Task AFlowThatGoesOn_EndsThePoll_BeforeThatGetsAJobThatWouldHaveToWait()
    {
        // The server gives a job to the oldest poll. Here it would be held behind the flow for as long as that runs,
        // and another host may be idle.
        var poll = new WatchedPoll(_events);
        var (answer, end) = (NewSignal(), NewSignal());
        poll.EnqueueDelivery(new RecordingDelivery().Create("flow", numDelivered: 1));
        var worker = new NatsWorkerSubscriber(Configured(null), poll, new ScriptedIngress
        {
            OnJob = async _ =>
            {
                await WaitAsAFlowDoesAsync(answer.Task);
                _events.Enqueue("the flow goes on");
                await end.Task;
            }
        }, _log, _clock);

        await RunAsync(worker, async () =>
        {
            await poll.Polling.Task.WaitAsync(HangGuard);
            answer.TrySetResult();
            await EventuallyAsync(() => _events.Count == 1);
            await AdvanceToTimerAsync(TimeSpan.FromSeconds(1)); // the heartbeats come every ten
            await EventuallyAsync(() => _events.Count == 2);
            end.TrySetResult();
        });

        Assert.Equal(["the flow goes on", "the poll ends"], _events.Take(2));
    }

    [Fact]
    public async Task AFlowThatOnlyLooksIn_LeavesThePollAlone()
    {
        // A poll that is cut off can lose a message that is on its way, and that costs it an ack wait and an attempt.
        var poll = new WatchedPoll(_events);
        var (answer, looked, end) = (NewSignal(), NewSignal(), NewSignal());
        poll.EnqueueDelivery(new RecordingDelivery().Create("flow", numDelivered: 1));
        var worker = new NatsWorkerSubscriber(Configured(null), poll, new ScriptedIngress
        {
            OnJob = async _ =>
            {
                await WaitAsAFlowDoesAsync(answer.Task);
                DeliverySlot.Current!.Leave();
                looked.TrySetResult();
                await end.Task;
            }
        }, _log, _clock);

        await RunAsync(worker, async () =>
        {
            await poll.Polling.Task.WaitAsync(HangGuard);
            answer.TrySetResult();
            await looked.Task.WaitAsync(HangGuard);
            _clock.Advance(TimeSpan.FromSeconds(5));
            end.TrySetResult();
        });

        Assert.Equal(1, poll.Polls);
    }

    // ---------------------------------------------------------------- a message that comes again

    private static readonly DateTimeOffset StoredAt = new(2026, 12, 24, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task TheFlowEngineIsTold_WhenAMessageWasDeliveredBefore()
    {
        // JetStream's count cannot be set back, so the engine trades such a wake-up in for a new one.
        var told = new ConcurrentQueue<bool?>();
        _jetStream.EnqueueDelivery(new RecordingDelivery().Create("first", numDelivered: 1));
        _jetStream.EnqueueDelivery(new RecordingDelivery().Create("again", numDelivered: 2));
        var worker = Worker(_ =>
        {
            told.Enqueue(DeliverySlot.Current?.IsRedelivery);
            return Task.CompletedTask;
        });

        await RunAsync(worker, () => EventuallyAsync(() => told.Count == 2));

        Assert.Equal([false, true], told);
    }

    [Theory]
    [InlineData(true)] // a flow that waits
    [InlineData(false)] // a response for a waiter that is busy
    public async Task AMessageThatThisProcessHasInHand_IsNotRunAgain(bool worker)
    {
        // After an outage longer than the ack wait the server hands it out once more. It goes by the message's place in
        // the stream, so what the delivery in hand sends still holds and settles it.
        const string held = """{"CorrelationId":"held"}""";
        const string other = """{"CorrelationId":"other"}""";
        var (first, again, reused) = (new RecordingDelivery(), new RecordingDelivery(), new RecordingDelivery());
        _jetStream.EnqueueDelivery(first.Create(held, numDelivered: 1) with { StoredAs = (17, StoredAt) });
        _jetStream.EnqueueDelivery(again.Create(held, numDelivered: 2) with { StoredAs = (17, StoredAt) });
        _jetStream.EnqueueDelivery(reused.Create(other, numDelivered: 1) with { StoredAs = (17, StoredAt.AddDays(1)) }); // the stream was created again
        var release = NewSignal();
        BackgroundService subscriber = worker
            ? Worker(async job =>
            {
                _events.Enqueue(job);
                if (job == held)
                    await WaitAsAFlowDoesAsync(release.Task);
            })
            : Responses(async (body, _) =>
            {
                _events.Enqueue(body);
                if (body == held)
                    await release.Task;
            });

        await RunAsync(subscriber, async () =>
        {
            await EventuallyAsync(() => reused.Acks == 1); // taken last
            release.TrySetResult();
            await EventuallyAsync(() => first.Acks == 1);
        });

        Assert.Equal([held, other], _events.Order(StringComparer.Ordinal));
        Assert.Equal((0, 0, 0), (again.Acks, again.Naks.Count, again.Terms));
    }

    [Fact]
    public async Task AMessageThatWasGivenBack_IsRunAgain_HoweverSoonItComes()
    {
        // The server can be faster than the rest of the first delivery.
        var (runs, again, secondRun) = (0, new RecordingDelivery(), NewSignal());
        _jetStream.EnqueueDelivery(new NatsJobDelivery(
            "subj", "job", new Dictionary<string, string>(), 1,
            () => ValueTask.CompletedTask,
            _ =>
            {
                _jetStream.EnqueueDelivery(again.Create("job", numDelivered: 2) with { StoredAs = (17, StoredAt) });
                return new ValueTask(secondRun.Task.WaitAsync(HangGuard));
            },
            () => ValueTask.CompletedTask)
        {
            StoredAs = (17, StoredAt)
        });
        var worker = Worker(
            _ =>
            {
                if (Interlocked.Increment(ref runs) == 1)
                    throw new InvalidOperationException("boom");
                secondRun.TrySetResult();
                return Task.CompletedTask;
            },
            options => options.WorkerSubscriber.MaxConcurrency = 2);

        await RunAsync(worker, () => EventuallyAsync(() => again.Acks == 1));

        Assert.Equal(2, runs);
    }

    [Theory]
    [InlineData(true, 5, 1)]
    [InlineData(false, 5, 0)] // a plain job, which would run beside itself
    [InlineData(true, 1, 0)] // the copy would be at its last delivery at once, and be published anew for ever
    public async Task AMessageInHand_ThatWouldBeBuriedNextTime_IsPublishedAnew_WhenItIsAFlowsWakeUp(bool wakeUp, int cap, int copies)
    {
        // Each outage adds to its count although nothing has failed. Past the cap a crash would then leave the flow
        // without anything that wakes it up.
        var (first, again, after, release) = (new RecordingDelivery(), new RecordingDelivery(), new RecordingDelivery(), NewSignal());
        _jetStream.EnqueueDelivery(first.Create("flow", numDelivered: 1) with { StoredAs = (17, StoredAt) });
        _jetStream.EnqueueDelivery(again.Create("flow", numDelivered: Math.Max(cap, 2)) with { StoredAs = (17, StoredAt) });
        _jetStream.EnqueueDelivery(after.Create("after", numDelivered: 1) with { StoredAs = (18, StoredAt) });
        var worker = Worker(async job =>
        {
            if (job != "flow")
                return;
            DeliverySlot.Current!.ExecutesRun = wakeUp;
            await WaitAsAFlowDoesAsync(release.Task);
        }, options => options.WorkerSubscriber.MaxDeliveryAttempts = cap);

        await RunAsync(worker, async () =>
        {
            await EventuallyAsync(() => after.Acks == 1);
            Assert.Equal(copies, again.Acks);
            release.TrySetResult();
            await EventuallyAsync(() => first.Acks == 1);
        });

        Assert.Equal(copies, _jetStream.Published.Count);
        Assert.All(_jetStream.Published, copy => Assert.Equal(("asyncresponse.transport.worker", "flow"), (copy.Subject, copy.Payload)));
    }

    [Theory]
    [InlineData(1, 5)]
    [InlineData(4, 5)]
    [InlineData(1, 1)]
    public async Task ASecondDeliveryOfARunThatIsAlive_IsLookedAtAgainInAFewMinutes(int numDelivered, int cap)
    {
        // Nothing has failed. The process that has the run takes the message back with its next heartbeat, if it can.
        var delivery = new RecordingDelivery();
        await using var dispatcher = Dispatcher(HeldElsewhere, cap);

        await dispatcher.HandleAsync(delivery.Create("job", numDelivered), CancellationToken.None);

        Assert.InRange(Assert.Single(delivery.Naks), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(10));
        Assert.Equal((0, 0), (delivery.Acks, delivery.Terms));
        Assert.Empty(_jetStream.Published);
        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "") + _log.CountEntries(LogLevel.Error, ""));
    }

    [Fact]
    public async Task ASecondDeliveryOfARunThatIsAlive_IsPublishedAnew_BeforeItWouldBeBuriedUnseen()
    {
        var delivery = new RecordingDelivery();
        await using var dispatcher = Dispatcher(HeldElsewhere);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = "corr", ["Nats-Msg-Id"] = "the first", ["Nats-Expected-Stream"] = "x" };

        await dispatcher.HandleAsync(delivery.Create("job", numDelivered: 5, headers: headers), CancellationToken.None);

        var copy = Assert.Single(_jetStream.Published);
        Assert.Equal(("asyncresponse.transport.worker", "job"), (copy.Subject, copy.Payload));
        Assert.Equal(["AR-Correlation-Id", "Nats-Msg-Id"], copy.Headers!.Keys.Order(StringComparer.Ordinal));
        Assert.NotEqual("the first", copy.Headers["Nats-Msg-Id"]); // or the stream takes it for the one it has
        Assert.Equal((1, 0, 0), (delivery.Acks, delivery.Naks.Count, delivery.Terms));
    }

    [Fact]
    public async Task ASecondDeliveryOfARunThatIsAlive_StaysWithTheServer_WhenItCannotBePublishedAnew()
    {
        var delivery = new RecordingDelivery();
        _jetStream.PublishFailureForAttempt = static _ => new NatsJSPublishNoResponseException();
        await using var dispatcher = Dispatcher(HeldElsewhere);

        await dispatcher.HandleAsync(delivery.Create("job", numDelivered: 5), CancellationToken.None);

        Assert.InRange(Assert.Single(delivery.Naks), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(10));
        Assert.Equal((0, 0), (delivery.Acks, delivery.Terms));
    }

    private static Task HeldElsewhere() => throw new DurableFlowLeaseContendedException("flow-1", "held by a live execution of this same worker job") { IsHeldByOwnJob = true };

    // ---------------------------------------------------------------- responses beside a slow waiter

    [Fact]
    public async Task ResponsesOfOtherWaiters_PassOneWhoseWaiterIsSlow()
    {
        // The channel returns once the waiter has confirmed, and a busy one takes seconds.
        var busy = NewSignal();
        var slow = EnqueueResponse("busy");
        var others = Enumerable.Range(1, 5).Select(i => EnqueueResponse($"other-{i}")).ToArray();
        var subscriber = Responses((_, id) => id == "busy" ? busy.Task : Task.CompletedTask);

        await RunAsync(subscriber, async () =>
        {
            await EventuallyAsync(() => others.All(other => other.Acks == 1));
            Assert.Equal(0, slow.Acks);
            busy.TrySetResult();
            await EventuallyAsync(() => slow.Acks == 1);
        });
    }

    [Theory]
    [InlineData(true)] // the id in the header
    [InlineData(false)] // the id in the body, as remote systems send it
    public async Task ResponsesOfOneWaiter_KeepTheirOrder(bool header)
    {
        var release = NewSignal();
        var responses = new[] { EnqueueResponse("busy", "1", header), EnqueueResponse("busy", "2", header), EnqueueResponse("busy", "3", header), EnqueueResponse("other", "4", header) };
        var subscriber = Responses(async (body, id) =>
        {
            var number = body[^3];
            _events.Enqueue($"{number} begins");
            if (number == '1')
                await release.Task;
            else
                await Task.Yield();
            if (id == "busy")
                _events.Enqueue($"{number} ends");
        });

        await RunAsync(subscriber, async () =>
        {
            await EventuallyAsync(() => responses[3].Acks == 1); // taken after the others, so those have been taken too
            release.TrySetResult();
            await EventuallyAsync(() => responses.All(response => response.Acks == 1));
        });

        Assert.Equal(["1 begins", "1 ends", "2 begins", "2 ends", "3 begins", "3 ends"], _events.Where(entry => entry != "4 begins"));
    }

    [Fact]
    public async Task AStop_HandsBackAResponseThatWaitsBehindAnother()
    {
        var (begun, release) = (NewSignal(), NewSignal());
        var (first, second, other) = (EnqueueResponse("busy", "1"), EnqueueResponse("busy", "2"), EnqueueResponse("other"));
        var subscriber = Responses((body, id) =>
        {
            _events.Enqueue(body);
            if (id != "busy")
                return Task.CompletedTask;

            begun.TrySetResult();
            return release.Task;
        });

        await subscriber.StartAsync(CancellationToken.None);
        await begun.Task.WaitAsync(HangGuard);
        await EventuallyAsync(() => other.Acks == 1); // taken last, so the second has been taken too
        var stop = subscriber.StopAsync(CancellationToken.None);
        release.TrySetResult();
        await stop.WaitAsync(HangGuard);

        Assert.Equal(1, first.Acks);
        Assert.Equal([TimeSpan.Zero], second.Naks);
        Assert.Equal(0, second.Acks);
        Assert.Equal(2, _events.Count);
        subscriber.Dispose();
    }

    [Fact]
    public async Task NoMoreResponsesAreFetched_ThanCanStartAtOnce()
    {
        // JetStream counts a delivery attempt when it hands a message over, not when its handler starts.
        var (running, most) = (0, 0);
        var responses = Enumerable.Range(1, 12).Select(i => EnqueueResponse($"corr-{i}")).ToArray();
        var subscriber = Responses(
            async (_, _) =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref most, now);
                await EventuallyAsync(() => Volatile.Read(ref most) == 3); // all places are in use at least once
                Interlocked.Decrement(ref running);
            },
            options => options.ResponseSubscriber.MaxConcurrency = 3);

        await RunAsync(subscriber, () => EventuallyAsync(() => responses.All(response => response.Acks == 1)));

        Assert.Equal(3, most);
        Assert.All(_jetStream.FetchSizes, size => Assert.InRange(size, 1, 3));
    }

    [Theory]
    [InlineData(true)] // the connection is gone
    [InlineData(false)] // the client has repeated the fetch after a reconnect, and waits half a minute for a full batch
    public async Task AMessageStarts_WhateverBecomesOfItsFetch(bool fails)
    {
        var delivered = new RecordingDelivery();
        var subscriber = new NatsResponseIngressSubscriber(
            Configured(null), new HalfAFetch(delivered.Create("{}", numDelivered: 1), fails), new ScriptedIngress(), NullLogger<NatsResponseIngressSubscriber>.Instance, _clock);

        await RunAsync(subscriber, () => EventuallyAsync(() => delivered.Acks == 1));

        Assert.Empty(delivered.Naks);
    }

    [Fact]
    public async Task AResponseWhoseIdCannotBeRead_FailsLikeAnyOther_AndStopsNobody()
    {
        // The id is looked up before the handler starts, and that must not end the consume loop.
        var (broken, healthy) = (new RecordingDelivery(), new RecordingDelivery());
        _jetStream.EnqueueDelivery(broken.Create("{}", numDelivered: 1, headers: new ThrowingHeaders()));
        _jetStream.EnqueueDelivery(healthy.Create("{}", numDelivered: 1));
        var subscriber = Responses((_, _) => Task.CompletedTask);

        await RunAsync(subscriber, () => EventuallyAsync(() => healthy.Acks == 1 && broken.Naks.Count == 1));

        Assert.Single(_jetStream.EnsuredConsumers);
    }

    // ---------------------------------------------------------------- settlements

    public enum Settlement
    {
        Ack,
        EarlyAck,
        Nak,
        Term,
        HandBack
    }

    [Theory]
    [InlineData(Settlement.Ack)]
    [InlineData(Settlement.EarlyAck)]
    [InlineData(Settlement.Nak)]
    [InlineData(Settlement.Term)]
    [InlineData(Settlement.HandBack)]
    public async Task ASettlementThatDoesNotGetThrough_IsRepeated(Settlement settlement)
    {
        // Left at one try, a job that has succeeded runs a second time.
        var tries = 0;
        await using var dispatcher = Dispatcher(settlement);

        await LetTimePassAsync(dispatcher.HandleAsync(
            Delivery(settlement, () => ++tries < 4 ? ValueTask.FromException(new NatsException("the connection takes nothing")) : ValueTask.CompletedTask),
            CancellationToken.None));

        Assert.Equal(4, tries);
        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "Failed to"));
    }

    [Theory]
    [InlineData(Settlement.Ack)]
    [InlineData(Settlement.EarlyAck)]
    [InlineData(Settlement.Nak)]
    [InlineData(Settlement.Term)]
    [InlineData(Settlement.HandBack)]
    public async Task ASettlementThatNeverGetsThrough_IsGivenUpWithTheAckWait_AndReported(Settlement settlement)
    {
        await using var dispatcher = Dispatcher(settlement);

        var waited = await LetTimePassAsync(dispatcher.HandleAsync(
            Delivery(settlement, static () => ValueTask.FromException(new NatsException("the connection takes nothing"))), CancellationToken.None));

        Assert.InRange(waited, TimeSpan.FromSeconds(25), TimeSpan.FromSeconds(30));
        Assert.Equal(1, _log.CountEntries(LogLevel.Warning, "Failed to"));
    }

    [Fact]
    public async Task AConnectionTheClientHasGivenUp_IsNotAskedAgain()
    {
        var tries = 0;
        await using var dispatcher = Dispatcher(Settlement.Ack);

        var waited = await LetTimePassAsync(dispatcher.HandleAsync(
            Delivery(Settlement.Ack, () => ValueTask.FromException(++tries > 0 ? new NatsConnectionFailedException("Connection is in failed state") : null!)), CancellationToken.None));

        Assert.Equal((1, TimeSpan.Zero), (tries, waited));
        Assert.False(NatsTransportRetry.IsTransient(new NatsConnectionFailedException("Connection is in failed state")));
    }

    [Fact]
    public async Task TheMessageStaysHeld_WhileItsAckIsRepeated()
    {
        // The ACK gets through only after five renewals, so it needs them to go on.
        _jetStream.LiveAckWait = TimeSpan.FromSeconds(3); // renewed every second
        var (renewals, acknowledged) = (0, false);
        _jetStream.EnqueueDelivery(new NatsJobDelivery(
            "subj", "job", new Dictionary<string, string>(), 1,
            () =>
            {
                if (Volatile.Read(ref renewals) < 5)
                    return ValueTask.FromException(new NatsException("the connection takes nothing"));

                Volatile.Write(ref acknowledged, true);
                return ValueTask.CompletedTask;
            },
            _ => ValueTask.CompletedTask,
            () => ValueTask.CompletedTask)
        {
            ProgressAsync = _ =>
            {
                Interlocked.Increment(ref renewals);
                return ValueTask.CompletedTask;
            }
        });
        var next = Enqueue("next");

        await RunAsync(Worker(_ => Task.CompletedTask, options => options.AckWait = TimeSpan.FromHours(1)), async () =>
        {
            using var guard = new CancellationTokenSource(HangGuard);
            while (next.Acks == 0)
            {
                Assert.False(guard.IsCancellationRequested, $"The message was renewed {renewals} times, and its ACK did not get through.");
                if (_clock.NextTimerDueAt is { } due)
                    _clock.AdvanceTo(due);
                await Task.Delay(1);
            }
        });

        Assert.True(Volatile.Read(ref acknowledged));
        Assert.Equal(0, _log.CountEntries(LogLevel.Warning, "Failed to ACK"));
    }

    // ---------------------------------------------------------------- a stop on a connection that answers nothing

    public enum Unanswered
    {
        Ack,
        DeadLetterCopy,
        HandBack
    }

    [Theory]
    [InlineData(Unanswered.Ack)] // of a job that is done
    [InlineData(Unanswered.DeadLetterCopy)] // of one that has failed for the last time
    [InlineData(Unanswered.HandBack)] // of one that failed and has attempts left
    public async Task AStop_EndsWithinSeconds_WhenTheServerAnswersNothing(Unanswered unanswered)
    {
        var asked = NewSignal();
        ValueTask Ask()
        {
            asked.TrySetResult();
            return new ValueTask(Never);
        }

        _jetStream.OnPublish = token =>
        {
            asked.TrySetResult();
            return Never.WaitAsync(token);
        };
        _jetStream.EnqueueDelivery(new NatsJobDelivery("subj", "job", new Dictionary<string, string>(), 1, Ask, _ => Ask(), Ask));
        var worker = Worker(
            _ => unanswered is Unanswered.Ack ? Task.CompletedTask : throw new InvalidOperationException("boom"),
            options => options.WorkerSubscriber.MaxDeliveryAttempts = unanswered is Unanswered.DeadLetterCopy ? 1 : 5);

        await worker.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);
        var stop = worker.StopAsync(CancellationToken.None);
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(5));
        await stop.WaitAsync(HangGuard);

        worker.Dispose();
    }

    [Fact]
    public async Task ASettlementWithoutAnAnswer_IsGivenUp_AsSoonAsTheHostStops()
    {
        // The worker subscriber is the last to be stopped. The time it waits for the server counts from the
        // host's stop, not from its own.
        using var host = new StoppingHost();
        var asked = NewSignal();
        _jetStream.EnqueueDelivery(new NatsJobDelivery(
            "subj", "job", new Dictionary<string, string>(), 1,
            () =>
            {
                asked.TrySetResult();
                return new ValueTask(Never);
            },
            _ => ValueTask.CompletedTask,
            () => ValueTask.CompletedTask));
        var worker = new NatsWorkerSubscriber(Configured(null), _jetStream, new ScriptedIngress(), _log, _clock, host);

        await RunAsync(worker, async () =>
        {
            await asked.Task.WaitAsync(HangGuard);
            host.StopApplication();
            await AdvanceToTimerAsync(TimeSpan.FromSeconds(5));
            await EventuallyAsync(() => _log.HasEntry(LogLevel.Warning, "Failed to ACK"));
        });
    }

    [Theory]
    [InlineData(20, null, 5)] // early ACK: a quarter of the drain budget, at most five seconds
    [InlineData(4, null, 1)]
    [InlineData(null, null, 5)]
    [InlineData(null, 20, 5)] // the other subscriber's drain leaves ten of the host's thirty seconds
    [InlineData(null, 28, 2)]
    [InlineData(null, 30, 1)]
    public void TheTimeForSettlementsAtAStop_FitsIntoTheHostsBudget(int? drain, int? othersDrain, int seconds)
    {
        var options = new NatsAsyncResponseTransportOptions();
        if (drain is { } own)
            options.WorkerSubscriber.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(own));
        if (othersDrain is { } others)
            options.ResponseSubscriber.UseAckAfterEnqueue(1, 1, TimeSpan.FromSeconds(others));

        Assert.Equal(TimeSpan.FromSeconds(seconds), NatsTransportOptionsValidator.SettlementTimeAtStop(options, options.WorkerSubscriber));
    }

    [Theory]
    [InlineData(false)] // the ACK of a job that has been queued
    [InlineData(true)] // the copy of a message that is not to be run any more
    public async Task AStopInEarlyAck_StillReportsEveryQueuedJob_WhenTheServerAnswersNothing(bool burial)
    {
        // They were acknowledged when they were queued, so the reports are all that is left of them.
        var asked = NewSignal();
        ValueTask Ask()
        {
            asked.TrySetResult();
            return new ValueTask(Never);
        }

        string[] left = burial ? ["queued-1", "queued-2"] : ["queued-1", "queued-2", "last"];
        var reported = new ConcurrentQueue<string?>();
        var runs = NewSignal();
        var release = NewSignal();
        foreach (var id in new[] { "running", "queued-1", "queued-2" })
            Enqueue(id, id);
        _jetStream.OnPublish = token =>
        {
            asked.TrySetResult();
            return Never.WaitAsync(token);
        };
        _jetStream.EnqueueDelivery(new NatsJobDelivery("subj", "last", new Dictionary<string, string> { ["AR-Correlation-Id"] = "last" }, burial ? 6 : 1, Ask, _ => new ValueTask(Never), Ask));
        var worker = Worker(_ =>
        {
            runs.TrySetResult();
            return release.Task;
        }, options =>
        {
            // The heartbeat gets a third of this for its last step, which must not be mistaken for a step of the stop.
            options.AckWait = TimeSpan.FromHours(1);
            options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 8, TimeSpan.FromSeconds(20));
            options.WorkerSubscriber.OnBackgroundFailure = context =>
            {
                reported.Enqueue(context.CorrelationId);
                return ValueTask.CompletedTask;
            };
        });

        await worker.StartAsync(CancellationToken.None);
        await asked.Task.WaitAsync(HangGuard);
        await runs.Task.WaitAsync(HangGuard); // until then the first job is a queued one as well
        var stop = worker.StopAsync(CancellationToken.None);

        // The drain budget is 20 s, and startup validation counts no more: 5 for the answer that does not come, 10
        // for the handlers, and 5 for what they leave. Half of those go to copies that nobody answers either.
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(5));
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(15));
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(17.5));
        await EventuallyAsync(() => reported.Count == left.Length);
        _clock.AdvanceTo(VirtualTimeProvider.DefaultStartTime + TimeSpan.FromSeconds(20));
        await stop.WaitAsync(HangGuard);

        Assert.Equal(left, reported);
        release.TrySetResult();
        worker.Dispose();
    }

    [Fact]
    public async Task TheTimeOfAStop_CountsFromTheStop_AlsoWhenNoThreadIsFreeThen()
    {
        // The handlers of early ACK may hold every thread of the process. What the stop still has to do begins late
        // then, but startup validation allows for no more time than from the stop on.
        using var clock = new ClockReadLate(_clock);
        using var stopping = new CancellationTokenSource();
        var options = new NatsAsyncResponseTransportOptions { AckWait = TimeSpan.FromHours(1) };
        options.WorkerSubscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 1, TimeSpan.FromSeconds(20));
        var release = NewSignal();
        var dispatcher = new NatsMessageDispatcher(
            (_, _) => release.Task, _jetStream, options, options.WorkerSubscriber, new NatsTransportSubjectSchema(options), _log, NatsSubscriberRole.Worker, "workers", timeProvider: clock, subscriberStopping: stopping.Token);
        var settled = dispatcher.HandleAsync(Delivery(Settlement.EarlyAck, static () => new ValueTask(Never)), stopping.Token);

        clock.StopWhileNoThreadIsFree(stopping, TimeSpan.FromSeconds(5));
        await settled.WaitAsync(HangGuard);
        var drained = dispatcher.DisposeAsync().AsTask();

        // 20 s in all: 5 have gone by, and 5 are kept for the reports.
        await AdvanceToTimerAsync(TimeSpan.FromSeconds(15));
        release.SetResult();
        await drained.WaitAsync(HangGuard);
    }

    // ---------------------------------------------------------------- the consumer

    [Fact]
    public async Task ACreatedConsumer_LimitsNoWaitingFlow()
    {
        // A flow that waits keeps its message unacknowledged. The server's default limit of 1000 is shared by all
        // hosts, and once it is reached no job is delivered any more.
        var created = new List<ConsumerConfig>();
        var adapter = Adapter(config =>
        {
            created.Add(config);
            return null;
        });

        await adapter.EnsureConsumerAsync("stream", "subj", "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        Assert.Equal(-1, Assert.Single(created).MaxAckPending);
    }

    [Fact]
    public async Task AnExistingConsumersLimit_IsKnownAfterItWasFound()
    {
        var adapter = Adapter(static _ => throw new InvalidOperationException("nothing is to be created"), existing: new ConsumerConfig("durable") { AckPolicy = ConsumerConfigAckPolicy.Explicit, MaxAckPending = 1000 });

        await adapter.EnsureConsumerAsync("stream", "subj", "durable", TimeSpan.FromSeconds(30), 5, CancellationToken.None);

        Assert.Equal(1000, adapter.MaxAckPending("stream", "durable"));
        Assert.Null(adapter.MaxAckPending("stream", "another"));
    }

    [Theory]
    [InlineData(100L, 256, 1)] // not even enough for this host
    [InlineData(1000L, 256, 1)] // the server's default: enough for three hosts
    [InlineData(1000L, 100, 0)]
    [InlineData(-1L, 256, 0)]
    [InlineData(null, 256, 0)]
    public async Task AConsumerThatWaitingFlowsCanUseUp_IsReportedOnce(long? maxAckPending, int maxWaitingJobs, int warnings)
    {
        _jetStream.LiveMaxAckPending = maxAckPending;
        var failures = 3; // and as many rebuilds
        _jetStream.FetchFailure = () => Interlocked.Decrement(ref failures) >= 0 ? new NatsException("the server is gone") : null;
        var job = Enqueue("job");

        await RunAsync(Worker(_ => Task.CompletedTask, options => options.WorkerSubscriber.MaxWaitingJobs = maxWaitingJobs), () => EventuallyAsync(() => job.Acks == 1));

        Assert.Equal(warnings, _log.CountEntries(LogLevel.Warning, "max_ack_pending"));
    }

    [Theory]
    [InlineData(30.0, 3.0)]
    [InlineData(1.0, 0.5)] // the client takes no heartbeat below half a second, the server none above half the wait
    public async Task AFetchThatNobodyAnswers_EndsWithinSeconds(double expires, double heartbeat)
    {
        // After its consumer's leader has moved, a poll is held by nobody: the server's heartbeats stop, and
        // without a shorter interval the client notices after 30 seconds.
        var fetches = new List<NatsJSFetchOpts>();
        var consumer = new Mock<INatsJSConsumer>();
        consumer.Setup(c => c.FetchAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>>(), It.IsAny<CancellationToken>()))
            .Returns<NatsJSFetchOpts, INatsDeserialize<string>?, CancellationToken>((opts, _, _) => Nothing(opts));
        consumer.Setup(c => c.FetchNoWaitAsync<string>(It.IsAny<NatsJSFetchOpts>(), It.IsAny<INatsDeserialize<string>>(), It.IsAny<CancellationToken>()))
            .Returns<NatsJSFetchOpts, INatsDeserialize<string>?, CancellationToken>((opts, _, _) => Nothing(opts));
        var jetStream = new Mock<INatsJSContext>();
        jetStream.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>())).ReturnsAsync(consumer.Object);
        var adapter = new NatsJetStreamTransportAdapter(jetStream.Object);

        await foreach (var _ in adapter.FetchAsync("stream", "durable", 1, TimeSpan.FromSeconds(expires), CancellationToken.None)) { }
        await foreach (var _ in adapter.FetchNoWaitAsync("stream", "durable", 1, CancellationToken.None)) { }

        Assert.Equal([TimeSpan.FromSeconds(heartbeat), TimeSpan.FromSeconds(3)], fetches.Select(fetch => fetch.IdleHeartbeat));

        async IAsyncEnumerable<INatsJSMsg<string>> Nothing(NatsJSFetchOpts opts)
        {
            fetches.Add(opts);
            await Task.Yield();
            yield break;
        }
    }

    // ---------------------------------------------------------------- the application's connection

    [Fact]
    public async Task AConnectionTheClientHasGivenUp_IsReportedOnce_WithTheRequestToRestart()
    {
        // Every attempt fails from then on, for good, and looks like an outage that will pass.
        var attempts = 0;
        var connection = new Mock<INatsConnection>();
        connection.SetupGet(c => c.ConnectionState).Returns(NatsConnectionState.Failed);
        var jetStream = new Mock<INatsJSContext>();
        jetStream.SetupGet(c => c.Connection).Returns(connection.Object);
        jetStream.Setup(c => c.GetStreamAsync(It.IsAny<string>(), It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                Interlocked.Increment(ref attempts);
                return ValueTask.FromException<INatsJSStream>(new NatsConnectionFailedException("Connection is in failed state"));
            });
        var worker = new NatsWorkerSubscriber(Configured(null), new NatsJetStreamTransportAdapter(jetStream.Object, _log), new ScriptedIngress(), _log, _clock);

        await RunAsync(worker, () => EventuallyAsync(() => Volatile.Read(ref attempts) >= 4));

        Assert.Equal(1, _log.CountEntries(LogLevel.Error, "Restart it"));
        Assert.Equal(1, _log.CountEntries(LogLevel.Error, nameof(NatsOpts.IgnoreAuthErrorAbort)));
    }

    // ---------------------------------------------------------------- options

    [Fact]
    public void OneJobRunsAtATime_AndSixteenResponses_UnlessConfiguredOtherwise()
    {
        var options = new NatsAsyncResponseTransportOptions();

        Assert.Equal((1, 256), (options.WorkerSubscriber.MaxConcurrency, options.WorkerSubscriber.MaxWaitingJobs));
        Assert.Equal((16, 256), (options.ResponseSubscriber.MaxConcurrency, options.ResponseSubscriber.MaxWaitingJobs));
    }

    [Theory]
    [InlineData(0, 256, nameof(NatsSubscriberOptions.MaxConcurrency))]
    [InlineData(1, -1, nameof(NatsSubscriberOptions.MaxWaitingJobs))]
    public void PlacesThatMakeNoSense_AreRefusedAtTheStart(int maxConcurrency, int maxWaitingJobs, string named)
    {
        var subscriber = new NatsSubscriberOptions { MaxConcurrency = maxConcurrency, MaxWaitingJobs = maxWaitingJobs };

        var refusal = Assert.Throws<InvalidOperationException>(() => NatsTransportOptionsValidator.ValidateSubscriber(new NatsAsyncResponseTransportOptions(), subscriber, "Worker"));

        Assert.Contains($"{nameof(NatsSubscriberOptions)}.{named} (Worker)", refusal.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- helpers

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What the flow engine does where a run only waits.</summary>
    private static async Task WaitAsAFlowDoesAsync(Task answer)
    {
        var place = DeliverySlot.Current;
        place?.Leave();
        await answer;
        if (place is not null)
            await place.ReturnAsync(CancellationToken.None);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        for (var current = Volatile.Read(ref target); value > current; current = Volatile.Read(ref target))
            Interlocked.CompareExchange(ref target, value, current);
    }

    private RecordingDelivery Enqueue(string job, string? correlationId = null)
    {
        var recording = new RecordingDelivery();
        var headers = correlationId is null ? null : new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = correlationId };
        _jetStream.EnqueueDelivery(recording.Create(job, numDelivered: 1, headers: headers));
        return recording;
    }

    private RecordingDelivery EnqueueResponse(string correlationId, string number = "0", bool header = true)
    {
        var recording = new RecordingDelivery();
        _jetStream.EnqueueDelivery(header
            ? recording.Create($$"""{"Message":"{{number}}"}""", numDelivered: 1, headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["AR-Correlation-Id"] = correlationId })
            : recording.Create($$"""{"CorrelationId":"{{correlationId}}","Message":"{{number}}"}""", numDelivered: 1));
        return recording;
    }

    private static IOptions<NatsAsyncResponseTransportOptions> Configured(Action<NatsAsyncResponseTransportOptions>? configure)
    {
        var options = new NatsAsyncResponseTransportOptions
        {
            SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(1),
            SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(5)
        };
        configure?.Invoke(options);
        return Options.Create(options);
    }

    private NatsWorkerSubscriber Worker(Func<string, Task> job, Action<NatsAsyncResponseTransportOptions>? configure = null)
        => new(Configured(configure), _jetStream, new ScriptedIngress { OnJob = job }, _log, _clock);

    private NatsResponseIngressSubscriber Responses(Func<string, string?, Task> response, Action<NatsAsyncResponseTransportOptions>? configure = null)
        => new(Configured(configure), _jetStream, new ScriptedIngress { OnResponse = response }, NullLogger<NatsResponseIngressSubscriber>.Instance, _clock);

    /// <summary>Runs <paramref name="subscriber"/> around <paramref name="body"/>, and stops it however that ends.</summary>
    private static async Task RunAsync(BackgroundService subscriber, Func<Task> body)
    {
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await body();
        }
        finally
        {
            using var guard = new CancellationTokenSource(HangGuard);
            await subscriber.StopAsync(guard.Token);
            subscriber.Dispose();
        }
    }

    /// <summary>A dispatcher for the worker role, with a cap of <paramref name="cap"/> deliveries.</summary>
    private NatsMessageDispatcher Dispatcher(Func<Task> handler, int cap = 5)
    {
        var options = new NatsAsyncResponseTransportOptions();
        options.WorkerSubscriber.MaxDeliveryAttempts = cap;
        return new NatsMessageDispatcher(
            (_, _) => handler(), _jetStream, options, options.WorkerSubscriber, new NatsTransportSubjectSchema(options), _log, NatsSubscriberRole.Worker, "workers", timeProvider: _clock);
    }

    /// <summary>A dispatcher whose handler ends so that the delivery is settled by <paramref name="settlement"/>.</summary>
    private NatsMessageDispatcher Dispatcher(Settlement settlement)
    {
        var options = new NatsAsyncResponseTransportOptions();
        var subscriber = new NatsSubscriberOptions { MaxDeliveryAttempts = settlement is Settlement.Term ? 1 : 5 };
        if (settlement is Settlement.EarlyAck)
            subscriber.UseAckAfterEnqueue(backgroundWorkerCount: 1, backgroundQueueCapacity: 4);
        return new NatsMessageDispatcher(
            (_, _) => settlement switch
            {
                Settlement.Nak or Settlement.Term => throw new InvalidOperationException("boom"),
                Settlement.HandBack => throw new DurableFlowInterruptedException("Host is stopping."),
                _ => Task.CompletedTask
            },
            _jetStream,
            options,
            subscriber,
            new NatsTransportSubjectSchema(options),
            _log,
            NatsSubscriberRole.Worker,
            "workers",
            timeProvider: _clock);
    }

    /// <summary>A delivery that <paramref name="settle"/> settles, and that must not be settled in any other way.</summary>
    private static NatsJobDelivery Delivery(Settlement settlement, Func<ValueTask> settle)
    {
        static ValueTask Wrong() => throw new InvalidOperationException("not the way to settle this delivery");

        return new NatsJobDelivery(
            "subj",
            "job",
            new Dictionary<string, string>(),
            NumDelivered: 1,
            settlement is Settlement.Ack or Settlement.EarlyAck ? settle : Wrong,
            _ => settlement is Settlement.Nak or Settlement.HandBack ? settle() : Wrong(),
            settlement is Settlement.Term ? settle : Wrong);
    }

    /// <summary>The real adapter over a stream without a consumer, or with <paramref name="existing"/>.</summary>
    private INatsJetStreamTransport Adapter(Func<ConsumerConfig, Exception?> create, ConsumerConfig? existing = null)
    {
        var jetStream = new Mock<INatsJSContext>();
        if (existing is null)
        {
            jetStream.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>()))
                .ThrowsAsync(new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10014, Description = "consumer not found" }));
        }
        else
        {
            var info = new ConsumerInfo { StreamName = "stream", Name = "durable", Config = existing };
            jetStream.Setup(c => c.GetConsumerAsync("stream", "durable", It.IsAny<CancellationToken>()))
                .ReturnsAsync(Mock.Of<INatsJSConsumer>(consumer => consumer.Info == info));
        }

        jetStream.Setup(c => c.CreateConsumerAsync("stream", It.IsAny<ConsumerConfig>(), It.IsAny<CancellationToken>()))
            .Returns<string, ConsumerConfig, CancellationToken>((_, config, _) =>
                create(config) is { } failure ? ValueTask.FromException<INatsJSConsumer>(failure) : ValueTask.FromResult(Mock.Of<INatsJSConsumer>()));
        return new NatsJetStreamTransportAdapter(jetStream.Object, _log);
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(HangGuard);
        while (!condition())
        {
            Assert.False(guard.IsCancellationRequested, $"It had not happened after {HangGuard}.");
            await Task.Delay(5);
        }
    }

    /// <summary>
    /// Waits until the next timer is due so long after the start of the test, and lets the clock reach it. The code
    /// under test may still be on its way to setting that timer, so no other one is let through before.
    /// </summary>
    private async Task AdvanceToTimerAsync(TimeSpan sinceStart)
    {
        var due = VirtualTimeProvider.DefaultStartTime + sinceStart;
        using var guard = new CancellationTokenSource(HangGuard);
        while (_clock.NextTimerDueAt != due)
        {
            Assert.False(guard.IsCancellationRequested, $"Nothing ends {sinceStart} after the start. The next timer is due {_clock.NextTimerDueAt - VirtualTimeProvider.DefaultStartTime} after it.");
            await Task.Delay(1);
        }

        _clock.AdvanceTo(due);
    }

    /// <summary>
    /// Moves the clock from timer to timer until <paramref name="call"/> has ended, and returns how much time that
    /// took on it. Fails the test when the call does not end.
    /// </summary>
    private async Task<TimeSpan> LetTimePassAsync(Task call)
    {
        var started = _clock.GetUtcNow();
        using var guard = new CancellationTokenSource(HangGuard);
        while (!call.IsCompleted)
        {
            Assert.False(guard.IsCancellationRequested, $"The call was still waiting after {HangGuard}, {_clock.GetUtcNow() - started} on its own clock.");
            if (_clock.NextTimerDueAt is { } due)
                _clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        await call;
        return _clock.GetUtcNow() - started;
    }

    /// <summary>A clock in a process whose threads are all taken for a while.</summary>
    private sealed class ClockReadLate(VirtualTimeProvider clock) : TimeProvider, IDisposable
    {
        private readonly ManualResetEventSlim _threadsAreFree = new(initialState: true);
        private volatile int _stoppingThread;

        /// <summary>
        /// Trips <paramref name="stopping"/> on this thread. Whatever that leaves to the other ones, they get to only after
        /// <paramref name="late"/>.
        /// </summary>
        public void StopWhileNoThreadIsFree(CancellationTokenSource stopping, TimeSpan late)
        {
            _stoppingThread = Environment.CurrentManagedThreadId;
            _threadsAreFree.Reset();
            var before = SynchronizationContext.Current;
            SynchronizationContext.SetSynchronizationContext(new NothingRunsInline());
            try
            {
                stopping.Cancel();
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(before);
            }

            clock.Advance(late);
            _threadsAreFree.Set();
        }

        public override long TimestampFrequency => clock.TimestampFrequency;

        public override long GetTimestamp()
        {
            if (Environment.CurrentManagedThreadId != _stoppingThread)
                Assert.True(_threadsAreFree.Wait(HangGuard));
            return clock.GetTimestamp();
        }

        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => clock.CreateTimer(callback, state, dueTime, period);

        public void Dispose() => _threadsAreFree.Dispose();

        /// <summary>With a context of its own on the thread that completes a task, .NET leaves the continuations to the pool.</summary>
        private sealed class NothingRunsInline : SynchronizationContext;
    }

    private sealed class ScriptedIngress : IAsyncResponseIngress
    {
        public Func<string, Task> OnJob { get; init; } = static _ => Task.CompletedTask;

        public Func<string, string?, Task> OnResponse { get; init; } = static (_, _) => Task.CompletedTask;

        public Task HandleWorkerMessageAsync(string messageJson) => OnJob(messageJson);

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId = null) => OnResponse(messageJson, correlationId);
    }

    /// <summary>A transport that delivers what is there, and says when a poll for more begins and when its token ends it.</summary>
    private sealed class WatchedPoll(ConcurrentQueue<string> events) : INatsJetStreamTransport
    {
        private readonly ConcurrentQueue<NatsJobDelivery> _deliveries = new();

        private int _polls;

        public TaskCompletionSource Polling { get; } = NewSignal();

        public int Polls => Volatile.Read(ref _polls);

        public void EnqueueDelivery(NatsJobDelivery delivery) => _deliveries.Enqueue(delivery);

        public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken) => Task.FromResult(ackWait);
        public Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken) => throw new NotSupportedException();

        public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.Yield();
            if (_deliveries.TryDequeue(out var delivery))
                yield return delivery;
        }

        public async IAsyncEnumerable<NatsJobDelivery> FetchAsync(string stream, string durable, int maxMessages, TimeSpan expires, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _polls);
            using var ended = cancellationToken.Register(() => events.Enqueue("the poll ends"));
            Polling.TrySetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
            yield break;
        }
    }

    /// <summary>A transport whose first fetch delivers one message and then fails, or stays open; the ones after it wait.</summary>
    private sealed class HalfAFetch(NatsJobDelivery delivery, bool fails) : INatsJetStreamTransport
    {
        private int _fetches;

        public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken) => Task.FromResult(ackWait);
        public Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken) => throw new NotSupportedException();

        public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _fetches) == 1)
            {
                yield return delivery;
                if (fails)
                    throw new NatsException("the server is gone");
            }

            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
    }

    private sealed class StoppingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }

    /// <summary>Headers that cannot be read.</summary>
    private sealed class ThrowingHeaders : IReadOnlyDictionary<string, string>
    {
        private static InvalidOperationException Unreadable => new("unreadable headers");

        public string this[string key] => throw Unreadable;
        public IEnumerable<string> Keys => throw Unreadable;
        public IEnumerable<string> Values => throw Unreadable;
        public int Count => 1;
        public bool ContainsKey(string key) => throw Unreadable;
        public bool TryGetValue(string key, out string value) => throw Unreadable;
        public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => throw Unreadable;
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => throw Unreadable;
    }
}
